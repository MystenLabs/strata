use std::collections::BTreeMap;

#[cfg(test)]
use core_types::SegmentOwner;
use core_types::{
    Epoch, EpochBucket, PlacementClass, SegmentFileState, SegmentGcSummary, SegmentId,
    SegmentState, StrataLsn,
};

/// Cost and eligibility knobs for pure GC planning.
///
/// These values describe policy, not correctness. Lower thresholds make GC more eager and can
/// increase write amplification; higher thresholds make GC more conservative and can leave sparse
/// files around longer. The executor should still enforce its own byte and time budgets before
/// running a selected plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcPlannerConfig {
    /// Maximum bytes to write for one selected plan.
    ///
    /// The planner uses this as a hard cap for rewrite style plans so one scheduling decision does
    /// not monopolize the disk with a very large copy.
    pub max_copy_bytes_per_plan: u64,
    /// Maximum bytes to write for one selected L0 ingest compaction plan.
    ///
    /// L0 compaction must be able to drain healthy sealed ingest segments into retention layout.
    /// This cap is intentionally separate from the general rewrite cap so large ingest segments can
    /// be reorganized without allowing every garbage-ratio rewrite to become equally large.
    pub max_l0_copy_bytes_per_plan: u64,
    /// Minimum remaining epoch distance for a known-lifetime bucket to count toward L0 usefulness.
    ///
    /// Buckets expiring sooner than this should usually die in the ingest segment and be reclaimed
    /// by `EmptyDelete` rather than being copied shortly before expiry.
    pub min_l0_rewrite_epoch_distance: Epoch,
    /// Minimum fraction of live bytes that must have useful retention value before L0 rewrites an
    /// ingest segment, in basis points.
    ///
    /// Useful bytes are known-lifetime buckets that are far enough from expiry. Unknown-lifetime
    /// bytes do not justify a rewrite: once their accounting is complete, an ingest segment below
    /// this threshold is reclassified as spillover without copying it.
    pub min_l0_rewrite_useful_ratio_bps: u16,
    /// Minimum garbage bytes before a dead ref rewrite is worth considering.
    ///
    /// This avoids rewriting tiny files or tiny holes where the metadata and fsync overhead can be
    /// larger than the actual space reclaimed.
    pub min_reclaim_bytes: u64,
    /// Minimum garbage ratio, in basis points, before a dead ref rewrite is considered.
    ///
    /// For example, `6000` means 60 percent. The planner checks both this ratio and
    /// `min_reclaim_bytes`, a segment must clear both gates before the DeadRef scenario applies.
    pub min_garbage_ratio_bps: u16,
    /// Minimum bytes in an epoch bucket before exact epoch routing is preferred over spillover.
    ///
    /// Exact epoch placement is useful when it creates meaningful future deletion locality. Very
    /// small buckets are routed to spillover so the system does not create many lightly filled epoch
    /// segments.
    pub min_exact_epoch_bucket_bytes: u64,
    /// Minimum remaining epoch distance for exact epoch placement.
    ///
    /// If a record expires too soon, moving it into an exact epoch segment is usually not worth the
    /// copy, waiting for natural expiry or using spillover is cheaper.
    pub min_exact_epoch_distance: Epoch,
    /// If any live ref in a segment has a higher extension count, route estimates to spillover.
    ///
    /// Extension count is a churn signal. Frequently extended records are poor candidates for exact
    /// epoch placement because they are likely to be moved again.
    pub max_exact_epoch_extension_count: u32,
    /// Minimum joined bytes before JoinMultiple is considered.
    ///
    /// JoinMultiple fully drains each selected source into a common exact-epoch output. This
    /// threshold keeps the joined output dense enough to justify copying and deleting the sources.
    pub min_join_output_bytes: u64,
    /// Maximum number of sources in one JoinMultiple plan.
    ///
    /// This bounds publish complexity. The executor will eventually need to validate every copied
    /// source ref before making a multi-source move visible.
    pub max_join_sources: usize,
    /// Maximum number of sources in one DeadRef plan.
    ///
    /// One keeps every dead ref rewrite to a single source. A larger value packs rewrite
    /// candidates, best first, into plans of up to this many sources and at most
    /// `max_copy_bytes_per_plan` copied bytes. Publication runs one plan at a time and costs
    /// about the same whatever the plan carries, so a collector that falls behind on a high
    /// rewrite rate can retire several sources per publication instead of one.
    pub max_dead_ref_sources: usize,
}

impl Default for GcPlannerConfig {
    fn default() -> Self {
        Self {
            max_copy_bytes_per_plan: 256 * 1024 * 1024,
            max_l0_copy_bytes_per_plan: 1024 * 1024 * 1024,
            min_l0_rewrite_epoch_distance: 2,
            min_l0_rewrite_useful_ratio_bps: 6_600,
            min_reclaim_bytes: 64 * 1024 * 1024,
            min_garbage_ratio_bps: 6000,
            min_exact_epoch_bucket_bytes: 8 * 1024 * 1024,
            min_exact_epoch_distance: 1,
            max_exact_epoch_extension_count: 1,
            min_join_output_bytes: 128 * 1024 * 1024,
            max_join_sources: 8,
            max_dead_ref_sources: 1,
        }
    }
}

/// Immutable metadata view supplied to the planner.
///
/// The planner is intentionally snapshot-based. It does not hold locks, mutate metadata, or assume
/// that this view remains current after planning. The executor must revalidate the selected plan
/// before publishing any relocation entries or deleting source files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcSnapshot {
    /// Store epoch at the time the snapshot was built.
    ///
    /// This is used for expiry-sensitive routing and for detecting exact-epoch segments whose
    /// physical epoch has already passed.
    pub current_epoch: Epoch,
    /// Latest epoch whose transition has been applied to every blob-LSM key range and folded into
    /// the segment summaries in this same snapshot.
    ///
    /// `None` is intentionally conservative. It is the state of an upgraded store before its cold
    /// bases have been swept, and prevents `ExactEpoch(50)` from being treated as expired merely
    /// because `current_epoch` reached 50 while its summary still calls all bytes live.
    pub expiry_accounted_epoch: Option<Epoch>,
    /// Latest epoch whose transition LSN the write-merge frontier has passed: every blob mutation
    /// from before that transition has been merged into a base and folded into the summaries.
    /// Unlike `expiry_accounted_epoch`, cold bases need not have been re-read.
    ///
    /// A lifetime extension is a write, so once this covers a transition no record can still hold
    /// an unmerged extension across it, and a summary bucket ending at or before the covered
    /// epoch is dead by the clock. `None` disables clock-based expiry.
    pub writes_merged_epoch: Option<Epoch>,
    /// Highest contiguous Store LSN whose blob mutations have passed through a complete merge and
    /// whose resulting garbage records have reached the segment summaries in this snapshot.
    ///
    /// Known-lifetime ingest normally becomes eligible sooner, as soon as its summary has no
    /// unknown-lifetime bytes. This frontier is the conservative fallback that eventually admits
    /// segments containing records with genuinely unknown lifetimes.
    pub lifecycle_accounted_lsn: Option<StrataLsn>,
    /// Highest contiguous LSN whose segment allocations are durable and published.
    ///
    /// A source segment whose `max_lsn` is above this frontier may contain refs that are still
    /// unknown to `SegmentGcSummary`, so the pure planner skips full-source plans for that segment.
    pub published_lsn: StrataLsn,
    /// Candidate source segments and their GC summaries.
    pub segments: Vec<SegmentSnapshot>,
}

impl GcSnapshot {
    /// Epoch through which known end epochs may be judged against the clock: the current epoch,
    /// capped by the write-merge frontier's coverage.
    pub fn clock_expiry_epoch(&self) -> Option<Epoch> {
        self.writes_merged_epoch
            .map(|epoch| epoch.min(self.current_epoch))
    }
}

/// Per-source segment facts used by the planner.
///
/// `SegmentState` says what the file is and where it is placed; `SegmentGcSummary` describes the
/// published liveness of the bytes inside it. Keeping both together makes tests
/// and future schedulers explicit about the view they are planning from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentSnapshot {
    /// Durable segment metadata, including placement class, state, path, and LSN bounds.
    pub state: SegmentState,
    /// GC-facing byte/ref summary for this segment.
    ///
    /// The planner treats these counters as a conservative planning view. It does not use them as
    /// proof that a copy is still valid at publish time.
    pub summary: SegmentGcSummary,
    /// True when another GC job already owns this segment.
    ///
    /// Claimed segments are skipped so two plans do not race to rewrite or delete the same source.
    pub claimed: bool,
}

impl SegmentSnapshot {
    fn segment_id(&self) -> SegmentId {
        self.state.segment_id
    }

    fn is_sealed(&self) -> bool {
        self.state.state == SegmentFileState::Sealed
    }

    fn is_empty_delete_source(&self) -> bool {
        matches!(
            self.state.state,
            SegmentFileState::Sealed | SegmentFileState::GcRelocating
        )
    }

    fn liveness_complete(&self, published_lsn: StrataLsn) -> bool {
        self.state
            .max_lsn
            .is_none_or(|max_lsn| published_lsn >= max_lsn)
    }

    fn eligible_source(&self, published_lsn: StrataLsn) -> bool {
        self.is_sealed()
            && !self.claimed
            && self.liveness_complete(published_lsn)
            && self.summary.total_bytes > 0
    }

    fn eligible_empty_delete_source(&self, published_lsn: StrataLsn) -> bool {
        self.is_empty_delete_source()
            && !self.claimed
            && self.liveness_complete(published_lsn)
            && self.summary.total_bytes > 0
    }

    /// Bytes and refs still live once records the clock has ended are discounted.
    ///
    /// With no clock-expiry epoch this is the summary's own live counters, which only per-record
    /// Expired events decrement.
    fn clock_live(&self, snapshot: &GcSnapshot) -> EpochBucket {
        match snapshot.clock_expiry_epoch() {
            Some(epoch) => self.summary.live_after_epoch(epoch),
            None => EpochBucket {
                refs: self.summary.live_ref_count,
                bytes: self.summary.live_bytes,
            },
        }
    }
}

/// Logical destination class selected for a group of live records.
///
/// This is deliberately smaller than `PlacementClass`: GC routes moved live bytes only to retention
/// classes. Ingest remains a foreground write layout and is not a GC destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DestinationClass {
    /// Retention segment physically grouped by the record's logical end epoch.
    ExactEpoch(Epoch),
    /// Mixed retention area for unknown, unstable, or low-density lifetimes.
    Spillover,
}

/// Estimated movement for one source bucket into one destination class.
///
/// A route is still an aggregate estimate. It says how many refs/bytes the executor should expect
/// to move for a lifetime bucket, but it does not identify individual `RecordRef`s. The byte-copy
/// phase will later scan the segment-local GC overlay to enumerate exact records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteEstimate {
    /// Source segment that owns the records covered by this route.
    pub source_segment_id: SegmentId,
    /// Logical end epoch for the bucket, or `None` when the lifetime is unknown.
    pub end_epoch: Option<Epoch>,
    /// Placement target chosen by policy.
    pub destination_class: DestinationClass,
    /// Number of live refs expected in this route.
    pub refs: u64,
    /// Encoded-record bytes expected in this route.
    pub bytes: u64,
}

/// High-level reason a plan was selected.
///
/// Scenarios keep scheduling decisions explainable. They also let a future executor apply
/// scenario-specific validation, metrics, and retry behavior without reverse-engineering the action
/// list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcScenario {
    /// Delete a sealed segment whose published summary shows no live refs.
    EmptyDelete,
    /// Move live records from sealed ingest layout into retention layout.
    L0Compaction,
    /// Drain a sparse retention segment whose garbage bytes justify rewriting remaining live bytes.
    DeadRef,
    /// Fully drain multiple same-epoch source segments into denser output.
    JoinMultiple,
    /// Handle an expired physical epoch segment that still contains future-live pinned bytes.
    PinnedEpochExpiry,
}

impl GcScenario {
    /// Stable low-cardinality label used by execution metrics and durable reclaim attribution.
    pub const fn metric_label(self) -> &'static str {
        match self {
            Self::EmptyDelete => "empty_delete",
            Self::L0Compaction => "l0_compaction",
            Self::DeadRef => "dead_ref",
            Self::JoinMultiple => "join_multiple",
            Self::PinnedEpochExpiry => "pinned_epoch_expiry",
        }
    }
}

/// One operation the executor should perform if it accepts a plan.
///
/// Actions are declarative and side-effect free. They describe intent; the executor is responsible
/// for claiming sources, copying records, fsyncing outputs, validating refs, publishing metadata,
/// and cleaning up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GcAction {
    /// Unlink a segment after metadata marks it deleting.
    ///
    /// This action is valid only when the executor revalidates that the segment has no live,
    /// pending, or claimed refs.
    DeleteSegment {
        /// Source segment to delete.
        segment_id: SegmentId,
    },
    /// Unlink several empty segments after metadata marks them deleted in one commit.
    ///
    /// This is the batched form of `DeleteSegment`. It is valid only when the executor revalidates
    /// every named segment before publishing the metadata transition.
    DeleteSegments {
        /// Source segments to delete.
        segment_ids: Vec<SegmentId>,
    },
    /// Move all currently planned live bytes out of one source segment.
    ///
    /// This is used for L0, DeadRef, and small pinned epoch drains. The exact copied records are
    /// discovered later by scanning the segment-local GC overlay and applying these route decisions.
    MoveLiveBytes {
        /// Source segment to drain.
        source_segment_id: SegmentId,
        /// Aggregate route estimates for the source's live lifetime buckets.
        routes: Vec<RouteEstimate>,
    },
    /// Move all live bytes from multiple sources into shared destination groups.
    ///
    /// Every route must cover its source's complete live set. This lets publication use the same
    /// short-lived `GcRelocating` transition as a single-source drain: once relocation retirement
    /// records are swept, every source is empty and can be deleted.
    MoveLiveBytesFromSources {
        /// Per-source movement estimates covering every selected source's complete live set.
        routes: Vec<RouteEstimate>,
    },
    /// Change placement metadata without copying bytes.
    ///
    /// This is the conservative answer for an ingest segment with too little useful lifetime
    /// density, or an expired exact-epoch segment that remains too live to rewrite economically.
    /// Metadata reclassification avoids forcing high write amplification.
    ReclassifySegment {
        /// Segment whose placement class should change.
        segment_id: SegmentId,
        /// Replacement class, currently expected to be `PlacementClass::Spillover`.
        placement_class: PlacementClass,
    },
    /// Change placement metadata for several segments in one commit.
    ///
    /// The batched form of `ReclassifySegment`. Every ingest segment whose accounted lifetimes
    /// show no useful retention value is reclassified together, so a steady stream of new ingest
    /// segments costs GC one publish slot per planning cycle instead of one per segment. The
    /// executor skips any segment that is no longer sealed or was reclassified by an earlier plan.
    ReclassifySegments {
        /// Segments whose placement class should change.
        segment_ids: Vec<SegmentId>,
        /// Replacement class, currently expected to be `PlacementClass::Spillover`.
        placement_class: PlacementClass,
    },
}

impl GcAction {
    /// Stable low-cardinality label for distinguishing the physical shape of a GC strategy run.
    pub const fn metric_label(&self) -> &'static str {
        match self {
            Self::DeleteSegment { .. } => "delete_segment",
            Self::DeleteSegments { .. } => "delete_segments",
            Self::MoveLiveBytes { .. } => "move_live_bytes",
            Self::MoveLiveBytesFromSources { .. } => "move_live_bytes_from_sources",
            Self::ReclassifySegment { .. } => "reclassify_segment",
            Self::ReclassifySegments { .. } => "reclassify_segments",
        }
    }
}

/// Planner output for one scheduling decision.
///
/// A `GcPlan` is not a transaction. It is a recommendation derived from a snapshot. Any executor
/// must treat it as stale until it has reacquired the relevant metadata barriers and revalidated the
/// copied or deleted refs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcPlan {
    /// Why this plan was chosen.
    pub scenario: GcScenario,
    /// Declarative operations to execute.
    pub action: GcAction,
    /// Estimated bytes the executor would write.
    pub copied_bytes: u64,
    /// Estimated source bytes made reclaimable by the plan.
    pub expected_reclaim_bytes: u64,
    /// Relative ranking score among candidates in the same snapshot.
    ///
    /// Scores are intentionally local to this planner version. They should be used for ordering, not
    /// persisted as a durable policy contract.
    pub score: i128,
}

/// Stateless pure planner for segment GC.
///
/// The planner holds policy config and computes one best next plan from a snapshot. It performs no
/// I/O and is cheap to unit-test with synthetic metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcPlanner {
    /// Policy knobs used when filtering and scoring candidates.
    config: GcPlannerConfig,
}

impl GcPlanner {
    pub fn new(config: GcPlannerConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &GcPlannerConfig {
        &self.config
    }

    pub fn plan(&self, snapshot: &GcSnapshot) -> Option<GcPlan> {
        self.plans(snapshot).into_iter().next()
    }

    pub fn plans(&self, snapshot: &GcSnapshot) -> Vec<GcPlan> {
        let mut empty_deletes = self.empty_delete_candidates(snapshot);
        empty_deletes.sort_by(|left, right| right.score.cmp(&left.score));

        let mut candidates = Vec::new();
        candidates.extend(self.l0_candidates(snapshot));
        candidates.extend(self.dead_ref_candidates(snapshot));
        candidates.extend(self.join_multiple_candidates(snapshot));
        candidates.extend(self.pinned_epoch_candidates(snapshot));
        candidates.sort_by(|left, right| right.score.cmp(&left.score));

        empty_deletes.extend(candidates);
        empty_deletes
    }

    fn empty_delete_candidates(&self, snapshot: &GcSnapshot) -> Vec<GcPlan> {
        let mut candidates = snapshot
            .segments
            .iter()
            .filter(|segment| segment.eligible_empty_delete_source(snapshot.published_lsn))
            .filter(|segment| segment.clock_live(snapshot).refs == 0)
            .map(|segment| {
                (
                    segment.segment_id(),
                    segment.summary.total_bytes,
                    i128::from(segment.summary.total_bytes) * 10_000,
                )
            })
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Vec::new();
        }

        candidates.sort_by_key(|(segment_id, _, _)| *segment_id);
        let expected_reclaim_bytes = candidates
            .iter()
            .map(|(_, reclaim_bytes, _)| *reclaim_bytes)
            .sum();
        let score = candidates.iter().map(|(_, _, score)| *score).sum();
        let segment_ids = candidates
            .into_iter()
            .map(|(segment_id, _, _)| segment_id)
            .collect();

        vec![GcPlan {
            scenario: GcScenario::EmptyDelete,
            action: GcAction::DeleteSegments { segment_ids },
            copied_bytes: 0,
            expected_reclaim_bytes,
            score,
        }]
    }

    /// Ingest segments worth rewriting become one copy plan each; those with no useful lifetime
    /// value are gathered into a single reclassification plan. One plan for all of them matters:
    /// under steady ingest there is always a fresh segment to reclassify, and reclassifying them
    /// one publish at a time starved the rewrites that actually reclaim space.
    fn l0_candidates(&self, snapshot: &GcSnapshot) -> Vec<GcPlan> {
        let mut plans = Vec::new();
        let mut reclassify = Vec::new();
        let mut reclassify_score: i128 = 0;
        for segment in snapshot
            .segments
            .iter()
            .filter(|segment| segment.eligible_source(snapshot.published_lsn))
            .filter(|segment| segment.state.placement_class == PlacementClass::Ingest)
            .filter(|segment| self.l0_lifetimes_accounted(snapshot, segment))
        {
            let copied_bytes = segment.summary.live_bytes;
            let useful_bytes = self.l0_rewrite_useful_bytes(snapshot, segment);
            if !self.l0_rewrite_is_useful(copied_bytes, useful_bytes) {
                reclassify.push(segment.segment_id());
                reclassify_score += i128::from(segment.summary.total_bytes);
                continue;
            }
            if copied_bytes > self.config.max_l0_copy_bytes_per_plan {
                continue;
            }
            let routes = self.route_segment_live_bytes(snapshot, segment);
            if copied_bytes > 0 && routes.is_empty() {
                continue;
            }
            plans.push(GcPlan {
                scenario: GcScenario::L0Compaction,
                action: GcAction::MoveLiveBytes {
                    source_segment_id: segment.segment_id(),
                    routes,
                },
                copied_bytes,
                expected_reclaim_bytes: segment.summary.total_bytes,
                score: score_rewrite(useful_bytes, copied_bytes, 1_500),
            });
        }
        if !reclassify.is_empty() {
            reclassify.sort_unstable();
            plans.push(GcPlan {
                scenario: GcScenario::L0Compaction,
                action: GcAction::ReclassifySegments {
                    segment_ids: reclassify,
                    placement_class: PlacementClass::Spillover,
                },
                copied_bytes: 0,
                expected_reclaim_bytes: 0,
                score: reclassify_score,
            });
        }
        plans
    }

    fn l0_lifetimes_accounted(&self, snapshot: &GcSnapshot, segment: &SegmentSnapshot) -> bool {
        segment.summary.unknown_lifetime_bytes == 0
            || snapshot.lifecycle_accounted_lsn.is_some_and(|accounted| {
                segment
                    .state
                    .max_lsn
                    .is_none_or(|max_lsn| accounted >= max_lsn)
            })
    }

    /// Sources that clear both DeadRef gates become rewrite plans: one plan per source, or, with
    /// `max_dead_ref_sources` above one, plans that pack several sources.
    fn dead_ref_candidates(&self, snapshot: &GcSnapshot) -> Vec<GcPlan> {
        let mut candidates = snapshot
            .segments
            .iter()
            .filter(|segment| segment.eligible_source(snapshot.published_lsn))
            .filter(|segment| segment.state.placement_class != PlacementClass::Ingest)
            .filter(|segment| segment.summary.garbage_bytes() >= self.config.min_reclaim_bytes)
            .filter(|segment| {
                garbage_ratio_bps(&segment.summary) >= self.config.min_garbage_ratio_bps
            })
            .filter(|segment| segment.summary.live_bytes <= self.config.max_copy_bytes_per_plan)
            .map(|segment| DeadRefCandidate {
                source_segment_id: segment.segment_id(),
                routes: self.route_segment_live_bytes(snapshot, segment),
                copied_bytes: segment.summary.live_bytes,
                reclaim_bytes: segment.summary.garbage_bytes(),
            })
            .collect::<Vec<_>>();
        if self.config.max_dead_ref_sources <= 1 {
            return candidates
                .into_iter()
                .map(DeadRefCandidate::into_plan)
                .collect();
        }

        // Best first, so a pack groups sources of similar value and the first plan still drains
        // the deadest sources. Segment id breaks ties to keep the packing deterministic.
        candidates.sort_by(|left, right| {
            right
                .score()
                .cmp(&left.score())
                .then_with(|| left.source_segment_id.cmp(&right.source_segment_id))
        });
        let mut plans = Vec::new();
        let mut pack: Vec<DeadRefCandidate> = Vec::new();
        let mut pack_bytes = 0_u64;
        for candidate in candidates {
            // A multi-source action names its sources through their routes. A source with no
            // routes (every live record is already dead by the clock) keeps its own plan.
            if candidate.routes.is_empty() {
                plans.push(candidate.into_plan());
                continue;
            }
            let full = pack.len() >= self.config.max_dead_ref_sources
                || pack_bytes.saturating_add(candidate.copied_bytes)
                    > self.config.max_copy_bytes_per_plan;
            if full && !pack.is_empty() {
                plans.push(dead_ref_pack_plan(std::mem::take(&mut pack)));
                pack_bytes = 0;
            }
            pack_bytes = pack_bytes.saturating_add(candidate.copied_bytes);
            pack.push(candidate);
        }
        if !pack.is_empty() {
            plans.push(dead_ref_pack_plan(pack));
        }
        plans
    }

    fn join_multiple_candidates(&self, snapshot: &GcSnapshot) -> Vec<GcPlan> {
        let mut by_epoch: BTreeMap<Epoch, Vec<(RouteEstimate, u64)>> = BTreeMap::new();
        for segment in snapshot
            .segments
            .iter()
            .filter(|segment| segment.eligible_source(snapshot.published_lsn))
            .filter(|segment| segment.state.placement_class != PlacementClass::Ingest)
        {
            if !self.segment_lifetimes_stable(&segment.summary) {
                continue;
            }
            for (epoch, bucket) in &segment.summary.future_epoch_histogram {
                if bucket.bytes != segment.summary.live_bytes
                    || bucket.refs != segment.summary.live_ref_count
                    || !self.exact_epoch_bucket_is_useful(
                        snapshot.current_epoch,
                        *epoch,
                        bucket.bytes,
                    )
                {
                    continue;
                }
                by_epoch.entry(*epoch).or_default().push((
                    RouteEstimate {
                        source_segment_id: segment.segment_id(),
                        end_epoch: Some(*epoch),
                        destination_class: DestinationClass::ExactEpoch(*epoch),
                        refs: bucket.refs,
                        bytes: bucket.bytes,
                    },
                    segment.summary.garbage_bytes(),
                ));
            }
        }

        by_epoch
            .into_iter()
            .filter_map(|(_epoch, mut candidates)| {
                candidates.sort_by_key(|(route, _)| std::cmp::Reverse(route.bytes));
                candidates.truncate(self.config.max_join_sources);
                let routes = candidates
                    .iter()
                    .map(|(route, _)| route.clone())
                    .collect::<Vec<_>>();
                let source_count = routes
                    .iter()
                    .map(|route| route.source_segment_id)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len();
                let copied_bytes = routes.iter().map(|route| route.bytes).sum::<u64>();
                let expected_reclaim_bytes = candidates
                    .iter()
                    .map(|(_, reclaim_bytes)| *reclaim_bytes)
                    .sum::<u64>();
                if source_count < 2
                    || copied_bytes < self.config.min_join_output_bytes
                    || copied_bytes > self.config.max_copy_bytes_per_plan
                {
                    return None;
                }
                Some(GcPlan {
                    scenario: GcScenario::JoinMultiple,
                    action: GcAction::MoveLiveBytesFromSources { routes },
                    copied_bytes,
                    expected_reclaim_bytes,
                    score: score_rewrite(expected_reclaim_bytes, copied_bytes, 2_500)
                        + i128::from(source_count as u64),
                })
            })
            .collect()
    }

    fn pinned_epoch_candidates(&self, snapshot: &GcSnapshot) -> Vec<GcPlan> {
        // Pinned-epoch cleanup is the one planner scenario whose eligibility is created by the
        // wall-clock-like epoch pointer rather than by explicit retired/expired counters. Require
        // the write-merge frontier before using it. Example: current epoch 50 with no covered
        // epoch may still have a pre-expiry SetLifetime(70) waiting in a patch, so an
        // ExactEpoch(50) segment is left alone. Once the frontier covers the transition to 50,
        // every such patch has been merged and its hint swept, so the summary's end-epoch buckets
        // are exact: bytes ending at or before 50 are dead by the clock, and only the extended
        // buckets remain live for the copy-versus-reclassify decision below.
        let Some(clock_expiry_epoch) = snapshot.clock_expiry_epoch() else {
            return Vec::new();
        };
        snapshot
            .segments
            .iter()
            .filter(|segment| segment.eligible_source(snapshot.published_lsn))
            .filter(|segment| {
                matches!(
                    segment.state.placement_class,
                    PlacementClass::ExactEpoch(epoch) if epoch <= clock_expiry_epoch
                )
            })
            .map(|segment| (segment, segment.clock_live(snapshot)))
            .filter(|(_, live)| live.bytes > 0)
            .map(|(segment, live)| {
                let garbage_bytes = segment.summary.total_bytes.saturating_sub(live.bytes);
                if live.bytes > self.config.max_copy_bytes_per_plan {
                    GcPlan {
                        scenario: GcScenario::PinnedEpochExpiry,
                        action: GcAction::ReclassifySegment {
                            segment_id: segment.segment_id(),
                            placement_class: PlacementClass::Spillover,
                        },
                        copied_bytes: 0,
                        expected_reclaim_bytes: 0,
                        score: i128::from(live.bytes),
                    }
                } else {
                    let routes = self.route_segment_live_bytes(snapshot, segment);
                    GcPlan {
                        scenario: GcScenario::PinnedEpochExpiry,
                        action: GcAction::MoveLiveBytes {
                            source_segment_id: segment.segment_id(),
                            routes,
                        },
                        copied_bytes: live.bytes,
                        expected_reclaim_bytes: garbage_bytes,
                        score: score_rewrite(garbage_bytes, live.bytes, 1_750),
                    }
                }
            })
            .collect()
    }

    fn route_segment_live_bytes(
        &self,
        snapshot: &GcSnapshot,
        segment: &SegmentSnapshot,
    ) -> Vec<RouteEstimate> {
        let mut routes = Vec::new();

        let stable_lifetimes = self.segment_lifetimes_stable(&segment.summary);
        let clock_expiry_epoch = snapshot.clock_expiry_epoch();
        for (epoch, bucket) in &segment.summary.future_epoch_histogram {
            if bucket.bytes == 0 || bucket.refs == 0 {
                continue;
            }
            // Dead by the clock: the copy path skips these records, so they need no route.
            if clock_expiry_epoch.is_some_and(|cutoff| *epoch <= cutoff) {
                continue;
            }
            let destination_class = if stable_lifetimes
                && self.exact_epoch_bucket_is_useful(snapshot.current_epoch, *epoch, bucket.bytes)
            {
                DestinationClass::ExactEpoch(*epoch)
            } else {
                DestinationClass::Spillover
            };
            routes.push(RouteEstimate {
                source_segment_id: segment.segment_id(),
                end_epoch: Some(*epoch),
                destination_class,
                refs: bucket.refs,
                bytes: bucket.bytes,
            });
        }

        if segment.summary.unknown_lifetime_bytes > 0 {
            let destination_class = DestinationClass::Spillover;
            routes.push(RouteEstimate {
                source_segment_id: segment.segment_id(),
                end_epoch: None,
                destination_class,
                refs: segment.summary.unknown_lifetime_ref_count,
                bytes: segment.summary.unknown_lifetime_bytes,
            });
        }

        routes
    }

    fn l0_rewrite_useful_bytes(&self, snapshot: &GcSnapshot, segment: &SegmentSnapshot) -> u64 {
        segment
            .summary
            .future_epoch_histogram
            .iter()
            .filter(|(epoch, bucket)| {
                bucket.bytes > 0
                    && bucket.refs > 0
                    && self.l0_epoch_bucket_is_useful(snapshot.current_epoch, **epoch)
            })
            .map(|(_, bucket)| bucket.bytes)
            .sum()
    }

    fn l0_rewrite_is_useful(&self, live_bytes: u64, useful_bytes: u64) -> bool {
        useful_bytes > 0
            && ratio_bps(useful_bytes, live_bytes) >= self.config.min_l0_rewrite_useful_ratio_bps
    }

    fn l0_epoch_bucket_is_useful(&self, current_epoch: Epoch, end_epoch: Epoch) -> bool {
        end_epoch > current_epoch
            && end_epoch.saturating_sub(current_epoch) >= self.config.min_l0_rewrite_epoch_distance
    }

    fn exact_epoch_bucket_is_useful(
        &self,
        current_epoch: Epoch,
        end_epoch: Epoch,
        bucket_bytes: u64,
    ) -> bool {
        end_epoch > current_epoch
            && end_epoch.saturating_sub(current_epoch) >= self.config.min_exact_epoch_distance
            && bucket_bytes >= self.config.min_exact_epoch_bucket_bytes
    }

    fn segment_lifetimes_stable(&self, summary: &SegmentGcSummary) -> bool {
        summary
            .extension_count_histogram
            .keys()
            .all(|count| *count <= self.config.max_exact_epoch_extension_count)
    }
}

/// One source that cleared the DeadRef gates, before it is turned into a plan or packed.
#[derive(Debug)]
struct DeadRefCandidate {
    source_segment_id: SegmentId,
    routes: Vec<RouteEstimate>,
    copied_bytes: u64,
    reclaim_bytes: u64,
}

impl DeadRefCandidate {
    fn score(&self) -> i128 {
        score_rewrite(self.reclaim_bytes, self.copied_bytes, 2_000)
    }

    fn into_plan(self) -> GcPlan {
        let score = self.score();
        GcPlan {
            scenario: GcScenario::DeadRef,
            action: GcAction::MoveLiveBytes {
                source_segment_id: self.source_segment_id,
                routes: self.routes,
            },
            copied_bytes: self.copied_bytes,
            expected_reclaim_bytes: self.reclaim_bytes,
            score,
        }
    }
}

/// Turns a non-empty pack of DeadRef candidates into one plan. A pack of one keeps the
/// single-source action, so a lone candidate plans exactly as it does without packing.
fn dead_ref_pack_plan(mut pack: Vec<DeadRefCandidate>) -> GcPlan {
    if pack.len() == 1 {
        return pack.remove(0).into_plan();
    }
    let copied_bytes = pack
        .iter()
        .fold(0_u64, |total, c| total.saturating_add(c.copied_bytes));
    let expected_reclaim_bytes = pack
        .iter()
        .fold(0_u64, |total, c| total.saturating_add(c.reclaim_bytes));
    GcPlan {
        scenario: GcScenario::DeadRef,
        action: GcAction::MoveLiveBytesFromSources {
            routes: pack.into_iter().flat_map(|c| c.routes).collect(),
        },
        copied_bytes,
        expected_reclaim_bytes,
        score: score_rewrite(expected_reclaim_bytes, copied_bytes, 2_000),
    }
}

fn garbage_ratio_bps(summary: &SegmentGcSummary) -> u16 {
    ratio_bps(summary.garbage_bytes(), summary.total_bytes)
}

fn ratio_bps(numerator: u64, denominator: u64) -> u16 {
    if denominator == 0 {
        return 0;
    }
    let ratio = numerator.saturating_mul(10_000) / denominator;
    ratio.min(u64::from(u16::MAX)) as u16
}

fn score_rewrite(reclaim_bytes: u64, copied_bytes: u64, weight: i128) -> i128 {
    let copy_penalty = i128::from(copied_bytes.max(1));
    i128::from(reclaim_bytes) * weight / copy_penalty
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_types::{EpochBucket, ShardKey, VolumeId};

    const SHARD: ShardKey = ShardKey {
        id: 0,
        generation: 0,
    };
    const VOLUME: VolumeId = 0;

    fn planner() -> GcPlanner {
        GcPlanner::new(GcPlannerConfig {
            max_copy_bytes_per_plan: 1_000,
            max_l0_copy_bytes_per_plan: 1_000,
            min_l0_rewrite_epoch_distance: 2,
            min_l0_rewrite_useful_ratio_bps: 6_600,
            min_reclaim_bytes: 100,
            min_garbage_ratio_bps: 5000,
            min_exact_epoch_bucket_bytes: 50,
            min_exact_epoch_distance: 1,
            max_exact_epoch_extension_count: 1,
            min_join_output_bytes: 100,
            max_join_sources: 4,
            max_dead_ref_sources: 1,
        })
    }

    fn segment_state(
        segment_id: SegmentId,
        placement_class: PlacementClass,
        state: SegmentFileState,
        max_lsn: Option<StrataLsn>,
    ) -> SegmentState {
        SegmentState {
            owner: SegmentOwner::Shard(SHARD),
            segment_id,
            volume_id: VOLUME,
            path: format!("{segment_id}.data"),
            placement_class,
            state,
            write_offset: 1_000,
            durable_offset: 1_000,
            min_lsn: Some(1),
            max_lsn,
            sealed_before_lsn: None,
            sealed_len: Some(1_000),
            sealed_sha256: None,
        }
    }

    fn sealed_segment(
        segment_id: SegmentId,
        placement_class: PlacementClass,
        summary: SegmentGcSummary,
    ) -> SegmentSnapshot {
        SegmentSnapshot {
            state: segment_state(
                segment_id,
                placement_class,
                SegmentFileState::Sealed,
                Some(10),
            ),
            summary,
            claimed: false,
        }
    }

    fn summary(total: u64, live: u64, retired: u64) -> SegmentGcSummary {
        SegmentGcSummary {
            total_bytes: total,
            live_bytes: live,
            retired_bytes: retired,
            live_ref_count: u64::from(live > 0),
            ..SegmentGcSummary::default()
        }
    }

    fn add_epoch_bucket(summary: &mut SegmentGcSummary, epoch: Epoch, bytes: u64, refs: u64) {
        summary
            .future_epoch_histogram
            .insert(epoch, EpochBucket { refs, bytes });
        summary.min_live_end_epoch = summary.future_epoch_histogram.keys().next().copied();
        summary.max_live_end_epoch = summary.future_epoch_histogram.keys().next_back().copied();
        summary.extension_count_histogram.insert(0, refs);
    }

    fn snapshot(segments: Vec<SegmentSnapshot>) -> GcSnapshot {
        GcSnapshot {
            current_epoch: 10,
            expiry_accounted_epoch: Some(10),
            writes_merged_epoch: Some(10),
            lifecycle_accounted_lsn: Some(10),
            published_lsn: 10,
            segments,
        }
    }

    #[test]
    fn planner_prefers_empty_delete() {
        let empty = sealed_segment(1, PlacementClass::ExactEpoch(20), summary(500, 0, 500));
        let plan = planner().plan(&snapshot(vec![empty])).unwrap();

        assert_eq!(plan.scenario, GcScenario::EmptyDelete);
        assert_eq!(
            plan.action,
            GcAction::DeleteSegments {
                segment_ids: vec![1]
            }
        );
        assert_eq!(plan.copied_bytes, 0);
        assert_eq!(plan.expected_reclaim_bytes, 500);
    }

    #[test]
    fn planner_batches_all_empty_deletes() {
        let first = sealed_segment(1, PlacementClass::ExactEpoch(20), summary(500, 0, 500));
        let second = sealed_segment(2, PlacementClass::ExactEpoch(20), summary(700, 0, 700));
        let plan = planner().plan(&snapshot(vec![second, first])).unwrap();

        assert_eq!(plan.scenario, GcScenario::EmptyDelete);
        assert_eq!(
            plan.action,
            GcAction::DeleteSegments {
                segment_ids: vec![1, 2]
            }
        );
        assert_eq!(plan.copied_bytes, 0);
        assert_eq!(plan.expected_reclaim_bytes, 1_200);
    }

    #[test]
    fn planner_fences_relocating_source_until_it_is_empty() {
        let mut relocating = sealed_segment(1, PlacementClass::Spillover, summary(1_000, 100, 900));
        relocating.state.state = SegmentFileState::GcRelocating;

        assert!(
            planner()
                .plan(&snapshot(vec![relocating.clone()]))
                .is_none()
        );

        relocating.summary = summary(1_000, 0, 1_000);
        let plan = planner().plan(&snapshot(vec![relocating])).unwrap();
        assert_eq!(plan.scenario, GcScenario::EmptyDelete);
        assert_eq!(
            plan.action,
            GcAction::DeleteSegments {
                segment_ids: vec![1]
            }
        );
    }

    #[test]
    fn dead_ref_routes_known_lifetime_to_exact_epoch_destination_class() {
        let mut segment_summary = summary(1_000, 100, 900);
        add_epoch_bucket(&mut segment_summary, 50, 100, 1);
        let snapshot = snapshot(vec![sealed_segment(
            1,
            PlacementClass::Spillover,
            segment_summary,
        )]);

        let plan = planner().plan(&snapshot).unwrap();

        assert_eq!(plan.scenario, GcScenario::DeadRef);
        let GcAction::MoveLiveBytes { routes, .. } = &plan.action else {
            panic!("expected move action");
        };
        assert_eq!(routes.len(), 1);
        assert_eq!(
            routes[0].destination_class,
            DestinationClass::ExactEpoch(50)
        );
    }

    #[test]
    fn l0_routes_small_accounted_unknown_tail_to_spillover() {
        let mut segment_summary = summary(200, 200, 0);
        add_epoch_bucket(&mut segment_summary, 20, 150, 3);
        segment_summary.unknown_lifetime_bytes = 50;
        segment_summary.unknown_lifetime_ref_count = 1;
        let plan = planner()
            .plan(&snapshot(vec![sealed_segment(
                1,
                PlacementClass::Ingest,
                segment_summary,
            )]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::L0Compaction);
        let GcAction::MoveLiveBytes { routes, .. } = &plan.action else {
            panic!("expected move action");
        };
        let unknown = routes
            .iter()
            .find(|route| route.end_epoch.is_none())
            .unwrap();
        assert_eq!(unknown.destination_class, DestinationClass::Spillover);
    }

    #[test]
    fn l0_waits_for_lifetime_accounting_before_routing_unknown_bytes() {
        let mut segment_summary = summary(200, 200, 0);
        segment_summary.unknown_lifetime_bytes = 200;
        segment_summary.unknown_lifetime_ref_count = 2;
        let segment = sealed_segment(1, PlacementClass::Ingest, segment_summary);
        let mut snapshot = snapshot(vec![segment]);

        snapshot.lifecycle_accounted_lsn = Some(9);
        assert!(planner().plan(&snapshot).is_none());

        snapshot.lifecycle_accounted_lsn = Some(10);
        assert_eq!(
            planner().plan(&snapshot).unwrap().scenario,
            GcScenario::L0Compaction
        );
    }

    #[test]
    fn l0_known_lifetimes_do_not_wait_for_full_accounting_frontier() {
        let mut segment_summary = summary(200, 200, 0);
        add_epoch_bucket(&mut segment_summary, 20, 200, 2);
        let segment = sealed_segment(1, PlacementClass::Ingest, segment_summary);
        let mut snapshot = snapshot(vec![segment]);
        snapshot.lifecycle_accounted_lsn = None;

        assert_eq!(
            planner().plan(&snapshot).unwrap().scenario,
            GcScenario::L0Compaction
        );
    }

    #[test]
    fn l0_uses_dedicated_copy_cap() {
        let planner = GcPlanner::new(GcPlannerConfig {
            max_copy_bytes_per_plan: 1_000,
            max_l0_copy_bytes_per_plan: 2_000,
            min_l0_rewrite_epoch_distance: 2,
            min_l0_rewrite_useful_ratio_bps: 6_600,
            min_reclaim_bytes: 100,
            min_garbage_ratio_bps: 5000,
            min_exact_epoch_bucket_bytes: 50,
            min_exact_epoch_distance: 1,
            max_exact_epoch_extension_count: 1,
            min_join_output_bytes: 100,
            max_join_sources: 4,
            max_dead_ref_sources: 1,
        });
        let mut segment_summary = summary(2_000, 1_500, 0);
        add_epoch_bucket(&mut segment_summary, 20, 1_500, 1);
        let plan = planner
            .plan(&snapshot(vec![sealed_segment(
                1,
                PlacementClass::Ingest,
                segment_summary,
            )]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::L0Compaction);
        assert_eq!(plan.copied_bytes, 1_500);
    }

    #[test]
    fn l0_reclassifies_segment_when_live_bytes_are_too_close_to_expiry() {
        let mut segment_summary = summary(1_000, 1_000, 0);
        add_epoch_bucket(&mut segment_summary, 11, 900, 9);
        add_epoch_bucket(&mut segment_summary, 20, 100, 1);

        assert_eq!(
            planner()
                .plan(&snapshot(vec![sealed_segment(
                    1,
                    PlacementClass::Ingest,
                    segment_summary,
                )]))
                .unwrap()
                .action,
            GcAction::ReclassifySegments {
                segment_ids: vec![1],
                placement_class: PlacementClass::Spillover,
            }
        );
    }

    #[test]
    fn l0_accepts_segment_when_all_live_bytes_have_retention_value() {
        let mut segment_summary = summary(1_000, 1_000, 0);
        add_epoch_bucket(&mut segment_summary, 20, 1_000, 10);
        let plan = planner()
            .plan(&snapshot(vec![sealed_segment(
                1,
                PlacementClass::Ingest,
                segment_summary,
            )]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::L0Compaction);
    }

    #[test]
    fn l0_reclassifies_mixed_segment_to_avoid_moving_near_expiry_bytes() {
        let mut segment_summary = summary(1_000, 1_000, 0);
        add_epoch_bucket(&mut segment_summary, 11, 350, 3);
        add_epoch_bucket(&mut segment_summary, 20, 650, 7);

        assert_eq!(
            planner()
                .plan(&snapshot(vec![sealed_segment(
                    1,
                    PlacementClass::Ingest,
                    segment_summary,
                )]))
                .unwrap()
                .action,
            GcAction::ReclassifySegments {
                segment_ids: vec![1],
                placement_class: PlacementClass::Spillover,
            }
        );
    }

    #[test]
    fn l0_rewrites_when_sixty_six_percent_of_live_bytes_are_far() {
        let mut segment_summary = summary(1_000, 1_000, 0);
        add_epoch_bucket(&mut segment_summary, 11, 340, 3);
        add_epoch_bucket(&mut segment_summary, 20, 660, 7);

        let plan = planner()
            .plan(&snapshot(vec![sealed_segment(
                1,
                PlacementClass::Ingest,
                segment_summary,
            )]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::L0Compaction);
        assert!(matches!(plan.action, GcAction::MoveLiveBytes { .. }));
    }

    #[test]
    fn l0_allows_tiny_near_expiry_tail() {
        let mut segment_summary = summary(1_000, 1_000, 0);
        add_epoch_bucket(&mut segment_summary, 11, 1, 1);
        add_epoch_bucket(&mut segment_summary, 20, 999, 999);
        let plan = planner()
            .plan(&snapshot(vec![sealed_segment(
                1,
                PlacementClass::Ingest,
                segment_summary,
            )]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::L0Compaction);
    }

    #[test]
    fn l0_reclassifies_accounted_unknown_lifetime_bytes_without_copying() {
        let mut segment_summary = summary(1_000, 1_000, 0);
        segment_summary.unknown_lifetime_bytes = 1_000;
        segment_summary.unknown_lifetime_ref_count = 10;
        let plan = planner()
            .plan(&snapshot(vec![sealed_segment(
                1,
                PlacementClass::Ingest,
                segment_summary,
            )]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::L0Compaction);
        assert_eq!(plan.copied_bytes, 0);
        assert_eq!(
            plan.action,
            GcAction::ReclassifySegments {
                segment_ids: vec![1],
                placement_class: PlacementClass::Spillover,
            }
        );
    }

    #[test]
    fn dead_ref_still_uses_general_copy_cap() {
        let planner = GcPlanner::new(GcPlannerConfig {
            max_copy_bytes_per_plan: 1_000,
            max_l0_copy_bytes_per_plan: 2_000,
            min_l0_rewrite_epoch_distance: 2,
            min_l0_rewrite_useful_ratio_bps: 6_600,
            min_reclaim_bytes: 100,
            min_garbage_ratio_bps: 5000,
            min_exact_epoch_bucket_bytes: 50,
            min_exact_epoch_distance: 1,
            max_exact_epoch_extension_count: 1,
            min_join_output_bytes: 100,
            max_join_sources: 4,
            max_dead_ref_sources: 1,
        });
        let mut segment_summary = summary(3_000, 1_500, 1_500);
        add_epoch_bucket(&mut segment_summary, 50, 1_500, 1);

        assert!(
            planner
                .plan(&snapshot(vec![sealed_segment(
                    1,
                    PlacementClass::Spillover,
                    segment_summary,
                )]))
                .is_none()
        );
    }

    /// A spillover segment whose live bytes all have an unknown lifetime, as on a workload that
    /// deletes explicitly: its only route is to spillover.
    fn unknown_lifetime_segment(segment_id: SegmentId, total: u64, live: u64) -> SegmentSnapshot {
        let mut segment_summary = summary(total, live, total - live);
        segment_summary.unknown_lifetime_bytes = live;
        segment_summary.unknown_lifetime_ref_count = 1;
        sealed_segment(segment_id, PlacementClass::Spillover, segment_summary)
    }

    fn packing_planner(max_dead_ref_sources: usize) -> GcPlanner {
        GcPlanner::new(GcPlannerConfig {
            max_dead_ref_sources,
            ..planner().config().clone()
        })
    }

    fn plan_sources(plan: &GcPlan) -> Vec<SegmentId> {
        match &plan.action {
            GcAction::MoveLiveBytes {
                source_segment_id, ..
            } => vec![*source_segment_id],
            GcAction::MoveLiveBytesFromSources { routes } => {
                routes.iter().map(|route| route.source_segment_id).collect()
            }
            other => panic!("not a copy action: {other:?}"),
        }
    }

    #[test]
    fn dead_ref_plans_one_source_each_by_default() {
        let plans = planner().plans(&snapshot(vec![
            unknown_lifetime_segment(1, 400, 100),
            unknown_lifetime_segment(2, 400, 150),
            unknown_lifetime_segment(3, 400, 200),
        ]));

        assert_eq!(plans.len(), 3);
        for (plan, source) in plans.iter().zip([1, 2, 3]) {
            assert_eq!(plan.scenario, GcScenario::DeadRef);
            assert!(matches!(plan.action, GcAction::MoveLiveBytes { .. }));
            assert_eq!(plan_sources(plan), vec![source]);
        }
    }

    #[test]
    fn dead_ref_packs_sources_best_first_up_to_the_source_limit() {
        // Listed worst first: packing must order by score, not by position in the snapshot.
        let plans = packing_planner(2).plans(&snapshot(vec![
            unknown_lifetime_segment(3, 400, 200),
            unknown_lifetime_segment(2, 400, 150),
            unknown_lifetime_segment(1, 400, 100),
        ]));

        assert_eq!(plans.len(), 2);
        let packed = &plans[0];
        assert_eq!(packed.scenario, GcScenario::DeadRef);
        assert!(matches!(
            packed.action,
            GcAction::MoveLiveBytesFromSources { .. }
        ));
        assert_eq!(plan_sources(packed), vec![1, 2]);
        assert_eq!(packed.copied_bytes, 250);
        assert_eq!(packed.expected_reclaim_bytes, 550);
        // The executor's route table accepts the pack and routes each source's live bytes.
        let selector = crate::GcCopySelector::new(packed).unwrap();
        assert_eq!(selector.expected_bytes(), 250);
        for source in [1, 2] {
            assert_eq!(
                selector.destination_for(source, None),
                Some(DestinationClass::Spillover)
            );
        }
        assert_eq!(selector.destination_for(3, None), None);

        // The source left over keeps the single-source action.
        assert!(matches!(plans[1].action, GcAction::MoveLiveBytes { .. }));
        assert_eq!(plan_sources(&plans[1]), vec![3]);
        assert_eq!(plans[1].copied_bytes, 200);
    }

    #[test]
    fn dead_ref_pack_stays_within_the_copy_cap() {
        // The cap is 1,000 bytes: two sources of 400 live bytes fit, a third does not.
        let plans = packing_planner(8).plans(&snapshot(vec![
            unknown_lifetime_segment(1, 1_000, 400),
            unknown_lifetime_segment(2, 1_000, 400),
            unknown_lifetime_segment(3, 1_000, 400),
        ]));

        assert_eq!(plans.len(), 2);
        assert_eq!(plan_sources(&plans[0]), vec![1, 2]);
        assert_eq!(plans[0].copied_bytes, 800);
        assert_eq!(plan_sources(&plans[1]), vec![3]);
    }

    #[test]
    fn dead_ref_pack_skips_claimed_and_ineligible_sources() {
        let mut claimed = unknown_lifetime_segment(1, 400, 100);
        claimed.claimed = true;
        // Below the 50% garbage gate.
        let too_live = unknown_lifetime_segment(2, 400, 300);
        let plans = packing_planner(4).plans(&snapshot(vec![
            claimed,
            too_live,
            unknown_lifetime_segment(3, 400, 100),
            unknown_lifetime_segment(4, 400, 100),
        ]));

        assert_eq!(plans.len(), 1);
        assert_eq!(plan_sources(&plans[0]), vec![3, 4]);
    }

    #[test]
    fn join_multiple_fully_drains_sources_with_one_common_live_epoch() {
        let mut left_summary = summary(300, 100, 200);
        add_epoch_bucket(&mut left_summary, 40, 100, 1);
        let mut right_summary = summary(300, 120, 180);
        add_epoch_bucket(&mut right_summary, 40, 120, 1);

        let plan = planner()
            .plan(&snapshot(vec![
                sealed_segment(1, PlacementClass::ExactEpoch(30), left_summary),
                sealed_segment(2, PlacementClass::ExactEpoch(35), right_summary),
            ]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::JoinMultiple);
        let GcAction::MoveLiveBytesFromSources { routes } = &plan.action else {
            panic!("expected join action");
        };
        assert_eq!(routes.len(), 2);
        assert!(routes.iter().all(|route| route.end_epoch == Some(40)));
        assert_eq!(plan.copied_bytes, 220);
        assert_eq!(plan.expected_reclaim_bytes, 380);
    }

    #[test]
    fn join_multiple_rejects_a_source_with_other_live_epochs() {
        let mut mixed_summary = summary(200, 200, 0);
        add_epoch_bucket(&mut mixed_summary, 40, 100, 1);
        add_epoch_bucket(&mut mixed_summary, 50, 100, 1);
        mixed_summary.live_ref_count = 2;
        let mut pure_summary = summary(120, 120, 0);
        add_epoch_bucket(&mut pure_summary, 40, 120, 1);

        assert!(
            planner()
                .plan(&snapshot(vec![
                    sealed_segment(1, PlacementClass::Spillover, mixed_summary),
                    sealed_segment(2, PlacementClass::Spillover, pure_summary),
                ]))
                .is_none()
        );
    }

    #[test]
    fn pinned_epoch_expiry_reclassifies_when_copy_is_too_expensive() {
        let mut segment_summary = summary(2_000, 1_500, 0);
        add_epoch_bucket(&mut segment_summary, 30, 1_500, 3);
        let plan = planner()
            .plan(&snapshot(vec![sealed_segment(
                1,
                PlacementClass::ExactEpoch(9),
                segment_summary,
            )]))
            .unwrap();

        assert_eq!(plan.scenario, GcScenario::PinnedEpochExpiry);
        assert_eq!(
            plan.action,
            GcAction::ReclassifySegment {
                segment_id: 1,
                placement_class: PlacementClass::Spillover,
            }
        );
        assert_eq!(plan.copied_bytes, 0);
    }

    #[test]
    fn pinned_epoch_waits_for_expiry_accounting_frontier() {
        let mut segment_summary = summary(2_000, 1_500, 0);
        add_epoch_bucket(&mut segment_summary, 30, 1_500, 3);
        let segment = sealed_segment(1, PlacementClass::ExactEpoch(9), segment_summary);

        // `current_epoch` alone used to create an eager reclassification here. With no write
        // frontier the 1,500 bytes may still include records whose pre-expiry extension has not
        // been merged, so the planner must leave the exact-epoch segment alone.
        let mut unaccounted = snapshot(vec![segment.clone()]);
        unaccounted.writes_merged_epoch = None;
        assert!(planner().plan(&unaccounted).is_none());

        // A frontier behind the physical directory is equally insufficient: writes merged through
        // epoch 8 say nothing about extensions racing the transition that made ExactEpoch(9)
        // eligible.
        unaccounted.writes_merged_epoch = Some(8);
        assert!(planner().plan(&unaccounted).is_none());

        unaccounted.writes_merged_epoch = Some(9);
        assert_eq!(
            planner().plan(&unaccounted).unwrap().scenario,
            GcScenario::PinnedEpochExpiry
        );
    }

    #[test]
    fn unpublished_liveness_blocks_full_source_planning() {
        let mut segment = sealed_segment(1, PlacementClass::ExactEpoch(20), summary(500, 0, 500));
        segment.state.max_lsn = Some(11);
        let snapshot = GcSnapshot {
            current_epoch: 10,
            expiry_accounted_epoch: Some(10),
            writes_merged_epoch: Some(10),
            lifecycle_accounted_lsn: Some(10),
            published_lsn: 10,
            segments: vec![segment],
        };

        assert!(planner().plan(&snapshot).is_none());
    }

    #[test]
    fn clock_expiry_deletes_an_exact_epoch_segment_before_its_expired_events_arrive() {
        // The summary still counts every record live: no cold sweep has re-read the keys.
        let mut segment_summary = summary(1_000, 1_000, 0);
        segment_summary.live_ref_count = 4;
        add_epoch_bucket(&mut segment_summary, 9, 1_000, 4);
        let segment = sealed_segment(1, PlacementClass::ExactEpoch(9), segment_summary);

        // With the write frontier past the transition to 9, the bucket ending at 9 is dead by
        // the clock and the segment is empty, whatever the strict frontier says.
        let mut snapshot = snapshot(vec![segment.clone()]);
        snapshot.expiry_accounted_epoch = Some(3);
        let plan = planner().plan(&snapshot).unwrap();
        assert_eq!(plan.scenario, GcScenario::EmptyDelete);
        assert_eq!(
            plan.action,
            GcAction::DeleteSegments {
                segment_ids: vec![1]
            }
        );

        // Without the write frontier the per-record counters are all the planner may trust.
        snapshot.writes_merged_epoch = None;
        assert!(planner().plan(&snapshot).is_none());
    }

    #[test]
    fn clock_expiry_drains_only_the_extended_records_of_a_pinned_epoch() {
        let mut segment_summary = summary(1_000, 1_000, 0);
        segment_summary.live_ref_count = 4;
        add_epoch_bucket(&mut segment_summary, 9, 750, 3);
        add_epoch_bucket(&mut segment_summary, 30, 250, 1);
        let segment = sealed_segment(1, PlacementClass::ExactEpoch(9), segment_summary);

        let mut snapshot = snapshot(vec![segment]);
        snapshot.expiry_accounted_epoch = Some(3);
        let plan = planner().plan(&snapshot).unwrap();
        assert_eq!(plan.scenario, GcScenario::PinnedEpochExpiry);
        assert_eq!(plan.copied_bytes, 250);
        assert_eq!(plan.expected_reclaim_bytes, 750);
        let GcAction::MoveLiveBytes { routes, .. } = &plan.action else {
            panic!("pinned drain must copy the extended bytes");
        };
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].end_epoch, Some(30));
        assert_eq!(routes[0].bytes, 250);
    }
}
