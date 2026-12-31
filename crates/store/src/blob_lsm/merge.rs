//! The two LSM merge-operator entry points for Store blob state.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use super::format::{BlobMutation, BlobMutationWithLSN, BlobState, invalid};
use super::garbage::{emit_lifetime_change, terminal_garbage_record};
use super::reduce::reduce_patch_mutations;
use super::snapshot::BlobCompactionSnapshot;
use super::state::effective_lifecycle;
use crate::relocation::{RelocationEntry, RelocationScan, RelocationStore};
use core_types::{BlobKey, GarbageEvent};
use lsm::{
    GarbageRecord, MergeOperator, Result, StoredValue, StrataLsn, decode_value, encode_inline_value,
};

/// Materializes Store blob operations during reads and compaction.
pub struct BlobMerge;

impl MergeOperator for BlobMerge {
    fn merge(
        &self,
        key: &[u8],
        base: Option<&[u8]>,
        patches: &[(StrataLsn, &[u8])],
        emit: &mut dyn FnMut(GarbageRecord) -> Result<()>,
    ) -> Result<Option<Vec<u8>>> {
        let mut state = match base {
            Some(base) => match decode_value(base)? {
                StoredValue::Inline(bytes) => BlobState::decode(bytes)?,
                StoredValue::Blob { .. } => {
                    return Err(invalid("materialized blob state cannot be segment-backed"));
                }
            },
            None => BlobState::default(),
        };

        for mutation in decode_patches(patches)? {
            state.apply(key, mutation, emit)?;
        }

        Ok(Some(encode_inline_value(&state.encode()?)))
    }

    fn partial_merge(
        &self,
        key: &[u8],
        patches: &[(StrataLsn, &[u8])],
        emit: &mut dyn FnMut(GarbageRecord) -> Result<()>,
    ) -> Result<Option<Vec<u8>>> {
        partial_merge_blob(key, patches, None, &[], emit)
    }
}

fn partial_merge_blob(
    key: &[u8],
    patches: &[(StrataLsn, &[u8])],
    snapshot: Option<&BlobCompactionSnapshot>,
    relocations: &[RelocationEntry],
    emit: &mut dyn FnMut(GarbageRecord) -> Result<()>,
) -> Result<Option<Vec<u8>>> {
    let decoded = decode_patches(patches)?;
    let mutations = reduce_patch_mutations(key, decoded.clone(), snapshot, relocations, emit)?;
    if patches.len() < 2 && mutations == decoded {
        return Ok(None);
    }
    Ok(Some(encode_inline_value(
        &BlobMutationWithLSN::encode_batch(&mutations)?,
    )))
}

pub(crate) struct BlobMergeWithRelocations {
    relocations: Option<Mutex<RelocationScan>>,
    /// Where a tier merge, which carries no scan, finds the current copy of a record it retires.
    moved_copies: Option<Arc<RelocationStore>>,
    snapshot: BlobCompactionSnapshot,
    healed_references: AtomicU64,
}

impl BlobMergeWithRelocations {
    pub(crate) fn new(
        relocations: Option<RelocationScan>,
        snapshot: BlobCompactionSnapshot,
    ) -> Self {
        Self {
            relocations: relocations
                .filter(|relocations| relocations.current().is_some())
                .map(Mutex::new),
            moved_copies: None,
            snapshot,
            healed_references: AtomicU64::new(0),
        }
    }

    /// The operator of a tier merge. It heals nothing, so it needs a relocation only for a record
    /// it retires. One point lookup for each of those is far cheaper than scanning every
    /// relocation in the partition's key range.
    pub(crate) fn for_tier(
        moved_copies: Option<Arc<RelocationStore>>,
        snapshot: BlobCompactionSnapshot,
    ) -> Self {
        Self {
            moved_copies,
            ..Self::new(None, snapshot)
        }
    }

    pub(crate) fn healed_references(&self) -> u64 {
        self.healed_references.load(Ordering::Relaxed)
    }

    fn relocations_for_key(&self, key: &[u8]) -> Result<Vec<RelocationEntry>> {
        let Some(relocations) = &self.relocations else {
            return Ok(Vec::new());
        };
        let mut relocations = relocations
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        while relocations
            .current()
            .is_some_and(|relocation| relocation.key.as_bytes() < key)
        {
            relocations
                .advance()
                .map_err(|error| invalid(format!("relocation scan failed: {error}")))?;
        }
        let mut entries = Vec::new();
        while let Some(relocation) = relocations
            .current()
            .filter(|relocation| relocation.key.as_bytes() == key)
        {
            entries.push(relocation.clone());
            relocations
                .advance()
                .map_err(|error| invalid(format!("relocation scan failed: {error}")))?;
        }
        Ok(entries)
    }

    /// Relocations of the payloads that folding `patches` retires.
    ///
    /// A lookup may see a move newer than the pass's relocation view. That is fine: the pass
    /// redirects its events along any later move when it publishes, starting from this copy.
    fn relocations_of_retired(
        &self,
        moved_copies: &RelocationStore,
        key: &[u8],
        patches: &[(StrataLsn, &[u8])],
    ) -> Result<Vec<RelocationEntry>> {
        let mutations = decode_patches(patches)?;
        // Only a write or a delete after the put retires it. Most keys have neither.
        let writes = mutations
            .iter()
            .filter(|write| !matches!(write.mutation, BlobMutation::SetLifetime { .. }))
            .count();
        if writes < 2 {
            return Ok(Vec::new());
        }
        let mut retired = Vec::new();
        reduce_patch_mutations(
            key,
            mutations.clone(),
            Some(&self.snapshot),
            &[],
            &mut |garbage| {
                if let GarbageEvent::Retired { record } = garbage.event {
                    retired.push(record);
                }
                Ok(())
            },
        )?;
        let mut relocations = Vec::new();
        if retired.is_empty() {
            return Ok(relocations);
        }
        let key = BlobKey::new(key.to_vec()).map_err(|error| invalid(error.to_string()))?;
        for BlobMutationWithLSN { lsn, mutation } in mutations {
            let BlobMutation::Put {
                shard, record_ref, ..
            } = mutation
            else {
                continue;
            };
            if !retired.contains(&record_ref) {
                continue;
            }
            let moved = moved_copies
                .lookup(&key, shard, lsn)
                .map_err(|error| invalid(format!("relocation lookup failed: {error}")))?;
            if let Some(moved) = moved {
                relocations.push(RelocationEntry {
                    key: key.clone(),
                    shard,
                    payload_lsn: lsn,
                    publish_lsn: moved.publish_lsn,
                    to: moved.to,
                });
            }
        }
        Ok(relocations)
    }
}

impl MergeOperator for BlobMergeWithRelocations {
    fn merge_base(&self) -> bool {
        true
    }

    fn merge(
        &self,
        key: &[u8],
        base: Option<&[u8]>,
        patches: &[(StrataLsn, &[u8])],
        emit: &mut dyn FnMut(GarbageRecord) -> Result<()>,
    ) -> Result<Option<Vec<u8>>> {
        let relocations = self.relocations_for_key(key)?;
        // Remember relocations whose old physical ref entered this merge. If that ref disappears,
        // the destination was born dead and needs its own terminal event. An already-healed input
        // is retired by the normal blob mutation below and must not be retired a second time.
        let mut input_record_refs = BTreeMap::new();
        if !relocations.is_empty() {
            if let Some(base) = base {
                let StoredValue::Inline(bytes) = decode_value(base)? else {
                    return Err(invalid("materialized blob state cannot be segment-backed"));
                };
                for (shard, version) in BlobState::decode(bytes)?.versions {
                    input_record_refs.insert((shard, version.lsn), version.record_ref);
                }
            }
            for mutation in decode_patches(patches)? {
                match mutation.mutation {
                    BlobMutation::Put {
                        shard, record_ref, ..
                    } => {
                        input_record_refs.insert((shard, mutation.lsn), record_ref);
                    }
                    BlobMutation::SetLifetime { .. }
                    | BlobMutation::Tombstone { .. }
                    | BlobMutation::DeleteKey => {}
                }
            }
        }
        let Some(value) = BlobMerge.merge(key, base, patches, emit)? else {
            return Ok(None);
        };
        let StoredValue::Inline(bytes) = decode_value(&value)? else {
            return Err(invalid("materialized blob state cannot be segment-backed"));
        };
        let mut state = BlobState::decode(bytes)?;
        // A key whose lifetime ended at a transition this merge applied lost its versions to the
        // clock, not to a write. Its relocated copies carry the same end epoch in their own
        // segment summaries, so they need no retirement event either; emitting one per expired
        // relocated record would recreate the per-record expiry burst this design removes.
        let expired_by_clock = state.lifetime.is_some_and(|lifetime| {
            self.snapshot
                .expiry(lifetime.lifecycle.logical_end_epoch)
                .is_some()
        });
        // GC may activate before sweeping has learned a lifetime. Seed the current lifecycle
        // on the first healing of each moved reference, even when it predates activation.
        // Once healed, subsequent compactions do not repeat the hint.
        for relocation in relocations {
            let lifecycle = state
                .versions
                .get(&relocation.shard)
                .filter(|version| version.lsn == relocation.payload_lsn)
                .map(|version| effective_lifecycle(state.lifetime, version));
            if let Some(lifecycle) = lifecycle {
                let version = state
                    .versions
                    .get_mut(&relocation.shard)
                    .expect("matching relocation version was resolved above");
                if version.record_ref.len != relocation.to.len {
                    return Err(invalid("relocation changed the payload length"));
                }
                if version.record_ref != relocation.to {
                    version.record_ref = relocation.to;
                    self.healed_references.fetch_add(1, Ordering::Relaxed);
                    if let Some(lifecycle) = lifecycle {
                        emit_lifetime_change(
                            key,
                            relocation.publish_lsn,
                            *version,
                            None,
                            Some(lifecycle),
                            emit,
                        )?;
                    }
                }
            } else if input_record_refs
                .get(&(relocation.shard, relocation.payload_lsn))
                .is_some_and(|record_ref| *record_ref != relocation.to)
                && !expired_by_clock
            {
                // GC may conservatively publish a copy whose tombstone, overwrite, or expiry had
                // not reached the garbage log yet. The payload entered this merge and did not
                // survive it, so it is dead: retire the physical destination created by GC. When
                // GC moved it does not matter, not even if that was after the last flush. No
                // later pass will see this payload again.
                emit(terminal_garbage_record(
                    key,
                    relocation.publish_lsn,
                    relocation.to,
                    None,
                    GarbageEvent::Retired {
                        record: relocation.to,
                    },
                )?)?;
            }
        }

        state.prune_with_snapshot(key, &self.snapshot, emit)?;
        if state.versions.is_empty() && state.lifetime.is_none() {
            return Ok(None);
        }
        Ok(Some(encode_inline_value(&state.encode()?)))
    }

    fn partial_merge(
        &self,
        key: &[u8],
        patches: &[(StrataLsn, &[u8])],
        emit: &mut dyn FnMut(GarbageRecord) -> Result<()>,
    ) -> Result<Option<Vec<u8>>> {
        let relocations = match &self.moved_copies {
            Some(moved_copies) => self.relocations_of_retired(moved_copies, key, patches)?,
            None => self.relocations_for_key(key)?,
        };
        partial_merge_blob(key, patches, Some(&self.snapshot), &relocations, emit)
    }
}

pub(crate) fn decode_patches(patches: &[(StrataLsn, &[u8])]) -> Result<Vec<BlobMutationWithLSN>> {
    let mut mutations = Vec::new();
    for &(outer_lsn, encoded) in patches {
        match decode_value(encoded)? {
            StoredValue::Blob {
                metadata,
                record_ref,
            } => mutations.push(BlobMutationWithLSN {
                lsn: outer_lsn,
                mutation: BlobMutation::decode_put_metadata(metadata, record_ref)?,
            }),
            StoredValue::Inline(bytes) => {
                mutations.extend(BlobMutationWithLSN::decode_inline(outer_lsn, bytes)?);
            }
        }
    }
    mutations.sort_unstable_by_key(|mutation| mutation.lsn);
    for pair in mutations.windows(2) {
        if pair[0].lsn >= pair[1].lsn {
            return Err(invalid("patch mutation LSNs are not strictly increasing"));
        }
    }
    Ok(mutations)
}
