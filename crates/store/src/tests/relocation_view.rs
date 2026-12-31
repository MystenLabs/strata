//! A blob pass, the garbage collector and the relocation tree must agree on where a record is.
//!
//! When a pass retires a record it aims a garbage event at the copy it knows. If the record moves
//! while the pass runs, the event has to follow it, or the new copy is counted live forever.
//! These tests stop one thread at a chosen point and let another go past it.

use std::sync::Weak;

use super::*;
use crate::maintenance::{LsmCompactor, RelocationViewStep};

const PATIENCE: Duration = Duration::from_secs(10);

/// Rewrites any sealed retention segment, whether or not it holds garbage.
fn eager_planner() -> GcPlanner {
    GcPlanner::new(GcPlannerConfig {
        min_reclaim_bytes: 0,
        min_garbage_ratio_bps: 0,
        ..GcPlannerConfig::default()
    })
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < PATIENCE, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(5));
    }
}

/// Copies the live record for its next move, without publishing it. Plans that move nothing, such
/// as deleting a segment the previous move emptied, are carried out on the way.
fn copy_for_next_move(store: &StandaloneStore) -> PreparedGcCopy {
    loop {
        let prepared = store.prepare_gc_plan(&eager_planner()).unwrap().unwrap();
        let copied = store.copy_prepared_gc_plan(prepared).unwrap();
        if !copied.copied_records.is_empty() {
            return copied;
        }
        store.publish_prepared_gc_copy(copied).unwrap();
    }
}

fn destination_of(published: &GcPublishResult, key: &BlobKey) -> RecordRef {
    let [record] = published.published_records.as_slice() else {
        panic!("expected one moved record: {published:?}");
    };
    assert_eq!(&record.source.key, key);
    record.to
}

/// A store that holds one live record, of the returned key, in a sealed retention segment.
fn open_with_one_record(dir: &Path) -> (StandaloneStore, BlobKey) {
    let mut cfg = config(dir, "default");
    cfg.segment_max_bytes = TEST_RECORD_LEN * 3 - 1;
    cfg.gc_workers_enabled = false;
    let store = try_open_standalone_store(cfg, StrataStoreMetrics::default()).unwrap();
    let dead = BlobKey::new(b"blob-a".to_vec()).unwrap();
    let key = BlobKey::new(b"blob-b".to_vec()).unwrap();
    let next = BlobKey::new(b"blob-c".to_vec()).unwrap();
    store.put(&dead, b"payload-a").unwrap();
    store.put(&key, b"payload-b").unwrap();
    let lsn = store.put(&next, b"payload-c").unwrap();
    store.sync().unwrap();
    wait_for_segment_state(store.index(), FIRST_SEGMENT_ID, SegmentFileState::Sealed);
    store.sync().unwrap();
    wait_for_lsm_gc(&store, lsn);
    let mut source = store
        .index()
        .get_segment_state(FIRST_SEGMENT_ID)
        .unwrap()
        .unwrap();
    source.placement_class = PlacementClass::Spillover;
    store.index().put_segment_state(&source).unwrap();
    let lsn = store.tombstone(&dead).unwrap();
    store.sync().unwrap();
    wait_for_lsm_gc(&store, lsn);
    wait_for_lsm_gc(&store, lsn);
    (store, key)
}

/// Moves the record, then deletes its key and waits until the delete is in a durable patch. The
/// caller holds the store's own compactor still, so no pass has seen either. Returns the new copy.
fn move_then_delete(store: &StandaloneStore, key: &BlobKey) -> RecordRef {
    let copied = copy_for_next_move(store);
    let copy = destination_of(&store.publish_prepared_gc_copy(copied).unwrap(), key);
    let deleted = store.tombstone(key).unwrap();
    store.sync().unwrap();
    wait_until("the delete to reach a patch", || {
        store.published_lsn().unwrap() >= deleted
            && store
                .lsm()
                .unwrap()
                .manifest()
                .materialized_through
                .is_some_and(|lsn| lsn >= deleted)
    });
    copy
}

/// A blob compactor over `store` that runs when the test says so. It has its own pause lock, so
/// it runs while the store's own compactor is paused.
fn compactor(store: &StandaloneStore) -> LsmCompactor {
    LsmCompactor {
        index: store.index().clone(),
        lsm: Weak::clone(&store.store.lsm),
        relocations: Arc::downgrade(&store.relocations),
        relocation_cache: Arc::downgrade(&store.relocation_cache),
        durable_relocation_lsn: Arc::clone(&store.durable_relocation_lsn),
        garbage_log_dir: garbage_log_dir(store.config()),
        compaction_pause_lock: Arc::default(),
        relocation_activations: Arc::clone(&store.relocation_activations),
        garbage_publish_lock: Arc::clone(&store.garbage_publish_lock),
        wake_rx: mpsc::channel().1,
        store_halt: store.store_halt.clone(),
        metrics: StrataStoreMetrics::default(),
        obsolete: Vec::new(),
        patch_bytes_floor: store.config().lsm_compaction_patch_bytes,
        sweep_credits: Default::default(),
        view_hook: None,
    }
}

/// Fails if the copy at `copy` is still counted live once every garbage event has been applied.
fn assert_retired(store: &StandaloneStore, copy: RecordRef) {
    let position = |name: &str| store.index().get_garbage_log_position(name).unwrap();
    wait_until("the garbage log to be swept", || {
        position(GARBAGE_LOG_HEAD) == position(GARBAGE_LOG_SWEEP_CURSOR)
    });
    let overlay = segment_overlay(store, copy.segment_id);
    assert_eq!(
        overlay.summary.live_bytes, 0,
        "the deleted record's current copy is still counted live"
    );
    assert!(gc_ranges_contain(&overlay.retired, copy));
}

/// A pass that starts while GC is publishing a move either reads the move or is told about it.
#[test]
fn a_pass_starting_during_a_gc_publication_does_not_lose_the_move() {
    let dir = tempdir().unwrap();
    let (store, key) = open_with_one_record(dir.path());
    // Declared after the store: dropping the store joins the compactor this lock holds still.
    let pause = Arc::clone(&store.compaction_pause_lock);
    let _paused = pause.write();
    let first_copy = move_then_delete(&store, &key);

    let copied = copy_for_next_move(&store);
    let pass = Arc::new(Mutex::new(None));
    *store.relocation_activations.after_record.0.lock().unwrap() = Some(Box::new({
        let mut compactor = compactor(&store);
        let lsm = store.lsm().unwrap();
        let pass = Arc::clone(&pass);
        move || {
            let (pinned_tx, pinned_rx) = mpsc::channel();
            compactor.view_hook = Some(Box::new(move |step| {
                if step == RelocationViewStep::Pinned {
                    pinned_tx.send(()).unwrap();
                }
            }));
            *pass.lock().unwrap() = Some(thread::spawn(move || {
                compactor.compact_partition(&lsm, 0, true)
            }));
            pinned_rx
                .recv_timeout(PATIENCE)
                .expect("the pass pins its view");
        }
    }));
    let second_copy = destination_of(&store.publish_prepared_gc_copy(copied).unwrap(), &key);
    let pass = pass.lock().unwrap().take().expect("the pass was started");
    pass.join().unwrap().unwrap();

    assert_ne!(first_copy.segment_id, second_copy.segment_id);
    assert_retired(&store, second_copy);
}

/// A tier merge folds patches without the base. It can hold a put whose record GC has already
/// moved, and the delete of that put: it is then the last to know the record.
#[test]
fn a_tier_merge_retires_the_current_copy_of_a_moved_record() {
    let dir = tempdir().unwrap();
    let mut cfg = config(dir.path(), "default");
    // One record per segment.
    cfg.segment_max_bytes = TEST_RECORD_LEN * 2 - 1;
    cfg.lsm_memtable_max_age = Duration::from_millis(20);
    cfg.gc_workers_enabled = false;
    let store = try_open_standalone_store(cfg, StrataStoreMetrics::default()).unwrap();
    // Declared after the store: dropping the store joins the compactors this lock holds still.
    let pause = Arc::clone(&store.compaction_pause_lock);
    let _paused = pause.write();
    let key = BlobKey::new(b"blob-a".to_vec()).unwrap();
    let flush = |lsn: StrataLsn| {
        store.sync().unwrap();
        wait_until("a patch", || {
            store.published_lsn().unwrap() >= lsn
                && store
                    .lsm()
                    .unwrap()
                    .manifest()
                    .materialized_through
                    .is_some_and(|through| through >= lsn)
        });
    };

    flush(store.put(&key, b"payload-a").unwrap());
    let next = BlobKey::new(b"blob-b".to_vec()).unwrap();
    flush(store.put(&next, b"payload-b").unwrap());
    wait_for_segment_state(store.index(), FIRST_SEGMENT_ID, SegmentFileState::Sealed);
    store.sync().unwrap();
    let mut source = store
        .index()
        .get_segment_state(FIRST_SEGMENT_ID)
        .unwrap()
        .unwrap();
    source.placement_class = PlacementClass::Spillover;
    store.index().put_segment_state(&source).unwrap();
    let copied = copy_for_next_move(&store);
    let copy = destination_of(&store.publish_prepared_gc_copy(copied).unwrap(), &key);
    flush(store.tombstone(&key).unwrap());
    let last = BlobKey::new(b"blob-c".to_vec()).unwrap();
    flush(store.put(&last, b"payload-c").unwrap());

    let lsm = store.lsm().unwrap();
    let patches = || lsm.manifest().partitions[&0].patches.len();
    assert_eq!(patches(), 4);
    let mut pass = compactor(&store);
    pass.compact_partition(&lsm, 0, false).unwrap();
    assert_eq!(patches(), 1, "the pass was a tier merge");
    pass.compact_partition(&lsm, 0, true).unwrap();
    assert_eq!(patches(), 0);

    assert_retired(&store, copy);
}
