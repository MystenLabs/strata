//! Full-merge state-machine semantics: overwrites, tombstones, and read visibility.

use std::{num::NonZeroU32, sync::Arc};

use core_types::{BlobKey, BlobLifecycle, GarbageEvent};
use lsm::{Lsm, LsmOptions, Manifest, MergeOperator};

use crate::{
    blob_lsm::{BlobCompactionSnapshot, BlobMergeWithRelocations, BlobMutation},
    relocation::{RelocationEntry, RelocationStore},
};

use super::{inline_patch, merge, put_patch, record, shard};

#[test]
fn merge_keeps_one_version_per_shard_and_retires_overwrites() {
    let first = record(1, 10);
    let other = record(2, 20);
    let replacement = record(3, 30);
    let shard_a = shard(1, 1);
    let shard_b = shard(1, 2);
    let patches = [
        (1, put_patch(shard_a, 5, first)),
        (2, put_patch(shard_b, 5, other)),
        (3, put_patch(shard_a, 6, replacement)),
    ];

    let (state, garbage) = merge(&patches);

    assert_eq!(state.resolve(shard_a, 6).unwrap().0.record_ref, replacement);
    assert_eq!(state.resolve(shard_b, 6).unwrap().0.record_ref, other);
    assert_eq!(garbage.len(), 1);
    assert_eq!(garbage[0].event, GarbageEvent::Retired { record: first });
    assert_eq!(garbage[0].lsn, 3);
}

#[test]
fn tombstone_only_retires_its_shard() {
    let shard_a = shard(1, 1);
    let shard_b = shard(2, 1);
    let record_a = record(1, 10);
    let record_b = record(2, 20);
    let patches = [
        (1, put_patch(shard_a, 5, record_a)),
        (2, put_patch(shard_b, 5, record_b)),
        (3, inline_patch(BlobMutation::Tombstone { shard: shard_a })),
    ];

    let (state, garbage) = merge(&patches);

    assert!(state.resolve(shard_a, 5).is_none());
    assert_eq!(state.resolve(shard_b, 5).unwrap().0.record_ref, record_b);
    assert_eq!(garbage.len(), 1);
    assert_eq!(garbage[0].event, GarbageEvent::Retired { record: record_a });
    assert_eq!(garbage[0].lsn, 3);
}

#[test]
fn delete_key_retires_every_shard_and_clears_lifetime() {
    let shard_a = shard(1, 1);
    let shard_b = shard(2, 3);
    let record_a = record(1, 10);
    let record_b = record(2, 20);
    let after_delete = record(3, 30);
    let patches = [
        (
            1,
            inline_patch(BlobMutation::SetLifetime {
                logical_end_epoch: 10,
                current_epoch: 5,
            }),
        ),
        (2, put_patch(shard_a, 5, record_a)),
        (3, put_patch(shard_b, 5, record_b)),
        (4, inline_patch(BlobMutation::DeleteKey)),
        (5, put_patch(shard_a, 6, after_delete)),
    ];

    let (state, garbage) = merge(&patches);

    assert_eq!(state.versions.len(), 1);
    assert_eq!(state.versions[&shard_a].record_ref, after_delete);
    assert!(state.lifetime.is_none());
    assert!(state.resolve(shard_a, 6).unwrap().1.is_none());
    assert!(garbage.iter().any(|record| {
        record.lsn == 4 && record.event == GarbageEvent::Retired { record: record_a }
    }));
    assert!(garbage.iter().any(|record| {
        record.lsn == 4 && record.event == GarbageEvent::Retired { record: record_b }
    }));
}

#[test]
fn lifetime_expiry_and_tombstone_match_store_visibility() {
    let shard = shard(1, 1);
    let first = record(1, 10);
    let after_expiry = record(2, 20);
    let patches = [
        (1, put_patch(shard, 5, first)),
        (
            2,
            inline_patch(BlobMutation::SetLifetime {
                logical_end_epoch: 10,
                current_epoch: 5,
            }),
        ),
        (
            3,
            inline_patch(BlobMutation::SetLifetime {
                logical_end_epoch: 20,
                current_epoch: 10,
            }),
        ),
        (4, put_patch(shard, 10, after_expiry)),
    ];
    let (state, garbage) = merge(&patches);

    let (version, lifecycle) = state.resolve(shard, 10).unwrap();
    assert_eq!(version.record_ref, after_expiry);
    assert_eq!(lifecycle.unwrap().logical_end_epoch, 20);
    // The lifetime written at epoch 10, after the first one ended, retires the ended version;
    // it is a write, so it may say so per record, unlike an epoch transition.
    assert!(
        garbage.iter().any(
            |record| record.lsn == 3 && record.event == GarbageEvent::Retired { record: first }
        )
    );
    assert!(garbage.iter().any(|record| {
        record.event
            == GarbageEvent::SetLifecycle {
                record: after_expiry,
                lifecycle: Some(BlobLifecycle {
                    logical_end_epoch: 20,
                    extension_count: 0,
                }),
            }
    }));

    let tombstone = (5, inline_patch(BlobMutation::Tombstone { shard }));
    let mut all = patches.to_vec();
    all.push(tombstone);
    let (state, garbage) = merge(&all);
    assert!(state.resolve(shard, 10).is_none());
    assert!(garbage.iter().any(|record| record.event
        == GarbageEvent::Retired {
            record: after_expiry
        }));
}

#[test]
fn deferred_lifetime_keeps_only_versions_written_after_old_expiry() {
    let old_shard = shard(1, 1);
    let new_shard = shard(2, 1);
    let old = record(1, 10);
    let new = record(2, 20);
    let (state, _) = merge(&[
        (
            1,
            inline_patch(BlobMutation::SetLifetime {
                logical_end_epoch: 10,
                current_epoch: 5,
            }),
        ),
        (2, put_patch(old_shard, 5, old)),
        (4, put_patch(new_shard, 10, new)),
        (
            5,
            inline_patch(BlobMutation::SetLifetime {
                logical_end_epoch: 20,
                current_epoch: 10,
            }),
        ),
    ]);
    assert!(state.resolve(old_shard, 10).is_none());
    let (version, lifetime) = state.resolve(new_shard, 10).unwrap();
    assert_eq!(version.record_ref, new);
    assert_eq!(lifetime.unwrap().logical_end_epoch, 20);
}

/// GC moved a record whose delete it had not heard of, after the last memtable flush. The pass
/// that folds the put and the delete is the last to know the record, so it must retire the copy.
#[test]
fn merge_retires_a_dead_copy_that_was_moved_after_the_last_flush() {
    const FLUSHED_THROUGH: u64 = 5;
    const MOVED_AT: u64 = 8;

    let dir = tempfile::tempdir().unwrap();
    let shard = shard(1, 1);
    let source = record(2, 20);
    let destination = record(9, 90);
    let relocation = RelocationEntry {
        key: BlobKey::new(b"blob".to_vec()).unwrap(),
        shard,
        payload_lsn: 2,
        publish_lsn: MOVED_AT,
        to: destination,
    };
    let manifest = Manifest::empty("relocation-base-v1", "relocation-patch-v1", NonZeroU32::MIN);
    let lsm = Lsm::from_parts(
        dir.path().join("tables"),
        Arc::new(manifest),
        vec![(MOVED_AT, RelocationStore::lsm_mutation(1, &relocation))],
        Some(MOVED_AT),
        LsmOptions::default(),
    )
    .unwrap();
    let relocations = RelocationStore::new(Arc::new(lsm));
    let operator = BlobMergeWithRelocations::new(
        Some(relocations.scan(0, b"blob", b"blob", MOVED_AT).unwrap()),
        BlobCompactionSnapshot {
            materialized_through_lsn: FLUSHED_THROUGH,
            ..BlobCompactionSnapshot::default()
        },
    );
    let put = put_patch(shard, 5, source);
    let delete = inline_patch(BlobMutation::Tombstone { shard });

    let mut retired = Vec::new();
    let merged = operator
        .merge(
            b"blob",
            None,
            &[(2, put.as_slice()), (4, delete.as_slice())],
            &mut |garbage| {
                retired.push(garbage.event);
                Ok(())
            },
        )
        .unwrap();

    assert_eq!(merged, None);
    assert_eq!(
        retired,
        [
            GarbageEvent::Retired { record: source },
            GarbageEvent::Retired {
                record: destination
            },
        ]
    );
}
