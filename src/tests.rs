//! Tests that need the simulated filesystem.
use crate::codec::MAGIC;
use crate::sim::{explore, Gate, Rng, Sabotage, SimFs};
use crate::{is_uncertain, GroupLimits, Mutation, SharedStore, Store};
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn open(fs: &SimFs) -> io::Result<Store> {
    Store::open_on(Arc::new(fs.clone()))
}
fn put(key: &str, value: impl Into<Vec<u8>>) -> Vec<Mutation> {
    vec![Mutation::Put(key.as_bytes().to_vec(), value.into())]
}
fn seeds(default: u64) -> u64 {
    std::env::var("STRATA_SIM_SEEDS").map_or(default, |s| s.parse().unwrap())
}

#[test]
fn sim_crash_at_every_step() {
    let tally = explore(0..seeds(6), 14, 0, Sabotage::None);
    println!("power loss only: {tally}");
    assert_eq!(tally.violations, 0);
}

#[test]
fn sim_crash_at_every_step_with_io_errors() {
    let tally = explore(0..seeds(6), 14, 60, Sabotage::None);
    println!("power loss + I/O errors: {tally}");
    assert_eq!(tally.violations, 0);
}

/// A checker that never fails proves nothing. Each of these filesystems breaks
/// one thing the journal relies on, and each must be caught.
#[test]
fn sim_detects_broken_filesystems() {
    for sabotage in [
        Sabotage::IgnoreSync,
        Sabotage::IgnoreDirSync,
        Sabotage::IgnoreRewrite,
    ] {
        let tally = explore(0..6, 14, 60, sabotage);
        println!("{sabotage:?}: {tally}");
        assert!(tally.violations > 0, "{sabotage:?} went unnoticed");
    }
}

// The next four are the version 1 bugs the simulator found, as small cases.

#[test]
fn lost_sectors_in_unacknowledged_tail_do_not_brick_the_store() {
    let fs = SimFs::new(1);
    let mut store = open(&fs).unwrap();
    store.write_batch(put("kept", "yes")).unwrap();
    let boundary = store.stats().unwrap().log_bytes as usize;
    store.write_batch(put("lost", vec![7; 3000])).unwrap();
    let bytes = fs.contents("journal").unwrap();
    for sector in boundary / 512..bytes.len().div_ceil(512) {
        let mut torn = bytes.clone();
        let from = (sector * 512).max(boundary);
        let to = (sector * 512 + 512).min(bytes.len());
        torn[from..to].fill(0);
        let fs = SimFs::new(1);
        fs.install("journal", &torn);
        let store = open(&fs).unwrap();
        assert!(store.get(b"kept").unwrap().is_some());
        assert!(store.get(b"lost").unwrap().is_none());
    }
}

#[test]
fn state_recovered_after_failed_sync_is_really_durable() {
    for seed in 0..64 {
        let fs = SimFs::new(seed);
        let mut store = open(&fs).unwrap();
        fs.fail_next_sync();
        // Large enough that the later batch does not share all its sectors.
        let error = store.write_batch(put("maybe", [7; 3000])).unwrap_err();
        assert!(is_uncertain(&error));
        assert!(!is_uncertain(
            &store.write_batch(put("no", "x")).unwrap_err()
        ));
        drop(store);
        // Whatever this reopen shows, plus a later acknowledged batch, must
        // survive power loss even though the first sync dropped dirty pages.
        let mut store = open(&fs).unwrap();
        let seen = store.get(b"maybe").unwrap().is_some();
        store.write_batch(put("later", "y")).unwrap();
        let store = open(&fs.power_loss(seed)).unwrap();
        assert_eq!(store.get(b"maybe").unwrap().is_some(), seen);
        assert!(store.get(b"later").unwrap().is_some());
    }
}

#[test]
fn short_write_fails_the_commit_and_leaves_a_recoverable_tail() {
    for seed in 0..64 {
        let fs = SimFs::new(seed);
        let mut store = open(&fs).unwrap();
        fs.shorten_next_write();
        let error = store.write_batch(put("big", [7; 3000])).unwrap_err();
        assert!(is_uncertain(&error) && error.kind() == io::ErrorKind::WriteZero);
        let store = open(&fs.power_loss(seed)).unwrap();
        assert_eq!(store.stats().unwrap().sequence, 0);
    }
}

#[test]
fn torn_tail_whose_truncation_failed_to_sync_cannot_resurface() {
    for seed in 0..256 {
        let fs = SimFs::new(seed);
        let mut store = open(&fs).unwrap();
        fs.shorten_next_write();
        assert!(store.write_batch(put("torn", [7; 300])).is_err());
        drop(store);
        let tail = fs.contents("journal").unwrap();
        let fs = SimFs::new(seed);
        fs.install("journal", &tail);
        fs.fail_next_sync();
        assert!(open(&fs).is_err());
        let mut store = open(&fs).unwrap();
        fs.crash_at(2); // the new batch is written but never synced
        assert!(store.write_batch(put("next", [9; 3000])).is_err());
        open(&fs.power_loss(seed)).unwrap();
    }
}

#[test]
fn process_death_during_compaction_rename_cannot_lose_later_batches() {
    let count = |fs: &SimFs| {
        let mut store = open(fs).unwrap();
        store.write_batch(put("old", "1")).unwrap();
        fs.steps()
    };
    let before = count(&SimFs::new(0));
    for step in 1..=12 {
        for seed in 0..32 {
            let fs = SimFs::new(seed);
            count(&fs);
            assert_eq!(fs.steps(), before);
            let mut store = open(&fs).unwrap();
            fs.crash_at(step);
            let _ = store.compact();
            let fs = fs.process_kill();
            let mut store = open(&fs).unwrap();
            store.write_batch(put("new", "2")).unwrap();
            let store = open(&fs.power_loss(seed)).unwrap();
            assert!(store.get(b"old").unwrap().is_some(), "step {step}");
            assert!(store.get(b"new").unwrap().is_some(), "step {step}");
        }
    }
}

#[test]
fn compaction_does_not_truncate_a_file_both_names_share() {
    // Crash states of rename may leave both names on one inode. Emptying the
    // leftover name would then empty the live journal.
    let fs = SimFs::new(3);
    let mut store = open(&fs).unwrap();
    store.write_batch(put("key", "value")).unwrap();
    drop(store);
    fs.link("journal", "journal.compacting");
    let mut store = open(&fs).unwrap();
    fs.crash_at(3); // remove, create, then fail the first write
    assert!(store.compact().is_err());
    for seed in 0..32 {
        let store = open(&fs.power_loss(seed)).unwrap();
        assert!(store.get(b"key").unwrap().is_some());
    }
}

/// Zeros a batch really contains are not lost sectors, so bit rot in a final
/// batch full of them must still be refused.
#[test]
fn bit_rot_in_a_final_batch_of_zeros_is_refused() {
    let fs = SimFs::new(4);
    let mut store = open(&fs).unwrap();
    let start = store.stats().unwrap().log_bytes as usize;
    let mut batch = put("zeros", [0; 2000]);
    batch.extend(put("data", [5; 600]));
    store.write_batch(batch).unwrap();
    let bytes = fs.contents("journal").unwrap();
    for at in start..bytes.len() {
        // Damaging a zero sector itself makes it nonzero, which is one fewer.
        let mut broken = bytes.clone();
        broken[at] ^= 0x10;
        let fs = SimFs::new(0);
        fs.install("journal", &broken);
        assert!(open(&fs).is_err(), "opened with byte {at} damaged");
    }
}

/// Damage before the last append hit acknowledged data. Recovery must refuse,
/// whatever the damage looks like, and must leave the file alone.
#[test]
fn damage_to_acknowledged_groups_is_never_mistaken_for_a_torn_tail() {
    let fs = SimFs::new(9);
    let mut store = open(&fs).unwrap();
    for i in 1..5 {
        store
            .write_batches(vec![put("a", vec![i; 700]), put("b", vec![i; 700])])
            .unwrap();
    }
    let last = store.stats().unwrap().log_bytes as usize;
    store.write_batch(put("c", "last")).unwrap();
    let bytes = fs.contents("journal").unwrap();
    let refuses = |broken: Vec<u8>, what: &str| {
        let fs = SimFs::new(0);
        fs.install("journal", &broken);
        let error = open(&fs).err().unwrap_or_else(|| panic!("opened: {what}"));
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs.contents("journal").unwrap(), broken);
    };
    for at in 0..last {
        let mut broken = bytes.clone();
        broken[at] ^= 0x10;
        refuses(broken, &format!("bit flip at {at}"));
    }
    for start in (0..last).step_by(512) {
        let mut broken = bytes.clone();
        broken[start..(start + 512).min(last)].fill(0);
        refuses(broken, &format!("zeroed sector at {start}"));
    }
}

#[test]
fn journal_stored_as_a_value_is_not_evidence_about_the_outer_journal() {
    let inner = SimFs::new(1);
    let mut store = open(&inner).unwrap();
    store.write_batch(put("a", "1")).unwrap();
    store.write_batch(put("b", vec![1; 9000])).unwrap();
    let value = inner.contents("journal").unwrap();
    let fs = SimFs::new(2);
    let mut store = open(&fs).unwrap();
    let start = store.stats().unwrap().log_bytes as usize;
    store.write_batch(put("nested", value)).unwrap();
    let mut torn = fs.contents("journal").unwrap();
    torn[start..512].fill(0);
    let fs = SimFs::new(3);
    fs.install("journal", &torn);
    assert_eq!(open(&fs).unwrap().stats().unwrap().sequence, 0);
}

// Version 1 compatibility. The fixtures were written by the version 1 binary.

const V1_APPENDS: &[u8] = include_bytes!("../tests/fixtures/v1-appends.journal");
const V1_COMPACTED: &[u8] = include_bytes!("../tests/fixtures/v1-compacted.journal");

fn assert_v1_appends(store: &Store) {
    assert_eq!(store.stats().unwrap().sequence, 5);
    assert_eq!(store.get(b"alpha").unwrap(), Some(&b"two"[..]));
    assert_eq!(store.get(b"beta").unwrap(), None);
    assert_eq!(store.get(b"gamma").unwrap(), Some(&b"three"[..]));
}

#[test]
fn v1_journals_upgrade_and_survive_a_crash_at_every_step() {
    let fs = SimFs::new(0);
    fs.install("journal", V1_COMPACTED);
    let mut store = open(&fs).unwrap();
    assert_eq!(store.stats().unwrap().sequence, 6);
    assert_eq!(store.get(b"delta").unwrap(), Some(&b"four"[..]));
    assert_eq!(store.write_batch(put("next", "7")).unwrap(), 7);

    let fresh = |seed| {
        let fs = SimFs::new(seed);
        fs.install("journal", V1_APPENDS);
        fs
    };
    let fs = fresh(0);
    assert_v1_appends(&open(&fs).unwrap());
    assert_eq!(&fs.contents("journal").unwrap()[..8], MAGIC);
    for step in 1..=fs.steps() {
        for seed in 0..32 {
            let fs = fresh(seed);
            fs.crash_at(step);
            assert!(open(&fs).is_err());
            assert_v1_appends(&open(&fs.power_loss(seed)).unwrap());
            assert_v1_appends(&open(&fs.process_kill()).unwrap());
        }
    }
}

#[test]
fn v1_torn_tail_is_discarded_but_damaged_length_before_intact_data_is_refused() {
    let fs = SimFs::new(0);
    fs.install("journal", &V1_APPENDS[..V1_APPENDS.len() - 1]);
    let store = open(&fs).unwrap();
    assert_eq!(store.stats().unwrap().sequence, 4);
    assert!(store.stats().unwrap().recovered_tail_bytes > 0);

    // Enlarge the second frame's length and keep its complement consistent.
    // Version 1 took this for an incomplete final frame and deleted it and
    // every acknowledged frame after it.
    let second = 8 + 12 + u32::from_le_bytes(V1_APPENDS[8..12].try_into().unwrap()) as usize;
    let mut broken = V1_APPENDS.to_vec();
    broken[second + 2] ^= 1;
    broken[second + 6] ^= 1;
    let fs = SimFs::new(0);
    fs.install("journal", &broken);
    assert!(open(&fs).is_err());
    assert_eq!(fs.contents("journal").unwrap(), broken);
}

// Group commit.

fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting: {what}");
        thread::sleep(Duration::from_micros(200));
    }
}

/// Start `n` writers while the first one is stuck inside its sync.
fn stalled_writers(
    fs: &SimFs,
    store: &SharedStore,
    n: usize,
) -> Vec<thread::JoinHandle<io::Result<u64>>> {
    fs.gate(Gate::Hold);
    (0..n)
        .map(|i| {
            let handle = store.clone();
            let writer = thread::spawn(move || handle.write_batch(put(&format!("w/{i}"), "v")));
            wait_until("writer to queue", || store.queued() == i + 1);
            writer
        })
        .collect()
}

#[test]
fn writers_queued_behind_a_sync_share_the_next_one() {
    let fs = SimFs::new(0);
    let store = SharedStore::from(open(&fs).unwrap());
    let writers = stalled_writers(&fs, &store, 9);
    // The first batch is written but not durable, so nobody may see it.
    assert_eq!(store.get(b"w/0").unwrap(), None);
    fs.gate(Gate::Open);
    for (i, writer) in writers.into_iter().enumerate() {
        assert_eq!(writer.join().unwrap().unwrap(), i as u64 + 1);
        assert!(store.get(format!("w/{i}").as_bytes()).unwrap().is_some());
    }
    let stats = store.stats().unwrap();
    assert_eq!((stats.commits, stats.commit_syncs), (9, 2));
}

#[test]
fn failed_sync_answers_every_waiter_and_marks_only_its_group_uncertain() {
    let fs = SimFs::new(0);
    let limits = GroupLimits {
        group_bytes: 1, // one batch per group, so later writers are not in it
        ..GroupLimits::default()
    };
    for (limits, uncertain) in [(GroupLimits::default(), 5), (limits, 1)] {
        let store = SharedStore::with_limits(open(&fs).unwrap(), limits);
        // Hold a first batch so the other five are queued together behind it.
        let mut writers = stalled_writers(&fs, &store, 6);
        let first = writers.remove(0);
        fs.after_next_sync_fail();
        fs.gate(Gate::Open);
        first.join().unwrap().unwrap();
        let errors: Vec<_> = writers
            .into_iter()
            .map(|w| w.join().unwrap().unwrap_err())
            .collect();
        assert_eq!(errors.iter().filter(|e| is_uncertain(e)).count(), uncertain);
        assert!(store.get(b"w/0").is_err());
        assert!(!is_uncertain(
            &store.write_batch(put("x", "y")).unwrap_err()
        ));
        assert!(store.compact().is_err());
        drop(store);
        assert!(open(&fs).unwrap().get(b"w/0").unwrap().is_some());
    }
}

#[test]
fn panicking_leader_does_not_strand_its_followers() {
    let fs = SimFs::new(0);
    let store = SharedStore::from(open(&fs).unwrap());
    let mut writers = stalled_writers(&fs, &store, 4);
    fs.gate(Gate::Panic);
    assert!(writers.remove(0).join().is_err());
    for writer in writers {
        assert!(!is_uncertain(&writer.join().unwrap().unwrap_err()));
    }
    assert!(store.get(b"w/0").is_err());
}

#[test]
fn full_queue_blocks_writers_until_space_frees() {
    let fs = SimFs::new(0);
    let limits = GroupLimits {
        queued_batches: 3,
        ..GroupLimits::default()
    };
    let store = SharedStore::with_limits(open(&fs).unwrap(), limits);
    let mut writers = stalled_writers(&fs, &store, 3);
    for i in 3..8 {
        let handle = store.clone();
        writers.push(thread::spawn(move || {
            handle.write_batch(put(&format!("w/{i}"), "v"))
        }));
    }
    for _ in 0..50 {
        assert_eq!(store.queued(), 3);
        thread::sleep(Duration::from_millis(1));
    }
    fs.gate(Gate::Open);
    for writer in writers {
        writer.join().unwrap().unwrap();
    }
    assert_eq!(store.stats().unwrap().keys, 8);
}

/// Real threads against the simulated disk: writers and a compactor run until
/// power fails at a random step. Schedules vary; the invariant does not.
#[test]
fn concurrent_writers_keep_every_acknowledged_batch_across_power_loss() {
    const WRITERS: usize = 6;
    let mut grouped = 0;
    for seed in 0..seeds(6) * 25 {
        let fs = SimFs::new(seed);
        let store = SharedStore::from(open(&fs).unwrap());
        fs.crash_at(1 + Rng::new(seed).next() % 120);
        let acknowledged: Vec<Vec<u64>> = thread::scope(|scope| {
            let compactor = scope.spawn(|| {
                while store.compact().is_ok() {
                    thread::sleep(Duration::from_micros(300));
                }
            });
            let writers: Vec<_> = (0..WRITERS)
                .map(|w| {
                    let store = &store;
                    scope.spawn(move || {
                        (0..)
                            .map_while(|i: u64| {
                                let mut batch = put(&format!("{w}/{i}/a"), vec![w as u8; 200]);
                                batch.extend(put(&format!("{w}/{i}/b"), i.to_le_bytes()));
                                store.write_batch(batch).ok()
                            })
                            .collect()
                    })
                })
                .collect();
            let result = writers.into_iter().map(|w| w.join().unwrap()).collect();
            compactor.join().unwrap();
            result
        });
        // Sequences are unique and gap-free across writers.
        let all: BTreeSet<u64> = acknowledged.iter().flatten().copied().collect();
        let total: usize = acknowledged.iter().map(Vec::len).sum();
        assert_eq!(all.len(), total);
        assert_eq!(all.last().copied().unwrap_or(0), total as u64);
        let stats = store.last_stats();
        grouped += stats.commits - stats.commit_syncs;

        for image in 0..4 {
            let store = open(&fs.power_loss(seed ^ (image << 32))).unwrap();
            let mut keys = 0;
            for (w, acks) in acknowledged.iter().enumerate() {
                // At most one batch per writer was in flight.
                for i in 0..=acks.len() {
                    let a = store.get(format!("{w}/{i}/a").as_bytes()).unwrap();
                    let b = store.get(format!("{w}/{i}/b").as_bytes()).unwrap();
                    assert_eq!(a.is_some(), b.is_some(), "torn batch");
                    assert!(a.is_some() || i == acks.len(), "lost acknowledged batch");
                    keys += usize::from(a.is_some()) * 2;
                }
            }
            let stats = store.stats().unwrap();
            assert_eq!(stats.keys, keys);
            assert_eq!(stats.sequence as usize * 2, keys);
        }
    }
    println!("commits that shared a sync: {grouped}");
    assert!(grouped > 0, "no schedule exercised grouping");
}
