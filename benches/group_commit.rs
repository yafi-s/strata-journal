//! Durable commit throughput and latency against writer count: one sync per
//! batch behind a mutex, versus group commit. Prints JSON lines.
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Barrier, Mutex};
use std::time::{Duration, Instant};
use strata_journal::{Mutation, SharedStore, Stats, Store};

const VALUE: usize = 128;

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// `(filesystem type, mount options)` of the mount holding `path`.
fn mount(path: &Path) -> (String, String) {
    let path = path.canonicalize().unwrap();
    let mounts = fs::read_to_string("/proc/mounts").unwrap_or_default();
    let found = mounts
        .lines()
        .filter_map(|line| {
            let mut fields = line.split(' ').skip(1);
            let at = fields.next()?;
            path.starts_with(at)
                .then_some((at.len(), fields.next()?, fields.next()?))
        })
        .max_by_key(|(depth, ..)| *depth);
    let (_, kind, options) = found.unwrap_or((0, "unknown", "unknown"));
    (kind.into(), options.into())
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    let index = ((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[index] as f64 / 1000.
}

/// The floor under any design: append a batch-sized record and fsync it.
fn raw_sync(dir: &Path, time: Duration) {
    let path = dir.join("raw");
    let mut file = fs::File::create(&path).unwrap();
    let (mut write, mut both) = (Vec::new(), Vec::new());
    let start = Instant::now();
    while start.elapsed() < time {
        let tick = Instant::now();
        file.write_all(&[42; 208]).unwrap();
        write.push(tick.elapsed().as_nanos() as u64);
        file.sync_all().unwrap();
        both.push(tick.elapsed().as_nanos() as u64);
    }
    write.sort_unstable();
    both.sort_unstable();
    println!(
        "{{\"raw\":\"append 208 bytes\",\"samples\":{},\"write_p50_us\":{:.1},\"write_and_fsync_p50_us\":{:.1},\"write_and_fsync_p99_us\":{:.1}}}",
        both.len(), percentile(&write, 0.5), percentile(&both, 0.5), percentile(&both, 0.99)
    );
    fs::remove_file(path).unwrap();
}

/// Closed loop: each writer submits its next one-key batch once the previous
/// one is durable. Returns elapsed seconds and all commit latencies.
fn drive(writers: usize, time: Duration, commit: impl Fn(Vec<Mutation>) + Sync) -> (f64, Vec<u64>) {
    let barrier = Barrier::new(writers + 1);
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..writers)
            .map(|w| {
                let (barrier, commit) = (&barrier, &commit);
                scope.spawn(move || {
                    let mut samples = Vec::with_capacity(1 << 16);
                    barrier.wait();
                    let start = Instant::now();
                    for i in 0u64.. {
                        if start.elapsed() >= time {
                            break;
                        }
                        let key = format!("{w:03}/{:06}", i % 10_000).into_bytes();
                        let batch = vec![Mutation::Put(key, vec![42; VALUE])];
                        let tick = Instant::now();
                        commit(batch);
                        samples.push(tick.elapsed().as_nanos() as u64);
                    }
                    samples
                })
            })
            .collect();
        barrier.wait();
        let start = Instant::now();
        let mut all: Vec<u64> = threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect();
        let elapsed = start.elapsed().as_secs_f64();
        all.sort_unstable();
        (elapsed, all)
    })
}

fn main() {
    // Defaults inside the repository, because /tmp is often tmpfs.
    let base = std::env::var("STRATA_BENCH_DIR").map_or_else(
        |_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target"),
        PathBuf::from,
    );
    let (kind, options) = mount(&base);
    assert!(
        kind != "tmpfs",
        "tmpfs has no durable sync; set STRATA_BENCH_DIR"
    );
    let root = base.join(format!("strata-bench-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let time = Duration::from_millis(env("STRATA_BENCH_MS", 1000));
    let rounds = env("STRATA_BENCH_ROUNDS", 5);
    println!("{{\"filesystem\":\"{kind}\",\"mount\":\"{options}\",\"value_bytes\":{VALUE},\"ms_per_cell\":{},\"rounds\":{rounds}}}", time.as_millis());
    let mut table: BTreeMap<(usize, &str), Vec<[f64; 4]>> = BTreeMap::new();
    for round in 0..rounds {
        raw_sync(&root, time / 2);
        for writers in [1usize, 2, 4, 8, 16, 32, 64] {
            // Alternate which mode goes first so drift does not favour one.
            let modes = ["per_batch", "group"];
            for turn in 0..2 {
                let mode = modes[(turn + round as usize) % 2];
                let dir = root.join(format!("{round}-{writers}-{mode}"));
                fs::create_dir(&dir).unwrap();
                let store = Store::open(&dir).unwrap();
                let (elapsed, samples, stats): (f64, Vec<u64>, Stats) = if mode == "group" {
                    let store = SharedStore::from(store);
                    let (elapsed, samples) = drive(writers, time, |batch| {
                        store.write_batch(batch).unwrap();
                    });
                    (elapsed, samples, store.stats().unwrap())
                } else {
                    let store = Mutex::new(store);
                    let (elapsed, samples) = drive(writers, time, |batch| {
                        store.lock().unwrap().write_batch(batch).unwrap();
                    });
                    let stats = store.lock().unwrap().stats().unwrap();
                    (elapsed, samples, stats)
                };
                assert_eq!(stats.commits, samples.len() as u64);
                table.entry((writers, mode)).or_default().push([
                    stats.commits as f64 / elapsed,
                    percentile(&samples, 0.5),
                    percentile(&samples, 0.99),
                    stats.commit_syncs as f64 / stats.commits as f64,
                ]);
                println!(
                    "{{\"round\":{round},\"writers\":{writers},\"mode\":\"{mode}\",\"commits\":{},\"commits_per_sec\":{:.0},\"p50_us\":{:.1},\"p99_us\":{:.1},\"syncs_per_batch\":{:.4}}}",
                    stats.commits,
                    stats.commits as f64 / elapsed,
                    percentile(&samples, 0.5),
                    percentile(&samples, 0.99),
                    stats.commit_syncs as f64 / stats.commits as f64
                );
                fs::remove_dir_all(dir).unwrap();
            }
        }
    }
    fs::remove_dir_all(root).unwrap();
    eprintln!("median (min-max) of {rounds} rounds");
    eprintln!("| Writers | Mode | Commits/s | p50 us | p99 us | Syncs/batch |");
    for ((writers, mode), rows) in table {
        let cell = |column: usize, digits: usize| {
            let mut values: Vec<f64> = rows.iter().map(|row| row[column]).collect();
            values.sort_by(f64::total_cmp);
            let (low, high) = (values[0], values[values.len() - 1]);
            let median = values[values.len() / 2];
            format!("{median:.digits$} ({low:.digits$}-{high:.digits$})")
        };
        eprintln!(
            "| {writers} | {mode} | {} | {} | {} | {} |",
            cell(0, 0),
            cell(1, 0),
            cell(2, 0),
            cell(3, 3)
        );
    }
}
