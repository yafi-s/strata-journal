use std::{fs, time::Instant};
use strata_journal::{Mutation, Store};

fn main() {
    let root = std::env::temp_dir().join(format!("strata-bench-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    for batch_size in [1, 32, 256] {
        let path = root.join(batch_size.to_string());
        fs::create_dir(&path).unwrap();
        let mut s = Store::open(&path).unwrap();
        let mut samples = Vec::new();
        let start = Instant::now();
        for batch in 0..200 {
            let ops = (0..batch_size)
                .map(|i| {
                    Mutation::Put(
                        format!("key/{:08}", batch * batch_size + i).into_bytes(),
                        vec![42; 128],
                    )
                })
                .collect();
            let tick = Instant::now();
            s.write_batch(ops).unwrap();
            samples.push(tick.elapsed().as_micros());
        }
        let elapsed = start.elapsed().as_secs_f64();
        samples.sort_unstable();
        let before = s.stats().unwrap();
        drop(s);
        let tick = Instant::now();
        let mut recovered = Store::open(&path).unwrap();
        let recovery_ms = tick.elapsed().as_secs_f64() * 1000.;
        let tick = Instant::now();
        recovered.compact().unwrap();
        let compaction_ms = tick.elapsed().as_secs_f64() * 1000.;
        println!("{{\"batch_size\":{batch_size},\"batches\":200,\"ops_per_sec\":{},\"commit_p50_us\":{},\"commit_p99_us\":{},\"recovery_ms\":{recovery_ms},\"compaction_ms\":{compaction_ms},\"log_bytes\":{}}}", 200. * batch_size as f64 / elapsed, samples[99], samples[197], before.log_bytes);
        drop(recovered);
    }
    fs::remove_dir_all(root).unwrap();
}
