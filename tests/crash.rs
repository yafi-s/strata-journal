// Keep process spawning in a separate test executable. On Unix a spawned
// child can transiently inherit another thread's flock descriptor before exec;
// closing it in the parent does not release the shared lock until all copies close.
// Running this alongside rapid drop/reopen tests can therefore produce WouldBlock.
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use strata_journal::{Mutation, SharedStore, Store};

static COUNTER: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "strata-test-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn put(k: &str, v: &str) -> Mutation {
    Mutation::Put(k.as_bytes().to_vec(), v.as_bytes().to_vec())
}

#[test]
#[ignore = "subprocess helper invoked by kill_writer test"]
fn crash_child() {
    let dir = std::env::var("STRATA_CRASH_DIR").unwrap();
    let mut s = Store::open(dir).unwrap();
    for i in 1..100000 {
        s.write_batch(vec![
            put(&format!("a/{i:08}"), "yes"),
            put(&format!("b/{i:08}"), "yes"),
        ])
        .unwrap();
        println!("ACK {i}");
        std::io::stdout().flush().unwrap();
    }
}

#[test]
fn kill_writer_preserves_acknowledged_atomic_batches_and_releases_lock() {
    let t = Temp::new();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_child", "--ignored", "--nocapture"])
        .env("STRATA_CRASH_DIR", &t.0)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut acknowledged = 0;
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        let line = line.unwrap();
        if let Some(value) = line.strip_prefix("ACK ") {
            acknowledged = value.parse::<u64>().unwrap();
            if acknowledged >= 20 {
                break;
            }
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(acknowledged >= 20);
    let s = Store::open(&t.0).unwrap();
    let stats = s.stats().unwrap();
    assert!(stats.sequence >= acknowledged);
    assert_eq!(stats.keys as u64, stats.sequence * 2);
    for i in 1..=stats.sequence {
        assert!(s.get(format!("a/{i:08}").as_bytes()).unwrap().is_some());
        assert!(s.get(format!("b/{i:08}").as_bytes()).unwrap().is_some());
    }
}

#[test]
#[ignore = "subprocess helper invoked by kill_group_commit test"]
fn crash_group_child() {
    let dir = std::env::var("STRATA_CRASH_DIR").unwrap();
    let store = SharedStore::from(Store::open(dir).unwrap());
    std::thread::scope(|scope| {
        for w in 0..8 {
            let store = &store;
            scope.spawn(move || {
                for i in 0..100_000 {
                    let batch = vec![
                        put(&format!("{w}/{i}/a"), "yes"),
                        put(&format!("{w}/{i}/b"), "yes"),
                    ];
                    store.write_batch(batch).unwrap();
                    println!("\nACK {w} {i}");
                }
            });
        }
    });
}

#[test]
fn kill_group_commit_preserves_every_writers_acknowledged_batches() {
    let t = Temp::new();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_group_child", "--ignored", "--nocapture"])
        .env("STRATA_CRASH_DIR", &t.0)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut acknowledged = [0usize; 8];
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut parse = |line: String| {
        if let Some((w, i)) = line.strip_prefix("ACK ").and_then(|l| l.split_once(' ')) {
            // A line cut short by the kill can only name an earlier batch.
            if let (Ok(w), Ok(i)) = (w.parse::<usize>(), i.parse::<usize>()) {
                acknowledged[w] = acknowledged[w].max(i + 1);
            }
        }
        acknowledged.iter().sum::<usize>()
    };
    while parse(lines.next().unwrap().unwrap()) < 400 {}
    child.kill().unwrap();
    child.wait().unwrap();
    for line in lines.map_while(Result::ok) {
        parse(line);
    }
    let s = Store::open(&t.0).unwrap();
    let mut keys = 0;
    for (w, count) in acknowledged.into_iter().enumerate() {
        // At most one batch per writer was committed but not yet reported.
        for i in 0..=count {
            let a = s.get(format!("{w}/{i}/a").as_bytes()).unwrap().is_some();
            let b = s.get(format!("{w}/{i}/b").as_bytes()).unwrap().is_some();
            assert!(a == b && (a || i == count), "writer {w} batch {i}");
            keys += usize::from(a) * 2;
        }
    }
    assert_eq!(s.stats().unwrap().keys, keys);
}
