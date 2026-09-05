use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use strata_journal::{Mutation, Store};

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
fn batches_overwrites_tombstones_and_prefixes() {
    let t = Temp::new();
    let mut s = Store::open(&t.0).unwrap();
    s.write_batch(vec![
        put("user/2", "B"),
        put("user/1", "A"),
        put("x", "1"),
        put("x", "2"),
    ])
    .unwrap();
    s.write_batch(vec![Mutation::Delete(b"x".to_vec()), put("empty", "")])
        .unwrap();
    assert_eq!(s.get(b"x").unwrap(), None);
    assert_eq!(s.get(b"empty").unwrap(), Some(&b""[..]));
    assert_eq!(
        s.scan_prefix(b"user/", 1).unwrap(),
        vec![(&b"user/1"[..], &b"A"[..])]
    );
    assert!(s.scan_prefix(b"", 0).unwrap().is_empty());
    drop(s);
    let s = Store::open(&t.0).unwrap();
    assert_eq!(s.stats().unwrap().sequence, 2);
    assert_eq!(s.get(b"x").unwrap(), None);
    assert_eq!(s.get(b"user/2").unwrap(), Some(&b"B"[..]));
}

#[test]
fn every_truncation_of_last_batch_recovers_only_complete_transactions() {
    let source = Temp::new();
    let mut s = Store::open(&source.0).unwrap();
    s.write_batch(vec![put("stable", "yes")]).unwrap();
    let boundary = s.stats().unwrap().log_bytes as usize;
    s.write_batch(vec![put("left", "committed"), put("right", "committed")])
        .unwrap();
    drop(s);
    let bytes = fs::read(source.0.join("journal")).unwrap();
    for cut in boundary..=bytes.len() {
        let t = Temp::new();
        fs::write(t.0.join("journal"), &bytes[..cut]).unwrap();
        let mut recovered = Store::open(&t.0).unwrap();
        assert_eq!(recovered.get(b"stable").unwrap(), Some(&b"yes"[..]));
        let full = cut == bytes.len();
        assert_eq!(recovered.get(b"left").unwrap().is_some(), full, "cut {cut}");
        assert_eq!(
            recovered.get(b"right").unwrap().is_some(),
            full,
            "cut {cut}"
        );
        assert_eq!(
            recovered.stats().unwrap().recovered_tail_bytes,
            if full { 0 } else { (cut - boundary) as u64 }
        );
        recovered
            .write_batch(vec![put("after", "recovery")])
            .unwrap();
        drop(recovered);
        assert!(Store::open(&t.0).unwrap().get(b"after").unwrap().is_some());
    }
}

#[test]
fn complete_record_bit_flips_fail_closed_without_truncation() {
    let source = Temp::new();
    let mut s = Store::open(&source.0).unwrap();
    s.write_batch(vec![put("key", "value")]).unwrap();
    drop(s);
    let bytes = fs::read(source.0.join("journal")).unwrap();
    for pos in 0..bytes.len() {
        let t = Temp::new();
        let mut broken = bytes.clone();
        broken[pos] ^= 1;
        fs::write(t.0.join("journal"), &broken).unwrap();
        assert!(Store::open(&t.0).is_err(), "bit flip at {pos}");
        assert_eq!(fs::read(t.0.join("journal")).unwrap(), broken);
    }
}

#[test]
fn compaction_preserves_state_sequence_and_lock() {
    let t = Temp::new();
    let mut s = Store::open(&t.0).unwrap();
    for i in 0..50 {
        s.write_batch(vec![put("key", &i.to_string())]).unwrap();
    }
    let before = s.stats().unwrap();
    s.compact().unwrap();
    assert!(s.stats().unwrap().log_bytes < before.log_bytes);
    assert_eq!(s.stats().unwrap().sequence, before.sequence);
    assert!(Store::open(&t.0).is_err());
    s.write_batch(vec![put("next", "ok")]).unwrap();
    drop(s);
    let s = Store::open(&t.0).unwrap();
    assert_eq!(s.get(b"key").unwrap(), Some(&b"49"[..]));
    assert_eq!(s.stats().unwrap().sequence, 51);
}

#[test]
fn interrupted_compaction_file_does_not_override_live_journal() {
    let t = Temp::new();
    let mut s = Store::open(&t.0).unwrap();
    s.write_batch(vec![put("key", "durable")]).unwrap();
    drop(s);
    fs::write(t.0.join("journal.compacting"), b"STRATA01partial").unwrap();
    let mut s = Store::open(&t.0).unwrap();
    assert_eq!(s.get(b"key").unwrap(), Some(&b"durable"[..]));
    s.compact().unwrap();
    drop(s);
    assert!(Store::open(&t.0).unwrap().get(b"key").unwrap().is_some());
}

#[test]
fn empty_compaction_and_partial_creation_recover() {
    for n in 0..8 {
        let t = Temp::new();
        fs::write(t.0.join("journal"), &b"STRATA01"[..n]).unwrap();
        let mut s = Store::open(&t.0).unwrap();
        s.compact().unwrap();
        drop(s);
        let mut s = Store::open(&t.0).unwrap();
        assert_eq!(s.stats().unwrap().sequence, 0);
        s.write_batch(vec![put("k", "v")]).unwrap();
    }
}

#[test]
fn rejected_batches_leave_store_usable() {
    let t = Temp::new();
    let mut s = Store::open(&t.0).unwrap();
    assert!(s.write_batch(vec![]).is_err());
    assert!(s.write_batch(vec![put("", "bad")]).is_err());
    assert!(s
        .write_batch(vec![Mutation::Put(vec![1], vec![0; 16 * 1024 * 1024])])
        .is_err());
    assert_eq!(s.stats().unwrap().sequence, 0);
    s.write_batch(vec![put("valid", "yes")]).unwrap();
}

#[test]
fn io_failure_poisons_handle() {
    let t = Temp::new();
    let mut s = Store::open(&t.0).unwrap();
    s.write_batch(vec![put("before", "yes")]).unwrap();
    // A directory where the temporary file must be forces compaction I/O failure.
    fs::create_dir(t.0.join("journal.compacting")).unwrap();
    assert!(s.compact().is_err());
    assert!(s.get(b"before").is_err());
    assert!(s.write_batch(vec![put("after", "no")]).is_err());
    drop(s);
    assert!(Store::open(&t.0).unwrap().get(b"before").unwrap().is_some());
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
