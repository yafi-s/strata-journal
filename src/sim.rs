//! Deterministic fault-injection filesystem and the crash checker that drives
//! the journal through it. Test-only.
//!
//! What a simulated power loss may do to anything not yet synced:
//! * each 512-byte sector independently keeps its old content or any version
//!   written since the last sync (lost, reordered, and torn multi-sector writes);
//! * the file length lands anywhere between the lengths it had since then, so a
//!   lost sector inside the new length reads as zeros;
//! * each create/remove/rename independently survives or not, and a rename may
//!   leave both names pointing at the new file.
//!
//! What a failed `sync` does (Linux "fsyncgate" semantics): an arbitrary subset
//! of dirty sectors reaches disk, *all* are marked clean so a later successful
//! sync does not write them, and the cache either keeps showing the lost bytes
//! or drops them. Length changes and directory operations stay pending.
use crate::fs::{Fs, LogFile};
use crate::{Mutation, Store};
use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

const SECTOR: usize = 512;
type Sector = [u8; SECTOR];
type Map = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone)]
pub(crate) struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    // SplitMix64.
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn coin(&mut self) -> bool {
        self.next() & 1 == 1
    }
}

/// Deliberately broken filesystems. The checker must notice each one.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Sabotage {
    None,
    /// `sync` returns success without persisting anything.
    IgnoreSync,
    /// `sync_dir` returns success without persisting anything.
    IgnoreDirSync,
    /// Writes that do not change the cached bytes are not marked dirty, which
    /// removes the effect of recovery rewriting a possibly unsynced tail.
    IgnoreRewrite,
}

#[derive(Clone, Default)]
struct Inode {
    cache: Vec<u8>,
    durable: BTreeMap<usize, Sector>,
    durable_len: usize,
    pending: BTreeMap<usize, Vec<Sector>>,
    pending_len: Vec<usize>,
}
impl Inode {
    fn cached_sector(&self, index: usize) -> Sector {
        let mut sector = [0; SECTOR];
        let start = (index * SECTOR).min(self.cache.len());
        let end = (start + SECTOR).min(self.cache.len());
        sector[..end - start].copy_from_slice(&self.cache[start..end]);
        sector
    }
    fn dirty(&mut self, index: usize) {
        let sector = self.cached_sector(index);
        self.pending.entry(index).or_default().push(sector);
    }
    fn write(&mut self, bytes: &[u8], offset: usize, ignore_rewrite: bool) {
        let end = offset + bytes.len();
        if bytes.is_empty() || (ignore_rewrite && self.cache.get(offset..end) == Some(bytes)) {
            return;
        }
        if self.cache.len() < end {
            self.cache.resize(end, 0);
            self.pending_len.push(end);
        }
        self.cache[offset..end].copy_from_slice(bytes);
        for index in offset / SECTOR..=(end - 1) / SECTOR {
            self.dirty(index);
        }
    }
    fn set_len(&mut self, len: usize) {
        self.cache.resize(len, 0);
        self.pending_len.push(len);
        if len % SECTOR != 0 {
            self.dirty(len / SECTOR);
        }
    }
    fn sync(&mut self) {
        for index in std::mem::take(&mut self.pending).into_keys() {
            let sector = self.cached_sector(index);
            self.durable.insert(index, sector);
        }
        self.pending_len.clear();
        self.durable_len = self.cache.len();
        self.durable.split_off(&self.durable_len.div_ceil(SECTOR));
    }
    fn view(&self, len: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(len + SECTOR);
        for index in 0..len.div_ceil(SECTOR) {
            bytes.extend_from_slice(self.durable.get(&index).unwrap_or(&[0; SECTOR]));
        }
        bytes.truncate(len);
        bytes
    }
    fn failed_sync(&mut self, rng: &mut Rng) {
        for (index, versions) in std::mem::take(&mut self.pending) {
            if rng.coin() {
                self.durable
                    .insert(index, versions[rng.below(versions.len())]);
            }
        }
        if rng.coin() {
            self.cache = self.view(self.cache.len());
        }
    }
    fn power_loss(&mut self, rng: &mut Rng) {
        let mut lens = std::mem::take(&mut self.pending_len);
        lens.push(self.durable_len);
        let (low, high) = (*lens.iter().min().unwrap(), *lens.iter().max().unwrap());
        let newest = self.cache.len();
        // Mix the extremes in: uniform choices alone almost never lose or keep
        // every sector of a large write.
        let mode = rng.below(4);
        self.durable_len = match mode {
            0 => self.durable_len,
            1 => newest,
            _ if rng.coin() => lens[rng.below(lens.len())],
            _ => low + rng.below(high - low + 1),
        };
        for (index, versions) in std::mem::take(&mut self.pending) {
            let pick = match mode {
                0 => continue,
                1 => versions.len(),
                _ => rng.below(versions.len() + 1),
            };
            if pick > 0 {
                self.durable.insert(index, versions[pick - 1]);
            }
        }
        self.durable.split_off(&self.durable_len.div_ceil(SECTOR));
        self.cache = self.view(self.durable_len);
    }
}

#[derive(Clone)]
enum DirOp {
    Link(String, usize),
    Unlink(String),
    Rename(String, String, usize),
}
fn apply_dir(dir: &mut BTreeMap<String, usize>, op: &DirOp, both_names: bool) {
    match op {
        DirOp::Link(name, inode) => {
            dir.insert(name.clone(), *inode);
        }
        DirOp::Unlink(name) => {
            dir.remove(name);
        }
        DirOp::Rename(from, to, inode) => {
            dir.insert(to.clone(), *inode);
            if both_names {
                dir.insert(from.clone(), *inode);
            } else {
                dir.remove(from);
            }
        }
    }
}

#[derive(Clone)]
struct State {
    rng: Rng,
    inodes: Vec<Inode>,
    dir: BTreeMap<String, usize>,
    durable_dir: BTreeMap<String, usize>,
    pending_dir: Vec<DirOp>,
    steps: u64,
    crash_at: Option<u64>,
    crashed: bool,
    faults_per_mille: usize,
    injected: u64,
    sabotage: Sabotage,
    fail_sync_in: Option<u32>,
    shorten_write: bool,
}

#[derive(PartialEq, Eq)]
enum Fate {
    Run,
    Fail,
    Crash,
}
fn down() -> io::Error {
    io::Error::other("simulated power loss")
}
fn eio() -> io::Error {
    io::Error::other("injected I/O error")
}

impl State {
    /// Every state-changing call is one step, and any step can be the last.
    fn step(&mut self) -> io::Result<Fate> {
        self.step_with(1)
    }
    fn step_with(&mut self, fault_weight: usize) -> io::Result<Fate> {
        if self.crashed {
            return Err(down());
        }
        self.steps += 1;
        if self.crash_at == Some(self.steps) {
            self.crashed = true;
            return Ok(Fate::Crash);
        }
        if self.faults_per_mille > 0 && self.rng.below(1000) < self.faults_per_mille * fault_weight
        {
            self.injected += 1;
            return Ok(Fate::Fail);
        }
        Ok(Fate::Run)
    }
    fn dir_op(&mut self, op: DirOp) -> io::Result<()> {
        let fate = self.step()?;
        if fate == Fate::Run || (fate == Fate::Crash && self.rng.coin()) {
            apply_dir(&mut self.dir, &op, false);
            self.pending_dir.push(op);
        }
        match fate {
            Fate::Run => Ok(()),
            Fate::Fail => Err(eio()),
            Fate::Crash => Err(down()),
        }
    }
}

/// Lets a test stop a commit inside its sync, or make the leader panic there.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gate {
    Open,
    Hold,
    Panic,
}

#[derive(Clone)]
pub(crate) struct SimFs(Arc<Mutex<State>>, Arc<(Mutex<Gate>, Condvar)>);
struct SimFile {
    fs: SimFs,
    inode: usize,
}

impl SimFs {
    fn from_state(state: State) -> Self {
        let gate = Arc::new((Mutex::new(Gate::Open), Condvar::new()));
        Self(Arc::new(Mutex::new(state)), gate)
    }
    pub fn new(seed: u64) -> Self {
        Self::from_state(State {
            rng: Rng::new(seed),
            inodes: Vec::new(),
            dir: BTreeMap::new(),
            durable_dir: BTreeMap::new(),
            pending_dir: Vec::new(),
            steps: 0,
            crash_at: None,
            crashed: false,
            faults_per_mille: 0,
            injected: 0,
            sabotage: Sabotage::None,
            fail_sync_in: None,
            shorten_write: false,
        })
    }
    pub fn gate(&self, gate: Gate) {
        *self.1 .0.lock().unwrap() = gate;
        self.1 .1.notify_all();
    }
    pub fn fail_next_sync(&self) {
        self.state().fail_sync_in = Some(0);
    }
    pub fn shorten_next_write(&self) {
        self.state().shorten_write = true;
    }
    /// Let one more sync succeed, then fail the one after it.
    pub fn after_next_sync_fail(&self) {
        self.state().fail_sync_in = Some(1);
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }
    /// Install a file that is already durable.
    pub fn install(&self, name: &str, bytes: &[u8]) {
        let mut s = self.state();
        let mut inode = Inode::default();
        inode.write(bytes, 0, false);
        inode.sync();
        s.inodes.push(inode);
        let index = s.inodes.len() - 1;
        s.dir.insert(name.into(), index);
        s.durable_dir.insert(name.into(), index);
    }
    /// Give one durable file a second durable name.
    pub fn link(&self, from: &str, to: &str) {
        let mut s = self.state();
        let inode = s.dir[from];
        s.dir.insert(to.into(), inode);
        s.durable_dir.insert(to.into(), inode);
    }
    pub fn contents(&self, name: &str) -> Option<Vec<u8>> {
        let s = self.state();
        s.dir.get(name).map(|i| s.inodes[*i].cache.clone())
    }
    pub fn crash_at(&self, steps_from_now: u64) {
        let mut s = self.state();
        s.crash_at = Some(s.steps + steps_from_now);
    }
    pub fn fail_rate(&self, per_mille: usize) {
        self.state().faults_per_mille = per_mille;
    }
    pub fn sabotage(&self, sabotage: Sabotage) {
        self.state().sabotage = sabotage;
    }
    pub fn crashed(&self) -> bool {
        self.state().crashed
    }
    pub fn steps(&self) -> u64 {
        self.state().steps
    }
    fn injected(&self) -> u64 {
        self.state().injected
    }
    /// The process died but the machine did not: unsynced state is still
    /// visible, and still not durable. `self` is left untouched.
    pub fn process_kill(&self) -> SimFs {
        let mut s = self.state().clone();
        s.steps = 0;
        s.crash_at = None;
        s.crashed = false;
        s.faults_per_mille = 0;
        Self::from_state(s)
    }
    /// One possible disk after losing power now; `self` is left untouched.
    pub fn power_loss(&self, seed: u64) -> SimFs {
        let mut s = self.state().clone();
        let mut rng = Rng::new(seed);
        for op in std::mem::take(&mut s.pending_dir) {
            if rng.coin() {
                apply_dir(&mut s.durable_dir, &op, rng.below(4) == 0);
            }
        }
        for inode in &mut s.inodes {
            inode.power_loss(&mut rng);
        }
        s.dir = s.durable_dir.clone();
        s.rng = rng;
        s.steps = 0;
        s.crash_at = None;
        s.crashed = false;
        s.faults_per_mille = 0;
        Self::from_state(s)
    }
}

impl Fs for SimFs {
    fn lock(&self) -> io::Result<Box<dyn Send + Sync>> {
        Ok(Box::new(()))
    }
    fn open(&self, name: &str) -> io::Result<Option<Box<dyn LogFile>>> {
        let s = self.state();
        if s.crashed {
            return Err(down());
        }
        Ok(s.dir.get(name).map(|inode| {
            Box::new(SimFile {
                fs: self.clone(),
                inode: *inode,
            }) as Box<dyn LogFile>
        }))
    }
    fn create(&self, name: &str) -> io::Result<Box<dyn LogFile>> {
        let mut s = self.state();
        if s.dir.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        s.inodes.push(Inode::default());
        let inode = s.inodes.len() - 1;
        s.dir_op(DirOp::Link(name.into(), inode))?;
        Ok(Box::new(SimFile {
            fs: self.clone(),
            inode,
        }))
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        let mut s = self.state();
        if !s.dir.contains_key(name) {
            return Ok(());
        }
        s.dir_op(DirOp::Unlink(name.into()))
    }
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut s = self.state();
        let inode = *s.dir.get(from).ok_or(io::ErrorKind::NotFound)?;
        s.dir_op(DirOp::Rename(from.into(), to.into(), inode))
    }
    fn sync_dir(&self) -> io::Result<()> {
        let mut s = self.state();
        match s.step()? {
            Fate::Crash => return Err(down()),
            Fate::Fail => {
                let count = s.pending_dir.len();
                let keep = s.rng.below(count + 1);
                let done: Vec<_> = s.pending_dir.drain(..keep).collect();
                for op in &done {
                    apply_dir(&mut s.durable_dir, op, false);
                }
                return Err(eio());
            }
            Fate::Run => {}
        }
        if s.sabotage != Sabotage::IgnoreDirSync {
            s.pending_dir.clear();
            s.durable_dir = s.dir.clone();
        }
        Ok(())
    }
}

impl LogFile for SimFile {
    fn len(&self) -> io::Result<u64> {
        let s = self.fs.state();
        if s.crashed {
            return Err(down());
        }
        Ok(s.inodes[self.inode].cache.len() as u64)
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let s = self.fs.state();
        if s.crashed {
            return Err(down());
        }
        let cache = &s.inodes[self.inode].cache;
        let start = (offset as usize).min(cache.len());
        let n = buf.len().min(cache.len() - start);
        buf[..n].copy_from_slice(&cache[start..start + n]);
        Ok(n)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        let mut s = self.fs.state();
        let fate = s.step()?;
        let n = match fate {
            Fate::Run if std::mem::take(&mut s.shorten_write) => buf.len() / 2,
            Fate::Run => buf.len(),
            Fate::Crash => s.rng.below(buf.len() + 1),
            // Half the injected failures write nothing, half are short.
            Fate::Fail if s.rng.coin() => 0,
            Fate::Fail => s.rng.below(buf.len()),
        };
        let ignore = s.sabotage == Sabotage::IgnoreRewrite;
        s.inodes[self.inode].write(&buf[..n], offset as usize, ignore);
        match fate {
            Fate::Crash => Err(down()),
            Fate::Fail if n == 0 => Err(eio()),
            _ => Ok(n),
        }
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut s = self.fs.state();
        let fate = s.step()?;
        if fate == Fate::Run || (fate == Fate::Crash && s.rng.coin()) {
            s.inodes[self.inode].set_len(len as usize);
        }
        match fate {
            Fate::Run => Ok(()),
            Fate::Fail => Err(eio()),
            Fate::Crash => Err(down()),
        }
    }
    fn sync(&self) -> io::Result<()> {
        let mut gate = self.fs.1 .0.lock().unwrap();
        while *gate == Gate::Hold {
            gate = self.fs.1 .1.wait(gate).unwrap();
        }
        let explode = *gate == Gate::Panic;
        drop(gate);
        assert!(!explode, "requested by the test");
        let mut guard = self.fs.state();
        let s = &mut *guard;
        let fate = match s.fail_sync_in.take() {
            Some(0) => Fate::Fail,
            countdown => {
                s.fail_sync_in = countdown.map(|n| n - 1);
                // Failed syncs have the subtlest recovery, so make them common.
                s.step_with(5)?
            }
        };
        match fate {
            // Partial completion is already one of the power-loss outcomes.
            Fate::Crash => return Err(down()),
            Fate::Fail => {
                s.inodes[self.inode].failed_sync(&mut s.rng);
                return Err(eio());
            }
            Fate::Run => {}
        }
        if s.sabotage != Sabotage::IgnoreSync {
            s.inodes[self.inode].sync();
        }
        Ok(())
    }
}

/// What the journal is allowed to contain: every acknowledged batch, then some
/// prefix of the batches that were in flight when an error or crash happened.
#[derive(Clone, Default)]
pub(crate) struct Model {
    state: Map,
    sequence: u64,
    in_flight: Vec<Vec<Mutation>>,
}
fn apply(state: &mut Map, batch: &[Mutation]) {
    for op in batch {
        match op {
            Mutation::Put(k, v) => state.insert(k.clone(), v.clone()),
            Mutation::Delete(k) => state.remove(k),
        };
    }
}
impl Model {
    fn acknowledge(&mut self) {
        for batch in std::mem::take(&mut self.in_flight) {
            apply(&mut self.state, &batch);
            self.sequence += 1;
        }
    }
    /// Compare the whole recovered map. Whatever recovery exposed counts as
    /// acknowledged from here on: a reader may already have acted on it.
    fn observe(&mut self, store: &Store) -> Result<(), String> {
        let recovered = store.stats().map_err(|e| e.to_string())?.sequence;
        if recovered < self.sequence {
            return Err(format!(
                "lost acknowledged data: recovered sequence {recovered}, expected at least {}",
                self.sequence
            ));
        }
        if recovered > self.sequence + self.in_flight.len() as u64 {
            return Err(format!("sequence {recovered} was never written"));
        }
        self.in_flight
            .truncate((recovered - self.sequence) as usize);
        self.acknowledge();
        let actual: Map = store
            .scan_prefix(b"", usize::MAX)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        if actual != self.state {
            return Err(format!("recovered contents differ: sequence {recovered}"));
        }
        Ok(())
    }
}

fn random_batch(rng: &mut Rng) -> Vec<Mutation> {
    (0..1 + rng.below(3))
        .map(|_| {
            let key = format!("key/{}", rng.below(12)).into_bytes();
            match rng.below(10) {
                0..=1 => Mutation::Delete(key),
                // Runs of zeros look like lost sectors; recovery must cope.
                2..=3 => Mutation::Put(key, vec![0; rng.below(2500)]),
                4 => Mutation::Put(key, vec![rng.next() as u8 | 1; rng.below(6000)]),
                _ => Mutation::Put(key, (0..rng.below(300)).map(|_| rng.next() as u8).collect()),
            }
        })
        .collect()
}

fn reopen(fs: &SimFs, model: &mut Model) -> Result<Option<Store>, String> {
    match Store::open_on(Arc::new(fs.clone())) {
        Ok(store) => {
            model.observe(&store)?;
            Ok(Some(store))
        }
        Err(error) if error.kind() == io::ErrorKind::InvalidData => {
            Err(format!("store refuses to open: {error}"))
        }
        Err(error) => match fs.crashed() || fs.injected() > 0 {
            true => Ok(None),
            false => Err(format!("open failed without a fault: {error}")),
        },
    }
}

/// Run one seeded workload until it finishes or the scheduled crash hits.
fn workload(fs: &SimFs, seed: u64, actions: usize) -> Result<Model, String> {
    let mut rng = Rng::new(seed ^ 0x5eed);
    let mut model = Model::default();
    let mut store: Option<Store> = None;
    for _ in 0..actions {
        let choice = rng.below(100);
        let group: Vec<_> = (0..1 + rng.below(4))
            .map(|_| random_batch(&mut rng))
            .collect();
        if store.is_none() {
            store = reopen(fs, &mut model)?;
        }
        if fs.crashed() {
            break;
        }
        let Some(open) = store.as_mut() else { continue };
        let ok = match choice {
            0..=79 => {
                model.in_flight = group.clone();
                let result = open.write_batches(group);
                if result.is_ok() {
                    model.acknowledge();
                }
                result.is_ok()
            }
            80..=91 => open.compact().is_ok(),
            _ => false, // close and reopen
        };
        if !ok {
            store = None;
        }
    }
    Ok(model)
}

#[derive(Default)]
pub(crate) struct Tally {
    seeds: u64,
    crash_points: u64,
    crash_images: u64,
    recoveries: u64,
    injected_errors: u64,
    pub violations: u64,
    examples: BTreeMap<String, u64>,
    quiet: bool,
}
impl std::fmt::Display for Tally {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} seeds, {} crash points, {} crash states, {} recoveries checked, \
             {} I/O errors injected, {} violations {:?}",
            self.seeds,
            self.crash_points,
            self.crash_images,
            self.recoveries,
            self.injected_errors,
            self.violations,
            self.examples
        )
    }
}
impl Tally {
    fn note(&mut self, result: Result<(), String>, context: String) {
        if let Err(message) = result {
            self.violations += 1;
            let class: String = message
                .split([':', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])
                .next()
                .unwrap()
                .trim()
                .into();
            if self.violations <= 3 && !self.quiet {
                eprintln!("  {context}: {message}");
            }
            *self.examples.entry(class).or_default() += 1;
        }
    }
}

/// Recover one post-crash disk, then prove the recovered store is usable and
/// that what it exposed is durable by appending and losing power again.
fn recover_and_continue(disk: &SimFs, mut model: Model, seed: u64) -> Result<(), String> {
    let mut store = reopen(disk, &mut model)?.ok_or("recovery did not finish")?;
    let after_open = disk.power_loss(seed ^ 1);
    let mut unchanged = model.clone();
    drop(reopen(&after_open, &mut unchanged)?);
    let mut rng = Rng::new(seed);
    model.in_flight = vec![random_batch(&mut rng)];
    store
        .write_batches(model.in_flight.clone())
        .map_err(|e| format!("append after recovery failed: {e}"))?;
    model.acknowledge();
    drop(store);
    reopen(&disk.power_loss(seed ^ 2), &mut model).map(|_| ())
}

/// Crash at every step of every seed's workload. For each crash, build
/// `IMAGES` possible states (one process kill, the rest power losses); recover each, and also crash at every step of that
/// recovery and recover again.
pub(crate) fn explore(
    seeds: std::ops::Range<u64>,
    actions: usize,
    faults: usize,
    sabotage: Sabotage,
) -> Tally {
    const IMAGES: u64 = 4;
    let mut tally = Tally {
        quiet: sabotage != Sabotage::None,
        ..Tally::default()
    };
    let start = |seed| {
        let fs = SimFs::new(seed);
        fs.fail_rate(faults);
        fs.sabotage(sabotage);
        fs
    };
    for seed in seeds {
        tally.seeds += 1;
        let dry = start(seed);
        let result = workload(&dry, seed, actions).map(|_| ());
        tally.injected_errors += dry.injected();
        let failed = result.is_err();
        tally.note(result, format!("seed {seed}, no crash"));
        if failed {
            continue;
        }
        for step in 1..=dry.steps() {
            tally.crash_points += 1;
            let fs = start(seed);
            fs.crash_at(step);
            let model = match workload(&fs, seed, actions) {
                Ok(model) => model,
                Err(e) => {
                    tally.note(Err(e), format!("seed {seed}, before crash step {step}"));
                    continue;
                }
            };
            for image in 0..IMAGES {
                tally.crash_images += 1;
                let salt = Rng::new(seed ^ (step << 20) ^ (image << 50)).next();
                // Image 0 is a process kill; the later power loss inside
                // recover_and_continue then hits a store that has moved on.
                let stop = || match image {
                    0 => fs.process_kill(),
                    _ => fs.power_loss(salt),
                };
                let (disk, probe) = (stop(), stop());
                let context = format!("seed {seed}, crash step {step}, image {image}");
                tally.recoveries += 1;
                let opened = Store::open_on(Arc::new(probe.clone())).is_ok();
                let result = recover_and_continue(&disk, model.clone(), salt);
                tally.note(result, context.clone());
                if !opened {
                    continue;
                }
                for again in 1..=probe.steps() {
                    let disk = stop();
                    disk.crash_at(again);
                    let _ = Store::open_on(Arc::new(disk.clone()));
                    tally.recoveries += 1;
                    let result =
                        recover_and_continue(&disk.power_loss(salt ^ again), model.clone(), salt);
                    tally.note(result, format!("{context}, recovery crash step {again}"));
                }
            }
        }
    }
    tally
}
