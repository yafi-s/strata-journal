//! Group commit. Writers queue encoded batches; the writer at the front leads.
//! It appends every batch queued behind it with one write and one sync, then
//! acknowledges them all and hands leadership to the next writer in line.
use crate::codec::Encoded;
use crate::journal::{apply, poisoned, Data, Journal};
use crate::{uncertain, Mutation, Stats, Store};
use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};

/// Bounds on commit grouping and queueing. A single batch larger than a byte
/// limit is still accepted, alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupLimits {
    /// Most encoded bytes one group appends before its sync.
    pub group_bytes: usize,
    /// Most batches queued or being written; further writers block.
    pub queued_batches: usize,
    /// Most encoded bytes queued or being written; further writers block.
    pub queued_bytes: usize,
}
impl Default for GroupLimits {
    fn default() -> Self {
        Self {
            group_bytes: 4 * 1024 * 1024,
            queued_batches: 1024,
            queued_bytes: 64 * 1024 * 1024,
        }
    }
}

/// A cloneable, thread-safe handle to one open store.
///
/// Batches keep the guarantees of [`Store::write_batch`]: each is atomic, and
/// success means it is durable. Concurrent calls share a sync. No timer delays
/// a commit to wait for company; groups form from what arrives during a sync.
#[derive(Clone)]
pub struct SharedStore(Arc<Shared>);

struct Shared {
    limits: GroupLimits,
    queue: Mutex<Queue>,
    space: Condvar,
    // Locked only by the current leader, so never contended.
    journal: Mutex<Journal>,
    // Durable state only. Written after a sync, never held across I/O by a
    // commit, so readers do not wait for the disk.
    view: RwLock<View>,
}
struct View {
    data: Data,
    stats: Stats,
    poisoned: bool,
}
#[derive(Default)]
struct Queue {
    entries: VecDeque<Entry>,
    bytes: usize,
}
struct Entry {
    // Taken by the leader; the entry stays queued until its group finishes.
    work: Option<Work>,
    bytes: usize,
    waiter: Arc<Waiter>,
}
enum Work {
    Batch(Encoded),
    Compact,
}
#[derive(Default)]
struct Waiter {
    wake: Condvar, // always used with the queue mutex
    result: Mutex<Option<io::Result<u64>>>,
}

// Panics cannot leave these guarded values half-updated in a way that matters:
// an unfinished commit poisons the store through `Leading`.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl From<Store> for SharedStore {
    fn from(store: Store) -> Self {
        Self::with_limits(store, GroupLimits::default())
    }
}

impl SharedStore {
    pub fn with_limits(store: Store, limits: GroupLimits) -> Self {
        let view = View {
            poisoned: store.journal.poisoned,
            stats: store.current_stats(),
            data: store.data,
        };
        Self(Arc::new(Shared {
            limits,
            queue: Mutex::default(),
            space: Condvar::new(),
            journal: Mutex::new(store.journal),
            view: RwLock::new(view),
        }))
    }

    /// Commit one batch, blocking until it is durable, and return its sequence.
    ///
    /// If the append or sync fails, every batch in that group gets an error for
    /// which [`crate::is_uncertain`] is true. Batches still queued behind it
    /// were never written and get a plain error.
    pub fn write_batch(&self, ops: Vec<Mutation>) -> io::Result<u64> {
        let batch = Encoded::new(ops)?;
        let bytes = batch.payload.len();
        self.submit(Work::Batch(batch), bytes)
    }

    /// Compact in queue order. Writers wait; readers continue.
    pub fn compact(&self) -> io::Result<()> {
        self.submit(Work::Compact, 0).map(|_| ())
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.read(|view| view.data.get(key).cloned())
    }

    pub fn scan_prefix(&self, prefix: &[u8], limit: usize) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.read(|view| {
            view.data
                .range(prefix.to_vec()..)
                .take_while(|(key, _)| key.starts_with(prefix))
                .take(limit)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        })
    }

    pub fn stats(&self) -> io::Result<Stats> {
        self.read(|view| view.stats)
    }

    fn read<T>(&self, f: impl FnOnce(&View) -> T) -> io::Result<T> {
        let view = self.0.view.read().unwrap_or_else(PoisonError::into_inner);
        match view.poisoned {
            true => Err(poisoned()),
            false => Ok(f(&view)),
        }
    }

    fn submit(&self, work: Work, bytes: usize) -> io::Result<u64> {
        let shared = &*self.0;
        let waiter = Arc::new(Waiter::default());
        let mut queue = lock(&shared.queue);
        while queue.entries.len() >= shared.limits.queued_batches.max(1)
            || (!queue.entries.is_empty() && queue.bytes + bytes > shared.limits.queued_bytes)
        {
            queue = wait(&shared.space, queue);
        }
        queue.bytes += bytes;
        queue.entries.push_back(Entry {
            work: Some(work),
            bytes,
            waiter: waiter.clone(),
        });
        loop {
            if let Some(result) = lock(&waiter.result).take() {
                return result;
            }
            if Arc::ptr_eq(&queue.entries[0].waiter, &waiter) {
                break;
            }
            queue = wait(&waiter.wake, queue);
        }
        let (group, count) = take_group(&mut queue, shared.limits.group_bytes);
        drop(queue);
        let leading = Leading {
            shared,
            count,
            finished: false,
        };
        let result = shared.perform(group);
        leading.finish(result);
        let result = lock(&waiter.result).take();
        result.expect("the leader is part of its own group")
    }
}

fn wait<'a>(condvar: &Condvar, queue: MutexGuard<'a, Queue>) -> MutexGuard<'a, Queue> {
    condvar.wait(queue).unwrap_or_else(PoisonError::into_inner)
}

enum Group {
    Batches(Vec<Encoded>),
    Compact,
}

/// Take the longest run of batches at the front that fits, or one compaction.
fn take_group(queue: &mut Queue, max_bytes: usize) -> (Group, usize) {
    let mut batches = Vec::new();
    let mut bytes = 0;
    for entry in &mut queue.entries {
        bytes += entry.bytes;
        match &entry.work {
            Some(Work::Batch(_)) if batches.is_empty() || bytes <= max_bytes => {}
            Some(Work::Compact) if batches.is_empty() => return (Group::Compact, 1),
            _ => break,
        }
        if let Some(Work::Batch(batch)) = entry.work.take() {
            batches.push(batch);
        }
    }
    let count = batches.len();
    (Group::Batches(batches), count)
}

impl Shared {
    /// Returns the sequence of the last batch written.
    fn perform(&self, group: Group) -> io::Result<u64> {
        let mut journal = lock(&self.journal);
        let batches = match group {
            Group::Compact => {
                let view = self.view.read().unwrap_or_else(PoisonError::into_inner);
                journal.compact(&view.data)?;
                Vec::new()
            }
            Group::Batches(batches) => {
                journal.commit(&batches)?;
                batches
            }
        };
        let mut view = self.view.write().unwrap_or_else(PoisonError::into_inner);
        for batch in batches {
            apply(&mut view.data, batch.ops);
        }
        view.stats = Stats {
            keys: view.data.len(),
            recovered_tail_bytes: view.stats.recovered_tail_bytes,
            ..journal.stats()
        };
        Ok(journal.sequence)
    }
}

/// The current leader's obligation to answer its whole group. If it unwinds
/// instead, the group still gets an error rather than waiting forever.
struct Leading<'a> {
    shared: &'a Shared,
    count: usize,
    finished: bool,
}
impl Leading<'_> {
    fn finish(mut self, result: io::Result<u64>) {
        self.answer(result);
        self.finished = true;
    }
    fn answer(&self, result: io::Result<u64>) {
        let shared = self.shared;
        if lock(&shared.journal).poisoned {
            // Before any waiter learns of the failure, so none can still read.
            let mut view = shared.view.write().unwrap_or_else(PoisonError::into_inner);
            view.poisoned = true;
        }
        let mut queue = lock(&shared.queue);
        for index in 0..self.count {
            let entry = queue.entries.pop_front().expect("group is still queued");
            queue.bytes -= entry.bytes;
            let result = match &result {
                Ok(last) => Ok(last - (self.count - 1 - index) as u64),
                Err(error) => Err(duplicate(error)),
            };
            *lock(&entry.waiter.result) = Some(result);
            entry.waiter.wake.notify_one();
        }
        if let Some(next) = queue.entries.front() {
            next.waiter.wake.notify_one();
        }
        shared.space.notify_all();
    }
}
impl Drop for Leading<'_> {
    fn drop(&mut self) {
        if !self.finished {
            lock(&self.shared.journal).poisoned = true;
            self.answer(Err(uncertain(
                io::Error::other("commit leader panicked").into(),
            )));
        }
    }
}

fn duplicate(error: &io::Error) -> io::Error {
    match error
        .get_ref()
        .and_then(|e| e.downcast_ref::<crate::UncertainCommit>())
    {
        Some(inner) => uncertain(inner.source.clone()),
        None => io::Error::new(error.kind(), error.to_string()),
    }
}

#[cfg(test)]
impl SharedStore {
    /// Batches and compactions queued or being written.
    pub(crate) fn queued(&self) -> usize {
        lock(&self.0.queue).entries.len()
    }
    /// Stats as of the last successful commit, even after a failure.
    pub(crate) fn last_stats(&self) -> Stats {
        self.0.view.read().unwrap().stats
    }
}
