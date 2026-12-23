//! Atomic write batches in an append-only, checksummed journal.
//! Single-process ownership is enforced by an advisory OS lock. Unix only.
//! A failed write/sync poisons the handle: reopen to determine recovered state.
#![doc = include_str!("../README.md")]
mod codec;
mod fs;
mod journal;
mod shared;
#[cfg(test)]
mod sim;
#[cfg(test)]
mod tests;
mod v1;

use codec::Encoded;
use fs::{Fs, RealFs};
use journal::{apply, Data, Journal};
use std::io;
use std::path::Path;
use std::sync::Arc;

pub use shared::{GroupLimits, SharedStore};

#[cfg(not(unix))]
compile_error!("strata-journal currently supports Unix filesystems only");

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}
impl Mutation {
    fn tag(&self) -> u8 {
        match self {
            Mutation::Put(..) => 1,
            Mutation::Delete(_) => 2,
        }
    }
    fn parts(&self) -> (&[u8], &[u8]) {
        match self {
            Mutation::Put(k, v) => (k, v),
            Mutation::Delete(k) => (k, &[]),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    pub sequence: u64,
    pub keys: usize,
    pub log_bytes: u64,
    pub recovered_tail_bytes: u64,
    /// Batches committed through this handle.
    pub commits: u64,
    /// File syncs those commits needed. Excludes recovery and compaction.
    pub commit_syncs: u64,
}

/// The write or sync behind a commit failed, so the batch may or may not be
/// present after reopening. Carried inside the returned [`io::Error`].
#[derive(Clone, Debug)]
pub struct UncertainCommit {
    source: Arc<io::Error>,
}
impl std::fmt::Display for UncertainCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "uncertain commit outcome: {}", self.source)
    }
}
impl std::error::Error for UncertainCommit {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.source)
    }
}

/// True when `error` means a batch may or may not have been committed.
/// Any other error from a write means it definitely was not.
pub fn is_uncertain(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|e| e.is::<UncertainCommit>())
}
fn uncertain(source: Arc<io::Error>) -> io::Error {
    io::Error::new(source.kind(), UncertainCommit { source })
}

/// The single-owner handle: one sync per batch, borrowed reads. Convert it
/// into a [`SharedStore`] when several threads write.
pub struct Store {
    journal: Journal,
    data: Data,
    recovered_tail_bytes: u64,
}

impl Store {
    pub fn open(directory: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_on(Arc::new(RealFs::new(directory.as_ref())?))
    }
    fn open_on(fs: Arc<dyn Fs>) -> io::Result<Self> {
        let (journal, data, recovered_tail_bytes) = Journal::open(fs)?;
        Ok(Self {
            journal,
            data,
            recovered_tail_bytes,
        })
    }
    pub fn get(&self, key: &[u8]) -> io::Result<Option<&[u8]>> {
        self.journal.healthy()?;
        Ok(self.data.get(key).map(Vec::as_slice))
    }
    /// Operations are applied in batch order. One fsync is the durability
    /// boundary. An I/O error has an uncertain outcome and poisons this handle.
    pub fn write_batch(&mut self, ops: Vec<Mutation>) -> io::Result<u64> {
        self.journal.healthy()?;
        self.commit(vec![Encoded::new(ops)?])
    }
    fn commit(&mut self, group: Vec<Encoded>) -> io::Result<u64> {
        self.journal.commit(&group)?;
        for batch in group {
            apply(&mut self.data, batch.ops);
        }
        Ok(self.journal.sequence)
    }
    pub fn stats(&self) -> io::Result<Stats> {
        self.journal.healthy()?;
        Ok(self.current_stats())
    }
    fn current_stats(&self) -> Stats {
        Stats {
            keys: self.data.len(),
            recovered_tail_bytes: self.recovered_tail_bytes,
            ..self.journal.stats()
        }
    }
    pub fn scan_prefix(&self, prefix: &[u8], limit: usize) -> io::Result<Vec<(&[u8], &[u8])>> {
        self.journal.healthy()?;
        Ok(self
            .data
            .range(prefix.to_vec()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .take(limit)
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect())
    }
    /// Rewrite the journal as a snapshot of live data, streamed in frames of
    /// about 1 MiB. Rename is atomic on the same local filesystem. Sidecar LOCK
    /// survives journal replacement.
    pub fn compact(&mut self) -> io::Result<()> {
        self.journal.compact(&self.data)
    }

    // The simulator commits whole groups without needing threads.
    #[cfg(test)]
    fn write_batches(&mut self, batches: Vec<Vec<Mutation>>) -> io::Result<()> {
        let group: io::Result<Vec<_>> = batches.into_iter().map(Encoded::new).collect();
        self.commit(group?).map(|_| ())
    }
}
