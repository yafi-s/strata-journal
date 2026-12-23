//! The few filesystem operations the journal depends on. Everything that can
//! affect crash safety goes through this trait, so the simulator in `sim.rs`
//! can fail, tear, reorder, or drop any of it.
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

pub(crate) trait Fs: Send + Sync {
    /// Take exclusive ownership of the directory until the guard is dropped.
    fn lock(&self) -> io::Result<Box<dyn Send + Sync>>;
    /// Open an existing file; `None` when the name does not exist.
    fn open(&self, name: &str) -> io::Result<Option<Box<dyn LogFile>>>;
    /// Create a new, empty file; an existing name is an error.
    fn create(&self, name: &str) -> io::Result<Box<dyn LogFile>>;
    #[allow(dead_code)]
    /// Remove a name; a missing name is not an error.
    fn remove(&self, name: &str) -> io::Result<()>;
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    /// Make completed creates, removes, and renames durable.
    fn sync_dir(&self) -> io::Result<()>;
}

pub(crate) trait LogFile: Send + Sync {
    fn len(&self) -> io::Result<u64>;
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    /// May write fewer bytes than requested, like `pwrite`.
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
}

pub(crate) struct RealFs {
    dir: PathBuf,
}

impl RealFs {
    pub fn new(dir: &Path) -> io::Result<Self> {
        // Requiring an existing directory avoids pretending we fsynced newly
        // created ancestor directories. The caller owns directory provisioning.
        if !dir.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "create the store directory first",
            ));
        }
        Ok(Self {
            dir: dir.to_path_buf(),
        })
    }
}

impl Fs for RealFs {
    fn lock(&self) -> io::Result<Box<dyn Send + Sync>> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join("LOCK"))?;
        unsafe extern "C" {
            fn flock(
                fd: std::os::raw::c_int,
                operation: std::os::raw::c_int,
            ) -> std::os::raw::c_int;
        }
        // SAFETY: lock owns a live descriptor. LOCK_EX|LOCK_NB are 2|4 on the
        // supported Linux/macOS targets. Dropping File releases the kernel lock.
        if unsafe { flock(lock.as_raw_fd(), 2 | 4) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Box::new(lock))
    }
    fn open(&self, name: &str) -> io::Result<Option<Box<dyn LogFile>>> {
        match OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join(name))
        {
            Ok(file) => Ok(Some(Box::new(file))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
    fn create(&self, name: &str) -> io::Result<Box<dyn LogFile>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(self.dir.join(name))?;
        Ok(Box::new(file))
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        match fs::remove_file(self.dir.join(name)) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.dir.join(from), self.dir.join(to))
    }
    fn sync_dir(&self) -> io::Result<()> {
        File::open(&self.dir)?.sync_all()
    }
}

impl LogFile for File {
    fn len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        FileExt::read_at(self, buf, offset)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        FileExt::write_at(self, buf, offset)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        File::set_len(self, len)
    }
    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}
