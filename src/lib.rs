#![deny(missing_docs)]
#![doc = include_str!("../README.md")]
#![cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[cfg(feature = "async")]
mod driver;
mod pi;
mod pool;
pub use pool::{Borrowed, Loan};
mod schema;
#[cfg(test)]
use pi::MS;
use pi::now;
pub use schema::{__mix, ShmData};
pub use shm_pi_derive::ShmData;
use std::{
    ffi::CString,
    fs::{self, OpenOptions},
    io::{Error, ErrorKind, Result},
    mem::size_of,
    os::unix::ffi::OsStrExt,
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering::*},
    },
    time::Duration,
};
const MAGIC: u32 = 0x5049_0003;
// None means try-lock; Some(FOREVER) means block without a deadline.
const FOREVER: u64 = u64::MAX;
/// Select whether to create a queue or attach to one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Create exclusively. An existing name returns `AlreadyExists`.
    Create,
    /// Attach to a compatible queue. A missing name returns `NotFound`.
    Open,
    /// Attach if present, otherwise atomically publish a new queue.
    OpenOrCreate,
}

// Publish a fully initialized O_TMPFILE without replacing an existing entry.
// Following the procfs descriptor link avoids requiring CAP_DAC_READ_SEARCH.
fn publish_file(file: &fs::File, path: &Path) -> Result<()> {
    let source = CString::new(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    let dest = CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: both C strings and the descriptor stay live throughout linkat.
    if unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            dest.as_ptr(),
            libc::AT_SYMLINK_FOLLOW,
        )
    } != 0
    {
        return Err(Error::last_os_error());
    }
    Ok(())
}
#[repr(C, align(64))]
struct Header {
    ready: AtomicU32,
    lock: AtomicU32,
    data: AtomicU32,
    space: AtomicU32,
    state: AtomicU64,
    ns: AtomicU64,
    tag: AtomicU64,
    capacity: AtomicU32,
    width: AtomicU32,
    free: AtomicU64,
    journal: AtomicU64,
    next: AtomicU64,
}
struct Queue<T> {
    #[cfg(feature = "async")]
    driver: Option<Box<driver::Driver>>,
    ptr: NonNull<Header>,
    len: usize,
    offset: usize,
    cap: u32,
    _t: std::marker::PhantomData<T>,
}
// SAFETY: immutable mapping extent for handle lifetime, atomic metadata, PI-serialized slots.
unsafe impl<T: Send> Send for Queue<T> {}
unsafe impl<T: Send + Sync> Sync for Queue<T> {}
impl<T> Drop for Queue<T> {
    fn drop(&mut self) {
        #[cfg(feature = "async")]
        drop(self.driver.take());
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), self.len);
        }
    }
}
fn invalid() -> Error {
    ErrorKind::InvalidData.into()
}
fn deadline(d: Duration) -> u64 {
    now().saturating_add(d.as_nanos().min(u64::MAX as u128) as u64)
}
impl<T: ShmData> Queue<T> {
    fn h(&self) -> &Header {
        unsafe { self.ptr.as_ref() }
    }
    fn open(mode: Mode, path: &Path, cap: u32) -> Result<Arc<Self>> {
        let width = u32::try_from(size_of::<T>()).map_err(|_| invalid())?;
        let align = std::mem::align_of::<T>();
        if cap == 0 || cap > 0x7fff_ffff || width == 0 || align > 4096 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let offset =
            (size_of::<Header>() + size_of::<pool::Meta>() * cap as usize).next_multiple_of(align);
        let len = (cap as usize * width as usize)
            .checked_add(offset)
            .filter(|n| *n <= isize::MAX as usize)
            .ok_or_else(invalid)?;
        let ns = fs::metadata("/proc/thread-self/ns/pid")?.ino();
        let existing = || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(path)
        };
        let file = match mode {
            Mode::Open => Some(existing()?),
            Mode::Create => {
                match fs::symlink_metadata(path) {
                    Ok(_) => return Err(ErrorKind::AlreadyExists.into()),
                    Err(e) if e.kind() == ErrorKind::NotFound => (),
                    Err(e) => return Err(e),
                }
                None
            }
            Mode::OpenOrCreate => match existing() {
                Ok(f) => Some(f),
                Err(e) if e.kind() == ErrorKind::NotFound => None,
                Err(e) => return Err(e),
            },
        };
        let create = file.is_none();
        let f = match file {
            Some(f) => f,
            None => {
                let parent = path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .mode(0o600)
                    .custom_flags(libc::O_TMPFILE)
                    .open(parent)?
            }
        };
        if create {
            let rc = unsafe { libc::posix_fallocate(f.as_raw_fd(), 0, len as i64) };
            if rc != 0 {
                return Err(Error::from_raw_os_error(rc));
            }
        }
        let meta = f.metadata()?;
        if !meta.is_file() || meta.len() != len as u64 {
            return Err(invalid());
        }
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(Error::last_os_error());
        }
        let q = Arc::new(Self {
            ptr: NonNull::new(raw.cast()).ok_or_else(invalid)?,
            len,
            offset,
            cap,
            #[cfg(feature = "async")]
            driver: None,
            _t: std::marker::PhantomData,
        });
        let h = q.h();
        if create {
            h.ns.store(ns, Relaxed);
            h.tag.store(T::SCHEMA_ID, Relaxed);
            h.capacity.store(cap, Relaxed);
            h.width.store(width, Relaxed);
            #[cfg(test)]
            checks::before_setup();
            q.setup();
            h.ready.store(MAGIC, Release);
            if let Err(e) = publish_file(&f, path) {
                if mode != Mode::OpenOrCreate || e.kind() != ErrorKind::AlreadyExists {
                    return Err(e);
                }
                // A concurrent creator won. Release our temporary storage first.
                drop(q);
                drop(f);
                return Self::open(Mode::Open, path, cap);
            }
        } else if h.ready.load(Acquire) != MAGIC
            || h.ns.load(Relaxed) != ns
            || h.tag.load(Relaxed) != T::SCHEMA_ID
            || h.capacity.load(Relaxed) != cap
            || h.width.load(Relaxed) != width
        {
            return Err(invalid());
        }
        Ok(q)
    }
}
macro_rules! endpoints {
    ($is_async:literal) => {
        /// Cloneable endpoint for publishing messages.
        #[derive(Clone)]
        pub struct Sender<T>(pub(super) Arc<Queue<T>>);
        /// Cloneable endpoint that competes with other receivers for messages.
        #[derive(Clone)]
        pub struct Receiver<T>(Arc<Queue<T>>);
        /// Open an experimental bounded FIFO. The message type supplies its schema ID.
        /// # Safety
        /// Use trusted, same-ABI peers, local tmpfs, one PID namespace. Never modify or truncate
        /// the backing file externally. No fork, exec, signal reentry or custom robust-list use
        /// during channel operations. Requires native Linux glibc threads with valid robust heads.
        pub unsafe fn bounded<T: ShmData>(
            mode: Mode,
            path: impl AsRef<Path>,
            capacity: u32,
        ) -> Result<(Sender<T>, Receiver<T>)> {
            #[cfg(feature = "async")]
            let driver = if $is_async {
                Some(Box::new(driver::Driver::new()?))
            } else {
                None
            };
            let q = Queue::open(mode, path.as_ref(), capacity)?;
            #[cfg(feature = "async")]
            let q = {
                let mut q = q;
                Arc::get_mut(&mut q).unwrap().driver = driver;
                q
            };
            Ok((Sender(q.clone()), Receiver(q)))
        }

        impl<T: ShmData> Sender<T> {
            /// Reserve a writable slot without waiting; contention or unavailable slots return `WouldBlock`.
            pub fn try_loan(&self) -> Result<Loan<T>> {
                self.0.reserve(true, None).map(Loan)
            }
            /// Publish a message by value without waiting; contention or unavailable slots return `WouldBlock`.
            pub fn try_send(&self, v: T) -> Result<()> {
                let mut l = self.try_loan()?;
                *l = v;
                l.0.publish(None)
            }
        }
        impl<T: ShmData> Receiver<T> {
            /// Dequeue a message by reference without waiting; contention or unavailable slots return `WouldBlock`. Drop the guard to release the slot.
            pub fn try_borrow(&self) -> Result<Borrowed<T>> {
                self.0.reserve(false, None).map(Borrowed)
            }
            /// Dequeue a message by value without waiting; contention or unavailable slots return `WouldBlock`.
            pub fn try_recv(&self) -> Result<T> {
                Ok(*self.try_borrow()?)
            }
        }
    };
}
/// Blocking channel endpoints.
pub mod channel {
    use super::*;
    endpoints!(false);
    impl<T: ShmData> Sender<T> {
        /// Reserve a writable slot without a deadline.
        pub fn loan(&self) -> Result<Loan<T>> {
            self.0.reserve(true, Some(FOREVER)).map(Loan)
        }
        /// Reserve a writable slot using `d` as the timeout.
        pub fn loan_timeout(&self, d: Duration) -> Result<Loan<T>> {
            self.0.reserve(true, Some(deadline(d))).map(Loan)
        }
        /// Publish a message by value without a deadline.
        pub fn send(&self, v: T) -> Result<()> {
            let mut l = self.loan()?;
            *l = v;
            l.commit()
        }
        /// Publish a message by value using `d` as the timeout.
        pub fn send_timeout(&self, v: T, d: Duration) -> Result<()> {
            let end = deadline(d);
            let mut l = Loan(self.0.reserve(true, Some(end))?);
            *l = v;
            l.0.publish(Some(end))
        }
    }
    impl<T: ShmData> Receiver<T> {
        /// Dequeue a message by reference without a deadline. Drop the guard to release the slot.
        pub fn borrow(&self) -> Result<Borrowed<T>> {
            self.0.reserve(false, Some(FOREVER)).map(Borrowed)
        }
        /// Dequeue a message by reference using `d` as the timeout. Drop the guard to release the slot.
        pub fn borrow_timeout(&self, d: Duration) -> Result<Borrowed<T>> {
            self.0.reserve(false, Some(deadline(d))).map(Borrowed)
        }
        /// Dequeue a message by value without a deadline.
        pub fn recv(&self) -> Result<T> {
            Ok(*self.borrow()?)
        }
        /// Dequeue a message by value using `d` as the timeout.
        pub fn recv_timeout(&self, d: Duration) -> Result<T> {
            Ok(*self.borrow_timeout(d)?)
        }
    }
}
#[cfg(feature = "async")]
/// Async endpoints for Linux 6.7+ with io_uring futex support.
/// Drive the shared ring via [channel_async::Driver::dispatch] on readability.
/// Deadlines are external. No runtime, thread or task is started.
pub mod channel_async {
    use super::*;
    pub use crate::driver::Driver;
    endpoints!(true);
    impl<T> Sender<T> {
        /// Register this shared ring for readable events and call Driver::dispatch.
        pub fn driver(&self) -> &Driver {
            self.0.driver.as_deref().unwrap()
        }
    }
    impl<T> Receiver<T> {
        /// The same completion source as the paired sender and all clones.
        pub fn driver(&self) -> &Driver {
            self.0.driver.as_deref().unwrap()
        }
    }
    impl<T: ShmData> Sender<T> {
        /// Reserve a writable slot without a deadline.
        pub async fn loan(&self) -> Result<Loan<T>> {
            self.0.reserve_async(true).await.map(Loan)
        }
        /// Publish a message by value without a deadline.
        pub async fn send(&self, v: T) -> Result<()> {
            let mut l = self.loan().await?;
            *l = v;
            l.commit_async().await
        }
    }
    impl<T: ShmData> Receiver<T> {
        /// Dequeue a message by reference without a deadline. Drop the guard to release the slot.
        pub async fn borrow(&self) -> Result<Borrowed<T>> {
            self.0.reserve_async(false).await.map(Borrowed)
        }
        /// Dequeue a message by value without a deadline.
        pub async fn recv(&self) -> Result<T> {
            Ok(*self.borrow().await?)
        }
    }
}
#[cfg(test)]
mod checks;
