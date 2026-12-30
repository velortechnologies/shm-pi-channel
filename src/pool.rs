use super::*;
use std::ops::{Deref, DerefMut};

const READY: u32 = u32::MAX;
const RETURNED: u32 = u32::MAX - 1;
const READER: u32 = 1 << 30;
const INDEX_MASK: u32 = 0x7fff_ffff;
const READY_RING: u32 = 1 << 31;
#[repr(C)]
pub(super) struct Meta {
    owner: AtomicU32,
    free: AtomicU32,
    ready: AtomicU32,
}
fn dead(owner: u32) -> bool {
    if owner == RETURNED {
        return true;
    }
    if owner == 0 || owner == READY {
        return false;
    }
    let pid = owner & (READER - 1);
    if pid == std::process::id() {
        return false;
    }
    // Process-scoped leases may move between threads. Never evict on mere timeout.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) } as i32;
    if fd < 0 {
        return Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
    }
    let mut p = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let rc = unsafe { libc::poll(&mut p, 1, 0) };
    unsafe {
        libc::close(fd);
    }
    rc == 1 && p.revents & (libc::POLLIN | libc::POLLHUP) != 0
}
impl<T: ShmData> Queue<T> {
    fn meta(&self, i: u32) -> &Meta {
        assert!(i < self.cap);
        unsafe { &*self.ptr.as_ptr().add(1).cast::<Meta>().add(i as usize) }
    }
    pub(super) fn slot(&self, i: u32) -> *mut T {
        assert!(i < self.cap);
        unsafe {
            self.ptr
                .as_ptr()
                .cast::<u8>()
                .add(self.offset)
                .cast::<T>()
                .add(i as usize)
        }
    }
    pub(super) fn setup(&self) {
        for i in 0..self.cap {
            self.meta(i).free.store(i, Relaxed)
        }
        self.h().free.store(self.cap as u64, Relaxed)
    }
    // Only under PI. Tail edits are invisible until journal publication.
    // Replay before every operation, not just on OWNER_DIED (async helpers may acquire first).
    pub(super) fn replay(&self) {
        let h = self.h();
        let j = h.journal.load(Acquire);
        if j == 0 {
            return;
        }
        let idx = (j as u32 & INDEX_MASK) - 1;
        let ring = if j as u32 & READY_RING != 0 {
            &h.state
        } else {
            &h.free
        };
        ring.store(h.next.load(Relaxed), Relaxed);
        self.meta(idx).owner.store((j >> 32) as u32, Release);
        h.journal.store(0, Release);
    }
    fn update(&self, ready: bool, i: u32, owner: u32, next: u64) {
        let h = self.h();
        h.next.store(next, Relaxed);
        let low = (i + 1) | if ready { READY_RING } else { 0 };
        h.journal
            .store(((owner as u64) << 32) | low as u64, Release);
        self.replay()
    }
    fn ring(&self, ready: bool) -> (u32, u32) {
        let h = self.h();
        let v = if ready { &h.state } else { &h.free }.load(Relaxed);
        let head = (v >> 32) as u32;
        let count = v as u32;
        assert!(head < self.cap && count <= self.cap);
        (head, count)
    }
    fn cell(&self, ready: bool, pos: u32) -> &AtomicU32 {
        let m = self.meta(pos);
        if ready { &m.ready } else { &m.free }
    }
    pub(super) fn append(&self, ready: bool, i: u32) {
        let (head, count) = self.ring(ready);
        assert!(count < self.cap);
        self.cell(ready, (head + count) % self.cap)
            .store(i, Relaxed);
        self.update(
            ready,
            i,
            if ready { READY } else { 0 },
            ((head as u64) << 32) | (count + 1) as u64,
        );
    }
    fn signal(&self, send: bool) -> &AtomicU32 {
        if send {
            &self.h().space
        } else {
            &self.h().data
        }
    }
    fn attempt(&self, send: bool, end: Option<u64>) -> Result<Outcome> {
        let h = self.h();
        pi::locked(&h.lock, end, || {
            self.replay();
            let seen = self.signal(send).load(Acquire);
            if send && self.ring(false).1 == 0 {
                for i in 0..self.cap {
                    if dead(self.meta(i).owner.load(Acquire)) {
                        self.append(false, i);
                        break;
                    }
                }
            }
            let (head, count) = self.ring(!send);
            if count == 0 {
                return Outcome::Sleep(seen);
            }
            let i = self.cell(!send, head).load(Relaxed);
            let owner = std::process::id() | if send { 0 } else { READER };
            self.update(
                !send,
                i,
                owner,
                ((((head + 1) % self.cap) as u64) << 32) | (count - 1) as u64,
            );
            Outcome::Done(i)
        })
    }
    pub(super) fn reserve(self: &Arc<Self>, send: bool, end: Option<u64>) -> Result<Lease<T>> {
        loop {
            match self.attempt(send, end)? {
                Outcome::Done(i) => {
                    return Ok(Lease {
                        q: self.clone(),
                        i,
                        active: true,
                    });
                }
                Outcome::Sleep(seq) => {
                    if let Some(limit) = end {
                        pi::wait(self.signal(send), seq, limit)?
                    } else {
                        return Err(ErrorKind::WouldBlock.into());
                    }
                }
            }
        }
    }
    #[cfg(feature = "async")]
    async fn park(self: &Arc<Self>, seq: Option<(bool, u32)>, end: u64) -> Result<()> {
        let q = self.clone();
        let wait = tokio::task::spawn_blocking(move || {
            let slice = end.min(now() + 25 * MS);
            if let Some((send, v)) = seq {
                pi::wait(q.signal(send), v, slice)
            } else {
                match pi::locked(&q.h().lock, Some(slice), || ()) {
                    Err(e) if e.kind() == ErrorKind::TimedOut => Ok(()),
                    r => r,
                }
            }
        });
        if end == FOREVER {
            return wait.await.map_err(Error::other)?;
        }
        tokio::time::timeout(Duration::from_nanos(end.saturating_sub(now())), wait)
            .await
            .map_err(|_| Error::from(ErrorKind::TimedOut))?
            .map_err(Error::other)?
    }
    #[cfg(feature = "async")]
    pub(super) async fn reserve_async(self: &Arc<Self>, send: bool, end: u64) -> Result<Lease<T>> {
        loop {
            if end != FOREVER && now() >= end {
                return Err(ErrorKind::TimedOut.into());
            }
            let seq = match self.attempt(send, None) {
                Ok(Outcome::Done(i)) => {
                    return Ok(Lease {
                        q: self.clone(),
                        i,
                        active: true,
                    });
                }
                Ok(Outcome::Sleep(v)) => Some((send, v)),
                Err(e) if e.kind() == ErrorKind::WouldBlock => None,
                Err(e) => return Err(e),
            };
            self.park(seq, end).await?
        }
    }
}
enum Outcome {
    Done(u32),
    Sleep(u32),
}
pub(super) struct Lease<T: ShmData> {
    q: Arc<Queue<T>>,
    i: u32,
    active: bool,
}
impl<T: ShmData> Lease<T> {
    pub(super) fn publish(&mut self, end: Option<u64>) -> Result<()> {
        let q = &self.q;
        pi::locked(&q.h().lock, end, || {
            q.replay();
            q.append(true, self.i);
            self.active = false;
        })?;
        pi::notify(&q.h().data);
        Ok(())
    }
    #[cfg(feature = "async")]
    pub(super) async fn publish_async(mut self, end: u64) -> Result<()> {
        loop {
            if end != FOREVER && now() >= end {
                return Err(ErrorKind::TimedOut.into());
            }
            match self.publish(None) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => self.q.park(None, end).await?,
                r => return r,
            }
        }
    }
}
impl<T: ShmData> Drop for Lease<T> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let q = &self.q;
        if pi::locked(&q.h().lock, None, || {
            q.replay();
            q.append(false, self.i)
        })
        .is_err()
        {
            // Unique until this store. A later reservation reclaims this index.
            q.meta(self.i).owner.store(RETURNED, Release);
        }
        pi::notify(&q.h().space);
    }
}
/// Exclusive unpublished slot. Contents may be from an earlier message; initialize all fields.
pub struct Loan<T: ShmData>(pub(super) Lease<T>);
/// Immutable dequeued slot. Drop returns capacity, not the message.
pub struct Borrowed<T: ShmData>(pub(super) Lease<T>);
macro_rules! view {
    ($name:ident) => {
        impl<T: ShmData> Deref for $name<T> {
            type Target = T;
            fn deref(&self) -> &T {
                unsafe { &*self.0.q.slot(self.0.i) }
            }
        }
    };
}
view!(Loan);
view!(Borrowed);
impl<T: ShmData> DerefMut for Loan<T> {
    fn deref_mut(&mut self) -> &mut T {
        unsafe { &mut *self.0.q.slot(self.0.i) }
    }
}
impl<T: ShmData> Loan<T> {
    /// Publish the initialized slot without a deadline.
    pub fn commit(mut self) -> Result<()> {
        self.0.publish(Some(FOREVER))
    }
    /// Publish the initialized slot using `d` as the timeout.
    pub fn commit_timeout(mut self, d: Duration) -> Result<()> {
        self.0.publish(Some(deadline(d)))
    }
    #[cfg(feature = "async")]
    /// Publish the initialized slot asynchronously without a deadline.
    pub async fn commit_async(self) -> Result<()> {
        self.0.publish_async(FOREVER).await
    }
}
#[cfg(test)]
impl<T: ShmData> Queue<T> {
    pub(super) fn stage_test(&self) {
        // First slot, empty ready ring: crash after publishing journal but before applying.
        self.cell(true, 0).store(0, Relaxed);
        self.h().next.store(1, Relaxed);
        self.h()
            .journal
            .store(((READY as u64) << 32) | ((READY_RING | 1) as u64), Release);
    }
}
