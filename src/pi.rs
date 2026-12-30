//! Linux-only experiment. Never expose a guard or run caller code in this scope.
use libc::{SYS_futex, syscall, timespec};
use std::{
    io::{Error, ErrorKind, Result},
    mem::size_of,
    sync::atomic::{AtomicU32, Ordering::*},
};
pub(crate) const MS: u64 = 1_000_000;
pub(crate) fn now() -> u64 {
    let mut t = timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t) },
        0
    );
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}
fn ts(end: u64) -> timespec {
    timespec {
        tv_sec: (end / 1_000_000_000) as _,
        tv_nsec: (end % 1_000_000_000) as _,
    }
}
fn futex(word: &AtomicU32, op: i32, arg: u32, t: *const timespec) -> Result<()> {
    let rc = unsafe { syscall(SYS_futex, word.as_ptr(), op, arg, t, 0usize, u32::MAX) };
    if rc < 0 {
        Err(Error::last_os_error())
    } else {
        Ok(())
    }
}
pub(crate) fn wait(word: &AtomicU32, seen: u32, end: u64) -> Result<()> {
    match futex(
        word,
        libc::FUTEX_WAIT_BITSET,
        seen,
        &ts(end.min(now() + 25 * MS)),
    ) {
        Err(e)
            if matches!(
                e.raw_os_error(),
                Some(libc::EINTR | libc::EAGAIN | libc::ETIMEDOUT)
            ) =>
        {
            Ok(())
        }
        r => r,
    }
}
pub(crate) fn notify(word: &AtomicU32) {
    word.fetch_add(1, Release);
    // A failed hint cannot undo a commit. All waiters recheck periodically.
    let _ = futex(word, libc::FUTEX_WAKE, i32::MAX as u32, std::ptr::null());
}
#[repr(C)]
struct Head {
    next: usize,
    offset: isize,
    pending: usize,
}
fn register(addr: usize) -> Result<()> {
    if unsafe { syscall(libc::SYS_set_robust_list, addr, size_of::<Head>()) } != 0 {
        Err(Error::last_os_error())
    } else {
        Ok(())
    }
}
fn current() -> Result<usize> {
    let mut addr = 0usize;
    let mut len = 0usize;
    if unsafe { syscall(libc::SYS_get_robust_list, 0, &mut addr, &mut len) } != 0 {
        return Err(Error::last_os_error());
    }
    if len != size_of::<Head>() {
        return Err(ErrorKind::Unsupported.into());
    }
    Ok(addr)
}
struct Restore<'a>(usize, &'a Head, &'a usize);
impl Drop for Restore<'_> {
    fn drop(&mut self) {
        // Never return with a kernel pointer into an expired frame.
        std::hint::black_box((self.1, self.2));
        if register(self.0).is_err() {
            std::process::abort()
        }
    }
}
struct Unlock<'a>(&'a AtomicU32);
impl Drop for Unlock<'_> {
    fn drop(&mut self) {
        std::sync::atomic::fence(Release);
        // A racing waiter may set WAITERS during the kernel's unlock CAS.
        // Never retry after ownership is lost. No unbounded loop on a broken ABI.
        for _ in 0..64 {
            match futex(self.0, libc::FUTEX_UNLOCK_PI, 0, std::ptr::null()) {
                Ok(()) => return,
                Err(e)
                    if e.raw_os_error() == Some(libc::EAGAIN)
                        && self.0.load(Relaxed) & 0x3fff_ffff
                            == unsafe { libc::gettid() } as u32 =>
                {
                    continue;
                }
                _ => break,
            }
        }
        std::process::abort()
    }
}
pub(crate) fn locked<R>(word: &AtomicU32, end: Option<u64>, body: impl FnOnce() -> R) -> Result<R> {
    let old = current()?;
    // Requires a valid native thread runtime head, no reentrant robust-list users.
    if old != 0 {
        let h = old as *const Head;
        let (next, pending) = unsafe {
            (
                (&raw const (*h).next).read_volatile(),
                (&raw const (*h).pending).read_volatile(),
            )
        };
        if next != old || pending != 0 {
            return Err(ErrorKind::ResourceBusy.into());
        }
    }
    // Single stack node linked before acquisition, unlinked after release. Low bit = PI.
    // Kernel only cleans the word if its TID matches the exiting thread.
    let mut head = Head {
        next: 0,
        offset: 0,
        pending: 0,
    };
    let addr = (&raw mut head) as usize;
    let node = addr;
    let n = (&raw const node) as usize;
    head.next = n | 1;
    head.offset = (word.as_ptr() as isize).wrapping_sub(n as isize);
    let _ = std::hint::black_box((&head, &node));
    register(addr)?;
    let _restore = Restore(old, &head, &node);
    loop {
        let r = if end == Some(super::FOREVER) {
            futex(word, 13, 0, std::ptr::null()) // FUTEX_LOCK_PI2, no deadline
        } else if let Some(limit) = end {
            if now() >= limit {
                return Err(ErrorKind::TimedOut.into());
            }
            futex(word, 13, 0, &ts(limit)) // FUTEX_LOCK_PI2, Linux >=5.14, absolute monotonic
        } else {
            futex(word, libc::FUTEX_TRYLOCK_PI, 0, std::ptr::null())
        };
        match r {
            Ok(()) => break,
            Err(e)
                if end.is_some()
                    && matches!(e.raw_os_error(), Some(libc::EINTR | libc::EAGAIN)) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    let _unlock = Unlock(word);
    // Queue state is always committed atomically. No partial payload is published.
    word.fetch_and(!0x4000_0000, AcqRel);
    Ok(body())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restore() {
        let w = AtomicU32::new(0);
        let saved = current().unwrap();
        locked(&w, None, || assert_ne!(current().unwrap(), saved)).unwrap();
        assert_eq!(current().unwrap(), saved);
        assert_eq!(w.load(Relaxed), 0);
    }
    #[test]
    fn nested_rejected() {
        let w = AtomicU32::new(0);
        locked(&w, None, || {
            assert_eq!(
                locked(&w, None, || ()).unwrap_err().kind(),
                ErrorKind::ResourceBusy
            )
        })
        .unwrap();
    }
}
