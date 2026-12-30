use io_uring::{IoUring, Probe, opcode, squeue, types};
use std::{
    collections::BTreeMap,
    future::Future,
    io::{Error, ErrorKind, Result},
    os::fd::{AsRawFd, RawFd},
    pin::Pin,
    sync::{Mutex, atomic::AtomicU32},
    task::{Context, Poll, Waker},
};

// Lanes: data, space, contended PI lock. One outstanding group per lane.
const RECHECK: types::Timespec = types::Timespec::new().nsec(25_000_000);
const RETRY: types::Timespec = types::Timespec::new().nsec(50_000);
const FUTEX2_SIZE_U32: u32 = 2;

#[derive(Default)]
struct Lane {
    pending: usize,
    waiters: BTreeMap<u64, Waker>,
}

struct State {
    ring: IoUring,
    lanes: [Lane; 3],
    next: u64,
    failed: Option<i32>,
}

/// Shared completion source for both endpoints. Register for readable
/// events and call dispatch from your event loop. No background executor.
pub struct Driver {
    fd: RawFd,
    state: Mutex<State>,
}

impl AsRawFd for Driver {
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl Driver {
    pub(crate) fn new() -> Result<Self> {
        let ring = IoUring::new(8)?;
        let mut probe = Probe::new();
        ring.submitter().register_probe(&mut probe)?;
        for code in [
            opcode::FutexWait::CODE,
            opcode::LinkTimeout::CODE,
            opcode::Timeout::CODE,
        ] {
            if !probe.is_supported(code) {
                return Err(ErrorKind::Unsupported.into());
            }
        }
        Ok(Self {
            fd: ring.as_raw_fd(),
            state: Mutex::new(State {
                ring,
                lanes: Default::default(),
                next: 0,
                failed: None,
            }),
        })
    }

    /// Drain available completions and wake registered futures. Never waits for I/O.
    pub fn dispatch(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let mut ready = Vec::new();
        while let Some(cqe) = {
            let mut cq = state.ring.completion();
            cq.next()
        } {
            let tag = cqe.user_data();
            let lane = &mut state.lanes[(tag / 2) as usize];
            lane.pending -= 1;
            if lane.pending == 0 {
                ready.push(std::mem::take(&mut lane.waiters));
            }
            let err = -cqe.result();
            if err > 0
                && !matches!(
                    err,
                    libc::EINTR | libc::ECANCELED | libc::ETIME | libc::EAGAIN
                )
            {
                state.failed = Some(err);
            }
        }
        let failure = state.failed;
        if failure.is_some() {
            for lane in &mut state.lanes {
                ready.push(std::mem::take(&mut lane.waiters));
            }
        }
        drop(state);
        for w in ready.into_iter().flat_map(BTreeMap::into_values) {
            w.wake();
        }
        failure.map_or(Ok(()), |e| Err(Error::from_raw_os_error(e)))
    }

    pub(crate) fn wait<'a>(
        &'a self,
        signal: Option<(bool, &'a AtomicU32, u32)>,
    ) -> impl Future<Output = Result<()>> + 'a {
        Wait {
            driver: self,
            signal,
            index: signal.map_or(2, |(send, _, _)| usize::from(send)),
            id: None,
        }
    }
}

impl State {
    fn arm(&mut self, index: usize, signal: Option<(bool, &AtomicU32, u32)>) -> Result<()> {
        let tag = index as u64 * 2;
        let entries = if let Some((_, word, seen)) = signal {
            let wait = opcode::FutexWait::new(
                word.as_ptr(),
                seen.into(),
                u32::MAX.into(),
                FUTEX2_SIZE_U32,
            )
            .build()
            .flags(squeue::Flags::IO_LINK)
            .user_data(tag);
            let timer = opcode::LinkTimeout::new(&RECHECK)
                .build()
                .user_data(tag + 1);
            [wait, timer]
        } else {
            // PI locks are not ordinary futex wait words. Retry TRYLOCK_PI later.
            [
                opcode::Timeout::new(&RETRY).build().user_data(tag),
                opcode::Nop::new().build(),
            ]
        };
        let count = if signal.is_some() { 2 } else { 1 };
        // SAFETY: static timer arguments, shared atomic in the owning Queue.
        // No SQPOLL. The ring is closed before the mapping is released.
        unsafe { self.ring.submission().push_multiple(&entries[..count]) }
            .map_err(|_| Error::other("ring capacity"))?;
        while !self.ring.submission().is_empty() {
            match self.ring.submit() {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                result => {
                    result?;
                }
            }
        }
        self.lanes[index].pending = count;
        Ok(())
    }
}

struct Wait<'a> {
    driver: &'a Driver,
    signal: Option<(bool, &'a AtomicU32, u32)>,
    index: usize,
    id: Option<u64>,
}

impl Future for Wait<'_> {
    type Output = Result<()>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let w = cx.waker().clone();
        let mut s = this.driver.state.lock().unwrap();
        if let Some(e) = s.failed {
            return Poll::Ready(Err(Error::from_raw_os_error(e)));
        }
        if let Some(id) = this.id {
            let Some(old) = s.lanes[this.index].waiters.get_mut(&id) else {
                return Poll::Ready(Ok(()));
            };
            let old = std::mem::replace(old, w);
            drop(s);
            drop(old);
            return Poll::Pending;
        }
        if s.lanes[this.index].pending == 0
            && let Err(e) = s.arm(this.index, this.signal)
        {
            s.failed = Some(e.raw_os_error().unwrap_or(libc::EIO));
            drop(s);
            let _ = this.driver.dispatch();
            return Poll::Ready(Err(e));
        }
        let id = s.next;
        s.next = id.wrapping_add(1);
        this.id = Some(id);
        s.lanes[this.index].waiters.insert(id, w);
        Poll::Pending
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            let old = self.driver.state.lock().unwrap().lanes[self.index]
                .waiters
                .remove(&id);
            drop(old);
        }
    }
}
