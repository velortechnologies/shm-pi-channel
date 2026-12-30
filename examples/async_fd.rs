//! Run two copies in a private tmpfs directory as shown in the README.
use shm_pi_channel::{Mode, channel_async};
use std::io;
use std::os::fd::AsRawFd;
use std::task::{Context, Poll, Waker};

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 || !matches!(args[1].as_str(), "send" | "recv") {
        return Err(io::Error::other("usage: async_fd <send|recv> <path>"));
    }

    // SAFETY: Run only with trusted copies of this binary in one PID namespace,
    // on private tmpfs. Never modify or truncate the file while in use.
    let (tx, rx) = unsafe { channel_async::bounded::<u64>(Mode::OpenOrCreate, &args[2], 1)? };

    // Both endpoints share one driver. The application uses ordinary awaits.
    let driver = rx.driver();
    let mut task = std::pin::pin!(async {
        if args[1] == "send" {
            for n in 1..=3 {
                tx.send(n).await?;
                println!("sent {n}");
            }
        } else {
            for _ in 1..=3 {
                println!("received {}", rx.recv().await?);
            }
        }
        Ok(())
    });

    // Standalone event loop, not code to run inside another executor.
    // A noop waker works ONLY because we re-poll this single task after
    // every dispatch and it awaits nothing except operations on this driver.
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(result) = task.as_mut().poll(&mut cx) {
            return result;
        }

        // Pending: wait for ring completions, not for bytes from the channel.
        let mut fd = libc::pollfd {
            fd: driver.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd; the driver owns the fd throughout poll.
        if unsafe { libc::poll(&mut fd, 1, -1) } < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if fd.revents & libc::POLLIN == 0 {
            return Err(io::Error::other("unexpected ring poll event"));
        }
        driver.dispatch()?;
    }
}
