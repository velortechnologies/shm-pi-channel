use super::*;
use std::{
    env,
    path::PathBuf,
    process::{Child, Command},
    thread,
    time::Instant,
};

const SHORT: Duration = Duration::from_millis(100);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        Self(format!("/dev/shm/shm-pi-{}-{}", std::process::id(), now()).into())
    }
    fn main(&self) -> (channel::Sender<u64>, channel::Receiver<u64>) {
        unsafe { channel::bounded(Mode::Create, &self.0, 7).unwrap() }
    }
    fn start(&self, op: &str) -> Child {
        Command::new(env::current_exe().unwrap())
            .args(["--ignored", "--exact", "checks::worker", "--test-threads=1"])
            .env("PROBE_PATH", &self.0)
            .env("PROBE_OP", op)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
fn until(mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(3));
        thread::sleep(Duration::from_millis(2))
    }
}
fn done(mut c: Child) {
    until(|| c.try_wait().unwrap().is_some());
    assert!(c.wait().unwrap().success())
}
struct Victim(Child);
impl Drop for Victim {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn frozen(p: &Temp, op: &str) -> Victim {
    let v = Victim(p.start(op));
    let path = format!("/proc/{}/status", v.0.id());
    until(|| fs::read_to_string(&path).unwrap().contains("State:\tT"));
    v
}
fn stop() {
    unsafe {
        libc::raise(libc::SIGSTOP);
    }
}
#[test]
#[ignore = "subprocess fixture"]
fn worker() {
    let Ok(path) = env::var("PROBE_PATH") else {
        return;
    };
    let op = env::var("PROBE_OP").unwrap();
    if op == "race" || op == "restart" {
        let (tx, _) = unsafe { channel::bounded::<u64>(Mode::OpenOrCreate, &path, 7).unwrap() };
        tx.send(u64::from(std::process::id())).unwrap();
        return;
    }
    if op == "creator" {
        let (tx, _) = unsafe { channel::bounded::<u64>(Mode::Create, &path, 7).unwrap() };
        tx.send(77).unwrap();
        stop();
        return;
    }
    let (tx, rx) = unsafe { channel::bounded::<u64>(Mode::Open, &path, 7).unwrap() };
    let q = &tx.0;
    let h = q.h();
    match op.as_str() {
        "hold" | "dirty" | "commit" => {
            assert!(unsafe { libc::nice(12) } >= 0);
            let mut slot = if op != "hold" {
                Some(tx.loan().unwrap())
            } else {
                None
            };
            if let Some(l) = &mut slot {
                **l = 123;
            }
            pi::locked(&h.lock, Some(now() + 500 * MS), || {
                if op == "commit" {
                    q.append(true, 0);
                }
                stop();
            })
            .unwrap()
        }
        "reader" => {
            let item = rx.borrow().unwrap();
            assert_eq!(*item, 123);
            stop()
        }
        "journal" => {
            let mut item = tx.loan().unwrap();
            *item = 88;
            pi::locked(&h.lock, Some(now() + 500 * MS), || {
                q.stage_test();
                stop()
            })
            .unwrap()
        }
        "wait" => {
            assert_eq!(rx.recv().unwrap(), 123);
        }
        "send" => tx.send(1).unwrap(),
        #[cfg(feature = "async")]
        "async-in" | "async-out" => {
            let (a, b) = unsafe { channel_async::bounded::<u64>(Mode::Open, &path, 7).unwrap() };
            drive(a.driver(), async {
                for i in 0..1000 {
                    if op == "async-in" {
                        assert_eq!(b.recv().await.unwrap(), i)
                    } else {
                        a.send(i).await.unwrap()
                    }
                }
            });
        }
        s if s.starts_with('p') => {
            let base = s[1..].parse::<u64>().unwrap() * 1000;
            for i in 0..1000 {
                tx.send(base + i).unwrap()
            }
        }
        "consumer" => {
            let ids: Vec<u64> = (0..2000).map(|_| rx.recv().unwrap()).collect();
            fs::write(
                format!("{path}.{}", std::process::id()),
                bytemuck::cast_slice::<u64, u8>(&ids),
            )
            .unwrap();
        }
        _ => panic!(),
    }
}
#[cfg(feature = "async")]
#[test]
fn sync_to_async() {
    let p = Temp::new();
    let (tx, _) = p.main();
    let c = p.start("async-in");
    for i in 0..1000 {
        tx.send(i).unwrap()
    }
    done(c)
}
#[cfg(feature = "async")]
#[test]
fn async_to_sync() {
    let p = Temp::new();
    let (_, rx) = p.main();
    let c = p.start("async-out");
    for i in 0..1000 {
        assert_eq!(rx.recv().unwrap(), i)
    }
    done(c)
}
#[test]
fn creator_gone() {
    let p = Temp::new();
    drop(frozen(&p, "creator"));
    let (_, rx) = unsafe { channel::bounded::<u64>(Mode::Open, &p.0, 7).unwrap() };
    assert_eq!(rx.recv().unwrap(), 77)
}
#[test]
fn death_without_contenders() {
    for op in ["hold", "dirty", "commit"] {
        let p = Temp::new();
        let (tx, rx) = p.main();
        drop(frozen(&p, op));
        if op == "commit" {
            assert_eq!(rx.recv_timeout(SHORT).unwrap(), 123)
        }
        tx.send_timeout(42, SHORT).unwrap();
        assert_eq!(rx.recv_timeout(SHORT).unwrap(), 42);
    }
}
#[test]
fn stalled_owner() {
    let p = Temp::new();
    let (tx, rx) = p.main();
    let holder = frozen(&p, "hold");
    assert_eq!(tx.try_send(7).unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(
        rx.recv_timeout(SHORT).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    drop(holder);
    tx.send(1).unwrap()
}
fn prio(tid: u32) -> i32 {
    fs::read_to_string(format!("/proc/{tid}/stat"))
        .unwrap()
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .nth(15)
        .unwrap()
        .parse()
        .unwrap()
}
#[test]
fn priority_inheritance() {
    let p = Temp::new();
    let (tx, rx) = p.main();
    let holder = frozen(&p, "hold");
    let tid = tx.0.h().lock.load(Acquire) & 0x3fffffff;
    let before = prio(tid);
    let c = p.start("send");
    until(|| prio(tid) < before);
    println!("owner effective priority field: {before} -> {}", prio(tid));
    drop(holder);
    done(c);
    assert_eq!(rx.recv().unwrap(), 1)
}
#[test]
fn mpmc() {
    let p = Temp::new();
    let _ch = p.main();
    let consumers = [p.start("consumer"), p.start("consumer")];
    for c in ["p0", "p1", "p2", "p3"].map(|op| p.start(op)) {
        done(c)
    }
    let mut ids = Vec::new();
    for c in consumers {
        let path = format!("{}.{}", p.0.display(), c.id());
        done(c);
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(path).unwrap();
        ids.extend(
            bytes
                .as_chunks::<8>()
                .0
                .iter()
                .copied()
                .map(u64::from_ne_bytes),
        );
    }
    ids.sort_unstable();
    assert!(ids.into_iter().eq(0..4000));
}
#[cfg(feature = "async")]
#[test]
fn async_both() {
    let p = Temp::new();
    let _ch = p.main();
    let c = p.start("async-in");
    done(p.start("async-out"));
    done(c);
}
#[test]
fn killed_receiver() {
    let p = Temp::new();
    let (tx, rx) = p.main();
    let victim = Victim(p.start("wait"));
    let tasks = format!("/proc/{}/task", victim.0.id());
    until(|| {
        fs::read_dir(&tasks).unwrap().flatten().any(|e| {
            let s = fs::read_to_string(e.path().join("syscall")).unwrap_or_default();
            let mut fields = s.split_whitespace();
            fields.next() == Some(libc::SYS_futex.to_string().as_str())
                && fields.nth(1) == Some("0x9")
        })
    });
    drop(victim);
    tx.send(33).unwrap();
    assert_eq!(rx.recv().unwrap(), 33)
}
#[test]
fn capacity_and_abi() {
    let p = Temp::new();
    let (tx, rx) = p.main();
    unsafe {
        assert!(channel::bounded::<u64>(Mode::Create, &p.0, 7).is_err());
        assert!(channel::bounded::<f64>(Mode::Open, &p.0, 7).is_err());
        assert!(channel::bounded::<u32>(Mode::Open, &p.0, 14).is_err());
    }
    assert_eq!(rx.try_recv().unwrap_err().kind(), ErrorKind::WouldBlock);
    for i in 0..7 {
        tx.try_send(i).unwrap()
    }
    assert_eq!(tx.try_send(9).unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(
        tx.send_timeout(9, SHORT).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    for i in 0..7 {
        assert_eq!(rx.try_recv().unwrap(), i)
    }
}
#[cfg(feature = "async")]
#[test]
fn cancel_both() {
    let p = Temp::new();
    let (s, r) = p.main();
    let (tx, rx) = unsafe { channel_async::bounded::<u64>(Mode::Open, &p.0, 7).unwrap() };
    pending(rx.recv());
    for i in 0..7 {
        s.send(i).unwrap()
    }
    pending(tx.send(9));
    for i in 0..7 {
        assert_eq!(r.recv().unwrap(), i)
    }
    drive(tx.driver(), tx.send(42)).unwrap();
    assert_eq!(drive(rx.driver(), rx.recv()).unwrap(), 42);
    assert_eq!(r.try_recv().unwrap_err().kind(), ErrorKind::WouldBlock);
}
#[test]
fn held_slot() {
    let p = Temp::new();
    let (tx, rx) = unsafe { channel::bounded::<u64>(Mode::Create, &p.0, 2).unwrap() };
    let mut l = tx.loan().unwrap();
    *l = 11;
    let addr = (&*l) as *const u64;
    l.commit().unwrap();
    let b = rx.borrow().unwrap();
    assert_eq!(&*b as *const u64, addr);
    for i in 0..10_000 {
        tx.send(i).unwrap();
        assert_eq!(rx.recv().unwrap(), i);
    }
    assert_eq!(*b, 11);
    drop(b);
    tx.send(1).unwrap();
    tx.send(2).unwrap()
}
#[test]
fn order_and_abort() {
    let p = Temp::new();
    let (tx, rx) = p.main();
    let mut a = tx.loan().unwrap();
    *a = 1;
    let mut b = tx.loan().unwrap();
    *b = 2;
    drop(tx.loan().unwrap());
    b.commit().unwrap();
    a.commit().unwrap();
    let first = rx.borrow().unwrap();
    assert_eq!(*first, 2);
    assert_eq!(rx.recv().unwrap(), 1);
    assert!(rx.try_recv().is_err());
    drop(first);
    for i in 0..7 {
        tx.try_send(i).unwrap()
    }
}
#[test]
fn dead_guards() {
    for op in ["reader", "dirty", "journal"] {
        let p = Temp::new();
        let (tx, rx) = p.main();
        if op == "reader" {
            tx.send(123).unwrap()
        }
        drop(frozen(&p, op));
        if op == "journal" {
            assert_eq!(rx.recv_timeout(SHORT).unwrap(), 88)
        }
        for i in 0..7 {
            tx.send_timeout(i, SHORT).unwrap()
        }
        for i in 0..7 {
            assert_eq!(rx.recv().unwrap(), i)
        }
    }
}
#[test]
fn stalled_drop() {
    let p = Temp::new();
    let (tx, rx) = p.main();
    tx.send(33).unwrap();
    let item = rx.borrow().unwrap();
    let v = frozen(&p, "hold");
    drop(item);
    drop(v);
    for i in 0..7 {
        tx.send_timeout(i, SHORT).unwrap()
    }
}
#[cfg(feature = "async")]
#[test]
fn async_slots() {
    let p = Temp::new();
    let (tx, rx) = unsafe { channel_async::bounded::<[u64; 1024]>(Mode::Create, &p.0, 1).unwrap() };
    let mut l = drive(tx.driver(), tx.loan()).unwrap();
    l.fill(44);
    drive(tx.driver(), l.commit_async()).unwrap();
    let b = drive(rx.driver(), rx.borrow()).unwrap();
    assert_eq!(b[50], 44);
    pending(tx.loan());
    let copy = (*b).to_owned();
    drop(b);
    drive(tx.driver(), tx.send([0; 1024])).unwrap();
    assert_eq!(copy[50], 44);
}

pub(super) fn before_setup() {
    if env::var("PROBE_OP").as_deref() == Ok("race") {
        stop();
    }
}

#[test]
fn crash_before_publication() {
    let p = Temp::new();
    let victim = frozen(&p, "race");
    assert!(!p.0.try_exists().unwrap());
    drop(victim);
    assert!(!p.0.try_exists().unwrap());
    let (tx, rx) = unsafe { channel::bounded::<u64>(Mode::OpenOrCreate, &p.0, 7).unwrap() };
    tx.send(1).unwrap();
    assert_eq!(rx.recv().unwrap(), 1);
}

#[test]
fn concurrent_creators_share_one_queue() {
    let p = Temp::new();
    let mut peers: Vec<_> = (0..4).map(|_| frozen(&p, "race")).collect();
    assert!(!p.0.try_exists().unwrap());
    let mut ids = Vec::new();
    for peer in &peers {
        ids.push(u64::from(peer.0.id()));
        assert_eq!(unsafe { libc::kill(peer.0.id() as i32, libc::SIGCONT) }, 0);
    }
    for peer in &mut peers {
        until(|| peer.0.try_wait().unwrap().is_some());
        assert!(peer.0.wait().unwrap().success());
    }
    let (_, rx) = unsafe { channel::bounded::<u64>(Mode::Open, &p.0, 7).unwrap() };
    let mut got: Vec<_> = (0..4).map(|_| rx.try_recv().unwrap()).collect();
    ids.sort_unstable();
    got.sort_unstable();
    assert_eq!(got, ids);
}

#[test]
fn restart_preserves_pending_messages_sync() {
    let p = Temp::new();
    let first = p.start("restart");
    let id = first.id();
    done(first);
    let ino = fs::metadata(&p.0).unwrap().ino();
    let (_, rx) = unsafe { channel::bounded::<u64>(Mode::OpenOrCreate, &p.0, 7).unwrap() };
    let second = p.start("restart");
    let next = second.id();
    done(second);
    assert_eq!(ino, fs::metadata(&p.0).unwrap().ino());
    assert_eq!(rx.recv().unwrap(), u64::from(id));
    assert_eq!(rx.recv().unwrap(), u64::from(next));
}
#[cfg(feature = "async")]
#[test]
fn restart_preserves_pending_messages() {
    let p = Temp::new();
    let first = p.start("restart");
    let id = first.id();
    done(first);
    let ino = fs::metadata(&p.0).unwrap().ino();
    let (_, rx) = unsafe { channel_async::bounded::<u64>(Mode::OpenOrCreate, &p.0, 7).unwrap() };
    let second = p.start("restart");
    let next = second.id();
    done(second);
    assert_eq!(ino, fs::metadata(&p.0).unwrap().ino());
    assert_eq!(drive(rx.driver(), rx.recv()).unwrap(), u64::from(id));
    assert_eq!(drive(rx.driver(), rx.recv()).unwrap(), u64::from(next));
}

#[test]
fn open_modes_never_reset_existing_files() {
    let p = Temp::new();
    unsafe {
        assert_eq!(
            channel::bounded::<u64>(Mode::Open, &p.0, 7)
                .err()
                .unwrap()
                .kind(),
            ErrorKind::NotFound
        );
        let (tx, rx) = channel::bounded::<u64>(Mode::Create, &p.0, 7).unwrap();
        tx.send(42).unwrap();
        assert_eq!(
            channel::bounded::<u64>(Mode::Create, &p.0, 7)
                .err()
                .unwrap()
                .kind(),
            ErrorKind::AlreadyExists
        );
        assert!(channel::bounded::<f64>(Mode::OpenOrCreate, &p.0, 7).is_err());
        assert!(channel::bounded::<u64>(Mode::OpenOrCreate, &p.0, 8).is_err());
        assert_eq!(rx.recv().unwrap(), 42);
    }
    let other = Temp::new();
    fs::write(&other.0, b"not a queue").unwrap();
    assert!(unsafe { channel::bounded::<u64>(Mode::OpenOrCreate, &other.0, 7) }.is_err());
    assert_eq!(fs::read(&other.0).unwrap(), b"not a queue");
}

#[test]
fn blocking_waits_past_five_seconds() {
    let a = Temp::new();
    let b = Temp::new();
    let (tx, rx) = a.main();
    let (full, drain) = b.main();
    for i in 0..7 {
        full.send(i).unwrap();
    }
    let reader = thread::spawn(move || rx.recv());
    let writer = thread::spawn(move || full.send(7));
    thread::sleep(Duration::from_millis(5300));
    tx.send_timeout(42, SHORT).unwrap();
    assert_eq!(drain.recv_timeout(SHORT).unwrap(), 0);
    assert_eq!(reader.join().unwrap().unwrap(), 42);
    writer.join().unwrap().unwrap();
}

#[cfg(feature = "async")]
#[test]
fn async_waits_past_five_seconds() {
    let a = Temp::new();
    let b = Temp::new();
    let (tx, rx) = unsafe { channel_async::bounded::<u64>(Mode::Create, &a.0, 1).unwrap() };
    let (full, drain) = unsafe { channel_async::bounded::<u64>(Mode::Create, &b.0, 1).unwrap() };
    drive(full.driver(), full.send(1)).unwrap();
    let mut reader = std::pin::pin!(rx.recv());
    let mut writer = std::pin::pin!(full.send(2));
    pending(reader.as_mut());
    pending(writer.as_mut());
    thread::sleep(Duration::from_millis(5300));
    drive(tx.driver(), tx.send(42)).unwrap();
    assert_eq!(drive(drain.driver(), drain.recv()).unwrap(), 1);
    assert_eq!(drive(rx.driver(), reader).unwrap(), 42);
    drive(full.driver(), writer).unwrap();
}

#[cfg(feature = "async")]
fn pending(f: impl Future) {
    let mut f = std::pin::pin!(f);
    assert!(
        f.as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
}

#[cfg(feature = "async")]
fn drive<F: Future>(driver: &channel_async::Driver, f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        if let std::task::Poll::Ready(value) = f.as_mut().poll(&mut cx) {
            return value;
        }
        let mut fd = libc::pollfd {
            fd: driver.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        assert_eq!(unsafe { libc::poll(&mut fd, 1, 2000) }, 1);
        driver.dispatch().unwrap();
    }
}

#[cfg(feature = "async")]
#[test]
fn shared_ring_wakes_only_live_waiters() {
    struct Count(AtomicU32);
    impl std::task::Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }
    let p = Temp::new();
    let (tx, rx) = unsafe { channel_async::bounded::<u64>(Mode::Create, &p.0, 7).unwrap() };
    let count = Arc::new(Count(AtomicU32::new(0)));
    let waker = std::task::Waker::from(count.clone());
    let mut cx = std::task::Context::from_waker(&waker);
    let mut waits: Vec<_> = (0..64).map(|_| Box::pin(rx.recv())).collect();
    for f in &mut waits {
        assert!(f.as_mut().poll(&mut cx).is_pending());
    }
    waits.truncate(2);
    tx.try_send(7).unwrap();
    tx.try_send(8).unwrap();
    for _ in 0..4 {
        let mut fd = libc::pollfd {
            fd: tx.driver().as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        assert_eq!(unsafe { libc::poll(&mut fd, 1, 1000) }, 1);
        rx.driver().dispatch().unwrap();
        if count.0.load(Relaxed) != 0 {
            break;
        }
    }
    assert_eq!(count.0.load(Relaxed), 2);
    assert_eq!(drive(rx.driver(), waits.remove(0)).unwrap(), 7);
    assert_eq!(drive(rx.driver(), waits.remove(0)).unwrap(), 8);
}

#[cfg(feature = "async")]
#[test]
fn async_owner_death_during_retry() {
    let p = Temp::new();
    let (tx, rx) = unsafe { channel_async::bounded::<u64>(Mode::Create, &p.0, 7).unwrap() };
    let holder = frozen(&p, "hold");
    let mut send = std::pin::pin!(tx.send(33));
    pending(send.as_mut());
    drop(holder);
    drive(tx.driver(), send).unwrap();
    assert_eq!(rx.try_recv().unwrap(), 33);
}
