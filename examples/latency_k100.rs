// Run twice (independent processes), using the same private directory in /dev/shm.
// tx first; rx writes raw nanoseconds to stdout after measurement.
use shm_pi_channel::{Mode, ShmData, channel};
use std::{
    env, fs,
    hint::black_box,
    io::{self, Write},
    sync::atomic::{Ordering, compiler_fence},
};
const N: usize = 100 * 1024;
type Block = [u64; N / 8];
fn clock() -> u64 {
    compiler_fence(Ordering::SeqCst);
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t) },
        0
    );
    compiler_fence(Ordering::SeqCst);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}
fn prepare(cpu: i32) {
    assert_eq!(unsafe { libc::sched_getcpu() }, cpu);
    assert_eq!(unsafe { libc::sched_getscheduler(0) }, libc::SCHED_FIFO);
    assert_eq!(
        unsafe { libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE) },
        0,
        "{}",
        io::Error::last_os_error()
    );
}
fn usage() -> libc::rusage {
    let mut u = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) }, 0);
    u
}
trait Payload: ShmData {
    fn produce(tx: &channel::Sender<Self>, seq: u64);
    fn consume(rx: &channel::Receiver<Self>, seq: u64, copy: bool, dst: &mut [u64]) -> (u64, u64);
}
impl Payload for u64 {
    fn produce(tx: &channel::Sender<Self>, _: u64) {
        tx.send(clock()).unwrap()
    }
    fn consume(rx: &channel::Receiver<Self>, _: u64, _: bool, _: &mut [u64]) -> (u64, u64) {
        let stamp = rx.recv().unwrap();
        let dt = clock() - stamp;
        (dt, dt)
    }
}
fn pattern(i: u64) -> u64 {
    i.wrapping_mul(0x9e3779b97f4a7c15)
}
impl Payload for Block {
    fn produce(tx: &channel::Sender<Self>, i: u64) {
        let start = clock();
        let mut slot = tx.loan().unwrap();
        slot[3..].fill(pattern(i));
        slot[2] = i;
        slot[0] = start;
        slot[1] = clock();
        slot.commit().unwrap()
    }
    fn consume(rx: &channel::Receiver<Self>, i: u64, copy: bool, dst: &mut [u64]) -> (u64, u64) {
        let b = rx.borrow().unwrap();
        let data: &[u64] = if copy {
            dst.clone_from_slice(&b[..]);
            black_box(&*dst)
        } else {
            black_box(&b[..])
        };
        let end = clock();
        let (start, published) = (data[0], data[1]);
        assert_eq!(data[2], i);
        assert_eq!(data[N / 8 - 1], pattern(i));
        assert_eq!(data[3 + (i as usize * 293) % (N / 8 - 3)], pattern(i));
        if i.is_multiple_of(1024) {
            assert!(data[3..].iter().all(|v| *v == pattern(i)))
        }
        assert!(start <= published && published <= end);
        (end - start, end - published)
    }
}
fn run<T: Payload>(sender: bool, copy: bool, warm: u64, count: u64) {
    let mode = if sender { Mode::Main } else { Mode::Connect };
    let (tx, rx) = unsafe { channel::bounded::<T>(mode, "data", 8).unwrap() };
    let (ack, confirm) = unsafe { channel::bounded::<u64>(mode, "ack", 2).unwrap() };
    let mut dst = vec![0u64; N / 8];
    let mut samples = vec![(0u64, 0u64); count as usize];
    prepare(if sender { 8 } else { 10 });
    if sender {
        fs::write("go", "1").unwrap()
    } else {
        ack.send(0).unwrap()
    }
    let mut initial = usage();
    for i in 0..warm + count {
        if i == warm {
            initial = usage()
        }
        if sender {
            assert_eq!(confirm.recv().unwrap(), i);
            // One in flight, settle the reader before timestamping.
            let go = clock() + 15_000;
            while clock() < go {
                std::hint::spin_loop()
            }
            T::produce(&tx, i)
        } else {
            let pair = T::consume(&rx, i, copy, &mut dst);
            if i >= warm {
                samples[(i - warm) as usize] = pair
            }
            ack.send(i + 1).unwrap()
        }
    }
    if sender {
        assert_eq!(confirm.recv().unwrap(), warm + count)
    }
    let u = usage();
    eprintln!(
        "cpu={} n={} faults={}/{} invol={}",
        unsafe { libc::sched_getcpu() },
        count,
        u.ru_minflt - initial.ru_minflt,
        u.ru_majflt - initial.ru_majflt,
        u.ru_nivcsw - initial.ru_nivcsw
    );
    if !sender {
        let mut out = io::BufWriter::new(io::stdout().lock());
        for (a, b) in samples {
            writeln!(out, "{a},{b}").unwrap()
        }
    }
}
fn main() {
    let a: Vec<_> = env::args().collect();
    let tx = a[1] == "tx";
    let warm = a[3].parse().unwrap();
    let n = a[4].parse().unwrap();
    match a[2].as_str() {
        "small" => run::<u64>(tx, false, warm, n),
        "zero" | "clone" => run::<Block>(tx, a[2] == "clone", warm, n),
        _ => panic!(),
    }
}
