use shm_pi_channel::{Mode, channel};
use std::{
    env, fs,
    io::{ErrorKind, Result},
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};
const CAP: u32 = 1024;
const P: usize = 500;
fn msg(i: u64) -> [u64; 2] {
    [i, !i]
}
fn timed<T>(k: usize, j: usize, mut f: impl FnMut() -> Result<T>) -> Result<T> {
    let start = Instant::now();
    for retry in 0..=5 {
        match f() {
            Err(e) if e.kind() == ErrorKind::TimedOut => {
                eprintln!(
                    "timeout role={} k={k} j={j} retry={retry}",
                    if k.is_multiple_of(2) { "tx" } else { "rx" }
                );
                if retry == 5 || env::var_os("RETRY").is_none() {
                    return Err(e);
                }
            }
            v => {
                if retry > 0 {
                    eprintln!("recovered k={k} ms={}", start.elapsed().as_millis());
                }
                return v;
            }
        }
    }
    unreachable!()
}
fn main() -> Result<()> {
    let a: Vec<_> = env::args().collect();
    let n: usize = a[1].parse().unwrap();
    assert!((1..=10000).contains(&n));
    let connect = || unsafe { channel::bounded::<[u64; 2]>(Mode::Connect, "queue", CAP) };
    if a.len() == 3 {
        let k: usize = a[2].parse().unwrap();
        let (tx, rx) = connect()?;
        let mut ids = Vec::with_capacity(n * 8);
        fs::write(format!("ready/{k}"), [])?;
        let start = Instant::now();
        while !Path::new("go").exists() {
            assert!(start.elapsed().as_secs() < 120);
            thread::sleep(Duration::from_millis(25));
        }
        if k.is_multiple_of(2) {
            for j in 0..n {
                timed(k, j, || tx.send(msg(((k / 2) * n + j) as u64)))?;
            }
        } else {
            for j in 0..n {
                let m = timed(k, j, || rx.recv())?;
                assert_eq!(m, msg(m[0]));
                ids.extend_from_slice(&m[0].to_le_bytes());
            }
            fs::write(format!("ids/{k}"), ids)?;
        }
        return Ok(());
    }
    fs::create_dir("ready")?;
    fs::create_dir("ids")?;
    drop(unsafe { channel::bounded::<[u64; 2]>(Mode::Main, "queue", CAP)? });
    let exe = env::current_exe()?;
    let mut children = Vec::new();
    for k in 0..P * 2 {
        children.push(Command::new(&exe).arg(&a[1]).arg(k.to_string()).spawn()?);
    }
    let start = Instant::now();
    while fs::read_dir("ready")?.count() != P * 2 {
        assert!(start.elapsed().as_secs() < 20);
        thread::sleep(Duration::from_millis(10));
    }
    println!(
        "ready={} producers={} consumers={} capacity={} each={}",
        children.len(),
        P,
        P,
        CAP,
        n
    );
    let t = Instant::now();
    fs::write("go", [])?;
    let mut failed = 0;
    for (i, c) in children.iter_mut().enumerate() {
        let status = c.wait()?;
        if !status.success() {
            eprintln!("child {i}: {status}");
            failed += 1;
        }
    }
    let secs = t.elapsed().as_secs_f64();
    println!("elapsed={secs:.3}s failed={failed}");
    let mut seen = vec![false; n * P];
    let mut dup = 0;
    for k in (1..P * 2).step_by(2) {
        let Ok(bytes) = fs::read(format!("ids/{k}")) else {
            continue;
        };
        assert_eq!(bytes.len(), 8 * n);
        for &b in bytes.as_chunks::<8>().0 {
            let i = u64::from_le_bytes(b) as usize;
            if std::mem::replace(&mut seen[i], true) {
                dup += 1;
            }
        }
    }
    let missing = seen.iter().filter(|v| !**v).count();
    println!(
        "unique={} missing={missing} duplicates={dup}",
        n * P - missing
    );
    assert_eq!((failed, missing, dup), (0, 0, 0));
    let (tx, rx) = connect()?;
    assert_eq!(rx.try_recv().unwrap_err().kind(), ErrorKind::WouldBlock);
    for i in 0..CAP {
        tx.try_send(msg(i.into()))?;
    }
    assert_eq!(
        tx.try_send(msg(0)).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    for i in 0..CAP {
        assert_eq!(rx.try_recv()?, msg(i.into()));
    }
    assert_eq!(rx.try_recv().unwrap_err().kind(), ErrorKind::WouldBlock);
    println!(
        "PASS full capacity FIFO={CAP}, rate={:.0} msg/s",
        n as f64 * P as f64 / secs
    );
    Ok(())
}
