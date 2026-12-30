//! Run explicitly: cargo test --release --locked --test stability -- --ignored --nocapture
use shm_pi_channel::{Mode, channel};
use std::{
    env, fs,
    io::{self, Write},
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};
const N: usize = 20;
const CAP: u32 = 1024;
const RUN: Duration = Duration::from_secs(60);
const STOP: u64 = u64::MAX;

fn wait_for(mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "startup timed out"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
#[ignore = "worker launched by stability"]
fn worker() -> io::Result<()> {
    let Ok(id) = env::var("SHMPI_STABILITY_WORKER") else {
        return Ok(());
    };
    let k: usize = id.parse().unwrap();
    let (tx, rx) = unsafe { channel::bounded::<[u64; 2]>(Mode::Connect, "queue", CAP)? };
    fs::write(format!("ready/{k}"), [])?;
    wait_for(|| Path::new("go").exists());
    if k < N {
        let start = Instant::now();
        let mut count = 0u64;
        while start.elapsed() < RUN {
            let id = count * N as u64 + k as u64;
            tx.send([id, !id])?;
            count += 1;
        }
        fs::write(format!("sent-{k}"), count.to_string())?;
    } else {
        let mut out = io::BufWriter::new(fs::File::create(format!("received-{k}"))?);
        loop {
            let [id, check] = rx.recv()?;
            assert_eq!(check, !id);
            if id == STOP {
                break;
            }
            out.write_all(&id.to_le_bytes())?;
        }
        out.flush()?;
    }
    Ok(())
}

struct Run(Vec<Child>, std::path::PathBuf);
impl Drop for Run {
    fn drop(&mut self) {
        for c in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
        let _ = fs::remove_dir_all(&self.1);
    }
}
fn join(children: &mut [Child], deadline: Instant) -> io::Result<()> {
    for child in children {
        loop {
            if let Some(status) = child.try_wait()? {
                assert!(status.success(), "worker {}: {status}", child.id());
                break;
            }
            assert!(Instant::now() < deadline, "worker stalled");
            thread::sleep(Duration::from_millis(10));
        }
    }
    Ok(())
}

#[test]
#[ignore = "60 s multiprocess load"]
fn stability() -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    let dir = std::path::PathBuf::from(format!("/dev/shm/shmpi-stability-{}", std::process::id()));
    fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let mut run = Run(Vec::new(), dir.clone());
    fs::create_dir(dir.join("ready"))?;
    let path = dir.join("queue");
    drop(unsafe { channel::bounded::<[u64; 2]>(Mode::Main, &path, CAP)? });
    for k in 0..2 * N {
        run.0.push(
            Command::new(env::current_exe()?)
                .current_dir(&dir)
                .env("SHMPI_STABILITY_WORKER", k.to_string())
                .args(["--exact", "worker", "--ignored"])
                .stdout(std::process::Stdio::null())
                .spawn()?,
        );
    }
    wait_for(|| fs::read_dir(dir.join("ready")).unwrap().count() == 2 * N);
    let (tx, rx) = unsafe { channel::bounded::<[u64; 2]>(Mode::Connect, &path, CAP)? };
    let start = Instant::now();
    let deadline = start + RUN + Duration::from_secs(20);
    fs::write(dir.join("go"), [])?;
    join(&mut run.0[..N], deadline)?;
    for _ in 0..N {
        tx.send([STOP, !STOP])?;
    }
    join(&mut run.0[N..], deadline)?;
    let elapsed = start.elapsed();
    assert!(elapsed >= RUN);
    assert_eq!(rx.try_recv().unwrap_err().kind(), io::ErrorKind::WouldBlock);
    let mut seen = Vec::new();
    for k in 0..N {
        let n: usize = fs::read_to_string(dir.join(format!("sent-{k}")))?
            .parse()
            .unwrap();
        assert!(n > 0);
        seen.push(vec![false; n]);
    }
    let total: usize = seen.iter().map(Vec::len).sum();
    let mut received = 0;
    for k in N..2 * N {
        let data = fs::read(dir.join(format!("received-{k}")))?;
        assert!(!data.is_empty());
        assert_eq!(data.len() % 8, 0);
        for bytes in data.chunks_exact(8) {
            let id = u64::from_le_bytes(bytes.try_into().unwrap()) as usize;
            assert!(
                !std::mem::replace(&mut seen[id % N][id / N], true),
                "duplicate {id}"
            );
            received += 1;
        }
    }
    assert_eq!(total, received);
    println!("{N}+{N} elapsed={elapsed:?} sent={total} received={received} missing=0 duplicates=0");
    Ok(())
}
