<h2>
  shm-pi-channel - Shared-memory channels for Rust
  <a href="https://crates.io/crates/shm-pi-channel"><img alt="crates.io" src="https://img.shields.io/crates/v/shm-pi-channel.svg"></a>
  <a href="https://docs.rs/shm-pi-channel"><img alt="docs.rs" src="https://docs.rs/shm-pi-channel/badge.svg"></a>
  <a href="https://github.com/velortechnologies/shm-pi-channel/actions/workflows/ci.yml"><img alt="GitHub Actions CI" src="https://github.com/velortechnologies/shm-pi-channel/actions/workflows/ci.yml/badge.svg"></a>
</h2>

Experimental bounded MPMC FIFO for Rust processes on 64-bit Linux. Sync and
optional async endpoints share a tmpfs queue. A priority-inheritance (PI) futex protects
queue metadata; zero-copy guards hold a slot, not the lock.

## Quick start

```rust
use shm_pi_channel::{Mode, channel};

fn main() -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    let dir = format!("/dev/shm/shm-pi-{}-demo", std::process::id());
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let path = format!("{dir}/events");
    let (tx, _) = unsafe { channel::bounded::<u64>(Mode::OpenOrCreate, &path, 64)? };
    // A second process can open the same path, type and capacity.
    let (_, rx) = unsafe { channel::bounded::<u64>(Mode::Open, &path, 64)? };
    tx.send(42)?;
    assert_eq!(rx.recv()?, 42);
    drop((tx, rx));
    std::fs::remove_dir_all(dir)
}
```

Any peer can start first with `Mode::OpenOrCreate`. Restarting it reopens the
same FIFO, including pending messages. Use `Mode::Create` for exclusive
creation or `Mode::Open` to require an existing queue.

Creation uses tmpfs `O_TMPFILE` and `linkat` via `/proc/self/fd`. Only ready
queues become visible. A crash before publication leaves no named file.
Racing creators can temporarily allocate separate buffers; the first link
wins. Incompatible or damaged files are never reset automatically.
There is no disconnect notification or automatic unlink. Remove the file
only after all peers exit.

The default build is synchronous. Operations wait indefinitely by default.
Sync callers can use `*_timeout`. Both APIs offer immediate `try_*` operations.

## Async (Linux 6.7+)

Enable `--features async` for `channel_async::bounded` and `Loan::commit_async`.
Requires permitted io_uring with FUTEX_WAIT support. Opening an async channel
probes the kernel and fails if unavailable. No runtime, worker threads or tasks
are started by the library.

**Do I need the fd?** Not for sync or immediate `try_*` calls. For
`tx.send(value).await` and `rx.recv().await`, the event loop needs the
driver fd if the operation parks. The fd belongs to the local io_uring,
not the shared file. Do not pass it between processes, read it or close it.

[Runnable example](https://github.com/velortechnologies/shm-pi-channel/blob/main/examples/async_fd.rs)
(Linux 6.7+, two processes, one slot, no runtime):

```sh
cargo build --release --features async --example async_fd
dir=$(mktemp -d /dev/shm/shm-pi.XXXXXX)
target/release/examples/async_fd recv "$dir/queue" &
receiver=$!
target/release/examples/async_fd send "$dir/queue"
wait "$receiver"
rm "$dir/queue"
rmdir "$dir"
```

Either process can start first. The example polls one task, waits in
`poll(2)` only on `Pending`, calls `dispatch()`, then polls the task again.
With an existing executor, integrate the fd into its reactor instead of
blocking an executor thread in `poll(2)`.

**Drive completions yourself.** Before polling futures, register
`rx.driver().as_raw_fd()` (import `std::os::fd::AsRawFd`) for readability
in your event loop. Call `rx.driver().dispatch()?` whenever readable to wake
pending futures. Keep the endpoint alive while registered. A plain executor
without this integration cannot wake parked operations. Set timeouts externally.

Each local async open creates one ring shared by both endpoints and their
clones. Data and space each use one shared futex wait with a 25 ms recovery
recheck. PI lock contention uses timed retries of TRYLOCK_PI (no inherited
priority while awaiting a retry). Cancelling a future unregisters its waker;
the shared wait can finish independently.

## Zero-copy

```rust
use shm_pi_channel::{Mode, channel};

fn main() -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    let dir = format!("/dev/shm/shm-pi-{}-loan", std::process::id());
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let path = format!("{dir}/events");
    let (tx, rx) = unsafe { channel::bounded::<u64>(Mode::OpenOrCreate, &path, 64)? };
    let mut slot = tx.loan()?;
    *slot = 42;                 // initialize every field; slots are reused
    slot.commit()?;
    let item = rx.borrow()?;
    assert_eq!(*item, 42);
    drop(item);                 // return the slot
    drop((tx, rx));
    std::fs::remove_dir_all(dir)
}
```

FIFO follows commit order. Dropping an unpublished loan cancels it. For async
use `loan().await?`, `commit_async().await?` and `borrow().await?`.
A leaked guard can pin a slot until process exit. Recovery replays interrupted
metadata updates but cannot redeliver a message consumed by a dead reader.

## Safety and limits

- Linux 5.14+ (6.7+ for async) with `FUTEX_LOCK_PI2`, native glibc threads and `pidfd_open`.
  Use trusted peers, one PID namespace, identical ABI and local tmpfs. Never
  modify, replace or truncate a live mapping. EXP-005 rejects older layouts.
- Use fixed-width scalars or arrays. For named structs derive `ShmData` and
  bytemuck `Pod` + `Zeroable` with `#[repr(C)]`. No process-local pointers.
  Share the type definition: names and module paths affect the schema ID.
  This detects mismatches, not malicious input. See [schema tests](tests/schema.rs).
- No fork/exec, signal reentry or custom robust lists while mapped. The lock
  temporarily replaces an empty thread robust list; occupied lists return
  `ResourceBusy`. Unrecoverable restore or unlock failures abort the process.
- PI applies to the lock owner, not absent peers or async tasks. Reclaiming
  dead owners may scan all slots and make syscalls even on async or `try_*`
  paths. PID reuse may delay recovery. No hard real-time guarantees.

## Latency benchmarks

x86_64 (i5-12500T), Linux RT, CPUs 8 → 10, SCHED_FIFO 40, SMT siblings offline.
End-to-end latency in **µs**, one message in flight, 120,000 samples per case.

Max is the largest observed latency across six runs, not a guaranteed bound.

| Payload | Zero-copy max | p50 | p99 | Receiver copy max | p50 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | **6.509** | 5.802 | 6.000 | **6.552** | 5.932 | 6.124 |
| 10 KiB | **6.895** | 6.086 | 6.345 | **9.003** | 7.220 | 7.620 |
| 100 KiB | **9.370** | 8.458 | 8.768 | **16.128** | 14.437 | 14.839 |
| 1 MiB | **41.449** | 38.462 | 38.832 | **95.038** | 85.419 | 89.465 |

Both include reservation and fill. Zero-copy stops at access, not a full
payload read. Separate `u64` send/recv: **7.656 µs max**, 7.004 µs p50, 7.211 µs p99.
[Method and summaries](benchmarks/README.md).

## Testing

Run `cargo test --release --locked` with normal nice priority and visible
child tasks in `/proc`. The ignored worker is a subprocess fixture.
Release tests passed on x86_64 Linux and AArch64 Linux
(5.15.148-tegra, statically linked glibc).

On AArch64, [stress500](examples/stress500.rs) ran 500 producers × 100
messages and 500 consumers. Two consumers timed out without retries. With
`RETRY=1`, one timeout recovered: 50,000 unique IDs, no gaps or duplicates,
and all 1,024 slots reusable. This is a saturation test, not a latency bound.

For a 60-second run with 20 producer and 20 consumer processes, use
`cargo test --release --locked --test stability -- --ignored --exact stability --nocapture`.
Each producer sends continuously without retries. The test checks payloads,
unique IDs, per-worker participation and an empty queue after draining.
Allow tmpfs space for 8 bytes per received message plus the queue.
