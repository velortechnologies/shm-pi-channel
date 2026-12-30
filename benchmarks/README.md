# Lenovo, 2026-12-16
i5-12500T, Tempori RT, CPU 8 -> 10, FIFO 40, SMT siblings offline.
Six runs per case, each 2000 warmup + 20000 measured. One message in flight.
Summary rows (microseconds): end-to-end including slot reservation and fill;
then from just before commit to borrow or full receiver copy; then preparation
(except small, which uses send/recv and has only one measurement).
Zero-copy measures access, not reading the whole block. Observations, not bounds.

Build with cargo build --locked --release --examples. The first series uses
latency (small u64 and 1 MiB); the -kib series uses latency_k{1,10,100}.
Archived bench.py scripts expect those binaries in the working directory,
change CPU settings and require a dedicated, configured host. Inspect before use.
summary.py expects the corresponding raw CSV directory as series/.
Raw archives and host logs are retained separately on ki-dev.
