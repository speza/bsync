# Benchmarks

Measured on **2026-12-28** via `make bench` (`v0.1.0`, `1` warmup + `5` timed runs, reporting median wall time and max peak RSS) against **GNU `rsync 3.5.2`** (protocol 33, with `xxhash`).

![bsync vs GNU rsync 3.5.2 benchmarks](media/benchmarks.png)

## Environment

- **Machine:** Apple M2 Pro (12 cores), 32 GiB
- **OS:** macOS 26.6.2 (arm64)
- **Toolchain:** `blood 0.0.25 (store vintage #e480e909)`
- **Binary:** `bsync --release` (2.92 MiB)
- **Baseline:** `rsync  version 3.5.2  protocol version 33` (Homebrew GNU rsync with `xxhash`)

## Methodology & honest caveats

- **Warm page cache:** All runs execute on local SSD with warm OS page cache, isolating userspace hashing, directory traversal, syscall, and loopback TCP overhead.
- **This compares implementations, not languages:** `bsync` is a small, focused tool (`local` / `http` / `s3`) with parallel workers (`--concurrency 8`) and a persisted stat-to-BLAKE3 cache (`(len, mtime, ctime, dev, inode, mode) -> blake3`, cleared before every cold run). GNU `rsync 3.5.2` is single-threaded, handles far more POSIX features (hardlinks, ACLs, xattrs, rolling-delta wire transfers), and uses non-cryptographic `xxhash` for `-c` checksums.
- **Where GNU `rsync 3.5.2` wins:** On uncached full-checksum no-op scans (`-c`), GNU `rsync -ac` (`xxhash` in C) beats `bsync -c` (full 256-bit cryptographic BLAKE3 in pure Blood): `82.9 ms` vs `116.2 ms` on 2,000 files and `91.2 ms` vs `142.6 ms` on 100 MiB, while `bsync -c` uses 2–3× less memory (`2.9–4.9 MiB` vs `8.9–9.0 MiB`).
- **Memory:** Peak RSS is captured per run via `/usr/bin/time -l` (macOS) / `/usr/bin/time -v` (Linux), plus live `ps -o rss=` for `bsync serve`.

## 1. Many small files (2,000 files, 23.8 MiB across 40 directories) — Local → Local

| Tool | Cold median (min) | Cold MiB/s | Cold RSS | 10-file edit median | No-op median (min) | No-op RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `bsync run (c=8, cached)` | 496.2 ms (493.4) | 48.0 | 9.2 MiB | **20.6 ms** | **15.4 ms** (15.3) | 5.8 MiB |
| `bsync run -c (c=8, full BLAKE3)` | **455.5 ms** (450.5) | **52.3** | **6.4 MiB** | 118.4 ms | 116.2 ms (114.7) | **4.9 MiB** |
| `rsync -ac (checksum, xxhash)` | 549.9 ms (532.2) | 43.3 | 9.1 MiB | 88.1 ms | 82.9 ms (82.6) | 9.0 MiB |
| `rsync -a (mtime/size)` | 507.1 ms (478.8) | 47.0 | 9.0 MiB | 72.8 ms | 41.0 ms (40.5) | 8.9 MiB |

## 2. Large binary file (100 MiB random data) — Local → Local

| Tool | Cold median (min) | Cold MiB/s | Cold RSS | No-op median (min) | No-op RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| `bsync run (cached)` | 161.6 ms (158.9) | 618.7 | 3.1 MiB | **4.6 ms** (4.5) | **2.9 MiB** |
| `bsync run -c (full BLAKE3)` | **160.8 ms** (158.5) | **622.0** | **3.0 MiB** | 142.6 ms (141.4) | **2.9 MiB** |
| `rsync -ac (checksum, xxhash)` | 178.3 ms (171.9) | 560.9 | 9.3 MiB | 91.2 ms (63.1) | 8.9 MiB |
| `rsync -a (mtime/size)` | 160.8 ms (156.1) | 621.9 | 9.1 MiB | 36.4 ms (35.2) | 8.7 MiB |

## 3. Loopback HTTP sync (`Local → HTTP`)

| Case | Median (min) | Throughput | Client RSS | `bsync serve` RSS |
| --- | ---: | ---: | ---: | ---: |
| 100 MiB `--upload-mode stream` (HTTP/1.1 sink) | 174.4 ms (173.7) | 573.3 MiB/s | 3.7 MiB | — |
| 100 MiB random `--upload-mode chunked` (`bsync serve`) | 362.6 ms (359.6) | 275.8 MiB/s | 11.8 MiB | 8.5 MiB |
| 20 MiB text `--upload-mode chunked` (raw) | 92.0 ms (90.5) | 217.4 MiB/s | 17.8 MiB | 9.5 MiB |
| 20 MiB text `--compress` (`-z` zstd) | 89.4 ms (88.8) | 223.7 MiB/s | 7.1 MiB | 8.7 MiB |
| 2,000 files → `bsync serve` (c=8, raw) | 504.5 ms (499.5) | 47.2 MiB/s | 9.4 MiB | 3.5 MiB |
| 2,000 files → `bsync serve` (c=8, `-z` zstd) | 500.1 ms (494.2) | 47.6 MiB/s | 9.7 MiB | 3.5 MiB |

## Reproducing

```sh
# Against your PATH's rsync (use Homebrew GNU rsync on macOS for protocol 33 / xxhash)
PATH="/opt/homebrew/bin:$PATH" make bench
```
