#!/usr/bin/env python3
"""Reproducible benchmark suite for `bsync` (--release) vs local `rsync`.

Measures wall-clock latency (median & min over N runs after warmup),
throughput (MiB/s), and peak RSS (MiB) across local, incremental, and
loopback HTTP streaming/chunked workloads.

Usage:
  make bench
  python3 bench/bench.py --runs 5 --markdown
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent


def _cmd_out(cmd: list[str]) -> str:
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        if res.returncode == 0:
            return res.stdout.strip()
    except OSError:
        pass
    return ""


def collect_env_info(bsync_bin: Path, blood_bin: str) -> dict[str, str]:
    cpu = ""
    if sys.platform == "darwin":
        cpu = _cmd_out(["sysctl", "-n", "machdep.cpu.brand_string"])
        mem_bytes = _cmd_out(["sysctl", "-n", "hw.memsize"])
        ram = f"{int(mem_bytes) // (1024 ** 3)} GiB" if mem_bytes.isdigit() else "unknown"
        os_ver = f"macOS {_cmd_out(['sw_vers', '-productVersion'])} ({platform.machine()})"
    else:
        cpu = platform.processor() or platform.machine()
        ram = "unknown"
        try:
            for line in Path("/proc/meminfo").read_text().splitlines():
                if line.startswith("MemTotal:"):
                    kb = int(line.split()[1])
                    ram = f"{round(kb / (1024 * 1024))} GiB"
                    break
        except OSError:
            pass
        os_ver = f"{platform.system()} {platform.release()} ({platform.machine()})"

    return {
        "date": time.strftime("%Y-%m-%d"),
        "os": os_ver,
        "cpu": f"{cpu} ({os.cpu_count()} cores)",
        "ram": ram,
        "blood": _cmd_out([blood_bin, "--version"]) or "unknown",
        "bsync_sha": _cmd_out(["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"]) or "unknown",
        "bsync_size_mib": f"{bsync_bin.stat().st_size / (1024 * 1024):.2f} MiB",
        "rsync": (_cmd_out(["rsync", "--version"]).splitlines() or ["not installed"])[0],
    }


def run_timed(cmd: list[str], env: dict[str, str] | None = None) -> tuple[float, float]:
    """Returns `(wall_seconds, peak_rss_mib)`."""
    if sys.platform == "darwin":
        wrapped = ["/usr/bin/time", "-l", *cmd]
    else:
        wrapped = ["/usr/bin/time", "-v", *cmd]

    t0 = time.perf_counter()
    res = subprocess.run(wrapped, env=env, capture_output=True, text=True)
    dt = time.perf_counter() - t0
    if res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {cmd}\n{res.stderr}")

    rss_mib = 0.0
    if sys.platform == "darwin":
        m = re.search(r"(\d+)\s+maximum resident set size", res.stderr)
        if m:
            rss_mib = int(m.group(1)) / (1024 * 1024)
    else:
        m = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", res.stderr)
        if m:
            rss_mib = int(m.group(1)) / 1024.0
    return dt, rss_mib


def measure(fn, runs: int, warmup: int) -> dict[str, float]:
    for _ in range(warmup):
        fn()
    dts: list[float] = []
    rsss: list[float] = []
    for _ in range(runs):
        dt, rss = fn()
        dts.append(dt)
        rsss.append(rss)
    return {
        "median_ms": statistics.median(dts) * 1000.0,
        "min_ms": min(dts) * 1000.0,
        "max_ms": max(dts) * 1000.0,
        "peak_rss_mib": max(rsss),
    }


def build_release(blood_bin: str, out_dir: Path) -> Path:
    out_bin = out_dir / "bsync-release"
    res = subprocess.run(
        [blood_bin, "build", "bsync.main", "--release", "-o", str(out_bin)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        raise RuntimeError(f"release build failed:\n{res.stdout}\n{res.stderr}")
    return out_bin


def _bench_http_serve(
    bsync: str,
    src_dir: Path,
    bench_dir: Path,
    mode: str,
    conc: int,
    compress: bool = False,
    cache_dir: Path | None = None,
) -> tuple[float, float, float]:
    srv_dir = bench_dir / "http_srv"
    shutil.rmtree(srv_dir, ignore_errors=True)
    srv_dir.mkdir()
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    srv_env = os.environ.copy()
    if cache_dir is not None:
        shutil.rmtree(cache_dir, ignore_errors=True)
        srv_env["BSYNC_CACHE_DIR"] = str(cache_dir)
    srv = subprocess.Popen(
        [bsync, "serve", str(srv_dir), "--port", str(port), "--token", "bench-tok"],
        env=srv_env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(100):
            try:
                if urllib.request.urlopen(url + "/healthz", timeout=1).status == 200:
                    break
            except OSError:
                time.sleep(0.05)
        env = {**srv_env, "BSYNC_TOKEN": "bench-tok"}
        cmd = [bsync, "run", str(src_dir), url, "--upload-mode", mode, "--concurrency", str(conc)]
        if compress:
            cmd.append("--compress")
        dt, cli_rss = run_timed(cmd, env=env)
        ps = subprocess.run(["ps", "-o", "rss=", "-p", str(srv.pid)], capture_output=True, text=True)
        srv_rss = int(ps.stdout.strip()) / 1024.0 if ps.stdout.strip().isdigit() else 0.0
        return dt, cli_rss, srv_rss
    finally:
        srv.terminate()
        srv.wait(timeout=5)


def _bench_http_raw_stream(bsync: str, src_dir: Path, size_bytes: int, cache_dir: Path | None = None) -> tuple[float, float]:
    sk = socket.socket()
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sk.bind(("127.0.0.1", 0))
    port = sk.getsockname()[1]
    sk.listen(8)
    stop = threading.Event()

    def _loop():
        sk.settimeout(0.1)
        mv = memoryview(bytearray(262144))
        while not stop.is_set():
            try:
                c, _ = sk.accept()
            except socket.timeout:
                continue
            try:
                buf = c.recv(4096)
                if b"GET /v1/list" in buf:
                    c.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]")
                else:
                    _, _, rest = buf.partition(b"\r\n\r\n")
                    rem = size_bytes - len(rest)
                    while rem > 0:
                        n = c.recv_into(mv[: min(len(mv), rem)])
                        if n == 0:
                            break
                        rem -= n
                    c.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            finally:
                c.close()

    th = threading.Thread(target=_loop, daemon=True)
    th.start()
    try:
        env = os.environ.copy()
        if cache_dir is not None:
            shutil.rmtree(cache_dir, ignore_errors=True)
            env["BSYNC_CACHE_DIR"] = str(cache_dir)
        return run_timed([bsync, "run", str(src_dir), f"http://127.0.0.1:{port}", "--upload-mode", "stream"], env=env)
    finally:
        stop.set()
        th.join(timeout=2)
        sk.close()


def run_suite(bsync_bin: Path, runs: int, warmup: int) -> dict:
    bsync = str(bsync_bin)
    has_rsync = shutil.which("rsync") is not None
    bench_dir = Path(tempfile.mkdtemp(prefix="bsync-bench-"))
    cache_dir = bench_dir / "_cache"
    bench_env = {**os.environ, "BSYNC_CACHE_DIR": str(cache_dir)}
    try:
        # Workload A: 2,000 files (~23.8 MiB across 40 subdirs)
        w_small = bench_dir / "small_src"
        w_small.mkdir()
        body_12k = b"fn main() { let x = 42; }\n" * 480
        for d in range(40):
            sub = w_small / f"pkg_{d:02d}"
            sub.mkdir()
            for f in range(50):
                (sub / f"file_{f:02d}.blood").write_bytes(body_12k + f"// {d}:{f}\n".encode())
        small_mib = sum(p.stat().st_size for p in w_small.rglob("*") if p.is_file()) / (1024 * 1024)

        # Workload B: 100 MiB random binary
        big_bytes = 100 * 1024 * 1024
        big_mib = 100.0
        w_big = bench_dir / "big_src"
        w_big.mkdir()
        (w_big / "blob100m.bin").write_bytes(os.urandom(big_bytes))

        # Workload C-text: 20 MiB compressible log/text file
        w_text = bench_dir / "text_src"
        w_text.mkdir()
        log_line = b"2026-12-28T12:00:00Z INFO bsync.worker synced key=src/pkg_01/file_00.blood bytes=12288 status=200\n"
        text_data = log_line * (20 * 1024 * 1024 // len(log_line))
        text_mib = len(text_data) / (1024 * 1024)
        (w_text / "app20m.log").write_bytes(text_data)

        # 1. Local -> Local (2,000 small files: cold, no-op, 10-file incremental edit)
        small_tools = [
            ("bsync run (c=8, cached)", lambda d: [bsync, "run", str(w_small), str(d), "--concurrency", "8"]),
            ("bsync run -c (c=8, full BLAKE3)", lambda d: [bsync, "run", str(w_small), str(d), "--concurrency", "8", "--checksum"]),
        ]
        if has_rsync:
            small_tools.extend([
                ("rsync -ac (checksum)", lambda d: ["rsync", "-ac", str(w_small) + "/", str(d) + "/"]),
                ("rsync -a (mtime/size)", lambda d: ["rsync", "-a", str(w_small) + "/", str(d) + "/"]),
            ])

        small_rows = []
        for label, cmd_fn in small_tools:
            def _cold():
                shutil.rmtree(cache_dir, ignore_errors=True)
                d = bench_dir / "dst_small_cold"
                shutil.rmtree(d, ignore_errors=True)
                d.mkdir()
                return run_timed(cmd_fn(d), env=bench_env)

            cold = measure(_cold, runs, warmup)

            shutil.rmtree(cache_dir, ignore_errors=True)
            d_noop = bench_dir / "dst_small_noop"
            shutil.rmtree(d_noop, ignore_errors=True)
            d_noop.mkdir()
            run_timed(cmd_fn(d_noop), env=bench_env)
            noop = measure(lambda: run_timed(cmd_fn(d_noop), env=bench_env), runs, warmup)

            # Incremental: modify 10 files (10 * ~12 KiB) on each iteration
            incr_gen = [0]

            def _incr():
                incr_gen[0] += 1
                g = incr_gen[0]
                for idx in range(10):
                    p = w_small / f"pkg_{idx:02d}" / "file_00.blood"
                    p.write_bytes(body_12k + f"// edit {idx}:{g}\n".encode())
                return run_timed(cmd_fn(d_noop), env=bench_env)

            incr = measure(_incr, runs, warmup)
            small_rows.append({
                "tool": label,
                "size_mib": round(small_mib, 2),
                "cold": cold,
                "noop": noop,
                "incr10": incr,
            })

        # 2. Local -> Local (100 MiB binary: cold & no-op)
        big_tools = [
            ("bsync run (cached)", lambda d: [bsync, "run", str(w_big), str(d)]),
            ("bsync run -c (full BLAKE3)", lambda d: [bsync, "run", str(w_big), str(d), "--checksum"]),
        ]
        if has_rsync:
            big_tools.extend([
                ("rsync -ac (checksum)", lambda d: ["rsync", "-ac", str(w_big) + "/", str(d) + "/"]),
                ("rsync -a (mtime/size)", lambda d: ["rsync", "-a", str(w_big) + "/", str(d) + "/"]),
            ])

        big_rows = []
        for label, cmd_fn in big_tools:
            def _cold_big():
                shutil.rmtree(cache_dir, ignore_errors=True)
                d = bench_dir / "dst_big_cold"
                shutil.rmtree(d, ignore_errors=True)
                d.mkdir()
                return run_timed(cmd_fn(d), env=bench_env)

            cold = measure(_cold_big, runs, warmup)

            shutil.rmtree(cache_dir, ignore_errors=True)
            d_noop = bench_dir / "dst_big_noop"
            shutil.rmtree(d_noop, ignore_errors=True)
            d_noop.mkdir()
            run_timed(cmd_fn(d_noop), env=bench_env)
            noop = measure(lambda: run_timed(cmd_fn(d_noop), env=bench_env), runs, warmup)

            big_rows.append({
                "tool": label,
                "size_mib": big_mib,
                "cold": cold,
                "noop": noop,
            })

        # 3. Local -> HTTP (loopback)
        http_rows = []
        shutil.rmtree(cache_dir, ignore_errors=True)
        stream_stats = measure(lambda: _bench_http_raw_stream(bsync, w_big, big_bytes, cache_dir), runs, warmup)
        http_rows.append({
            "case": "100 MiB --upload-mode stream (HTTP/1.1 sink)",
            "size_mib": big_mib,
            "median_ms": stream_stats["median_ms"],
            "min_ms": stream_stats["min_ms"],
            "throughput_mibs": big_mib / (stream_stats["median_ms"] / 1000.0),
            "cli_rss_mib": stream_stats["peak_rss_mib"],
            "srv_rss_mib": None,
        })

        for label, src_d, mb, mode, conc, comp in [
            ("100 MiB random --upload-mode chunked (bsync serve)", w_big, big_mib, "chunked", 1, False),
            ("20 MiB text --upload-mode chunked (raw)", w_text, text_mib, "chunked", 1, False),
            ("20 MiB text --compress (-z zstd)", w_text, text_mib, "chunked", 1, True),
            ("2,000 files -> bsync serve (c=8, raw)", w_small, small_mib, "stream", 8, False),
            ("2,000 files -> bsync serve (c=8, -z zstd)", w_small, small_mib, "chunked", 8, True),
        ]:
            for _ in range(warmup):
                _bench_http_serve(bsync, src_d, bench_dir, mode, conc, comp, cache_dir)
            dts, cli_rsss, srv_rsss = [], [], []
            for _ in range(runs):
                dt, cr, sr = _bench_http_serve(bsync, src_d, bench_dir, mode, conc, comp, cache_dir)
                dts.append(dt)
                cli_rsss.append(cr)
                srv_rsss.append(sr)
            med_ms = statistics.median(dts) * 1000.0
            http_rows.append({
                "case": label,
                "size_mib": round(mb, 2),
                "median_ms": med_ms,
                "min_ms": min(dts) * 1000.0,
                "throughput_mibs": mb / (med_ms / 1000.0),
                "cli_rss_mib": max(cli_rsss),
                "srv_rss_mib": max(srv_rsss),
            })

        return {
            "runs": runs,
            "warmup": warmup,
            "small_files": small_rows,
            "large_binary": big_rows,
            "http_loopback": http_rows,
        }
    finally:
        shutil.rmtree(bench_dir, ignore_errors=True)


def render_markdown(env: dict[str, str], data: dict) -> str:
    lines: list[str] = [
        "# Benchmarks",
        "",
        f"Measured on **{env['date']}** via `make bench` (commit `{env['bsync_sha']}`, `{data['warmup']}` warmup + `{data['runs']}` timed runs, reporting median wall time and max peak RSS).",
        "",
        "## Environment",
        "",
        f"- **Machine:** {env['cpu']}, {env['ram']}",
        f"- **OS:** {env['os']}",
        f"- **Toolchain:** `{env['blood']}`",
        f"- **Binary:** `bsync --release` ({env['bsync_size_mib']})",
        f"- **Baseline:** `{env['rsync']}`",
        "",
        "## Methodology notes",
        "",
        "- **Warm page cache:** All runs execute on local SSD with warm OS page cache, isolating userspace hashing, directory traversal, syscall, and loopback TCP overhead.",
        "- **Apples-to-apples comparison:** `bsync run` uses a persisted per-root stat-to-BLAKE3 cache (`(len, mtime, ctime, dev, inode, mode) -> blake3`, cleared before each cold run) so repeat no-op runs skip re-reading unchanged files while keeping full BLAKE3 content diffs across local, HTTP, and S3. `bsync run -c` (`--checksum`) bypasses the cache to force full BLAKE3 hashing every run (directly comparable to `rsync -ac`); `rsync -a` uses `(size, mtime)` metadata only.",
        "- **Memory:** Peak RSS is captured per run via `/usr/bin/time -l` (macOS) / `/usr/bin/time -v` (Linux), plus live `ps -o rss=` for `bsync serve`.",
        "",
        "## 1. Many small files (2,000 files, 23.8 MiB across 40 directories) — Local → Local",
        "",
        "| Tool | Cold median (min) | Cold MiB/s | Cold RSS | 10-file edit median | No-op median (min) | No-op RSS |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in data["small_files"]:
        c, n, inc = r["cold"], r["noop"], r["incr10"]
        tp = r["size_mib"] / (c["median_ms"] / 1000.0)
        lines.append(
            f"| `{r['tool']}` | {c['median_ms']:.1f} ms ({c['min_ms']:.1f}) | {tp:.1f} | {c['peak_rss_mib']:.1f} MiB | "
            f"{inc['median_ms']:.1f} ms | {n['median_ms']:.1f} ms ({n['min_ms']:.1f}) | {n['peak_rss_mib']:.1f} MiB |"
        )

    lines.extend([
        "",
        "## 2. Large binary file (100 MiB random data) — Local → Local",
        "",
        "| Tool | Cold median (min) | Cold MiB/s | Cold RSS | No-op median (min) | No-op RSS |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ])
    for r in data["large_binary"]:
        c, n = r["cold"], r["noop"]
        tp = r["size_mib"] / (c["median_ms"] / 1000.0)
        lines.append(
            f"| `{r['tool']}` | {c['median_ms']:.1f} ms ({c['min_ms']:.1f}) | {tp:.1f} | {c['peak_rss_mib']:.1f} MiB | "
            f"{n['median_ms']:.1f} ms ({n['min_ms']:.1f}) | {n['peak_rss_mib']:.1f} MiB |"
        )

    lines.extend([
        "",
        "## 3. Loopback HTTP sync (`Local → HTTP`)",
        "",
        "| Case | Median (min) | Throughput | Client RSS | `bsync serve` RSS |",
        "| --- | ---: | ---: | ---: | ---: |",
    ])
    for r in data["http_loopback"]:
        srv_str = f"{r['srv_rss_mib']:.1f} MiB" if r["srv_rss_mib"] is not None else "—"
        lines.append(
            f"| {r['case']} | {r['median_ms']:.1f} ms ({r['min_ms']:.1f}) | {r['throughput_mibs']:.1f} MiB/s | "
            f"{r['cli_rss_mib']:.1f} MiB | {srv_str} |"
        )

    lines.extend([
        "",
        "## Reproducing",
        "",
        "```sh",
        "make bench",
        "```",
        "",
    ])
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run bsync release benchmarks.")
    parser.add_argument("--runs", type=int, default=5, help="Timed runs per case (default: 5)")
    parser.add_argument("--warmup", type=int, default=1, help="Warmup runs per case (default: 1)")
    parser.add_argument("--json", action="store_true", help="Emit raw JSON instead of Markdown")
    parser.add_argument("--out", type=str, default="", help="Write report to file path as well as stdout")
    args = parser.parse_args()

    blood_bin = os.environ.get("BLOOD_BIN") or shutil.which("blood") or str(Path.home() / ".blood/bin/blood")
    env_bin = os.environ.get("BSYNC_BIN")
    tmp_bin_dir: Path | None = None
    try:
        if env_bin:
            bsync_bin = Path(env_bin).resolve()
        else:
            tmp_bin_dir = Path(tempfile.mkdtemp(prefix="bsync-bench-bin-"))
            bsync_bin = build_release(blood_bin, tmp_bin_dir)

        env_info = collect_env_info(bsync_bin, blood_bin)
        results = run_suite(bsync_bin, runs=args.runs, warmup=args.warmup)
        output = (
            json.dumps({"env": env_info, "results": results}, indent=2)
            if args.json
            else render_markdown(env_info, results)
        )
        if args.out:
            Path(args.out).write_text(output)
        print(output)
        return 0
    finally:
        if tmp_bin_dir is not None:
            shutil.rmtree(tmp_bin_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
