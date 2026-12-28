"""Shared helpers for bsync E2E and S3 integration test suites."""

from __future__ import annotations

import hashlib
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.05, msg: str = "condition timed out"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError(msg)


def resolve_bsync_bin(prefix: str = "bsync-bin-") -> tuple[Path, str | None]:
    """Returns `(binary_path, temp_build_dir_or_none)`."""
    env_bin = os.environ.get("BSYNC_BIN")
    if env_bin:
        p = Path(env_bin).resolve()
        if not p.is_file():
            raise RuntimeError(f"BSYNC_BIN does not exist: {p}")
        return p, None

    blood = os.environ.get("BLOOD_BIN") or shutil.which("blood") or str(Path.home() / ".blood/bin/blood")
    build_dir = tempfile.mkdtemp(prefix=prefix)
    out_bin = Path(build_dir) / "bsync"
    try:
        res = subprocess.run(
            [blood, "build", "bsync.main", "-o", str(out_bin)],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            raise RuntimeError(f"failed to build bsync:\n{res.stdout}\n{res.stderr}")
    except BaseException:
        shutil.rmtree(build_dir, ignore_errors=True)
        raise
    return out_bin, build_dir


def stop_process(proc: subprocess.Popen[str], sig: int = signal.SIGTERM, timeout: float = 5.0) -> None:
    if proc.poll() is None:
        proc.send_signal(sig)
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=timeout)


def http_request(
    base_url: str,
    method: str,
    path: str,
    token: str | None = None,
    headers: dict[str, str] | None = None,
    data: bytes | None = None,
) -> tuple[int, bytes]:
    hdrs: dict[str, str] = {}
    if token is not None:
        hdrs["Authorization"] = f"Bearer {token}"
    if headers:
        hdrs.update(headers)
    body = data if method in ("PUT", "POST") else None
    req = urllib.request.Request(base_url + path, data=body, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
