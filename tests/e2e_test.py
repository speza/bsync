#!/usr/bin/env python3
"""End-to-end integration tests for the compiled `bsync` binary.

Exercises real TCP sockets, raw HTTP/1.1 streaming with Content-Length,
multi-part chunked relay transfers, OS symlink/permission confinement,
real filesystem watching, and SIGTERM shutdown behavior.
"""

from __future__ import annotations

import http.server
import json
import os
import shutil
import signal
import socket
import stat
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

try:
    from tests._helpers import (
        free_port,
        http_request,
        resolve_bsync_bin,
        sha256_file,
        stop_process,
        wait_until,
    )
except ModuleNotFoundError:
    from _helpers import (
        free_port,
        http_request,
        resolve_bsync_bin,
        sha256_file,
        stop_process,
        wait_until,
    )


class _StreamingHttpReceiver:
    """Minimal HTTP/1.1 receiver that reads request bodies incrementally by Content-Length."""

    def __init__(self, expected_token: str, fail_first_key: str | None = None):
        self.expected_token = expected_token
        self.fail_first_key = fail_first_key
        self.lock = threading.Lock()
        self.stored: dict[str, bytes] = {}
        self.content_lengths: dict[str, int] = {}
        self.put_attempts: dict[str, int] = {}
        self.server: http.server.ThreadingHTTPServer | None = None
        self.thread: threading.Thread | None = None
        self.port = 0

    def start(self) -> str:
        receiver = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                return

            def _check_auth(self) -> bool:
                if self.headers.get("Authorization") != f"Bearer {receiver.expected_token}":
                    self.send_response(401)
                    self.send_header("Content-Length", "12")
                    self.end_headers()
                    self.wfile.write(b"unauthorized")
                    return False
                return True

            def do_GET(self):
                if not self._check_auth():
                    return
                if self.path == "/v1/list":
                    body = b"[]"
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_PUT(self):
                if not self._check_auth():
                    return
                if self.path != "/v1/obj":
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return

                key = self.headers.get("X-Bsync-Key", "")
                cl_raw = self.headers.get("Content-Length")
                if cl_raw is None:
                    self.send_response(411)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                content_len = int(cl_raw)

                # Stream body incrementally in 64 KiB chunks by Content-Length
                remaining = content_len
                chunks = []
                while remaining > 0:
                    chunk = self.rfile.read(min(65536, remaining))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    remaining -= len(chunk)
                payload = b"".join(chunks)

                with receiver.lock:
                    attempts = receiver.put_attempts.get(key, 0) + 1
                    receiver.put_attempts[key] = attempts
                    should_fail = receiver.fail_first_key == key and attempts == 1

                if should_fail:
                    msg = b"transient 503"
                    self.send_response(503)
                    self.send_header("Content-Length", str(len(msg)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(msg)
                    return

                with receiver.lock:
                    receiver.stored[key] = payload
                    receiver.content_lengths[key] = content_len

                # Return non-UTF-8 binary bytes on streamed PUT (>2 MiB) to verify
                # header-only status parsing tolerates binary response bodies.
                if content_len > 2 * 1024 * 1024:
                    resp_body = b"\xff\xfeOK"
                else:
                    resp_body = json.dumps({"key": key, "size": len(payload), "hash": "ok"}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(resp_body)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return f"http://127.0.0.1:{self.port}"

    def stop(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=3)


class BsyncE2ETest(unittest.TestCase):
    _build_dir: str | None = None
    bsync_bin: Path

    @classmethod
    def setUpClass(cls):
        cls.bsync_bin, cls._build_dir = resolve_bsync_bin(prefix="bsync-e2e-bin-")

    @classmethod
    def tearDownClass(cls):
        if cls._build_dir:
            shutil.rmtree(cls._build_dir, ignore_errors=True)

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bsync-e2e-"))
        self.addCleanup(lambda: shutil.rmtree(self.tmp, ignore_errors=True))

    def run_bsync(
        self,
        args: list[str],
        env_extra: dict[str, str] | None = None,
        timeout: float = 30.0,
    ) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env.pop("BSYNC_TOKEN", None)
        env["BSYNC_CACHE_DIR"] = str(self.tmp / "_cache")
        if env_extra:
            env.update(env_extra)
        return subprocess.run(
            [str(self.bsync_bin), *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def start_serve(
        self,
        target: str,
        token: str | None = "tok",
        prefix: str | None = None,
        tmpdir: Path | None = None,
    ) -> tuple[subprocess.Popen[str], str, Path]:
        env = os.environ.copy()
        env.pop("BSYNC_TOKEN", None)
        env["BSYNC_CACHE_DIR"] = str(self.tmp / "_cache")
        if token is not None:
            env["BSYNC_TOKEN"] = token
        if tmpdir is not None:
            env["TMPDIR"] = str(tmpdir)

        last_err = ""
        for attempt in range(3):
            port = free_port()
            args = ["serve", target, "--port", str(port)]
            if prefix:
                args.extend(["--prefix", prefix])
            stderr_path = self.tmp / f"serve-{port}-{attempt}.err"
            stderr_file = stderr_path.open("w")
            self.addCleanup(stderr_file.close)
            proc = subprocess.Popen(
                [str(self.bsync_bin), *args],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=stderr_file,
                text=True,
            )

            self.addCleanup(stop_process, proc)

            base_url = f"http://127.0.0.1:{port}"
            exited_early = False

            def _healthy() -> bool:
                nonlocal exited_early
                if proc.poll() is not None:
                    exited_early = True
                    return True
                try:
                    st, _ = http_request(base_url, "GET", "/healthz")
                    return st == 200
                except OSError:
                    return False

            wait_until(_healthy, timeout=6.0, msg=f"bsync serve on {port} did not become healthy")
            if not exited_early:
                return proc, base_url, stderr_path
            last_err = stderr_path.read_text()
            if "Address already in use" not in last_err:
                raise AssertionError(f"bsync serve exited early ({proc.returncode}): {last_err}")

        raise AssertionError(f"bsync serve failed to bind after 3 attempts: {last_err}")

    def test_stream_upload_real_tcp_retries_and_binary_response(self):
        """Real TCP `UploadMode.Stream` sends exact Content-Length, retries 503, and tolerates binary response."""
        src = self.tmp / "src"
        src.mkdir()
        small_bytes = b"small-payload-via-pooled-put\n"
        large_bytes = os.urandom(3 * 1024 * 1024 + 137)  # >2 MiB triggers put_stream_http1
        (src / "small.txt").write_bytes(small_bytes)
        (src / "large.bin").write_bytes(large_bytes)

        receiver = _StreamingHttpReceiver(expected_token="stream-tok", fail_first_key="large.bin")
        url = receiver.start()
        self.addCleanup(receiver.stop)

        res = self.run_bsync(
            ["run", str(src), url, "--upload-mode", "stream", "--concurrency", "2"],
            env_extra={"BSYNC_TOKEN": "stream-tok"},
        )
        self.assertEqual(res.returncode, 0, f"stdout={res.stdout}\nstderr={res.stderr}")
        self.assertIn("2 put", res.stdout)

        self.assertEqual(receiver.stored["small.txt"], small_bytes)
        self.assertEqual(receiver.stored["large.bin"], large_bytes)
        self.assertEqual(receiver.content_lengths["large.bin"], len(large_bytes))
        self.assertGreaterEqual(receiver.put_attempts["large.bin"], 2)

    def test_relay_end_to_end_chunked_http_to_http_prefix_and_delete(self):
        """Live `bsync serve` relays support prefix isolation, >2 MiB chunked uploads, HTTP->HTTP, and --delete."""
        src = self.tmp / "src"
        dst = self.tmp / "dst"
        s1_root = self.tmp / "s1"
        s2_root = self.tmp / "s2"
        s1_tmp = self.tmp / "s1-tmp"
        s2_tmp = self.tmp / "s2-tmp"
        for d in (src, dst, s1_root, s2_root, s1_tmp, s2_tmp):
            d.mkdir()

        (src / "hello.txt").write_text("hello world\n")
        big_path = src / "big5m.bin"
        big_path.write_bytes(os.urandom(5 * 1024 * 1024 + 42))
        (dst / "stale.txt").write_text("must be deleted\n")

        _, url1, _ = self.start_serve(str(s1_root), token="rel-tok", prefix="tenant-a", tmpdir=s1_tmp)
        _, url2, _ = self.start_serve(str(s2_root), token="rel-tok", prefix="tenant-b", tmpdir=s2_tmp)
        self.assertEqual(list(s1_tmp.iterdir()), [])
        self.assertEqual(list(s2_tmp.iterdir()), [])

        # 1. Local -> Relay 1 (chunked) must actually invoke /v1/uploads (creates staging dir, leaves no .part/.key)
        r1 = self.run_bsync(
            ["run", str(src), url1, "--upload-mode", "chunked"],
            env_extra={"BSYNC_TOKEN": "rel-tok"},
        )
        self.assertEqual(r1.returncode, 0, r1.stderr)
        s1_staging = [p for p in s1_tmp.iterdir() if p.name.startswith("bsync-staging-")]
        self.assertEqual(len(s1_staging), 1, "chunked upload should have exercised /v1/uploads staging on relay 1")
        self.assertEqual(list(s1_staging[0].iterdir()), [], "staged .part/.key files must be cleaned after commit")
        self.assertTrue((s1_root / "tenant-a" / "big5m.bin").is_file())
        self.assertEqual(sha256_file(big_path), sha256_file(s1_root / "tenant-a" / "big5m.bin"))

        # 2. Idempotent re-run does zero transfers
        r1_again = self.run_bsync(
            ["run", str(src), url1, "--upload-mode", "chunked"],
            env_extra={"BSYNC_TOKEN": "rel-tok"},
        )
        self.assertEqual(r1_again.returncode, 0, r1_again.stderr)
        self.assertIn("0 put, 0 deleted, 2 skipped", r1_again.stdout)

        # 3. Relay 1 -> Relay 2 (HTTP -> HTTP chunked over real Content-Length stream)
        r2 = self.run_bsync(
            ["run", url1, url2, "--upload-mode", "chunked"],
            env_extra={"BSYNC_TOKEN": "rel-tok"},
        )
        self.assertEqual(r2.returncode, 0, r2.stderr)
        s2_staging = [p for p in s2_tmp.iterdir() if p.name.startswith("bsync-staging-")]
        self.assertEqual(len(s2_staging), 1, "HTTP->HTTP chunked upload should have exercised /v1/uploads on relay 2")
        self.assertEqual(list(s2_staging[0].iterdir()), [])
        self.assertEqual(sha256_file(big_path), sha256_file(s2_root / "tenant-b" / "big5m.bin"))

        # 4. Relay 2 -> Local dst with --delete removes stale file and mirrors binary
        r3 = self.run_bsync(
            ["run", url2, str(dst), "--delete"],
            env_extra={"BSYNC_TOKEN": "rel-tok"},
        )
        self.assertEqual(r3.returncode, 0, r3.stderr)
        self.assertFalse((dst / "stale.txt").exists())
        self.assertEqual((dst / "hello.txt").read_text(), "hello world\n")
        self.assertEqual(sha256_file(big_path), sha256_file(dst / "big5m.bin"))

        # 5. Delete in src -> Relay 1 exercises real TCP `DELETE /v1/obj`
        (src / "hello.txt").unlink()
        r4 = self.run_bsync(
            ["run", str(src), url1, "--delete"],
            env_extra={"BSYNC_TOKEN": "rel-tok"},
        )
        self.assertEqual(r4.returncode, 0, r4.stderr)
        self.assertIn("0 put, 1 deleted", r4.stdout)
        self.assertFalse((s1_root / "tenant-a" / "hello.txt").exists())

    def test_relay_os_security_confinement_and_staging_cleanup(self):
        """Real OS checks: 0700 staging, SIGTERM cleanup, symlink block, .gitignore safety, bad commit preservation."""
        srv_root = self.tmp / "srv"
        outside = self.tmp / "outside"
        staging_parent = self.tmp / "tmp"
        for d in (srv_root, outside, staging_parent):
            d.mkdir()

        (outside / "secret.txt").write_text("TOP_SECRET")
        os.symlink(outside, srv_root / "escape")
        (srv_root / "important.txt").write_bytes(b"ORIGINAL_CRITICAL_DATA")

        proc, base_url, _ = self.start_serve(str(srv_root), token="sec-tok", tmpdir=staging_parent)

        # Unauthenticated & wrong token rejected
        self.assertEqual(http_request(base_url, "GET", "/v1/list")[0], 401)
        self.assertEqual(http_request(base_url, "GET", "/v1/list", token="wrong")[0], 401)

        # Missing key -> 404 without leaking host path
        st, body = http_request(base_url, "GET", "/v1/obj", token="sec-tok", headers={"X-Bsync-Key": "nope.txt"})
        self.assertEqual(st, 404)
        self.assertNotIn(str(srv_root).encode(), body)

        # Symlink escape blocked on GET, PUT, DELETE
        self.assertEqual(
            http_request(base_url, "GET", "/v1/obj", token="sec-tok", headers={"X-Bsync-Key": "escape/secret.txt"})[0],
            400,
        )
        self.assertEqual(
            http_request(
                base_url, "PUT", "/v1/obj", token="sec-tok", headers={"X-Bsync-Key": "escape/pwn.txt"}, data=b"bad"
            )[0],
            400,
        )
        self.assertFalse((outside / "pwn.txt").exists())
        self.assertEqual(
            http_request(base_url, "DELETE", "/v1/obj", token="sec-tok", headers={"X-Bsync-Key": "escape/secret.txt"})[0],
            400,
        )
        self.assertEqual((outside / "secret.txt").read_text(), "TOP_SECRET")

        # .gitignore inside served root must NOT hide objects
        self.assertEqual(
            http_request(
                base_url, "PUT", "/v1/obj", token="sec-tok", headers={"X-Bsync-Key": ".gitignore"}, data=b"*\n"
            )[0],
            200,
        )
        st, list_body = http_request(base_url, "GET", "/v1/list", token="sec-tok")
        self.assertEqual(st, 200)
        keys = [e["key"] for e in json.loads(list_body)]
        self.assertIn("important.txt", keys)

        # Chunked session creates 0700 staging dir; missing/bad BLAKE3 preserves live file
        st, sb = http_request(base_url, "POST", "/v1/uploads", token="sec-tok", headers={"X-Bsync-Key": "important.txt"})
        self.assertEqual(st, 200)
        uid = json.loads(sb)["id"]

        staging_dirs = [p for p in staging_parent.iterdir() if p.name.startswith("bsync-staging-")]
        self.assertEqual(len(staging_dirs), 1)
        self.assertEqual(stat.S_IMODE(staging_dirs[0].stat().st_mode), 0o700)

        self.assertEqual(
            http_request(
                base_url,
                "PUT",
                "/v1/uploads/part",
                token="sec-tok",
                headers={"X-Bsync-Upload-Id": uid, "X-Bsync-Offset": "0"},
                data=b"CORRUPT",
            )[0],
            200,
        )
        # Missing X-Bsync-Blake3 rejected
        self.assertEqual(
            http_request(
                base_url,
                "POST",
                "/v1/uploads/commit",
                token="sec-tok",
                headers={"X-Bsync-Upload-Id": uid, "X-Bsync-Key": "important.txt"},
            )[0],
            400,
        )
        # Wrong X-Bsync-Blake3 rejected and preserves pre-existing data
        self.assertEqual(
            http_request(
                base_url,
                "POST",
                "/v1/uploads/commit",
                token="sec-tok",
                headers={
                    "X-Bsync-Upload-Id": uid,
                    "X-Bsync-Key": "important.txt",
                    "X-Bsync-Blake3": "0" * 64,
                },
            )[0],
            400,
        )
        self.assertEqual((srv_root / "important.txt").read_bytes(), b"ORIGINAL_CRITICAL_DATA")

        # Graceful SIGTERM exits 0 and removes staging dir
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=5)
        self.assertEqual(rc, 0)
        self.assertEqual(list(staging_parent.iterdir()), [])

    def test_watch_live_events_dir_lifecycle_chmod000_and_sigterm(self):
        """Real OS `bsync watch`: live edits, .git/.gitignore, moved dirs, dir->file, chmod 000, SIGTERM flush."""
        src = self.tmp / "wsrc"
        dst = self.tmp / "wdst"
        ext = self.tmp / "ext"
        outside = self.tmp / "outside"
        for d in (src / ".git", src / "sub", src / "dir2file", src / ".bsync-staging", dst, ext, outside):
            d.mkdir(parents=True)

        (src / ".gitignore").write_text("*.log\n")
        (src / ".git" / "HEAD").write_text("ref: main\n")
        (src / ".env").write_text("A=1\n")
        (src / "ignored.log").write_text("skip\n")
        (src / ".bsync-staging" / "skip.txt").write_text("internal\n")
        (src / "sub" / "a.txt").write_text("sub-a\n")
        (src / "dir2file" / "old.txt").write_text("old-dir\n")
        (ext / "moved.txt").write_text("moved-in\n")

        stderr_path = self.tmp / "watch.err"
        stderr_file = stderr_path.open("w")
        self.addCleanup(stderr_file.close)
        watch_env = os.environ.copy()
        watch_env.pop("BSYNC_TOKEN", None)
        watch_env["BSYNC_CACHE_DIR"] = str(self.tmp / "_cache")
        proc = subprocess.Popen(
            [str(self.bsync_bin), "watch", str(src), str(dst), "--delete", "--coalesce-ms", "100"],
            env=watch_env,
            stdout=subprocess.DEVNULL,
            stderr=stderr_file,
            text=True,
        )

        def _cleanup():
            for p in (src / "locked.txt", outside / "locked.txt"):
                if p.exists():
                    p.chmod(0o644)
            stop_process(proc)

        self.addCleanup(_cleanup)

        # Wait until initial sync, signal handler registration, AND OS watch attach complete
        def _watch_ready() -> bool:
            if proc.poll() is not None:
                raise AssertionError(
                    f"bsync watch exited early ({proc.returncode}): {stderr_path.read_text()}"
                )
            return "bsync: watching " in stderr_path.read_text()

        wait_until(_watch_ready, msg="bsync watch did not finish initial sync and attach")
        self.assertTrue((dst / ".env").is_file())
        self.assertTrue((dst / "sub" / "a.txt").is_file())
        self.assertFalse((dst / ".git").exists())
        self.assertFalse((dst / "ignored.log").exists())
        self.assertFalse((dst / ".bsync-staging").exists())

        # Live create/modify + .git edit ignored
        (src / ".git" / "HEAD").write_text("ref: dev\n")
        (src / "live.txt").write_text("v1\n")
        wait_until(lambda: (dst / "live.txt").is_file() and (dst / "live.txt").read_text() == "v1\n")
        self.assertFalse((dst / ".git" / "HEAD").exists())

        # Live .gitignore edit reloads watcher ignore rules so subsequent edits to un-ignored file sync live
        (src / ".gitignore").write_text("")
        wait_until(
            lambda: (dst / "ignored.log").is_file() and (dst / "ignored.log").read_text() == "skip\n",
            msg="un-ignored file did not sync after .gitignore edit",
        )
        (src / "ignored.log").write_text("now-tracked-v2\n")
        wait_until(
            lambda: (dst / "ignored.log").read_text() == "now-tracked-v2\n",
            msg="subsequent edit to un-ignored file was dropped by stale watcher rules",
        )

        # Live moved-in directory
        shutil.move(str(ext), str(src / "moved_in"))
        wait_until(
            lambda: (dst / "moved_in" / "moved.txt").is_file(),
            msg="moved-in directory did not sync live",
        )

        # Live moved-out directory
        shutil.move(str(src / "sub"), str(outside / "sub"))
        wait_until(
            lambda: not (dst / "sub" / "a.txt").exists(),
            msg="moved-out directory was not deleted live",
        )

        # Live dir -> file replacement
        shutil.rmtree(src / "dir2file")
        (src / "dir2file").write_text("now-a-file\n")
        wait_until(
            lambda: (dst / "dir2file").is_file() and (dst / "dir2file").read_text() == "now-a-file\n",
            msg="dir->file replacement did not sync live",
        )

        # Unreadable file (chmod 000 before entering src) does not crash watcher; once readable, syncs
        if os.geteuid() != 0:
            staged_locked = outside / "locked.txt"
            staged_locked.write_text("secret-later\n")
            staged_locked.chmod(0o000)
            locked = src / "locked.txt"
            shutil.move(str(staged_locked), str(locked))
            (src / "after_lock.txt").write_text("still-alive\n")
            wait_until(
                lambda: (dst / "after_lock.txt").is_file(),
                msg="watcher stopped syncing after chmod 000 file",
            )
            self.assertIsNone(proc.poll(), f"watcher crashed on chmod 000: {stderr_path.read_text()}")
            self.assertFalse(
                (dst / "locked.txt").exists(),
                "unreadable chmod 000 file should not have been synced before chmod 644",
            )

            locked.chmod(0o644)
            wait_until(
                lambda: (dst / "locked.txt").is_file() and (dst / "locked.txt").read_text() == "secret-later\n",
                timeout=6.0,
                msg="locked.txt did not sync after restoring permissions",
            )

        # Final write right before SIGTERM must be flushed on shutdown
        (src / "final.txt").write_text("flushed-on-exit\n")
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=5)
        self.assertEqual(rc, 0, f"watch stderr:\n{stderr_path.read_text()}")
        self.assertEqual((dst / "final.txt").read_text(), "flushed-on-exit\n")

    def test_cli_flags_dry_run_and_auth_exit_codes(self):
        """CLI contract: dry-run non-mutating, watch --dry-run refused (exit 2), auth failure exits 1."""
        src = self.tmp / "src"
        dst = self.tmp / "dst"
        src.mkdir()
        dst.mkdir()
        (src / "a.txt").write_text("alpha")
        (dst / "extra.txt").write_text("keep-me")

        # run --dry-run prints plan and leaves dst untouched
        dry = self.run_bsync(["run", str(src), str(dst), "--delete", "--dry-run"])
        self.assertEqual(dry.returncode, 0, dry.stderr)
        self.assertIn("PUT    a.txt", dry.stdout)
        self.assertIn("DELETE extra.txt", dry.stdout)
        self.assertFalse((dst / "a.txt").exists())
        self.assertTrue((dst / "extra.txt").exists())

        # watch --dry-run exits 2 without mutating dst
        w_dry = self.run_bsync(["watch", str(src), str(dst), "--delete", "--dry-run"])
        self.assertEqual(w_dry.returncode, 2)
        self.assertFalse((dst / "a.txt").exists())
        self.assertTrue((dst / "extra.txt").exists())

        # Invalid upload mode exits 2
        bad = self.run_bsync(["run", str(src), str(dst), "--upload-mode", "bogus"])
        self.assertEqual(bad.returncode, 2)

        # Wrong BSYNC_TOKEN against live relay exits 1
        srv = self.tmp / "srv"
        srv.mkdir()
        _, url, _ = self.start_serve(str(srv), token="right-tok")
        unauth = self.run_bsync(["run", str(src), url], env_extra={"BSYNC_TOKEN": "wrong-tok"})
        self.assertEqual(unauth.returncode, 1)

        # Empty local:// URI fails instead of walking cwd
        empty_local = self.run_bsync(["run", "local://", str(dst)])
        self.assertEqual(empty_local.returncode, 1)

    def test_swarm_regression_guards_over_local_and_http(self):
        """Guards for unreadable subdir --delete, long filenames, spaced HTTP keys, 100 Continue, early 401, chunked 503 cleanup."""
        # 1. Unreadable subdir must NOT wipe dst under --delete
        if os.geteuid() != 0:
            s1, d1 = self.tmp / "u_src", self.tmp / "u_dst"
            (s1 / "sub").mkdir(parents=True)
            d1.mkdir()
            (s1 / "sub" / "keep.txt").write_text("precious\n")
            self.assertEqual(self.run_bsync(["run", str(s1), str(d1), "--delete"]).returncode, 0)
            (s1 / "sub").chmod(0o000)
            self.addCleanup(lambda: (s1 / "sub").chmod(0o755))
            r_unr = self.run_bsync(["run", str(s1), str(d1), "--delete"])
            self.assertEqual(r_unr.returncode, 1)
            self.assertTrue((d1 / "sub" / "keep.txt").exists(), "unreadable subdir must not wipe dst")
            (s1 / "sub").chmod(0o755)

        # 2. Valid 225-byte filename syncs cleanly (temp filename stays under NAME_MAX)
        s_long, d_long = self.tmp / "long_src", self.tmp / "long_dst"
        s_long.mkdir()
        d_long.mkdir()
        long_name = "a" * 225 + ".txt"
        (s_long / long_name).write_text("fits\n")
        r_long = self.run_bsync(["run", str(s_long), str(d_long)])
        self.assertEqual(r_long.returncode, 0, r_long.stderr)
        self.assertEqual((d_long / long_name).read_text(), "fits\n")

        # 3. Leading/trailing spaces in X-Bsync-Key never collide with trimmed keys on PUT/GET/DELETE
        srv_sp, src_sp, dst_sp = self.tmp / "sp_srv", self.tmp / "sp_src", self.tmp / "sp_dst"
        for d in (srv_sp, src_sp, dst_sp):
            d.mkdir()
        (srv_sp / "foo.txt").write_text("KEEP_FOO")
        (srv_sp / " foo.txt").write_text("DELETE_SPACE_FOO")
        (src_sp / "foo.txt").write_text("KEEP_FOO")
        (src_sp / "bar.txt ").write_text("TRAIL_BAR")
        _, url_sp, _ = self.start_serve(str(srv_sp), token="sp-tok")
        r_sp = self.run_bsync(["run", str(src_sp), url_sp, "--delete"], env_extra={"BSYNC_TOKEN": "sp-tok"})
        self.assertEqual(r_sp.returncode, 0, r_sp.stderr)
        self.assertEqual((srv_sp / "foo.txt").read_text(), "KEEP_FOO")
        self.assertFalse((srv_sp / " foo.txt").exists())
        self.assertEqual((srv_sp / "bar.txt ").read_text(), "TRAIL_BAR")
        r_sp_pull = self.run_bsync(["run", url_sp, str(dst_sp)], env_extra={"BSYNC_TOKEN": "sp-tok"})
        self.assertEqual(r_sp_pull.returncode, 0, r_sp_pull.stderr)
        self.assertEqual((dst_sp / "bar.txt ").read_text(), "TRAIL_BAR")

        # 4. put_stream_http1: 100 Continue succeeds, truncated "HTTP/1.1 200" fails, early 401 fails in 1 attempt
        src_3m = self.tmp / "s3m"
        src_3m.mkdir()
        (src_3m / "big.bin").write_bytes(b"X" * (3 * 1024 * 1024))

        def _probe_raw_stream(
            resp_bytes: bytes,
            drain_body: bool = True,
            hold_open_sec: float = 0.0,
        ) -> tuple[subprocess.CompletedProcess[str], int]:
            puts = [0]
            sk = socket.socket()
            sk.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sk.bind(("127.0.0.1", 0))
            pt = sk.getsockname()[1]
            sk.listen(8)
            stop = threading.Event()

            def _loop():
                sk.settimeout(0.1)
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
                            puts[0] += 1
                            if drain_body:
                                _, _, rest = buf.partition(b"\r\n\r\n")
                                rem = 3 * 1024 * 1024 - len(rest)
                                while rem > 0:
                                    ch = c.recv(min(65536, rem))
                                    if not ch:
                                        break
                                    rem -= len(ch)
                            c.sendall(resp_bytes)
                            if hold_open_sec > 0.0:
                                stop.wait(hold_open_sec)
                            try:
                                c.shutdown(socket.SHUT_WR)
                            except OSError:
                                pass
                    finally:
                        c.close()

            th = threading.Thread(target=_loop, daemon=True)
            th.start()
            try:
                res = self.run_bsync(
                    ["run", str(src_3m), f"http://127.0.0.1:{pt}", "--upload-mode", "stream"],
                    timeout=6.0,
                )
            finally:
                stop.set()
                th.join(timeout=2)
                sk.close()
            return res, puts[0]

        r_cont, _ = _probe_raw_stream(
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        self.assertEqual(r_cont.returncode, 0, r_cont.stderr)

        r_trunc, _ = _probe_raw_stream(b"HTTP/1.1 200")
        self.assertEqual(r_trunc.returncode, 1)

        # Early 401 when peer stops reading AND keeps socket open must still fail fast as Auth in 1 attempt
        r_401, attempts_401 = _probe_raw_stream(
            b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            drain_body=False,
            hold_open_sec=10.0,
        )
        self.assertEqual(r_401.returncode, 1)
        self.assertEqual(attempts_401, 1, "early 401 should fail fast as Auth without retrying")
        self.assertIn("SyncError.Auth", r_401.stderr)

        # 5. Mid-upload 503 retries in-place (1 session, SHA-256 intact), and fatal mid-upload 400 triggers DELETE /v1/uploads abort
        srv_c, src_c, stg_c = self.tmp / "c_srv", self.tmp / "c_src", self.tmp / "c_stg"
        for d in (srv_c, src_c, stg_c):
            d.mkdir()
        (src_c / "five.bin").write_bytes(b"Z" * (5 * 1024 * 1024))
        _, url_c, _ = self.start_serve(str(srv_c), token="c-tok", tmpdir=stg_c)
        stats = {"starts": 0, "parts": 0, "aborts": 0, "fail_mode": "once_503"}

        class _FlakyProxy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                return

            def _fwd(self):
                cl = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(cl) if cl > 0 else b""
                if self.command == "POST" and self.path == "/v1/uploads":
                    stats["starts"] += 1
                elif self.command == "DELETE" and self.path == "/v1/uploads":
                    stats["aborts"] += 1
                elif self.command == "PUT" and self.path == "/v1/uploads/part":
                    stats["parts"] += 1
                    if stats["fail_mode"] == "once_503" and stats["parts"] == 2:
                        self.send_response(503)
                        self.send_header("Content-Length", "4")
                        self.end_headers()
                        self.wfile.write(b"busy")
                        return
                    if stats["fail_mode"] == "fatal_400" and stats["parts"] == 2:
                        self.send_response(400)
                        self.send_header("Content-Length", "3")
                        self.end_headers()
                        self.wfile.write(b"bad")
                        return
                hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length")}
                st, resp = http_request(url_c, self.command, self.path, headers=hdrs, data=body)
                self.send_response(st)
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            do_GET = do_PUT = do_POST = do_DELETE = _fwd

        px = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _FlakyProxy)
        px_th = threading.Thread(target=px.serve_forever, daemon=True)
        px_th.start()
        self.addCleanup(lambda: (px.shutdown(), px.server_close(), px_th.join(timeout=2)))

        r_c = self.run_bsync(
            ["run", str(src_c), f"http://127.0.0.1:{px.server_address[1]}", "--upload-mode", "chunked"],
            env_extra={"BSYNC_TOKEN": "c-tok"},
        )
        self.assertEqual(r_c.returncode, 0, r_c.stderr)
        self.assertEqual(stats["starts"], 1, "transient part 503 should retry in-place inside the same upload session")
        self.assertEqual(sha256_file(src_c / "five.bin"), sha256_file(srv_c / "five.bin"))
        self.assertEqual([p.name for d in stg_c.iterdir() for p in d.iterdir()], [])

        # Permanent failure on part 2 must abort via DELETE /v1/uploads and leave zero leaked staging files
        (src_c / "abortme.bin").write_bytes(b"Q" * (5 * 1024 * 1024))
        stats.update({"starts": 0, "parts": 0, "aborts": 0, "fail_mode": "fatal_400"})
        r_ab = self.run_bsync(
            ["run", str(src_c), f"http://127.0.0.1:{px.server_address[1]}", "--upload-mode", "chunked"],
            env_extra={"BSYNC_TOKEN": "c-tok"},
        )
        self.assertEqual(r_ab.returncode, 1)
        self.assertEqual(stats["aborts"], 1, "abandoned chunked upload must invoke DELETE /v1/uploads")
        self.assertEqual([p.name for d in stg_c.iterdir() for p in d.iterdir()], [])

    def test_metadata_stat_cache_and_zstd_wire_compression(self):
        """Real OS +x/mtime preservation, persisted StatCache/--checksum, and -z zstd wire compression + fallback."""
        src = self.tmp / "m_src"
        dst = self.tmp / "m_dst"
        cache_dir = self.tmp / "m_cache"
        src.mkdir()
        dst.mkdir()

        script = src / "deploy.sh"
        script.write_text("#!/bin/sh\necho deploy\n")
        script.chmod(0o755)
        old_mtime = 1705276800  # 2024-01-15T00:00:00Z
        os.utime(script, (old_mtime, old_mtime))

        data = src / "note.txt"
        data.write_text("plain text\n")
        data.chmod(0o644)
        os.utime(data, (old_mtime, old_mtime))

        # 1. Local -> Local preserves +x bit and mtime, and populates persisted 0600 StatCache files
        r1 = self.run_bsync(["run", str(src), str(dst)], env_extra={"BSYNC_CACHE_DIR": str(cache_dir)})
        self.assertEqual(r1.returncode, 0, r1.stderr)
        self.assertIn("2 put", r1.stdout)
        self.assertNotEqual((dst / "deploy.sh").stat().st_mode & 0o111, 0, "executable bit lost")
        self.assertEqual((dst / "note.txt").stat().st_mode & 0o111, 0, "non-executable file gained +x")
        self.assertAlmostEqual((dst / "deploy.sh").stat().st_mtime, old_mtime, delta=1.0)
        self.assertAlmostEqual((dst / "note.txt").stat().st_mtime, old_mtime, delta=1.0)

        self.assertEqual(stat.S_IMODE(cache_dir.stat().st_mode), 0o700, "cache_dir should be 0700")
        cache_files = sorted(cache_dir.glob("stat-*.json"))
        self.assertEqual(len(cache_files), 2, f"expected src+dst stat cache files, got {cache_files}")
        for cf in cache_files:
            self.assertEqual(stat.S_IMODE(cf.stat().st_mode), 0o600)

        # 2. mtime-only touch does NOT trigger re-put; chmod flip DOES trigger re-put
        os.utime(data, (old_mtime + 3600, old_mtime + 3600))
        r_mtime = self.run_bsync(["run", str(src), str(dst)], env_extra={"BSYNC_CACHE_DIR": str(cache_dir)})
        self.assertEqual(r_mtime.returncode, 0, r_mtime.stderr)
        self.assertIn("0 put, 0 deleted, 2 skipped", r_mtime.stdout)

        script.chmod(0o644)
        r_ch1 = self.run_bsync(["run", str(src), str(dst)], env_extra={"BSYNC_CACHE_DIR": str(cache_dir)})
        self.assertEqual(r_ch1.returncode, 0, r_ch1.stderr)
        self.assertIn("1 put, 0 deleted, 1 skipped", r_ch1.stdout)
        self.assertEqual((dst / "deploy.sh").stat().st_mode & 0o111, 0)

        script.chmod(0o755)
        r_ch2 = self.run_bsync(["run", str(src), str(dst)], env_extra={"BSYNC_CACHE_DIR": str(cache_dir)})
        self.assertEqual(r_ch2.returncode, 0, r_ch2.stderr)
        self.assertIn("1 put", r_ch2.stdout)
        self.assertNotEqual((dst / "deploy.sh").stat().st_mode & 0o111, 0)

        # Corrupt cache file must self-heal back to valid JSON
        cache_files[0].write_text("{corrupt json")
        r_heal = self.run_bsync(["run", str(src), str(dst)], env_extra={"BSYNC_CACHE_DIR": str(cache_dir)})
        self.assertEqual(r_heal.returncode, 0, r_heal.stderr)
        self.assertIn("0 put, 0 deleted, 2 skipped", r_heal.stdout)
        healed = json.loads(cache_files[0].read_text())
        self.assertEqual(healed.get("version"), 1)

        # Poisoned cache hash is bypassed by --checksum (and --checksum writes 0 cache files)
        for cf in cache_files:
            obj = json.loads(cf.read_text())
            for k in obj.get("entries", {}):
                obj["entries"][k]["hash"] = "0" * 64
            cf.write_text(json.dumps(obj))
        # Without --checksum, poisoned src vs poisoned dst would match ("0" * 64 == "0" * 64);
        # change only dst file's cached hash to prove --checksum ignores it and reads disk
        dst_cf = cache_files[1]
        obj = json.loads(dst_cf.read_text())
        for k in obj.get("entries", {}):
            obj["entries"][k]["hash"] = "f" * 64
        dst_cf.write_text(json.dumps(obj))
        r_ck = self.run_bsync(["run", str(src), str(dst), "--checksum"], env_extra={"BSYNC_CACHE_DIR": str(cache_dir)})
        self.assertEqual(r_ck.returncode, 0, r_ck.stderr)
        self.assertIn("0 put, 0 deleted, 2 skipped", r_ck.stdout)
        empty_cache = self.tmp / "empty_cache"
        r_ck2 = self.run_bsync(["run", str(src), str(dst), "-c"], env_extra={"BSYNC_CACHE_DIR": str(empty_cache)})
        self.assertEqual(r_ck2.returncode, 0, r_ck2.stderr)
        self.assertFalse(empty_cache.exists(), "--checksum must not create cache files")

        # Symlink to FIFO at cache file path must not hang (O_NONBLOCK|O_NOFOLLOW)
        fifo_path = self.tmp / "cache.fifo"
        os.mkfifo(fifo_path)
        cache_files[0].unlink()
        cache_files[0].symlink_to(fifo_path)
        r_fifo = self.run_bsync(["run", str(src), str(dst)], env_extra={"BSYNC_CACHE_DIR": str(cache_dir)}, timeout=5.0)
        self.assertEqual(r_fifo.returncode, 0, r_fifo.stderr)

        # Cache directory inside src root must NOT leak stat-*.json into dst
        in_src, in_dst = self.tmp / "in_src", self.tmp / "in_dst"
        in_src.mkdir()
        in_dst.mkdir()
        (in_src / "a.txt").write_text("ok\n")
        inside_cache = in_src / ".cache"
        self.assertEqual(
            self.run_bsync(["run", str(in_src), str(in_dst)], env_extra={"BSYNC_CACHE_DIR": str(inside_cache)}).returncode,
            0,
        )
        self.assertFalse((in_dst / ".cache").exists(), "stat cache inside src must not leak into dst")

        # 3. CLI rejects --compress combined with explicit --upload-mode stream
        r_bad = self.run_bsync(["run", str(src), "http://127.0.0.1:9", "-z", "--upload-mode", "stream"])
        self.assertEqual(r_bad.returncode, 2)

        # 4. Real TCP -z zstd wire compression (upload >2 MiB chunked + small + download + +x/mtime round-trip)
        z_src, z_srv, z_out = self.tmp / "z_src", self.tmp / "z_srv", self.tmp / "z_out"
        for d in (z_src, z_srv, z_out):
            d.mkdir()
        (z_src / "big.log").write_bytes(b"2026-12-28 INFO bsync streaming compression test line\n" * 60000)  # ~3.1 MiB
        (z_src / "small.txt").write_bytes(b"hello compressed world! " * 4000)  # ~96 KiB
        (z_src / "small.txt").chmod(0o755)
        os.utime(z_src / "small.txt", (old_mtime, old_mtime))
        (z_src / "rand.bin").write_bytes(os.urandom(256 * 1024))

        _, url_z, _ = self.start_serve(str(z_srv), token="z-tok")
        wire = {"up_zstd": 0, "up_raw": 0, "up_bytes": 0, "down_zstd": 0, "down_bytes": 0}

        class _MeterProxy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                return

            def _fwd(self):
                cl = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(cl) if cl > 0 else b""
                if self.command == "PUT" and self.path in ("/v1/obj", "/v1/uploads/part"):
                    wire["up_bytes"] += len(body)
                    if self.headers.get("Content-Encoding", "").lower() == "zstd":
                        wire["up_zstd"] += 1
                    else:
                        wire["up_raw"] += 1
                hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length")}
                req = urllib.request.Request(url_z + self.path, data=body if self.command in ("PUT", "POST") else None, headers=hdrs, method=self.command)
                try:
                    with urllib.request.urlopen(req, timeout=15) as r:
                        st = r.status
                        rh = list(r.headers.items())
                        resp = r.read()
                except urllib.error.HTTPError as e:
                    st = e.code
                    rh = list(e.headers.items())
                    resp = e.read()
                if self.command == "GET" and self.path == "/v1/obj":
                    wire["down_bytes"] += len(resp)
                    for hk, hv in rh:
                        if hk.lower() == "content-encoding" and hv.lower() == "zstd":
                            wire["down_zstd"] += 1
                self.send_response(st)
                for hk, hv in rh:
                    if hk.lower() not in ("content-length", "transfer-encoding", "connection", "date", "server"):
                        self.send_header(hk, hv)
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            do_GET = do_PUT = do_POST = do_DELETE = _fwd

        mpx = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MeterProxy)
        mpx_th = threading.Thread(target=mpx.serve_forever, daemon=True)
        mpx_th.start()
        self.addCleanup(lambda: (mpx.shutdown(), mpx.server_close(), mpx_th.join(timeout=2)))
        mpx_url = f"http://127.0.0.1:{mpx.server_address[1]}"

        r_up = self.run_bsync(["run", str(z_src), mpx_url, "-z"], env_extra={"BSYNC_TOKEN": "z-tok"})
        self.assertEqual(r_up.returncode, 0, r_up.stderr)
        self.assertIn("3 put", r_up.stdout)
        # big.log (2 parts) + small.txt compressed with zstd; rand.bin stayed uncompressed!
        self.assertGreaterEqual(wire["up_zstd"], 3, f"expected zstd on text uploads: {wire}")
        self.assertEqual(wire["up_raw"], 1, f"expected incompressible rand.bin to skip zstd: {wire}")
        self.assertLess(wire["up_bytes"], 350 * 1024, f"expected >3.4 MiB raw to shrink <350 KiB on wire: {wire}")
        self.assertEqual(sha256_file(z_src / "big.log"), sha256_file(z_srv / "big.log"))
        self.assertEqual(sha256_file(z_src / "rand.bin"), sha256_file(z_srv / "rand.bin"))

        # Pull back with -z and verify streaming zstd GET + metadata round-trip
        r_dn = self.run_bsync(["run", mpx_url, str(z_out), "-z"], env_extra={"BSYNC_TOKEN": "z-tok"})
        self.assertEqual(r_dn.returncode, 0, r_dn.stderr)
        self.assertGreaterEqual(wire["down_zstd"], 2, f"expected zstd on text downloads: {wire}")
        self.assertLess(wire["down_bytes"], 350 * 1024, f"expected download wire bytes <350 KiB: {wire}")
        self.assertEqual(sha256_file(z_src / "big.log"), sha256_file(z_out / "big.log"))
        self.assertEqual(sha256_file(z_src / "small.txt"), sha256_file(z_out / "small.txt"))
        self.assertEqual(sha256_file(z_src / "rand.bin"), sha256_file(z_out / "rand.bin"))
        self.assertNotEqual((z_out / "small.txt").stat().st_mode & 0o111, 0, "+x lost across HTTP round-trip")
        self.assertAlmostEqual((z_out / "small.txt").stat().st_mtime, old_mtime, delta=1.0)

        # 5. -z against a non-zstd server (no Accept-Encoding: zstd on /v1/list) falls back to raw stream for both small and >2 MiB files
        plain_src = self.tmp / "plain_src"
        plain_src.mkdir()
        plain_payload = b"compressible text line\n" * 500
        big_plain = b"large compressible payload!\n" * 100000  # ~2.8 MiB (> 2 MiB chunk_size)
        (plain_src / "plain.txt").write_bytes(plain_payload)
        (plain_src / "bigplain.txt").write_bytes(big_plain)
        receiver = _StreamingHttpReceiver(expected_token="p-tok")
        rec_url = receiver.start()
        self.addCleanup(receiver.stop)
        r_fb = self.run_bsync(["run", str(plain_src), rec_url, "-z"], env_extra={"BSYNC_TOKEN": "p-tok"})
        self.assertEqual(r_fb.returncode, 0, r_fb.stderr)
        self.assertEqual(receiver.stored["plain.txt"], plain_payload, "non-zstd peer must receive raw uncompressed bytes")
        self.assertEqual(receiver.stored["bigplain.txt"], big_plain, "non-zstd peer must receive >2 MiB raw streamed bytes")


if __name__ == "__main__":
    unittest.main(verbosity=2)
