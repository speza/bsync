#!/usr/bin/env python3
"""Live S3 integration tests for the compiled `bsync` binary.

Runs against:
  - an external S3-compatible endpoint when `AWS_ENDPOINT_URL` is set
    (e.g., RustFS, MinIO, LocalStack, Cloudflare R2, or AWS), OR
  - an auto-spawned local `moto_server` via `uvx --from 'moto[server]' moto_server` when unset.
"""

from __future__ import annotations

import datetime
import hashlib
import hmac
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

try:
    from tests._helpers import (
        free_port,
        resolve_bsync_bin,
        sha256_file,
        stop_process,
        wait_until,
    )
except ModuleNotFoundError:
    from _helpers import (
        free_port,
        resolve_bsync_bin,
        sha256_file,
        stop_process,
        wait_until,
    )


EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
STRIP_ENV_KEYS = (
    "BSYNC_TOKEN",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_S3",
)


def _sigv4_request(
    endpoint: str,
    region: str,
    access_key: str,
    secret_key: str,
    method: str,
    path: str,
    query: str = "",
    body: bytes = b"",
    extra_headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    parsed = urllib.parse.urlsplit(endpoint)
    host = parsed.netloc
    base_path = parsed.path.rstrip("/")
    full_path = f"{base_path}{path}"
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest() if body else EMPTY_SHA256

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_req = f"{method}\n{full_path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    sts = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
        f"{hashlib.sha256(canonical_req.encode()).hexdigest()}"
    )

    def _hmac(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k_date = _hmac(("AWS4" + secret_key).encode(), date_stamp)
    k_region = _hmac(k_date, region)
    k_service = _hmac(k_region, "s3")
    k_signing = _hmac(k_service, "aws4_request")
    sig = hmac.new(k_signing, sts.encode(), hashlib.sha256).hexdigest()

    headers = {
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={sig}"
        ),
    }
    if extra_headers:
        headers.update(extra_headers)
    url = f"{parsed.scheme}://{host}{full_path}" + (f"?{query}" if query else "")
    req = urllib.request.Request(url, data=body if method in ("PUT", "POST") else None, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


class BsyncS3IntegrationTest(unittest.TestCase):
    _build_dir: str | None = None
    _moto_proc: subprocess.Popen[str] | None = None
    _moto_err_file = None
    external_endpoint: bool = False
    bsync_bin: Path
    endpoint: str
    region: str
    access_key: str
    secret_key: str

    @classmethod
    def setUpClass(cls):
        cls.bsync_bin, cls._build_dir = resolve_bsync_bin(prefix="bsync-s3-bin-")

        cls.region = os.environ.get("AWS_REGION", "us-east-1")
        external_ep = os.environ.get("AWS_ENDPOINT_URL")
        if external_ep:
            cls.external_endpoint = True
            cls.endpoint = external_ep.rstrip("/")
            cls.access_key = os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin")
            cls.secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin")
            return

        uvx = shutil.which("uvx") or str(Path.home() / ".local/bin/uvx")
        if not Path(uvx).exists():
            raise unittest.SkipTest("Neither AWS_ENDPOINT_URL nor uvx is available for S3 integration tests")

        port = free_port()
        cls.endpoint = f"http://127.0.0.1:{port}"
        cls.access_key = "testing"
        cls.secret_key = "testing"

        cls._moto_err_file = tempfile.TemporaryFile(mode="w+")
        cls._moto_proc = subprocess.Popen(
            [uvx, "--from", "moto[server]", "moto_server", "-H", "127.0.0.1", "-p", str(port)],
            stdout=subprocess.DEVNULL,
            stderr=cls._moto_err_file,
            text=True,
        )

        def _moto_ready() -> bool:
            if cls._moto_proc.poll() is not None:
                cls._moto_err_file.seek(0)
                raise RuntimeError(f"moto_server exited early: {cls._moto_err_file.read()}")
            try:
                st, _, _ = _sigv4_request(cls.endpoint, cls.region, cls.access_key, cls.secret_key, "GET", "/")
                return st == 200
            except OSError:
                return False

        try:
            wait_until(_moto_ready, timeout=20.0, msg="moto_server did not start in time")
        except BaseException:
            cls._stop_moto()
            raise

    @classmethod
    def _stop_moto(cls):
        if cls._moto_proc is not None:
            stop_process(cls._moto_proc)
            cls._moto_proc = None
        if cls._moto_err_file is not None:
            cls._moto_err_file.close()
            cls._moto_err_file = None

    @classmethod
    def tearDownClass(cls):
        cls._stop_moto()
        if cls._build_dir:
            shutil.rmtree(cls._build_dir, ignore_errors=True)

    def _delete_bucket_best_effort(self, bucket: str):
        try:
            st, _, xml_body = _sigv4_request(
                self.endpoint, self.region, self.access_key, self.secret_key, "GET", f"/{bucket}", "list-type=2"
            )
            if st == 200 and xml_body:
                root = ET.fromstring(xml_body)
                for elem in root.iter():
                    if elem.tag.endswith("Key") and elem.text:
                        enc_key = urllib.parse.quote(elem.text, safe="/-_.~")
                        _sigv4_request(
                            self.endpoint,
                            self.region,
                            self.access_key,
                            self.secret_key,
                            "DELETE",
                            f"/{bucket}/{enc_key}",
                        )
            _sigv4_request(self.endpoint, self.region, self.access_key, self.secret_key, "DELETE", f"/{bucket}")
        except Exception:
            pass

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bsync-s3-"))
        self.addCleanup(lambda: shutil.rmtree(self.tmp, ignore_errors=True))
        self.bucket = f"bsync-it-{os.getpid()}-{int(time.time() * 1000) % 1000000}"
        body = (
            f"<CreateBucketConfiguration><LocationConstraint>{self.region}</LocationConstraint></CreateBucketConfiguration>".encode()
            if self.region != "us-east-1"
            else b""
        )
        st, _, resp_body = _sigv4_request(
            self.endpoint, self.region, self.access_key, self.secret_key, "PUT", f"/{self.bucket}", body=body
        )
        self.assertIn(st, (200, 409), f"create bucket failed ({st}): {resp_body}")
        self.addCleanup(self._delete_bucket_best_effort, self.bucket)

    def _clean_s3_env(self, include_s3_env: bool = True, env_extra: dict[str, str] | None = None) -> dict[str, str]:
        env = os.environ.copy()
        for k in STRIP_ENV_KEYS:
            env.pop(k, None)
        env["BSYNC_CACHE_DIR"] = str(self.tmp / "_cache")
        if include_s3_env:
            env.update(
                {
                    "AWS_ENDPOINT_URL": self.endpoint,
                    "AWS_REGION": self.region,
                    "AWS_ACCESS_KEY_ID": self.access_key,
                    "AWS_SECRET_ACCESS_KEY": self.secret_key,
                }
            )
        if env_extra:
            env.update(env_extra)
        return env

    def s3_head(self, key: str) -> tuple[int, dict[str, str]]:
        enc = urllib.parse.quote(key, safe="/-_.~")
        st, hdrs, _ = _sigv4_request(
            self.endpoint, self.region, self.access_key, self.secret_key, "HEAD", f"/{self.bucket}/{enc}"
        )
        return st, hdrs

    def run_bsync(
        self,
        args: list[str],
        env_extra: dict[str, str] | None = None,
        include_s3_env: bool = True,
        timeout: float = 45.0,
    ) -> subprocess.CompletedProcess[str]:
        env = self._clean_s3_env(include_s3_env=include_s3_env, env_extra=env_extra)
        return subprocess.run(
            [str(self.bsync_bin), *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def test_s3_local_roundtrip_multipart_special_keys_idempotent_and_delete(self):
        """Local <-> S3: single-part, 6 MiB multipart (verified ETag -2), special keys, idempotency, --delete."""
        src = self.tmp / "src"
        dst = self.tmp / "dst"
        dst2 = self.tmp / "dst2"
        for d in (src / ".git", src / "dir", dst, dst2):
            d.mkdir(parents=True)

        (src / ".gitignore").write_text("*.log\n")
        (src / ".git" / "HEAD").write_text("ref: main\n")
        (src / ".env").write_text("MODE=s3\n")
        (src / "debug.log").write_text("skip-me\n")
        (src / "hello.txt").write_text("hello s3\n")
        (src / "hello.txt").chmod(0o755)
        old_mtime = 1705276800
        os.utime(src / "hello.txt", (old_mtime, old_mtime))
        (src / "dir" / "a & b (1).txt").write_text("ampersand and spaces!\n")
        big_path = src / "big6m.bin"
        big_path.write_bytes(os.urandom(6 * 1024 * 1024 + 321))  # >5 MiB triggers real S3 multipart upload
        big_path.chmod(0o755)
        os.utime(big_path, (old_mtime, old_mtime))

        s3_uri = f"s3://{self.bucket}/ws"

        # 1. Push Local -> S3 (5 files: .gitignore, .env, hello.txt, dir/a & b (1).txt, big6m.bin)
        r1 = self.run_bsync(["run", str(src), s3_uri, "--concurrency", "4"])
        self.assertEqual(r1.returncode, 0, f"stdout={r1.stdout}\nstderr={r1.stderr}")
        self.assertIn("5 put, 0 deleted", r1.stdout)

        # Confirm big6m.bin took the real 2-part multipart path (multipart ETag ends in -2) and carries BLAKE3 + exec + mtime metadata
        st, hdrs = self.s3_head("ws/big6m.bin")
        self.assertEqual(st, 200)
        self.assertIn("-2", hdrs.get("etag", ""), f"expected 2-part multipart ETag, got: {hdrs.get('etag')}")
        self.assertEqual(len(hdrs.get("x-amz-meta-bsync-blake3", "")), 64)
        self.assertEqual(hdrs.get("x-amz-meta-bsync-exec"), "1")
        self.assertIn("1705276800", hdrs.get("x-amz-meta-bsync-mtime-ns", ""))

        # 2. Re-running must skip ALL 5 files (proves x-amz-meta-bsync-blake3 on both single-part AND multipart!)
        r2 = self.run_bsync(["run", str(src), s3_uri])
        self.assertEqual(r2.returncode, 0, f"stdout={r2.stdout}\nstderr={r2.stderr}")
        self.assertIn("0 put, 0 deleted, 5 skipped", r2.stdout)

        # 3. Pull S3 -> Local and verify byte-for-byte integrity + +x/mtime preservation
        r3 = self.run_bsync(["run", s3_uri, str(dst)])
        self.assertEqual(r3.returncode, 0, f"stdout={r3.stdout}\nstderr={r3.stderr}")
        self.assertFalse((dst / ".git").exists())
        self.assertFalse((dst / "debug.log").exists())
        self.assertEqual((dst / ".env").read_text(), "MODE=s3\n")
        self.assertEqual((dst / "dir" / "a & b (1).txt").read_text(), "ampersand and spaces!\n")
        self.assertEqual(sha256_file(big_path), sha256_file(dst / "big6m.bin"))
        self.assertNotEqual((dst / "hello.txt").stat().st_mode & 0o111, 0, "hello.txt lost +x via S3")
        self.assertNotEqual((dst / "big6m.bin").stat().st_mode & 0o111, 0, "big6m.bin lost +x via S3 multipart")
        self.assertEqual((dst / ".env").stat().st_mode & 0o111, 0, ".env should stay non-executable")
        self.assertAlmostEqual((dst / "hello.txt").stat().st_mtime, old_mtime, delta=1.0)
        self.assertAlmostEqual((dst / "big6m.bin").stat().st_mtime, old_mtime, delta=1.0)

        # 4. Flipping +x bit on existing file triggers S3 re-upload and updates x-amz-meta-bsync-exec
        (src / "hello.txt").chmod(0o644)
        r_ch = self.run_bsync(["run", str(src), s3_uri])
        self.assertEqual(r_ch.returncode, 0, r_ch.stderr)
        self.assertIn("1 put, 0 deleted, 4 skipped", r_ch.stdout)
        _, h_ch = self.s3_head("ws/hello.txt")
        self.assertEqual(h_ch.get("x-amz-meta-bsync-exec"), "0")

        # 5. Delete in src -> S3 with --delete removes object from S3
        (src / "hello.txt").unlink()
        r4 = self.run_bsync(["run", str(src), s3_uri, "--delete"])
        self.assertEqual(r4.returncode, 0, f"stdout={r4.stdout}\nstderr={r4.stderr}")
        self.assertIn("0 put, 1 deleted, 4 skipped", r4.stdout)

        r5 = self.run_bsync(["run", s3_uri, str(dst2)])
        self.assertEqual(r5.returncode, 0, r5.stderr)
        self.assertFalse((dst2 / "hello.txt").exists())
        self.assertEqual(sha256_file(big_path), sha256_file(dst2 / "big6m.bin"))

    def test_relay_serve_backed_by_s3_with_tenant_prefix_isolation(self):
        """`bsync serve s3://... --prefix tenant-a` proxies chunked uploads/downloads with prefix isolation."""
        other_src = self.tmp / "other"
        other_src.mkdir()
        (other_src / "secret.txt").write_text("tenant-b-only\n")
        seed = self.run_bsync(["run", str(other_src), f"s3://{self.bucket}/relay-base/tenant-b"])
        self.assertEqual(seed.returncode, 0, seed.stderr)

        port = free_port()
        env = self._clean_s3_env(include_s3_env=True, env_extra={"BSYNC_TOKEN": "relay-s3-tok"})
        stderr_path = self.tmp / "serve-s3.err"
        stderr_file = stderr_path.open("w")
        self.addCleanup(stderr_file.close)
        proc = subprocess.Popen(
            [
                str(self.bsync_bin),
                "serve",
                f"s3://{self.bucket}/relay-base",
                "--prefix",
                "tenant-a",
                "--port",
                str(port),
            ],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=stderr_file,
            text=True,
        )

        self.addCleanup(stop_process, proc)

        relay_url = f"http://127.0.0.1:{port}"

        def _healthy() -> bool:
            if proc.poll() is not None:
                raise AssertionError(f"bsync serve exited early: {stderr_path.read_text()}")
            try:
                with urllib.request.urlopen(relay_url + "/healthz", timeout=2) as resp:
                    return resp.status == 200
            except OSError:
                return False

        wait_until(_healthy, msg="S3-backed bsync serve did not become healthy")

        src = self.tmp / "src"
        dst = self.tmp / "dst"
        src.mkdir()
        dst.mkdir()
        (src / "note.txt").write_text("via-relay-to-s3\n")
        blob = src / "chunked3m.bin"
        blob.write_bytes(os.urandom(3 * 1024 * 1024 + 19))

        # 1. Chunked upload path (/v1/uploads/* -> staging fd -> S3Store.put)
        push_chunked = self.run_bsync(
            ["run", str(src), relay_url, "--upload-mode", "chunked"],
            env_extra={"BSYNC_TOKEN": "relay-s3-tok"},
            include_s3_env=False,
        )
        self.assertEqual(push_chunked.returncode, 0, f"stdout={push_chunked.stdout}\nstderr={push_chunked.stderr}")
        self.assertIn("2 put", push_chunked.stdout)

        # 2. Stream upload path (6 MiB PUT /v1/obj -> S3Store.put multipart with expected_blake3, preserving -2 ETag)
        stream6m = src / "stream6m.bin"
        stream6m.write_bytes(os.urandom(6 * 1024 * 1024 + 7))
        push_stream = self.run_bsync(
            ["run", str(src), relay_url, "--upload-mode", "stream"],
            env_extra={"BSYNC_TOKEN": "relay-s3-tok"},
            include_s3_env=False,
        )
        self.assertEqual(push_stream.returncode, 0, f"stdout={push_stream.stdout}\nstderr={push_stream.stderr}")
        self.assertIn("1 put, 0 deleted, 2 skipped", push_stream.stdout)

        st6, h6 = self.s3_head("relay-base/tenant-a/stream6m.bin")
        self.assertEqual(st6, 200)
        self.assertIn("-2", h6.get("etag", ""))
        self.assertEqual(len(h6.get("x-amz-meta-bsync-blake3", "")), 64)

        pull = self.run_bsync(
            ["run", relay_url, str(dst)],
            env_extra={"BSYNC_TOKEN": "relay-s3-tok"},
            include_s3_env=False,
        )
        self.assertEqual(pull.returncode, 0, f"stdout={pull.stdout}\nstderr={pull.stderr}")
        self.assertEqual((dst / "note.txt").read_text(), "via-relay-to-s3\n")
        self.assertEqual(sha256_file(blob), sha256_file(dst / "chunked3m.bin"))
        self.assertEqual(sha256_file(stream6m), sha256_file(dst / "stream6m.bin"))
        self.assertFalse((dst / "secret.txt").exists())

    def test_s3_watch_live_sync_and_auth_failures(self):
        """Missing/bad AWS credentials exit 1; live `bsync watch <dir> s3://... --delete` syncs & flushes on SIGTERM."""
        src = self.tmp / "wsrc"
        verify_dst = self.tmp / "verify"
        src.mkdir()
        verify_dst.mkdir()
        (src / "init.txt").write_text("initial\n")
        (src / "remove_me.txt").write_text("bye\n")

        s3_uri = f"s3://{self.bucket}/watched"

        # Missing credentials fail cleanly with explicit Auth error
        no_auth = self.run_bsync(["run", str(src), s3_uri], include_s3_env=False)
        self.assertEqual(no_auth.returncode, 1)
        self.assertIn("AWS_ACCESS_KEY_ID", no_auth.stderr)

        # Against a SigV4-verifying endpoint (e.g. MinIO/AWS), wrong secret must fail with 403 -> Auth
        if self.external_endpoint:
            bad_auth = self.run_bsync(
                ["run", str(src), s3_uri],
                env_extra={"AWS_SECRET_ACCESS_KEY": "wrong-secret-key"},
            )
            self.assertEqual(bad_auth.returncode, 1)
            self.assertIn("SyncError.Auth", bad_auth.stderr)

        # Live watch -> S3
        env = self._clean_s3_env(include_s3_env=True)
        stderr_path = self.tmp / "watch-s3.err"
        stderr_file = stderr_path.open("w")
        self.addCleanup(stderr_file.close)
        proc = subprocess.Popen(
            [str(self.bsync_bin), "watch", str(src), s3_uri, "--delete", "--coalesce-ms", "100"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=stderr_file,
            text=True,
        )

        self.addCleanup(stop_process, proc)

        def _watch_ready() -> bool:
            if proc.poll() is not None:
                raise AssertionError(f"watch exited early: {stderr_path.read_text()}")
            return "bsync: watching " in stderr_path.read_text()

        wait_until(_watch_ready, msg="bsync watch -> s3 did not attach")

        (src / "live.txt").write_text("live-to-s3\n")
        (src / "remove_me.txt").unlink()

        def _live_applied() -> bool:
            if proc.poll() is not None:
                raise AssertionError(f"watch crashed mid-test: {stderr_path.read_text()}")
            return self.s3_head("watched/live.txt")[0] == 200 and self.s3_head("watched/remove_me.txt")[0] == 404

        wait_until(_live_applied, msg="watch did not sync live create/delete to S3")

        (src / "final.txt").write_text("flushed-s3\n")
        proc.send_signal(signal.SIGTERM)
        self.assertEqual(proc.wait(timeout=10), 0, stderr_path.read_text())

        pull = self.run_bsync(["run", s3_uri, str(verify_dst)])
        self.assertEqual(pull.returncode, 0, pull.stderr)
        self.assertEqual((verify_dst / "init.txt").read_text(), "initial\n")
        self.assertEqual((verify_dst / "live.txt").read_text(), "live-to-s3\n")
        self.assertEqual((verify_dst / "final.txt").read_text(), "flushed-s3\n")
        self.assertFalse((verify_dst / "remove_me.txt").exists())

    def test_s3_truncated_xml_and_huge_content_length_guards(self):
        """Truncated S3 ListObjectsV2 must not wipe --delete dst; huge Content-Length must not trap (exit 101)."""
        # 1. Close-delimited truncated XML fails cleanly without deleting dst
        sk1 = socket.socket()
        sk1.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sk1.bind(("127.0.0.1", 0))
        p1 = sk1.getsockname()[1]
        sk1.listen(4)
        st1 = threading.Event()

        def _trunc_loop():
            sk1.settimeout(0.1)
            while not st1.is_set():
                try:
                    c, _ = sk1.accept()
                except socket.timeout:
                    continue
                try:
                    c.recv(8192)
                    c.sendall(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nConnection: close\r\n\r\n"
                        b"<ListBucketResult><Name>demo</Name>"
                    )
                finally:
                    c.close()

        t1 = threading.Thread(target=_trunc_loop, daemon=True)
        t1.start()
        self.addCleanup(lambda: (st1.set(), t1.join(timeout=2), sk1.close()))

        dst = self.tmp / "trunc_dst"
        dst.mkdir()
        (dst / "precious.txt").write_text("keep")
        r_trunc = self.run_bsync(
            ["run", "s3://demo/ws", str(dst), "--delete"],
            env_extra={"AWS_ENDPOINT_URL": f"http://127.0.0.1:{p1}"},
        )
        self.assertEqual(r_trunc.returncode, 1)
        self.assertTrue((dst / "precious.txt").exists())

        # 2. Malicious Content-Length u64::MAX must fail with SyncError.TooLarge (rc=1), never trap (rc=101)
        sk2 = socket.socket()
        sk2.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sk2.bind(("127.0.0.1", 0))
        p2 = sk2.getsockname()[1]
        sk2.listen(8)
        st2 = threading.Event()

        def _huge_loop():
            sk2.settimeout(0.1)
            while not st2.is_set():
                try:
                    c, _ = sk2.accept()
                except socket.timeout:
                    continue
                try:
                    data = c.recv(8192).decode(errors="ignore")
                    if "GET /v1/list" in data:
                        body = b'[{"key":"x.bin","size":10,"hash":"0000"}]'
                        c.sendall(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)
                    elif "GET /v1/obj" in data:
                        c.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551615\r\nConnection: close\r\n\r\n0123456789")
                    else:
                        body = b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        c.sendall(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)
                finally:
                    c.close()

        t2 = threading.Thread(target=_huge_loop, daemon=True)
        t2.start()
        self.addCleanup(lambda: (st2.set(), t2.join(timeout=2), sk2.close()))

        r_huge = self.run_bsync(
            ["run", f"http://127.0.0.1:{p2}", "s3://demo/ws"],
            env_extra={"AWS_ENDPOINT_URL": f"http://127.0.0.1:{p2}"},
        )
        self.assertEqual(r_huge.returncode, 1, f"expected clean exit 1, got rc={r_huge.returncode}: {r_huge.stderr}")
        self.assertIn("SyncError.TooLarge", r_huge.stderr)

        # 3. S3 object with stored Content-Encoding: gzip metadata must download verbatim (opaque object bytes)
        gzip_payload = b"\x1f\x8b\x08\x00opaque-gzip-s3-asset"
        sk3 = socket.socket()
        sk3.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sk3.bind(("127.0.0.1", 0))
        p3 = sk3.getsockname()[1]
        sk3.listen(8)
        st3 = threading.Event()

        def _gz_s3_loop():
            sk3.settimeout(0.1)
            while not st3.is_set():
                try:
                    c, _ = sk3.accept()
                except socket.timeout:
                    continue
                try:
                    req_txt = c.recv(8192).decode(errors="ignore")
                    first = req_txt.splitlines()[0] if req_txt else ""
                    if first.startswith("GET /demo?"):
                        xml = (
                            f"<ListBucketResult><IsTruncated>false</IsTruncated>"
                            f"<Contents><Key>ws/app.js</Key><Size>{len(gzip_payload)}</Size><ETag>\"e1\"</ETag></Contents>"
                            f"</ListBucketResult>"
                        ).encode()
                        c.sendall(f"HTTP/1.1 200 OK\r\nContent-Length: {len(xml)}\r\nConnection: close\r\n\r\n".encode() + xml)
                    elif first.startswith("HEAD /demo/ws/app.js"):
                        c.sendall(f"HTTP/1.1 200 OK\r\nContent-Length: {len(gzip_payload)}\r\nContent-Encoding: gzip\r\nConnection: close\r\n\r\n".encode())
                    elif first.startswith("GET /demo/ws/app.js"):
                        c.sendall(
                            f"HTTP/1.1 200 OK\r\nContent-Length: {len(gzip_payload)}\r\nContent-Encoding: gzip\r\nConnection: close\r\n\r\n".encode()
                            + gzip_payload
                        )
                    else:
                        c.sendall(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                finally:
                    c.close()

        t3 = threading.Thread(target=_gz_s3_loop, daemon=True)
        t3.start()
        self.addCleanup(lambda: (st3.set(), t3.join(timeout=2), sk3.close()))
        dst_gz = self.tmp / "dst_gz"
        dst_gz.mkdir()
        r_gz = self.run_bsync(
            ["run", "s3://demo/ws", str(dst_gz)],
            env_extra={"AWS_ENDPOINT_URL": f"http://127.0.0.1:{p3}"},
        )
        self.assertEqual(r_gz.returncode, 0, r_gz.stderr)
        self.assertEqual((dst_gz / "app.js").read_bytes(), gzip_payload)


if __name__ == "__main__":
    unittest.main(verbosity=2)
