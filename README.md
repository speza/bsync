# bsync

Modular, streaming file sync CLI and HTTP relay written in [Blood](https://blood-lang.org/) (`0.0.25`).

Syncs directories between `local://`, `http(s)://`, and `s3://` (AWS S3, Cloudflare R2, MinIO, RustFS, LocalStack) in any combination using **BLAKE3** content hashes, a pull-based linear `ByteStream` (64 KiB chunks), native `kqueue`/`inotify` watching, and optional RFC 8878 `zstd` wire compression — packed into a **2.92 MiB** native binary using **3–9 MiB RAM**.

> **Pre-alpha warning:** Built against Blood `0.0.25` (pre-alpha). Blood's TLS and crypto stdlib have not been audited — treat `bsync` as an experiment and don't rely on it for sensitive secrets or production traffic yet.

![bsync vs GNU rsync 3.5.2 benchmarks](media/benchmarks.png)

## Benchmarks (summary)

Measured on Apple M2 Pro (`macOS 26.6.2`, `arm64`) against **GNU `rsync 3.5.2`** (protocol 33, with `xxhash`), median of 5 runs (`make bench`). See [BENCHMARKS.md](BENCHMARKS.md) for full tables, methodology, and where GNU `rsync` wins.

- **2,000 files (23.8 MiB), Local → Local:** `15.4 ms` no-op (`2.7×` faster than `rsync -a` `41.0 ms`), `20.6 ms` 10-file edit (`3.5×` faster than `rsync -a` `72.8 ms`), `455.5 ms` cold (`-c`, `6.4 MiB` RSS) vs `rsync -a` `507.1 ms` (`9.0 MiB` RSS).
- **100 MiB random binary, Local → Local:** `4.6 ms` no-op (`7.9×` faster than `rsync -a` `36.4 ms`), `160.8 ms` cold (`622 MiB/s`, **`3.0 MiB` RSS** vs `rsync -a` `160.8 ms` / `9.1 MiB` RSS).
- **Full uncached checksum no-op (`-c`):** GNU `rsync -ac` (`xxhash` in C) is faster (`82.9 ms` on 2k files / `91.2 ms` on 100 MiB) than `bsync -c` (256-bit cryptographic BLAKE3: `116.2 ms` / `142.6 ms`), while `bsync -c` uses 2–3× less RAM (`2.9–4.9 MiB` vs `8.9–9.0 MiB`).
- **Loopback HTTP (`Local → HTTP`):** `573 MiB/s` streaming 100 MiB (`3.7 MiB` RSS); `224 MiB/s` on 20 MiB text with `-z` (`zstd`, `7.1 MiB` client / `8.7 MiB` server RSS).

*Note: this compares two implementations, not two languages. `bsync` uses parallel workers (`-c` / `--concurrency 8`) and a persisted stat-to-BLAKE3 cache; GNU `rsync` is single-threaded and supports far more POSIX features (hardlinks, ACLs, xattrs, rolling-delta wire transfers).*

## Why Blood?

- **Linear `ByteStream` (`store.blood`):** Every open file/HTTP stream is a linear resource — the compiler refuses paths that forget to close a descriptor or double-close a stream.
- **Capability-checked purity (`plan.blood`):** Blood functions declare host effects in `needs { ... }`. The diff planner `plan()` declares zero host capabilities, so the compiler enforces that planning cannot touch the filesystem, clock, or network.
- **Tiny native footprint:** `2.92 MiB` release binary on Apple Silicon, `3.0–9.2 MiB` peak RSS across local, HTTP, and S3 workloads, no runtime or VM.

## Common use cases

- **AI agent microVMs & ephemeral sandboxes:** Hydrate a workspace on boot (`bsync run s3://.../ws /workspace`), stream live edits out while the agent works (`bsync watch /workspace http://host-relay:8080 --delete -z`), and flush cleanly on `SIGTERM` — `.gitignore`-aware, no `sshd` or host filesystem mounts.
- **Multi-tenant workspace relays:** Run `bsync serve <local-or-s3> --prefix <tenant-id> --token <tok>` on a host or control plane to expose scoped HTTP sync endpoints without handing raw S3 credentials or host paths to clients.
- **S3 / R2 / MinIO backups & mirroring:** Push and pull directories directly against any S3-compatible object store with BLAKE3 content diffing (exact across single-part and 5 MiB multipart uploads), `+x` bit preservation, and modification times.
- **Continuous live mirroring (`bsync watch`):** Native `kqueue` (macOS) and `inotify` (Linux) watching with event coalescing, live `.gitignore` reload, directory move/replace rescans, and graceful `SIGTERM` final flushes.
- **Fast local mirrors:** Content-verified local mirrors with a persisted per-root stat-to-BLAKE3 cache and `--checksum` (`-c`) for full re-hashing.

## Install

Prebuilt binaries (`macOS arm64`, `Linux x86_64`, `Linux arm64`, plus `SHA256SUMS.txt`) are published on [GitHub Releases](https://github.com/speza/bsync/releases):

```sh
# macOS (Apple Silicon)
curl -fsSL https://github.com/speza/bsync/releases/latest/download/bsync-macos-arm64.tar.gz | tar -xz bsync

# Linux (x86_64)
curl -fsSL https://github.com/speza/bsync/releases/latest/download/bsync-linux-x86_64.tar.gz | tar -xz bsync

# Linux (arm64)
curl -fsSL https://github.com/speza/bsync/releases/latest/download/bsync-linux-arm64.tar.gz | tar -xz bsync
```

Verify downloads against `SHA256SUMS.txt` on the release page, then move `./bsync` onto your `PATH` (e.g. `mv bsync /usr/local/bin/`).

## Build, test, and benchmark

Requires [Blood](https://blood-lang.org/) (`0.0.25`; on Linux also `clang` and `lld`).

```sh
blood pkg fetch    # fetch verified package dependencies on a fresh checkout
make build-release # build optimized .blood/bin/bsync-release
make test-all      # blood check, blood lint, blood test, build, E2E suite, and live S3 suite
make test-e2e      # build + real TCP / OS watch / relay E2E integration tests (tests/e2e_test.py)
make test-s3       # build + live S3 integration tests (auto-spawns moto_server via uvx, or uses AWS_ENDPOINT_URL)
make test-linux    # build & run full test-all suite inside Ubuntu 24.04 Docker (real Linux inotify + signalfd)
make bench         # run release benchmarks vs local rsync (see BENCHMARKS.md)
```

Or run Blood commands directly:

```sh
blood pkg fetch
blood check
blood test
blood lint main.blood store.blood plan.blood watch.blood serve.blood stores/local.blood stores/mem.blood stores/http.blood stores/s3.blood bsync_tests.blood
blood build bsync.main --release -o bsync
```

## Usage

```sh
# One-shot sync (local, http(s), and s3 in any combination)
bsync run <src> <dst> [--delete] [--dry-run] [--checksum|-c] [--compress|-z] [--concurrency <1..64>] [--upload-mode stream|chunked] [--token <tok>]

# Continuous local watcher with coalescing, .gitignore filtering, and SIGTERM final flush
bsync watch <src> <dst> [--delete] [--checksum|-c] [--compress|-z] [--coalesce-ms <ms>] [--concurrency <1..64>] [--upload-mode stream|chunked] [--token <tok>]

# Modular HTTP relay in front of any persistent Store
bsync serve <target> [--prefix <p>] [--port <port>] [--bind-all] [--token <tok>]
```

Set `BSYNC_TOKEN` in the environment to pass the bearer token without putting it on the command line (`--token` overrides `BSYNC_TOKEN`).

Local roots persist a per-root stat-to-BLAKE3 cache (`(len, mtime, ctime, dev, inode, mode) -> blake3`) outside the synced tree under `$BSYNC_CACHE_DIR` (default `$XDG_CACHE_HOME/bsync` or `$HOME/.cache/bsync`), so repeat `bsync run` no-ops skip re-reading unchanged files while keeping BLAKE3 content diffs across local, HTTP, and S3. Pass `--checksum` (`-c`) to force full re-hashing.

### Examples

```sh
# Local to local mirror (preserves executable bit and modification times)
bsync run ./src ./dst --delete

# Start an authenticated HTTP relay backed by a local directory
BSYNC_TOKEN=secret bsync serve /srv/workspaces --prefix tenant-a --port 8080

# Watch a local directory and stream uploads to the relay (or any streaming HTTP/1.1 receiver)
BSYNC_TOKEN=secret bsync watch ./workspace http://127.0.0.1:8080 --delete --upload-mode stream

# Push large files (>2 MiB) in 2 MiB idempotent parts, with adaptive zstd wire compression (-z)
BSYNC_TOKEN=secret bsync run ./workspace http://127.0.0.1:8080 -z

# Sync directly to S3 or Cloudflare R2 / MinIO / RustFS via AWS_ENDPOINT_URL
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  AWS_REGION=auto AWS_ENDPOINT_URL=https://<account-id>.r2.cloudflarestorage.com \
  bsync run ./workspace s3://my-bucket/workspaces/vm-1 --delete

# Run an HTTP relay backed by S3 with per-tenant prefix isolation
BSYNC_TOKEN=secret AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  bsync serve s3://my-bucket/workspaces --prefix tenant-a --port 8080
```

## Upload modes, metadata, and compression

- `stream` (default): sends a single HTTP/1.1 `PUT /v1/obj` with exact `Content-Length` and streams the file in 64 KiB chunks. Works directly with any standard HTTP/1.1 receiver that reads request bodies incrementally, without custom upload-session endpoints.
- `chunked`: uses pooled `PUT /v1/obj` for files `<= 2 MiB`, and switches to `POST /v1/uploads` → idempotent `PUT /v1/uploads/part` (`X-Bsync-Offset`) → `POST /v1/uploads/commit` (`X-Bsync-Blake3`) for larger files. The relay verifies the staged BLAKE3 digest before publishing into the target store.
- **Metadata (`exec` + `mtime`):** Preserves the executable bit (`0755` vs `0644`, respecting `umask`) and file modification time (`mtime`) across `Local`, `Http`, and `S3` (`X-Bsync-Exec` / `X-Bsync-Mtime-Ns`, `x-amz-meta-bsync-exec` / `x-amz-meta-bsync-mtime-ns`). Flipping `+x` triggers a sync; `mtime`-only drift on identical bytes does not.
- **Compression (`--compress` / `-z`):** Uses RFC 8878 `zstd` (`Content-Encoding: zstd` / `Accept-Encoding: zstd`) over HTTP, automatically selecting `chunked` upload mode when `--upload-mode` is omitted, skipping incompressible payloads saving `<10%`, falling back to raw uploads when a server does not advertise `Accept-Encoding: zstd` on `/v1/list`, and rejecting unsupported encodings (`415`) or decompression bombs (`413`).

## HTTP relay protocol

All endpoints require `Authorization: Bearer <token>` when a token is configured. `X-Bsync-Key` values are RFC 3986 percent-encoded (with `/` left unencoded) so leading/trailing spaces and `%` survive HTTP header parsing losslessly.

- `GET /v1/list` → JSON array of `{ key, size, hash, mtime_ns?, exec? }` (advertises `Accept-Encoding: zstd`)
- `GET /v1/obj` (`X-Bsync-Key`, optional `Accept-Encoding: zstd`) → object bytes with `Content-Length` and optional `Content-Encoding: zstd`, `X-Bsync-Mtime-Ns`, `X-Bsync-Exec` (`404` when missing)
- `PUT /v1/obj` (`X-Bsync-Key`, optional `Content-Encoding: zstd`, `X-Bsync-Blake3`, `X-Bsync-Mtime-Ns`, `X-Bsync-Exec`) → stores object, returns `{ key, size, hash, mtime_ns?, exec? }`
- `DELETE /v1/obj` (`X-Bsync-Key`) → deletes object
- `POST /v1/uploads` (`X-Bsync-Key`) → creates staged upload session `{ id }`
- `PUT /v1/uploads/part` (`X-Bsync-Upload-Id`, `X-Bsync-Offset`, optional `Content-Encoding: zstd`) → writes part at byte offset
- `POST /v1/uploads/commit` (`X-Bsync-Upload-Id`, `X-Bsync-Key`, `X-Bsync-Blake3`, optional `X-Bsync-Mtime-Ns`, `X-Bsync-Exec`) → verifies BLAKE3 and publishes into target store
- `DELETE /v1/uploads` (`X-Bsync-Upload-Id`) → aborts an upload session and removes its staging files (`204`)

## Layout

| File | Role |
| --- | --- |
| `store.blood` | `Entry`, `SyncError`, linear `ByteStream`, `hash_fd`, and 4-method `enum Store` (`list`, `get`, `put`, `delete`) |
| `stores/local.blood` | `LocalStore` (source vs target `.gitignore` policy, symlink confinement, `StatCache`, atomic temp writes, dotfile support, `.git/` exclusion) |
| `stores/http.blood` | `HttpStore` (`UploadMode.Stream` and `UploadMode.Chunked`, adaptive `zstd`, CRLF header validation, timeouts, `Content-Length` streaming) |
| `stores/s3.blood` | `S3Store` (AWS SigV4 signing, `ListObjectsV2`, streaming `GET`, single-part `PUT` and 5 MiB multipart upload with abort-on-error, `x-amz-meta-bsync-*` metadata) |
| `stores/mem.blood` | In-memory `MemStore` for fast unit tests |
| `plan.blood` | Pure `plan()` diff (deletes before puts), bounded concurrent execution (`Semaphore` + `par_map_dynamic`), transient retries with backoff |
| `watch.blood` | `watch_local_to_store` (event coalescing, dir create/move/replace rescan, rate-limited retries, `SIGTERM` final flush) |
| `serve.blood` | `RelayApp` HTTP server over any persistent `Store`, `--prefix` scoping, constant-time bearer auth, private `0700` staging cleaned on exit |
| `main.blood` | CLI entry point (`run`, `watch`, `serve`) |
| `bsync_tests.blood` | Unit, property, security, and relay integration tests |

## What's not supported yet / limits

- **One-way sync only:** `bsync` syncs `source → target`; it does not do two-way (`bisync`) conflict resolution.
- **No rolling-delta wire transfers:** Modified files are re-uploaded whole (in 2 MiB parts in `chunked` mode, optionally `zstd`-compressed), unlike `rsync`'s rolling block checksums.
- **Regular files only:** Symlinks, FIFOs, sockets, and device nodes are intentionally skipped (symlinks cannot escape the synced root); preserves `+x` and `mtime`, not full POSIX ACLs/xattrs/hardlinks.
- **S3 listing overhead:** `S3Store` uses path-style addressing (`{endpoint}/{bucket}/{key}`) and calls `HEAD` per listed object to read `x-amz-meta-bsync-blake3` (scales linearly with object count; keeps buckets free of manifest files). Live S3 tests run against `moto_server`; AWS/R2 endpoints follow the same SigV4 + uniform-part-size spec.
- **Relay download cap:** `GET /v1/obj` in `bsync serve` buffers up to `16 MiB` (`DEFAULT_MAX_HTTP_BODY`), while chunked uploads accept up to `256 MiB` (`DEFAULT_MAX_UPLOAD_BYTES`).
- **Pre-alpha Blood:** Built against Blood `0.0.25`; treat TLS/crypto as unaudited.

## License

[MIT](LICENSE)
