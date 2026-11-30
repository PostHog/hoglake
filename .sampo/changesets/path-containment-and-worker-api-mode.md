---
hoglake: minor (Server)
---

Harden object-path containment, local-only query forwarding, and worker-only HTTP mode:

- Enforce `HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE` placement checks (when configured) and `pathStaysUnder` containment in `HogliteCompaction`, `CompactionExecutor`, and `HogliteCleanup` before requesting storage credentials or performing S3 I/O.
- Use `pathStaysUnder` in upload claim validation (`UploadService`, `HogliteUploads`) and `ReadSessionProfile.parseS3ObjectUri` so percent-encoded traversal (`%2e`/`%2f`), backslashes, and whitespace are consistently rejected.
- Strictly parse and allowlist query parameters on forwarded `/v1/local-only/...` routes, rejecting unexpected, duplicate, or non-canonical query parameters with `400 Bad Request`.
- Add `HOGLAKE_API_ENABLED` (default `true`) so worker-only deployments can disable catalog, mutation, maintenance, admin, and debug HTTP routes while keeping `/livez`, `/healthz`, and metrics probes available.
