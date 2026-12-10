---
hoglake: minor (Server)
---

Reduced SQL round trips and CPU/allocation overhead on read-session and stream scans by validating `expectedTableUuid` directly inside `planScan` and `streamScanPage` without a pre-flight `table()` call, removing the redundant post-scan grant check, replacing per-path `CharsetEncoder` / `ByteBuffer` allocations in `ReadSessionProfile` with a zero-allocation UTF-8 byte-length counter, reusing catalog retention metadata and column definitions inside `MountReadService`, querying `hog_file_column_stats` directly when visibility and `stats_state = 'provided'` are already proven, switching `scopedScan` deletion-vector lookup to `LEFT JOIN LATERAL ... LIMIT 1 OFFSET 0`, and adding migration `V39` (`hog_namespace_name_folded`) for pinned folded-case namespace lookups.

Enabled HTTP `gzip` compression for JSON responses at or above 1024 bytes via Ktor `Compression` (skipping responses that already carry `Content-Encoding`) and updated `MountHostClient` to negotiate `Accept-Encoding: gzip` on un-rewritten relays and stream `gzip`-encoded responses through without decompression or recompression.
