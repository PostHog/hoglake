---
hoglake: minor (Server)
---

Served read-session scans (`GET /v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/scan` on served namespaces) now accept optional `include` (`column_stats`, `split_offsets`) and `stats_fields` query parameters, unioning repeated occurrences and comma-separated lists as `planScan` does while strictly requiring canonical `snapshot` and `table_uuid` and checking every file and deletion vector against the session's remote storage grants before evaluating the `column_stats` entry cap or loading column statistics. The Client validates the raw query on dedicated read-session scan relays before forwarding. Local-only scans remain restricted to `snapshot` and `table_uuid`.

Exceeding the `column_stats` entry cap (`1,000,000` entries) on `planScan` (and on served stream tables on `planScanPages`) now answers HTTP `422` with machine-readable error code `column_stats_cap_exceeded` (previously `validation`) so callers can distinguish the optional statistics budget from invalid parameters and retry without `column_stats` or with narrower `stats_fields`. On dedicated read-session scans, the cap refusal advises narrowing `stats_fields` or planning without bounds rather than paging via `GET .../scan/pages`.
