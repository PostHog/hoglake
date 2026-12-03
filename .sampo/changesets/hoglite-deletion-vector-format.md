---
hoglake: patch (Server)
---

A Hoglite catalog serves its deletion vectors with `file_format` `puffin-dv` on `/scan` and `/changes`, as PostgreSQL does and as the spec's `DeleteFile.file_format` enum says. Those two routes served `puffin`, which Trino and the DuckDB extension refuse, so after a `DELETE` every read of the table through them failed. The local-only scan served `puffin` only when hoglite sent no format (a hoglite before hoglite#37); against hoglite#37 and later it already served `puffin-dv`. It still takes a missing format as `puffin-dv`, and now answers any other value with 503 `backend_unavailable` instead of passing it on. The stored vectors were valid all along and need no repair: the affected tables read again once this server is deployed. (PostHog/hogtower#405)
