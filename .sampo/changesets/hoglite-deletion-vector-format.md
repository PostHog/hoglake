---
hoglake: patch (Server)
---

A Hoglite catalog serves its deletion vectors with `file_format` `puffin-dv` on `/scan`, `/changes` and the local-only scan, as PostgreSQL does and as the spec's `DeleteFile.file_format` enum says. They were served as `puffin`, which Trino and the DuckDB extension refuse, so every read of a Hoglite table after a `DELETE` failed. The stored vectors were valid all along and need no repair: the tables read again once this server is deployed. The local-only scan still takes a delete file with no `file_format` (from a hoglite before hoglite#37) as `puffin-dv`, and now answers any other value with 503 `backend_unavailable` instead of passing it on. (PostHog/hogtower#405)
