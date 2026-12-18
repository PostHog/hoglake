---
hoglake: minor (Server, pyhoglake)
---

`GET .../tables/{table}/scan/pages` now accepts optional `partition` (repeatable `key_index:value`, matching `GET .../files`) and `min_begin_snapshot` (inclusive non-negative int64 lower bound on `begin_snapshot`) query parameters on both PostgreSQL and Hoglite catalog stores. Matching files are returned with their live deletion vectors at the pinned `snapshot_id`, using index-driven keyset pagination (`data_file_id` when `partition` is set; `(begin_snapshot, data_file_id)` when `min_begin_snapshot` is set alone), and continuation tokens bind the active filter parameters so mismatched continuations are rejected with 400. On served stream tables, caller filters intersect with the token's scoped predicate and never widen access. `pyhoglake`'s `Table.scan_pages()` and `Table.scan_files()` accept optional `partition_filter` and `min_begin_snapshot` keyword arguments and repeat them across continuation pages.
