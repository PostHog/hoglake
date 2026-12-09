---
hoglake: minor (Operators)
---

`HOGLAKE_SCAN_UNPAGED_MAX_FILES` caps an unpaged PostgreSQL `/scan` plan: past it the scan is a 422 naming `GET .../scan/pages`, decided after reading one file past the cap. The default, 0, is no cap, and nothing changes until it is set; it takes at most 2,147,483,647. It also caps a read session's served plan and a served import table's (a stream table's scoped plan keeps `HOGLAKE_MOUNT_SCAN_FILE_BUDGET`), and read sessions cannot page: a new `read_session` mode of `hoglake_scan_requests_total` and `hoglake_scan_files` counts their plans, so set the cap only once that and `mode="unpaged"` show no caller needs a larger plan.
