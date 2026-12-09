---
hoglake: minor (pyhoglake)
---

`Table.scan_pages(snapshot=None, at_timestamp=None, *, page_size=10_000)` reads the scan plan one page at a time from `GET .../scan/pages`, so a table too large for `scan_plan()` can still be planned. It yields `ScanPage`s (`snapshot_id`, `table_uuid`, `files`, `next_page_token`), every page at the snapshot the first one pinned; `Table.scan_files()` yields their files. Travel and the remote-table pin work as in `scan_plan()`. A page may be short or empty and still not be the last. When the pinned snapshot expires between pages the next page raises `ExpiredError`, and the scan must start again. Needs a server with the route: an older one refuses the first page with 401 or 403 when it enforces auth, else 404.
