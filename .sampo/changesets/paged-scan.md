---
hoglake: minor (Server)
---

`GET .../tables/{table}/scan/pages` plans a scan one page at a time on both catalog stores: the same files, deletion vectors, statistics and split offsets as `/scan`, in `(row_id_start, data_file_id)` order, every page read at the snapshot the first page pinned. Pages are bounded by `page_size` (at most 50,000 files), 250,000 `column_stats` entries and about 32 MiB of response, so a table past `/scan`'s column_stats cap is planned page by page. Follow `next_page_token` until it is null; a 410 means the snapshot expired between pages and the scan plans again. The limits are `HOGLAKE_SCAN_PAGE_*` settings, checked at boot. `/scan`'s answers are unchanged; its 422s for a plan too large (the `column_stats` entry cap, and on Hoglite the 1M-file, 512 MiB and requested-metadata caps) now name `GET .../scan/pages`; a served stream table's scoped plan, which answers whole on either route, keeps the old text.
