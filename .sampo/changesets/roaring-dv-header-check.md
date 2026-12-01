---
hoglake: patch (Server)
---

The deletion-vector reader checks each roaring bitmap's cookie and container count itself. A corrupt header is now the same typed refusal (`invalid_data` in compaction) on RoaringBitmap 1.6.29 and 1.6.30, and a bad cookie no longer escapes as an IOException. RoaringBitmap is bumped to 1.6.30.
