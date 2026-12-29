---
hoglake: patch (Server)
---

Paged scans recheck table ownership and provided stats state when reading
column statistics, so they skip bounds from files that are pending.
