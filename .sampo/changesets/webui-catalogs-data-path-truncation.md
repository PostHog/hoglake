---
hoglake: patch (webui)
---

The console's Catalogs page shows `data_path` like the other storage paths: one line, truncated from the left, with the full path in the tooltip and a copy button. The catalog page still shows the full path. A path that ends in `/` now keeps the `/` at its end in every truncated path cell (#804).
