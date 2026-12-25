---
hoglake: patch (Server)
---

The mount relay no longer answers 200 with a gzip body that ends before its member does (a deflate stream cut short, or a missing or partial trailer). It is refused as an invalid Host response: a 502 before the response starts, a cut connection after.
