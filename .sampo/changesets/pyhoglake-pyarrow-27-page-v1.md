---
hoglake: patch (pyhoglake)
---

pyhoglake, millrace, hedgerow and the bench now require pyarrow 27.0.0 or later. pyarrow 27 changed its default Parquet data page version from 1.0 to 2.0; pyhoglake's writer now sets version 1.0 itself on both of its write paths, so the files it writes keep the page layout they had and a pyarrow upgrade cannot change it.
