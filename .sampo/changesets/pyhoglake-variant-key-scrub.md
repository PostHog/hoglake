---
hoglake: minor (pyhoglake)
---

Add `pyhoglake.variant.scrub`, `scrub_blob`, and `scrub_blobs` (with `ScrubbedVariant`, `ScrubbedBlob`, and `ScrubbedBlobs`) to remove named object key paths (top-level or nested) from shredded and unshredded VARIANT storage and binary blobs, backed by `pyhoglake-variant-codec` (`PROTOCOL = 4`) with a matching pure-Python fallback under `PYHOGLAKE_VARIANT_CODEC=auto|native|python`. Unmodified rows and chunks take a no-op fast path, removed shredded leaf values are nulled and cleared from Arrow buffers, emptied shredded object residuals become null, surviving metadata dictionaries are rebuilt without removed keys, and malformed inputs fail closed with `VariantEncodingError`.
