---
pyhoglake-variant-codec: minor
---

Add native VARIANT key-path scrubbing (`scrub_blobs` and `scrub_storage`) and bump `PROTOCOL` to 4. Named object key paths (top-level or nested) are removed from both shredded Arrow storage and unshredded/residual binary blobs without round-tripping through Python objects, rebuilding canonical metadata dictionaries and remapping surviving field IDs while failing closed on malformed metadata, value bytes, or storage shapes.
