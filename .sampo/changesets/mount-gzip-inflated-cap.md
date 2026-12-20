---
hoglake: patch (Server)
---

The mount relay no longer delivers a plan whose inflated JSON exceeds `max_response_bytes` only because the caller sent `Accept-Encoding: gzip`. The Host's gzip bytes are still forwarded unchanged; their inflated size is counted against the same cap and refused the way an identity body over the cap is. A gzip body the relay cannot measure (bad header, corrupt deflate, or bytes after the first member) is refused as an invalid Host response.
