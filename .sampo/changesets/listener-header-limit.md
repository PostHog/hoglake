---
hoglake: patch (Server)
---

The API and public listeners read up to 32 KiB of request headers, up from Netty's 8 KiB default. A read session token grows with the grants it carries, and a token over 8 KiB was refused with a 400 before any handler or access log saw it. 32 KiB keeps every forwarded token under hoglite's 32 KiB token limit.
