---
hoglake: patch (Server)
hoglake: patch (webui)
---

Add a read-only operator token for PostgreSQL catalog reads. The target must opt in with a dedicated audience. The server enforces it in `warn` mode. Hoglite catalog reads remain unavailable with this token.

Allow the console to use a trusted authentication service for read-only sessions. The default token entry flow stays available.
