---
hoglake: patch (Server)
hoglake: patch (webui)
---

Add an opt-in `operator_read_write` console operator token profile (`HOGLAKE_AUTH_READ_WRITE_OPERATOR_AUDIENCE`) for local PostgreSQL catalog reads and writes, strictly enforced in `warn` mode with a distinct audience and no Hoglite or remote forwarding.

Extend the managed console proxy and UI to support `operator_read_write` sessions, expose sanitized user and access metadata via `GET /__hoglake_ui_session`, enable creation forms for read-write sessions, and support optional sign-out via `/__hoglake_ui_logout`.
