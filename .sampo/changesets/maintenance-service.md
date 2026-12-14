---
hoglake: minor (Server)
---

Set `HOGLAKE_MAINTENANCE_SERVICE` to run a single PostgreSQL maintenance worker behind a probe and metrics listener. Each task can now scale independently using the same server image. Leave the variable unset to keep the existing interval-driven behavior.
