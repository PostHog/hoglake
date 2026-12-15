---
hoglake: patch (Server)
---

Hoglite: correctness fixes to the converged tenant schema migration (#842), which no server path runs yet. A catalog whose tenant is being migrated or has been migrated now answers legacy writes, reads and drops 503 `backend_unavailable` (retryable) instead of 404 or 422, a drop is refused while a migration holds the catalog's writes, and namespace-scoped reads keep serving during that freeze as unscoped reads already did. The migration keeps removal ids unique across the cutover, reports a cutover whose answer was lost from the tenant's state, lifts the write freeze a crashed migrator left before copying online, and the converged-schema data access refuses a tenant that is not on the converged schema.
