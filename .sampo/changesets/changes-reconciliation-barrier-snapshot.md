---
hoglake: minor
---

`GET .../changes` now includes a structured `barrier_snapshot` field (`int64`) on `409 reconciliation_required` responses caused by a truncate or replacement (`table_replaced`) barrier, on both PostgreSQL and Hoglite backends, so callers can split or reconcile around the barrier without parsing `detail` prose. `pyhoglake` exposes it as `ReconciliationRequiredError.barrier_snapshot: int | None` (defaulting to `None` when omitted by older servers or when no single barrier snapshot applies).
