---
hoglake: minor (pyhoglake)
---

pyhoglake takes namespace, table and view names from the server's answers. Against a server that resolves names after folding ASCII case (capability `case-insensitive-names-v1`, docs/identifier-case.md), `catalog.namespace("events")` returns the namespace stored as `Events`. Tables and views keep the stored namespace and table names, and appends build their URLs, commit names and object paths from them, so files land under the stored prefix. Against a server that compares names exactly, nothing changes. A 422 `ambiguous_name` (two stored names, neither spelled as asked) raises the new `AmbiguousNameError`, a `ValidationError`. An answer whose name is not the requested one after folding raises `MalformedResponseError` instead of being adopted. Arrow columns still match table columns exactly. When a column differs only by case, the refusal now names the pair.
