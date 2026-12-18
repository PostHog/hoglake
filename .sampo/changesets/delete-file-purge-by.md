---
hoglake: minor (Server)
---

Deletion-vector registrations (`DeleteFileRegistration`) and responses (`DeleteFile`) now accept and expose an optional nullable `purge_by` wall-clock deadline (`timestamptz` on PostgreSQL via migration V40, ISO-8601 UTC `TEXT` on Hoglite via tenant schema v2). When a commit supersedes an existing live deletion vector on the same data file, both catalog backends carry forward the minimum non-null `purge_by` so an existing deadline is never cleared or pushed back by a replacement.
