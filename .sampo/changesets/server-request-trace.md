---
hoglake: minor (Server)
---

Every HTTP request gets a fresh `server_request_id` that no caller header can set, so retries that share an `X-Request-Id` can be told apart. It is on the request's access and audit lines and on the new `hoglake.operation` log, which names the table, `table_uuid` and snapshot of each table GET and each append. Set `HOGLAKE_POD_UID` from the downward API (`metadata.uid`) to write `pod_uid` beside it. A commit answered from its receipt is now audited as `replayed` with `files_added` 0; it used to read `committed`, like the publication it repeats, so a query that counts `committed` lines no longer counts retries. A failed commit's audit `detail` no longer holds object paths, partition values or idempotency keys, and a database failure logs its type and SQLSTATE instead of its message, which quoted the row; the response is unchanged. Commits on the Hoglite backend are now audited too, and `auth_refused` lines now carry the `request_id` they were missing.
