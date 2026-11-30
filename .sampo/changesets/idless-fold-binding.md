---
hoglake: patch (Server)
---

The hydrator and compaction now bind a Parquet field that carries no field id to its catalog column the way the Trino connector does: by id, then by exact name, then by the one id-less field whose name differs only in ASCII case. A table created through Trino (lowercased columns) over files that keep the source's spelling (`userid` over a footer that says `UserId`) used to get no stats for that column, and compaction wrote it as nulls and retired the inputs that held the values. A fold match with a second candidate, either two id-less fields such as `UserId` and `USERID`, or two live columns such as `userid` and `USERID` with no exact match, binds nothing: the hydrator records no stats for that column, and compaction skips the input as `unconvertible_schema` instead of writing the column as nulls.
