-- Pinned namespace lookups (`NamespaceRepo.findAt`) resolve a namespace
-- visible at a past snapshot by folded ASCII name:
--
--   lower(name COLLATE "C") = lower(CAST(:name AS text) COLLATE "C")
--
-- Unlike `NamespaceRepo.FIND_LIVE_SQL`, a pinned lookup cannot carry
-- `WHERE NOT dropped`, because a namespace dropped after the pinned
-- snapshot is still visible at that snapshot. V38's partial index
-- `hog_namespace_live_name_folded` (`WHERE NOT dropped`) therefore
-- cannot serve `FIND_AT_SQL`, leaving every pinned read (including
-- read-session scans via `ServedNamespaceReader.authorizedAt`) to scan
-- all namespaces of the catalog and probe `hog_snapshot_change` once per
-- namespace row.
--
-- This index covers `(catalog_id, lower(name COLLATE "C"))` without a
-- `WHERE` predicate so both live and dropped rows are indexed. Not
-- unique, for the same reason as V38 (`hog_namespace_live_name_folded`
-- is not unique and historical dropped rows may share names).
--
-- Same plain transactional build and 5s `lock_timeout` + invalid/mismatch
-- repair guard as V38: `hog_namespace` is DDL-only metadata (small row
-- count; commits never write to it), so an in-transaction build takes
-- milliseconds while holding SHARE on `hog_namespace`.
SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    expected text := 'CREATE INDEX hog_namespace_name_folded ON hog_namespace USING btree (catalog_id, lower((name COLLATE "C")))';
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE c.relname = 'hog_namespace_name_folded'
          AND c.relnamespace = to_regnamespace(current_schema())
          AND (NOT i.indisvalid
               OR regexp_replace(pg_get_indexdef(i.indexrelid), ' ON [^ ]+\.', ' ON ') <> expected)
    ) THEN
        DROP INDEX hog_namespace_name_folded;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS hog_namespace_name_folded
    ON hog_namespace (catalog_id, lower(name COLLATE "C"));
