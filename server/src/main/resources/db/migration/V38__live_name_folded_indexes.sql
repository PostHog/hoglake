-- IDENTIFIER CASE: namespace, table and view names are compared after
-- folding ASCII case and stored as written (docs/identifier-case.md). A
-- lookup of `events` finds the table stored as `Events`, so every
-- name predicate becomes
--
--   lower(name COLLATE "C") = lower(:name COLLATE "C")
--
-- and the three unique live-name indexes (`hog_namespace_live_name`,
-- `hog_table_version_live_name`, `hog_view_live_name`) cannot serve it:
-- their key is the name as written. Without these indexes the table GET,
-- which the writer fleet calls on every flush, and the commit read, which
-- resolves names under the per-catalog commit lock, scan a namespace's
-- version rows per lookup.
--
-- `COLLATE "C"` IS PART OF THE KEY, NOT A NICETY. `lower()` under a
-- database's default collation is locale-aware: with the ICU locale
-- tr-TR, `lower('TEAM_I')` is `team_ı`. Under "C" only A-Z fold, which is
-- `Identifiers.fold`, and the Kelvin sign and `İ` come back unchanged.
-- A statement that writes `lower(name)` without the collation does not
-- match these indexes and does not match the fold.
--
-- NOT UNIQUE, deliberately, although "no two live siblings are
-- fold-equal" is the rule. Nothing has enforced it until now, so a
-- database may hold `Events` beside `events`; a unique build fails on
-- the first such pair, and a migration that fails leaves every pod
-- unable to boot. Until an audit shows there are none, the service
-- enforces the rule under the per-catalog commit lock (staged behind
-- HOGLAKE_REFUSE_COLLIDING_NAMES) and a lookup that meets a pair applies
-- NameResolution. Unique indexes replace these in a later migration,
-- once the flag is on and the audits in docs/identifier-case.md are
-- empty in every environment.
--
-- PARTIAL on the predicates the exact-name indexes already use, because
-- every lookup at head carries them: `NOT dropped` for a namespace,
-- `end_snapshot IS NULL` for a table version or a view. That predicate
-- is enough for a dropped table: TableRepo.markDropped ends the live
-- version row in the transaction that sets `dropped_snapshot`. A read at
-- a past snapshot has no name index today and gains none here; folding
-- changes its filter, not its plan.
--
-- A PLAIN, BLOCKING BUILD IN A TRANSACTION (V16's shape, measured for
-- this file and not carried over from it). The three tables hold names,
-- not files: DDL writes them, a commit never does. Timed on PostgreSQL
-- 18 against server/schema.sql with one namespace of 54,000 live tables
-- and 54,000 ended version rows, 2,000 namespaces and 5,000 views, idle
-- and warm: the whole file ran in 58 ms, and `hog_table_version`'s
-- build, the largest, in 48 ms. The three indexes total 4.5 MiB there.
-- A concurrent build would be two passes instead of one and would wait
-- out every older transaction before the pod can bind; for a build this
-- short that is all cost.
--
-- What the build blocks, for those milliseconds: SHARE on each table in
-- turn, so DDL (create, rename, drop, a comment change) and an expiry
-- sweep's delete of ended version rows wait. Reads do not, and so
-- commits do not: the commit path only reads these tables.
--
-- THE ONE WAIT THAT CAN FAIL IT is the reverse: an expiry sweep holds
-- ROW EXCLUSIVE on `hog_table_version` from its first deleted version
-- row to its commit, and SHARE queues behind that. A sweep that outlasts
-- the 5 s `lock_timeout` below rolls this file back whole, writes no
-- history row, and the pod retries on its next start. That is the
-- designed behaviour (AGENTS.md, V19 and V20), and a deploy that looks
-- hung: check `pg_stat_activity` for a running sweep before promoting.
--
-- `IF NOT EXISTS`, so an operator may build any of the three by hand
-- first and this file becomes a no-op for it, BUT ONLY FOR AN INDEX THAT
-- IS THE ONE THIS FILE BUILDS. `IF NOT EXISTS` matches on the NAME alone,
-- so two hand builds would otherwise pass for it and leave every folded
-- lookup filtering, with nothing to say so: an INVALID index, which is
-- what a cancelled or failed `CREATE INDEX CONCURRENTLY` leaves behind
-- (AGENTS.md, the CIC rule), and a valid one over another expression, such
-- as `lower(name)` without `COLLATE "C"`, which no lookup's predicate
-- matches. The DO block below drops either before the create. It compares
-- `pg_get_indexdef` with the schema qualifier removed against the text
-- PostgreSQL 18 prints for this file's own statements; a server that
-- prints a correct index differently only costs one rebuild here.
-- Plain DROP INDEX takes ACCESS EXCLUSIVE on the table, so it runs inside
-- the 5 s window, like the builds.
SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    expected text[][] := ARRAY[
        ['hog_namespace_live_name_folded',
         'CREATE INDEX hog_namespace_live_name_folded ON hog_namespace USING btree (catalog_id, lower((name COLLATE "C"))) WHERE (NOT dropped)'],
        ['hog_table_version_live_name_folded',
         'CREATE INDEX hog_table_version_live_name_folded ON hog_table_version USING btree (catalog_id, namespace_id, lower((name COLLATE "C"))) WHERE (end_snapshot IS NULL)'],
        ['hog_view_live_name_folded',
         'CREATE INDEX hog_view_live_name_folded ON hog_view USING btree (catalog_id, namespace_id, lower((name COLLATE "C"))) WHERE (end_snapshot IS NULL)']];
    pair text[];
BEGIN
    FOREACH pair SLICE 1 IN ARRAY expected LOOP
        IF EXISTS (
            SELECT 1 FROM pg_index i
            JOIN pg_class c ON c.oid = i.indexrelid
            WHERE c.relname = pair[1]
              AND c.relnamespace = to_regnamespace(current_schema())
              AND (NOT i.indisvalid
                   OR regexp_replace(pg_get_indexdef(i.indexrelid), ' ON [^ ]+\.', ' ON ') <> pair[2])
        ) THEN
            EXECUTE format('DROP INDEX %I', pair[1]);
        END IF;
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS hog_namespace_live_name_folded
    ON hog_namespace (catalog_id, lower(name COLLATE "C"))
    WHERE NOT dropped;

CREATE INDEX IF NOT EXISTS hog_table_version_live_name_folded
    ON hog_table_version (catalog_id, namespace_id, lower(name COLLATE "C"))
    WHERE end_snapshot IS NULL;

CREATE INDEX IF NOT EXISTS hog_view_live_name_folded
    ON hog_view (catalog_id, namespace_id, lower(name COLLATE "C"))
    WHERE end_snapshot IS NULL;
