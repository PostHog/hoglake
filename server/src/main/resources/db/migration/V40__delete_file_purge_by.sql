-- Optional wall-clock purge deadline on a deletion-vector registration.
--
-- A writer may attach `purge_by` when registering a deletion vector; when a
-- new deletion vector supersedes an existing live vector for the same data
-- file, the commit path carries forward the minimum non-null `purge_by` so
-- an earlier deadline is never cleared or pushed back by a later replacement.
--
-- Nullable with no default: metadata-only ADD COLUMN since PG 11 (no table
-- rewrite), and every existing row reads NULL. Still takes ACCESS EXCLUSIVE
-- on `hog_delete_file`, so it sits inside `SET LOCAL lock_timeout = '5s'`
-- (MigrationLockWindowTest reads this file). `IF NOT EXISTS` makes a re-run
-- over its own result a no-op.
SET LOCAL lock_timeout = '5s';

ALTER TABLE hog_delete_file ADD COLUMN IF NOT EXISTS purge_by timestamptz;
