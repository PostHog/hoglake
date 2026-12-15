package com.posthog.hoglake.hoglite

/**
 * Converged SQLite schema for Hoglite tenants: identical `hog_*` table and
 * column names to PostgreSQL's `server/schema.sql`, with `catalog_id = 1` on
 * every table so shared SQL executes cleanly on both engines.
 *
 * Design invariants preserved from `HogliteSchema` and `server/schema.sql`:
 *  - Every connection runs under `PRAGMA foreign_keys = ON`; foreign-key parent
 *    tables carry NO closed-vocabulary `IN (...)` CHECK constraints so growing a
 *    vocabulary never requires rebuilding a parent under FK enforcement.
 *  - Every cascading FK edge is backed by an index led by its child columns.
 *  - `hog_data_file` places all fixed-width integer columns before `path` and
 *    `split_offsets` to avoid SQLite overflow-page walks on visibility scans.
 *  - `hog_file_column_stats`, `hog_file_partition_value`, `hog_partition_field`,
 *    and `hog_sort_field` are normalized exactly like PostgreSQL, eliminating
 *    overflow JSON blobs on `hog_data_file` and enabling direct bucket lookups.
 *  - Binary values (`lower_bound`, `upper_bound`, `fingerprint`) are stored as
 *    base64/hex `TEXT` because hoglite's JSON wire format treats raw `[]byte`
 *    as UTF-8 strings.
 *  - Timestamps use fixed-width 24-byte UTC ISO-8601 millis (`HogliteSchema.NOW_SQL`),
 *    making lexical order identical to chronological order.
 */
internal object HogliteConvergedSchema {
    /** Single-tenant catalog id used by every converged Hoglite tenant. */
    const val CATALOG_ID: Long = 1L

    /** Closed-window invariant shared by every snapshot-versioned table. */
    const val WINDOW_CHECK: String = "CHECK (end_snapshot IS NULL OR end_snapshot > begin_snapshot)"

    /** UUID lowercase 36-char format check for SQLite (matches `server/schema.sql` V37). */
    const val UUID_GLOB: String =
        "GLOB '[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]-" +
            "[0-9a-f][0-9a-f][0-9a-f][0-9a-f]-[0-9a-f][0-9a-f][0-9a-f][0-9a-f]-" +
            "[0-9a-f][0-9a-f][0-9a-f][0-9a-f]-" +
            "[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]'"

    /** Every `hog_*` table in topological parent-before-child order. */
    val DDL: List<String> =
        listOf(
            // ---- Schema migration ledger ----
            """CREATE TABLE IF NOT EXISTS hog_schema_migrations(
                version INTEGER PRIMARY KEY,
                description TEXT NOT NULL,
                applied_at TEXT NOT NULL
            )""",
            // ---- Catalog root (one row: catalog_id = 1) ----
            """CREATE TABLE IF NOT EXISTS hog_catalog(
                catalog_id INTEGER PRIMARY KEY CHECK (catalog_id = 1),
                name TEXT NOT NULL UNIQUE CHECK ${HogliteSchema.CATALOG_NAME_CHECK},
                data_path TEXT NOT NULL,
                last_snapshot_id INTEGER NOT NULL DEFAULT 0,
                schema_version INTEGER NOT NULL DEFAULT 0,
                next_table_id INTEGER NOT NULL DEFAULT 1,
                next_file_id INTEGER NOT NULL DEFAULT 1,
                next_namespace_id INTEGER NOT NULL DEFAULT 1,
                snapshot_retention_seconds INTEGER
                    CHECK (snapshot_retention_seconds IS NULL OR snapshot_retention_seconds > 0),
                consumer_floor INTEGER NOT NULL DEFAULT 1,
                earliest_snapshot_id INTEGER NOT NULL DEFAULT 0,
                earliest_snapshot_time TEXT,
                next_view_id INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                dropping INTEGER NOT NULL DEFAULT 0
            )""",
            // ---- Snapshots & typed change vocabulary ----
            """CREATE TABLE IF NOT EXISTS hog_snapshot(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                snapshot_id INTEGER NOT NULL,
                snapshot_time TEXT NOT NULL,
                schema_version INTEGER NOT NULL,
                author TEXT,
                commit_message TEXT,
                PRIMARY KEY (catalog_id, snapshot_id)
            )""",
            """CREATE TABLE IF NOT EXISTS hog_snapshot_change(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                snapshot_id INTEGER NOT NULL,
                kind TEXT NOT NULL CHECK (kind IN (
                    'namespace_created', 'namespace_dropped',
                    'table_created', 'table_dropped', 'table_altered',
                    'table_inserted_into', 'table_deleted_from',
                    'table_compacted', 'table_replaced',
                    'view_created', 'view_dropped')),
                object_id INTEGER NOT NULL,
                FOREIGN KEY (catalog_id, snapshot_id)
                    REFERENCES hog_snapshot(catalog_id, snapshot_id) ON DELETE CASCADE
            )""",
            """CREATE INDEX IF NOT EXISTS hog_snapshot_change_conflict
                ON hog_snapshot_change(catalog_id, object_id, kind, snapshot_id)""",
            """CREATE INDEX IF NOT EXISTS hog_snapshot_change_by_snapshot
                ON hog_snapshot_change(catalog_id, snapshot_id)""",
            // ---- Namespaces ----
            """CREATE TABLE IF NOT EXISTS hog_namespace(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                namespace_id INTEGER NOT NULL,
                name TEXT NOT NULL CHECK ${HogliteSchema.identifier("name")},
                dropped INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                contained_field TEXT,
                contained_value INTEGER,
                contained_org TEXT,
                PRIMARY KEY (catalog_id, namespace_id),
                CHECK (
                    (contained_field IS NULL AND contained_value IS NULL)
                    OR (contained_field IS NOT NULL AND contained_value IS NOT NULL
                        AND contained_value > 0
                        AND contained_field GLOB '[a-z]*'
                        AND NOT contained_field GLOB '*[^a-z0-9_]*'
                        AND length(contained_field) <= 63)
                ),
                CHECK (
                    contained_org IS NULL
                    OR (contained_field IS NOT NULL AND contained_org $UUID_GLOB)
                )
            )""",
            """CREATE UNIQUE INDEX IF NOT EXISTS hog_namespace_live_name
                ON hog_namespace(catalog_id, name) WHERE dropped = 0""",
            """CREATE INDEX IF NOT EXISTS hog_namespace_live_name_folded
                ON hog_namespace(catalog_id, name COLLATE NOCASE) WHERE dropped = 0""",
            """CREATE INDEX IF NOT EXISTS hog_namespace_name_folded
                ON hog_namespace(catalog_id, name COLLATE NOCASE)""",
            """CREATE INDEX IF NOT EXISTS hog_namespace_live_containment
                ON hog_namespace(catalog_id, contained_field, contained_value)
                WHERE dropped = 0 AND contained_field IS NOT NULL""",
            // ---- Tables (identity + version split) ----
            """CREATE TABLE IF NOT EXISTS hog_table(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                table_id INTEGER NOT NULL,
                table_uuid TEXT NOT NULL,
                created_snapshot INTEGER NOT NULL,
                dropped_snapshot INTEGER,
                next_field_id INTEGER NOT NULL DEFAULT 1,
                replaced_table_id INTEGER,
                retirement_eligible_at TEXT,
                PRIMARY KEY (catalog_id, table_id),
                UNIQUE (catalog_id, table_uuid),
                CHECK (replaced_table_id IS NULL OR replaced_table_id <> table_id)
            )""",
            """CREATE INDEX IF NOT EXISTS hog_table_replacement_lineage
                ON hog_table(catalog_id, replaced_table_id) WHERE replaced_table_id IS NOT NULL""",
            """CREATE TABLE IF NOT EXISTS hog_table_version(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                namespace_id INTEGER NOT NULL,
                name TEXT NOT NULL CHECK ${HogliteSchema.identifier("name")},
                comment TEXT,
                properties TEXT NOT NULL DEFAULT '{}',
                PRIMARY KEY (catalog_id, table_id, begin_snapshot),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE,
                FOREIGN KEY (catalog_id, namespace_id)
                    REFERENCES hog_namespace(catalog_id, namespace_id) DEFERRABLE INITIALLY DEFERRED,
                $WINDOW_CHECK
            )""",
            """CREATE UNIQUE INDEX IF NOT EXISTS hog_table_version_live_name
                ON hog_table_version(catalog_id, namespace_id, name) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_table_version_live_name_folded
                ON hog_table_version(catalog_id, namespace_id, name COLLATE NOCASE) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_table_version_namespace
                ON hog_table_version(catalog_id, namespace_id)""",
            """CREATE INDEX IF NOT EXISTS hog_table_version_ns_name
                ON hog_table_version(catalog_id, namespace_id, name, begin_snapshot)""",
            """CREATE INDEX IF NOT EXISTS hog_table_version_ns_name_folded
                ON hog_table_version(catalog_id, namespace_id, name COLLATE NOCASE, begin_snapshot)""",
            """CREATE INDEX IF NOT EXISTS hog_table_version_live
                ON hog_table_version(catalog_id, table_id) WHERE end_snapshot IS NULL""",
            // ---- Versioned columns ----
            """CREATE TABLE IF NOT EXISTS hog_column(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                field_id INTEGER NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                name TEXT NOT NULL CHECK ${HogliteSchema.identifier("name")},
                col_type TEXT NOT NULL CHECK (col_type IN (
                    'boolean', 'int8', 'int16', 'int', 'long', 'uint8', 'uint16',
                    'uint32', 'uint64', 'float', 'double', 'decimal', 'date', 'time',
                    'timestamp_s', 'timestamp_ms', 'timestamp', 'timestamp_ns',
                    'timestamptz', 'string', 'json', 'uuid', 'binary', 'variant',
                    'list', 'struct', 'map')),
                type_params TEXT,
                nullable INTEGER NOT NULL DEFAULT 1,
                ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
                parent_field_id INTEGER,
                comment TEXT,
                PRIMARY KEY (catalog_id, table_id, field_id, begin_snapshot),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE,
                $WINDOW_CHECK,
                CHECK (parent_field_id IS NULL OR parent_field_id <> field_id),
                CHECK (parent_field_id IS NULL OR parent_field_id < field_id)
            )""",
            """CREATE INDEX IF NOT EXISTS hog_column_live
                ON hog_column(catalog_id, table_id) WHERE end_snapshot IS NULL""",
            """CREATE UNIQUE INDEX IF NOT EXISTS hog_column_live_ordinal
                ON hog_column(catalog_id, table_id, COALESCE(parent_field_id, -1), ordinal)
                WHERE end_snapshot IS NULL""",
            // ---- Table stats & row-id allocator ----
            """CREATE TABLE IF NOT EXISTS hog_table_stats(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                record_count INTEGER NOT NULL DEFAULT 0,
                file_size_bytes INTEGER NOT NULL DEFAULT 0 CHECK (file_size_bytes >= 0),
                next_row_id INTEGER NOT NULL DEFAULT 0 CHECK (next_row_id >= 0),
                PRIMARY KEY (catalog_id, table_id),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE
            )""",
            // ---- Data files (fixed-width integers before path & split_offsets; no vocabulary IN check) ----
            """CREATE TABLE IF NOT EXISTS hog_data_file(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                data_file_id INTEGER NOT NULL,
                table_id INTEGER NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                record_count INTEGER NOT NULL CHECK (record_count >= 0),
                file_size_bytes INTEGER NOT NULL CHECK (file_size_bytes >= 0),
                footer_size INTEGER,
                row_id_start INTEGER NOT NULL,
                spec_id INTEGER,
                explicit_row_ids INTEGER NOT NULL DEFAULT 0,
                missing_field_ids INTEGER NOT NULL DEFAULT 0,
                prefix_quarantined INTEGER NOT NULL DEFAULT 0,
                file_format TEXT NOT NULL DEFAULT 'parquet',
                stats_state TEXT NOT NULL DEFAULT 'provided',
                path TEXT NOT NULL,
                split_offsets TEXT,
                PRIMARY KEY (catalog_id, data_file_id),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE,
                $WINDOW_CHECK
            )""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_listing
                ON hog_data_file(catalog_id, table_id, begin_snapshot, row_id_start, data_file_id)""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_live
                ON hog_data_file(catalog_id, table_id, begin_snapshot) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_pending
                ON hog_data_file(catalog_id, data_file_id, table_id)
                WHERE stats_state = 'pending' AND end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_ended
                ON hog_data_file(catalog_id, end_snapshot) WHERE end_snapshot IS NOT NULL""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_failed
                ON hog_data_file(catalog_id, table_id)
                WHERE stats_state = 'failed' AND end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_missing_field_ids
                ON hog_data_file(catalog_id, table_id)
                WHERE missing_field_ids = 1 AND end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_prefix_quarantined
                ON hog_data_file(catalog_id, table_id)
                WHERE prefix_quarantined = 1 AND end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_maintenance_scan
                ON hog_data_file(catalog_id, table_id, row_id_start, data_file_id)""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_maintenance_size_scan
                ON hog_data_file(catalog_id, table_id, file_size_bytes, data_file_id)""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_path
                ON hog_data_file(catalog_id, path)""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_live_stats
                ON hog_data_file(catalog_id, stats_state) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_data_file_live_size
                ON hog_data_file(catalog_id, file_size_bytes) WHERE end_snapshot IS NULL""",
            // ---- Normalized per-file column stats (bounds stored as base64 TEXT) ----
            """CREATE TABLE IF NOT EXISTS hog_file_column_stats(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                data_file_id INTEGER NOT NULL,
                field_id INTEGER NOT NULL,
                value_count INTEGER NOT NULL CHECK (value_count >= 0),
                null_count INTEGER NOT NULL CHECK (null_count >= 0),
                nan_count INTEGER,
                size_bytes INTEGER,
                lower_bound TEXT,
                upper_bound TEXT,
                PRIMARY KEY (catalog_id, data_file_id, field_id),
                FOREIGN KEY (catalog_id, data_file_id)
                    REFERENCES hog_data_file(catalog_id, data_file_id) ON DELETE CASCADE
            )""",
            // ---- Consumer offsets ----
            """CREATE TABLE IF NOT EXISTS hog_consumer_offset(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                consumer_id TEXT NOT NULL CHECK (length(consumer_id) BETWEEN 1 AND 128),
                table_uuid TEXT NOT NULL,
                committed_snapshot INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (catalog_id, consumer_id, table_uuid)
            )""",
            """CREATE INDEX IF NOT EXISTS hog_consumer_offset_retention_floor
                ON hog_consumer_offset(catalog_id, committed_snapshot)""",
            // ---- Partitioning ----
            """CREATE TABLE IF NOT EXISTS hog_partition_spec(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                spec_id INTEGER NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                PRIMARY KEY (catalog_id, table_id, spec_id),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE,
                $WINDOW_CHECK
            )""",
            """CREATE INDEX IF NOT EXISTS hog_partition_spec_live
                ON hog_partition_spec(catalog_id, table_id) WHERE end_snapshot IS NULL""",
            """CREATE TABLE IF NOT EXISTS hog_partition_field(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                spec_id INTEGER NOT NULL,
                key_index INTEGER NOT NULL CHECK (key_index >= 0),
                source_field_id INTEGER NOT NULL,
                transform TEXT NOT NULL CHECK (transform IN
                    ('identity', 'bucket', 'year', 'month', 'day', 'hour')),
                transform_param INTEGER CHECK ((transform = 'bucket') = (transform_param IS NOT NULL)),
                PRIMARY KEY (catalog_id, table_id, spec_id, key_index),
                FOREIGN KEY (catalog_id, table_id, spec_id)
                    REFERENCES hog_partition_spec(catalog_id, table_id, spec_id) ON DELETE CASCADE
            )""",
            """CREATE TABLE IF NOT EXISTS hog_file_partition_value(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                data_file_id INTEGER NOT NULL,
                key_index INTEGER NOT NULL,
                value TEXT,
                PRIMARY KEY (catalog_id, data_file_id, key_index),
                FOREIGN KEY (catalog_id, data_file_id)
                    REFERENCES hog_data_file(catalog_id, data_file_id) ON DELETE CASCADE
            )""",
            """CREATE INDEX IF NOT EXISTS hog_file_partition_value_lookup
                ON hog_file_partition_value(catalog_id, key_index, value, data_file_id)""",
            // ---- Sort orders ----
            """CREATE TABLE IF NOT EXISTS hog_sort_spec(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                sort_id INTEGER NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                PRIMARY KEY (catalog_id, table_id, sort_id),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE,
                $WINDOW_CHECK
            )""",
            """CREATE INDEX IF NOT EXISTS hog_sort_spec_live
                ON hog_sort_spec(catalog_id, table_id) WHERE end_snapshot IS NULL""",
            """CREATE TABLE IF NOT EXISTS hog_sort_field(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                sort_id INTEGER NOT NULL,
                key_index INTEGER NOT NULL CHECK (key_index >= 0),
                source_field_id INTEGER NOT NULL,
                direction TEXT NOT NULL CHECK (direction IN ('asc', 'desc')),
                null_order TEXT NOT NULL CHECK (null_order IN ('nulls_first', 'nulls_last')),
                PRIMARY KEY (catalog_id, table_id, sort_id, key_index),
                FOREIGN KEY (catalog_id, table_id, sort_id)
                    REFERENCES hog_sort_spec(catalog_id, table_id, sort_id) ON DELETE CASCADE
            )""",
            // ---- Object layout ----
            """CREATE TABLE IF NOT EXISTS hog_table_layout(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                table_id INTEGER NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                object_prefix_field_id INTEGER NOT NULL,
                PRIMARY KEY (catalog_id, table_id, begin_snapshot),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE,
                $WINDOW_CHECK
            )""",
            """CREATE UNIQUE INDEX IF NOT EXISTS hog_table_layout_live
                ON hog_table_layout(catalog_id, table_id) WHERE end_snapshot IS NULL""",
            // ---- Deletion vectors ----
            """CREATE TABLE IF NOT EXISTS hog_delete_file(
                catalog_id INTEGER NOT NULL DEFAULT 1,
                delete_file_id INTEGER NOT NULL,
                table_id INTEGER NOT NULL,
                data_file_id INTEGER NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                path TEXT NOT NULL,
                file_format TEXT NOT NULL DEFAULT 'puffin-dv' CHECK (file_format IN ('puffin-dv')),
                delete_count INTEGER NOT NULL CHECK (delete_count > 0),
                file_size_bytes INTEGER NOT NULL CHECK (file_size_bytes >= 0),
                PRIMARY KEY (catalog_id, delete_file_id),
                FOREIGN KEY (catalog_id, table_id)
                    REFERENCES hog_table(catalog_id, table_id) ON DELETE CASCADE,
                FOREIGN KEY (catalog_id, data_file_id)
                    REFERENCES hog_data_file(catalog_id, data_file_id) ON DELETE CASCADE,
                $WINDOW_CHECK
            )""",
            """CREATE UNIQUE INDEX IF NOT EXISTS hog_delete_file_one_live_per_data_file
                ON hog_delete_file(catalog_id, data_file_id) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_delete_file_live
                ON hog_delete_file(catalog_id, table_id) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_delete_file_snapshot_lookup
                ON hog_delete_file(catalog_id, data_file_id, begin_snapshot DESC, delete_file_id DESC)""",
            """CREATE INDEX IF NOT EXISTS hog_delete_file_changefeed
                ON hog_delete_file(catalog_id, table_id, begin_snapshot, delete_file_id)""",
            """CREATE INDEX IF NOT EXISTS hog_delete_file_path
                ON hog_delete_file(catalog_id, path)""",
            // ---- Views ----
            """CREATE TABLE IF NOT EXISTS hog_view(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                view_id INTEGER NOT NULL,
                view_uuid TEXT NOT NULL,
                namespace_id INTEGER NOT NULL,
                name TEXT NOT NULL CHECK ${HogliteSchema.identifier("name")},
                dialect TEXT NOT NULL DEFAULT 'trino',
                sql TEXT NOT NULL,
                begin_snapshot INTEGER NOT NULL,
                end_snapshot INTEGER,
                PRIMARY KEY (catalog_id, view_id),
                FOREIGN KEY (catalog_id, namespace_id)
                    REFERENCES hog_namespace(catalog_id, namespace_id) DEFERRABLE INITIALLY DEFERRED,
                $WINDOW_CHECK
            )""",
            """CREATE UNIQUE INDEX IF NOT EXISTS hog_view_live_name
                ON hog_view(catalog_id, namespace_id, name) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_view_live_name_folded
                ON hog_view(catalog_id, namespace_id, name COLLATE NOCASE) WHERE end_snapshot IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_view_namespace
                ON hog_view(catalog_id, namespace_id)""",
            // ---- File-removal queue & ledger ----
            """CREATE TABLE IF NOT EXISTS hog_file_removal(
                removal_id INTEGER PRIMARY KEY AUTOINCREMENT,
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                path TEXT NOT NULL,
                file_kind TEXT NOT NULL CHECK (file_kind IN ('data', 'delete')),
                reason TEXT NOT NULL CHECK (reason IN ('snapshot_expiry', 'table_drop_gc',
                                                       'compaction_staging', 'trino_upload')),
                scheduled_at TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_attempt_at TEXT,
                drained_at TEXT,
                drained_outcome TEXT CHECK (drained_outcome IN ('deleted', 'absent', 'registered')),
                claimed_at TEXT,
                claimed_by TEXT,
                CHECK ((drained_at IS NULL) = (drained_outcome IS NULL))
            )""",
            """CREATE INDEX IF NOT EXISTS hog_file_removal_drain
                ON hog_file_removal(catalog_id, removal_id) WHERE drained_at IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_file_removal_undrained_path
                ON hog_file_removal(catalog_id, path) WHERE drained_at IS NULL""",
            """CREATE INDEX IF NOT EXISTS hog_file_removal_catalog
                ON hog_file_removal(catalog_id)""",
            """CREATE INDEX IF NOT EXISTS hog_file_removal_drained_at
                ON hog_file_removal(catalog_id, drained_at, removal_id) WHERE drained_at IS NOT NULL""",
            """CREATE INDEX IF NOT EXISTS hog_file_removal_staging_queue
                ON hog_file_removal(catalog_id, removal_id)
                WHERE drained_at IS NULL AND reason = 'compaction_staging'""",
            """CREATE INDEX IF NOT EXISTS hog_file_removal_bulk_queue
                ON hog_file_removal(catalog_id, removal_id)
                WHERE drained_at IS NULL AND reason <> 'compaction_staging'""",
            """CREATE INDEX IF NOT EXISTS hog_file_removal_scheduled_at
                ON hog_file_removal(catalog_id, scheduled_at) WHERE drained_at IS NULL""",
            // ---- Maintenance run ledger ----
            """CREATE TABLE IF NOT EXISTS hog_maintenance_run(
                run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                task TEXT NOT NULL CHECK (task IN ('hydrator', 'expiry', 'cleanup',
                                                   'compaction', 'verify', 'retirement', 'reindex')),
                run_trigger TEXT NOT NULL CHECK (run_trigger IN ('loop', 'manual')),
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('ok', 'failed')),
                error TEXT,
                result TEXT,
                CHECK (finished_at >= started_at),
                CHECK ((status = 'failed') = (error IS NOT NULL))
            )""",
            """CREATE INDEX IF NOT EXISTS hog_maintenance_run_recent
                ON hog_maintenance_run(catalog_id, task, run_id DESC)""",
            """CREATE INDEX IF NOT EXISTS hog_maintenance_run_catalog_history
                ON hog_maintenance_run(catalog_id, run_id DESC)""",
            """CREATE INDEX IF NOT EXISTS hog_maintenance_run_task_history
                ON hog_maintenance_run(task, run_id DESC)""",
            """CREATE INDEX IF NOT EXISTS hog_maintenance_run_started_at
                ON hog_maintenance_run(catalog_id, started_at, run_id)""",
            """CREATE INDEX IF NOT EXISTS hog_maintenance_run_loop
                ON hog_maintenance_run(catalog_id, task, run_id, started_at)
                WHERE run_trigger = 'loop'""",
            // ---- Staged table creations ----
            """CREATE TABLE IF NOT EXISTS hog_table_creation(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                operation_id TEXT NOT NULL,
                namespace_id INTEGER NOT NULL,
                definition TEXT NOT NULL,
                table_uuid TEXT NOT NULL,
                write_path TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'prepared'
                    CHECK (state IN ('prepared', 'committed', 'rejected', 'aborted')),
                expires_at TEXT NOT NULL,
                files TEXT,
                snapshot_id INTEGER,
                schema_version INTEGER,
                reason TEXT,
                PRIMARY KEY (catalog_id, operation_id),
                UNIQUE (catalog_id, table_uuid),
                CHECK ((state = 'committed') = (snapshot_id IS NOT NULL AND schema_version IS NOT NULL))
            )""",
            // ---- Idempotent commit receipts ----
            """CREATE TABLE IF NOT EXISTS hog_commit_receipt(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                idempotency_key TEXT NOT NULL,
                request TEXT,
                fingerprint TEXT,
                snapshot_id INTEGER NOT NULL,
                schema_version INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                ended_files INTEGER,
                PRIMARY KEY (catalog_id, idempotency_key)
            )""",
            """CREATE INDEX IF NOT EXISTS hog_commit_receipt_created
                ON hog_commit_receipt(catalog_id, created_at, idempotency_key)""",
            // ---- Upload claims ----
            """CREATE TABLE IF NOT EXISTS hog_upload(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                upload_id TEXT NOT NULL,
                owner TEXT NOT NULL,
                prefix TEXT NOT NULL,
                path TEXT NOT NULL,
                file_kind TEXT NOT NULL CHECK (file_kind IN ('data', 'delete')),
                state TEXT NOT NULL DEFAULT 'active'
                    CHECK (state IN ('active', 'registered', 'abandoned')),
                expires_at TEXT NOT NULL,
                last_scheduled_at TEXT,
                PRIMARY KEY (catalog_id, upload_id),
                UNIQUE (catalog_id, path)
            )""",
            """CREATE INDEX IF NOT EXISTS hog_upload_owner
                ON hog_upload(catalog_id, owner) WHERE state = 'active'""",
            """CREATE INDEX IF NOT EXISTS hog_upload_cleanup
                ON hog_upload(catalog_id, last_scheduled_at, upload_id) WHERE state <> 'registered'""",
            // ---- Compaction group claims ----
            """CREATE TABLE IF NOT EXISTS hog_compaction_claim(
                catalog_id INTEGER NOT NULL DEFAULT 1 REFERENCES hog_catalog(catalog_id) ON DELETE CASCADE,
                table_id INTEGER NOT NULL,
                group_key TEXT NOT NULL,
                input_file_ids TEXT NOT NULL,
                claimant TEXT NOT NULL,
                claimed_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                PRIMARY KEY (catalog_id, table_id, group_key)
            )""",
            """CREATE INDEX IF NOT EXISTS hog_compaction_claim_expiry
                ON hog_compaction_claim(catalog_id, expires_at)""",
        )

    /**
     * Empty legacy `meta` table (0 rows) retained on both migrated and freshly
     * bootstrapped v1 tenants so older legacy replicas refuse `createCatalog`
     * retries (`META_TABLE_EXISTS_SQL`), `dropCatalog` (empty `meta` refused),
     * legacy writes (`NAME_GUARD_SQL` / `DROP_FENCE_SQL`), and legacy reads of
     * `meta` (0 rows). Legacy reads that never touch `meta` are refused because
     * no legacy data table exists under its name: a fresh tenant never had
     * them, and a migration's cutover renames them for reclamation.
     */
    const val LEGACY_FENCE_TABLE: String = "meta"

    /**
     * All 21 legacy data/history tables in strict child-before-parent drop order
     * so post-cutover reclamation succeeds under `PRAGMA foreign_keys = ON`.
     * [LEGACY_FENCE_TABLE] (`meta`) is intentionally retained, empty, as the legacy fence.
     */
    val LEGACY_TABLES_DROP_ORDER: List<String> =
        listOf(
            "receipt_ended",
            "dvs",
            "files",
            "table_totals",
            "table_layouts",
            "sort_specs",
            "partition_specs",
            "columns",
            "table_versions",
            "tables",
            "views",
            "namespaces",
            "changes",
            "snapshots",
            "offsets",
            "uploads",
            "table_creations",
            "removals",
            "maintenance_runs",
            "compaction_claims",
            "receipts",
        )
}
