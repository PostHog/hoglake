package com.posthog.hoglake.persistence

/**
 * The mapping layer's declared view of the schema: for every `hog_*`
 * table, the full set of columns the code knows about. The
 * mapper-coverage gate (MapperCoverageGateIntegrationTest) asserts each
 * set EQUALS the live columns of the migrated database, so adding a
 * column to V1__init.sql/schema.sql without touching the mapping layer
 * fails CI with the table and column named — the drift class where
 * OptionsService.LifecycleCatalog silently fell behind
 * CatalogRepo.CatalogInfo can no longer happen quietly.
 *
 * Each entry names the mapper site(s) that must be reviewed when the
 * column set changes; updating this file IS the acknowledgment that the
 * mapping layer saw the new column.
 */
object HogSchemaColumns {
    val TABLES: Map<String, Set<String>> =
        mapOf(
            // CommitService: immutable publication receipts, independent of snapshot retention.
            "hog_commit_receipt" to
                setOf(
                    "catalog_id", "idempotency_key", "request", "fingerprint",
                    "snapshot_id", "schema_version", "created_at", "ended_files",
                ),
            // MaintenanceSummarySampler: published samples + durable scan
            // checkpoints, and the published generation's live totals
            // (V27) that CatalogMetrics.SAMPLE_SQL reads.
            "hog_maintenance_summary" to
                setOf(
                    "catalog_id", "generation", "published_generation", "sampled_at",
                    "sample", "scan_state", "next_batch_at", "measures_generation",
                    "live_files", "live_bytes", "live_rows", "live_generation", "live_as_of", "published_snapshot",
                ),
            "hog_maintenance_summary_tier" to
                setOf(
                    "catalog_id", "generation", "bucket_key", "table_id", "spec_id", "partition_values",
                    "quota", "remaining", "pending", "selected", "pending_max_bytes",
                    "file_count", "small_count",
                    "total_bytes", "small_bytes", "dv_count",
                    "record_count", "newest_begin_snapshot",
                ),
            // CatalogRepo.catalogMapper (the one hog_catalog row mapping;
            // options/expiry/cleanup read through it). Allocator columns are
            // advanced via UPDATE..RETURNING in CatalogRepo.allocate*.
            "hog_catalog" to
                setOf(
                    "catalog_id", "name", "data_path", "last_snapshot_id", "schema_version",
                    "next_table_id", "next_file_id", "next_namespace_id",
                    "snapshot_retention_seconds", "consumer_floor", "earliest_snapshot_id",
                    "earliest_snapshot_time", "next_view_id", "created_at",
                ),
            // SnapshotRepo (insert + page mappers), TimeTravelRepo.
            "hog_snapshot" to
                setOf(
                    "catalog_id", "snapshot_id", "snapshot_time", "schema_version",
                    "author", "commit_message",
                ),
            // SnapshotRepo.insertChange, CommitService change batch,
            // CommitService.checkConflicts.
            "hog_snapshot_change" to setOf("catalog_id", "snapshot_id", "kind", "object_id"),
            // V34: retired; no reader.
            "hog_mount_switch" to setOf("singleton", "enabled"),
            // V35: retired; no reader.
            "hog_mount" to setOf("name", "revision", "enabled", "mount_values"),
            // NamespaceRepo.
            // V33/V37: contained_field/contained_value/contained_org, read by NamespaceRepo and
            // CommitTail.READ_SQL's `contained` CTE.
            "hog_namespace" to
                setOf(
                    "catalog_id", "namespace_id", "name", "dropped", "created_at",
                    "contained_field", "contained_value", "contained_org",
                ),
            // TableRepo (identity + drop marking).
            "hog_table" to
                setOf(
                    "catalog_id", "table_id", "table_uuid", "created_snapshot",
                    "dropped_snapshot", "next_field_id",
                    // V14: the recorded replacement edge, written by
                    // TableRepo.insertTable and read by
                    // OffsetRepo.releaseSupersededOffsets.
                    "replaced_table_id",
                    // V20: when the retirement sweep FIRST saw this
                    // dropped table under the expiry floor. Written by
                    // RetirementService; its reader was /verify's orphans
                    // check, which dated a leak from eligibility rather
                    // than from the drop — on a catalog whose floor
                    // moves slowly those are very different instants.
                    // #261 removed that check, so the column is
                    // written and unread (RetirementService.stampEligible
                    // for why it keeps accumulating anyway).
                    // Never mapped onto TableRow: nothing on the
                    // request path reads it.
                    "retirement_eligible_at",
                ),
            // TableRepo versioned-name mappers, CommitTail.READ_SQL (resolution).
            "hog_table_version" to
                setOf(
                    "catalog_id", "table_id", "begin_snapshot", "end_snapshot",
                    "namespace_id", "name", "comment", "properties",
                ),
            // TableRepo.columnsAt, AlterService, Hydrator.liveColumns.
            "hog_column" to
                setOf(
                    "catalog_id", "table_id", "field_id", "begin_snapshot", "end_snapshot",
                    "name", "col_type", "type_params", "nullable", "ordinal",
                    // V9: the tree edge; NULL = top-level column.
                    "parent_field_id", "comment",
                ),
            // CommitTail's append rows (rollup + row-id allocator).
            "hog_table_stats" to
                setOf("catalog_id", "table_id", "record_count", "file_size_bytes", "next_row_id"),
            // FileRepo mappers, CommitTail's append rows, Hydrator,
            // CompactionService (candidates + output insert).
            "hog_data_file" to
                setOf(
                    "catalog_id", "data_file_id", "table_id", "begin_snapshot", "end_snapshot",
                    "path", "file_format", "record_count", "file_size_bytes", "footer_size",
                    "row_id_start", "stats_state", "spec_id", "explicit_row_ids",
                    "missing_field_ids",
                    // V18: row-group start offsets. Written by
                    // CommitTail's append rows, Hydrator.hydrate and
                    // CompactionService.commitGroup; read by
                    // ScanService.planScan (include=split_offsets) only.
                    "split_offsets",
                    // V30: written by Hydrator.hydrate's flip only; read by
                    // CatalogMetrics.SAMPLE_SQL's count. Not on any wire shape.
                    "prefix_quarantined",
                ),
            // FileRepo.columnStatsMapper / scanColumnStatsMapper (the
            // shared read shapes) and AlterService's promote re-encode on
            // the read side; CommitTail's append rows,
            // Hydrator.upsertStats and CompactionService.commitGroup on
            // the write side.
            "hog_file_column_stats" to
                setOf(
                    "catalog_id", "data_file_id", "field_id", "value_count", "null_count",
                    "nan_count", "size_bytes", "lower_bound", "upper_bound",
                ),
            // OffsetRepo, ExpiryService floor query, CatalogMetrics lag query.
            "hog_consumer_offset" to
                setOf("catalog_id", "consumer_id", "table_uuid", "committed_snapshot", "updated_at"),
            // SpecRepo, CommitService.liveSpec.
            "hog_partition_spec" to
                setOf("catalog_id", "table_id", "spec_id", "begin_snapshot", "end_snapshot"),
            "hog_partition_field" to
                setOf(
                    "catalog_id", "table_id", "spec_id", "key_index", "source_field_id",
                    "transform", "transform_param",
                ),
            // FileRepo partition-value loads, CommitService/CompactionService inserts.
            "hog_file_partition_value" to setOf("catalog_id", "data_file_id", "key_index", "value"),
            // SortRepo.
            "hog_sort_spec" to
                setOf("catalog_id", "table_id", "sort_id", "begin_snapshot", "end_snapshot"),
            "hog_sort_field" to
                setOf(
                    "catalog_id", "table_id", "sort_id", "key_index", "source_field_id",
                    "direction", "null_order",
                ),
            // V29: LayoutRepo, CommitTail's `layouts` CTE (read) and
            // AlterService.setObjectPrefixField (write).
            "hog_table_layout" to
                setOf("catalog_id", "table_id", "begin_snapshot", "end_snapshot", "object_prefix_field_id"),
            // DeleteFileReadRepo, ScanService, MetadataDbScanService,
            // MetadataDbCatalogStore, MountReadService, CommitTail,
            // MetadataDbCommitService (DV targets, supersession, inserts, purge_by).
            "hog_delete_file" to
                setOf(
                    "catalog_id", "delete_file_id", "table_id", "data_file_id", "begin_snapshot",
                    "end_snapshot", "path", "file_format", "delete_count", "file_size_bytes", "purge_by",
                ),
            // ViewRepo.
            "hog_view" to
                setOf(
                    "catalog_id", "view_id", "view_uuid", "namespace_id", "name", "dialect",
                    "sql", "begin_snapshot", "end_snapshot",
                ),
            "hog_upload" to
                setOf(
                    "catalog_id", "upload_id", "owner", "prefix", "path", "file_kind", "state",
                    "expires_at", "last_scheduled_at",
                ),
            // CleanupService (claim + drain + ledger), ExpiryService queue
            // inserts, CompactionService's staging ticket (stage, re-read
            // FOR UPDATE, settle 'registered').
            "hog_file_removal" to
                setOf(
                    "removal_id", "catalog_id", "path", "file_kind", "reason", "scheduled_at",
                    "attempts", "last_attempt_at", "drained_at", "drained_outcome",
                    // V21: the cleanup claim's lease and its fence. Written
                    // by CleanupService's claim / settle / attempts bump and
                    // cleared by CompactionService's 'registered' settle;
                    // read as a predicate only — no mapper carries them,
                    // because nothing outside the drain asks whose work a
                    // row is.
                    "claimed_at", "claimed_by",
                ),
            // TableCreationService: immutable preparation and terminal receipts.
            "hog_table_creation" to
                setOf(
                    "catalog_id", "operation_id", "namespace_id", "definition", "table_uuid",
                    "write_path", "state", "expires_at", "files", "snapshot_id", "schema_version", "reason",
                ),
            // CompactionClaimRepo (V15): claim / release / purge and the
            // planner's live-claim read. A claim is an OPTIMIZATION, never
            // authorization — nothing on the correctness path maps this row.
            "hog_compaction_claim" to
                setOf(
                    "catalog_id", "table_id", "group_key", "input_file_ids",
                    "claimant", "claimed_at", "expires_at",
                ),
            // MaintenanceRunStore (insert + last-run/history mappers),
            // CleanupService (retention purge).
            "hog_maintenance_run" to
                setOf(
                    "run_id", "catalog_id", "task", "run_trigger", "started_at",
                    "finished_at", "status", "error", "result",
                ),
        )
}
