package com.posthog.hoglake.hoglite

import com.posthog.hoglake.commit.commitFingerprint
import com.posthog.hoglake.commit.commitFingerprintDigest
import com.posthog.hoglake.db.BigintArrayParam
import com.posthog.hoglake.db.HogliteMetadataDb
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.service.PatchField
import com.posthog.hoglake.service.TableCreationDefinition
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * Live hoglited rehearsal for [HogliteMigrations] and [HogliteMetadataDb]:
 *  1. Fresh tenant bootstrap directly onto the converged `hog_*` v1 schema +
 *     `HogliteMetadataDb` query / readBatch / fenced writeBatch / dropping fence /
 *     binary & array round-trip.
 *  2. Full populated legacy 22-table tenant migration to converged `hog_*` v1
 *     with small page size, verifying lossless parity across all tables,
 *     normalized receipt fingerprint bytes, and complete drop of legacy tables.
 *  3. Interrupted-migration retry (partial copy -> crash -> resume -> clean v1).
 *  4. In-place legacy write (offset advance + option patch) between copy and finalization.
 *  5. Legacy expiry deleting ended version rows & dropped views between copy and finalization.
 *  6. Concurrent peer finalizing mid-copy returns [MigrationOutcome.ALREADY_CURRENT].
 *  7. Fail-closed refusal on a future schema version.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteMigrationsIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
    }

    @AfterAll
    fun stop() {
        if (::engine.isInitialized) engine.close()
    }

    @Test
    fun `fresh tenant bootstraps directly to converged v1 and enforces write fences in HogliteMetadataDb`() {
        val catalog = "mig-fresh-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.client.createTenant(tenant, dataPath)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Unbootstrapped)

        val (bootTx, readbackIdx) = HogliteMigrations.bootstrapTx(catalog, dataPath, "alice", "init")
        val bootRes = engine.client.tx(tenant, "boot-${UUID.randomUUID()}", null, bootTx.statements())
        assertThat(bootRes[readbackIdx].firstRow()!![1].asString()).isEqualTo(catalog)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)

        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val cid = db.resolveCatalogId(catalog)
        assertThat(cid).isEqualTo(1L)

        val lower = byteArrayOf(0x00, 0x01, 0x7F, 0x80.toByte(), 0xFF.toByte())
        val upper = byteArrayOf(0xFF.toByte(), 0xFE.toByte(), 0x00, 0x42)
        val splitOffsets = listOf(4L, 1024L, 8192L)
        val tableUuid = UUID.randomUUID()

        val writeResults =
            db.writeBatch(catalog, "mdb-write") {
                affectOne(
                    "INSERT INTO hog_namespace(catalog_id, namespace_id, name, dropped, created_at) " +
                        "VALUES (:cid, 1, :name, 0, ${db.dialect.nowSql()})",
                    mapOf("cid" to cid, "name" to "analytics"),
                ) { HoglakeException.CommitConflict("ns insert failed") }
                affectOne(
                    "INSERT INTO hog_table(catalog_id, table_id, table_uuid, created_snapshot) " +
                        "VALUES (:cid, 1, :uuid, 1)",
                    mapOf("cid" to cid, "uuid" to tableUuid),
                ) { HoglakeException.CommitConflict("table insert failed") }
                affectOne(
                    "INSERT INTO hog_data_file(catalog_id, data_file_id, table_id, begin_snapshot, " +
                        "record_count, file_size_bytes, row_id_start, stats_state, path, split_offsets) " +
                        "VALUES (:cid, 10, 1, 1, 100, 4096, 0, 'provided', :path, :splits)",
                    mapOf(
                        "cid" to cid,
                        "path" to "$dataPath/data/analytics/t/f1.parquet",
                        "splits" to BigintArrayParam(splitOffsets),
                    ),
                ) { HoglakeException.CommitConflict("file insert failed") }
                affectOne(
                    "INSERT INTO hog_file_column_stats(catalog_id, data_file_id, field_id, " +
                        "value_count, null_count, lower_bound, upper_bound) " +
                        "VALUES (:cid, 10, 1, 100, 2, :lo, :hi)",
                    mapOf("cid" to cid, "lo" to lower, "hi" to upper),
                ) { HoglakeException.CommitConflict("stats insert failed") }
            }
        // Fenced writeBatch returns caller-indexed results (4 statements, not the 7 sent).
        assertThat(writeResults).hasSize(4)

        // A scalar guard on a predicate reads it as 1/0, as PostgresMetadataDb does with a boolean.
        db.writeBatch(catalog, "mdb-bool-guard") {
            expectOne(
                "SELECT EXISTS (SELECT 1 FROM hog_catalog WHERE catalog_id = :cid)",
                mapOf("cid" to cid),
            ) { HoglakeException.CommitConflict("unexpected") }
            expectZero(
                "SELECT EXISTS (SELECT 1 FROM hog_catalog WHERE catalog_id = :cid AND name = 'nope')",
                mapOf("cid" to cid),
            ) { HoglakeException.CommitConflict("unexpected") }
        }
        assertThatThrownBy {
            db.writeBatch(catalog, "mdb-bool-guard-fails") {
                expectOne(
                    "SELECT EXISTS (SELECT 1 FROM hog_catalog WHERE catalog_id = :cid AND name = 'nope')",
                    mapOf("cid" to cid),
                ) { HoglakeException.CommitConflict("false is 0") }
            }
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("false is 0")

        val reads =
            db.readBatch(catalog) {
                query(
                    "SELECT table_uuid FROM hog_table WHERE catalog_id = :cid AND table_id = 1",
                    mapOf("cid" to cid),
                )
                query(
                    "SELECT split_offsets FROM hog_data_file WHERE catalog_id = :cid AND data_file_id = 10",
                    mapOf("cid" to cid),
                )
                query(
                    "SELECT lower_bound, upper_bound FROM hog_file_column_stats " +
                        "WHERE catalog_id = :cid AND data_file_id = 10 AND field_id = 1",
                    mapOf("cid" to cid),
                )
            }
        assertThat(reads[0].singleRow().uuid("table_uuid")).isEqualTo(tableUuid)
        assertThat(reads[1].singleRow().longListOrNull("split_offsets")).containsExactlyElementsOf(splitOffsets)
        assertThat(reads[2].singleRow().bytesOrNull("lower_bound")).isEqualTo(lower)
        assertThat(reads[2].singleRow().bytesOrNull("upper_bound")).isEqualTo(upper)

        // Caller guard failure maps to the exact registered exception despite the 3 prepended guards.
        assertThatThrownBy {
            db.writeBatch(catalog, "mdb-guard-fail") {
                execute(
                    "UPDATE hog_catalog SET consumer_floor = :floor WHERE catalog_id = :cid",
                    mapOf("floor" to false, "cid" to cid),
                )
                expectZero(
                    "SELECT COUNT(*) FROM hog_namespace WHERE catalog_id = :cid",
                    mapOf("cid" to cid),
                ) { HoglakeException.CommitConflict("namespace already exists") }
            }
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("namespace already exists")

        val stillTrue =
            db.query(
                catalog,
                "SELECT consumer_floor FROM hog_catalog WHERE catalog_id = :cid",
                mapOf("cid" to cid),
            ).singleRow().bool("consumer_floor")
        assertThat(stillTrue).isTrue()

        // Mismatched catalog name routed to this tenant is refused inside the same read snapshot.
        val misroutedDb = HogliteMetadataDb(engine.client) { tenant }
        assertThatThrownBy {
            misroutedDb.query("other-catalog", "SELECT catalog_id FROM hog_catalog WHERE catalog_id = 1")
        }.isInstanceOf(HoglakeException.NotFound::class.java)
        assertThatThrownBy {
            misroutedDb.readBatch("other-catalog") {
                query("SELECT catalog_id FROM hog_catalog WHERE catalog_id = 1")
                query("SELECT COUNT(*) FROM hog_namespace WHERE catalog_id = 1")
            }
        }.isInstanceOf(HoglakeException.NotFound::class.java)

        // Catalog drop fence: setting dropping = 1 refuses ordinary writes cleanly without applying them.
        db.writeBatch(catalog, "mdb-set-drop", fenced = false) {
            execute("UPDATE hog_catalog SET dropping = 1 WHERE catalog_id = :cid", mapOf("cid" to cid))
        }
        assertThatThrownBy {
            db.writeBatch(catalog, "mdb-blocked-by-drop") {
                execute(
                    "UPDATE hog_catalog SET consumer_floor = :floor WHERE catalog_id = :cid",
                    mapOf("floor" to false, "cid" to cid),
                )
            }
        }.isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("being dropped")
    }

    @Test
    fun `populated legacy tenant migrates losslessly to converged v1 across multiple pages`() {
        val catalog = "mig-full-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        val seeded = populateRichLegacyTenant(catalog, tenant, dataPath)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Legacy)

        val outcome = HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 2, reclaimLegacy = true)
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))

        val remainingLegacy =
            engine.client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN (" +
                    HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER.joinToString(",") { "'$it'" } +
                    ") OR name LIKE '${HogliteMigrations.RECLAIM_PREFIX}%'",
            ).rows.map { it[0].asString() }
        assertThat(remainingLegacy).isEmpty()
        val metaFenceRows =
            engine.client.query(tenant, "SELECT COUNT(*) FROM meta").firstRow()!![0].asLong()
        assertThat(metaFenceRows).isZero()

        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val catRow =
            db.query(
                catalog,
                "SELECT name, data_path, last_snapshot_id, next_view_id FROM hog_catalog WHERE catalog_id = 1",
            ).singleRow()
        assertThat(catRow.string("name")).isEqualTo(catalog)
        assertThat(catRow.string("data_path")).isEqualTo(dataPath)
        assertThat(catRow.long("last_snapshot_id")).isGreaterThan(3L)
        assertThat(catRow.long("next_view_id")).isGreaterThan(1L)

        val nsRow =
            db.query(
                catalog,
                "SELECT name, dropped, contained_field, contained_value FROM hog_namespace " +
                    "WHERE catalog_id = 1 AND name = 'team_42'",
            ).singleRow()
        assertThat(nsRow.bool("dropped")).isFalse()
        assertThat(nsRow.string("contained_field")).isEqualTo("team_id")
        assertThat(nsRow.long("contained_value")).isEqualTo(42L)

        assertThat(count(db, catalog, "hog_partition_field")).isEqualTo(2L)
        assertThat(count(db, catalog, "hog_sort_field")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_table_layout")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_data_file")).isEqualTo(3L)
        assertThat(count(db, catalog, "hog_file_partition_value")).isEqualTo(6L)
        assertThat(count(db, catalog, "hog_delete_file")).isEqualTo(1L)

        val statsRow =
            db.query(
                catalog,
                "SELECT value_count, null_count, lower_bound, upper_bound FROM hog_file_column_stats " +
                    "WHERE catalog_id = 1 AND field_id = 1 ORDER BY data_file_id LIMIT 1",
            ).singleRow()
        assertThat(statsRow.long("value_count")).isEqualTo(10L)
        assertThat(statsRow.long("null_count")).isEqualTo(1L)
        assertThat(statsRow.bytesOrNull("lower_bound"))
            .isEqualTo(byteArrayOf(0x00, 0x01, 0x7F, 0x80.toByte(), 0xFF.toByte(), 0x10, 0x20, 0x30))
        assertThat(statsRow.bytesOrNull("upper_bound"))
            .isEqualTo(byteArrayOf(0x7F, 0x00, 0xAA.toByte(), 0xFE.toByte(), 0x01, 0x02, 0x03, 0x40))

        // Migrated receipt fingerprint decodes via bytesOrNull to the exact original SHA-256 digest.
        val receiptRow =
            db.query(
                catalog,
                "SELECT fingerprint, snapshot_id FROM hog_commit_receipt " +
                    "WHERE catalog_id = 1 AND idempotency_key = :key",
                mapOf("key" to seeded.idempotencyKey.toString()),
            ).singleRow()
        assertThat(receiptRow.bytesOrNull("fingerprint")).isEqualTo(seeded.expectedFingerprintDigest)
        assertThat(receiptRow.long("snapshot_id")).isEqualTo(seeded.commitSnapshotId)

        assertThat(count(db, catalog, "hog_view")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_consumer_offset")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_upload")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_table_creation")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_file_removal")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_maintenance_run")).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_compaction_claim")).isEqualTo(1L)

        val tStats =
            db.query(
                catalog,
                "SELECT record_count, file_size_bytes, next_row_id FROM hog_table_stats WHERE catalog_id = 1",
            ).singleRow()
        assertThat(tStats.long("record_count")).isEqualTo(30L)
        assertThat(tStats.long("file_size_bytes")).isEqualTo(3000L)
        assertThat(tStats.long("next_row_id")).isEqualTo(30L)

        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
    }

    @Test
    fun `interrupted migration resumes idempotently without duplicating rows`() {
        val catalog = "mig-resume-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)
        val expectedChanges =
            engine.client.query(tenant, "SELECT COUNT(*) FROM changes").firstRow()!![0].asLong()

        HogliteMigrations.ensureConvergedDdl(engine.client, tenant)
        engine.client.tx(
            tenant,
            "partial-sim-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "INSERT INTO hog_catalog(catalog_id, name, data_path, last_snapshot_id, schema_version, " +
                        "next_table_id, next_file_id, next_namespace_id, consumer_floor, earliest_snapshot_id, " +
                        "next_view_id, created_at, dropping) " +
                        "SELECT 1, name, data_path, next_snapshot - 1, schema_version, next_table_id, " +
                        "next_file_id, next_namespace_id, consumer_floor, earliest_snapshot_id, " +
                        "next_view_id, ${HogliteSchema.NOW_SQL}, dropping FROM meta WHERE id = 1",
                ),
                HogliteStatement(
                    "INSERT INTO hog_snapshot(" +
                        "catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message" +
                        ") SELECT 1, id, ts, schema_version, author, message FROM snapshots ORDER BY id LIMIT 2",
                ),
                HogliteStatement(
                    "INSERT INTO hog_snapshot_change(catalog_id, snapshot_id, kind, object_id) " +
                        "SELECT 1, snapshot_id, kind, object_id FROM changes ORDER BY snapshot_id LIMIT 1",
                ),
            ),
        )
        assertThat(HogliteMigrations.inspectState(engine.client, tenant)).isEqualTo(TenantSchemaState.Legacy)

        val outcome = HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 1)
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))

        val actualChanges =
            engine.client.query(tenant, "SELECT COUNT(*) FROM hog_snapshot_change WHERE catalog_id = 1")
                .firstRow()!![0].asLong()
        assertThat(actualChanges).isEqualTo(expectedChanges)
        val actualFiles =
            engine.client.query(tenant, "SELECT COUNT(*) FROM hog_data_file WHERE catalog_id = 1")
                .firstRow()!![0].asLong()
        assertThat(actualFiles).isEqualTo(3L)
    }

    @Test
    fun `in-place legacy offset advance and option patch between copy and finalization are detected and preserved`() {
        val catalog = "mig-inplace-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        val seeded = populateRichLegacyTenant(catalog, tenant, dataPath)
        val headSnap =
            engine.client.query(tenant, "SELECT next_snapshot - 1 FROM meta WHERE id = 1").firstRow()!![0].asLong()
        var attempts = 0

        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                beforeFinalize = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        // In-place writes that change neither row counts nor catalog snapshot counters.
                        engine.store.commitOffset(catalog, "consumer-1", seeded.tableUuid, headSnap)
                        engine.store.optionsBackend().patch(
                            catalog = catalog,
                            snapshotRetentionSeconds = PatchField.Set(7200L),
                            consumerFloor = false,
                            author = "alice",
                            message = "narrow retention",
                        )
                    }
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(attempts).isEqualTo(2)

        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val offsetSnap =
            db.query(
                catalog,
                "SELECT committed_snapshot FROM hog_consumer_offset " +
                    "WHERE catalog_id = 1 AND consumer_id = 'consumer-1'",
            ).singleRow().long(0)
        assertThat(offsetSnap).isEqualTo(headSnap)

        val opts =
            db.query(
                catalog,
                "SELECT snapshot_retention_seconds, consumer_floor FROM hog_catalog WHERE catalog_id = 1",
            ).singleRow()
        assertThat(opts.longOrNull("snapshot_retention_seconds")).isEqualTo(7200L)
        assertThat(opts.bool("consumer_floor")).isFalse()
    }

    @Test
    fun `legacy expiry deleting ended version rows and dropped views between copy and finalization prunes cleanly`() {
        val catalog = "mig-expiry-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)
        // Drop the view and alter table properties/columns/sort order so ended rows exist in legacy tables.
        engine.store.viewsBackend().drop(catalog, "team_42", "events_v", "alice", "drop view")
        engine.store.altersBackend().alterTable(
            catalog = catalog,
            namespace = "team_42",
            table = "events",
            ops =
                listOf(
                    AlterOp.SetProperties(mapOf("k" to "v2")),
                    AlterOp.SetColumnComment("id", "primary id"),
                    AlterOp.SetSortOrder(listOf(SortFieldDef(1L, SortDirection.DESC, NullOrder.NULLS_FIRST))),
                ),
            author = "alice",
            message = "evolve version rows",
        )

        var attempts = 0
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                beforeFinalize = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        // Simulate legacy expiry deleting ended version rows and dropped views after copy.
                        engine.client.tx(
                            tenant,
                            "sim-expiry-${UUID.randomUUID()}",
                            null,
                            listOf(
                                HogliteStatement("DELETE FROM table_versions WHERE end_snapshot IS NOT NULL"),
                                HogliteStatement("DELETE FROM columns WHERE end_snapshot IS NOT NULL"),
                                HogliteStatement("DELETE FROM sort_specs WHERE end_snapshot IS NOT NULL"),
                                HogliteStatement("DELETE FROM views WHERE dropped_snapshot IS NOT NULL"),
                            ),
                        )
                    }
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(attempts).isEqualTo(2)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        assertThat(count(db, catalog, "hog_view")).isEqualTo(0L)
        assertThat(
            db.query(
                catalog,
                "SELECT COUNT(*) FROM hog_table_version WHERE catalog_id = 1 AND end_snapshot IS NOT NULL",
            ).singleRow().long(0),
        ).isEqualTo(0L)
    }

    @Test
    fun `peer finalizing mid-copy causes second migrator to return ALREADY_CURRENT cleanly`() {
        val catalog = "mig-peer-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                afterCatalogCopy = { attempt ->
                    if (attempt == 1) {
                        // A peer replica completes migration and drops legacy tables while we are mid-copy.
                        val peerOutcome = HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 2)
                        assertThat(peerOutcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
                    }
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.ALREADY_CURRENT)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
    }

    @Test
    fun `concurrent legacy commit between copySnapshots and copyChanges retries cleanly without FK error`() {
        val catalog = "mig-snaprace-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)
        var attempts = 0
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                afterSnapshotsCopy = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        // A legacy commit creates a new snapshot + change row after copySnapshots already ran.
                        engine.store.viewsBackend().create(
                            catalog = catalog,
                            namespace = "team_42",
                            name = "late_view",
                            sql = "SELECT 1",
                            dialect = "trino",
                            author = "alice",
                            message = "late view commit",
                        )
                    }
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(attempts).isEqualTo(2)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        assertThat(
            db.query(
                catalog,
                "SELECT COUNT(*) FROM hog_view WHERE catalog_id = 1 AND name = 'late_view'",
            ).singleRow().long(0),
        ).isEqualTo(1L)
    }

    @Test
    fun `reused sort spec id after legacy expiry refreshes begin_snapshot and full sort fields`() {
        val catalog = "mig-sortreuse-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)
        // Evolve sort order once so spec_id=2 exists, then end spec_id=2 by clearing sort order.
        engine.store.altersBackend().alterTable(
            catalog = catalog,
            namespace = "team_42",
            table = "events",
            ops = listOf(AlterOp.SetSortOrder(listOf(SortFieldDef(2L, SortDirection.DESC, NullOrder.NULLS_FIRST)))),
            author = "alice",
            message = "sort v2",
        )
        engine.store.altersBackend().alterTable(
            catalog = catalog,
            namespace = "team_42",
            table = "events",
            ops = listOf(AlterOp.SetSortOrder(emptyList())),
            author = "alice",
            message = "clear sort",
        )

        var attempts = 0
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                beforeFinalize = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        // Simulate legacy expiry removing the highest ended sort spec (spec_id=2),
                        // then a new alter allocating MAX(spec_id)+1 = 2 with a different sort field.
                        engine.client.tx(
                            tenant,
                            "expire-sort-${UUID.randomUUID()}",
                            null,
                            listOf(
                                HogliteStatement(
                                    "DELETE FROM sort_specs WHERE spec_id = 2 AND end_snapshot IS NOT NULL",
                                ),
                            ),
                        )
                        engine.store.altersBackend().alterTable(
                            catalog = catalog,
                            namespace = "team_42",
                            table = "events",
                            ops =
                                listOf(
                                    AlterOp.SetSortOrder(
                                        listOf(SortFieldDef(3L, SortDirection.ASC, NullOrder.NULLS_LAST)),
                                    ),
                                ),
                            author = "alice",
                            message = "reuse sort id 2",
                        )
                    }
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(attempts).isEqualTo(2)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val fieldRow =
            db.query(
                catalog,
                "SELECT source_field_id, direction, null_order FROM hog_sort_field " +
                    "WHERE catalog_id = 1 AND sort_id = 2 ORDER BY key_index",
            ).singleRow()
        assertThat(fieldRow.long("source_field_id")).isEqualTo(3L)
        assertThat(fieldRow.string("direction")).isEqualTo("asc")
        assertThat(fieldRow.string("null_order")).isEqualTo("nulls_last")
    }

    @Test
    fun `resumed migration prunes stale expired view before copying recreated same-named view`() {
        val catalog = "mig-viewreuse-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)
        // Simulate an interrupted first migration that already copied catalog, namespaces, and the live view.
        HogliteMigrations.ensureConvergedDdl(engine.client, tenant)
        engine.client.tx(
            tenant,
            "partial-view-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "INSERT INTO hog_catalog(catalog_id, name, data_path, last_snapshot_id, schema_version, " +
                        "next_table_id, next_file_id, next_namespace_id, consumer_floor, earliest_snapshot_id, " +
                        "next_view_id, created_at, dropping) " +
                        "SELECT 1, name, data_path, next_snapshot - 1, schema_version, next_table_id, " +
                        "next_file_id, next_namespace_id, consumer_floor, earliest_snapshot_id, " +
                        "next_view_id, ${HogliteSchema.NOW_SQL}, dropping FROM meta WHERE id = 1",
                ),
                HogliteStatement(
                    "INSERT INTO hog_namespace(catalog_id, namespace_id, name, dropped, created_at) " +
                        "SELECT 1, id, name, CASE WHEN dropped_snapshot IS NOT NULL THEN 1 ELSE 0 END, " +
                        "${HogliteSchema.NOW_SQL} FROM namespaces",
                ),
                HogliteStatement(
                    "INSERT INTO hog_view(catalog_id, view_id, view_uuid, namespace_id, name, dialect, sql, " +
                        "begin_snapshot, end_snapshot) " +
                        "SELECT 1, id, view_uuid, namespace_id, name, dialect, sql_text, " +
                        "created_snapshot, dropped_snapshot FROM views",
                ),
            ),
        )

        // Legacy drops & expires the old view and creates a brand-new live view with the exact same name.
        engine.store.viewsBackend().drop(catalog, "team_42", "events_v", "alice", "drop old view")
        engine.client.tx(
            tenant,
            "expire-view-${UUID.randomUUID()}",
            null,
            listOf(HogliteStatement("DELETE FROM views WHERE dropped_snapshot IS NOT NULL")),
        )
        engine.store.viewsBackend().create(
            catalog = catalog,
            namespace = "team_42",
            name = "events_v",
            sql = "SELECT id FROM events",
            dialect = "trino",
            author = "alice",
            message = "recreate view",
        )

        // Resuming must prune the stale hog_view row on attempt 1 before copying the new live view.
        val outcome = HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 2)
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val row =
            db.query(
                catalog,
                "SELECT sql FROM hog_view WHERE catalog_id = 1 AND name = 'events_v' AND end_snapshot IS NULL",
            ).singleRow()
        assertThat(row.string("sql")).isEqualTo("SELECT id FROM events")
    }

    @Test
    fun `deletion vector superseded between copy pages reconciles predecessor cleanly`() {
        val catalog = "mig-dvpage-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)
        val firstFileId =
            engine.client.query(tenant, "SELECT MIN(id) FROM files").firstRow()!![0].asLong()

        var superseded = false
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 1,
                afterDvPage = { attempt, page ->
                    if (attempt == 1 && page == 1 && !superseded) {
                        superseded = true
                        val head =
                            engine.client.query(tenant, "SELECT next_snapshot - 1 FROM meta WHERE id = 1")
                                .firstRow()!![0].asLong()
                        // Supersede the first DV after page 1 already copied it as live.
                        engine.store.commit(
                            catalog = catalog,
                            request =
                                CommitRequest(
                                    readSnapshot = head,
                                    deletes =
                                        listOf(
                                            TableDeletes(
                                                namespace = "team_42",
                                                table = "events",
                                                files =
                                                    listOf(
                                                        DeleteFileRegistration(
                                                            dataFileId = firstFileId,
                                                            path =
                                                                "$dataPath/data/team_42/events/team_id=42/dv2.puffin",
                                                            deleteCount = 4L,
                                                            fileSizeBytes = 96L,
                                                        ),
                                                    ),
                                            ),
                                        ),
                                    author = "alice",
                                    message = "supersede dv",
                                ),
                        )
                    }
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(superseded).isTrue()
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val liveDv =
            db.query(
                catalog,
                "SELECT path, delete_count FROM hog_delete_file " +
                    "WHERE catalog_id = 1 AND data_file_id = :fid AND end_snapshot IS NULL",
                mapOf("fid" to firstFileId),
            ).singleRow()
        assertThat(liveDv.string("path")).endsWith("/dv2.puffin")
        assertThat(liveDv.long("delete_count")).isEqualTo(4L)
    }

    @Test
    fun `paused migrator with pre-promotion INT bounds cannot overwrite widened LONG bounds`() {
        val catalog = "mig-promote-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.store.createCatalog(catalog, dataPath, "alice", "create")
        engine.store.createNamespace(catalog, "ns", "alice", "ns")
        engine.store.createTable(
            catalog = catalog,
            namespace = "ns",
            name = "metrics",
            columns = listOf(ColumnDef("counter", ColType.INT, nullable = false)),
            author = "alice",
            message = "create int table",
        )
        val intLow = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(10).array()
        val intHigh = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(99).array()
        engine.store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "ns",
                                table = "metrics",
                                files =
                                    listOf(
                                        FileRegistration(
                                            path = "$dataPath/data/ns/metrics/f1.parquet",
                                            recordCount = 5L,
                                            fileSizeBytes = 500L,
                                            columnStats =
                                                listOf(
                                                    ColumnStats(
                                                        fieldId = 1L,
                                                        valueCount = 5L,
                                                        nullCount = 0L,
                                                        nanCount = null,
                                                        sizeBytes = 64L,
                                                        lowerBound = intLow,
                                                        upperBound = intHigh,
                                                    ),
                                                ),
                                        ),
                                    ),
                            ),
                        ),
                    author = "alice",
                    message = "append int stats",
                ),
        )

        var attempts = 0
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                beforeFileStatsWrite = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        // While migrator A holds buffered 4-byte INT bounds (and before cutover),
                        // legacy promotes counter INT -> LONG and migrator B writes the widened
                        // 8-byte LONG bounds into hog_file_column_stats. Migrator A's stale stats
                        // write must be rejected by the schema_version guard instead of overwriting them.
                        engine.store.altersBackend().alterTable(
                            catalog = catalog,
                            namespace = "ns",
                            table = "metrics",
                            ops = listOf(AlterOp.PromoteColumn("counter", ColType.LONG)),
                            author = "alice",
                            message = "promote int to long",
                        )
                        HogliteMigrations.copyFilesAndNormalizedChildren(
                            client = engine.client,
                            tenant = tenant,
                            legacyTables = setOf("files"),
                            colsByTable =
                                mapOf(
                                    "files" to setOf("missing_field_ids", "prefix_quarantined", "split_offsets_json"),
                                ),
                            pageSize = 2,
                        )
                    }
                },
            )

        assertThat(attempts).isEqualTo(2)
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        val expectedLongLow = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(10L).array()
        val expectedLongHigh = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(99L).array()
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val migratedBounds =
            db.query(
                catalog,
                "SELECT lower_bound, upper_bound FROM hog_file_column_stats WHERE catalog_id = 1 AND field_id = 1",
            ).singleRow()
        assertThat(migratedBounds.bytesOrNull("lower_bound")).isEqualTo(expectedLongLow)
        assertThat(migratedBounds.bytesOrNull("upper_bound")).isEqualTo(expectedLongHigh)
    }

    @Test
    fun `paused migrator with buffered live file cannot overwrite verified ended file before cutover`() {
        val catalog = "mig-epoch-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.store.createCatalog(catalog, dataPath, "alice", "create")
        engine.store.createNamespace(catalog, "ns", "alice", "ns")
        val table =
            engine.store.createOrReplaceTable(
                catalog = catalog,
                namespace = "ns",
                name = "t",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                comment = null,
                author = "alice",
                message = "create t",
            )
        engine.store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "ns",
                                table = "t",
                                files =
                                    listOf(
                                        FileRegistration(
                                            path = "$dataPath/data/ns/t/f1.parquet",
                                            recordCount = 5L,
                                            fileSizeBytes = 500L,
                                        ),
                                    ),
                            ),
                        ),
                    author = "alice",
                    message = "append f1",
                ),
        )
        val file1Id =
            engine.client.query(tenant, "SELECT id FROM files WHERE path LIKE '%f1.parquet'")
                .firstRow()!![0].asLong()

        val aHoldingLiveFile = CountDownLatch(1)
        val releaseA = CountDownLatch(1)
        val aOutcome = AtomicReference<MigrationOutcome?>()
        val aError = AtomicReference<Throwable?>()
        var bMaxAttempt = 0

        val migratorAThread =
            Thread {
                try {
                    aOutcome.set(
                        HogliteMigrations.migrateLegacyToV1(
                            client = engine.client,
                            tenant = tenant,
                            pageSize = 1,
                            leaseTtlSeconds = 30L,
                            leaseWaitTimeoutMs = 30_000L,
                            beforeFileWrite = { attempt ->
                                if (attempt == 1) {
                                    // Migrator A has read f1 with end_snapshot = NULL at epoch 1 and
                                    // pauses before executing its buffered mig-v1-files batch.
                                    aHoldingLiveFile.countDown()
                                    assertThat(releaseA.await(30, TimeUnit.SECONDS)).isTrue()
                                }
                            },
                        ),
                    )
                } catch (t: Throwable) {
                    aError.set(t)
                    aHoldingLiveFile.countDown()
                }
            }
        migratorAThread.start()

        val legacyEndSnap: Long
        val bOutcome: MigrationOutcome
        try {
            assertThat(aHoldingLiveFile.await(30, TimeUnit.SECONDS)).isTrue()
            assertThat(aError.get()).isNull()

            // Legacy truncates the table (ending f1) and appends replacement f2 while Migrator A
            // is stalled holding buffered live f1, and Migrator A's lease expires.
            legacyEndSnap =
                engine.store.truncateTable(catalog, "ns", "t", table.tableUuid, "alice", "truncate t").snapshotId
            engine.store.commit(
                catalog = catalog,
                request =
                    CommitRequest(
                        appends =
                            listOf(
                                TableAppend(
                                    namespace = "ns",
                                    table = "t",
                                    files =
                                        listOf(
                                            FileRegistration(
                                                path = "$dataPath/data/ns/t/f2.parquet",
                                                recordCount = 5L,
                                                fileSizeBytes = 500L,
                                            ),
                                        ),
                                ),
                            ),
                        author = "alice",
                        message = "append f2",
                    ),
            )
            // Expire Migrator A's lease so Migrator B can legally take over epoch 2.
            engine.client.tx(
                tenant,
                "expire-lease-${UUID.randomUUID()}",
                null,
                listOf(
                    HogliteStatement(
                        "UPDATE hog_migration_epoch SET lease_expires_at = '2000-01-01T00:00:00.000Z' WHERE id = 1",
                    ),
                ),
            )

            // Migrator B claims epoch 2, copies ended f1 + live f2, verifies them, and right before
            // cutover releases Migrator A so A submits its buffered epoch-1 live-file upsert.
            bOutcome =
                HogliteMigrations.migrateLegacyToV1(
                    client = engine.client,
                    tenant = tenant,
                    pageSize = 1,
                    leaseTtlSeconds = 30L,
                    leaseWaitTimeoutMs = 30_000L,
                    reclaimLegacy = true,
                    afterVerify = { attempt ->
                        bMaxAttempt = attempt
                        if (attempt == 1) {
                            releaseA.countDown()
                            // Give Migrator A a brief window to fire its buffered epoch-1 tx before B finalizes:
                            // the epoch fence rejects A's stale write, and B's live lease prevents A from
                            // stealing epoch 3 so B finishes cleanly on attempt 1.
                            Thread.sleep(200)
                            val f1End =
                                engine.client.query(
                                    tenant,
                                    "SELECT end_snapshot FROM hog_data_file WHERE catalog_id = 1 AND data_file_id = ?",
                                    listOf(file1Id),
                                ).firstRow()!![0].asLongOrNull()
                            assertThat(f1End).isEqualTo(legacyEndSnap)
                            val currentEpoch =
                                engine.client.query(tenant, "SELECT epoch FROM hog_migration_epoch WHERE id = 1")
                                    .firstRow()!![0].asLong()
                            assertThat(currentEpoch).isEqualTo(2L)
                        }
                    },
                )
        } finally {
            releaseA.countDown()
            migratorAThread.join(30_000)
        }

        assertThat(aError.get()).isNull()
        assertThat(bMaxAttempt).isEqualTo(1)
        assertThat(bOutcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(aOutcome.get()).isEqualTo(MigrationOutcome.ALREADY_CURRENT)

        // Verify final converged state preserved f1's end_snapshot and dropped temporary tables.
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val f1Row =
            db.query(
                catalog,
                "SELECT end_snapshot FROM hog_data_file WHERE catalog_id = 1 AND data_file_id = :id",
                mapOf("id" to file1Id),
            ).singleRow()
        assertThat(f1Row.longOrNull("end_snapshot")).isEqualTo(legacyEndSnap)
        val livePaths =
            db.query(
                catalog,
                "SELECT path FROM hog_data_file WHERE catalog_id = 1 AND end_snapshot IS NULL",
            ).rows.map { it.string("path") }
        assertThat(livePaths).containsExactly("$dataPath/data/ns/t/f2.parquet")
        val tempTables =
            engine.client.query(
                tenant,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'hog_migration_epoch'",
            ).firstRow()!![0].asLong()
        assertThat(tempTables).isZero()
    }

    @Test
    fun `same-count hydrator swap is reconciled and older-replica writes after verify are fenced`() {
        val catalog = "mig-swap-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.store.createCatalog(catalog, dataPath, "alice", "create")
        engine.store.createNamespace(catalog, "ns", "alice", "ns")
        engine.store.createOrReplaceTable(
            catalog = catalog,
            namespace = "ns",
            name = "t",
            columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
            comment = null,
            author = "alice",
            message = "create t",
        )
        engine.store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "ns",
                                table = "t",
                                files =
                                    listOf(
                                        FileRegistration(
                                            path = "$dataPath/data/ns/t/fA.parquet",
                                            recordCount = 5L,
                                            fileSizeBytes = 500L,
                                        ),
                                        FileRegistration(
                                            path = "$dataPath/data/ns/t/fB.parquet",
                                            recordCount = 5L,
                                            fileSizeBytes = 500L,
                                        ),
                                    ),
                            ),
                        ),
                    author = "alice",
                    message = "append fA and fB",
                ),
        )
        val fileAId =
            engine.client.query(tenant, "SELECT id FROM files WHERE path LIKE '%fA.parquet'")
                .firstRow()!![0].asLong()
        val fileBId =
            engine.client.query(tenant, "SELECT id FROM files WHERE path LIKE '%fB.parquet'")
                .firstRow()!![0].asLong()
        // Initial states: fA = failed, fB = pending (1 failed, 1 pending).
        engine.client.tx(
            tenant,
            "seed-failed-${UUID.randomUUID()}",
            null,
            listOf(HogliteStatement("UPDATE files SET stats_state = 'failed' WHERE id = ?", listOf(fileAId))),
        )

        var attempts = 0
        var olderHydratorRefused = false
        var olderCommitRefused = false
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 1,
                beforeFinalize = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        // Simulate an older legacy hydrator swapping states (fA: failed -> pending,
                        // fB: pending -> failed) before the write freeze, leaving counts and ID bounds
                        // identical and without updating maintenance_runs.
                        engine.client.tx(
                            tenant,
                            "older-hydrator-swap-${UUID.randomUUID()}",
                            null,
                            listOf(
                                HogliteStatement(
                                    HogliteCatalogStore.NAME_GUARD_SQL,
                                    listOf(catalog),
                                    expectScalarInt = 1L,
                                ),
                                HogliteStatement(HogliteCatalogStore.DROP_FENCE_SQL, expectScalarInt = 1L),
                                HogliteStatement(
                                    "UPDATE files SET stats_state = 'pending' WHERE id = ?",
                                    listOf(fileAId),
                                ),
                                HogliteStatement(
                                    "UPDATE files SET stats_state = 'failed' WHERE id = ?",
                                    listOf(fileBId),
                                ),
                            ),
                        )
                    }
                },
                afterVerify = { attempt ->
                    if (attempt == 2) {
                        // Once frozen (meta.dropping = 2), any legacy replica attempting to mutate
                        // files (hydrator or commit) is refused at the database level by
                        // HogliteCatalogStore.DROP_FENCE_SQL before cutover; this store answers 503.
                        assertThatThrownBy {
                            engine.store.hydratorMaintenance.rehydrateFailed(catalog, null, null)
                        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                            .hasMessageContaining("being migrated")
                        olderHydratorRefused = true

                        assertThatThrownBy {
                            engine.store.commit(
                                catalog = catalog,
                                request =
                                    CommitRequest(
                                        appends =
                                            listOf(
                                                TableAppend(
                                                    namespace = "ns",
                                                    table = "t",
                                                    files =
                                                        listOf(
                                                            FileRegistration(
                                                                path = "$dataPath/data/ns/t/fC.parquet",
                                                                recordCount = 1L,
                                                                fileSizeBytes = 100L,
                                                            ),
                                                        ),
                                                ),
                                            ),
                                        author = "alice",
                                        message = "late commit",
                                    ),
                            )
                        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                            .hasMessageContaining("being migrated")
                        olderCommitRefused = true
                    }
                },
            )

        assertThat(attempts).isEqualTo(2)
        assertThat(olderHydratorRefused).isTrue()
        assertThat(olderCommitRefused).isTrue()
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val states =
            db.query(
                catalog,
                "SELECT data_file_id, stats_state FROM hog_data_file WHERE catalog_id = 1 ORDER BY data_file_id",
            ).rows.associate { it.long("data_file_id") to it.string("stats_state") }
        assertThat(states).containsEntry(fileAId, "pending").containsEntry(fileBId, "failed")
        val convergedDropping =
            db.query(catalog, "SELECT dropping FROM hog_catalog WHERE catalog_id = 1").singleRow().long("dropping")
        assertThat(convergedDropping).isZero()
    }

    @Test
    fun `aborted migration unfreezes legacy write fence so writes resume cleanly`() {
        val catalog = "mig-unfreeze-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.store.createCatalog(catalog, dataPath, "alice", "create")
        engine.store.createNamespace(catalog, "ns", "alice", "ns")

        assertThatThrownBy {
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                afterVerify = {
                    // Confirm the freeze is active during verification, then abort before cutover.
                    val frozen =
                        engine.client.query(tenant, "SELECT dropping FROM meta WHERE id = 1")
                            .firstRow()!![0].asLong()
                    assertThat(frozen).isEqualTo(2L)
                    throw IllegalStateException("simulated crash after verify")
                },
            )
        }.isInstanceOf(IllegalStateException::class.java)

        // Finally must have restored meta.dropping = 0 so legacy writes immediately work again.
        val droppingAfterAbort =
            engine.client.query(tenant, "SELECT dropping FROM meta WHERE id = 1").firstRow()!![0].asLong()
        assertThat(droppingAfterAbort).isZero()
        engine.store.createNamespace(catalog, "ns2", "alice", "after abort")
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
    }

    @Test
    fun `rerun after a crashed migrator lifts its stale freeze before the online copy`() {
        val (catalog, tenant, _) = seedLegacyWithFiles("mig-crash", files = 12)

        // A hard crash (SIGKILL / OOM) right after the freeze: DDL, a live lease and
        // meta.dropping = 2 are committed, and the migrator's finally never runs.
        HogliteMigrations.ensureConvergedDdl(engine.client, tenant)
        engine.client.tx(
            tenant,
            "sim-crash-freeze-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "UPDATE hog_migration_epoch SET epoch = 1, owner_id = 'crashed-replica', " +
                        "lease_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+60 seconds') WHERE id = 1",
                ),
                HogliteStatement("UPDATE meta SET dropping = 2 WHERE id = 1"),
            ),
        )
        // Frozen: a legacy write is refused, as retryable, not as a drop's 404.
        assertThatThrownBy {
            engine.store.createNamespace(catalog, "ns_blocked", "alice", "blocked")
        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("being migrated")

        // While the dead owner's lease is live, a rerun waits for it and lifts nothing.
        assertThatThrownBy {
            HogliteMigrations.migrateLegacyToV1(engine.client, tenant, leaseWaitTimeoutMs = 300)
        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThat(dropping(tenant)).isEqualTo(2L)

        // Once the lease expires, the rerun owns it: the freeze is lifted before the bulk copy,
        // so every attempt-1 file write runs with legacy writers admitted (dropping = 0).
        engine.client.tx(
            tenant,
            "expire-crashed-lease-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "UPDATE hog_migration_epoch SET lease_expires_at = '2000-01-01T00:00:00.000Z' WHERE id = 1",
                ),
            ),
        )
        val droppingAtFileWrites = mutableListOf<Long>()
        var writeDuringCopy: Throwable? = null
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                engine.client,
                tenant,
                pageSize = 3,
                beforeFileWrite = { attempt ->
                    if (attempt == 1) droppingAtFileWrites += dropping(tenant)!!
                },
                afterCatalogCopy = { attempt ->
                    if (attempt == 1) {
                        writeDuringCopy =
                            runCatching { engine.store.createNamespace(catalog, "ns_during_copy", "bob", "w") }
                                .exceptionOrNull()
                    }
                },
            )
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(droppingAtFileWrites).isNotEmpty().containsOnly(0L)
        assertThat(writeDuringCopy).isNull()
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val namespaces =
            db.query(catalog, "SELECT name FROM hog_namespace WHERE catalog_id = 1 ORDER BY name")
                .rows.map { it.string("name") }
        assertThat(namespaces).containsExactly("ns", "ns_during_copy")
        assertThat(count(db, catalog, "hog_data_file")).isEqualTo(12L)

        // A real drop's fence (meta.dropping = 1) is never lifted: the rerun refuses as the drop's 404.
        val dropCat = "mig-realdrop-${UUID.randomUUID().toString().take(8)}"
        val dropTenant = HogliteConformanceEngine.TENANTS.tenantFor(dropCat)
        engine.store.createCatalog(dropCat, "s3://${HogliteConformanceEngine.DATA_BUCKET}/$dropCat", "alice", "c")
        HogliteMigrations.ensureConvergedDdl(engine.client, dropTenant)
        engine.client.tx(
            dropTenant,
            "sim-real-drop-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "UPDATE hog_migration_epoch SET epoch = 1, owner_id = 'old', " +
                        "lease_expires_at = '2000-01-01T00:00:00.000Z' WHERE id = 1",
                ),
                HogliteStatement("UPDATE meta SET dropping = 1 WHERE id = 1"),
            ),
        )
        assertThatThrownBy { HogliteMigrations.migrateLegacyToV1(engine.client, dropTenant) }
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("being dropped")
        assertThat(dropping(dropTenant)).isEqualTo(1L)
    }

    @Test
    fun `legacy createCatalog replay after cutover or fresh bootstrap is refused by meta fence`() {
        // Case 1: legacy tenant migrated to v1.
        val migCat = "mig-create-replay-${UUID.randomUUID().toString().take(8)}"
        val migTenant = HogliteConformanceEngine.TENANTS.tenantFor(migCat)
        val migDataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$migCat"
        populateRichLegacyTenant(migCat, migTenant, migDataPath)
        assertThat(HogliteMigrations.ensureMigrated(engine.client, migTenant, pageSize = 2))
            .isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)

        assertThatThrownBy {
            engine.store.createCatalog(migCat, migDataPath, "alice", "legacy replay")
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)
        // Confirm no legacy data tables were recreated and converged history is untouched.
        val recreatedTables =
            engine.client.query(
                migTenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('files', 'snapshots')",
            ).rows
        assertThat(recreatedTables).isEmpty()
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        assertThat(count(db, migCat, "hog_data_file")).isEqualTo(3L)

        // Case 2: freshly bootstrapped v1 tenant.
        val freshCat = "mig-fresh-replay-${UUID.randomUUID().toString().take(8)}"
        val freshTenant = HogliteConformanceEngine.TENANTS.tenantFor(freshCat)
        val freshDataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$freshCat"
        engine.client.createTenant(freshTenant, freshDataPath)
        val (bootTx, _) = HogliteMigrations.bootstrapTx(freshCat, freshDataPath, "alice", "bootstrap")
        engine.client.tx(freshTenant, "boot-${UUID.randomUUID()}", null, bootTx.statements())

        assertThatThrownBy {
            engine.store.createCatalog(freshCat, freshDataPath, "alice", "legacy replay on fresh")
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)
        assertThat(HogliteMigrations.inspectState(engine.client, freshTenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
    }

    @Test
    fun `post-cutover legacy reclamation resumes cleanly after interruption`() {
        val catalog = "mig-reclaim-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"
        populateRichLegacyTenant(catalog, tenant, dataPath)

        // Simulate crash right after atomic v1 cutover before post-cutover reclamation runs.
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                reclaimLegacy = false,
            )
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
        // Cutover renamed every legacy data table out of legacy code's reach; none is left under its name.
        val beforeResume =
            engine.client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' " +
                    "AND name IN ('files', '${HogliteMigrations.reclaimName("files")}', 'hog_migration_epoch')",
            ).rows.map { it[0].asString() }
        assertThat(beforeResume)
            .containsExactlyInAnyOrder(HogliteMigrations.reclaimName("files"), "hog_migration_epoch")

        // Reclaim is an explicit step: a plain ensureMigrated on a v1 tenant leaves the renamed
        // legacy tables in place (a cutover stays undoable until reclaim runs).
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 1))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
        assertThat(
            engine.client.query(
                tenant,
                "SELECT COUNT(*) FROM ${HogliteMigrations.reclaimName("files")}",
            ).firstRow()!![0].asLong(),
        ).isEqualTo(3L)

        // Asked for, ensureMigrated completes post-cutover reclamation in bounded batches.
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 1, reclaimLegacy = true))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
        val afterResume =
            engine.client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND (name IN (" +
                    (HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER + "hog_migration_epoch")
                        .joinToString(",") { "'$it'" } + ") OR name LIKE '${HogliteMigrations.RECLAIM_PREFIX}%')",
            ).rows
        assertThat(afterResume).isEmpty()
        assertThat(
            engine.client.query(tenant, "SELECT COUNT(*) FROM meta").firstRow()!![0].asLong(),
        ).isZero()
    }

    @Test
    fun `cutover whose answer is lost resolves by re-reading the tenant and fences legacy callers`() {
        val catalog = "mig-ambig-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.store.createCatalog(catalog, dataPath, "alice", "create")

        // CommitOutcomeUnknown right after the cutover transaction committed: the migration reads
        // the tenant, finds v1 recorded under its own epoch, and reports its own cutover.
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                reclaimLegacy = false,
                afterFinalizeBeforeMark = {
                    throw HoglakeException.CommitOutcomeUnknown(
                        txid = "mig-v1-finalize-lost",
                        detail = "simulated lost cutover response",
                    )
                },
            )
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)

        // Cutover is durable at v1, meta has 0 rows, and legacy create/write/read/drop are all refused
        // before post-cutover reclamation runs (on an empty catalog that would otherwise pass the drop's
        // emptiness checks). Every refusal but the create's is a retryable 503, not a 404.
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
        assertThat(
            engine.client.query(tenant, "SELECT COUNT(*) FROM meta").firstRow()!![0].asLong(),
        ).isZero()
        assertThatThrownBy {
            engine.store.createCatalog(catalog, dataPath, "alice", "replay")
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)
        assertThatThrownBy {
            engine.store.createNamespace(catalog, "ns_late", "alice", "late write")
        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("was migrated")
        assertThatThrownBy {
            engine.store.dropCatalog(catalog, "alice", "stale legacy drop")
        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("was migrated")
        assertThatThrownBy {
            engine.store.listSnapshots(catalog, 0L, 10, null)
        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("was migrated")

        // Converged catalog remains 100% intact and ensureMigrated finishes post-cutover reclamation cleanly.
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 2, reclaimLegacy = true))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val catRow = db.query(catalog, "SELECT name, dropping FROM hog_catalog WHERE catalog_id = 1").singleRow()
        assertThat(catRow.string("name")).isEqualTo(catalog)
        assertThat(catRow.long("dropping")).isZero()
    }

    @Test
    fun `cutover whose answer the transport loses is reported as the migration's own`() {
        val (catalog, tenant, _) = seedLegacyWithFiles("mig-lostack")
        val outcome =
            LossyProxy(engine.url(), "mig-v1-finalize-", forward = true).use { proxy ->
                HogliteClient(standardUrl = proxy.url, sleeper = {}).use { lossy ->
                    HogliteMigrations.migrateLegacyToV1(lossy, tenant, pageSize = 50, reclaimLegacy = false)
                }.also { assertThat(proxy.swallowed).isPositive() }
            }
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
        // The finally's unfreeze did not run on a cut-over tenant: no meta row came back.
        assertThat(dropping(tenant)).isNull()
        assertThatThrownBy { engine.store.createNamespace(catalog, "after_cutover", "bob", "write") }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
    }

    /**
     * Pins the "not applied" arm of the unknown-outcome resolution: the cutover never
     * reaches the engine, the re-read finds no v1, so the migration rethrows its 503
     * and the epoch-guarded unfreeze in `finally` gives legacy writers the tenant back.
     */
    @Test
    fun `cutover that never reached the engine rethrows 503 and the finally unfreezes legacy writes`() {
        val (catalog, tenant, _) = seedLegacyWithFiles("mig-noack")
        val failure =
            LossyProxy(engine.url(), "mig-v1-finalize-", forward = false).use { proxy ->
                HogliteClient(standardUrl = proxy.url, sleeper = {}).use { lossy ->
                    runCatching { HogliteMigrations.migrateLegacyToV1(lossy, tenant, pageSize = 50) }
                        .exceptionOrNull()
                }
            }
        assertThat(failure).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant)).isEqualTo(TenantSchemaState.Legacy)
        assertThat(dropping(tenant)).isZero()
        engine.store.createNamespace(catalog, "after_failed_cutover", "bob", "write")
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
    }

    @Test
    fun `frozen catch-up copies only delta files added during Phase 1 without rewriting unchanged files`() {
        val catalog = "mig-delta-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.store.createCatalog(catalog, dataPath, "alice", "create")
        engine.store.createNamespace(catalog, "ns", "alice", "ns")
        engine.store.createOrReplaceTable(
            catalog = catalog,
            namespace = "ns",
            name = "t",
            columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
            comment = null,
            author = "alice",
            message = "create t",
        )
        engine.store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "ns",
                                table = "t",
                                files =
                                    (1..5).map { idx ->
                                        FileRegistration(
                                            path = "$dataPath/data/ns/t/f$idx.parquet",
                                            recordCount = 5L,
                                            fileSizeBytes = 500L,
                                        )
                                    },
                            ),
                        ),
                    author = "alice",
                    message = "append f1..f5",
                ),
        )
        val initialFileIds =
            engine.client.query(tenant, "SELECT id FROM files ORDER BY id").rows.map { it[0].asLong() }
        assertThat(initialFileIds).hasSize(5)

        val upsertsByAttempt = mutableMapOf<Int, MutableList<Long>>()
        var newFileId = -1L
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                beforeFinalize = { attempt ->
                    if (attempt == 1) {
                        // A regular commit lands during Phase 1 online copy adding f6.
                        engine.store.commit(
                            catalog = catalog,
                            request =
                                CommitRequest(
                                    appends =
                                        listOf(
                                            TableAppend(
                                                namespace = "ns",
                                                table = "t",
                                                files =
                                                    listOf(
                                                        FileRegistration(
                                                            path = "$dataPath/data/ns/t/f6.parquet",
                                                            recordCount = 5L,
                                                            fileSizeBytes = 500L,
                                                        ),
                                                    ),
                                            ),
                                        ),
                                    author = "alice",
                                    message = "append f6 during Phase 1",
                                ),
                        )
                        newFileId =
                            engine.client.query(tenant, "SELECT id FROM files WHERE path LIKE '%f6.parquet'")
                                .firstRow()!![0].asLong()
                    }
                },
                onFileUpserted = { attempt, fileId ->
                    upsertsByAttempt.getOrPut(attempt) { mutableListOf() } += fileId
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(upsertsByAttempt[1]).containsExactlyElementsOf(initialFileIds)
        // Frozen catch-up (attempt 2) must upsert ONLY the newly added file f6, never rewriting f1..f5.
        assertThat(upsertsByAttempt[2]).containsExactly(newFileId)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        assertThat(count(db, catalog, "hog_data_file")).isEqualTo(6L)
    }

    @Test
    fun `concurrent peer waits for active migration lease without stealing epoch`() {
        val catalog = "mig-lease-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        populateRichLegacyTenant(catalog, tenant, dataPath)

        val ownerHoldingLease = CountDownLatch(1)
        val peerStarted = CountDownLatch(1)
        val peerOutcome = AtomicReference<MigrationOutcome?>()
        val peerError = AtomicReference<Throwable?>()
        var ownerAttempts = 0

        val peerThread =
            Thread {
                try {
                    assertThat(ownerHoldingLease.await(30, TimeUnit.SECONDS)).isTrue()
                    peerStarted.countDown()
                    peerOutcome.set(
                        HogliteMigrations.migrateLegacyToV1(
                            client = engine.client,
                            tenant = tenant,
                            pageSize = 2,
                            leaseTtlSeconds = 30L,
                            leaseWaitTimeoutMs = 30_000L,
                        ),
                    )
                } catch (t: Throwable) {
                    peerError.set(t)
                    peerStarted.countDown()
                }
            }
        peerThread.start()

        val ownerOutcome =
            try {
                HogliteMigrations.migrateLegacyToV1(
                    client = engine.client,
                    tenant = tenant,
                    pageSize = 2,
                    leaseTtlSeconds = 30L,
                    leaseWaitTimeoutMs = 30_000L,
                    afterSnapshotsCopy = { attempt ->
                        ownerAttempts = attempt
                        if (attempt == 1) {
                            ownerHoldingLease.countDown()
                            assertThat(peerStarted.await(30, TimeUnit.SECONDS)).isTrue()
                            // Give the peer time to hit claimMigrationLease while our lease is active;
                            // it must wait rather than incrementing epoch.
                            Thread.sleep(250)
                            val epoch =
                                engine.client.query(tenant, "SELECT epoch FROM hog_migration_epoch WHERE id = 1")
                                    .firstRow()!![0].asLong()
                            assertThat(epoch).isEqualTo(1L)
                        }
                    },
                )
            } finally {
                ownerHoldingLease.countDown()
                peerThread.join(30_000)
            }

        assertThat(peerError.get()).isNull()
        assertThat(ownerAttempts).isEqualTo(1)
        assertThat(ownerOutcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(peerOutcome.get()).isEqualTo(MigrationOutcome.ALREADY_CURRENT)
    }

    @Test
    fun `peer arriving during long verification waits while lease is renewed`() {
        val catalog = "mig-vrenew-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.store.createCatalog(catalog, dataPath, "alice", "create")
        engine.store.createNamespace(catalog, "ns", "alice", "ns")
        engine.store.createOrReplaceTable(
            catalog = catalog,
            namespace = "ns",
            name = "t",
            columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
            comment = null,
            author = "alice",
            message = "create t",
        )
        engine.store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "ns",
                                table = "t",
                                files =
                                    (1..3).map { idx ->
                                        FileRegistration(
                                            path = "$dataPath/data/ns/t/f$idx.parquet",
                                            recordCount = 5L,
                                            fileSizeBytes = 500L,
                                        )
                                    },
                            ),
                        ),
                    author = "alice",
                    message = "append 3 files",
                ),
        )

        val ownerEnteredVerify = CountDownLatch(1)
        val peerOutcome = AtomicReference<MigrationOutcome?>()
        val peerError = AtomicReference<Throwable?>()
        var ownerAttempts = 0
        var verifyPages = 0

        val peerThread =
            Thread {
                try {
                    assertThat(ownerEnteredVerify.await(30, TimeUnit.SECONDS)).isTrue()
                    peerOutcome.set(
                        HogliteMigrations.migrateLegacyToV1(
                            client = engine.client,
                            tenant = tenant,
                            pageSize = 1,
                            leaseTtlSeconds = 1L,
                            leaseWaitTimeoutMs = 30_000L,
                        ),
                    )
                } catch (t: Throwable) {
                    peerError.set(t)
                }
            }
        peerThread.start()

        val ownerOutcome =
            try {
                HogliteMigrations.migrateLegacyToV1(
                    client = engine.client,
                    tenant = tenant,
                    pageSize = 1,
                    leaseTtlSeconds = 1L,
                    leaseWaitTimeoutMs = 30_000L,
                    onVerifyPage = { attempt ->
                        ownerAttempts = attempt
                        verifyPages++
                        if (verifyPages == 1) {
                            ownerEnteredVerify.countDown()
                        }
                        // Spread verification past the 1s lease TTL (6 verify pages * 300ms = ~1.8s)
                        // so maybeRenewLease must keep extending the lease while the peer waits.
                        Thread.sleep(300)
                    },
                )
            } finally {
                ownerEnteredVerify.countDown()
                peerThread.join(30_000)
            }

        assertThat(peerError.get()).isNull()
        assertThat(verifyPages).isGreaterThanOrEqualTo(6)
        assertThat(ownerAttempts).isEqualTo(1)
        assertThat(ownerOutcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(peerOutcome.get()).isEqualTo(MigrationOutcome.ALREADY_CURRENT)
    }

    @Test
    fun `HogliteMetadataDb refuses a legacy or mid-migration tenant in the same snapshot as its statements`() {
        val (catalog, tenant, _) = seedLegacyWithFiles("mig-mdb-gate")
        val mdb = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val read = { mdb.query(catalog, "SELECT COUNT(*) AS n FROM hog_data_file WHERE catalog_id = 1") }
        val write = {
            mdb.writeBatch(catalog, "mdb-gate-writer") {
                execute(
                    "INSERT INTO hog_namespace(catalog_id, namespace_id, name, dropped, created_at) " +
                        "VALUES (1, 999, 'v1_writer', 0, '2026-01-01T00:00:00.000Z')",
                )
            }
        }
        val unfencedWrite = {
            mdb.writeBatch(catalog, "mdb-gate-unfenced", fenced = false) {
                execute("UPDATE hog_catalog SET consumer_floor = 0 WHERE catalog_id = 1")
            }
        }

        // Legacy: no migration ledger at all.
        assertThatThrownBy { read() }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThatThrownBy { write() }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)

        // Mid-migration: hog_* exists and hog_catalog names the catalog, but no version is recorded.
        val midRefusals = mutableListOf<Throwable?>()
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                engine.client,
                tenant,
                pageSize = 50,
                afterCatalogCopy = { attempt ->
                    if (attempt == 1) {
                        midRefusals += runCatching { read() }.exceptionOrNull()
                        midRefusals += runCatching { write() }.exceptionOrNull()
                        midRefusals += runCatching { unfencedWrite() }.exceptionOrNull()
                    }
                },
            )
        assertThat(midRefusals).hasSize(3).allSatisfy {
            assertThat(it).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("converged tenant schema")
        }
        // Nothing the refused write carried landed, so the migration's parity check passed.
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(
            engine.client.query(tenant, "SELECT COUNT(*) FROM hog_namespace WHERE name = 'v1_writer'")
                .firstRow()!![0].asLong(),
        ).isZero()
        assertThat(read().singleRow().long("n")).isEqualTo(2L)
        write()
    }

    @Test
    fun `removal ids issued before the migration are never issued again`() {
        val (_, tenant, _) = seedLegacyWithFiles("mig-seq", files = 1)
        val ins =
            "INSERT INTO removals(path, file_kind, reason, queued_snapshot, queued_at) " +
                "VALUES (?, 'data', 'snapshot_expiry', 1, '2026-01-01T00:00:00.000Z')"
        engine.client.tx(
            tenant,
            "seed-removals-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(ins, listOf("s3://x/a")),
                HogliteStatement(ins, listOf("s3://x/b")),
                HogliteStatement(ins, listOf("s3://x/c")),
                // The drained-ledger purge removes the newest row too.
                HogliteStatement("DELETE FROM removals WHERE path = 's3://x/c'"),
            ),
        )
        val legacySeq =
            engine.client.query(tenant, "SELECT seq FROM sqlite_sequence WHERE name = 'removals'")
                .firstRow()!![0].asLong()
        val maxLegacyId = engine.client.query(tenant, "SELECT MAX(id) FROM removals").firstRow()!![0].asLong()
        assertThat(legacySeq).isGreaterThan(maxLegacyId)

        // The frozen parity check catches a destination mark behind legacy's: knock it back after
        // the online copy of attempt 1 and the migration takes a catch-up attempt that restores it.
        var attempts = 0
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                engine.client,
                tenant,
                pageSize = 50,
                beforeFinalize = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        engine.client.tx(
                            tenant,
                            "lower-seq-${UUID.randomUUID()}",
                            null,
                            listOf(
                                HogliteStatement(
                                    "UPDATE sqlite_sequence SET seq = ? WHERE name = 'hog_file_removal'",
                                    listOf(maxLegacyId),
                                ),
                            ),
                        )
                    }
                },
            )
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(attempts).isEqualTo(2)
        val res =
            engine.client.tx(
                tenant,
                "new-removal-${UUID.randomUUID()}",
                null,
                listOf(
                    HogliteStatement(
                        "INSERT INTO hog_file_removal(catalog_id, path, file_kind, reason, scheduled_at) " +
                            "VALUES (1, 's3://x/new', 'data', 'snapshot_expiry', '2026-01-02T00:00:00.000Z')",
                    ),
                    HogliteStatement("SELECT MAX(removal_id) FROM hog_file_removal"),
                ),
            )
        assertThat(res[1].firstRow()!![0].asLong()).isGreaterThan(legacySeq)
    }

    @Test
    fun `every legacy read refuses 503 from cutover through reclaim and never serves partial data`() {
        val (catalog, tenant, dataPath) = seedLegacyWithFiles("mig-reads", files = 1)
        val head =
            engine.client.query(
                tenant,
                "SELECT next_snapshot - 1 FROM meta WHERE id = 1",
            ).firstRow()!![0].asLong()
        val fileId = engine.client.query(tenant, "SELECT id FROM files").firstRow()!![0].asLong()
        engine.store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    readSnapshot = head,
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "ns",
                                table = "t",
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = fileId,
                                            path = "$dataPath/data/ns/t/dv1.puffin",
                                            deleteCount = 3L,
                                            fileSizeBytes = 64L,
                                        ),
                                    ),
                            ),
                        ),
                    author = "alice",
                    message = "dv",
                ),
        )
        val ns = engine.store.getNamespace(catalog, "ns", null)
        val fence = com.posthog.hoglake.store.NamespaceFence(ns.namespaceId, ns.containment)
        assertThat(engine.store.planScan(catalog, "ns", "t", null, null, null, false).single().deleteFile).isNotNull()
        engine.store.viewsBackend().create(
            catalog = catalog,
            namespace = "ns",
            name = "v",
            sql = "SELECT * FROM t",
            dialect = "trino",
            author = "alice",
            message = "view",
        )
        val tableUuid = engine.store.getTable(catalog, "ns", "t", null, null, false, null, null).tableUuid
        engine.store.commitOffset(catalog, "consumer-1", tableUuid, head)
        val operationId = UUID.randomUUID()
        engine.store.tableCreationsBackend().prepare(
            catalog = catalog,
            operationId = operationId,
            definition =
                TableCreationDefinition(
                    namespace = "ns",
                    name = "staged",
                    columns = listOf(ColumnDef("x", ColType.INT)),
                ),
        )

        val reads: List<Pair<String, () -> Any?>> =
            listOf(
                "getCatalog" to { engine.store.getCatalog(catalog) },
                "listNamespaces" to { engine.store.listNamespaces(catalog, null, null) },
                "getNamespace" to { engine.store.getNamespace(catalog, "ns", null) },
                "listTables" to { engine.store.listTables(catalog, "ns", null, null, null) },
                "listTables fenced" to { engine.store.listTables(catalog, "ns", null, null, fence) },
                "getTable" to { engine.store.getTable(catalog, "ns", "t", null, null, true, null, null) },
                "getTable fenced" to { engine.store.getTable(catalog, "ns", "t", null, null, true, fence, null) },
                "getTable at snapshot" to { engine.store.getTable(catalog, "ns", "t", head, null, false, null, null) },
                "listSnapshots" to { engine.store.listSnapshots(catalog, 0L, 10, null) },
                "planScan" to { engine.store.planScan(catalog, "ns", "t", null, null, null, false) },
                "listFiles" to {
                    engine.store.listFiles(catalog, "ns", "t", null, null, null, false, null, 0, emptyMap(), null)
                },
                "changes" to { engine.store.changes(catalog, "ns", "t", 0L, null, null) },
                "listConsumers" to { engine.store.listConsumers(catalog) },
                "listTablesPage" to { engine.store.listTablesPage(catalog, "ns", null, 10, null) },
                "listOffsets" to { engine.store.listOffsets(catalog, "consumer-1") },
                "getOffset" to { engine.store.getOffset(catalog, "consumer-1", tableUuid) },
                "view get" to { engine.store.viewsBackend().get(catalog, "ns", "v", null, null) },
                "view listPage" to { engine.store.viewsBackend().listPage(catalog, "ns", null, 10, null, null) },
                "table creation status" to { engine.store.tableCreationsBackend().status(catalog, operationId) },
                "partitionStats" to { engine.store.partitionStatsBackend().partitionStats(catalog, "ns", "t", 10) },
                "listPartitions" to { engine.store.partitionListingBackend().listPartitions(catalog, "ns", "t") },
            )
        for ((name, read) in reads) {
            assertThat(runCatching { read() }.exceptionOrNull()).describedAs("$name before cutover").isNull()
        }

        fun assertAllRefused(phase: String) {
            for ((name, read) in reads) {
                assertThat(runCatching { read() }.exceptionOrNull())
                    .describedAs("$name $phase")
                    .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                    .hasMessageContaining("was migrated")
            }
        }

        HogliteMigrations.migrateLegacyToV1(engine.client, tenant, pageSize = 50, reclaimLegacy = false)
        assertAllRefused("after cutover")

        // reclaimLegacyTables' first batch empties the delete vectors before the files.
        engine.client.tx(
            tenant,
            "sim-reclaim-${UUID.randomUUID()}",
            null,
            listOf(HogliteStatement("DELETE FROM ${HogliteMigrations.reclaimName("dvs")}")),
        )
        assertAllRefused("mid reclaim")

        HogliteMigrations.reclaimLegacyTables(engine.client, tenant)
        assertAllRefused("after reclaim")
    }

    @Test
    fun `migration freeze answers legacy writes and drops 503 while namespace-fenced reads keep serving`() {
        val (catalog, tenant, _) = seedLegacyWithFiles("mig-freeze")
        val emptyCatalog = "mig-freeze-empty-${UUID.randomUUID().toString().take(8)}"
        val emptyTenant = HogliteConformanceEngine.TENANTS.tenantFor(emptyCatalog)
        engine.store.createCatalog(emptyCatalog, "s3://${HogliteConformanceEngine.DATA_BUCKET}/$emptyCatalog", "a", "c")
        engine.store.viewsBackend().create(
            catalog = catalog,
            namespace = "ns",
            name = "v",
            sql = "SELECT * FROM t",
            dialect = "trino",
            author = "alice",
            message = "view",
        )
        val ns = engine.store.getNamespace(catalog, "ns", null)
        val fence = com.posthog.hoglake.store.NamespaceFence(ns.namespaceId, ns.containment)
        val head =
            engine.client.query(
                tenant,
                "SELECT next_snapshot - 1 FROM meta WHERE id = 1",
            ).firstRow()!![0].asLong()

        // One namespace-fenced read per statement that checks meta.dropping in its snapshot.
        val fencedReads: List<Pair<String, () -> Any?>> =
            listOf(
                "getTable (head)" to { engine.store.getTable(catalog, "ns", "t", null, null, false, fence, null) },
                "listTablesPage" to { engine.store.listTablesPage(catalog, "ns", null, 10, fence).first.single() },
                "listTables at snapshot" to { engine.store.listTables(catalog, "ns", head, null, fence).single() },
                "planScan" to {
                    engine.store.planScan(catalog, "ns", "t", null, null, null, false, namespaceFence = fence).size
                },
                "view get" to { engine.store.viewsBackend().get(catalog, "ns", "v", fence, null) },
                "view listPage" to {
                    engine.store.viewsBackend().listPage(catalog, "ns", null, 10, fence, null).views.single()
                },
            )
        var write: Throwable? = null
        val readFailures = mutableMapOf<String, Throwable?>()
        HogliteMigrations.migrateLegacyToV1(
            engine.client,
            tenant,
            pageSize = 50,
            afterVerify = { attempt ->
                if (attempt == 1) {
                    write = runCatching { engine.store.createNamespace(catalog, "x", "b", "m") }.exceptionOrNull()
                    for ((name, read) in fencedReads) readFailures[name] = runCatching { read() }.exceptionOrNull()
                }
            },
        )
        assertThat(write).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("being migrated")
        assertThat(readFailures).hasSize(fencedReads.size)
        assertThat(readFailures.filterValues { it != null }).isEmpty()

        // A drop during the freeze would pass its legacy-only emptiness guards on an empty catalog and
        // delete the tenant under the migration: refused, the tenant untouched, the migration completes.
        var drop: Throwable? = null
        HogliteMigrations.migrateLegacyToV1(
            engine.client,
            emptyTenant,
            pageSize = 50,
            afterVerify = { attempt ->
                if (attempt == 1) {
                    drop = runCatching { engine.store.dropCatalog(emptyCatalog, "alice", "drop") }.exceptionOrNull()
                    assertThat(dropping(emptyTenant)).isEqualTo(2L)
                }
            },
        ).also { assertThat(it).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY) }
        assertThat(drop).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("being migrated")
    }

    @Test
    fun `columns and staged table creations copy in pages of whole tables and bounded bytes`() {
        val (catalog, tenant, _) = seedLegacyWithFiles("mig-pages", files = 1)
        for (i in 2..4) {
            engine.store.createOrReplaceTable(
                catalog = catalog,
                namespace = "ns",
                name = "t$i",
                columns = (1..i).map { ColumnDef("c$it", ColType.LONG, nullable = true) },
                comment = null,
                author = "alice",
                message = "create t$i",
            )
        }
        engine.store.altersBackend().alterTable(
            catalog = catalog,
            namespace = "ns",
            table = "t3",
            ops = listOf(AlterOp.DropColumn("c1")),
            author = "alice",
            message = "end a column version",
        )
        repeat(3) {
            engine.store.tableCreationsBackend().prepare(
                catalog = catalog,
                operationId = UUID.randomUUID(),
                definition =
                    TableCreationDefinition(
                        namespace = "ns",
                        name = "staged_$it",
                        columns = listOf(ColumnDef("x", ColType.INT)),
                    ),
            )
        }
        val legacyColumns = engine.client.query(tenant, "SELECT COUNT(*) FROM columns").firstRow()!![0].asLong()
        var attempts = 0
        val outcome =
            LossyProxy(
                engine.url(),
                "no request matches this",
                forward = true,
                lose = false,
                counting = listOf("INSERT INTO hog_column(", "INSERT INTO hog_table_creation("),
            ).use { proxy ->
                HogliteClient(standardUrl = proxy.url, sleeper = {}).use { client ->
                    HogliteMigrations.migrateLegacyToV1(
                        client,
                        tenant,
                        pageSize = 1,
                        beforeFinalize = { attempts = it },
                    )
                }.also {
                    // One copy transaction per table (4 tables: t, t2..t4) and per staged
                    // create (3), on every attempt; unpaged, each is one per attempt.
                    assertThat(proxy.counted["INSERT INTO hog_column("]!!.get()).isEqualTo(4 * attempts)
                    assertThat(proxy.counted["INSERT INTO hog_table_creation("]!!.get()).isEqualTo(3 * attempts)
                }
            }
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        assertThat(count(db, catalog, "hog_column")).isEqualTo(legacyColumns)
        assertThat(
            db.query(catalog, "SELECT COUNT(*) FROM hog_column WHERE catalog_id = 1 AND end_snapshot IS NOT NULL")
                .singleRow().long(0),
        ).isEqualTo(1L)
        assertThat(count(db, catalog, "hog_table_creation")).isEqualTo(3L)
    }

    /**
     * The read resolves `meta` before the cutover, the cutover commits, the body's read
     * fails to prepare on a renamed table (503), and retainedRead's re-read of `meta`
     * finds no row: that must stay the migration's 503, not become a 404.
     */
    @Test
    fun `a read that resolved meta before the cutover answers the migration's 503, not a 404`() {
        val (catalog, tenant, _) = seedLegacyWithFiles("mig-race")
        var cutover: MigrationOutcome? = null
        val failure =
            LossyProxy(
                engine.url(),
                "FROM namespaces INDEXED BY namespaces_live",
                forward = true,
                lose = false,
                beforeForward = { cutover = HogliteMigrations.migrateLegacyToV1(engine.client, tenant, pageSize = 50) },
            ).use { proxy ->
                HogliteClient(standardUrl = proxy.url, sleeper = {}).use { client ->
                    val store =
                        HogliteCatalogStore(
                            client,
                            HogliteConformanceEngine.TENANTS,
                            dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
                        )
                    catchThrowable { store.listNamespaces(catalog, null, null) }
                }
            }
        assertThat(cutover).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(failure).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("was migrated")
    }

    @Test
    fun `unsupported future schema version fails closed`() {
        val catalog = "mig-future-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        engine.client.createTenant(tenant, dataPath)
        val (bootTx, _) = HogliteMigrations.bootstrapTx(catalog, dataPath, null, null)
        engine.client.tx(tenant, "boot-future-${UUID.randomUUID()}", null, bootTx.statements())
        engine.client.tx(
            tenant,
            "bump-future-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "INSERT INTO hog_schema_migrations(version, description, applied_at) " +
                        "VALUES (99, 'future_v99', ${HogliteSchema.NOW_SQL})",
                ),
            ),
        )

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.UnsupportedFutureVersion(99L))
        assertThatThrownBy { HogliteMigrations.ensureMigrated(engine.client, tenant) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("99")
    }

    private fun dropping(tenant: String): Long? =
        engine.client.query(tenant, "SELECT dropping FROM meta WHERE id = 1").firstRow()?.get(0)?.asLongOrNull()

    /** A legacy catalog with namespace `ns`, table `t` and [files] appended data files. */
    private fun seedLegacyWithFiles(
        prefix: String,
        files: Int = 2,
    ): Triple<String, String, String> {
        val catalog = "$prefix-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"
        engine.store.createCatalog(catalog, dataPath, "alice", "create")
        engine.store.createNamespace(catalog, "ns", "alice", "ns")
        engine.store.createOrReplaceTable(
            catalog = catalog,
            namespace = "ns",
            name = "t",
            columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
            comment = null,
            author = "alice",
            message = "create t",
        )
        engine.store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "ns",
                                table = "t",
                                files =
                                    (1..files).map {
                                        FileRegistration(
                                            path = "$dataPath/data/ns/t/f$it.parquet",
                                            recordCount = 10L,
                                            fileSizeBytes = 100L,
                                        )
                                    },
                            ),
                        ),
                    author = "alice",
                    message = "append",
                ),
        )
        return Triple(catalog, tenant, dataPath)
    }

    /**
     * Forwards every request to hoglited. A request whose body contains [marker]: with
     * [forward] and [lose], it applies and is answered 500 (a lost answer); without
     * [forward], it is answered 500 without reaching the engine; with [lose] false, it is
     * forwarded normally after [beforeForward] runs (once, for the first match). [counted]
     * counts the requests whose body contains each of its markers.
     */
    private class LossyProxy(
        private val upstream: String,
        private val marker: String,
        private val forward: Boolean,
        private val lose: Boolean = true,
        private var beforeForward: (() -> Unit)? = null,
        counting: List<String> = emptyList(),
    ) : AutoCloseable {
        private val http = java.net.http.HttpClient.newHttpClient()
        private val server = com.sun.net.httpserver.HttpServer.create(java.net.InetSocketAddress("127.0.0.1", 0), 0)
        val counted: Map<String, java.util.concurrent.atomic.AtomicInteger> =
            counting.associateWith { java.util.concurrent.atomic.AtomicInteger() }

        @Volatile
        var swallowed = 0

        init {
            server.createContext("/") { ex ->
                val body = ex.requestBody.readAllBytes()
                val text = String(body)
                counted.forEach { (m, n) -> if (text.contains(m)) n.incrementAndGet() }
                val hit = text.contains(marker)
                if (hit && !lose) {
                    beforeForward?.also { beforeForward = null }?.invoke()
                }
                val resp =
                    if (hit && lose && !forward) {
                        null
                    } else {
                        val b =
                            java.net.http.HttpRequest.newBuilder(java.net.URI.create(upstream + ex.requestURI))
                                .method(ex.requestMethod, java.net.http.HttpRequest.BodyPublishers.ofByteArray(body))
                        ex.requestHeaders.forEach { (k, vs) ->
                            if (k.lowercase() !in setOf("host", "connection", "content-length", "expect", "upgrade")) {
                                vs.forEach { b.header(k, it) }
                            }
                        }
                        http.send(b.build(), java.net.http.HttpResponse.BodyHandlers.ofByteArray())
                    }
                if (hit && lose && (resp == null || resp.statusCode() == 200)) {
                    swallowed++
                    val err = """{"error":"injected: answer lost"}""".toByteArray()
                    ex.sendResponseHeaders(500, err.size.toLong())
                    ex.responseBody.use { it.write(err) }
                } else {
                    resp!!.headers().map().forEach { (k, vs) ->
                        if (k.lowercase() !in setOf("content-length", "transfer-encoding", "connection", ":status")) {
                            vs.forEach { ex.responseHeaders.add(k, it) }
                        }
                    }
                    val out = resp.body()
                    ex.sendResponseHeaders(resp.statusCode(), if (out.isEmpty()) -1 else out.size.toLong())
                    ex.responseBody.use { it.write(out) }
                }
            }
            server.start()
        }

        val url: String get() = "http://127.0.0.1:${server.address.port}"

        override fun close() = server.stop(0)
    }

    private fun count(
        db: HogliteMetadataDb,
        catalog: String,
        table: String,
    ): Long = db.query(catalog, "SELECT COUNT(*) FROM $table WHERE catalog_id = 1").singleRow().long(0)

    private data class SeededLegacy(
        val tableUuid: UUID,
        val commitSnapshotId: Long,
        val idempotencyKey: UUID,
        val expectedFingerprintDigest: ByteArray,
    )

    private fun populateRichLegacyTenant(
        catalog: String,
        tenant: String,
        dataPath: String,
    ): SeededLegacy {
        val store = engine.store
        store.createCatalog(catalog, dataPath, "alice", "create")
        store.createNamespace(catalog, "team_42", "alice", "ns")
        store.setNamespaceContainment(catalog, "team_42", NamespaceContainment("team_id", 42L), "alice")

        val table =
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = "team_42",
                name = "events",
                columns =
                    listOf(
                        ColumnDef("id", ColType.LONG, nullable = false),
                        ColumnDef("day", ColType.DATE, nullable = true),
                        ColumnDef("team_id", ColType.LONG, nullable = false),
                    ),
                comment = "events table",
                author = "alice",
                message = "create table",
            )
        store.altersBackend().alterTable(
            catalog = catalog,
            namespace = "team_42",
            table = "events",
            ops =
                listOf(
                    AlterOp.SetProperties(mapOf("k" to "v")),
                    AlterOp.SetPartitionSpec(
                        listOf(
                            PartitionFieldDef(1L, Transform.BUCKET, 16),
                            PartitionFieldDef(3L, Transform.IDENTITY, null),
                        ),
                    ),
                    AlterOp.SetSortOrder(listOf(SortFieldDef(1L, SortDirection.ASC, NullOrder.NULLS_LAST))),
                    AlterOp.SetObjectPrefixField("team_id"),
                ),
            author = "alice",
            message = "configure table",
        )

        val boundsLower = byteArrayOf(0x00, 0x01, 0x7F, 0x80.toByte(), 0xFF.toByte(), 0x10, 0x20, 0x30)
        val boundsUpper = byteArrayOf(0x7F, 0x00, 0xAA.toByte(), 0xFE.toByte(), 0x01, 0x02, 0x03, 0x40)
        val teamBound = ObjectPrefix.expectedBound(ColType.LONG, 42L)
        val files =
            (1..3).map { i ->
                FileRegistration(
                    path = "$dataPath/data/team_42/events/team_id=42/f$i.parquet",
                    recordCount = 10L,
                    fileSizeBytes = 1000L,
                    footerSize = 128L,
                    columnStats =
                        listOf(
                            ColumnStats(
                                fieldId = 1L,
                                valueCount = 10L,
                                nullCount = 1L,
                                nanCount = 0L,
                                sizeBytes = 256L,
                                lowerBound = boundsLower,
                                upperBound = boundsUpper,
                            ),
                            ColumnStats(
                                fieldId = 3L,
                                valueCount = 10L,
                                nullCount = 0L,
                                nanCount = 0L,
                                sizeBytes = 80L,
                                lowerBound = teamBound,
                                upperBound = teamBound,
                            ),
                        ),
                    partitionValues = listOf("$i", "42"),
                    splitOffsets = listOf(4L, 512L),
                )
            }
        val idempotencyKey = UUID.randomUUID()
        val commitRequest =
            CommitRequest(
                appends = listOf(TableAppend("team_42", "events", files)),
                author = "alice",
                message = "append 3",
                idempotencyKey = idempotencyKey,
            )
        val commitRes = store.commit(catalog = catalog, request = commitRequest)
        val expectedDigest = commitFingerprintDigest(commitFingerprint(commitRequest))

        val firstFileId =
            engine.client.query(tenant, "SELECT MIN(id) FROM files").firstRow()!![0].asLong()
        store.commit(
            catalog = catalog,
            request =
                CommitRequest(
                    readSnapshot = commitRes.snapshotId,
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "team_42",
                                table = "events",
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = firstFileId,
                                            path = "$dataPath/data/team_42/events/team_id=42/dv1.puffin",
                                            deleteCount = 2L,
                                            fileSizeBytes = 64L,
                                        ),
                                    ),
                            ),
                        ),
                    author = "alice",
                    message = "add dv",
                ),
        )

        store.viewsBackend().create(
            catalog = catalog,
            namespace = "team_42",
            name = "events_v",
            sql = "SELECT * FROM events",
            dialect = "trino",
            author = "alice",
            message = "view",
        )
        store.commitOffset(catalog, "consumer-1", table.tableUuid, commitRes.snapshotId)
        store.uploadsBackend().claim(
            catalog = catalog,
            id = UUID.randomUUID(),
            owner = UUID.randomUUID(),
            prefix = "$dataPath/data/team_42/events",
            kind = "data",
        )
        store.tableCreationsBackend().prepare(
            catalog = catalog,
            operationId = UUID.randomUUID(),
            definition =
                TableCreationDefinition(
                    namespace = "team_42",
                    name = "staged_t",
                    columns = listOf(ColumnDef("x", ColType.INT)),
                ),
        )
        val now = HogliteSchema.now()
        val later = HogliteSchema.fmt(Instant.now().plusSeconds(3600))
        engine.client.tx(
            tenant,
            "seed-aux-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "INSERT INTO removals(path, file_kind, reason, queued_snapshot, queued_at) " +
                        "VALUES (?, 'data', 'snapshot_expiry', ?, ?)",
                    listOf("$dataPath/data/team_42/events/old.parquet", commitRes.snapshotId, now),
                ),
                HogliteStatement(
                    "INSERT INTO maintenance_runs(task, run_trigger, started_at, finished_at, status, result_json) " +
                        "VALUES ('cleanup', 'loop', ?, ?, 'ok', '{}')",
                    listOf(now, now),
                ),
                HogliteStatement(
                    "INSERT INTO compaction_claims(" +
                        "table_id, group_key, input_file_ids_json, claimant, claimed_at, expires_at" +
                        ") VALUES (?, 'gk-1', '[1,2]', ?, ?, ?)",
                    listOf(table.tableId, UUID.randomUUID().toString(), now, later),
                ),
            ),
        )
        return SeededLegacy(
            tableUuid = table.tableUuid,
            commitSnapshotId = commitRes.snapshotId,
            idempotencyKey = idempotencyKey,
            expectedFingerprintDigest = expectedDigest,
        )
    }
}
