package com.posthog.hoglake.hoglite

import com.posthog.hoglake.commit.commitFingerprintDigest
import com.posthog.hoglake.db.BigintArrayParam
import com.posthog.hoglake.db.HogliteMetadataDb
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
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
 *  5. Concurrent peer finalizing mid-copy returns [MigrationOutcome.ALREADY_CURRENT].
 *  6. Concurrent legacy commit between copySnapshots and copyChanges retries cleanly without FK error.
 *  7. Aborted migration unfreezes legacy write fence; crashed migration recovers via expired lease.
 *  8. Post-cutover legacy reclamation resumes cleanly after interruption.
 *  9. Ambiguous cutover response keeps legacy fence intact and refuses legacy writes.
 * 10. Frozen catch-up copies only delta files added during Phase 1 without rewriting unchanged files.
 * 11. Concurrent peer waits for active migration lease without stealing epoch, including during renewal.
 * 12. Fail-closed refusal on a future schema version.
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
        assertThat(writeResults).hasSize(4)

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

        val seeded = LegacyHogliteSeeder.populateRichLegacyTenant(engine.client, catalog, tenant, dataPath)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Legacy)

        val outcome = HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 2)
        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))

        val remainingLegacy =
            engine.client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN (" +
                    HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER.joinToString(",") { "'$it'" } + ")",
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

        val receiptRow =
            db.query(
                catalog,
                "SELECT fingerprint, snapshot_id FROM hog_commit_receipt " +
                    "WHERE catalog_id = 1 AND idempotency_key = :key",
                mapOf("key" to seeded.idempotencyKey.toString()),
            ).singleRow()
        assertThat(receiptRow.bytesOrNull("fingerprint")).isEqualTo(commitFingerprintDigest(seeded.fingerprint))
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

        LegacyHogliteSeeder.populateRichLegacyTenant(engine.client, catalog, tenant, dataPath)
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

        val seeded = LegacyHogliteSeeder.populateRichLegacyTenant(engine.client, catalog, tenant, dataPath)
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
                        engine.client.tx(
                            tenant,
                            "inplace-${UUID.randomUUID()}",
                            null,
                            listOf(
                                HogliteStatement(LegacyHogliteSeeder.DROP_FENCE_SQL, expectScalarInt = 1L),
                                HogliteStatement(
                                    "UPDATE offsets SET committed_snapshot = ?, updated_at = ? " +
                                        "WHERE consumer_id = 'consumer-1' AND table_uuid = ?",
                                    listOf(headSnap, HogliteSchema.now(), seeded.tableUuid.toString()),
                                ),
                                HogliteStatement(
                                    "UPDATE meta SET snapshot_retention_seconds = 7200, " +
                                        "consumer_floor = 0 WHERE id = 1",
                                ),
                            ),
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
    fun `peer finalizing mid-copy causes second migrator to return ALREADY_CURRENT cleanly`() {
        val catalog = "mig-peer-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        LegacyHogliteSeeder.populateRichLegacyTenant(engine.client, catalog, tenant, dataPath)
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                afterCatalogCopy = { attempt ->
                    if (attempt == 1) {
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

        val seeded = LegacyHogliteSeeder.populateRichLegacyTenant(engine.client, catalog, tenant, dataPath)
        var attempts = 0
        val outcome =
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                pageSize = 2,
                afterSnapshotsCopy = { attempt ->
                    attempts = attempt
                    if (attempt == 1) {
                        LegacyHogliteSeeder.appendFiles(
                            client = engine.client,
                            tenant = tenant,
                            catalog = catalog,
                            tableId = seeded.tableId,
                            files =
                                listOf(
                                    LegacyHogliteSeeder.LegacyFileSpec(
                                        path = "$dataPath/data/team_42/events/team_id=42/late.parquet",
                                        recordCount = 4L,
                                        fileSizeBytes = 200L,
                                    ),
                                ),
                        )
                    }
                },
            )

        assertThat(outcome).isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        assertThat(attempts).isEqualTo(2)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        assertThat(count(db, catalog, "hog_data_file")).isEqualTo(4L)
    }

    @Test
    fun `aborted migration unfreezes legacy write fence so writes resume cleanly`() {
        val catalog = "mig-unfreeze-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        LegacyHogliteSeeder.createCatalog(engine.client, tenant, catalog, dataPath)
        LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns")

        assertThatThrownBy {
            HogliteMigrations.migrateLegacyToV1(
                client = engine.client,
                tenant = tenant,
                afterVerify = {
                    val frozen =
                        engine.client.query(tenant, "SELECT dropping FROM meta WHERE id = 1")
                            .firstRow()!![0].asLong()
                    assertThat(frozen).isEqualTo(2L)
                    throw IllegalStateException("simulated crash after verify")
                },
            )
        }.isInstanceOf(IllegalStateException::class.java)

        val droppingAfterAbort =
            engine.client.query(tenant, "SELECT dropping FROM meta WHERE id = 1").firstRow()!![0].asLong()
        assertThat(droppingAfterAbort).isZero()
        LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns2")
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
    }

    @Test
    fun `crash skipping finally leaves freeze active until recoverExpiredFreeze clears expired lease`() {
        val catalog = "mig-crash-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        LegacyHogliteSeeder.createCatalog(engine.client, tenant, catalog, dataPath)
        LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns")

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

        assertThatThrownBy {
            LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns_blocked")
        }.isInstanceOf(HogliteGuardFailure::class.java)
        assertThat(HogliteMigrations.recoverExpiredFreeze(engine.client, tenant)).isFalse()
        assertThat(
            engine.client.query(tenant, "SELECT dropping FROM meta WHERE id = 1").firstRow()!![0].asLong(),
        ).isEqualTo(2L)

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
        assertThat(HogliteMigrations.recoverExpiredFreeze(engine.client, tenant)).isTrue()
        val epochRow =
            engine.client.query(
                tenant,
                "SELECT epoch, owner_id, lease_expires_at FROM hog_migration_epoch WHERE id = 1",
            ).firstRow()!!
        assertThat(epochRow[0].asLong()).isEqualTo(2L)
        assertThat(epochRow[1]).isNull()
        assertThat(epochRow[2]).isNull()
        assertThat(
            engine.client.query(tenant, "SELECT dropping FROM meta WHERE id = 1").firstRow()!![0].asLong(),
        ).isZero()

        assertThat(HogliteMigrations.recoverExpiredFreeze(engine.client, tenant)).isFalse()
        assertThat(
            engine.client.query(tenant, "SELECT epoch FROM hog_migration_epoch WHERE id = 1").firstRow()!![0].asLong(),
        ).isEqualTo(2L)

        LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns_after_crash")
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.MIGRATED_FROM_LEGACY)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val namespaces =
            db.query(catalog, "SELECT name FROM hog_namespace WHERE catalog_id = 1 ORDER BY name")
                .rows.map { it.string("name") }
        assertThat(namespaces).containsExactly("ns", "ns_after_crash")

        // Real dropCatalog (meta.dropping = 1) must never be cleared by recoverExpiredFreeze.
        val dropCat = "mig-realdrop-${UUID.randomUUID().toString().take(8)}"
        val dropTenant = HogliteConformanceEngine.TENANTS.tenantFor(dropCat)
        val dropDataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$dropCat"
        LegacyHogliteSeeder.createCatalog(engine.client, dropTenant, dropCat, dropDataPath)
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
        assertThat(HogliteMigrations.recoverExpiredFreeze(engine.client, dropTenant)).isFalse()
        assertThat(
            engine.client.query(dropTenant, "SELECT dropping FROM meta WHERE id = 1").firstRow()!![0].asLong(),
        ).isEqualTo(1L)
    }

    @Test
    fun `post-cutover legacy reclamation resumes cleanly after interruption`() {
        val catalog = "mig-reclaim-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"
        LegacyHogliteSeeder.populateRichLegacyTenant(engine.client, catalog, tenant, dataPath)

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
        val beforeResume =
            engine.client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('files', 'hog_migration_epoch')",
            ).rows.map { it[0].asString() }
        assertThat(beforeResume).containsExactlyInAnyOrder("files", "hog_migration_epoch")

        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 1))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
        val afterResume =
            engine.client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN (" +
                    (HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER + "hog_migration_epoch")
                        .joinToString(",") { "'$it'" } + ")",
            ).rows
        assertThat(afterResume).isEmpty()
        assertThat(
            engine.client.query(tenant, "SELECT COUNT(*) FROM meta").firstRow()!![0].asLong(),
        ).isZero()
    }

    @Test
    fun `ambiguous cutover response keeps legacy fence intact and refuses legacy writes`() {
        val catalog = "mig-ambig-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        LegacyHogliteSeeder.createCatalog(engine.client, tenant, catalog, dataPath)

        assertThatThrownBy {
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
        }.isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
        assertThat(
            engine.client.query(tenant, "SELECT COUNT(*) FROM meta").firstRow()!![0].asLong(),
        ).isZero()
        assertThatThrownBy {
            LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns_late")
        }.isInstanceOf(HogliteGuardFailure::class.java)

        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant, pageSize = 2))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        val catRow = db.query(catalog, "SELECT name, dropping FROM hog_catalog WHERE catalog_id = 1").singleRow()
        assertThat(catRow.string("name")).isEqualTo(catalog)
        assertThat(catRow.long("dropping")).isZero()
    }

    @Test
    fun `frozen catch-up copies only delta files added during Phase 1 without rewriting unchanged files`() {
        val catalog = "mig-delta-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        LegacyHogliteSeeder.createCatalog(engine.client, tenant, catalog, dataPath)
        val nsId = LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns")
        val table =
            LegacyHogliteSeeder.createTable(
                client = engine.client,
                tenant = tenant,
                catalog = catalog,
                namespaceId = nsId,
                namespace = "ns",
                name = "t",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
            )
        LegacyHogliteSeeder.appendFiles(
            client = engine.client,
            tenant = tenant,
            catalog = catalog,
            tableId = table.tableId,
            files =
                (1..5).map { idx ->
                    LegacyHogliteSeeder.LegacyFileSpec(
                        path = "$dataPath/data/ns/t/f$idx.parquet",
                        recordCount = 5L,
                        fileSizeBytes = 500L,
                    )
                },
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
                        LegacyHogliteSeeder.appendFiles(
                            client = engine.client,
                            tenant = tenant,
                            catalog = catalog,
                            tableId = table.tableId,
                            files =
                                listOf(
                                    LegacyHogliteSeeder.LegacyFileSpec(
                                        path = "$dataPath/data/ns/t/f6.parquet",
                                        recordCount = 5L,
                                        fileSizeBytes = 500L,
                                    ),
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
        assertThat(upsertsByAttempt[2]).containsExactly(newFileId)
        val db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
        assertThat(count(db, catalog, "hog_data_file")).isEqualTo(6L)
    }

    @Test
    fun `concurrent peer waits for active migration lease without stealing epoch`() {
        val catalog = "mig-lease-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(catalog)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        LegacyHogliteSeeder.populateRichLegacyTenant(engine.client, catalog, tenant, dataPath)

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

        LegacyHogliteSeeder.createCatalog(engine.client, tenant, catalog, dataPath)
        val nsId = LegacyHogliteSeeder.createNamespace(engine.client, tenant, catalog, "ns")
        val table =
            LegacyHogliteSeeder.createTable(
                client = engine.client,
                tenant = tenant,
                catalog = catalog,
                namespaceId = nsId,
                namespace = "ns",
                name = "t",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
            )
        LegacyHogliteSeeder.appendFiles(
            client = engine.client,
            tenant = tenant,
            catalog = catalog,
            tableId = table.tableId,
            files =
                (1..3).map { idx ->
                    LegacyHogliteSeeder.LegacyFileSpec(
                        path = "$dataPath/data/ns/t/f$idx.parquet",
                        recordCount = 5L,
                        fileSizeBytes = 500L,
                    )
                },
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

    private fun count(
        db: HogliteMetadataDb,
        catalog: String,
        table: String,
    ): Long = db.query(catalog, "SELECT COUNT(*) FROM $table WHERE catalog_id = 1").singleRow().long(0)
}
