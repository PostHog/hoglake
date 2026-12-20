package com.posthog.hoglake.db

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceBacklog
import com.posthog.hoglake.model.MaintenanceRunStatus
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.persistence.MetadataDbOffsetStore
import com.posthog.hoglake.persistence.PartialResult
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.MaintenanceStatusService
import com.posthog.hoglake.service.MetadataDbMaintenanceStatusStorage
import com.posthog.hoglake.service.MetadataDbUploadBackend
import com.posthog.hoglake.service.MetadataDbViewBackend
import com.posthog.hoglake.service.OptionsService
import com.posthog.hoglake.service.PatchField
import com.posthog.hoglake.store.NamespaceFence
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * Shared behavioral parity contract for the Slice 2 [MetadataDb]-backed CRUD
 * services (`OptionsService`, `MetadataDbMaintenanceRunStore`,
 * `MetadataDbMaintenanceStatusStorage`, `MetadataDbOffsetStore`,
 * `MetadataDbUploadBackend`, and `MetadataDbViewBackend`).
 *
 * Subclassed once against real PostgreSQL ([PostgresMetadataDb]) and once
 * against real converged Hoglite ([HogliteMetadataDb]) so both engines are
 * proved identical under the exact same SQL and assertions.
 */
abstract class MetadataDbCrudContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private fun seedNamespace(
        catalog: String,
        namespaceId: Long,
        name: String,
        containment: NamespaceContainment? = null,
        dropped: Boolean = false,
    ) {
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        db.writeBatch(catalog, "seed-ns") {
            execute(
                """
                INSERT INTO hog_namespace
                    (catalog_id, namespace_id, name, dropped, created_at,
                     contained_field, contained_value, contained_org)
                VALUES (:cid, :nsId, :name, :dropped, ${d.nowSql()},
                        :cField, :cValue, :cOrg)
                """,
                mapOf(
                    "cid" to cid,
                    "nsId" to namespaceId,
                    "name" to name,
                    "dropped" to d.bindBool(dropped),
                    "cField" to (containment?.field ?: TypedNull.VARCHAR),
                    "cValue" to (containment?.value ?: TypedNull.BIGINT),
                    "cOrg" to (containment?.org ?: TypedNull.VARCHAR),
                ),
            )
        }
    }

    private fun seedTable(
        catalog: String,
        namespaceId: Long,
        tableId: Long,
        tableUuid: UUID,
        name: String,
        createdSnapshot: Long,
        droppedSnapshot: Long? = null,
        replacedTableId: Long? = null,
    ) {
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        db.writeBatch(catalog, "seed-table") {
            execute(
                """
                INSERT INTO hog_table
                    (catalog_id, table_id, table_uuid, created_snapshot,
                     dropped_snapshot, next_field_id, replaced_table_id)
                VALUES (:cid, :tableId, :tableUuid, :created,
                        :dropped, 1, :replaced)
                """,
                mapOf(
                    "cid" to cid,
                    "tableId" to tableId,
                    "tableUuid" to d.bindUuid(tableUuid),
                    "created" to createdSnapshot,
                    "dropped" to (droppedSnapshot ?: TypedNull.BIGINT),
                    "replaced" to (replacedTableId ?: TypedNull.BIGINT),
                ),
            )
            execute(
                """
                INSERT INTO hog_table_version
                    (catalog_id, table_id, begin_snapshot, end_snapshot,
                     namespace_id, name, properties)
                VALUES (:cid, :tableId, :created, :dropped,
                        :nsId, :name, ${d.jsonParam("props")})
                """,
                mapOf(
                    "cid" to cid,
                    "tableId" to tableId,
                    "created" to createdSnapshot,
                    "dropped" to (droppedSnapshot ?: TypedNull.BIGINT),
                    "nsId" to namespaceId,
                    "name" to name,
                    "props" to "{}",
                ),
            )
        }
    }

    @Test
    fun `OptionsService get and patch enforce narrowing metadata and toggle options identically`() {
        val (catalog, _) = freshCatalog("opt")
        val options = OptionsService(db)

        val initial = options.get(catalog)
        assertThat(initial.snapshotRetentionSeconds).isNull()
        assertThat(initial.consumerFloor).isTrue()
        assertThat(initial.earliestSnapshotId).isEqualTo(0L)

        // Enabling retention from null is a narrowing change -> requires author & message.
        assertThatThrownBy {
            options.patch(catalog, PatchField.Set(3600L), null, author = null, message = null)
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Invalid non-positive retention rejected up front.
        assertThatThrownBy {
            options.patch(catalog, PatchField.Set(0L), null, author = "alice", message = "zero")
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Enabling retention with metadata succeeds.
        val enabled = options.patch(catalog, PatchField.Set(3600L), false, author = "alice", message = "enable")
        assertThat(enabled.snapshotRetentionSeconds).isEqualTo(3600L)
        assertThat(enabled.consumerFloor).isFalse()

        // Widening retention needs no operation metadata.
        val widened = options.patch(catalog, PatchField.Set(7200L), null, author = null, message = null)
        assertThat(widened.snapshotRetentionSeconds).isEqualTo(7200L)
        assertThat(widened.consumerFloor).isFalse()

        // Narrowing retention without metadata fails and leaves row untouched.
        assertThatThrownBy {
            options.patch(catalog, PatchField.Set(1800L), true, author = null, message = null)
        }.isInstanceOf(HoglakeException.Validation::class.java)
        val afterFailedNarrow = options.get(catalog)
        assertThat(afterFailedNarrow.snapshotRetentionSeconds).isEqualTo(7200L)
        assertThat(afterFailedNarrow.consumerFloor).isFalse()

        // Disabling retention (explicit null) and re-enabling consumerFloor needs no metadata.
        val disabled = options.patch(catalog, PatchField.Set(null), true, author = null, message = null)
        assertThat(disabled.snapshotRetentionSeconds).isNull()
        assertThat(disabled.consumerFloor).isTrue()

        // No-op patch returns current state cleanly.
        val noop = options.patch(catalog, PatchField.Absent, null, author = null, message = null)
        assertThat(noop).isEqualTo(disabled)

        assertThatThrownBy { options.get("no-such-catalog-${UUID.randomUUID().toString().take(8)}") }
            .isInstanceOf(HoglakeException.NotFound::class.java)
    }

    @Test
    fun `MaintenanceRunStore and MaintenanceStatusStorage record, query, purge, and report live backlogs`() {
        val (catalog, dataPath) = freshCatalog("maint")
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        seedNamespace(catalog, 1L, "ns1")
        seedTable(catalog, 1L, 1L, UUID.randomUUID(), "events", createdSnapshot = 1L)

        // Seed 1 pending small file, 1 failed large file, 1 hydrated small file, and 1 queued removal.
        val oldQueued = Instant.now().minusSeconds(120).truncatedTo(ChronoUnit.MILLIS)
        db.writeBatch(catalog, "seed-backlogs") {
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, path, file_format,
                     record_count, file_size_bytes, row_id_start, begin_snapshot, stats_state)
                VALUES (:cid, 1, 1, :p1, 'parquet', 10, 1000, 0, 1, 'pending')
                """,
                mapOf("cid" to cid, "p1" to "$dataPath/f1.parquet"),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, path, file_format,
                     record_count, file_size_bytes, row_id_start, begin_snapshot, stats_state)
                VALUES (:cid, 2, 1, :p2, 'parquet', 20, 999999, 10, 1, 'failed')
                """,
                mapOf("cid" to cid, "p2" to "$dataPath/f2.parquet"),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, path, file_format,
                     record_count, file_size_bytes, row_id_start, begin_snapshot, stats_state)
                VALUES (:cid, 3, 1, :p3, 'parquet', 5, 500, 30, 1, 'provided')
                """,
                mapOf("cid" to cid, "p3" to "$dataPath/f3.parquet"),
            )
            execute(
                """
                INSERT INTO hog_file_removal
                    (catalog_id, path, file_kind, reason, scheduled_at)
                VALUES (:cid, :rp, 'data', 'snapshot_expiry', :queuedAt)
                """,
                mapOf("cid" to cid, "rp" to "$dataPath/dead.parquet", "queuedAt" to oldQueued),
            )
        }

        val runStore = MetadataDbMaintenanceRunStore(db)
        val okRes =
            runStore.recorded(catalog, MaintenanceTask.CLEANUP, MaintenanceTrigger.MANUAL) {
                mapOf("deletedFiles" to 3)
            }
        assertThat(okRes).containsEntry("deletedFiles", 3)

        // Failed run with PartialResult records both error text and partial JSON payload.
        class CancelledWithPartial(override val partial: Any?) : RuntimeException("cancelled mid-sweep"), PartialResult
        assertThatThrownBy {
            runStore.recorded<Unit>(catalog, MaintenanceTask.COMPACTION, MaintenanceTrigger.MANUAL) {
                throw CancelledWithPartial(mapOf("groupsCommitted" to 2))
            }
        }.isInstanceOf(CancelledWithPartial::class.java)

        // Record 3 loop runs for EXPIRY spaced 60s apart so cadence observation reports live 60_000 ms.
        val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        for (i in listOf(120L, 60L, 0L)) {
            val t = now.minusSeconds(i)
            runStore.record(
                catalog = catalog,
                task = MaintenanceTask.EXPIRY,
                trigger = MaintenanceTrigger.LOOP,
                startedAt = t,
                finishedAt = t.plusMillis(50),
                status = MaintenanceRunStatus.OK,
                error = null,
                result = mapOf("expired" to 0),
            )
        }
        // Record an ancient row to verify purge().
        val ancient = now.minusSeconds(100_000L)
        runStore.record(
            catalog = catalog,
            task = MaintenanceTask.CLEANUP,
            trigger = MaintenanceTrigger.LOOP,
            startedAt = ancient,
            finishedAt = ancient.plusMillis(10),
            status = MaintenanceRunStatus.OK,
            error = null,
            result = null,
        )

        val storage =
            MetadataDbMaintenanceStatusStorage(
                db = db,
                looplessTasks = setOf(MaintenanceTask.REINDEX),
            )
        val statusService =
            MaintenanceStatusService.forStorage(
                storage = storage,
                hydratorIntervalMs = 10_000L,
                expiryIntervalMs = 60_000L,
                cleanupIntervalMs = 30_000L,
                compactionIntervalMs = 60_000L,
                retirementIntervalMs = 60_000L,
                reindexIntervalMs = 0L,
                smallFileThresholdBytes = 10_000L,
            )

        val st = statusService.status(catalog)
        assertThat(st.catalog).isEqualTo(catalog)
        val byTask = st.tasks.associateBy { it.task }

        val hyd = byTask.getValue(MaintenanceTask.HYDRATOR).backlog as MaintenanceBacklog.HydratorBacklog
        assertThat(hyd.pendingFiles).isEqualTo(1L)
        assertThat(hyd.failedFiles).isEqualTo(1L)

        val cln = byTask.getValue(MaintenanceTask.CLEANUP).backlog as MaintenanceBacklog.CleanupBacklog
        assertThat(cln.queuedRemovals).isEqualTo(1L)
        assertThat(cln.oldestQueuedAgeSeconds).isNotNull().isGreaterThanOrEqualTo(100.0)

        val cmp = byTask.getValue(MaintenanceTask.COMPACTION)
        assertThat((cmp.backlog as MaintenanceBacklog.CompactionBacklog).smallFiles).isEqualTo(2L)
        assertThat(cmp.lastRun?.status).isEqualTo(MaintenanceRunStatus.FAILED)
        assertThat(cmp.lastRun?.error).contains("cancelled mid-sweep")
        assertThat(cmp.lastRun?.resultJson).contains("groupsCommitted")

        val exp = byTask.getValue(MaintenanceTask.EXPIRY)
        assertThat(exp.loop?.intervalMs).isEqualTo(60_000L)
        assertThat(byTask.getValue(MaintenanceTask.REINDEX).loopIntervalMs).isNull()

        // History pagination & filtering.
        val page1 = statusService.runs(catalog, task = null, before = null, limit = 2)
        assertThat(page1.runs).hasSize(2)
        assertThat(page1.hasMore).isTrue()
        val page2 = statusService.runs(catalog, task = null, before = page1.runs.last().runId, limit = 10)
        assertThat(page2.runs).isNotEmpty()
        assertThat(page2.runs.all { it.runId < page1.runs.last().runId }).isTrue()

        val expiryOnly = statusService.runs(catalog, task = MaintenanceTask.EXPIRY, before = null, limit = 10)
        assertThat(expiryOnly.runs).hasSize(3)
        assertThat(expiryOnly.runs.all { it.task == MaintenanceTask.EXPIRY }).isTrue()

        // Purge removes only the ancient row.
        val purged = runStore.purge(catalog, retentionSeconds = 3600L)
        assertThat(purged).isEqualTo(1)
        assertThat(runStore.history(catalog, task = null, before = null, limit = 20)).hasSize(5)
    }

    @Test
    fun `OffsetStore enforces monotonicity, multi-hop lineage release, and enriched listAll`() {
        val (catalog, _) = freshCatalog("off")
        val store = MetadataDbOffsetStore(db)
        seedNamespace(catalog, 1L, "analytics")

        // Replacement chain: A (created 1, dropped 2) -> B (created 2, dropped 3) -> C (created 3, live).
        val uuidA = UUID.randomUUID()
        val uuidB = UUID.randomUUID()
        val uuidC = UUID.randomUUID()
        val unknownUuid = UUID.randomUUID()
        seedTable(catalog, 1L, 10L, uuidA, "events", createdSnapshot = 1L, droppedSnapshot = 2L)
        seedTable(catalog, 1L, 11L, uuidB, "events", createdSnapshot = 2L, droppedSnapshot = 3L, replacedTableId = 10L)
        seedTable(
            catalog,
            1L,
            12L,
            uuidC,
            "events",
            createdSnapshot = 3L,
            droppedSnapshot = null,
            replacedTableId = 11L,
        )

        // Validation on consumerId length.
        assertThatThrownBy { store.upsert(catalog, "", uuidA, 1L) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { store.upsert(catalog, "c".repeat(129), uuidA, 1L) }
            .isInstanceOf(HoglakeException.Validation::class.java)

        // Upsert, idempotent equal re-commit, advance, regression.
        assertThat(store.upsert(catalog, "c1", uuidA, 1L)?.committedSnapshot).isEqualTo(1L)
        assertThat(store.upsert(catalog, "c1", uuidA, 1L)?.committedSnapshot).isEqualTo(1L)
        assertThat(store.upsert(catalog, "c1", uuidA, 2L)?.committedSnapshot).isEqualTo(2L)
        assertThat(store.upsert(catalog, "c1", uuidA, 1L)).isNull()

        // Seed c1 on B as well, and a second consumer c2 on A and B.
        store.upsert(catalog, "c1", uuidB, 2L)
        store.upsert(catalog, "c2", uuidA, 1L)
        store.upsert(catalog, "c2", uuidB, 2L)

        // Committing c1 on C BELOW C.created_snapshot (snapshot 2 < 3) must NOT release A or B.
        store.upsertAndReleaseAncestors(catalog, "c1", uuidC, 2L)
        assertThat(store.find(catalog, "c1", uuidA)).isNotNull()
        assertThat(store.find(catalog, "c1", uuidB)).isNotNull()

        // Regression via upsertAndReleaseAncestors throws CommitConflict without releasing anything.
        assertThatThrownBy { store.upsertAndReleaseAncestors(catalog, "c1", uuidC, 1L) }
            .isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Committing c1 on C AT C.created_snapshot (3 >= 3) releases BOTH A and B for c1 ONLY!
        val committed = store.upsertAndReleaseAncestors(catalog, "c1", uuidC, 3L)
        assertThat(committed.committedSnapshot).isEqualTo(3L)
        assertThat(store.find(catalog, "c1", uuidA)).isNull()
        assertThat(store.find(catalog, "c1", uuidB)).isNull()
        assertThat(store.find(catalog, "c2", uuidA)).isNotNull()
        assertThat(store.find(catalog, "c2", uuidB)).isNotNull()

        // Now c2 directly upserts C at snapshot 4 without commit-path release -> forward sweep
        // (with batchSize = 1 to prove multi-batch pagination!) releases c2's A & B!
        store.upsert(catalog, "c2", uuidC, 4L)
        val released = store.releaseSupersededOffsets(catalog, batchSize = 1)
        assertThat(released).isEqualTo(2)
        assertThat(store.list(catalog, "c2").map { it.tableUuid }).containsExactly(uuidC)

        // Also insert an offset on an unknown UUID and verify listAll enrichment & ordering.
        store.upsert(catalog, "c1", unknownUuid, 1L)
        val all = store.listAll(catalog)
        assertThat(all).hasSize(3)
        val c1Rows = all.filter { it.consumerId == "c1" }
        assertThat(c1Rows[0].namespace).isEqualTo("analytics")
        assertThat(c1Rows[0].tableName).isEqualTo("events")
        assertThat(c1Rows[0].tableDropped).isFalse()
        assertThat(c1Rows[1].namespace).isNull()
        assertThat(c1Rows[1].tableName).isNull()
        assertThat(c1Rows[1].tableUuid).isEqualTo(unknownUuid)
    }

    @Test
    fun `UploadBackend claim, namespace fence, renew, abandon, and scheduleExpired behave identically`() {
        val (catalog, dataPath) = freshCatalog("upl")
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        val containment = NamespaceContainment(field = "team_id", value = 42L)
        seedNamespace(catalog, 7L, "team42", containment = containment)

        val uploads = MetadataDbUploadBackend(db, ledgerRetentionSeconds = 3600L)
        val owner = UUID.randomUUID()
        val id1 = UUID.randomUUID()
        val prefix = "$dataPath/data/team42/events"

        // Fence mismatch refused with Forbidden.
        assertThatThrownBy {
            uploads.claim(
                catalog = catalog,
                id = id1,
                owner = owner,
                prefix = prefix,
                kind = "data",
                namespaceFence = NamespaceFence(7L, NamespaceContainment("team_id", 99L)),
            )
        }.isInstanceOf(HoglakeException.Forbidden::class.java)

        // Matching fence succeeds.
        val c1 =
            uploads.claim(
                catalog = catalog,
                id = id1,
                owner = owner,
                prefix = prefix,
                kind = "data",
                namespaceFence = NamespaceFence(7L, containment),
            )
        assertThat(c1.state).isEqualTo("active")
        assertThat(c1.path).startsWith("$prefix/")

        // Idempotent replay with same identity returns identical claim.
        val replay = uploads.claim(catalog, id1, owner, prefix, "data", NamespaceFence(7L, containment))
        assertThat(replay.path).isEqualTo(c1.path)

        // Reuse with different owner -> CommitConflict.
        assertThatThrownBy {
            uploads.claim(catalog, id1, UUID.randomUUID(), prefix, "data", null)
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Second claim + renew + abandon.
        val id2 = UUID.randomUUID()
        val c2 = uploads.claim(catalog, id2, owner, prefix, "delete", null)
        assertThat(uploads.renew(catalog, owner)).isEqualTo(2)
        assertThat(uploads.abandon(catalog, owner, listOf(c2.path))).isEqualTo(1)
        assertThat(uploads.renew(catalog, owner)).isEqualTo(1)

        // Expire c1 directly in DB and run scheduleExpired: fences c1 + queues BOTH c1 (expired) and c2 (abandoned).
        val past = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS)
        db.writeBatch(catalog, "expire-c1") {
            execute(
                "UPDATE hog_upload SET expires_at = :past WHERE catalog_id = :cid AND upload_id = :id",
                mapOf("cid" to cid, "id" to d.bindUuid(id1), "past" to past),
            )
        }
        val swept = uploads.scheduleExpired(catalog, limit = 10)
        assertThat(swept).isEqualTo(2)

        // Re-running immediately sweeps 0 because both tombstones are resting (retention = 3600s).
        assertThat(uploads.scheduleExpired(catalog, limit = 10)).isEqualTo(0)

        // Both paths landed in hog_file_removal with reason = 'trino_upload'.
        val queued =
            db.query(
                catalog,
                "SELECT path, file_kind, reason FROM hog_file_removal WHERE catalog_id = :cid ORDER BY path",
                mapOf("cid" to cid),
            ).rows.map { Triple(it.string("path"), it.string("file_kind"), it.string("reason")) }
        assertThat(queued).containsExactlyInAnyOrder(
            Triple(c1.path, "data", "trino_upload"),
            Triple(c2.path, "delete", "trino_upload"),
        )
    }

    @Test
    fun `ViewBackend create, replace, fold-collision, budget, listPage, rename, and drop behave identically`() {
        val (catalog, _) = freshCatalog("vw")
        val containment = NamespaceContainment(field = "team_id", value = 7L)
        seedNamespace(catalog, 1L, "ns1", containment = containment)
        seedTable(catalog, 1L, 50L, UUID.randomUUID(), "Orders", createdSnapshot = 1L)

        val fence = NamespaceFence(1L, containment)
        val views = MetadataDbViewBackend(db, CollidingNames(refuse = true))

        // Table-vs-view fold collision refused when CollidingNames.refuse = true.
        assertThatThrownBy {
            views.create(catalog, "ns1", "orders", "SELECT 1", namespaceFence = fence)
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)

        // Create view v1.
        val v1 =
            views.create(
                catalog = catalog,
                namespace = "ns1",
                name = "ActiveUsers",
                sql = "SELECT id FROM users WHERE active = true",
                dialect = "trino",
                author = "alice",
                message = "create v1",
                namespaceFence = fence,
            )
        assertThat(v1.name).isEqualTo("ActiveUsers")
        assertThat(v1.createdSnapshotId).isNotNull()

        // Case-folded duplicate refused.
        assertThatThrownBy {
            views.create(catalog, "ns1", "activeusers", "SELECT 2", namespaceFence = fence)
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)

        // Case-insensitive get + response budget enforcement.
        val fetched = views.get(catalog, "ns1", "activeusers", namespaceFence = fence)
        assertThat(fetched.viewUuid).isEqualTo(v1.viewUuid)
        assertThat(fetched.sql).isEqualTo(v1.sql)

        assertThatThrownBy {
            views.get(catalog, "ns1", "activeusers", namespaceFence = fence, maxResponseBytes = 105)
        }.isInstanceOf(HoglakeException.BackendResultTooLarge::class.java)

        // Wrong namespace fence on read returns NotFound.
        assertThatThrownBy {
            views.get(
                catalog,
                "ns1",
                "activeusers",
                namespaceFence = NamespaceFence(1L, NamespaceContainment("team_id", 999L)),
            )
        }.isInstanceOf(HoglakeException.NotFound::class.java)

        // Replace with wrong expectedViewUuid or expectedDialect -> CommitConflict.
        assertThatThrownBy {
            views.create(
                catalog = catalog,
                namespace = "ns1",
                name = "ActiveUsers",
                sql = "SELECT 2",
                replace = true,
                expectedViewUuid = UUID.randomUUID(),
                namespaceFence = fence,
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        assertThatThrownBy {
            views.create(
                catalog = catalog,
                namespace = "ns1",
                name = "ActiveUsers",
                sql = "SELECT 2",
                dialect = "spark",
                replace = true,
                expectedDialect = "duckdb",
                namespaceFence = fence,
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Replace with matching expectations succeeds and mints a new viewId & viewUuid.
        val v1Replaced =
            views.create(
                catalog = catalog,
                namespace = "ns1",
                name = "ActiveUsers",
                sql = "SELECT 2",
                dialect = "trino",
                replace = true,
                expectedViewUuid = v1.viewUuid,
                expectedDialect = "trino",
                namespaceFence = fence,
            )
        assertThat(v1Replaced.viewId).isGreaterThan(v1.viewId)
        assertThat(v1Replaced.viewUuid).isNotEqualTo(v1.viewUuid)

        // Create two more views to test list & listPage (with keyset + maxResponseBytes).
        views.create(catalog, "ns1", "BetaView", "SELECT 'b'", namespaceFence = fence)
        views.create(catalog, "ns1", "GammaView", "SELECT '" + "x".repeat(400) + "'", namespaceFence = fence)

        assertThat(views.list(catalog, "ns1", fence).map { it.name })
            .containsExactly("ActiveUsers", "BetaView", "GammaView")

        val p1 = views.listPage(catalog, "ns1", after = null, limit = 2, namespaceFence = fence)
        assertThat(p1.views.map { it.name }).containsExactly("ActiveUsers", "BetaView")
        assertThat(p1.hasMore).isTrue()
        assertThat(p1.nextAfter).isEqualTo("BetaView")

        val p2 = views.listPage(catalog, "ns1", after = p1.nextAfter, limit = 2, namespaceFence = fence)
        assertThat(p2.views.map { it.name }).containsExactly("GammaView")
        assertThat(p2.hasMore).isFalse()

        // Budgeted listPage fits leading views in one snapshot and stops before oversized GammaView.
        val partialBudgeted =
            views.listPage(
                catalog = catalog,
                namespace = "ns1",
                after = null,
                limit = 10,
                namespaceFence = fence,
                maxResponseBytes = 350,
            )
        assertThat(partialBudgeted.views.map { it.name }).containsExactly("ActiveUsers", "BetaView")
        assertThat(partialBudgeted.hasMore).isTrue()
        assertThat(partialBudgeted.nextAfter).isEqualTo("BetaView")

        // Oversized entry budget check on listPage skips the oversized entry cleanly when reached.
        val budgeted =
            views.listPage(
                catalog = catalog,
                namespace = "ns1",
                after = "BetaView",
                limit = 10,
                namespaceFence = fence,
                maxResponseBytes = 200,
            )
        assertThat(budgeted.views).isEmpty()
        assertThat(budgeted.hasMore).isFalse()

        // Rename (including case-only rename!) and no-op rename.
        val sameCase = views.rename(catalog, "ns1", "BetaView", "BetaView", namespaceFence = fence)
        assertThat(sameCase.name).isEqualTo("BetaView")

        val caseRenamed = views.rename(catalog, "ns1", "BetaView", "betaview", namespaceFence = fence)
        assertThat(caseRenamed.name).isEqualTo("betaview")
        assertThat(views.get(catalog, "ns1", "betaview", fence).name).isEqualTo("betaview")

        // Rename refused before mutating when maxResponseBytes is exceeded.
        assertThatThrownBy {
            views.rename(catalog, "ns1", "GammaView", "GammaView2", namespaceFence = fence, maxResponseBytes = 150)
        }.isInstanceOf(HoglakeException.BackendResultTooLarge::class.java)
        assertThat(views.get(catalog, "ns1", "GammaView", fence).name).isEqualTo("GammaView")

        // Drop requires author/message, honors expectedViewUuid, and removes view.
        assertThatThrownBy {
            views.drop(catalog, "ns1", "betaview", author = null, message = null, namespaceFence = fence)
        }.isInstanceOf(HoglakeException.Validation::class.java)

        assertThatThrownBy {
            views.drop(
                catalog,
                "ns1",
                "betaview",
                author = "alice",
                message = "drop",
                expectedViewUuid = UUID.randomUUID(),
                namespaceFence = fence,
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        val dropped =
            views.drop(
                catalog = catalog,
                namespace = "ns1",
                name = "betaview",
                author = "alice",
                message = "drop betaview",
                expectedViewUuid = caseRenamed.viewUuid,
                namespaceFence = fence,
            )
        assertThat(dropped.droppedObjectUuid).isEqualTo(caseRenamed.viewUuid)
        assertThatThrownBy { views.get(catalog, "ns1", "betaview", fence) }
            .isInstanceOf(HoglakeException.NotFound::class.java)
    }
}
