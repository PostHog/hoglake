package com.posthog.hoglake.service

import com.posthog.hoglake.model.CatalogOptions
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceBacklog
import com.posthog.hoglake.model.MaintenanceRun
import com.posthog.hoglake.model.MaintenanceRunStatus
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant

/**
 * Unit tests pinning the shared business logic owned by [OptionsService],
 * [MaintenanceStatusService], and [CleanupDrainExecutor] over backend-agnostic
 * storage adapters.
 */
class MaintenanceAdaptersUnificationTest {
    @Test
    fun `OptionsService enforces shared validation and narrowing metadata check via OptionsStorage`() {
        var stored = CatalogOptions(snapshotRetentionSeconds = 3600L, consumerFloor = false, earliestSnapshotId = 1L)
        val storage =
            object : OptionsStorage {
                override fun get(catalog: String): CatalogOptions = stored

                override fun patch(
                    catalog: String,
                    snapshotRetentionSeconds: PatchField<Long>,
                    consumerFloor: Boolean?,
                    validateNarrowing: () -> Unit,
                ): CatalogOptions {
                    if (snapshotRetentionSeconds is PatchField.Set) {
                        val next = snapshotRetentionSeconds.value
                        val current = stored.snapshotRetentionSeconds
                        if (next != null && (current == null || next < current)) {
                            validateNarrowing()
                        }
                        stored = stored.copy(snapshotRetentionSeconds = next)
                    }
                    if (consumerFloor != null) {
                        stored = stored.copy(consumerFloor = consumerFloor)
                    }
                    return stored
                }
            }
        val service = OptionsService(storage)

        // Non-positive retention is refused before touching storage.
        assertThatThrownBy {
            service.patch("cat", PatchField.Set(0L), null, "op", "bad")
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("positive")

        // Narrowing retention without author/message is refused via shared requireOperationMetadata.
        assertThatThrownBy {
            service.patch("cat", PatchField.Set(1800L), null, null, null)
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(service.get("cat").snapshotRetentionSeconds).isEqualTo(3600L)

        // Raising retention succeeds without attribution.
        val raised = service.patch("cat", PatchField.Set(7200L), true, null, null)
        assertThat(raised.snapshotRetentionSeconds).isEqualTo(7200L)
        assertThat(raised.consumerFloor).isTrue()

        // Narrowing with attribution succeeds.
        val narrowed = service.patch("cat", PatchField.Set(600L), null, "alice", "tighten")
        assertThat(narrowed.snapshotRetentionSeconds).isEqualTo(600L)
    }

    @Test
    fun `MaintenanceStatusService observes median cadence, respects looplessTasks, and paginates runs`() {
        val now = Instant.now()
        val recentRuns = listOf(now.minusSeconds(10), now.minusSeconds(70), now.minusSeconds(130))
        val staleRuns = listOf(now.minusSeconds(500), now.minusSeconds(560), now.minusSeconds(620))
        val run1 =
            MaintenanceRun(
                runId = 2L,
                catalog = "cat",
                taskName = MaintenanceTask.CLEANUP.wire,
                trigger = MaintenanceTrigger.LOOP,
                startedAt = now.minusSeconds(10),
                finishedAt = now.minusSeconds(9),
                status = MaintenanceRunStatus.OK,
                error = null,
                resultJson = "{}",
            )
        val run2 = run1.copy(runId = 1L, startedAt = now.minusSeconds(70), finishedAt = now.minusSeconds(69))
        val storage =
            object : MaintenanceStatusStorage {
                override val looplessTasks = setOf(MaintenanceTask.REINDEX, MaintenanceTask.HYDRATOR)

                override fun readCatalogStatus(
                    catalog: String,
                    smallFileThresholdBytes: Long,
                ) = CatalogMaintenanceSnapshot(
                    catalog = catalog,
                    retentionSeconds = 86400L,
                    consumerFloor = true,
                    earliestSnapshotId = 10L,
                    headSnapshotId = 25L,
                    pendingFiles = 3L,
                    failedFiles = 1L,
                    queuedRemovals = 4L,
                    oldestQueuedAt = now.minusSeconds(120),
                    smallFiles = 7L,
                    lastRuns = mapOf(MaintenanceTask.CLEANUP to run1),
                    loopRuns =
                        mapOf(
                            MaintenanceTask.CLEANUP to recentRuns,
                            MaintenanceTask.EXPIRY to staleRuns,
                        ),
                )

                override fun readCatalogRuns(
                    catalog: String,
                    task: MaintenanceTask?,
                    before: Long?,
                    limitPlusOne: Int,
                ): List<MaintenanceRun> = listOf(run1, run2).take(limitPlusOne)
            }

        val backend =
            MaintenanceStatusService.forStorage(
                storage = storage,
                expiryIntervalMs = 60_000L,
                cleanupIntervalMs = 60_000L,
                compactionIntervalMs = 120_000L,
                retirementIntervalMs = 300_000L,
                smallFileThresholdBytes = 1024L,
            )

        val status = backend.status("cat")
        val byTask = status.tasks.associateBy { it.task }
        assertThat(byTask.getValue(MaintenanceTask.HYDRATOR).loopIntervalMs).isNull()
        assertThat(byTask.getValue(MaintenanceTask.HYDRATOR).loop).isNull()
        assertThat(byTask.getValue(MaintenanceTask.REINDEX).loopIntervalMs).isNull()
        assertThat(byTask.getValue(MaintenanceTask.REINDEX).loop).isNull()
        assertThat(byTask.getValue(MaintenanceTask.CLEANUP).loop?.intervalMs).isEqualTo(60_000L)
        assertThat(byTask.getValue(MaintenanceTask.EXPIRY).loop?.intervalMs).isNull()
        assertThat(
            (byTask.getValue(MaintenanceTask.CLEANUP).backlog as MaintenanceBacklog.CleanupBacklog).queuedRemovals,
        )
            .isEqualTo(4L)

        val page = backend.runs("cat", MaintenanceTask.CLEANUP, before = null, limit = 1)
        assertThat(page.runs.map { it.runId }).containsExactly(2L)
        assertThat(page.hasMore).isTrue()
        assertThatThrownBy { backend.runs("cat", null, null, limit = 0) }
            .isInstanceOf(HoglakeException.Validation::class.java)
    }

    @Test
    fun `CleanupDrainExecutor handles prefix checks, live refs, staging probes, and registered-after-delete`() {
        val bulkRows =
            mutableListOf(
                CleanupEntry(1L, "s3://bucket/cat/data/ok.parquet", "snapshot_expiry"),
                CleanupEntry(2L, "s3://bucket/cat/data/ref.parquet", "snapshot_expiry"),
                CleanupEntry(3L, "s3://bucket/other/escape.parquet", "snapshot_expiry"),
                CleanupEntry(4L, "s3://bucket/cat/data/raced.parquet", "snapshot_expiry"),
            )
        val stagingRows =
            mutableListOf(
                CleanupEntry(5L, "s3://bucket/cat/data/gone.parquet", "compaction_staging"),
            )
        val deletedBulk = mutableListOf<String>()
        val deletedStaging = mutableListOf<String>()
        val seenBulkAfterIds = mutableListOf<Long>()
        val seenStagingAfterIds = mutableListOf<Long>()

        val objects =
            object : RemovalStore(
                endpoint = "http://127.0.0.1:1",
                region = "us-east-1",
                accessKey = "k",
                secretKey = "s",
                pathStyle = true,
            ) {
                override fun deleteBatch(paths: Collection<String>): Map<String, String> {
                    deletedBulk += paths
                    return emptyMap()
                }

                override fun deleteIfExists(pathUri: String): Outcome {
                    deletedStaging += pathUri
                    return Outcome.MISSING
                }
            }

        val storage =
            object : CleanupStorage {
                override fun claim(
                    worker: String,
                    want: Int,
                    staging: Boolean,
                    afterId: Long,
                ): List<CleanupEntry> {
                    if (staging) seenStagingAfterIds += afterId else seenBulkAfterIds += afterId
                    val src = if (staging) stagingRows else bulkRows
                    val taken = src.filter { it.removalId > afterId }.take(want)
                    src.removeAll(taken.toSet())
                    return taken
                }

                override fun releaseClaims(
                    worker: String,
                    ids: List<Long>,
                ) {}

                override fun referencedPaths(paths: List<String>): Set<String> =
                    setOf("s3://bucket/cat/data/ref.parquet")

                override fun settleSubBatch(
                    worker: String,
                    drainedByOutcome: Map<String, List<Long>>,
                    violations: List<CleanupEntry>,
                    failed: List<CleanupEntry>,
                    onMissedRows: (List<CleanupMissedRow>) -> Unit,
                ): CleanupSettleOutcome {
                    val deletedIds = drainedByOutcome["deleted"].orEmpty()
                    val absentIds = drainedByOutcome["absent"].orEmpty()
                    val missed =
                        if (4L in deletedIds) {
                            listOf(
                                CleanupMissedRow(
                                    removalId = 4L,
                                    path = "s3://bucket/cat/data/raced.parquet",
                                    drainedOutcome = "registered",
                                    claimedBy = null,
                                    attemptedOutcome = "deleted",
                                ),
                            )
                        } else {
                            emptyList()
                        }
                    if (missed.isNotEmpty()) onMissedRows(missed)
                    return CleanupSettleOutcome(
                        removed = (deletedIds.size - missed.size).toLong(),
                        missing = absentIds.size.toLong(),
                        missedSettleCount = missed.size.toLong(),
                        trueViolationIds = violations.map { it.removalId }.toSet(),
                        bumpedFailedIds = failed.map { it.removalId }.toSet(),
                    )
                }
            }

        val tally =
            CleanupDrainExecutor.drainArms(
                catalog = "cat",
                storage = storage,
                objects = objects,
                worker = "w1",
                batchSize = 10,
                subBatchSize = 2,
                stagingSubBatch = 10,
                handled = mutableSetOf(),
                dataPathPrefix = "s3://bucket/cat/",
                trackAfterIds = true,
            )

        assertThat(deletedBulk).containsExactlyInAnyOrder(
            "s3://bucket/cat/data/ok.parquet",
            "s3://bucket/cat/data/raced.parquet",
        )
        assertThat(deletedStaging).containsExactly("s3://bucket/cat/data/gone.parquet")
        assertThat(tally.removed).isEqualTo(1L)
        assertThat(tally.missing).isEqualTo(1L)
        // 1 live-referenced violation + 1 registered-after-delete invariant violation
        assertThat(tally.stillReferenced).isEqualTo(2L)
        assertThat(tally.objectsRemoved).isEqualTo(2L)
        assertThat(tally.settledElsewhere).isEqualTo(1L)
        // Both bulk and staging cursors advanced past each claimed sub-batch.
        assertThat(seenBulkAfterIds).containsExactly(0L, 2L, 4L)
        assertThat(seenStagingAfterIds).containsExactly(0L, 5L)
    }
}
