package com.posthog.hoglake.service

import com.posthog.hoglake.hydrator.CatalogColumn
import com.posthog.hoglake.hydrator.FooterHydration
import com.posthog.hoglake.hydrator.FooterResolution
import com.posthog.hoglake.hydrator.HydratorRehydrateExecutor
import com.posthog.hoglake.hydrator.HydratorRehydrateStorage
import com.posthog.hoglake.hydrator.RequeueOutcome
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ExpiryResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.RehydrateResult
import com.posthog.hoglake.model.RetirementResult
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.PartialResult
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.parquet.hadoop.metadata.BlockMetaData
import org.apache.parquet.hadoop.metadata.FileMetaData
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class MaintenancePhase2BUnificationTest {
    @Test
    fun `ExpiryFloorPlan respects time, head, batch, consumer floor, and overflow bounds`() {
        val byBatch =
            ExpiryFloorPlan.compute(
                earliestSnapshotId = 10,
                headSnapshotId = 100,
                batchSize = 20,
                firstFresh = 80,
                minOffset = null,
            )
        assertThat(byBatch).isEqualTo(ExpiryFloorPlan(30, null, true))

        val pinned =
            ExpiryFloorPlan.compute(
                earliestSnapshotId = 10,
                headSnapshotId = 100,
                batchSize = 50,
                firstFresh = 80,
                minOffset = "c1" to 10L,
            )
        assertThat(pinned).isEqualTo(ExpiryFloorPlan(10, "c1", false))

        val unpinnedHead =
            ExpiryFloorPlan.compute(
                earliestSnapshotId = 10,
                headSnapshotId = 10,
                batchSize = 50,
                firstFresh = null,
                minOffset = "c1" to 10L,
            )
        assertThat(unpinnedHead).isEqualTo(ExpiryFloorPlan(10, null, false))

        val overflowSafe =
            ExpiryFloorPlan.compute(
                earliestSnapshotId = Long.MAX_VALUE - 5,
                headSnapshotId = Long.MAX_VALUE,
                batchSize = 100,
                firstFresh = null,
                minOffset = null,
            )
        assertThat(overflowSafe).isEqualTo(ExpiryFloorPlan(Long.MAX_VALUE, null, true))
    }

    @Test
    fun `ExpiryExecutor runs phase B unconditionally and preserves partial result on advance failure`() {
        val registry = SimpleMeterRegistry()
        Metrics.bind(registry)
        try {
            var afterCalled = false
            val storage =
                object : ExpiryStorage<String> {
                    override fun recorded(
                        catalog: String,
                        trigger: MaintenanceTrigger,
                        block: () -> ExpiryResult,
                    ) = block()

                    override fun prepare(catalog: String) = "ctx" to 5L

                    override fun advanceFloor(
                        catalog: String,
                        context: String,
                        batchSize: Int,
                    ) = ExpiryAdvanceAttempt.Failed(IllegalStateException("db blip"), halvings = 2)

                    override fun purge(
                        catalog: String,
                        context: String,
                        knownFloor: Long,
                    ) = ExpiryPurgeOutcome(dataRows = 7, deleteRows = 3, pages = 2, floor = 5)

                    override fun onAfterSweep(
                        catalog: String,
                        trigger: MaintenanceTrigger,
                        arrivedNanos: Long,
                        result: ExpiryResult,
                    ) {
                        afterCalled = true
                    }
                }

            assertThatThrownBy {
                ExpiryExecutor.runOnce(storage, "cat", 100, MaintenanceTrigger.MANUAL)
            }.isInstanceOf(PartialResult::class.java)
                .satisfies({ ex ->
                    val partial = (ex as PartialResult).partial as ExpiryResult
                    assertThat(partial.dataFilesPurged).isEqualTo(7)
                    assertThat(partial.deleteFilesQueued).isEqualTo(3)
                    assertThat(partial.newEarliestSnapshotId).isEqualTo(5)
                    assertThat(partial.advanceHalvings).isEqualTo(2)
                })
            assertThat(afterCalled).isFalse()
            assertThat(
                registry.find("hoglake_expiry_advance_failures_total").tag("catalog", "cat").counter()?.count(),
            ).isEqualTo(1.0)
        } finally {
            Metrics.clear()
        }
    }

    @Test
    fun `ExpiryExecutor unwraps HoglakeException advance failures and triggers onAfterSweep on success`() {
        var afterResult: ExpiryResult? = null
        val conflictStorage =
            object : ExpiryStorage<Unit> {
                override fun recorded(
                    catalog: String,
                    trigger: MaintenanceTrigger,
                    block: () -> ExpiryResult,
                ) = block()

                override fun prepare(catalog: String) = Unit to 1L

                override fun advanceFloor(
                    catalog: String,
                    context: Unit,
                    batchSize: Int,
                ): ExpiryAdvanceAttempt = throw HoglakeException.CommitConflict("floor moved")

                override fun purge(
                    catalog: String,
                    context: Unit,
                    knownFloor: Long,
                ) = ExpiryPurgeOutcome(floor = 1L)
            }
        assertThatThrownBy {
            ExpiryExecutor.runOnce(conflictStorage, "cat", 10, MaintenanceTrigger.MANUAL)
        }.isExactlyInstanceOf(HoglakeException.CommitConflict::class.java)

        val okStorage =
            object : ExpiryStorage<Unit> {
                override fun recorded(
                    catalog: String,
                    trigger: MaintenanceTrigger,
                    block: () -> ExpiryResult,
                ) = block()

                override fun prepare(catalog: String) = Unit to 1L

                override fun advanceFloor(
                    catalog: String,
                    context: Unit,
                    batchSize: Int,
                ) = ExpiryAdvanceAttempt.Succeeded(ExpiryAdvanceOutcome(3, 4, null, 1))

                override fun purge(
                    catalog: String,
                    context: Unit,
                    knownFloor: Long,
                ) = ExpiryPurgeOutcome(dataRows = 2, deleteRows = 1, pages = 1, floor = 4)

                override fun onAfterSweep(
                    catalog: String,
                    trigger: MaintenanceTrigger,
                    arrivedNanos: Long,
                    result: ExpiryResult,
                ) {
                    afterResult = result
                }
            }
        val res = ExpiryExecutor.runOnce(okStorage, "cat", 10, MaintenanceTrigger.MANUAL)
        assertThat(res.snapshotsExpired).isEqualTo(3)
        assertThat(res.dataFilesQueued).isEqualTo(2)
        assertThat(afterResult).isEqualTo(res)
    }

    @Test
    fun `RetirementExecutor wraps PartialResult only when batches committed`() {
        val registry = SimpleMeterRegistry()
        Metrics.bind(registry)
        try {
            val zeroBatchStorage =
                object : RetirementStorage {
                    override fun recorded(
                        catalog: String,
                        trigger: MaintenanceTrigger,
                        block: () -> RetirementResult,
                    ) = block()

                    override fun sweep(catalog: String): RetirementResult =
                        throw RetirementSweepFailure(
                            IllegalStateException("before first batch"),
                            RetirementResult(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2),
                        )
                }
            assertThatThrownBy {
                RetirementExecutor.runOnce(zeroBatchStorage, "cat", MaintenanceTrigger.MANUAL)
            }.isExactlyInstanceOf(IllegalStateException::class.java)

            val partialStorage =
                object : RetirementStorage {
                    override fun recorded(
                        catalog: String,
                        trigger: MaintenanceTrigger,
                        block: () -> RetirementResult,
                    ) = block()

                    override fun sweep(catalog: String): RetirementResult =
                        throw RetirementSweepFailure(
                            IllegalStateException("mid-sweep"),
                            RetirementResult(1, 5, 2, 7, 1, 0, 0, 0, 0, 0, 1),
                        )
                }
            assertThatThrownBy {
                RetirementExecutor.runOnce(partialStorage, "cat", MaintenanceTrigger.MANUAL)
            }.isInstanceOf(PartialResult::class.java)
                .satisfies({ ex ->
                    val partial = (ex as PartialResult).partial as RetirementResult
                    assertThat(partial.batches).isEqualTo(1)
                    assertThat(partial.rowsRetired).isEqualTo(5)
                })
        } finally {
            Metrics.clear()
        }
    }

    @Test
    fun `HydratorRehydrateExecutor validates namespace-table pairing and runs post-requeue hook`() {
        var hookScope: Long? = null
        val storage =
            object : HydratorRehydrateStorage<Long?> {
                override fun recorded(
                    catalog: String,
                    trigger: MaintenanceTrigger,
                    block: () -> RehydrateResult,
                ) = block()

                override fun requeueFailed(
                    catalog: String,
                    namespace: String?,
                    table: String?,
                ) = RequeueOutcome(requeued = 4, scope = if (table != null) 42L else null)

                override fun onAfterRequeue(
                    catalog: String,
                    scope: Long?,
                ) {
                    hookScope = scope
                }
            }

        assertThatThrownBy {
            HydratorRehydrateExecutor.rehydrateFailed(storage, "cat", "ns", null)
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(hookScope).isNull()

        val result = HydratorRehydrateExecutor.rehydrateFailed(storage, "cat", "ns", "tbl")
        assertThat(result.requeued).isEqualTo(4)
        assertThat(hookScope).isEqualTo(42L)

        var catalogHookCalled = false
        var catalogHookScope: Long? = 99L
        val nullableScopeStorage =
            object : HydratorRehydrateStorage<Long?> {
                override fun recorded(
                    catalog: String,
                    trigger: MaintenanceTrigger,
                    block: () -> RehydrateResult,
                ) = block()

                override fun requeueFailed(
                    catalog: String,
                    namespace: String?,
                    table: String?,
                ): RequeueOutcome<Long?> = RequeueOutcome(requeued = 2, scope = null)

                override fun onAfterRequeue(
                    catalog: String,
                    scope: Long?,
                ) {
                    catalogHookCalled = true
                    catalogHookScope = scope
                }
            }
        assertThat(HydratorRehydrateExecutor.rehydrateFailed(nullableScopeStorage, "cat", null, null).requeued)
            .isEqualTo(2)
        assertThat(catalogHookCalled).isTrue()
        assertThat(catalogHookScope).isNull()
    }

    @Test
    fun `FooterHydration detects registration mismatch and binds columns by field id presence`() {
        val idSchema: MessageType =
            Types.buildMessage()
                .optional(PrimitiveType.PrimitiveTypeName.INT64).id(1).named("id")
                .named("root")
        val block = BlockMetaData().apply { rowCount = 10L }
        val footer = ParquetMetadata(FileMetaData(idSchema, emptyMap(), "test"), listOf(block))

        val mismatch =
            FooterHydration.resolve(
                footer = footer,
                path = "s3://bucket/a.parquet",
                recordCount = 99L,
                fileSizeBytes = 1024L,
                minFileBytes = 0L,
                prefixFieldId = null,
                loadPrefixValue = { null },
                loadColumns = { error("must not load columns on record count mismatch") },
            )
        assertThat(mismatch).isEqualTo(
            FooterResolution.RegistrationMismatch(missingFieldIds = false, footerRows = 10L, expectedRows = 99L),
        )

        var sawUsesFieldIds: Boolean? = null
        val resolved =
            FooterHydration.resolve(
                footer = footer,
                path = "s3://bucket/a.parquet",
                recordCount = 10L,
                fileSizeBytes = 100L,
                minFileBytes = 500L,
                prefixFieldId = null,
                loadPrefixValue = { null },
                loadColumns = { usesFieldIds ->
                    sawUsesFieldIds = usesFieldIds
                    listOf(CatalogColumn(fieldId = 1L, name = "id", type = ColType.LONG, decimalScale = null))
                },
            )
        assertThat(sawUsesFieldIds).isTrue()
        assertThat(resolved).isInstanceOf(FooterResolution.Resolved::class.java)
        val r = resolved as FooterResolution.Resolved
        assertThat(r.belowFloor).isTrue()
        assertThat(r.missingFieldIds).isFalse()
    }
}
