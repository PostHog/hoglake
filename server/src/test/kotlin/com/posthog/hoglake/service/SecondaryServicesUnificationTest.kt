package com.posthog.hoglake.service

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionLookupAggregates
import com.posthog.hoglake.model.PartitionLookupInvalidRequest
import com.posthog.hoglake.model.PartitionLookupUnavailable
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.PartitionSpecField
import com.posthog.hoglake.model.PartitionSpecSummary
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.observability.Audit
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

class SecondaryServicesUnificationTest {
    @Test
    fun `PartitionListingCodec decodes, filters, sorts, and paginates deterministically`() {
        val tableUuid = UUID.randomUUID()
        val fieldsBySpec =
            mapOf(
                1L to
                    listOf(
                        PartitionFieldLabels.Field(0, "team_id", "identity", null, 1L),
                    ),
            )
        val spec =
            PartitionSpecSummary(
                specId = 1L,
                fields = listOf(PartitionSpecField("team_id", "identity", null, 1L)),
            )
        val rows =
            listOf(
                PartitionListingCodec.RawGroup(1L, listOf("200"), 10, 5, 1000, 500, 1, 5, 100, 10L),
                PartitionListingCodec.RawGroup(1L, listOf(null), 2, 0, 200, 0, 0, 0, 20, 9L),
                PartitionListingCodec.RawGroup(2L, listOf("201"), 8, 4, 800, 400, 0, 4, 80, 11L),
            )

        val nullOnly =
            PartitionListingCodec.assembleListing(
                rows = rows,
                fieldsBySpec = fieldsBySpec,
                measured = true,
                spec = spec,
                sampledAt = null,
                sampleStarted = null,
                sampledSnapshotId = null,
                tableUuid = tableUuid,
                filters = listOf(PartitionListingService.Filter(0, "")),
                sort = PartitionListingService.SortColumn.PARTITION,
                descending = false,
                offset = 0,
                cappedLimit = 10,
            )
        assertThat(nullOnly.total).isEqualTo(1)
        assertThat(nullOnly.partitions.single().values.single().decoded).isNull()

        val prefixFiltered =
            PartitionListingCodec.assembleListing(
                rows = rows,
                fieldsBySpec = fieldsBySpec,
                measured = false,
                spec = spec,
                sampledAt = null,
                sampleStarted = null,
                sampledSnapshotId = null,
                tableUuid = tableUuid,
                filters = listOf(PartitionListingService.Filter(0, "20")),
                sort = PartitionListingService.SortColumn.DEBT,
                descending = true,
                offset = 0,
                cappedLimit = 1,
            )
        assertThat(prefixFiltered.total).isEqualTo(2)
        assertThat(prefixFiltered.staleSpecGroups).isEqualTo(1)
        assertThat(prefixFiltered.partitions).hasSize(1)
        assertThat(prefixFiltered.partitions.single().debtScore).isEqualTo(5)
        assertThat(prefixFiltered.partitions.single().recordCount).isNull()

        val summarized =
            PartitionListingCodec.summarizeSpec(
                PartitionSpec(1L, listOf(com.posthog.hoglake.model.PartitionFieldDef(1L, Transform.IDENTITY))),
                fieldsBySpec.getValue(1L),
            )
        assertThat(summarized.fields.single().field).isEqualTo("team_id")

        // A group lacking key_index (unpartitioned / shorter spec) must match NOTHING — even null filter (`0:`).
        val rowsWithUnpartitioned =
            rows + PartitionListingCodec.RawGroup(null, emptyList(), 1, 1, 10, 10, 0, 1, 1, 1L)
        val nullFilterExcludesMissingKey =
            PartitionListingCodec.assembleListing(
                rows = rowsWithUnpartitioned,
                fieldsBySpec = fieldsBySpec,
                measured = true,
                spec = spec,
                sampledAt = null,
                sampleStarted = null,
                sampledSnapshotId = null,
                tableUuid = tableUuid,
                filters = listOf(PartitionListingService.Filter(0, "")),
                sort = PartitionListingService.SortColumn.PARTITION,
                descending = false,
                offset = 0,
                cappedLimit = 10,
            )
        assertThat(nullFilterExcludesMissingKey.total).isEqualTo(1)
        assertThat(nullFilterExcludesMissingKey.partitions.single().values).hasSize(1)

        // ROWS and LAST_WRITTEN sorts with measured=false break ties deterministically by partition tuple.
        for (sortCol in listOf(
            PartitionListingService.SortColumn.ROWS,
            PartitionListingService.SortColumn.LAST_WRITTEN,
        )) {
            val unmeasured =
                PartitionListingCodec.assembleListing(
                    rows = rows,
                    fieldsBySpec = fieldsBySpec,
                    measured = false,
                    spec = spec,
                    sampledAt = null,
                    sampleStarted = null,
                    sampledSnapshotId = null,
                    tableUuid = tableUuid,
                    filters = emptyList(),
                    sort = sortCol,
                    descending = true,
                    offset = 0,
                    cappedLimit = 10,
                )
            assertThat(unmeasured.partitions.map { it.values.single().decoded })
                .containsExactly(null, "200", "201")
        }

        // Offset past the end returns an empty page while preserving total count.
        val pastEnd =
            PartitionListingCodec.assembleListing(
                rows = rows,
                fieldsBySpec = fieldsBySpec,
                measured = true,
                spec = spec,
                sampledAt = null,
                sampleStarted = null,
                sampledSnapshotId = null,
                tableUuid = tableUuid,
                filters = emptyList(),
                sort = PartitionListingService.SortColumn.PARTITION,
                descending = false,
                offset = 100,
                cappedLimit = 10,
            )
        assertThat(pastEnd.total).isEqualTo(3)
        assertThat(pastEnd.partitions).isEmpty()
    }

    @Test
    fun `PartitionLookupExecutor validates requests, snapshots, admission accounting, and cursor paging`() {
        assertThatThrownBy {
            PartitionLookupExecutor.validateRequest(0L, listOf("a"), null, 10, null)
        }.isInstanceOf(PartitionLookupInvalidRequest::class.java)

        assertThatThrownBy {
            PartitionLookupExecutor.validateRequest(1L, listOf("a"), null, 501, null)
        }.isInstanceOf(PartitionLookupInvalidRequest::class.java)

        assertThatThrownBy {
            PartitionLookupExecutor.resolveSnapshot(5L, null, headSnapshotId = 10L, earliestSnapshotId = 6L)
        }.isInstanceOf(HoglakeException.Expired::class.java)

        // Admission slot accounting: never release on busy/timeout/interrupted; release exactly once otherwise.
        val futureDeadline = System.nanoTime() + 5_000_000_000L
        val busyReleases = AtomicInteger(0)
        assertThatThrownBy {
            PartitionLookupExecutor.withAdmission(
                acquire = { false },
                release = { busyReleases.incrementAndGet() },
                deadline = futureDeadline,
            ) { Unit }
        }.isInstanceOf(PartitionLookupUnavailable::class.java)
            .hasMessageContaining("busy")
        assertThat(busyReleases.get()).isEqualTo(0)

        val timeoutReleases = AtomicInteger(0)
        val expiredDeadline = System.nanoTime() - 1_000_000L
        assertThatThrownBy {
            PartitionLookupExecutor.withAdmission(
                acquire = { false },
                release = { timeoutReleases.incrementAndGet() },
                deadline = expiredDeadline,
            ) { Unit }
        }.isInstanceOf(PartitionLookupUnavailable::class.java)
            .hasMessageContaining("time budget")
        assertThat(timeoutReleases.get()).isEqualTo(0)

        val interruptedReleases = AtomicInteger(0)
        try {
            assertThatThrownBy {
                PartitionLookupExecutor.withAdmission(
                    acquire = { throw InterruptedException("stop") },
                    release = { interruptedReleases.incrementAndGet() },
                    deadline = futureDeadline,
                ) { Unit }
            }.isInstanceOf(PartitionLookupUnavailable::class.java)
                .hasMessageContaining("busy")
            assertThat(Thread.currentThread().isInterrupted).isTrue()
            assertThat(interruptedReleases.get()).isEqualTo(0)
        } finally {
            Thread.interrupted()
        }

        val okReleases = AtomicInteger(0)
        val value =
            PartitionLookupExecutor.withAdmission(
                acquire = { true },
                release = { okReleases.incrementAndGet() },
                deadline = futureDeadline,
            ) { "ok" }
        assertThat(value).isEqualTo("ok")
        assertThat(okReleases.get()).isEqualTo(1)

        val throwReleases = AtomicInteger(0)
        assertThatThrownBy {
            PartitionLookupExecutor.withAdmission(
                acquire = { true },
                release = { throwReleases.incrementAndGet() },
                deadline = futureDeadline,
            ) { throw IllegalStateException("boom") }
        }.isInstanceOf(IllegalStateException::class.java)
        assertThat(throwReleases.get()).isEqualTo(1)

        val timeoutInBlockReleases = AtomicInteger(0)
        assertThatThrownBy {
            PartitionLookupExecutor.withAdmission(
                acquire = { true },
                release = { timeoutInBlockReleases.incrementAndGet() },
                deadline = expiredDeadline,
            ) { PartitionLookupExecutor.remainingMillis(expiredDeadline) }
        }.isInstanceOf(PartitionLookupUnavailable::class.java)
            .hasMessageContaining("time budget")
        assertThat(timeoutInBlockReleases.get()).isEqualTo(1)

        // Cursor validation: mismatch on limit, snapshot, or scope is refused.
        val tableUuid = UUID.randomUUID()
        val scope =
            PartitionLookupExecutor.computeAndVerifyScope(
                catalogKey = 1L,
                tableId = 10L,
                tableUuid = tableUuid,
                specId = 1L,
                values = listOf("a"),
                upper = 100L,
                at = 5L,
                effectiveLimit = 2,
                continuation = null,
            )
        val cursor = PartitionLookupCursor(5L, 20L, 100L, 2, scope).encode()
        val parsed = PartitionLookupExecutor.validateRequest(1L, listOf("a"), 5L, 2, cursor)
        assertThat(parsed.continuation?.after).isEqualTo(20L)

        assertThatThrownBy {
            PartitionLookupExecutor.validateRequest(1L, listOf("a"), 5L, 3, cursor)
        }.isInstanceOf(PartitionLookupInvalidRequest::class.java)
        assertThatThrownBy {
            PartitionLookupExecutor.validateRequest(1L, listOf("a"), 6L, 2, cursor)
        }.isInstanceOf(PartitionLookupInvalidRequest::class.java)
        assertThatThrownBy {
            PartitionLookupExecutor.computeAndVerifyScope(
                catalogKey = 1L,
                // different table
                tableId = 11L,
                tableUuid = tableUuid,
                specId = 1L,
                values = listOf("a"),
                upper = 100L,
                at = 5L,
                effectiveLimit = 2,
                continuation = parsed.continuation,
            )
        }.isInstanceOf(PartitionLookupInvalidRequest::class.java)

        // Response paging: full page -> last returned id; window exhausted -> lastExamined; done -> null.
        fun dataFile(id: Long) =
            DataFile(
                dataFileId = id,
                tableId = 10L,
                path = "s3://b/f$id.parquet",
                fileFormat = "PARQUET",
                recordCount = 1L,
                fileSizeBytes = 100L,
                footerSize = 12L,
                rowIdStart = 0L,
                statsState = StatsState.PROVIDED,
                beginSnapshot = 1L,
                specId = 1L,
                partitionValues = listOf("a"),
            )
        val aggs = PartitionLookupAggregates("not_computed", "not_requested", null)
        val fullPage =
            PartitionLookupExecutor.assembleResponse(
                at = 5L,
                tableUuid = tableUuid,
                specId = 1L,
                values = listOf("a"),
                upper = 100L,
                scope = scope,
                aggregates = aggs,
                pageFiles = listOf(dataFile(10L), dataFile(20L), dataFile(30L)),
                candidateCount = 3,
                candidateLimit = 50,
                lastExamined = 30L,
                effectiveLimit = 2,
            )
        assertThat(fullPage.files.map { it.dataFileId }).containsExactly(10L, 20L)
        assertThat(PartitionLookupCursor.parse(fullPage.nextCursor!!).after).isEqualTo(20L)

        val windowExhausted =
            PartitionLookupExecutor.assembleResponse(
                at = 5L,
                tableUuid = tableUuid,
                specId = 1L,
                values = listOf("a"),
                upper = 100L,
                scope = scope,
                aggregates = aggs,
                pageFiles = listOf(dataFile(10L)),
                candidateCount = 51,
                candidateLimit = 50,
                lastExamined = 99L,
                effectiveLimit = 2,
            )
        assertThat(windowExhausted.files.map { it.dataFileId }).containsExactly(10L)
        assertThat(PartitionLookupCursor.parse(windowExhausted.nextCursor!!).after).isEqualTo(99L)

        val donePage =
            PartitionLookupExecutor.assembleResponse(
                at = 5L,
                tableUuid = tableUuid,
                specId = 1L,
                values = listOf("a"),
                upper = 100L,
                scope = scope,
                aggregates = aggs,
                pageFiles = listOf(dataFile(10L)),
                candidateCount = 1,
                candidateLimit = 50,
                lastExamined = 10L,
                effectiveLimit = 2,
            )
        assertThat(donePage.nextCursor).isNull()
    }

    @Test
    fun `UploadProtocol validates kind, prefix containment, and claim identity`() {
        assertThatThrownBy { UploadProtocol.validateKind("bogus") }
            .isInstanceOf(HoglakeException.Validation::class.java)

        val (norm, path) = UploadProtocol.buildUploadTarget("s3://b/cat/sub/", "data", "s3://b/cat")
        assertThat(norm).isEqualTo("s3://b/cat/sub")
        assertThat(path).startsWith("s3://b/cat/sub/trino-upload/").endsWith(".parquet")

        assertThatThrownBy {
            UploadProtocol.buildUploadTarget("s3://b/other", "data", "s3://b/cat")
        }.isInstanceOf(HoglakeException.Validation::class.java)

        val owner = UUID.randomUUID()
        val claim = UploadClaim(UUID.randomUUID(), owner, norm, path, "data", "active", Instant.now())
        UploadProtocol.verifyClaimIdentity(claim, owner, norm, "data")
        assertThatThrownBy {
            UploadProtocol.verifyClaimIdentity(claim, UUID.randomUUID(), norm, "data")
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        // UploadProtocol.audited emits audit events for ok and failure outcomes.
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val auditLogger = org.slf4j.LoggerFactory.getLogger(Audit.LOGGER_NAME) as ch.qos.logback.classic.Logger
        auditLogger.addAppender(capture)
        try {
            UploadProtocol.audited("upload_claim", "cat") { "ok" }
            assertThatThrownBy {
                UploadProtocol.audited("upload_abandon", "cat") {
                    throw HoglakeException.Validation("bad")
                }
            }.isInstanceOf(HoglakeException.Validation::class.java)
        } finally {
            auditLogger.detachAppender(capture)
        }
        assertThat(capture.list.map { it.formattedMessage })
            .contains("upload_claim ok", "upload_abandon validation")
    }

    @Test
    fun `ViewProtocol validates create options and optimistic concurrency expectations`() {
        assertThatThrownBy {
            ViewProtocol.validateCreate("v", "SELECT 1", "trino", replace = false, UUID.randomUUID(), null)
        }.isInstanceOf(HoglakeException.Validation::class.java)

        val uuid = UUID.randomUUID()
        assertThatThrownBy {
            ViewProtocol.checkReplaceExpectations("ns", "v", uuid, "trino", uuid, "duckdb")
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        ViewProtocol.checkReplaceExpectations("ns", "v", uuid, "TRINO", uuid, "trino")
    }

    @Test
    fun `TableCreationProtocol computes write paths and validates publish files`() {
        val uuid = UUID.randomUUID()
        val plainNs = NamespaceInfo(1L, "default", null)
        assertThat(TableCreationProtocol.writePath("s3://b/cat", plainNs, uuid))
            .isEqualTo("s3://b/cat/data/$uuid/")

        val containedNs = NamespaceInfo(2L, "team_7", NamespaceContainment("team_id", 7L, null))
        assertThat(TableCreationProtocol.writePath("s3://b/cat", containedNs, uuid))
            .isEqualTo("s3://b/cat/data/team_7/$uuid/")

        val def = TableCreationDefinition("default", "events", listOf(ColumnDef("id", ColType.LONG)))
        TableCreationProtocol.validateDefinition(def)
        assertThatThrownBy {
            TableCreationProtocol.validateDefinition(def.copy(columns = emptyList()))
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            TableCreationProtocol.validateDefinition(def.copy(namespace = ""))
        }.isInstanceOf(HoglakeException.Validation::class.java)

        val outside = FileRegistration("s3://b/cat/other/f.parquet", 1, 10, footerSize = 4)
        assertThatThrownBy {
            TableCreationProtocol.validatePublishFiles(listOf(outside), "s3://b/cat/data/$uuid/")
        }.isInstanceOf(HoglakeException.Validation::class.java)

        val traversal = FileRegistration("s3://b/cat/data/$uuid/../escape.parquet", 1, 100, footerSize = 12)
        assertThatThrownBy {
            TableCreationProtocol.validatePublishFiles(listOf(traversal), "s3://b/cat/data/$uuid/")
        }.isInstanceOf(HoglakeException.Validation::class.java)
        TableCreationProtocol.validatePublishFiles(
            listOf(traversal),
            "s3://b/cat/data/$uuid/",
            checkPathStaysUnder = false,
        )

        var layoutChecked = false
        assertThatThrownBy {
            TableCreationProtocol.validateReplacementTarget(
                namespace = "default",
                tableName = "events",
                replacement = ReplacementTarget(expectedTableUuid = UUID.randomUUID(), readSnapshot = 1L),
                targetUuid = UUID.randomUUID(),
            ) {
                layoutChecked = true
                true
            }
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)
        assertThat(layoutChecked).isFalse()
    }
}
