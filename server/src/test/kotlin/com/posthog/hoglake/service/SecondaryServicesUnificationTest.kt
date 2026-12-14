package com.posthog.hoglake.service

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionLookupInvalidRequest
import com.posthog.hoglake.model.PartitionLookupUnavailable
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.PartitionSpecField
import com.posthog.hoglake.model.PartitionSpecSummary
import com.posthog.hoglake.model.Transform
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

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
    }

    @Test
    fun `PartitionLookupExecutor validates requests, snapshots, and admission failures`() {
        assertThatThrownBy {
            PartitionLookupExecutor.validateRequest(0L, listOf("a"), null, 10, null)
        }.isInstanceOf(PartitionLookupInvalidRequest::class.java)

        assertThatThrownBy {
            PartitionLookupExecutor.validateRequest(1L, listOf("a"), null, 501, null)
        }.isInstanceOf(PartitionLookupInvalidRequest::class.java)

        assertThatThrownBy {
            PartitionLookupExecutor.resolveSnapshot(5L, null, headSnapshotId = 10L, earliestSnapshotId = 6L)
        }.isInstanceOf(HoglakeException.Expired::class.java)

        val futureDeadline = System.nanoTime() + 5_000_000_000L
        assertThatThrownBy {
            PartitionLookupExecutor.withAdmission(
                acquire = { false },
                release = {},
                deadline = futureDeadline,
            ) { "never" }
        }.isInstanceOf(PartitionLookupUnavailable::class.java)
            .hasMessageContaining("busy")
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
