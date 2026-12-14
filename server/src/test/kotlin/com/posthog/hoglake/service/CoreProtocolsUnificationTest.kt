package com.posthog.hoglake.service

import com.posthog.hoglake.commit.ClaimSettlementRow
import com.posthog.hoglake.commit.CommitProtocol
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableDeletes
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.UUID

class CoreProtocolsUnificationTest {
    @Test
    fun `AlterProtocol validates ops, table UUID, read snapshot, and dotted column paths`() {
        assertThat(
            AlterProtocol.summarize(
                listOf(
                    AlterOp.SetTableComment("a"),
                    AlterOp.SetTableComment("b"),
                    AlterOp.DropColumn("x"),
                ),
            ),
        ).isEqualTo("SetTableCommentx2,DropColumn")

        assertThatThrownBy {
            AlterProtocol.auditedAlter("cat", "ns", "tbl", emptyList(), null, null) {
                error("should not run")
            }
        }.isInstanceOf(HoglakeException.Validation::class.java)

        val expected = UUID.randomUUID()
        val actual = UUID.randomUUID()
        assertThatThrownBy {
            AlterProtocol.checkExpectedTableUuid("ns", "tbl", expected, actual)
        }.isInstanceOf(HoglakeException.TableRecreated::class.java)

        assertThatThrownBy {
            AlterProtocol.checkReadSnapshot(10L, headSnapshotId = 5L, earliestSnapshotId = 0L, "ns", "tbl") { false }
        }.isInstanceOf(HoglakeException.Validation::class.java)

        assertThatThrownBy {
            AlterProtocol.checkReadSnapshot(1L, headSnapshotId = 5L, earliestSnapshotId = 2L, "ns", "tbl") { false }
        }.isInstanceOf(HoglakeException.Expired::class.java)

        assertThatThrownBy {
            AlterProtocol.checkReadSnapshot(3L, headSnapshotId = 5L, earliestSnapshotId = 0L, "ns", "tbl") { true }
        }.isInstanceOf(HoglakeException.DdlSinceReadSnapshot::class.java)

        val leaf = Column(2L, 0, ColumnDef("UserId", ColType.LONG))
        val structCol = Column(1L, 0, ColumnDef("Payload", ColType.STRUCT), children = listOf(leaf))
        val listCol =
            Column(
                3L,
                1,
                ColumnDef("Tags", ColType.LIST),
                children = listOf(Column(4L, 0, ColumnDef("element", ColType.STRING))),
            )
        val cols = listOf(structCol, listCol)

        val located = AlterProtocol.requireColumn(cols, "in table 'ns.tbl'", "payload.userid")
        assertThat(located.column.fieldId).isEqualTo(2L)
        assertThat(located.parent?.fieldId).isEqualTo(1L)
        assertThat(located.storedPath).isEqualTo("Payload.UserId")
        assertThat(AlterProtocol.depthOf(cols, located.column)).isEqualTo(2)

        assertThatThrownBy {
            AlterProtocol.requireColumn(cols, "in table 'ns.tbl'", "Tags.element")
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("list/map internals")

        val replaced =
            AlterProtocol.replaceNode(cols, 2L) { c ->
                c.copy(def = c.def.copy(name = "user_id"))
            }
        assertThat(replaced.first().children.single().def.name).isEqualTo("user_id")
    }

    @Test
    fun `CommitProtocol validates transaction admission and upload claim settlement`() {
        val pendingDelete =
            CommitRequest(
                deletes =
                    listOf(
                        TableDeletes(
                            namespace = "ns",
                            table = "tbl",
                            files =
                                listOf(
                                    DeleteFileRegistration(
                                        path = "s3://b/dv.puffin",
                                        dataFileId = 0L,
                                        dataFilePath = "s3://b/d.parquet",
                                        deleteCount = 1,
                                        fileSizeBytes = 10,
                                    ),
                                ),
                        ),
                    ),
                allowPendingDeletes = false,
            )
        assertThatThrownBy { CommitProtocol.validateAdmission(pendingDelete) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("/commit/transaction")

        val unguardedTx = pendingDelete.copy(allowPendingDeletes = true)
        assertThatThrownBy { CommitProtocol.validateAdmission(unguardedTx) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("guarded idempotent")

        val owner = UUID.randomUUID()
        val claims =
            listOf(
                ClaimSettlementRow("c1", owner.toString(), "s3://b/a.parquet", "data", "active"),
                ClaimSettlementRow("c2", UUID.randomUUID().toString(), "s3://b/retained.parquet", "data", "registered"),
            )
        val settled =
            CommitProtocol.claimsToSettle(
                claims = claims,
                retained = setOf("s3://b/retained.parquet" to "data"),
                kinds = mapOf("s3://b/a.parquet" to "data", "s3://b/retained.parquet" to "data"),
                owner = owner,
            )
        assertThat(settled).containsExactly("c1")

        assertThatThrownBy {
            CommitProtocol.claimsToSettle(
                claims = listOf(ClaimSettlementRow("c3", owner.toString(), "s3://b/a.parquet", "data", "abandoned")),
                retained = emptySet(),
                kinds = mapOf("s3://b/a.parquet" to "data"),
                owner = owner,
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)
    }
}
