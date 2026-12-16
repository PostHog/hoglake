package com.posthog.hoglake.commit

import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableDeletes
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class DeleteFilePurgeByTest {
    private val t1 = Instant.parse("2027-01-10T00:00:00Z")
    private val t2 = Instant.parse("2027-01-20T00:00:00Z")
    private val t3 = Instant.parse("2027-01-30T00:00:00Z")

    @Test
    fun `effective carries forward minimum non-null deadline across all four cases`() {
        assertThat(DeleteFilePurgeBy.effective(null, null)).isNull()
        assertThat(DeleteFilePurgeBy.effective(null, t2)).isEqualTo(t2)
        assertThat(DeleteFilePurgeBy.effective(t1, null)).isEqualTo(t1)
        assertThat(DeleteFilePurgeBy.effective(t2, t1)).isEqualTo(t1)
        assertThat(DeleteFilePurgeBy.effective(t1, t2)).isEqualTo(t1)
        assertThat(DeleteFilePurgeBy.effective(t1, t1)).isEqualTo(t1)
    }

    @Test
    fun `effective retains earliest deadline across a multi-step replacement chain`() {
        val afterFirst = DeleteFilePurgeBy.effective(null, t2)
        val afterSecond = DeleteFilePurgeBy.effective(afterFirst, t1)
        val afterThird = DeleteFilePurgeBy.effective(afterSecond, t3)
        val afterNull = DeleteFilePurgeBy.effective(afterThird, null)
        assertThat(afterFirst).isEqualTo(t2)
        assertThat(afterSecond).isEqualTo(t1)
        assertThat(afterThird).isEqualTo(t1)
        assertThat(afterNull).isEqualTo(t1)
    }

    @Test
    fun `validate accepts bounds and rejects instants outside 0001 to 9999`() {
        DeleteFilePurgeBy.validate(null, 1L, "ns.t")
        DeleteFilePurgeBy.validate(DeleteFilePurgeBy.MIN, 1L, "ns.t")
        DeleteFilePurgeBy.validate(DeleteFilePurgeBy.MAX, 1L, "ns.t")
        DeleteFilePurgeBy.validate(t1, 1L, "ns.t")

        assertThatThrownBy {
            DeleteFilePurgeBy.validate(DeleteFilePurgeBy.MIN.minusMillis(1), 1L, "ns.t")
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("purge_by")

        assertThatThrownBy {
            DeleteFilePurgeBy.validate(DeleteFilePurgeBy.MAX.plusMillis(1), 1L, "ns.t")
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("purge_by")
    }

    @Test
    fun `commitFingerprint omits null purge_by and distinguishes non-null values`() {
        val key = UUID.fromString("11111111-1111-1111-1111-111111111111")
        val tableUuid = UUID.fromString("22222222-2222-2222-2222-222222222222")

        fun req(purgeBy: Instant?) =
            CommitRequest(
                readSnapshot = 1L,
                deletes =
                    listOf(
                        TableDeletes(
                            namespace = "ns",
                            table = "t",
                            expectedTableUuid = tableUuid,
                            files =
                                listOf(
                                    DeleteFileRegistration(
                                        dataFileId = 10L,
                                        path = "s3://b/dv.puffin",
                                        deleteCount = 2L,
                                        fileSizeBytes = 128L,
                                        purgeBy = purgeBy,
                                    ),
                                ),
                        ),
                    ),
                idempotencyKey = key,
            )

        val withoutPurge = commitFingerprint(req(null))
        val withT1 = commitFingerprint(req(t1))
        val withT2 = commitFingerprint(req(t2))

        assertThat(withoutPurge).doesNotContain("purge_by")
        assertThat(withT1).contains("\"purge_by\":\"$t1\"")
        assertThat(commitFingerprintDigest(withT1)).isNotEqualTo(commitFingerprintDigest(withoutPurge))
        assertThat(commitFingerprintDigest(withT1)).isNotEqualTo(commitFingerprintDigest(withT2))
    }
}
