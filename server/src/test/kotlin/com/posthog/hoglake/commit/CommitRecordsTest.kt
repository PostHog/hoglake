package com.posthog.hoglake.commit

import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.TableFileEnds
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.util.UUID

/** What a failed commit's audit line may say: never what the commit carried. */
class CommitRecordsTest {
    private val key = UUID.randomUUID()
    private val vector = DeleteFileRegistration(0, "s3://b/d/dv", 1, 1, dataFilePath = "s3://b/d/new")
    private val request =
        CommitRequest(
            appends = listOf(TableAppend("ns", "t", listOf(file("s3://b/d/a"), file("s3://b/d/a-2"), file(" ")))),
            deletes = listOf(TableDeletes("ns", "t", listOf(vector))),
            idempotencyKey = key,
            fileEnds = listOf(TableFileEnds("ns", "t", UUID.randomUUID(), listOf(listOf("alice", null)))),
        )

    private fun file(path: String) = FileRegistration(path, 1, 1)

    private fun detail(failure: Throwable) = CommitRecords.failureDetail(request, failure)

    @Test
    fun `a refusal keeps its message without the request's paths, values and key`() {
        assertThat(
            detail(
                HoglakeException.Validation(
                    "table 'ns.t': s3://b/d/a, s3://b/d/a-2, s3://b/d/dv, s3://b/d/new; value 'alice'; key $key",
                ),
            ),
        ).isEqualTo("table 'ns.t': <path>, <path>, <path>, <path>; value '<value>'; key <idempotency_key>")
        assertThat(detail(HoglakeException.CommitConflict("concurrent change on ns.t")))
            .isEqualTo("concurrent change on ns.t")
    }

    @Test
    fun `an object-prefix refusal names its table only`() {
        assertThat(detail(HoglakeException.ObjectPrefixViolation("s3://b/d/a (partition value 'alice')", "ns.t")))
            .isEqualTo("object-prefix layout of ns.t")
    }

    @Test
    fun `a failure from under the service is logged by type, hoglake's own check by message`() {
        val quoted = "Failing row contains (alice)"
        assertThat(detail(RuntimeException(quoted, SQLException(quoted, "23514"))))
            .isEqualTo("RuntimeException (SQLSTATE 23514)")
        assertThat(detail(object : IllegalStateException(quoted) {})).doesNotContain("alice")
        assertThat(detail(HoglakeException.CommitOutcomeUnknown("tx", quoted))).isEqualTo("CommitOutcomeUnknown")
        assertThat(detail(HoglakeException.BackendUnavailable(quoted))).isEqualTo("BackendUnavailable")
        assertThat(detail(HoglakeException.BackendResultTooLarge(quoted))).isEqualTo("BackendResultTooLarge")
        assertThat(detail(HoglakeException.BackendQueryTimeout(quoted))).isEqualTo("BackendQueryTimeout")
        assertThat(detail(IllegalStateException("missing hog_table_stats row for s3://b/d/a")))
            .isEqualTo("missing hog_table_stats row for <path>")
    }
}
