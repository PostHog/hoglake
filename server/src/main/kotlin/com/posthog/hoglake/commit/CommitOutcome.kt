package com.posthog.hoglake.commit

import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.OperationLog
import java.sql.SQLException
import java.util.UUID

/** One table a commit appended to, as its operation line names it. */
internal data class AppendedTable(
    val namespace: String,
    val table: String,
    /** The resolved incarnation; null on a replay, which resolves nothing. */
    val tableUuid: UUID?,
    /** The `expected_table_uuid` the request sent for this append, if any. */
    val expectedTableUuid: UUID?,
    /** Files THIS request added: 0 on a replay. */
    val filesAdded: Int,
)

/**
 * What a commit transaction did, for the records written after it. Both commit
 * services return it from inside the transaction, so a [CommitResult], which
 * is identical for a publication and for a replay of it, never reaches the log
 * without saying which of the two it was.
 */
internal class CommitOutcome private constructor(
    val result: CommitResult,
    val replayed: Boolean,
    val appends: List<AppendedTable>,
) {
    companion object {
        /** The transaction created [result]'s snapshot. */
        fun published(
            result: CommitResult,
            appends: List<AppendedTable>,
        ) = CommitOutcome(result, replayed = false, appends)

        /**
         * [result] was read from the receipt of an earlier request; this one
         * published nothing. The tables are the request's own spelling: a
         * replay answers before any table is resolved, and must keep doing so.
         */
        fun replayed(
            result: CommitResult,
            request: CommitRequest,
        ) = CommitOutcome(
            result,
            replayed = true,
            request.appends.groupBy { it.namespace to it.table }.map { (name, group) ->
                AppendedTable(
                    namespace = name.first,
                    table = name.second,
                    tableUuid = null,
                    expectedTableUuid = group.firstNotNullOfOrNull { it.expectedTableUuid },
                    filesAdded = 0,
                )
            },
        )
    }
}

/**
 * The audit and operation lines of a commit, one definition for both commit
 * services. Called after the transaction has resolved, never inside it.
 */
internal object CommitRecords {
    /** The snapshot was created by this request. */
    const val COMMITTED = "committed"

    /** The snapshot was created by an earlier request; this one was answered from its receipt. */
    const val REPLAYED = "replayed"

    /**
     * Exactly one audit line per commit, `committed` or `replayed`, plus one
     * operation line per appended table. The counts are what THIS request
     * published, so they are 0 on a replay.
     */
    fun succeeded(
        catalog: String,
        request: CommitRequest,
        outcome: CommitOutcome,
    ) {
        val result = outcome.result
        val status = if (outcome.replayed) REPLAYED else COMMITTED
        val files = if (outcome.replayed) 0 else request.appends.sumOf { it.files.size }
        val deletes = if (outcome.replayed) 0 else request.deletes.sumOf { it.files.size }
        val ended = result.endedFiles.takeUnless { outcome.replayed }
        outcome.appends.forEach {
            OperationLog.append(
                catalog = catalog,
                namespace = it.namespace,
                table = it.table,
                tableUuid = it.tableUuid,
                expectedTableUuid = it.expectedTableUuid,
                snapshotId = result.snapshotId,
                filesAdded = it.filesAdded,
                outcome = status,
            )
        }
        Audit.event(
            action = "commit",
            catalog = catalog,
            obj = null,
            outcome = status,
            detail =
                "snapshot=${result.snapshotId} files=$files deletes=$deletes" +
                    (ended?.let { " ended=$it" } ?: ""),
            fields = mapOf("snapshot_id" to result.snapshotId, "files_added" to files, "deletes_added" to deletes),
        )
    }

    /** The commit's one line when it failed: its typed outcome, and [failureDetail]. */
    fun failed(
        catalog: String,
        request: CommitRequest,
        failure: Throwable,
    ) = Audit.event(
        action = "commit",
        catalog = catalog,
        obj = null,
        outcome = if (failure is HoglakeException) Audit.failureOutcome(failure) else "error",
        detail = failureDetail(request, failure),
    )

    /**
     * What the audit line may say about [failure]. The caller gets the message
     * itself; a log line may not hold what the commit carried, and messages do:
     *
     * - a failure from under this service has text nothing here controls. A
     *   JDBI message renders the statement's bound arguments, Postgres quotes
     *   the failing row, a backend's answer is passed on as it came. Only the
     *   type is logged, with the SQLSTATE when there is one. An
     *   [IllegalStateException] of exactly that class is hoglake's own check
     *   and keeps its message.
     * - an object-prefix refusal is made of paths and partition values. Only
     *   its table is logged.
     * - any other refusal keeps its message, without the request's object
     *   paths, `file_ends` values and idempotency key.
     */
    internal fun failureDetail(
        request: CommitRequest,
        failure: Throwable,
    ): String? =
        when {
            failure is HoglakeException.ObjectPrefixViolation -> "object-prefix layout of ${failure.table}"
            // CommitOutcomeUnknown is one of these too.
            failure is HoglakeException.BackendUnavailable ||
                failure is HoglakeException.BackendResultTooLarge ||
                failure is HoglakeException.BackendQueryTimeout -> typeOf(failure)
            failure is HoglakeException || failure.javaClass == IllegalStateException::class.java ->
                failure.message?.let { withoutPayload(request, it) }
            else -> typeOf(failure)
        }

    private fun typeOf(failure: Throwable): String {
        val causes = generateSequence(failure) { it.cause }.take(MAX_CAUSES)
        val sqlState = causes.filterIsInstance<SQLException>().firstOrNull()?.sqlState
        return failure.javaClass.simpleName + (sqlState?.let { " (SQLSTATE $it)" } ?: "")
    }

    private fun withoutPayload(
        request: CommitRequest,
        message: String,
    ): String {
        val paths =
            request.appends.asSequence().flatMap { it.files }.map { it.path } +
                request.deletes.asSequence().flatMap { it.files }.flatMap { listOfNotNull(it.path, it.dataFilePath) }
        val values = request.fileEnds.orEmpty().flatMap { it.partitions.orEmpty() }.flatten().filterNotNull()
        // Longest first: one path can be the start of another.
        var text =
            paths.filter { it.isNotBlank() && it in message }.distinct().sortedByDescending { it.length }
                .fold(message) { left, path -> left.replace(path, "<path>") }
        text = values.distinct().fold(text) { left, value -> left.replace("'$value'", "'<value>'") }
        return request.idempotencyKey?.let { text.replace(it.toString(), "<idempotency_key>") } ?: text
    }

    /** Bounds the walk: a cause chain may be a cycle. */
    private const val MAX_CAUSES = 10
}
