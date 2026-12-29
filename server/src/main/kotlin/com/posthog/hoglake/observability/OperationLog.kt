package com.posthog.hoglake.observability

import net.logstash.logback.argument.StructuredArgument
import net.logstash.logback.argument.StructuredArguments.kv
import org.slf4j.LoggerFactory
import java.util.UUID

/** The operation log's logger; logback.xml routes it to stdout as JSON, additivity off. */
const val OPERATION_LOGGER_NAME = "hoglake.operation"

/**
 * The operation log: which concrete table a request resolved. One JSON line
 * per table read (`operation=table_get`) and per appended table of a finished
 * commit (`operation=append`), carrying the request's keys from the MDC
 * ([Audit.requestKeys]).
 *
 * The access log names a route pattern and never a table, and the audit log
 * has one line per commit, however many tables it wrote. This is what joins
 * them: `(pod_uid, server_request_id)` leads from the access line to the
 * table's stored name and UUID, and to the snapshot.
 *
 * Its own stream because reads are not audit events, and a writer reads its
 * table on every flush. Never logged: object paths, idempotency keys, column
 * names or values, tokens.
 */
internal object OperationLog {
    private val log = LoggerFactory.getLogger(OPERATION_LOGGER_NAME)

    /** Application logger for emission failures (never the operation stream itself). */
    private val appLog = LoggerFactory.getLogger(OperationLog::class.java)

    /** A table GET, at the snapshot it was resolved at. Names are the stored ones. */
    fun tableGet(
        catalog: String,
        namespace: String,
        table: String,
        tableUuid: UUID,
        snapshotId: Long,
    ) = emit(
        "table_get",
        "ok",
        "catalog" to catalog,
        "namespace" to namespace,
        "table" to table,
        "table_uuid" to tableUuid,
        "snapshot_id" to snapshotId,
    )

    /**
     * One appended table of a commit that ended in [outcome] at [snapshotId].
     * [tableUuid] is null on a replay, which resolves no table: the names are
     * then the request's own, and [filesAdded] is 0.
     */
    fun append(
        catalog: String,
        namespace: String,
        table: String,
        tableUuid: UUID?,
        expectedTableUuid: UUID?,
        snapshotId: Long,
        filesAdded: Int,
        outcome: String,
    ) = emit(
        "append",
        outcome,
        "catalog" to catalog,
        "namespace" to namespace,
        "table" to table,
        "table_uuid" to tableUuid,
        "expected_table_uuid" to expectedTableUuid,
        "snapshot_id" to snapshotId,
        "files_added" to filesAdded,
    )

    /** NEVER propagates, as `Audit.event`: the operation it describes has already finished. */
    private fun emit(
        operation: String,
        outcome: String,
        vararg fields: Pair<String, Any?>,
    ) {
        try {
            val args = mutableListOf<StructuredArgument>(kv("operation", operation), kv("outcome", outcome))
            fields.forEach { (key, value) -> value?.let { args += kv(key, it) } }
            args += Audit.requestKeys()
            log.info("$operation $outcome", *args.toTypedArray())
        } catch (t: Throwable) {
            appLog.error("operation log emission failed for '{}'", operation, t)
        }
    }
}
