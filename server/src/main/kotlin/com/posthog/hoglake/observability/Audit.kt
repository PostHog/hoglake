package com.posthog.hoglake.observability

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.persistence.partialHoglakeCause
import net.logstash.logback.argument.StructuredArgument
import net.logstash.logback.argument.StructuredArguments.kv
import org.slf4j.LoggerFactory
import org.slf4j.MDC

/**
 * The first-class audit log (../README.md "Audit log as a first-class
 * feature — and never rows in a database"): every consequential action
 * emits ONE structured line to the dedicated "hoglake.audit" logger,
 * which logback.xml routes to stdout as JSON (LogstashEncoder,
 * additivity off). Emission is fire-and-forget into the process's log
 * stream — never a database row, and callers emit AFTER their
 * transaction commits (or fails), never inside it: the duckgres
 * query_log lesson generalized.
 *
 * actor is the caller-supplied author, or "anonymous" when absent. request_id comes from
 * the caller or, when in a request context, from the MDC entry the
 * RequestId plugin + CallLogging maintain; background jobs carry none.
 * server_request_id and pod_uid come from the MDC only, on the same terms:
 * together they name the ONE HTTP request the line belongs to
 * (observability/RequestId.kt).
 */
object Audit {
    const val LOGGER_NAME = "hoglake.audit"

    /** MDC key the RequestId plugin populates (CallLogging mdc). */
    const val REQUEST_ID_MDC = "request_id"

    /** MDC keys of the server's own identity for a request, and the names of the fields they become. */
    const val SERVER_REQUEST_ID_MDC = "server_request_id"
    const val POD_UID_MDC = "pod_uid"

    // slf4j directly (not a KLogger wrapper): StructuredArguments must
    // reach the LogstashEncoder as event arguments.
    private val log = LoggerFactory.getLogger(LOGGER_NAME)

    /** Application logger for audit-emission failures (never the audit stream itself). */
    private val appLog = LoggerFactory.getLogger(Audit::class.java)

    /**
     * Emit one audit event. [obj] is the acted-on object (namespace,
     * namespace.table, consumer/table pair, ...); null for catalog-level
     * actions. [requestId] defaults to the request MDC when present.
     * [fields] are extra structured fields, null values left out.
     *
     * NEVER propagates: audit emission is telemetry, and a broken
     * appender/encoder must not fail the (already-finished) action it
     * describes. Failures go to the application logger.
     */
    fun event(
        action: String,
        catalog: String?,
        obj: String?,
        outcome: String,
        detail: String? = null,
        requestId: String? = null,
        actor: String? = null,
        message: String? = null,
        tenant: String? = null,
        fields: Map<String, Any?> = emptyMap(),
    ) {
        try {
            val args =
                mutableListOf<StructuredArgument>(
                    kv("action", action),
                    kv("actor", actor ?: "anonymous"),
                    kv("outcome", outcome),
                )
            catalog?.let { args += kv("catalog", it) }
            // The ORG, alongside the catalog. A catalog names one tenant
            // today, but the org is the unit a customer and a support
            // engineer both think in, and joining a trail by catalog
            // alone means a rename or a second catalog for the same org
            // splits the history. Null for operator actions and for
            // anonymous ones, which is exactly the distinction a reader
            // needs when asking "did a tenant do this or did we".
            tenant?.let { args += kv("tenant", it) }
            obj?.let { args += kv("object", it) }
            detail?.let { args += kv("detail", it) }
            message?.let { args += kv("operation_message", it) }
            fields.forEach { (key, value) -> value?.let { args += kv(key, it) } }
            args += requestKeys(requestId)
            log.info("$action $outcome", *args.toTypedArray())
        } catch (t: Throwable) {
            appLog.error("audit event emission failed for action '{}'", action, t)
        }
    }

    /** The request's ids from the MDC, as structured arguments: what every line of one request is joined on. */
    internal fun requestKeys(requestId: String? = null): List<StructuredArgument> =
        listOfNotNull(
            (requestId ?: MDC.get(REQUEST_ID_MDC))?.let { kv("request_id", it) },
            MDC.get(SERVER_REQUEST_ID_MDC)?.let { kv("server_request_id", it) },
            MDC.get(POD_UID_MDC)?.let { kv("pod_uid", it) },
        )

    /** [audited]'s success-path escape hatch; @PublishedApi so the inline body can call it. */
    @PublishedApi
    internal fun decorationFailed(
        action: String,
        t: Throwable,
    ) {
        appLog.error("audit decoration failed for action '{}'", action, t)
    }

    /**
     * Run [block] (typically one service transaction) and emit exactly
     * one audit event AFTER it returns or throws — the event always
     * describes a finished (committed or rolled-back) action, never one
     * in flight.
     *
     * Emission isolation: a committed block is NEVER failed by its own
     * audit decoration — a success-path decoration failure ([detail] /
     * [successOutcome] throwing) is logged and swallowed; a failure-path
     * decoration failure rides the original exception as a suppressed
     * throwable instead of masking it.
     */
    inline fun <T> audited(
        action: String,
        catalog: String?,
        obj: String?,
        successOutcome: (T) -> String = { "ok" },
        detail: (T) -> String? = { null },
        actor: (T?) -> String? = { null },
        message: (T?) -> String? = { null },
        block: () -> T,
    ): T {
        val result =
            try {
                block()
            } catch (e: Throwable) {
                try {
                    event(
                        action,
                        catalog,
                        obj,
                        failureOutcome(e),
                        e.message,
                        actor = actor(null),
                        message = message(null),
                    )
                } catch (t: Throwable) {
                    e.addSuppressed(t)
                }
                throw e
            }
        try {
            event(
                action,
                catalog,
                obj,
                successOutcome(result),
                detail(result),
                actor = actor(result),
                message = message(result),
            )
        } catch (t: Throwable) {
            decorationFailed(action, t)
        }
        return result
    }

    /** Failure outcome vocabulary for audit lines (ErrorMapping's cousin). */
    fun failureOutcome(e: Throwable): String =
        when (e.partialHoglakeCause() ?: e) {
            is HoglakeException.CommitOutcomeUnknown -> "commit_outcome_unknown"
            // A caller's clock or hoglake's skew, not the database failing to
            // answer: its own outcome, though the wire code is backend_unavailable.
            // Before BackendUnavailable: it is one.
            is HoglakeException.BackendTokenNotYetValid -> "backend_token_not_yet_valid"
            is HoglakeException.BackendUnavailable -> "backend_unavailable"
            is HoglakeException.BackendResultTooLarge -> "backend_result_too_large"
            is HoglakeException.BackendQueryTimeout -> "backend_query_timeout"
            is HoglakeException.NotSupported -> "not_supported_on_backend"
            is HoglakeException.AlreadyExists -> "conflict"
            // A commit into a dropped table is a 409 like the other
            // two, and it used to arrive here as Validation. Without
            // this branch the typed refusal would fall to "error" and
            // a writer racing a drop would read as a server fault.
            is HoglakeException.TableDropped -> "conflict"
            // Was a CommitConflict, so it was already "conflict" here;
            // without this branch the typed refusal falls to "error" and
            // a writer racing an alter reads as a server fault.
            // The two RE-PREPARE refusals, before CommitConflict because
            // DdlSinceReadSnapshot is a subclass of it. Distinct outcomes
            // on purpose: an audit line reading `conflict` says "retry",
            // these two say "re-prepare", and that is the difference
            // whoever reads the trail after a stuck writer needs. Echoing
            // "conflict" would be the same as having no arm.
            is HoglakeException.DdlSinceReadSnapshot -> "ddl_since_read_snapshot"
            is HoglakeException.TableRecreated -> "table_recreated"
            is HoglakeException.PartitionSpecMismatch -> "partition_spec_mismatch"
            is HoglakeException.CommitConflict -> "conflict"
            is HoglakeException.OffsetRegression -> "regression"
            is HoglakeException.CommitQueueTimeout -> "timeout"
            is HoglakeException.Validation -> "validation"
            // Its own outcome for the reason the metric below has one: a
            // writer that does not know a table's layout is a fleet
            // problem to find, not one validation failure among many.
            is HoglakeException.ObjectPrefixViolation -> "object_prefix_violation"
            // The precondition refusals: a DDL the catalog's state does
            // not allow (a drop of something not empty, a rename while
            // id-less files would lose their history). Their own outcome
            // rather than "conflict": nothing raced them, and retrying
            // changes nothing until the state does — the trail should say
            // the operation was REFUSED, not that it collided, and above
            // all not "error". NamespaceNotEmpty and IdlessFilesPresent
            // fell to the `else` and audited as server faults until the
            // catalog drop added this arm.
            is HoglakeException.CatalogNotEmpty,
            is HoglakeException.NamespaceNotEmpty,
            is HoglakeException.IdlessFilesPresent,
            -> "refused"
            // The maintenance refusal of a Hoglite tenant with no trusted
            // data_path (#668): its own outcome, so the trail says which
            // catalogs need recreating rather than "error".
            is HoglakeException.DataPathUnverified -> "data_path_unverified"
            is HoglakeException.NotFound -> "not_found"
            // NotFound's sibling: the name resolved to two legacy objects
            // instead of none. A refusal of what the caller named, so it
            // must not fall to "error".
            is HoglakeException.AmbiguousName -> "ambiguous_name"
            // Authentication and authorization refusals are their own
            // outcomes, not "error". A 401 next to a 500 in the trail is
            // indistinguishable from a server fault, and the question
            // whoever reads it after a stuck writer has is exactly "was
            // this caller turned away, or did we break".
            is HoglakeException.Unauthenticated -> "unauthenticated"
            is HoglakeException.Forbidden, is HoglakeException.InsufficientScope -> "forbidden"
            else -> "error"
        }
}
