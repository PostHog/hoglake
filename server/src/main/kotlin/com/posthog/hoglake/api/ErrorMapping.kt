package com.posthog.hoglake.api

import com.posthog.hoglake.auth.bearerChallenge
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionLookupInvalidRequest
import com.posthog.hoglake.model.PartitionLookupUnavailable
import com.posthog.hoglake.persistence.partialHoglakeCause
import com.posthog.hoglake.service.CorruptDefinitionException
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.JsonConvertException
import io.ktor.server.application.ApplicationCall
import io.ktor.server.plugins.BadRequestException
import io.ktor.server.plugins.ContentTransformationException
import io.ktor.server.plugins.statuspages.StatusPagesConfig
import io.ktor.server.request.httpMethod
import io.ktor.server.request.uri
import io.ktor.server.response.respond

private val log = KotlinLogging.logger("com.posthog.hoglake.api.ErrorMapping")

/**
 * HoglakeException -> HTTP status mapping, plus the malformed-input and
 * catch-all handlers. Every error body is an ApiError {error, detail}
 * (the spec's schema); Ktor's default HTML pages never escape.
 *
 * - NotFound            -> 404
 * - ReadOnlyCatalog     -> 403 `read_only_catalog` (any non-read route on a mount)
 * - MountOperationUnavailable -> 501 `mount_operation_unavailable`
 * - MountScanTooManyFiles -> 422 `mount_scan_too_many_files` (scoped scan over the file budget)
 * - MountScanTimeout    -> 503 `mount_scan_timeout` + Retry-After (scoped scan past the deadline)
 * - MountScanBusy       -> 503 `mount_scan_busy` + Retry-After (export-scan concurrency cap full)
 * - MountHostUnavailable -> 503 `mount_host_unavailable` + Retry-After (a mount Client's Host
 *                          is unreachable or past the deadline)
 * - MountProxyBusy      -> 503 `mount_proxy_busy` + Retry-After (a mount Client's proxy cap full)
 * - MountHostInvalidResponse -> 502 `mount_host_invalid_response` (the Host broke its contract)
 * - MountHostRefused    -> the Host's own status and code, on a mount Client
 * - AlreadyExists       -> 409
 * - ReconciliationRequired -> 409 `reconciliation_required`, carrying
 *                          `barrier_snapshot` when caused by a truncate or
 *                          replacement barrier so a caller can act on a
 *                          structured snapshot id instead of parsing prose
 * - CommitConflict      -> 409
 * - OffsetRegression    -> 409
 * - IdlessFilesPresent  -> 409
 * - NamespaceNotEmpty   -> 409
 * - CatalogNotEmpty     -> 409 `catalog_not_empty`, carrying `reason`
 *                          (which emptiness precondition failed first),
 *                          so a client acts on a code and not on prose
 * - TableDropped        -> 409 (a commit to a table that was dropped;
 *                          the detail names the drop snapshot)
 * - TableRecreated      -> 409 `table_recreated` (the expected
 *                          table_uuid is not the live one), same
 *                          `retry: re-prepare` family
 * - PartitionSpecMismatch -> 409 `partition_spec_mismatch` (a partition-based
 *                          file end on a table with live files under another spec)
 * - DdlSinceReadSnapshot -> 409 `ddl_since_read_snapshot`, the fullest
 *                          re-prepare body: it also names `tables`,
 *                          `read_snapshot` and `retry: re-prepare`,
 *                          because its recovery is not a retry and a
 *                          caller must not have to parse prose to learn
 *                          that
 * - Validation          -> 422
 * - AmbiguousName       -> 422 `ambiguous_name`: a name two legacy
 *                          siblings answer, neither spelled as requested
 * - ObjectPrefixViolation -> 422 `object_prefix_violation`, carrying
 *                          `tables` and `retry: re-prepare`: a file the
 *                          table's object-prefix layout does not admit
 * - ContainmentViolation -> 422 `containment_violation`, same shape: a
 *                          file namespace containment (V33) does not admit
 * - ContainmentUnverified -> 503 `containment_unverified`: marking could
 *                          not prove the prefix clean in time
 * - DataPathUnverified  -> 409 `data_path_unverified`: a Hoglite catalog
 *                          whose tenant holds no trusted data_path asked
 *                          for cleanup, compaction or an upload claim
 *                          (the paths that act on S3); recreate it
 * - Expired             -> 410
 * - CommitQueueTimeout  -> 503 + Retry-After (retryable backpressure,
 *                          never a generic 500)
 * - BackendRefusedAuthority -> 403 `backend_refused_authority`, no
 *                          WWW-Authenticate (hoglite refused a token
 *                          hoglake accepted; a re-mint is refused again)
 * - BackendUnavailable  -> 503 `backend_unavailable` + Retry-After; a
 *                          BackendTokenNotYetValid's `retryAfterSeconds`
 *                          (hoglite refused a token issued ahead of the
 *                          clock: the same token, retried once hoglite's
 *                          clock admits it)
 * - CommitOutcomeUnknown -> 503 `commit_outcome_unknown`, + Retry-After
 *                          only when the write's blind replay converges
 *                          (`replaySafe`): a keyless commit, an
 *                          unconditional set (options, containment,
 *                          offset) or a DDL, whose replay would apply
 *                          twice, undo a later write or be refused, gets
 *                          no invitation (#682)
 * - malformed body / unparseable query or path params -> 400. This
 *   includes the receives ktor refuses BEFORE deserialization even
 *   starts (ContentTransformationException): a body sent under a
 *   Content-Type no converter handles (bare curl -d posts
 *   x-www-form-urlencoded) and a JSON `null` body, both of which
 *   otherwise escape to the Throwable catch-all as 500s.
 * - CorruptDefinitionException -> 500 `corrupt_definition`, NAMING the
 *   unreadable receipt (a stored row nobody can act on without knowing
 *   which one it is)
 * - anything else     -> 500 (logged; generic body, no internals)
 *
 * THIS function is the per-exception half — one `HoglakeException` to its
 * status and its wire body — and it is a named function rather than a
 * `when` inside the StatusPages lambda so the spec-parity test can call
 * the real thing. It used to be inline and the test hand-rebuilt these
 * bodies, which made its own claim ("read off the MAPPING, not a
 * restatement") false: a field dropped from an arm here was supplied by
 * the copy and went unnoticed.
 *
 * `Retry-After` is the one thing that does NOT live here — it is a
 * header, not a body — so [installErrorMapping] adds it, and installs
 * the non-HoglakeException handlers.
 */

internal fun errorBody(cause: HoglakeException): Pair<HttpStatusCode, ApiErrorDto> =
    when (cause) {
        is HoglakeException.NotSupported -> HttpStatusCode.NotImplemented to apiError("not_supported_on_backend", cause)
        is HoglakeException.ReadOnlyCatalog -> HttpStatusCode.Forbidden to apiError("read_only_catalog", cause)
        is HoglakeException.MountOperationUnavailable ->
            HttpStatusCode.NotImplemented to apiError("mount_operation_unavailable", cause)
        is HoglakeException.MountScanTooManyFiles ->
            HttpStatusCode.UnprocessableEntity to apiError("mount_scan_too_many_files", cause)
        is HoglakeException.MountScanTimeout ->
            HttpStatusCode.ServiceUnavailable to apiError("mount_scan_timeout", cause)
        is HoglakeException.MountScanBusy ->
            HttpStatusCode.ServiceUnavailable to apiError("mount_scan_busy", cause)
        is HoglakeException.MountHostUnavailable ->
            HttpStatusCode.ServiceUnavailable to apiError("mount_host_unavailable", cause)
        is HoglakeException.MountProxyBusy ->
            HttpStatusCode.ServiceUnavailable to apiError("mount_proxy_busy", cause)
        is HoglakeException.MountHostInvalidResponse ->
            HttpStatusCode.BadGateway to apiError("mount_host_invalid_response", cause)
        // The Host's refusal, as the Host worded it (store/MountHostClient.kt).
        is HoglakeException.MountHostRefused ->
            HttpStatusCode.fromValue(cause.status) to apiError(cause.code, cause)
        is HoglakeException.BackendResultTooLarge ->
            HttpStatusCode.UnprocessableEntity to apiError("backend_result_too_large", cause)
        is HoglakeException.BackendQueryTimeout ->
            HttpStatusCode.UnprocessableEntity to apiError("backend_query_timeout", cause)
        is PartitionLookupInvalidRequest -> HttpStatusCode.BadRequest to apiError("bad_request", cause)
        is HoglakeException.ScanPageTokenInvalid -> HttpStatusCode.BadRequest to apiError("bad_request", cause)
        is PartitionLookupUnavailable ->
            HttpStatusCode.ServiceUnavailable to
                apiError("partition_lookup_unavailable", cause).copy(reason = cause.reason)
        is HoglakeException.NotFound -> HttpStatusCode.NotFound to apiError("not_found", cause)
        is HoglakeException.AlreadyExists -> HttpStatusCode.Conflict to apiError("already_exists", cause)
        // 422, not 404 and not `validation`: two legacy siblings answer
        // the name and neither is spelled as requested, so retrying
        // cannot help and creating the name would make a third.
        is HoglakeException.AmbiguousName ->
            HttpStatusCode.UnprocessableEntity to apiError("ambiguous_name", cause)
        is HoglakeException.ReconciliationRequired ->
            HttpStatusCode.Conflict to
                apiError("reconciliation_required", cause).copy(
                    barrierSnapshot = cause.barrierSnapshot,
                )
        is HoglakeException.OffsetRegression -> HttpStatusCode.Conflict to apiError("offset_regression", cause)
        is HoglakeException.IdlessFilesPresent ->
            HttpStatusCode.Conflict to apiError("idless_files_present", cause)
        is HoglakeException.NamespaceNotEmpty ->
            HttpStatusCode.Conflict to apiError("namespace_not_empty", cause)
        is HoglakeException.CatalogNotEmpty ->
            HttpStatusCode.Conflict to apiError("catalog_not_empty", cause).copy(reason = cause.reason.wire)
        is HoglakeException.TableDropped -> HttpStatusCode.Conflict to apiError("table_dropped", cause)
        // The fullest body of the re-prepare family (with table_recreated
        // and object_prefix_violation below): which tables moved, the
        // read_snapshot they moved after, and the fact that replaying is
        // futile. A client decides to re-prepare off those rather than off
        // the prose.
        is HoglakeException.DdlSinceReadSnapshot ->
            HttpStatusCode.Conflict to
                apiError("ddl_since_read_snapshot", cause).copy(
                    tables = cause.tables,
                    readSnapshot = cause.readSnapshot,
                    retry = RETRY_RE_PREPARE,
                )
        // Same family, same `retry`: the incarnation the caller named is
        // gone, so replaying cannot work either.
        is HoglakeException.TableRecreated ->
            HttpStatusCode.Conflict to
                apiError("table_recreated", cause).copy(
                    tables = listOf(cause.table),
                    retry = RETRY_RE_PREPARE,
                )
        // The table still has live files under another partition spec, so a
        // partition tuple cannot address them; not retryable as sent.
        is HoglakeException.PartitionSpecMismatch ->
            HttpStatusCode.Conflict to apiError("partition_spec_mismatch", cause)
        // AFTER its subclass above: DdlSinceReadSnapshot IS a
        // CommitConflict (so an isinstance-ladder client keeps working),
        // and a `when` would otherwise answer the base code for it.
        is HoglakeException.CommitConflict -> HttpStatusCode.Conflict to apiError("commit_conflict", cause)
        // BEFORE Validation, which it is: its own wire code lets a query engine
        // distinguish the optional column_stats entry cap from a general validation
        // failure and retry the same scan without column_stats.
        is HoglakeException.ColumnStatsCapExceeded ->
            HttpStatusCode.UnprocessableEntity to apiError("column_stats_cap_exceeded", cause)
        is HoglakeException.Validation -> HttpStatusCode.UnprocessableEntity to apiError("validation", cause)
        // A 422 that is not a plain validation failure: the writer most
        // likely does not know the table has the option, so the body says
        // which table to re-read and that replaying is futile.
        is HoglakeException.ObjectPrefixViolation ->
            HttpStatusCode.UnprocessableEntity to
                apiError("object_prefix_violation", cause).copy(
                    tables = listOf(cause.table),
                    retry = RETRY_RE_PREPARE,
                )
        // Same shape: the namespace was marked contained after the writer
        // chose its paths, or the writer chose them under someone else's.
        is HoglakeException.ContainmentViolation ->
            HttpStatusCode.UnprocessableEntity to
                apiError("containment_violation", cause).copy(
                    tables = listOf(cause.table),
                    retry = RETRY_RE_PREPARE,
                )
        is HoglakeException.ContainmentUnverified ->
            HttpStatusCode.ServiceUnavailable to apiError("containment_unverified", cause)
        is HoglakeException.DataPathUnverified ->
            HttpStatusCode.Conflict to apiError("data_path_unverified", cause)
        // 401, and the ONLY arm whose status is added by a header the
        // caller must also honour (WWW-Authenticate, below). `error`
        // carries the verifier's closed reason vocabulary rather than a
        // constant, so a client can tell "renew your token" from "you
        // signed with the wrong key" without parsing prose.
        is HoglakeException.Unauthenticated ->
            HttpStatusCode.Unauthorized to ApiErrorDto(error = cause.reason, detail = cause.message)
        // BEFORE Forbidden, which it is: its own code, so a client and an
        // operator can tell the backend's verifier from hoglake's scopes.
        is HoglakeException.BackendRefusedAuthority ->
            HttpStatusCode.Forbidden to apiError("backend_refused_authority", cause)
        is HoglakeException.Forbidden -> HttpStatusCode.Forbidden to apiError("forbidden", cause)
        is HoglakeException.InsufficientScope -> HttpStatusCode.Forbidden to apiError("insufficient_scope", cause)
        is HoglakeException.Expired -> HttpStatusCode.Gone to apiError("expired", cause)
        // Explicit backpressure: the commit queued too long on the catalog
        // lock. Clients back off and retry; the Retry-After header is
        // added by the caller.
        is HoglakeException.CommitQueueTimeout ->
            HttpStatusCode.ServiceUnavailable to apiError("commit_queue_timeout", cause)
        // Backend down (as against backend convoyed, above): same 503 +
        // Retry-After shape, its own code, because the operations
        // response to "the database did not answer" is not the response
        // to "one catalog is hot".
        // A write that may have landed: the same 503, its own code
        // because "your write may be durable" is not "the database did
        // not answer". Whether it invites a retry (Retry-After) is the
        // write's `replaySafe`, decided by the caller. Before
        // BackendUnavailable: it is one.
        is HoglakeException.CommitOutcomeUnknown ->
            HttpStatusCode.ServiceUnavailable to apiError("commit_outcome_unknown", cause)
        is HoglakeException.BackendUnavailable ->
            HttpStatusCode.ServiceUnavailable to apiError("backend_unavailable", cause)
    }

/** Installs [errorBody] plus the malformed-input and catch-all handlers. */
fun StatusPagesConfig.installErrorMapping() {
    exception<HoglakeException> { call, cause -> call.respondHoglakeFailure(cause) }
    // A receipt this server WROTE and cannot read back. Still a 500 —
    // the caller did nothing wrong and can do nothing about it — but a
    // named one carrying which receipt, because the catch-all's generic
    // internal_error body left an operator with a row they could not
    // identify.
    //
    // The message is the codec's own prose plus an operation id, and
    // echoes of stored content: a column name, a type spelling, a field
    // location, and the offending JSON node. All of them originated
    // with whoever prepared the receipt. Two earlier versions of this
    // comment got this wrong in turn — first claiming no caller text
    // reached the message at all, then claiming only two echoes did and
    // both were capped, when three more were interpolated raw. They are
    // echoed deliberately (a corrupt receipt is unidentifiable without
    // them), every one of them now goes through the codec's `cap`, and
    // they go back to the same caller who supplied them.
    exception<CorruptDefinitionException> { call, cause ->
        log.error(cause) { "unreadable table creation definition: ${cause.message}" }
        call.respond(
            HttpStatusCode.InternalServerError,
            ApiErrorDto("corrupt_definition", cause.message),
        )
    }
    // Ktor wraps request-body deserialization failures in BadRequestException;
    // route helpers throw it directly for unparseable query/path parameters.
    exception<BadRequestException> { call, cause ->
        call.respond(HttpStatusCode.BadRequest, ApiErrorDto("bad_request", rootMessage(cause)))
    }
    exception<JsonConvertException> { call, cause ->
        call.respond(HttpStatusCode.BadRequest, ApiErrorDto("bad_request", rootMessage(cause)))
    }
    // Receives ktor refuses without a converter ever running: an
    // unsupported Content-Type (UnsupportedMediaTypeException) and a
    // body whose transformation yields nothing to bind — a JSON `null`
    // (CannotTransformContentToTypeException). Both are the caller's
    // malformed request, same 400 as a body Jackson cannot parse.
    exception<ContentTransformationException> { call, cause ->
        call.respond(HttpStatusCode.BadRequest, ApiErrorDto("bad_request", rootMessage(cause)))
    }
    exception<Throwable> { call, cause ->
        cause.partialHoglakeCause()?.let {
            call.respondHoglakeFailure(it)
            return@exception
        }
        log.error(cause) {
            "unhandled exception for ${call.request.httpMethod.value} ${call.request.uri}"
        }
        call.respond(
            HttpStatusCode.InternalServerError,
            ApiErrorDto("internal_error", "internal server error"),
        )
    }
}

/** Retry-After for the retryable 503s (commit_queue_timeout and kin): back off a beat, then retry. */
private const val RETRY_AFTER_SECONDS = "1"

/**
 * The `retry` hint on `ddl_since_read_snapshot`. Named rather than
 * spelled inline: it is a wire token clients branch on, and the whole
 * point of the field is that replaying the same payload is NOT the
 * recovery — the writer has to re-read the table and build a new
 * request.
 */
private const val RETRY_RE_PREPARE = "re-prepare"

/** The {error, detail} body every mapping starts from. */
private fun apiError(
    code: String,
    cause: HoglakeException,
) = ApiErrorDto(error = code, detail = cause.message)

private fun rootMessage(t: Throwable): String =
    generateSequence(t) { it.cause }.mapNotNull { it.message }.lastOrNull() ?: "malformed request"

private suspend fun ApplicationCall.respondHoglakeFailure(cause: HoglakeException) {
    // A mount Client's relayed body can fail after its 200 is on the
    // wire. The proxy has already cut the connection and logged it;
    // there is no response left to write (store/MountHostClient.kt).
    // Anything else that fails after it answered is still worth a line.
    if (response.isCommitted) {
        val relayed =
            cause is HoglakeException.MountHostUnavailable || cause is HoglakeException.MountHostInvalidResponse
        if (!relayed) {
            log.warn(cause) { "exception after the response was sent for ${request.httpMethod.value}" }
        }
        return
    }
    val (status, body) = errorBody(cause)
    val invitesRetry =
        when (cause) {
            // Before its BackendUnavailable parent: an unknown outcome
            // invites a replay only when the replay converges. A keyless
            // commit's replay registers its files twice, an unconditional
            // set's undoes a write that landed in between, and a DDL's
            // applies twice (truncate) or is refused as already applied, so
            // their 503 carries no Retry-After, as PostgreSQL's lost COMMIT
            // acknowledgement carries none (#682).
            is HoglakeException.CommitOutcomeUnknown -> cause.replaySafe
            is HoglakeException.CommitQueueTimeout,
            is HoglakeException.BackendUnavailable,
            is HoglakeException.MountScanTimeout,
            is HoglakeException.MountScanBusy,
            is HoglakeException.MountHostUnavailable,
            is HoglakeException.MountProxyBusy,
            is PartitionLookupUnavailable,
            -> true
            else -> false
        }
    if (invitesRetry) {
        // A token hoglite refused as issued ahead of its clock passes after
        // a known delay; every other 503 backs off a beat.
        val retryAfter = (cause as? HoglakeException.BackendTokenNotYetValid)?.retryAfterSeconds
        response.headers.append(HttpHeaders.RetryAfter, retryAfter?.toString() ?: RETRY_AFTER_SECONDS)
    }
    if (cause is HoglakeException.Unauthenticated) {
        response.headers.append(HttpHeaders.WWWAuthenticate, bearerChallenge(cause))
    }
    // A mount Client relays the Host's refusal with the headers a
    // caller acts on: when to retry, and (401) the bearer challenge.
    if (cause is HoglakeException.MountHostRefused) {
        cause.retryAfterSeconds?.let { response.headers.append(HttpHeaders.RetryAfter, it.toString()) }
        if (cause.status == HttpStatusCode.Unauthorized.value) {
            response.headers.append(HttpHeaders.WWWAuthenticate, "Bearer error=\"${cause.code}\"")
        }
    }
    respond(status, body)
}
