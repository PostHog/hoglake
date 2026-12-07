package com.posthog.hoglake.auth

import com.posthog.hoglake.api.CommitRequestDto
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.store.CatalogStore
import io.ktor.server.application.ApplicationCall
import java.time.Instant
import java.util.UUID

/** True when this request carries a verified append-only table token (`tab`). */
internal val ApplicationCall.isAppendTableCaller: Boolean
    get() = hoglakeAuth.callerOrNull?.isAppendTableRestricted == true

/**
 * Allowed lowercase table UUIDs for [catalog] when this request carries a
 * verified append-only table token (`tab`), or null for unrestricted callers.
 */
internal fun ApplicationCall.appendAllowedTables(catalog: String): Set<String>? {
    val caller = hoglakeAuth.callerOrNull?.takeIf { it.isAppendTableRestricted } ?: return null
    return caller.tables[catalog].orEmpty()
}

/**
 * Record an append-token refusal in metrics and audit once per request.
 *
 * Verified `tab` callers are enforced in every auth mode, `warn` included.
 */
internal fun ApplicationCall.auditAppendRefusal(
    refusal: HoglakeException,
    catalog: String,
    at: String,
) {
    val service = application.attributes.getOrNull(AuthServiceKey) ?: return
    if (!attributes.contains(RefusalCountedKey)) {
        attributes.put(RefusalCountedKey, Unit)
        countRefusal(
            service,
            service.clientClass(this),
            hoglakeAuth.callerOrNull,
            attributes.getOrNull(RouteMatchKey),
            refusal,
            enforced = true,
            catalog = catalog,
            at = at,
        )
    }
}

/**
 * Step 1 of the append-only commit check, run before any store read or receipt replay.
 *
 * Rejects non-empty `deletes` with 403 (`at=append_body`) and any append entry
 * whose `expected_table_uuid` is missing or not in `tab` with 404 (`at=append_table`).
 */
internal fun ApplicationCall.requireAppendCommitBody(
    catalog: String,
    req: CommitRequestDto,
) {
    val caller = hoglakeAuth.callerOrNull?.takeIf { it.isAppendTableRestricted } ?: return
    if (req.deletes.isNotEmpty()) {
        val tables = req.deletes.joinToString(", ") { "${it.namespace}.${it.table}" }
        val refusal =
            HoglakeException.Forbidden(
                "append-only table token cannot send deletes on $tables in catalog '$catalog'",
            )
        auditAppendRefusal(refusal, catalog, at = "append_body")
        throw refusal
    }
    for (append in req.appends) {
        val expected = append.expectedTableUuid
        if (expected == null || !caller.allowsTable(catalog, expected)) {
            val refusal =
                HoglakeException.NotFound(
                    "table '${append.namespace}.${append.table}' in catalog '$catalog'",
                )
            auditAppendRefusal(refusal, catalog, at = "append_table")
            throw refusal
        }
    }
}

/**
 * Refuse a `tab` caller when the resolved [tableUuid] is not in `tab[catalog]`.
 *
 * Answers 404 worded as a missing table so unlisted tables are indistinguishable
 * from nonexistent ones.
 */
internal fun ApplicationCall.requireAppendTableUuid(
    catalog: String,
    namespace: String,
    table: String,
    tableUuid: UUID?,
) {
    val caller = hoglakeAuth.callerOrNull?.takeIf { it.isAppendTableRestricted } ?: return
    if (tableUuid == null || !caller.allowsTable(catalog, tableUuid)) {
        val refusal = HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
        auditAppendRefusal(refusal, catalog, at = "append_table")
        throw refusal
    }
}

/**
 * Run a table read for a `tab` caller, turning [HoglakeException.AmbiguousName]
 * into a 404 missing-table refusal so fold-equal sibling names are not disclosed,
 * and auditing any backend-raised append-table [HoglakeException.NotFound].
 */
internal inline fun <T> ApplicationCall.appendTableRead(
    catalog: String,
    namespace: String,
    table: String,
    read: () -> T,
): T {
    if (!isAppendTableCaller) return read()
    return try {
        read()
    } catch (_: HoglakeException.AmbiguousName) {
        val refusal = HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
        auditAppendRefusal(refusal, catalog, at = "append_table")
        throw refusal
    } catch (e: HoglakeException.NotFound) {
        e.auditAt?.let { auditAppendRefusal(e, catalog, at = it) }
        throw e
    }
}

/**
 * Resolve a table at [snapshot] or [atTimestamp] for a `tab` caller, check its
 * resolved UUID against `tab`, and return the pinned snapshot id for the read.
 *
 * Returns [snapshot] unchanged for non-`tab` callers.
 */
internal fun ApplicationCall.resolveAppendTableSnapshot(
    store: CatalogStore,
    catalog: String,
    namespace: String,
    table: String,
    snapshot: Long? = null,
    atTimestamp: Instant? = null,
): Long? {
    if (!isAppendTableCaller) return snapshot
    val info =
        appendTableRead(catalog, namespace, table) {
            // Pin unpinned reads to the catalog head snapshot first so both
            // this preflight check and the downstream read resolve the
            // namespace and table historically at the exact same snapshot.
            val pinned = snapshot ?: if (atTimestamp == null) store.getCatalog(catalog).headSnapshotId else null
            store.getTable(catalog, namespace, table, pinned, atTimestamp, totals = false)
        }
    requireAppendTableUuid(catalog, namespace, table, info.tableUuid)
    return info.readSnapshotId
}
