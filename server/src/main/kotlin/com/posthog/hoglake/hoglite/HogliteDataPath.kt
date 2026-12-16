package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.service.Identifiers
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.Collections
import java.util.IdentityHashMap
import java.util.UUID

/**
 * Shared Hoglite placement, trusted `data_path`, and transaction utilities
 * shared between the unified `MetadataDb` stack and Hoglite lifecycle/wiring.
 */
object HogliteDataPath {
    /** Default cap for a single Hoglite Parquet footer fetch (16 MiB). */
    const val DEFAULT_MAX_FOOTER_BYTES: Long = 64L * 1024 * 1024

    /** Default per-transaction retirement batch size for single-tenant SQLite. */
    const val DEFAULT_RETIREMENT_BATCH: Int = 500

    /** Catalog name placeholder inside `HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE`. */
    const val CATALOG: String = "{catalog}"

    /** SQLite foreign-keys enforcement probe (SELECT form allowed through /query). */
    internal const val FOREIGN_KEYS_PROBE_SQL: String = "SELECT foreign_keys FROM pragma_foreign_keys"

    fun isDataPathTemplate(template: String): Boolean = template.startsWith("s3://") && CATALOG in template

    /** [catalog]'s `data_path` under [template], without a trailing slash. */
    fun placement(
        template: String,
        catalog: String,
    ): String = template.replace(CATALOG, catalog).trimEnd('/')

    internal fun freshTxid(prefix: String): String = "$prefix:${UUID.randomUUID()}"

    /**
     * Stable 64-bit continuation scope identifier for a Hoglite tenant
     * incarnation (matches `HoglitePartitionLookup.incarnationId` so
     * in-flight scan and partition-lookup continuations remain valid across
     * upgrades).
     */
    internal fun incarnationId(tenant: String): Long =
        ByteBuffer.wrap(MessageDigest.getInstance("SHA-256").digest(tenant.toByteArray(Charsets.UTF_8))).long

    /**
     * Reconcile a catalog row's `data_path` with the engine's immutable
     * `X-Hoglite-Data-Path` header. Audits and counts any discrepancy and
     * returns the engine's manifest path when present.
     */
    internal fun servedDataPath(
        catalog: String,
        rowDataPath: String,
        served: String?,
    ): String {
        if (served != null && served.trimEnd('/') != rowDataPath.trimEnd('/')) {
            Metrics.hogliteDataPathMismatch(catalog)
            Audit.event(
                "data_path_mismatch",
                catalog,
                null,
                outcome = "invariant_violation",
                detail =
                    "meta.data_path='${Identifiers.cap(rowDataPath)}' (${rowDataPath.length} chars) differs " +
                        "from the tenant manifest's '$served'; acting on the manifest's",
            )
            return served
        }
        return served ?: rowDataPath
    }

    /**
     * Resolve the catalog's trusted `data_path` for storage-acting surfaces
     * (cleanup, compaction, hydration, uploads, and off-prefix read guards).
     *
     * Requires an independent trust anchor: either [template]
     * (`HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE`) or an engine-served
     * [served] header (`X-Hoglite-Data-Path`). Fails closed with
     * [HoglakeException.DataPathUnverified] when neither is available.
     */
    internal fun trustedDataPath(
        catalog: String,
        rowDataPath: String,
        served: String?,
        template: String?,
    ): String {
        val placed = template?.let { placement(it, catalog) }
        if (placed != null) {
            val candidate = if (served != null) servedDataPath(catalog, rowDataPath, served) else rowDataPath
            return if (candidate.trimEnd('/') == placed) placed else candidate
        }
        return served?.let { servedDataPath(catalog, rowDataPath, it) } ?: throw dataPathUnverified(catalog)
    }

    /**
     * Enforce that [trusted] agrees with [template] (when configured) on
     * [surface], auditing and counting any mismatch before throwing [refuse].
     */
    internal fun placedDataPath(
        catalog: String,
        trusted: String,
        template: String?,
        surface: String,
        refuse: (placed: String) -> Throwable,
    ): String {
        if (template == null) return trusted
        val placed = placement(template, catalog)
        if (trusted.trimEnd('/') == placed) return placed
        Metrics.hogliteDataPathPlacementMismatch(catalog, surface)
        Audit.event(
            "data_path_placement_mismatch",
            catalog,
            null,
            outcome = "invariant_violation",
            detail =
                "$surface refused: the tenant manifest's data_path '${Identifiers.cap(trusted)}' is not the " +
                    "catalog's placement '$placed' under HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE",
        )
        throw refuse(placed)
    }

    /** Resolve and verify [cat]'s trusted placement for [surface]. */
    internal fun resolveForSurface(
        catalog: String,
        cat: MetadataDbCatalogReader.CatalogRow,
        template: String?,
        surface: String,
        refuse: (placed: String) -> Throwable = { placed ->
            HoglakeException.DataPathUnverified(
                "$surface refused for catalog '$catalog': its data_path does not match this server's " +
                    "placement '$placed' (HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE)",
            )
        },
    ): String {
        val trusted = trustedDataPath(catalog, cat.dataPath, cat.servedDataPath, template)
        return placedDataPath(catalog, trusted, template, surface, refuse)
    }

    /** Resolve [cat]'s read-side effective `data_path` (preferring manifest header when served). */
    internal fun resolveForRead(
        catalog: String,
        cat: MetadataDbCatalogReader.CatalogRow,
    ): String = servedDataPath(catalog, cat.dataPath, cat.servedDataPath)

    internal fun dataPathUnverified(catalog: String): HoglakeException.DataPathUnverified =
        HoglakeException.DataPathUnverified(
            "catalog '$catalog' has no trusted data_path: its hoglite tenant was created before hoglite held " +
                "one, so nothing may delete or write under its prefix on the tenant's word; drop and recreate " +
                "the catalog (reads and commits are unaffected)",
        )

    /**
     * Find a token lapse ([HoglakeException.CommitOutcomeUnknown.tokenLapsed])
     * among [e]'s cause and suppressed chains.
     */
    internal fun tokenLapse(e: Throwable): HoglakeException.CommitOutcomeUnknown? {
        val seen = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
        val pending = ArrayDeque(listOf(e))
        while (pending.isNotEmpty() && seen.size < 32) {
            val next = pending.removeFirst()
            if (!seen.add(next)) continue
            if (next is HoglakeException.CommitOutcomeUnknown && next.tokenLapsed) return next
            next.cause?.let(pending::addLast)
            pending.addAll(next.suppressed)
        }
        return null
    }
}
