package com.posthog.hoglake.store

import com.posthog.hoglake.auth.PredicateGrant
import com.posthog.hoglake.auth.ProvenTeam
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.TableSummaryInfo
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.ReservedNamespaces
import com.posthog.hoglake.service.ScanPaging
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.TeamNamespaces
import java.time.Instant
import java.util.UUID

/**
 * One family of namespaces this server serves to relayed readers
 * (docs/auth-tenancy.md §6.5d), as `HOGLAKE_SERVED_NAMESPACES_FILE` states
 * it: a request for a canonical `team_<id>` ([TeamNamespaces.id]) under a
 * catalog this server does not hold is answered from the namespace of the
 * same name in [sourceCatalog], when that namespace is marked
 * `[predicateField] = <id>` for the caller's org. With [stream], the same
 * `team_<id>` also shows the published stream tables, with team `<id>`'s rows
 * only.
 */
data class ServedFamily(
    val family: String,
    val sourceCatalog: String,
    val predicateField: String,
    val stream: ServedStream? = null,
) {
    init {
        require(family == TeamNamespaces.FAMILY) {
            "the only served family is '${TeamNamespaces.FAMILY}', got '$family'"
        }
        require(Regex(Identifiers.CATALOG_NAME_PATTERN).matches(sourceCatalog)) {
            "a served family's source_catalog is a catalog name (${Identifiers.CATALOG_NAME_PATTERN}), " +
                "got '$sourceCatalog'"
        }
        require(Regex(Identifiers.PATTERN).matches(predicateField)) {
            "a served family's predicate_field is a field name (${Identifiers.PATTERN}), got '$predicateField'"
        }
    }

    /** What a refusal is counted against: the family, never a team id. */
    val label: String get() = TeamNamespaces.LABEL
}

/**
 * The stream tables a served `team_<id>` shows beside its imports
 * (docs/auth-tenancy.md §6.5d): [tables] of the namespace [namespace] in
 * [catalog], shared by every team and shown with one team's rows. [publishes]
 * and [reserves] are the only place that says which names are stream names.
 */
data class ServedStream(
    val catalog: String,
    val namespace: String,
    val tables: List<String>,
) {
    private val folded: Set<String> = tables.map(ReservedNamespaces::fold).toSet()

    init {
        require(Regex(Identifiers.CATALOG_NAME_PATTERN).matches(catalog)) {
            "a served stream's catalog is a catalog name (${Identifiers.CATALOG_NAME_PATTERN}), got '$catalog'"
        }
        require(Regex(Identifiers.PATTERN).matches(namespace) && !TeamNamespaces.hasShape(namespace)) {
            "a served stream's namespace is a namespace name (${Identifiers.PATTERN}) that is not a team's, " +
                "got '$namespace'"
        }
        require(tables.isNotEmpty()) { "a served stream's tables list at least one table" }
        val invalid = tables.firstOrNull { !Regex(Identifiers.PATTERN).matches(it) }
        require(invalid == null) { "a served stream's tables are table names (${Identifiers.PATTERN}), got '$invalid'" }
        require(folded.size == tables.size) {
            "a served stream's tables must differ in more than ASCII case, got $tables"
        }
    }

    /** Whether [name] is a published stream table: exactly one of [tables]. */
    fun publishes(name: String): Boolean = name in tables

    /** Whether [name] is a published table's name in any ASCII case: no import of that name is shown. */
    fun reserves(name: String): Boolean = ReservedNamespaces.fold(name) in folded

    /**
     * The one of [tables] that [name] names, compared after the ASCII fold as
     * every table name is (docs/identifier-case.md), or null. [tables] differ
     * in more than case, so there is at most one.
     */
    fun published(name: String): String? = tables.firstOrNull { Identifiers.foldEquals(it, name) }
}

/**
 * The stream half of one served `team_<id>`: [stream]'s tables, read by
 * [service] with team [team]'s rows only. Built only by `CatalogStoreSelector`
 * from the [ProvenTeam] the caller rule returned, so it never exists for a
 * caller the rule refused.
 */
class StreamHalf(
    val service: MountReadService,
    val stream: ServedStream,
    val team: ProvenTeam,
    /** The family's predicate field: the top-level column a stream table's object-prefix field must be. */
    val field: String,
    /** The caller's `prd` grant on [field]. A scan reads [team]'s files only while it holds that team. */
    val grant: PredicateGrant?,
    /** What the stream half's series are counted against: the family's label, never a team id. */
    val label: String,
)

/**
 * The read surface of a [CatalogBinding.Served]: bound to one namespace of
 * one source catalog, over this process's PostgreSQL store itself and not the
 * caller's grant view. The caller's token names its own catalog, which is not
 * the source's, so that view would refuse every read; the narrowness of this
 * object stands in for it. No method takes a catalog or a namespace, so a
 * route cannot point it elsewhere. Snapshots are the source catalog's own.
 *
 * With [stream], a name the stream publishes is the stream's table and is
 * read there, at the stream catalog's snapshots; an import of a name it
 * reserves is never shown. Without it, every answer is the import
 * namespace's alone.
 */
class ServedNamespaceReader(
    private val store: CatalogStore,
    private val sourceCatalog: String,
    private val namespace: String,
    /** The caller's own catalog: the only catalog name an error may carry. */
    private val pathCatalog: String,
    private val stream: StreamHalf? = null,
    /**
     * The source namespace the caller rule authorized at head
     * ([ProvenTeam.source]): its stored name and id. Every import read names
     * it by that stored name, and a pinned read must find the same id at its
     * pin, or the namespace is missing there.
     */
    private val source: NamespaceInfo,
) {
    /**
     * The namespace under its served name, without its containment. Only the
     * canonical name is served (`CatalogStoreSelector.servedBinding`), so the
     * source's stored spelling, which may differ in case, would name a path
     * that is not; a client builds its next request from this answer. It is
     * the authorized [source] namespace, at head and at a pin ([authorizedAt]).
     */
    fun namespace(
        snapshot: Long?,
        atTimestamp: Instant?,
    ): NamespaceInfo {
        authorizedAt(snapshot, atTimestamp)
        return NamespaceInfo(source.namespaceId, namespace)
    }

    /**
     * Refuses, as a missing namespace, a read at a pin (or at head, with
     * neither) where the source's stored name resolves to another namespace
     * than [source]: an earlier incarnation, or a fold-equal namespace that
     * existed only then. One namespace lookup.
     */
    private fun authorizedAt(
        snapshot: Long?,
        atTimestamp: Instant?,
    ) = translated("namespace '$namespace' in catalog '$pathCatalog'") {
        val found =
            if (snapshot == null && atTimestamp == null) {
                store.getNamespace(sourceCatalog, source.name).namespaceId
            } else {
                store.namespaceIdAt(sourceCatalog, source.name, snapshot, atTimestamp)
            }
        // MUTATION: drop this and a pinned read of the served name reads whatever the source name meant then.
        if (found != source.namespaceId) throw HoglakeException.NotFound("namespace")
    }

    /**
     * The import tables, and with [stream] its published tables in their
     * place, by name. [snapshot] is the import catalog's, so the stream
     * tables are then listed at their own catalog's head; [atTimestamp]
     * applies to both.
     */
    fun tables(
        snapshot: Long?,
        atTimestamp: Instant?,
    ): List<TableSummaryInfo> {
        authorizedAt(snapshot, atTimestamp)
        return translated("namespace '$namespace' in catalog '$pathCatalog'") {
            val imports = store.listTables(sourceCatalog, source.name, snapshot, atTimestamp)
            val half = stream ?: return@translated imports
            (imports.filterNot { half.stream.reserves(it.name) } + half.service.streamTables(half, atTimestamp))
                .sortedBy { it.name }
        }
    }

    fun table(
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        /** False skips an import table's file aggregate: for a caller that is not given the totals. */
        totals: Boolean = true,
    ): TableInfo {
        val streamed = streamFor(table)
        // An import's namespace answers as a missing namespace, before the table is asked for.
        if (streamed == null) authorizedAt(snapshot, atTimestamp)
        return translated(tableMissing(table)) {
            // The served name, never the source's stored spelling or the stream's own namespace.
            val (half, published) =
                streamed
                    ?: return@translated store
                        .getTable(sourceCatalog, source.name, table, snapshot, atTimestamp, totals)
                        .copy(namespace = namespace)
            half.service.streamTable(half, published, snapshot, atTimestamp).copy(namespace = namespace)
        }
    }

    fun scan(
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ScanService.ColumnStatsRequest?,
        splitOffsets: Boolean,
        validateFiles: ((List<ScanFile>) -> Unit)? = null,
        pageable: Boolean = true,
        expectedTableUuid: UUID? = null,
    ): List<ScanFile> {
        val streamed = streamFor(table)
        if (streamed == null) authorizedAt(snapshot, atTimestamp)
        return translated(tableMissing(table)) {
            val (half, published) =
                streamed
                    ?: return@translated store.planScan(
                        sourceCatalog,
                        source.name,
                        table,
                        snapshot,
                        atTimestamp,
                        columnStats,
                        splitOffsets,
                        validateFiles = validateFiles,
                        pageable = pageable,
                        expectedTableUuid = expectedTableUuid,
                    )
            half.service.streamScan(
                half,
                published,
                snapshot,
                atTimestamp,
                columnStats,
                splitOffsets,
                validateFiles,
                expectedTableUuid = expectedTableUuid,
            )
        }
    }

    /**
     * One page of [scan]'s plan. An import pages through the source store;
     * a stream table answers its whole plan as one page, and so never mints
     * a token: a token sent for one is refused.
     */
    fun scanPage(
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ScanService.ColumnStatsRequest?,
        splitOffsets: Boolean,
        paging: ScanPaging,
        partitionFilter: Map<Int, String> = emptyMap(),
        minBeginSnapshot: Long? = null,
    ): ScanPage {
        val streamed = streamFor(table)
        // Resolved here first, so a token past head is refused as the store refuses it.
        if (streamed == null) paging.resolving { authorizedAt(snapshot, atTimestamp) }
        return translated(tableMissing(table)) {
            val (half, published) =
                streamed
                    ?: return@translated store.planScanPage(
                        sourceCatalog,
                        source.name,
                        table,
                        snapshot,
                        atTimestamp,
                        columnStats,
                        splitOffsets,
                        paging,
                        partitionFilter,
                        minBeginSnapshot,
                    )
            if (paging.token != null) {
                throw HoglakeException.ScanPageTokenInvalid(
                    "mismatch",
                    "page_token does not belong to this table's scan; plan again from the first page",
                )
            }
            half.service.streamScanPage(
                half,
                published,
                snapshot,
                atTimestamp,
                columnStats,
                splitOffsets,
                partitionFilter = partitionFilter,
                minBeginSnapshot = minBeginSnapshot,
            )
        }
    }

    /**
     * The stream half and the published name [table] names, when [table] is
     * one in any ASCII case; null for an import. Every table name resolves by
     * fold (docs/identifier-case.md), so a case variant of a published name
     * is that stream table: an import of that name is never shown
     * ([ServedStream.reserves]), and the variant is not an import either.
     */
    private fun streamFor(table: String): Pair<StreamHalf, String>? {
        val half = stream ?: return null
        return half.stream.published(table)?.let { half to it }
    }

    private fun tableMissing(table: String) = "table '$namespace.$table' in catalog '$pathCatalog'"

    /**
     * The store words its refusals in the source catalog's terms: its name, the
     * head range, the expiry floor. An admitted caller gets the same statuses
     * in the path catalog's terms, with none of those, and none of the stream
     * catalog's or the stream namespace's names either. A name that resolves
     * to a legacy pair is missing too: the 422 `ambiguous_name` names the
     * source's stored spellings, and a served reader is a scoped caller,
     * which ambiguity answers 404 (docs/identifier-case.md, "Errors").
     */
    private fun <T> translated(
        missing: String,
        read: () -> T,
    ): T =
        try {
            read()
        } catch (_: HoglakeException.NotFound) {
            throw HoglakeException.NotFound(missing)
        } catch (_: HoglakeException.AmbiguousName) {
            throw HoglakeException.NotFound(missing)
        } catch (_: HoglakeException.Expired) {
            throw HoglakeException.Expired("the requested snapshot is below the expiry floor of catalog '$pathCatalog'")
        } catch (e: HoglakeException.ColumnStatsCapExceeded) {
            throw e
        } catch (e: HoglakeException.Validation) {
            val detail = e.message.orEmpty()
            if ("partition key_index" in detail) {
                val keyPart = detail.substringBefore(" for table ")
                val aritySuffix = detail.substringAfter(" (", "").let { if (it.isEmpty()) "" else " ($it" }
                throw HoglakeException.Validation("$keyPart$aritySuffix")
            }
            val names = listOfNotNull(sourceCatalog, stream?.stream?.catalog, stream?.stream?.namespace)
            if (names.any { it in detail } || "out of range" in detail) {
                throw HoglakeException.Validation("the requested snapshot is out of range for catalog '$pathCatalog'")
            }
            throw e
        }
}
