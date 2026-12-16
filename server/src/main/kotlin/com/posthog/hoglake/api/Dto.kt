package com.posthog.hoglake.api

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.annotation.JsonDeserialize
import com.fasterxml.jackson.databind.node.LongNode
import com.fasterxml.jackson.databind.node.NullNode
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.ChangesPlan
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.ConsumerOffset
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DeleteFile
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.DroppedCatalog
import com.posthog.hoglake.model.FileColumnStats
import com.posthog.hoglake.model.FileOrderingBounds
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.FileStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionFieldValues
import com.posthog.hoglake.model.PartitionValues
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.Snapshot
import com.posthog.hoglake.model.SnapshotResolution
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.TableFileEnds
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.TableSummaryInfo
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.observability.CatalogTotals
import com.posthog.hoglake.stats.BoundWire
import java.time.Instant
import java.util.UUID

/*
 * Wire DTOs mirroring the OpenAPI schemas (openapi/hoglake.yaml).
 *
 * Naming: Kotlin camelCase properties; the ObjectMapper installed in
 * App.module uses PropertyNamingStrategies.SNAKE_CASE, so the wire is
 * snake_case exactly as the spec spells it (head_snapshot_id, ...).
 *
 * Enums travel as their wire strings (ColType.wire / StatsState.wire /
 * ChangeKind.wire), never as Kotlin enum names. lower_bound/upper_bound
 * are `format: byte` — Jackson's native ByteArray <-> base64 mapping.
 */

// ---- errors --------------------------------------------------------------

/**
 * Every error body. `{error, detail}` for all but a few of them, and
 * NON_NULL omission keeps it exactly that shape — a client that parses
 * only those two is unaffected by the fields below.
 *
 * The re-prepare family (`ddl_since_read_snapshot`, `table_recreated`
 * and `object_prefix_violation`) carries more, because those are the
 * refusals whose recovery is not "retry": a caller has to know WHICH
 * tables to re-read and that replaying is futile, and making it regex
 * [detail] for that would be a contract in prose. `catalog_not_empty`
 * carries [reason] for the same reason: seven preconditions, seven
 * different things to go and do, one code. `reconciliation_required`
 * carries [barrierSnapshot] when caused by a truncate or replacement
 * barrier so a caller can split or reconcile around it without parsing
 * [detail].
 */
data class ApiErrorDto(
    val error: String,
    val detail: String? = null,
    /**
     * `ddl_since_read_snapshot`, `table_recreated` and
     * `object_prefix_violation`: the qualified tables the refusal is about.
     */
    val tables: List<String>? = null,
    /** `ddl_since_read_snapshot` only: the request's own read_snapshot. */
    val readSnapshot: Long? = null,
    /**
     * `reconciliation_required` only (when caused by a truncate or replacement
     * barrier): the earliest barrier snapshot in the requested changefeed window.
     */
    val barrierSnapshot: Long? = null,
    /** The recovery, when there is exactly one: `re-prepare`. */
    val retry: String? = null,
    /** Catalog drop precondition, or the partition lookup's busy/timeout reason. */
    val reason: String? = null,
)

// ---- catalogs ------------------------------------------------------------

private const val ORG_MARKED_CONTAINMENT = "org-marked-containment-v1"

data class CatalogDto(
    val name: String,
    val dataPath: String,
    val headSnapshotId: Long,
    val schemaVersion: Long,
    /** Expiry-floor snapshot's time; NON_NULL omits it until expiry first advances the floor. */
    val earliestSnapshotTime: Instant? = null,
    val capabilities: List<String> =
        listOf(
            "atomic-table-creation-v1",
            "idempotent-append-v1",
            "idempotent-delete-v1",
            "idempotent-mutation-v1",
            "guarded-table-lifecycle-v1",
            "atomic-table-replacement-v1",
            "guarded-schema-evolution-v1",
            "recursive-write-schema-v1",
            "atomic-partitioned-table-creation-v1",
            "atomic-sorted-table-creation-v1",
            "versioned-table-metadata-v1",
            "claimed-uploads-v1",
            "atomic-dml-transactions-v1",
            "object-prefix-layout-v1",
            "mutable-variant-shredding-v1",
            "atomic-partition-replacement-v1",
            // Names resolve after folding ASCII case and responses carry
            // the stored spelling (docs/identifier-case.md). A client
            // reads it to tell this server from one that matches exactly.
            "case-insensitive-names-v1",
            ORG_MARKED_CONTAINMENT,
        ),
    /**
     * Live totals from the metrics sampler's last pass — display
     * numbers, not a consistency primitive, and the same provenance as
     * the instance totals on GET /v1/info.
     *
     * All three are OMITTED rather than zeroed when the catalog has not
     * been sampled yet (the boot window, or a catalog created since the
     * last pass): an unsampled catalog and an empty one are different
     * facts, and zero would assert the wrong one. table_count counts
     * live tables; live_rows is gross of deletion-vector masking, as
     * /v1/info's totals are.
     *
     * live_rows and live_size_bytes are AS OF THE CATALOG'S MAINTENANCE
     * SUMMARY PUBLISHED GENERATION (minutes behind head on a large
     * catalog), and omitted — table_count still present — while the
     * catalog has no generation with published totals: the sampler
     * never reads a catalog's manifest for them (#269). live_rows is
     * also omitted while the generation did not measure rows.
     */
    val tableCount: Long? = null,
    val liveRows: Long? = null,
    val liveSizeBytes: Long? = null,
    /**
     * Commit time of the oldest RETAINED snapshot, from the same sample
     * as the totals above (so OMITTED, not zeroed, until first sampled).
     * Distinct from [earliestSnapshotTime]: that is the expiry floor and
     * stays null until expiry advances it, which would read a never-
     * expired catalog — the one that retains its FIRST snapshot — as
     * having none. This is MIN(snapshot_time) and is right either way.
     * An instant, not an age: the client renders "3 days ago" live.
     */
    val oldestSnapshotTime: Instant? = null,
)

/**
 * The DELETE /v1/catalogs/{catalog} body: which catalog went, and the
 * prefix nothing was deleted under (see [DroppedCatalog]).
 */
data class DroppedCatalogDto(
    val name: String,
    val dataPath: String,
)

fun DroppedCatalog.toDto() = DroppedCatalogDto(name, dataPath)

fun CatalogInfo.toDto(totals: CatalogTotals? = null) =
    CatalogDto(
        name = name,
        dataPath = dataPath,
        headSnapshotId = headSnapshotId,
        schemaVersion = schemaVersion,
        earliestSnapshotTime = earliestSnapshotTime,
        capabilities =
            CatalogDto("", "", 0, 0).capabilities.filter { orgMarkedContainment || it != ORG_MARKED_CONTAINMENT },
        tableCount = totals?.tableCount,
        liveRows = totals?.liveRows,
        liveSizeBytes = totals?.liveBytes,
        oldestSnapshotTime = totals?.oldestSnapshotTime,
    )

data class CreateCatalogRequestDto(
    val name: String,
    val dataPath: String,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
)

data class OperationMetadataDto(
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
)

// ---- namespaces ----------------------------------------------------------

data class NamespaceDto(
    val name: String,
    /** Present on every namespace this server holds; absent on a remote schema, which has no id here. */
    val namespaceId: Long? = null,
    /** Present when the namespace is contained (V33). */
    val containment: NamespaceContainmentDto? = null,
    /**
     * Present, and true, only on a remote schema: a read-only namespace
     * another hoglake serves (docs/auth-tenancy.md §6.5c). A namespace
     * listing writes such an entry from configuration and the caller's
     * token, so it carries a name and this flag and nothing else.
     */
    val remote: Boolean? = null,
)

data class NamespaceContainmentDto(val field: String, val value: Long, val org: String? = null)

fun NamespaceInfo.toDto() =
    NamespaceDto(name, namespaceId, containment?.let { NamespaceContainmentDto(it.field, it.value, it.org) })

data class CreateNamespaceRequestDto(
    val name: String,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
    /** Operator-only: the namespace is created already marked, as `PUT .../containment` marks one. */
    val containment: NamespaceContainmentDto? = null,
)

// ---- tables --------------------------------------------------------------

data class ColumnDefDto(
    val name: String,
    val type: String,
    val typeParams: Map<String, Any?>? = null,
    val nullable: Boolean = true,
    /**
     * Children of a container type (list/struct/map). Recursive, and
     * bounded by the depth cap the service enforces
     * ([com.posthog.hoglake.model.MAX_COLUMN_NESTING_DEPTH]) — Jackson
     * itself will refuse a pathologically deep body first
     * (StreamReadConstraints), which is a 400 rather than a stack
     * overflow.
     */
    val children: List<ColumnDefDto>? = null,
    val comment: String? = null,
) {
    fun toModel(): ColumnDef =
        ColumnDef(
            name = name,
            // parseWire, not fromWire: a permanently unsupported DuckLake
            // type name gets a 422 that names the type and says WHY, so a
            // client stops trying instead of hunting for a spelling.
            type = ColType.parseWire(type) { "unknown column type '$type' for column '$name'" },
            typeParams = typeParams,
            nullable = nullable,
            children = children?.map { it.toModel() },
            comment = comment,
        )
}

data class CreateTableRequestDto(
    val name: String,
    val columns: List<ColumnDefDto>,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
)

data class ColumnDto(
    val name: String,
    val type: String,
    val typeParams: Map<String, Any?>?,
    val nullable: Boolean,
    val fieldId: Long,
    val ordinal: Int,
    /**
     * Children of a container type, with their assigned field ids;
     * NON_NULL omits it entirely for a scalar column, so a pre-phase-2
     * client sees the shape it always saw.
     */
    val children: List<ColumnDto>? = null,
    val comment: String? = null,
)

fun Column.toDto(): ColumnDto =
    ColumnDto(
        name = def.name,
        comment = def.comment,
        type = def.type.wire,
        typeParams = def.typeParams,
        nullable = def.nullable,
        fieldId = fieldId,
        ordinal = ordinal,
        children = if (def.type.isNested) children.map { it.toDto() } else null,
    )

/**
 * One row of a namespace listing.
 *
 * `comment` and `earliestSnapshotId` are nullable and therefore OMITTED
 * by the wire mapper's NON_NULL inclusion when unset — an older client
 * that never saw them reads the shape it always read, and the spec
 * lists neither as required. Everything else is always present, which
 * is what `TableSummarySpecParityTest` pins against the spec's own
 * `required` list rather than against a second copy of it here.
 */
data class TableSummaryDto(
    val name: String,
    val tableUuid: UUID,
    val recordCount: Long,
    val fileCount: Long,
    val fileSizeBytes: Long,
    val snapshotCount: Long,
    val comment: String? = null,
    val earliestSnapshotId: Long? = null,
)

fun TableSummaryInfo.toDto() =
    TableSummaryDto(
        name = name,
        tableUuid = tableUuid,
        recordCount = recordCount,
        fileCount = fileCount,
        fileSizeBytes = fileSizeBytes,
        snapshotCount = snapshotCount,
        comment = comment,
        earliestSnapshotId = earliestSnapshotId,
    )

data class TableDto(
    val name: String,
    val namespace: String,
    val tableUuid: UUID,
    val columns: List<ColumnDto>,
    /**
     * The snapshot this response was resolved at — head when the caller
     * named none. ALWAYS present, on every path including
     * `totals=false`, because it describes the read and not the totals.
     *
     * A writer caches the whole response and sends this as a commit's
     * `read_snapshot`, so the server's OCC validates the cache and the
     * writer stops fetching the table per flush.
     *
     * Deliberately NOT [snapshotId]: that one is a DDL receipt marker
     * whose ABSENCE on a read is a contract released clients depend on
     * (see TableInfo.readSnapshotId).
     */
    val readSnapshotId: Long,
    /*
     * The three totals, ABSENT under NON_NULL rather than zeroed, and
     * absence has exactly two causes (#232):
     *
     *  - the caller passed `?totals=false`, which is the identity read:
     *    UUID, columns, specs, and no file read of any kind. The read a
     *    writer fetching a table's schema per flush should make;
     *    pyhoglake sends it from its next release.
     *  - a head read the maintenance sampler's published generation does
     *    not answer for: it has never published, the table was created
     *    above its snapshot, or the generation predates V22's row
     *    measures. "Not yet sampled", never 0 — an unsampled table and
     *    an empty one are different facts, and the tier read keeps them
     *    apart (a covered table with no files reports real zeros).
     *
     * The two are not distinguished ON THE WIRE, and they do not need to
     * be: the caller knows which one it asked for. What distinguishes a
     * SAMPLED number from an EXACT one is [totalsSnapshotId].
     */
    val recordCount: Long? = null,
    val fileCount: Long? = null,
    val fileSizeBytes: Long? = null,
    val deleteCount: Long? = null,
    /**
     * The snapshot the three totals above are exact as of, present
     * exactly when they are a sample.
     *
     * THE FRESHNESS FIELD A CALLER CAN RECONCILE. This repo dates a
     * sample by snapshot — `PartitionListingService`'s "the sample is at
     * the sampler's snapshot, which the response states" — because a
     * snapshot can be compared against a time-travel read of the same
     * table and a wall clock cannot.
     *
     * Absent on a time-travel read (the numbers are exact at the
     * snapshot the caller named), on a create/alter receipt (exact at
     * the snapshot the DDL just made), under `totals=false`, and when
     * the sample does not cover the table.
     */
    val totalsSnapshotId: Long? = null,
    /**
     * When [totalsSnapshotId] was captured — the instant the published
     * generation's SCAN BEGAN, not the instant it published.
     *
     * A generation runs for tens of minutes, so the publish instant
     * would date these numbers up to that far after they were true;
     * `PartitionListing`'s own comment is where that is written down.
     * Absent exactly when [totalsSnapshotId] is.
     */
    val totalsAsOf: Instant? = null,
    /**
     * The spec visible at the requested snapshot (AlterDto's shape);
     * NON_NULL omits it for an unpartitioned table.
     */
    val partitionSpec: AlterPartitionSpecDto? = null,
    /** Sort order at the requested snapshot; NON_NULL omits when unsorted. */
    val sortSpec: AlterSortSpecDto? = null,
    /**
     * The object-prefix field's column name at the requested snapshot;
     * NON_NULL omits it when the option is off, so a client that predates
     * the option sees the same body it always did.
     */
    val objectPrefixField: String? = null,
    val comment: String? = null,
    val properties: Map<String, String> = emptyMap(),
    /**
     * The snapshot the DDL commit created — set by createTable and
     * alterTable (the only TableInfo producers that allocate a snapshot),
     * absent under NON_NULL on every read. Nullable because a READ of the
     * same Table shape carries no snapshot: stamping one there would dress
     * a read up as the commit that made it. This is what lets a
     * transactional client pin its post-DDL reads to the snapshot its own
     * DDL made instead of racing a separate head read.
     */
    val snapshotId: Long? = null,
    /**
     * Present, and true, only on a table of a namespace this server serves
     * to relayed readers (docs/auth-tenancy.md §6.5d): a remote schema's
     * table. Its [readSnapshotId] is then a snapshot of the catalog that
     * holds the table, which a reader pins for that table and sends back.
     * Set by the served get-table route alone, so every other table answer,
     * create receipt and alter receipt is the body it was.
     */
    val remote: Boolean? = null,
)

fun TableInfo.toDto() =
    TableDto(
        name = name,
        namespace = namespace,
        tableUuid = tableUuid,
        columns = columns.map { it.toDto() },
        readSnapshotId = readSnapshotId,
        recordCount = recordCount,
        fileCount = fileCount,
        fileSizeBytes = fileSizeBytes,
        deleteCount = deleteCount,
        totalsSnapshotId = totalsSnapshotId,
        totalsAsOf = totalsAsOf,
        partitionSpec = partitionSpec?.toAlterDto(),
        sortSpec = sortSpec?.toAlterDto(),
        objectPrefixField = objectPrefixField,
        comment = comment,
        properties = properties,
        snapshotId = snapshotId,
    )

// ---- commits -------------------------------------------------------------

data class ColumnStatsDto(
    val fieldId: Long,
    val valueCount: Long,
    val nullCount: Long,
    val nanCount: Long? = null,
    val sizeBytes: Long? = null,
    val lowerBound: ByteArray? = null,
    val upperBound: ByteArray? = null,
) {
    fun toModel() =
        ColumnStats(
            fieldId = fieldId,
            valueCount = valueCount,
            nullCount = nullCount,
            nanCount = nanCount,
            sizeBytes = sizeBytes,
            lowerBound = lowerBound,
            upperBound = upperBound,
        )

    // ByteArray members: identity equals/hashCode are fine — DTOs are
    // one-way carriers, never compared.
}

data class FileRegistrationDto(
    val path: String,
    val recordCount: Long,
    val fileSizeBytes: Long,
    val footerSize: Long? = null,
    val columnStats: List<ColumnStatsDto>? = null,
    val partitionValues: List<String?>? = null,
    /** Optional row-group start offsets from a footer-shipping writer; validated at commit. */
    val splitOffsets: List<Long>? = null,
) {
    fun toModel() =
        FileRegistration(
            path = path,
            recordCount = recordCount,
            fileSizeBytes = fileSizeBytes,
            footerSize = footerSize,
            columnStats = columnStats?.map { it.toModel() },
            partitionValues = partitionValues,
            splitOffsets = splitOffsets,
        )
}

data class TableAppendDto(
    val namespace: String,
    val table: String,
    val files: List<FileRegistrationDto>,
    val expectedTableUuid: UUID? = null,
) {
    fun toModel(): TableAppend {
        if (files.isEmpty()) {
            throw HoglakeException.Validation("append to $namespace.$table has no files")
        }
        return TableAppend(namespace, table, files.map { it.toModel() }, expectedTableUuid)
    }
}

data class DeleteFileRegistrationDto(
    val dataFileId: Long,
    val path: String,
    val deleteCount: Long,
    val fileSizeBytes: Long,
    val dataFilePath: String? = null,
) {
    fun toModel() =
        DeleteFileRegistration(
            dataFileId = dataFileId,
            path = path,
            deleteCount = deleteCount,
            fileSizeBytes = fileSizeBytes,
            dataFilePath = dataFilePath,
        )
}

data class TableDeletesDto(
    val namespace: String,
    val table: String,
    val files: List<DeleteFileRegistrationDto>,
    val expectedTableUuid: UUID? = null,
) {
    fun toModel(allowEmpty: Boolean = false): TableDeletes {
        if (files.isEmpty() && !allowEmpty) {
            throw HoglakeException.Validation("deletes for $namespace.$table have no files")
        }
        return TableDeletes(namespace, table, files.map { it.toModel() }, expectedTableUuid)
    }
}

data class CommitRequestDto(
    val readSnapshot: Long? = null,
    // Both default empty per the spec: at least one must be non-empty,
    // which CommitService enforces (422 validation, not a 400).
    val appends: List<TableAppendDto> = emptyList(),
    val deletes: List<TableDeletesDto> = emptyList(),
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
    val idempotencyKey: UUID? = null,
) {
    fun toModel(allowEmptyDeletes: Boolean = false) =
        CommitRequest(
            readSnapshot = readSnapshot,
            appends = appends.map { it.toModel() },
            deletes = deletes.map { it.toModel(allowEmptyDeletes) },
            author = author,
            message = message,
            idempotencyKey = idempotencyKey,
        )
}

data class TableFileEndsDto(
    val namespace: String,
    val table: String,
    val expectedTableUuid: UUID,
    val partitions: List<List<String?>>? = null,
    val allFiles: Boolean = false,
) {
    fun toModel() = TableFileEnds(namespace, table, expectedTableUuid, partitions, allFiles)
}

/**
 * The body of `POST /commit/replacements/prepared`: a [CommitRequestDto] plus
 * [fileEnds]. A separate type so the older commit routes keep rejecting
 * `file_ends` as an unknown property rather than ignoring it. `deletes` and
 * `require_unchanged_tables` are accepted only so the route can refuse them
 * with the 400 the contract names, instead of a parse error that says less.
 */
data class ReplacementRequestDto(
    val readSnapshot: Long? = null,
    val appends: List<TableAppendDto> = emptyList(),
    val deletes: List<TableDeletesDto> = emptyList(),
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
    val idempotencyKey: UUID? = null,
    val requireUnchangedTables: Boolean? = null,
    val fileEnds: List<TableFileEndsDto>? = null,
) {
    fun toModel() =
        CommitRequest(
            readSnapshot = readSnapshot,
            appends = appends.map { it.toModel() },
            author = author,
            message = message,
            idempotencyKey = idempotencyKey,
            fileEnds = fileEnds?.map { it.toModel() },
        )
}

data class CommitReceiptDto(
    val operationId: UUID,
    val snapshotId: Long,
    val schemaVersion: Long,
    val endedFiles: Long? = null,
)

/** [endedFiles] is NON_NULL on the wire: only a replacement reports it. */
data class CommitResultDto(val snapshotId: Long, val schemaVersion: Long, val endedFiles: Long? = null)

fun CommitResult.toDto() = CommitResultDto(snapshotId, schemaVersion, endedFiles)

// ---- files + changefeed --------------------------------------------------

data class DataFileDto(
    val dataFileId: Long,
    val path: String,
    val fileFormat: String,
    val recordCount: Long,
    val fileSizeBytes: Long,
    val footerSize: Long?,
    val rowIdStart: Long,
    val statsState: String,
    val beginSnapshot: Long,
    // Partitioning binding; NON_NULL inclusion drops both when absent
    // (unpartitioned file, or a read path that does not load them).
    val specId: Long? = null,
    val partitionValues: List<String?>? = null,
    /** True for compaction outputs: row ids ride the physical _hog_row_id column. */
    val explicitRowIds: Boolean = false,
    /**
     * The file's ordering-key range; the files LISTING fills it, the
     * changefeed and the scan plan leave it absent (NON_NULL omits it).
     */
    val orderingBounds: FileOrderingBoundsDto? = null,
    /**
     * A `provided` file's stats rows, filled by the scan plan only when
     * asked (`include=column_stats`); the listing and the changefeed never
     * carry it, and NON_NULL omits it for a pending or failed file.
     */
    val columnStats: List<ScanColumnStatsDto>? = null,
    /**
     * The file's row-group start offsets, filled by the scan plan only
     * when asked (`include=split_offsets`) and only when the catalog has
     * them; the listing and the changefeed never carry it, and NON_NULL
     * omits it for a file with none.
     */
    val splitOffsets: List<Long>? = null,
)

/**
 * One column's statistics in a scan plan: [FileColumnStatsDto] minus the
 * column identity (name, path, type, type_params) — per-TABLE facts the
 * engine already holds by field id, which repeated per file x column were
 * the bulk of a wide table's plan. The bounds are rendered by the same
 * [renderBoundOrNull] as the stats endpoint's, so the tokens are
 * identical; JsonNode for the same explicit-null reason.
 */
data class ScanColumnStatsDto(
    val fieldId: Long,
    val valueCount: Long,
    val nullCount: Long,
    val nanCount: Long? = null,
    val lowerBound: JsonNode,
    val upperBound: JsonNode,
)

fun FileColumnStats.toScanDto(): ScanColumnStatsDto =
    ScanColumnStatsDto(
        fieldId = fieldId,
        valueCount = stats.valueCount,
        nullCount = stats.nullCount,
        nanCount = stats.nanCount,
        lowerBound = renderBoundOrNull(this, stats.lowerBound),
        upperBound = renderBoundOrNull(this, stats.upperBound),
    )

/**
 * A file's range along the key its table is ordered by (GET
 * .../files). [fieldId] names the sort-spec field the bounds belong to;
 * ABSENT means the table is unsorted and the bounds are the file's
 * row-id span, the implicit ordering key — the row id is not a catalog
 * column and has no field id to give.
 *
 * `lower_bound`/`upper_bound` are typed [JsonNode] for the same reason
 * [FileColumnStatsDto]'s are: a JSON null is an ANSWER here, not an
 * absence. On a sort key it is "no bound stored, so do not prune"; on a
 * row-id span it is "unknown", which a compaction output's maximum
 * genuinely is. NON_NULL inclusion would silently drop either, and the
 * reader would see a range with one end missing rather than a stated
 * one.
 */
data class FileOrderingBoundsDto(
    val fieldId: Long? = null,
    val lowerBound: JsonNode,
    val upperBound: JsonNode,
)

fun FileOrderingBounds.toDto(): FileOrderingBoundsDto =
    when (this) {
        is FileOrderingBounds.SortKey ->
            FileOrderingBoundsDto(
                fieldId = column.fieldId,
                lowerBound = renderBoundOrNull(column, column.stats.lowerBound),
                upperBound = renderBoundOrNull(column, column.stats.upperBound),
            )
        is FileOrderingBounds.RowIds ->
            FileOrderingBoundsDto(
                lowerBound = LongNode.valueOf(lower),
                upperBound = upper?.let { LongNode.valueOf(it) } ?: NullNode.instance,
            )
    }

fun DataFile.toDto() =
    DataFileDto(
        dataFileId = dataFileId,
        path = path,
        fileFormat = fileFormat,
        recordCount = recordCount,
        fileSizeBytes = fileSizeBytes,
        footerSize = footerSize,
        rowIdStart = rowIdStart,
        statsState = statsState.wire,
        beginSnapshot = beginSnapshot,
        specId = specId,
        partitionValues = partitionValues,
        explicitRowIds = explicitRowIds,
        orderingBounds = orderingBounds?.toDto(),
        columnStats = columnStats?.map { it.toScanDto() },
        splitOffsets = splitOffsets,
    )

// ---- distinct partition values (filter-by-partition dropdown) ----------------

/**
 * GET .../tables/{t}/partitions/values — one partition field with the
 * distinct stored values it takes across the table's live files. `values`
 * are the TRANSFORMED strings the writer stored, returned verbatim so the
 * caller can echo one back as a `partition=key_index:value` filter with no
 * encoding on either side; the caller decodes them for display exactly as
 * it does the files table's partition column. `truncated` marks a field
 * whose cardinality exceeded the cap, so a partial list is never mistaken
 * for the whole set.
 */
data class PartitionFieldValuesDto(
    val sourceFieldId: Long,
    val transform: String,
    val transformParam: Int? = null,
    val values: List<String?>,
    val truncated: Boolean,
)

data class PartitionValuesDto(
    val specId: Long,
    val fields: List<PartitionFieldValuesDto>,
)

fun PartitionFieldValues.toDto() =
    PartitionFieldValuesDto(
        sourceFieldId = sourceFieldId,
        transform = transform.wire,
        transformParam = transformParam,
        values = values,
        truncated = truncated,
    )

fun PartitionValues.toDto() = PartitionValuesDto(specId, fields.map { it.toDto() })

// ---- per-file column statistics (decoded bounds) ---------------------------

/**
 * GET .../files/{fileId}/stats — one stats row with its bounds DECODED
 * to the JSON wire conventions (stats/BoundWire; documented on the
 * spec's FileColumnStats schema). `lower`/`upper` are typed [JsonNode]
 * rather than Kotlin nullables so an all-null column's stored NULL
 * bound serializes as an EXPLICIT JSON null (the global NON_NULL
 * inclusion would silently omit a null property — and "null bound" is
 * an answer, not an absence).
 */
data class FileColumnStatsDto(
    val fieldId: Long,
    val name: String,
    val path: String,
    val type: String,
    val typeParams: Map<String, Any?>? = null,
    val valueCount: Long,
    val nullCount: Long,
    val nanCount: Long? = null,
    val sizeBytes: Long? = null,
    val lowerBound: JsonNode,
    val upperBound: JsonNode,
)

data class FileStatsDto(
    val dataFileId: Long,
    val statsState: String,
    val columns: List<FileColumnStatsDto>,
    /** Present iff the file has no stats rows (stats_state != provided). */
    val noStatsReason: String? = null,
)

fun FileStats.toDto(): FileStatsDto =
    FileStatsDto(
        dataFileId = dataFileId,
        statsState = statsState.wire,
        columns = columns.map { it.toDto() },
        noStatsReason =
            when (statsState) {
                StatsState.PROVIDED -> null
                StatsState.PENDING ->
                    "stats_state is 'pending': column statistics have not been hydrated yet, " +
                        "so no per-column rows exist; with no bounds, callers must not prune " +
                        "this file"
                StatsState.FAILED ->
                    "stats_state is 'failed': stats hydration failed structurally " +
                        "(see POST .../maintenance/rehydrate), so no per-column rows exist; " +
                        "with no bounds, callers must not prune this file"
            },
    )

fun FileColumnStats.toDto(): FileColumnStatsDto =
    FileColumnStatsDto(
        fieldId = fieldId,
        name = name,
        path = path,
        type = type.wire,
        typeParams = typeParams,
        valueCount = stats.valueCount,
        nullCount = stats.nullCount,
        nanCount = stats.nanCount,
        sizeBytes = stats.sizeBytes,
        lowerBound = renderBoundOrNull(this, stats.lowerBound),
        upperBound = renderBoundOrNull(this, stats.upperBound),
    )

/**
 * A stored bound as wire JSON, or JSON null when there is none — and
 * ALSO null when the stored bytes cannot be decoded/rendered under the
 * column's live type (a stale-width bound from a pre-promote writer,
 * an out-of-domain value): the "NULL, never guessed" read-side dual. A
 * bound the reader cannot decode is treated as absent, and the spec
 * says absent bounds mean "do not prune". Never a 500: this endpoint
 * reports the store, it does not vouch for it.
 */
private fun renderBoundOrNull(
    column: FileColumnStats,
    bytes: ByteArray?,
): JsonNode {
    if (bytes == null) return NullNode.instance
    return try {
        BoundWire.render(
            column.type,
            BoundWire.scaleOf(column.typeParams),
            bytes,
        )
    } catch (_: IllegalArgumentException) {
        NullNode.instance
    }
}

// ---- scan planning -------------------------------------------------------

data class DeleteFileDto(
    val deleteFileId: Long,
    val dataFileId: Long,
    val path: String,
    val fileFormat: String,
    val deleteCount: Long,
    val fileSizeBytes: Long,
    val beginSnapshot: Long,
)

fun DeleteFile.toDto() =
    DeleteFileDto(
        deleteFileId = deleteFileId,
        dataFileId = dataFileId,
        path = path,
        fileFormat = fileFormat,
        deleteCount = deleteCount,
        fileSizeBytes = fileSizeBytes,
        beginSnapshot = beginSnapshot,
    )

data class ScanFileDto(
    val dataFile: DataFileDto,
    val deleteFile: DeleteFileDto? = null,
    /**
     * The file's team id, carried only by a mount's scoped scan (plan row
     * 1.3h) so the Client can vend a per-team credential for it; NON_NULL
     * omits it on every ordinary scan.
     */
    val teamId: Long? = null,
)

fun ScanFile.toDto() =
    ScanFileDto(
        dataFile = dataFile.toDto(),
        deleteFile = deleteFile?.toDto(),
        teamId = teamId,
    )

data class ScanPageDto(
    val snapshotId: Long,
    val tableUuid: UUID,
    val files: List<ScanFileDto>,
    /** Explicit `null` on the last page: only a null token ends the plan. */
    @get:JsonInclude(JsonInclude.Include.ALWAYS)
    val nextPageToken: String?,
)

fun ScanPage.toDto() = ScanPageDto(snapshotId, tableUuid, files.map { it.toDto() }, nextPageToken)

data class ChangePlanDto(
    val tableUuid: UUID,
    val fromSnapshot: Long,
    val toSnapshot: Long,
    val files: List<DataFileDto>,
    /** DVs registered in (from, to] — the deletions feed. */
    val deleteFiles: List<DeleteFileDto>,
)

fun ChangesPlan.toDto() =
    ChangePlanDto(
        tableUuid = tableUuid,
        fromSnapshot = fromSnapshot,
        toSnapshot = toSnapshot,
        files = files.map { it.toDto() },
        deleteFiles = deleteFiles.map { it.toDto() },
    )

// ---- views ---------------------------------------------------------------

data class ViewDto(
    val name: String,
    val namespace: String,
    val viewUuid: UUID,
    val dialect: String,
    val sql: String,
)

fun ViewInfo.toDto() =
    ViewDto(
        name = name,
        namespace = namespace,
        viewUuid = viewUuid,
        dialect = dialect,
        sql = sql,
    )

data class CreateViewRequestDto(
    val name: String,
    /** Stored verbatim — the server never parses view SQL. */
    val sql: String,
    val dialect: String = "trino",
    val replace: Boolean = false,
    val expectedViewUuid: UUID? = null,
    val expectedDialect: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
)

data class RenameViewRequestDto(
    val newName: String,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val author: String? = null,
    @JsonDeserialize(using = OperationTextDeserializer::class)
    val message: String? = null,
)

// ---- snapshots -----------------------------------------------------------

data class SnapshotChangeDto(val kind: String, val objectId: Long)

data class SnapshotResolutionDto(val snapshotId: Long, val snapshotTime: Instant)

fun SnapshotResolution.toDto() = SnapshotResolutionDto(snapshotId, snapshotTime)

data class SnapshotDto(
    val snapshotId: Long,
    val snapshotTime: Instant,
    val schemaVersion: Long,
    val author: String?,
    val message: String?,
    val changes: List<SnapshotChangeDto>,
)

fun Snapshot.toDto() =
    SnapshotDto(
        snapshotId = snapshotId,
        snapshotTime = snapshotTime,
        schemaVersion = schemaVersion,
        author = author,
        message = message,
        changes = changes.map { SnapshotChangeDto(it.kind.wire, it.objectId) },
    )

data class SnapshotPageDto(val snapshots: List<SnapshotDto>, val hasMore: Boolean)

// ---- consumer offsets ----------------------------------------------------

data class ConsumerOffsetDto(
    val consumerId: String,
    val tableUuid: UUID,
    val committedSnapshot: Long,
    val updatedAt: Instant,
)

fun ConsumerOffset.toDto() = ConsumerOffsetDto(consumerId, tableUuid, committedSnapshot, updatedAt)

data class CommitOffsetRequestDto(val snapshotId: Long)

/**
 * GET /v1/info — instance identity plus live-data totals for the webui
 * header. Name omitted when unset; totals come from the metrics
 * sampler's last pass (each catalog as of its maintenance summary's
 * published generation; a catalog without one contributes nothing and
 * is counted in unsampledCatalogs) and are omitted in the boot window
 * before it. The two sums are also omitted, with unsampledCatalogs
 * alone present, while catalogs exist but none has published totals:
 * a sum over nothing is 0, which would read as an empty warehouse.
 * Version is the running server's own, always present (BuildInfo falls
 * back to "unknown" rather than omitting it — "which version is this?"
 * having no answer is itself the answer an operator needs).
 *
 * Build is the packaging stamp and is omitted on any build nobody
 * stamped — every local build, every PR image. Absent means "not off
 * the pipeline", which is why it is a separate optional field and not
 * folded into `version`: `version` is the contract version the spec is
 * gated against, and it must keep meaning exactly that.
 */
data class InstanceInfoDto(
    val name: String?,
    val version: String,
    val build: String?,
    val totalRows: Long?,
    val totalSizeBytes: Long?,
    /** Catalogs left out of BOTH totals: no published live totals, or none for rows. Omitted before the first sample. */
    val unsampledCatalogs: Int? = null,
    val uiTheme: String? = null,
)

/** One row of the catalog-wide consumer listing (GET /consumers). */
data class ConsumerTableOffsetDto(
    val tableUuid: UUID,
    val committedSnapshot: Long,
    val updatedAt: Instant,
    val namespace: String?,
    val tableName: String?,
    val tableDropped: Boolean,
)

data class ConsumerSummaryDto(
    val consumerId: String,
    val offsets: List<ConsumerTableOffsetDto>,
)

data class ConsumerListDto(val consumers: List<ConsumerSummaryDto>)

/** Group flat repo rows by consumer, preserving the repo's ordering. */
fun List<com.posthog.hoglake.model.ConsumerTableOffset>.toConsumerListDto() =
    ConsumerListDto(
        groupBy { it.consumerId }
            .map { (consumer, rows) ->
                ConsumerSummaryDto(
                    consumerId = consumer,
                    offsets =
                        rows.map {
                            ConsumerTableOffsetDto(
                                tableUuid = it.tableUuid,
                                committedSnapshot = it.committedSnapshot,
                                updatedAt = it.updatedAt,
                                namespace = it.namespace,
                                tableName = it.tableName,
                                tableDropped = it.tableDropped,
                            )
                        },
                )
            },
    )
