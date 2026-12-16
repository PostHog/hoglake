package com.posthog.hoglake.persistence

import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.SqlDialect
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MAX_COLUMN_NESTING_DEPTH
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.Snapshot
import com.posthog.hoglake.model.SnapshotChange
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.SortSpec
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.service.MetadataDbFences
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.service.PartitionFieldLabels
import com.posthog.hoglake.store.NamespaceFence
import java.time.Instant
import java.util.UUID

/**
 * Shared read-side metadata primitives over [MetadataDb] on the converged
 * `hog_*` schema.
 *
 * Used by query/partition/scan/alter backends across both PostgreSQL and
 * converged SQLite with identical SQL and case-folded resolution rules.
 */
class MetadataDbCatalogReader(
    internal val db: MetadataDb,
) {
    /** Full `hog_catalog` row including allocators and retention state. */
    data class CatalogRow(
        val catalogId: Long,
        val name: String,
        val dataPath: String,
        val headSnapshotId: Long,
        val schemaVersion: Long,
        val nextTableId: Long,
        val nextFileId: Long,
        val nextNamespaceId: Long,
        val nextViewId: Long,
        val snapshotRetentionSeconds: Long?,
        val consumerFloor: Boolean,
        val earliestSnapshotId: Long,
        val earliestSnapshotTime: Instant?,
        val servedDataPath: String? = null,
    ) {
        fun reachedAtSuffix(): String = earliestSnapshotTime?.let { ", reached at $it" } ?: ""

        fun toCatalogInfo(): CatalogInfo =
            CatalogInfo(
                catalogId = catalogId,
                name = name,
                dataPath = dataPath,
                headSnapshotId = headSnapshotId,
                schemaVersion = schemaVersion,
                earliestSnapshotTime = earliestSnapshotTime,
                snapshotRetentionSeconds = snapshotRetentionSeconds,
                consumerFloor = consumerFloor,
                earliestSnapshotId = earliestSnapshotId,
            )
    }

    /** Table identity + version metadata resolved at a specific snapshot. */
    data class TableSnapshotRow(
        val tableId: Long,
        val tableUuid: UUID,
        val namespaceId: Long,
        val namespace: String,
        val name: String,
        val comment: String?,
        val properties: Map<String, String>,
        val createdSnapshot: Long,
        val droppedSnapshot: Long?,
        val nextFieldId: Long,
        val replacedTableId: Long?,
    )

    fun requireCatalog(catalog: String): CatalogRow {
        val res =
            db.query(
                catalog,
                "$CATALOG_SELECT WHERE name = :catalog",
                mapOf("catalog" to catalog),
            )
        val row = res.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
        return mapCatalog(row, res.servedDataPath)
    }

    fun expiryFloor(
        catalog: String,
        catalogId: Long,
    ): TimeTravelRepo.ExpiryFloor {
        val row =
            db.query(
                catalog,
                """
                SELECT earliest_snapshot_id, earliest_snapshot_time
                  FROM hog_catalog
                 WHERE catalog_id = :catalogId AND name = :catalog
                """,
                mapOf("catalogId" to catalogId, "catalog" to catalog),
            ).firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
        return TimeTravelRepo.ExpiryFloor(
            earliestSnapshotId = row.long("earliest_snapshot_id"),
            earliestSnapshotTime = row.instantOrNull("earliest_snapshot_time"),
        )
    }

    /**
     * Resolve `[snapshot]` or `[atTimestamp]` against [catalog]'s head and
     * expiry floor in one consistent snapshot read.
     */
    fun resolveAt(
        catalog: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
    ): Pair<CatalogRow, Long> {
        if (snapshot != null && atTimestamp != null) {
            throw HoglakeException.Validation("cannot specify both 'snapshot' and 'at_timestamp'")
        }
        if (snapshot != null && snapshot < 0) {
            throw HoglakeException.Validation("snapshot must be non-negative (got $snapshot)")
        }
        if (atTimestamp != null) {
            // Read catalog metadata and resolve timestamp in ONE consistent snapshot
            // so a concurrent commit cannot land between catalog head and timestamp lookup.
            val batch =
                db.readBatch(catalog) {
                    query(
                        "$CATALOG_SELECT WHERE name = :catalog",
                        mapOf("catalog" to catalog),
                    )
                    query(
                        """
                        SELECT s.snapshot_id, s.snapshot_time
                          FROM hog_snapshot s
                          JOIN hog_catalog c ON c.catalog_id = s.catalog_id
                         WHERE c.name = :catalog
                           AND s.snapshot_id >= c.earliest_snapshot_id
                           AND s.snapshot_id <= c.last_snapshot_id
                           AND s.snapshot_time <= :ts
                         ORDER BY s.snapshot_id DESC
                         LIMIT 1
                        """,
                        mapOf("catalog" to catalog, "ts" to atTimestamp),
                    )
                }
            val cat =
                batch[0].firstRow()?.let { mapCatalog(it, batch[0].servedDataPath) }
                    ?: throw HoglakeException.NotFound("catalog '$catalog'")
            val snapRow =
                batch[1].firstRow()
                    ?: throw HoglakeException.Expired(
                        "no retained snapshot at or before $atTimestamp " +
                            "(earliest retained snapshot is ${cat.earliestSnapshotId}" +
                            "${cat.reachedAtSuffix()}) for catalog '${cat.name}'",
                    )
            return cat to snapRow.long("snapshot_id")
        }
        val cat = requireCatalog(catalog)
        val at =
            if (snapshot != null) {
                if (snapshot < cat.earliestSnapshotId) {
                    throw HoglakeException.Expired(
                        "snapshot $snapshot has expired (earliest retained snapshot is " +
                            "${cat.earliestSnapshotId}${cat.reachedAtSuffix()}) for catalog '${cat.name}'",
                    )
                }
                if (snapshot > cat.headSnapshotId) {
                    throw HoglakeException.Validation(
                        "snapshot $snapshot out of range [0, ${cat.headSnapshotId}] for catalog '${cat.name}'",
                    )
                }
                snapshot
            } else {
                cat.headSnapshotId
            }
        return cat to at
    }

    fun findLiveNamespace(
        catalog: String,
        catalogId: Long,
        name: String,
    ): NamespaceInfo? {
        val d = db.dialect
        val rows =
            db.query(
                catalog,
                """
                SELECT namespace_id, name, contained_field, contained_value, contained_org
                  FROM hog_namespace
                 WHERE catalog_id = :catalogId
                   AND ${d.foldedEquals("name", "name")}
                   AND dropped = ${d.boolLit(false)}
                 ${d.exactFirstOrderBy("name", "name", NameResolution.CANDIDATE_LIMIT)}
                """,
                mapOf("catalogId" to catalogId, "name" to name),
            ).rows.map(MetadataDbFences::mapNamespace)
        return NameResolution.resolve("namespace", name, rows) { it.name }
    }

    fun findNamespaceAt(
        catalog: String,
        catalogId: Long,
        name: String,
        snapshot: Long,
    ): NamespaceInfo? {
        val d = db.dialect
        val rows =
            db.query(
                catalog,
                """
                SELECT n.namespace_id, n.name, n.contained_field, n.contained_value, n.contained_org
                  FROM hog_namespace n
                 WHERE n.catalog_id = :catalogId
                   AND ${d.foldedEquals("n.name", "name")}
                   AND ${namespaceVisibleAtPredicate(d, "n")}
                 ${d.exactFirstOrderBy("n.name", "name", NameResolution.CANDIDATE_LIMIT)}
                """,
                mapOf("catalogId" to catalogId, "name" to name, "snapshot" to snapshot),
            ).rows.map(MetadataDbFences::mapNamespace)
        return NameResolution.resolve("namespace", name, rows) { it.name }
    }

    fun findTableAt(
        catalog: String,
        catalogId: Long,
        namespaceId: Long,
        namespace: String,
        name: String,
        snapshot: Long,
    ): TableSnapshotRow? {
        val d = db.dialect
        val rows =
            db.query(
                catalog,
                """
                SELECT t.table_id, t.table_uuid, tv.namespace_id, tv.name, tv.comment,
                       CAST(tv.properties AS text) AS properties_json,
                       t.created_snapshot, t.dropped_snapshot, t.next_field_id, t.replaced_table_id
                  FROM hog_table_version tv
                  JOIN hog_table t
                    ON t.catalog_id = tv.catalog_id AND t.table_id = tv.table_id
                 WHERE tv.catalog_id = :catalogId
                   AND tv.namespace_id = :nsId
                   AND ${d.foldedEquals("tv.name", "name")}
                   AND tv.begin_snapshot <= :snapshot
                   AND (tv.end_snapshot IS NULL OR :snapshot < tv.end_snapshot)
                 ${d.exactFirstOrderBy("tv.name", "name", NameResolution.CANDIDATE_LIMIT)}
                """,
                mapOf("catalogId" to catalogId, "nsId" to namespaceId, "name" to name, "snapshot" to snapshot),
            ).rows.map { mapTableSnapshot(namespace, it) }
        return NameResolution.resolve("table", name, rows, NameResolution.inNamespace(namespace)) { it.name }
    }

    /**
     * Resolve namespace + table at [snapshot] with optional [namespaceFence]
     * verified in one consistent [MetadataDb.readBatch] when fenced.
     */
    fun resolveTableAt(
        catalog: String,
        catalogId: Long,
        namespace: String,
        table: String,
        snapshot: Long,
        headRead: Boolean,
        namespaceFence: NamespaceFence? = null,
    ): Pair<NamespaceInfo, TableSnapshotRow> {
        val nsMissing = {
            if (headRead) {
                HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            } else {
                HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog' at snapshot $snapshot")
            }
        }
        val tableMissing = {
            if (headRead) {
                HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
            } else {
                HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog' at snapshot $snapshot")
            }
        }
        val ns =
            (
                if (headRead) {
                    findLiveNamespace(catalog, catalogId, namespace)
                } else {
                    findNamespaceAt(catalog, catalogId, namespace, snapshot)
                }
            ) ?: throw nsMissing()
        namespaceFence?.checkRead(ns, nsMissing)
        val d = db.dialect
        val batch =
            db.readBatch(catalog) {
                if (namespaceFence != null) {
                    // A namespace-fenced read requires the authorized namespace ID to remain
                    // LIVE with matching containment even when resolving a historical snapshot.
                    query(
                        """
                        SELECT namespace_id, name, contained_field, contained_value, contained_org
                          FROM hog_namespace
                         WHERE catalog_id = :catalogId
                           AND namespace_id = :nsId
                           AND dropped = ${d.boolLit(false)}
                        """,
                        mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                    )
                }
                query(
                    """
                    SELECT t.table_id, t.table_uuid, tv.namespace_id, tv.name, tv.comment,
                           CAST(tv.properties AS text) AS properties_json,
                           t.created_snapshot, t.dropped_snapshot, t.next_field_id, t.replaced_table_id
                      FROM hog_table_version tv
                      JOIN hog_table t
                        ON t.catalog_id = tv.catalog_id AND t.table_id = tv.table_id
                     WHERE tv.catalog_id = :catalogId
                       AND tv.namespace_id = :nsId
                       AND ${d.foldedEquals("tv.name", "name")}
                       AND tv.begin_snapshot <= :snapshot
                       AND (tv.end_snapshot IS NULL OR :snapshot < tv.end_snapshot)
                     ${d.exactFirstOrderBy("tv.name", "name", NameResolution.CANDIDATE_LIMIT)}
                    """,
                    mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId, "name" to table, "snapshot" to snapshot),
                )
            }
        val tableRows =
            if (namespaceFence != null) {
                val rechecked =
                    batch[0].firstRow()?.let(MetadataDbFences::mapNamespace) ?: throw nsMissing()
                namespaceFence.checkRead(rechecked, nsMissing)
                batch[1].rows
            } else {
                batch[0].rows
            }
        val mapped = tableRows.map { mapTableSnapshot(ns.name, it) }
        val resolved =
            NameResolution.resolve("table", table, mapped, NameResolution.inNamespace(ns.name)) { it.name }
                ?: throw tableMissing()
        return ns to resolved
    }

    fun loadColumnsAt(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ): List<Column> {
        val rows =
            db.query(
                catalog,
                """
                SELECT field_id, parent_field_id, name, col_type,
                       CAST(type_params AS text) AS type_params_json,
                       nullable, ordinal, comment
                  FROM hog_column
                 WHERE catalog_id = :catalogId
                   AND table_id = :tableId
                   AND begin_snapshot <= :snapshot
                   AND (end_snapshot IS NULL OR :snapshot < end_snapshot)
                """,
                mapOf("catalogId" to catalogId, "tableId" to tableId, "snapshot" to snapshot),
            ).rows
        return assembleColumns(rows)
    }

    fun loadPartitionSpecAt(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ): PartitionSpec? {
        val specRow =
            db.query(
                catalog,
                """
                SELECT spec_id
                  FROM hog_partition_spec
                 WHERE catalog_id = :catalogId
                   AND table_id = :tableId
                   AND begin_snapshot <= :snapshot
                   AND (end_snapshot IS NULL OR :snapshot < end_snapshot)
                 ORDER BY spec_id DESC
                 LIMIT 1
                """,
                mapOf("catalogId" to catalogId, "tableId" to tableId, "snapshot" to snapshot),
            ).firstRow() ?: return null
        val specId = specRow.long("spec_id")
        val fields =
            db.query(
                catalog,
                """
                SELECT source_field_id, transform, transform_param
                  FROM hog_partition_field
                 WHERE catalog_id = :catalogId
                   AND table_id = :tableId
                   AND spec_id = :specId
                 ORDER BY key_index ASC
                """,
                mapOf("catalogId" to catalogId, "tableId" to tableId, "specId" to specId),
            ).rows.map { r ->
                PartitionFieldDef(
                    sourceFieldId = r.long("source_field_id"),
                    transform = Transform.fromWire(r.string("transform")),
                    transformParam = r.intOrNull("transform_param"),
                )
            }
        return PartitionSpec(specId = specId, fields = fields)
    }

    fun loadSortSpecAt(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ): SortSpec? {
        val specRow =
            db.query(
                catalog,
                """
                SELECT sort_id, begin_snapshot
                  FROM hog_sort_spec
                 WHERE catalog_id = :catalogId
                   AND table_id = :tableId
                   AND begin_snapshot <= :snapshot
                   AND (end_snapshot IS NULL OR :snapshot < end_snapshot)
                 ORDER BY sort_id DESC
                 LIMIT 1
                """,
                mapOf("catalogId" to catalogId, "tableId" to tableId, "snapshot" to snapshot),
            ).firstRow() ?: return null
        val sortId = specRow.long("sort_id")
        val beginSnapshot = specRow.long("begin_snapshot")
        val fields =
            db.query(
                catalog,
                """
                SELECT source_field_id, direction, null_order
                  FROM hog_sort_field
                 WHERE catalog_id = :catalogId
                   AND table_id = :tableId
                   AND sort_id = :sortId
                 ORDER BY key_index ASC
                """,
                mapOf("catalogId" to catalogId, "tableId" to tableId, "sortId" to sortId),
            ).rows.map { r ->
                SortFieldDef(
                    sourceFieldId = r.long("source_field_id"),
                    direction = SortDirection.fromWire(r.string("direction")),
                    nullOrder = com.posthog.hoglake.model.NullOrder.fromWire(r.string("null_order")),
                )
            }
        return SortSpec(sortId = sortId, fields = fields, beginSnapshot = beginSnapshot)
    }

    fun loadLayoutAt(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ): Long? =
        db.query(
            catalog,
            """
            SELECT object_prefix_field_id
              FROM hog_table_layout
             WHERE catalog_id = :catalogId
               AND table_id = :tableId
               AND begin_snapshot <= :snapshot
               AND (end_snapshot IS NULL OR :snapshot < end_snapshot)
             ORDER BY begin_snapshot DESC
             LIMIT 1
            """,
            mapOf("catalogId" to catalogId, "tableId" to tableId, "snapshot" to snapshot),
        ).firstRow()?.long("object_prefix_field_id")

    /**
     * Portable equivalent of [PartitionFieldLabels.fields] over [MetadataDb]:
     * `(table_id, spec_id) -> List<PartitionFieldLabels.Field>` in `key_index` order.
     */
    internal fun partitionFieldLabels(
        catalog: String,
        catalogId: Long,
        tableIds: List<Long>,
    ): Map<Pair<Long, Long>, List<PartitionFieldLabels.Field>> {
        val distinct = tableIds.distinct()
        if (distinct.isEmpty()) return emptyMap()

        data class RawField(
            val tableId: Long,
            val specId: Long,
            val keyIndex: Int,
            val transform: String,
            val transformParam: Int?,
            val sourceFieldId: Long,
        )

        val rawFields = mutableListOf<RawField>()
        for (chunk in distinct.chunked(IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("catalogId", catalogId)
                    chunk.forEachIndexed { i, id -> put("t$i", id) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":t$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT table_id, spec_id, key_index, transform, transform_param, source_field_id
                      FROM hog_partition_field
                     WHERE catalog_id = :catalogId AND table_id IN ($placeholders)
                     ORDER BY table_id, spec_id, key_index
                    """,
                    params,
                ).rows
            for (r in rows) {
                rawFields +=
                    RawField(
                        tableId = r.long("table_id"),
                        specId = r.long("spec_id"),
                        keyIndex = r.int("key_index"),
                        transform = r.string("transform"),
                        transformParam = r.intOrNull("transform_param"),
                        sourceFieldId = r.long("source_field_id"),
                    )
            }
        }
        if (rawFields.isEmpty()) return emptyMap()
        val paths =
            loadColumnPathsForFields(
                catalog = catalog,
                catalogId = catalogId,
                requestedFields = rawFields.map { it.tableId to it.sourceFieldId }.distinct(),
            )
        val out = mutableMapOf<Pair<Long, Long>, MutableList<PartitionFieldLabels.Field>>()
        for (f in rawFields) {
            val colPath = paths[f.tableId to f.sourceFieldId] ?: "field_${f.sourceFieldId}"
            out.getOrPut(f.tableId to f.specId) { mutableListOf() } +=
                PartitionFieldLabels.Field(
                    keyIndex = f.keyIndex,
                    name = if (f.transform == "identity") colPath else "${colPath}_${f.transform}",
                    transform = f.transform,
                    transformParam = f.transformParam,
                    sourceFieldId = f.sourceFieldId,
                )
        }
        return out.mapValues { (_, list) -> list.sortedBy { it.keyIndex } }
    }

    /**
     * Resolve dotted column paths ONLY for the requested `(table_id, field_id)`
     * pairs (and their ancestor `parent_field_id` chain up to [MAX_COLUMN_NESTING_DEPTH]),
     * avoiding full-table column fetches on wide tables.
     */
    private fun loadColumnPathsForFields(
        catalog: String,
        catalogId: Long,
        requestedFields: List<Pair<Long, Long>>,
    ): Map<Pair<Long, Long>, String> {
        data class ColEntry(val name: String, val parentFieldId: Long?)
        val latest = mutableMapOf<Pair<Long, Long>, ColEntry>()
        var frontier = requestedFields.toSet()
        var hops = 0
        while (frontier.isNotEmpty() && hops <= MAX_COLUMN_NESTING_DEPTH) {
            hops++
            val byTable = frontier.groupBy({ it.first }, { it.second })
            val nextFrontier = mutableSetOf<Pair<Long, Long>>()
            for ((tableId, fieldIds) in byTable) {
                for (chunk in fieldIds.distinct().chunked(IN_CHUNK_SIZE)) {
                    val params =
                        buildMap<String, Any?>(chunk.size + 2) {
                            put("catalogId", catalogId)
                            put("tableId", tableId)
                            chunk.forEachIndexed { i, fid -> put("f$i", fid) }
                        }
                    val placeholders = chunk.indices.joinToString(", ") { ":f$it" }
                    // Fetch only the newest (live-first) version per requested field_id.
                    val rows =
                        db.query(
                            catalog,
                            """
                            SELECT c.field_id, c.parent_field_id, c.name
                              FROM hog_column c
                             WHERE c.catalog_id = :catalogId
                               AND c.table_id = :tableId
                               AND c.field_id IN ($placeholders)
                               AND NOT EXISTS (
                                   SELECT 1 FROM hog_column c2
                                    WHERE c2.catalog_id = c.catalog_id
                                      AND c2.table_id = c.table_id
                                      AND c2.field_id = c.field_id
                                      AND (
                                          (c2.end_snapshot IS NULL AND c.end_snapshot IS NOT NULL)
                                          OR (
                                              (c2.end_snapshot IS NULL) = (c.end_snapshot IS NULL)
                                              AND c2.begin_snapshot > c.begin_snapshot
                                          )
                                      )
                               )
                            """,
                            params,
                        ).rows
                    for (r in rows) {
                        val fid = r.long("field_id")
                        val parentId = r.longOrNull("parent_field_id")
                        latest.putIfAbsent(tableId to fid, ColEntry(r.string("name"), parentId))
                        if (parentId != null && (tableId to parentId) !in latest) {
                            nextFrontier += tableId to parentId
                        }
                    }
                }
            }
            frontier = nextFrontier
        }
        val cache = mutableMapOf<Pair<Long, Long>, String>()

        fun resolve(
            tableId: Long,
            fieldId: Long,
            depth: Int,
        ): String {
            val key = tableId to fieldId
            cache[key]?.let { return it }
            val entry = latest[key] ?: return "field_$fieldId"
            val result =
                if (entry.parentFieldId == null || depth >= MAX_COLUMN_NESTING_DEPTH) {
                    entry.name
                } else {
                    "${resolve(tableId, entry.parentFieldId, depth + 1)}.${entry.name}"
                }
            cache[key] = result
            return result
        }
        for ((tableId, fieldId) in requestedFields) {
            resolve(tableId, fieldId, 0)
        }
        return cache
    }

    /**
     * Load normalized partition value tuples for [fileIds] from
     * `hog_file_partition_value` in `key_index` order. Shared by scan and
     * partition backends.
     */
    internal fun loadPartitionValues(
        catalog: String,
        catalogId: Long,
        fileIds: List<Long>,
    ): Map<Long, List<String?>> {
        if (fileIds.isEmpty()) return emptyMap()
        val byFile = mutableMapOf<Long, MutableList<Pair<Int, String?>>>()
        for (chunk in fileIds.distinct().chunked(IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("catalogId", catalogId)
                    chunk.forEachIndexed { i, id -> put("f$i", id) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":f$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT data_file_id, key_index, value
                      FROM hog_file_partition_value
                     WHERE catalog_id = :catalogId AND data_file_id IN ($placeholders)
                     ORDER BY data_file_id ASC, key_index ASC
                    """,
                    params,
                ).rows
            for (r in rows) {
                byFile.getOrPut(r.long("data_file_id")) { mutableListOf() } +=
                    r.int("key_index") to r.stringOrNull("value")
            }
        }
        return byFile.mapValues { (_, pairs) -> pairs.sortedBy { it.first }.map { it.second } }
    }

    fun listSnapshots(
        catalog: String,
        after: Long = 0,
        limit: Int = 100,
        before: Long? = null,
    ): Pair<List<Snapshot>, Boolean> {
        if (limit <= 0) throw HoglakeException.Validation("limit must be positive (got $limit)")
        if (before != null && after != 0L) {
            throw HoglakeException.Validation("cannot specify both 'after' and 'before'")
        }
        if (after < 0) throw HoglakeException.Validation("after must be non-negative (got $after)")
        if (before != null && before < 0) {
            throw HoglakeException.Validation("before must be non-negative (got $before)")
        }
        val cat = requireCatalog(catalog)
        val predicates = mutableListOf("catalog_id = :catalogId", "snapshot_id >= :earliest")
        val params =
            mutableMapOf<String, Any?>(
                "catalogId" to cat.catalogId,
                "earliest" to cat.earliestSnapshotId,
                "limit" to limit.toLong() + 1L,
            )
        val order =
            if (before != null) {
                predicates += "snapshot_id < :before"
                params["before"] = before
                "DESC"
            } else {
                predicates += "snapshot_id > :after"
                params["after"] = after
                "ASC"
            }
        val rawRows =
            db.query(
                catalog,
                """
                SELECT snapshot_id, snapshot_time, schema_version, author, commit_message
                  FROM hog_snapshot
                 WHERE ${predicates.joinToString(" AND ")}
                 ORDER BY snapshot_id $order
                 LIMIT :limit
                """,
                params,
            ).rows
        val hasMore = rawRows.size > limit
        val pageRows = rawRows.take(limit)
        val snapIds = pageRows.map { it.long("snapshot_id") }
        val changesBySnap = loadSnapshotChanges(catalog, cat.catalogId, snapIds)
        val snapshots =
            pageRows.map { r ->
                val sid = r.long("snapshot_id")
                Snapshot(
                    snapshotId = sid,
                    snapshotTime = r.instant("snapshot_time"),
                    schemaVersion = r.long("schema_version"),
                    author = r.stringOrNull("author"),
                    message = r.stringOrNull("commit_message"),
                    changes = changesBySnap[sid].orEmpty(),
                )
            }
        return snapshots to hasMore
    }

    private fun loadSnapshotChanges(
        catalog: String,
        catalogId: Long,
        snapshotIds: List<Long>,
    ): Map<Long, List<SnapshotChange>> {
        if (snapshotIds.isEmpty()) return emptyMap()
        val out = mutableMapOf<Long, MutableList<SnapshotChange>>()
        for (chunk in snapshotIds.chunked(IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("catalogId", catalogId)
                    chunk.forEachIndexed { i, id -> put("s$i", id) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":s$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT snapshot_id, kind, object_id
                      FROM hog_snapshot_change
                     WHERE catalog_id = :catalogId AND snapshot_id IN ($placeholders)
                    """,
                    params,
                ).rows
            for (r in rows) {
                out.getOrPut(r.long("snapshot_id")) { mutableListOf() } +=
                    SnapshotChange(
                        kind = ChangeKind.fromWire(r.string("kind")),
                        objectId = r.long("object_id"),
                    )
            }
        }
        return out
    }

    internal companion object {
        internal const val IN_CHUNK_SIZE: Int = 200
        private val JSON: ObjectMapper = jacksonObjectMapper()
        private val STRING_MAP_TYPE = object : TypeReference<Map<String, String>>() {}
        private val ANY_MAP_TYPE = object : TypeReference<Map<String, Any?>>() {}

        internal const val CATALOG_SELECT: String =
            """
            SELECT catalog_id, name, data_path, last_snapshot_id, schema_version,
                   next_table_id, next_file_id, next_namespace_id, next_view_id,
                   snapshot_retention_seconds, consumer_floor,
                   earliest_snapshot_id, earliest_snapshot_time
              FROM hog_catalog
            """

        internal fun namespaceVisibleAtPredicate(
            d: SqlDialect,
            alias: String,
        ): String =
            """
            NOT EXISTS (
                SELECT 1 FROM hog_snapshot_change sc
                 WHERE sc.catalog_id = $alias.catalog_id
                   AND sc.object_id = $alias.namespace_id
                   AND sc.kind = 'namespace_created'
                   AND sc.snapshot_id > :snapshot
            )
            AND (
                $alias.dropped = ${d.boolLit(false)}
                OR EXISTS (
                    SELECT 1 FROM hog_snapshot_change sc
                     WHERE sc.catalog_id = $alias.catalog_id
                       AND sc.object_id = $alias.namespace_id
                       AND sc.kind = 'namespace_dropped'
                       AND sc.snapshot_id > :snapshot
                )
            )
            """

        internal fun mapCatalog(
            row: MetadataRow,
            servedDataPath: String? = null,
        ): CatalogRow =
            CatalogRow(
                catalogId = row.long("catalog_id"),
                name = row.string("name"),
                dataPath = row.string("data_path"),
                headSnapshotId = row.long("last_snapshot_id"),
                schemaVersion = row.long("schema_version"),
                nextTableId = row.long("next_table_id"),
                nextFileId = row.long("next_file_id"),
                nextNamespaceId = row.long("next_namespace_id"),
                nextViewId = row.long("next_view_id"),
                snapshotRetentionSeconds = row.longOrNull("snapshot_retention_seconds"),
                consumerFloor = row.bool("consumer_floor"),
                earliestSnapshotId = row.long("earliest_snapshot_id"),
                earliestSnapshotTime = row.instantOrNull("earliest_snapshot_time"),
                servedDataPath = servedDataPath,
            )

        internal fun mapTableSnapshot(
            namespace: String,
            row: MetadataRow,
        ): TableSnapshotRow {
            val propsJson = row.stringOrNull("properties_json")
            val props =
                if (propsJson.isNullOrBlank() || propsJson == "{}") {
                    emptyMap()
                } else {
                    JSON.readValue(propsJson, STRING_MAP_TYPE)
                }
            return TableSnapshotRow(
                tableId = row.long("table_id"),
                tableUuid = row.uuid("table_uuid"),
                namespaceId = row.long("namespace_id"),
                namespace = namespace,
                name = row.string("name"),
                comment = row.stringOrNull("comment"),
                properties = props,
                createdSnapshot = row.long("created_snapshot"),
                droppedSnapshot = row.longOrNull("dropped_snapshot"),
                nextFieldId = row.long("next_field_id"),
                replacedTableId = row.longOrNull("replaced_table_id"),
            )
        }

        internal fun assembleColumns(rows: List<MetadataRow>): List<Column> {
            data class RawCol(
                val fieldId: Long,
                val parentFieldId: Long?,
                val name: String,
                val type: ColType,
                val typeParams: Map<String, Any?>?,
                val nullable: Boolean,
                val ordinal: Int,
                val comment: String?,
            )
            val raw =
                rows.map { r ->
                    val tpJson = r.stringOrNull("type_params_json")
                    val tp = tpJson?.takeIf { it.isNotBlank() }?.let { JSON.readValue(it, ANY_MAP_TYPE) }
                    RawCol(
                        fieldId = r.long("field_id"),
                        parentFieldId = r.longOrNull("parent_field_id"),
                        name = r.string("name"),
                        type = ColType.fromWire(r.string("col_type")),
                        typeParams = tp,
                        nullable = r.bool("nullable"),
                        ordinal = r.int("ordinal"),
                        comment = r.stringOrNull("comment"),
                    )
                }
            val byParent = raw.groupBy { it.parentFieldId }

            fun build(parentId: Long?): List<Column> =
                byParent[parentId].orEmpty().sortedBy { it.ordinal }.map { c ->
                    val children = build(c.fieldId)
                    Column(
                        fieldId = c.fieldId,
                        ordinal = c.ordinal,
                        def =
                            ColumnDef(
                                name = c.name,
                                type = c.type,
                                typeParams = c.typeParams,
                                nullable = c.nullable,
                                children = children.takeIf { it.isNotEmpty() }?.map { it.def },
                                comment = c.comment,
                            ),
                        children = children,
                    )
                }
            return build(null)
        }
    }
}
