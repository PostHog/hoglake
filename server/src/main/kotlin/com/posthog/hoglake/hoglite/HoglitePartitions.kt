package com.posthog.hoglake.hoglite

import com.posthog.hoglake.compaction.CompactionGrouping
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MAX_COLUMN_NESTING_DEPTH
import com.posthog.hoglake.model.PartitionDebt
import com.posthog.hoglake.model.PartitionGroup
import com.posthog.hoglake.model.PartitionListing
import com.posthog.hoglake.model.PartitionListingValue
import com.posthog.hoglake.model.PartitionSpecField
import com.posthog.hoglake.model.PartitionSpecSummary
import com.posthog.hoglake.model.PartitionStatsReport
import com.posthog.hoglake.model.PartitionValue
import com.posthog.hoglake.model.PartitionValueDecoding
import com.posthog.hoglake.service.PartitionListingBackend
import com.posthog.hoglake.service.PartitionListingService
import com.posthog.hoglake.service.PartitionStatsBackend
import com.posthog.hoglake.service.PartitionStatsService
import com.posthog.hoglake.store.NamespaceFence

/**
 * The partition surfaces on hoglite (PartitionStatsService and
 * PartitionListingService's port): the same rankings, computed EXACTLY
 * over the tenant's live files at request time.
 *
 * The Postgres services read the MaintenanceSummarySampler's published
 * generation because the debt arithmetic over a 10M-row manifest is
 * what a request path cannot pay on a shared database — the sample is
 * the affordance, the staleness its price. A hoglite tenant is one
 * catalog's own file: this implementation reads its whole live manifest
 * and computes exact results, still subject to the engine's read limits.
 * The API caps below do not make that scan bounded or repair capacity.
 * What the walk holds is bounded instead: a report whose groups and
 * small files pass [HogliteCatalogStore.partitionReportHeldBytes]
 * refuses ([groupsAt]).
 * The wire shape keeps the sampler's fields
 * (`sampledAt` null — "no sample" — with every group present).
 *
 * The DEBT definition ports the planner's, not the sampler's pool
 * arithmetic: a file counts toward debt when the SAME packing the
 * compaction sweep runs ([CompactionGrouping.groups], same min/max,
 * same target) would select it. On Postgres the sampler simulates the
 * pack with a quota ladder; here the pack itself runs — it is the same
 * arithmetic the hoglite planner will act on next sweep, which the
 * sampled figure can only approximate.
 */
internal class HoglitePartitions(
    private val store: HogliteCatalogStore,
    private val smallFileThresholdBytes: Long,
    private val minInputFiles: Int = CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
    private val maxInputFiles: Int = CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
) : PartitionStatsBackend, PartitionListingBackend {
    // ---- the shared read: live files grouped by (table, spec, values) ----

    /**
     * One (table, spec, values) group's live files, summed as the walk
     * reads them (#686): every file's count, bytes, records and begin,
     * and the sizes of the small files only, which the planner's pack
     * ([debt]) sorts whole. A file at or over the threshold is held as
     * nothing but its sums.
     */
    private class Group(
        val tableId: Long,
        val namespace: String,
        val table: String,
        val tableUuid: String,
        val specId: Long?,
        val values: List<String?>?,
        /** The table's spec at the walk's snapshot, read in its tables page; null when it has none. */
        val headSpecId: Long?,
    ) {
        var fileCount = 0L
            private set
        var totalBytes = 0L
            private set
        var smallFileBytes = 0L
            private set
        var recordCount = 0L
            private set
        var newestBeginSnapshot: Long? = null
            private set
        var dvCount = 0L
            private set
        private var smallSizes = LongArray(4)
        var smallFileCount = 0
            private set

        /** Sum one live file; true when it is small, so its size is now held. */
        fun add(
            sizeBytes: Long,
            records: Long,
            beginSnapshot: Long,
            dvs: Long,
            threshold: Long,
        ): Boolean {
            fileCount++
            totalBytes += sizeBytes
            recordCount += records
            newestBeginSnapshot = maxOf(newestBeginSnapshot ?: beginSnapshot, beginSnapshot)
            dvCount += dvs
            if (sizeBytes >= threshold) return false
            if (smallFileCount == smallSizes.size) smallSizes = smallSizes.copyOf(smallFileCount * 2)
            smallSizes[smallFileCount++] = sizeBytes
            smallFileBytes += sizeBytes
            return true
        }

        /**
         * Actionable debt: files the planner's pack would select. Runs the
         * same grouping arithmetic HogliteCompaction plans with; the pack
         * selects by size alone, so the order the sizes were read in does
         * not change it.
         */
        fun debt(
            threshold: Long,
            minFiles: Int,
            maxFiles: Int,
        ): Long {
            if (smallFileCount < minFiles) return 0
            val packed =
                CompactionGrouping.of(threshold).groups(
                    smallSizes.asList().subList(0, smallFileCount),
                    minFiles,
                    maxFiles,
                ) { it }
            return packed.sumOf { it.size }.toLong()
        }
    }

    /**
     * [read] at the head it reads first, in one attempt of
     * [HogliteCatalogStore.headRetried]: everything a report resolves
     * (the table, its spec, its groups) comes from the same head, so an
     * attempt that expiry outruns resolves them all again, never decodes
     * one table's groups with another's spec.
     */
    private fun <T> atHead(
        catalog: String,
        read: (Long) -> T,
    ): T =
        store.headRetried(true) {
            val head = store.meta(catalog).head
            store.retainedRead(catalog, head) { read(head) }
        }

    /**
     * The live-manifest groups of one catalog, of the namespace
     * [namespaceId] or of the table [tableId], at [at], both resolved at
     * [at] by the caller. Under hoglited's 100k-row, 64 MiB and 5 s caps
     * (#686) it reads the tables a keyset page at a time and their files
     * a [HogliteCatalogStore.fileRanges] range at a time, all pinned at
     * [at], so a commit between two reads neither counts a file twice
     * nor drops one. A table-scoped read seeks the one table by id and a
     * namespace-scoped one walks `table_versions_name` from the
     * namespace's id, so neither reads another table's versions. Each
     * tables page also reads its tables' specs at [at] ([Group.headSpecId]),
     * so a report counts its stale-spec groups without a read per table.
     *
     * The groups are summed as the files are read ([Group]), so what the
     * walk holds is a group per (table, spec, values) and a size per
     * small file, estimated against
     * [HogliteCatalogStore.partitionReportHeldBytes]; past it the report
     * refuses ([HoglakeException.Validation], naming [scope] and
     * [narrow]) before the walk reads further, rather than hold a
     * manifest's worth of files in the server's heap. [tooMany], when
     * given, is thrown as soon as the groups pass
     * [PartitionListingService.MAX_GROUPS].
     */
    private fun groupsAt(
        catalog: String,
        namespaceId: Long?,
        tableId: Long?,
        at: Long,
        scope: String,
        narrow: String = "",
        tooMany: (() -> Throwable)? = null,
    ): List<Group> {
        val columns =
            "SELECT t.id, v.namespace, v.name, t.table_uuid, " +
                "(SELECT s.spec_id FROM partition_specs s WHERE s.table_id = t.id AND s.begin_snapshot <= ? " +
                "AND (s.end_snapshot IS NULL OR s.end_snapshot > ?) ORDER BY s.spec_id DESC LIMIT 1) " +
                "FROM tables t JOIN table_versions v ON v.table_id = t.id " +
                "AND v.begin_snapshot <= ? AND (v.end_snapshot IS NULL OR v.end_snapshot > ?) " +
                "WHERE t.created_snapshot <= ? AND (t.dropped_snapshot IS NULL OR t.dropped_snapshot > ?)"
        val visible = " AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)"
        val budget = store.partitionReportHeldBytes
        var held = 0L
        var smallFiles = 0L
        val byKey = linkedMapOf<List<Any?>, Group>()
        store.keysetPages(null) { last ->
            val page =
                when {
                    tableId != null ->
                        store.queryCatalog(catalog, "$columns AND t.id = ?", at, at, at, at, at, at, tableId).rows
                    // The namespace's tables in table_versions_name's (name) order.
                    namespaceId != null ->
                        store.queryCatalog(
                            catalog,
                            "$columns AND v.namespace_id = ?" +
                                (if (last == null) "" else " AND (v.name, t.id) > (?, ?)") +
                                " ORDER BY v.name, t.id LIMIT ${HogliteCatalogStore.LISTING_PAGE_SIZE}",
                            at,
                            at,
                            at,
                            at,
                            at,
                            at,
                            namespaceId,
                            *(last?.let { arrayOf(it[2], it[0]) } ?: emptyArray()),
                        ).rows
                    else ->
                        store.queryCatalog(
                            catalog,
                            columns + (if (last == null) "" else " AND t.id > ?") +
                                " ORDER BY t.id LIMIT ${HogliteCatalogStore.LISTING_PAGE_SIZE}",
                            at,
                            at,
                            at,
                            at,
                            at,
                            at,
                            *(last?.let { arrayOf(it[0]) } ?: emptyArray()),
                        ).rows
                }
            val tables = page.associateBy { it[0].asLong() }
            store.fileRanges(catalog, tables.keys, at, store.partitionRangeSize) { arms ->
                val (files, fileArgs) =
                    store.filesIn(
                        arms,
                        "f.id, f.table_id, f.spec_id, f.partition_values_json, f.file_size_bytes, " +
                            "f.record_count, f.begin_snapshot",
                        visible,
                        listOf(at),
                    )
                // A file's DV at `at` is its newest epoch begun by then, if
                // that epoch had not ended: epochs begin in order and each
                // ends as the next begins. The lookup walks the primary
                // key's (data_file_id, epoch) backwards from the newest
                // epoch and stops at the first begun by `at`, never at the
                // file's whole retained DV history. 1, 0, or NULL with no DV.
                val rows =
                    store.queryCatalog(
                        catalog,
                        "SELECT r.table_id, r.spec_id, r.partition_values_json, r.file_size_bytes, " +
                            "r.record_count, r.begin_snapshot, " +
                            "(SELECT d.end_snapshot IS NULL OR d.end_snapshot > ? FROM dvs d " +
                            "WHERE d.data_file_id = r.id AND d.begin_snapshot <= ? " +
                            "ORDER BY d.epoch DESC LIMIT 1) FROM ($files) r",
                        at,
                        at,
                        *fileArgs,
                    ).rows
                for (r in rows) {
                    val t = tables.getValue(r[0].asLong())
                    val json = r[2] as? String
                    val values = json?.let { store.json.readValue(it, Array<String?>::class.java).toList() }
                    val key = listOf(r[0].asLong(), r[1].asLongOrNull(), values)
                    val g =
                        byKey.getOrPut(key) {
                            held += HogliteCatalogStore.PARTITION_GROUP_ENTRY_BYTES + 2L * (json?.length ?: 0)
                            Group(
                                tableId = r[0].asLong(),
                                namespace = t[1].asString(),
                                table = t[2].asString(),
                                tableUuid = t[3].asString(),
                                specId = r[1].asLongOrNull(),
                                values = values,
                                headSpecId = t[4].asLongOrNull(),
                            )
                        }
                    val dvs = r[6].asLongOrNull() ?: 0L
                    if (g.add(r[3].asLong(), r[4].asLong(), r[5].asLong(), dvs, smallFileThresholdBytes)) {
                        held += HogliteCatalogStore.PARTITION_SMALL_FILE_BYTES
                        smallFiles++
                    }
                    if (tooMany != null && byKey.size > PartitionListingService.MAX_GROUPS) throw tooMany()
                    if (held > budget) {
                        throw HoglakeException.Validation(
                            "the partition report of $scope needs more than $budget bytes of heap to compute " +
                                "exactly (${byKey.size} partition groups and $smallFiles small files read so far): " +
                                "hoglite computes it from the live manifest at request time and refuses above " +
                                "that.$narrow",
                        )
                    }
                }
            }
            page
        }
        return byKey.values.toList()
    }

    /** Every spec vintage, using the live source-column version or its latest retained version. */
    private fun fieldNames(
        catalog: String,
        tableIds: Collection<Long>,
    ): Map<Pair<Long, Long>, List<String>> =
        tableIds.flatMap { tableId ->
            fieldDefs(catalog, tableId).map { (specId, fields) -> (tableId to specId) to fields.map { it.first } }
        }.toMap()

    /** PartitionFieldLabels' live-or-latest rule, including retained parents of dropped nested sources. */
    private fun columnPaths(
        catalog: String,
        tableId: Long,
    ): Map<Long, String> {
        data class Node(val name: String, val parent: Long?)
        val nodes =
            store.queryCatalog(
                catalog,
                "SELECT field_id, name, parent_field_id FROM (" +
                    "SELECT field_id, name, parent_field_id, ROW_NUMBER() OVER (PARTITION BY field_id " +
                    "ORDER BY (end_snapshot IS NULL) DESC, begin_snapshot DESC) AS rank " +
                    "FROM columns WHERE table_id = ?) WHERE rank = 1",
                tableId,
            ).rows.associate { it[0].asLong() to Node(it[1].asString(), it[2].asLongOrNull()) }
        return nodes.mapValues { (fieldId, _) ->
            val segments = mutableListOf<String>()
            var cursor: Long? = fieldId
            var hops = 0
            while (cursor != null && hops <= MAX_COLUMN_NESTING_DEPTH) {
                val node = nodes[cursor] ?: break
                segments += node.name
                cursor = node.parent
                hops++
            }
            segments.reversed().joinToString(".")
        }
    }

    // ---- stats: the catalog-wide debt ranking -------------------------------

    override fun partitionStats(
        catalog: String,
        namespace: String?,
        table: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
    ): PartitionStatsReport =
        store.catalogOperation(catalog) {
            if (table != null && namespace == null) {
                throw HoglakeException.Validation("'table' filter requires 'namespace'")
            }
            if (limit <= 0) {
                throw HoglakeException.Validation("limit must be positive (got $limit)")
            }
            val cappedLimit = limit.coerceAtMost(PartitionStatsService.MAX_LIMIT)
            // The 404 before the read, as on the Postgres path.
            if (namespace != null) {
                val preNs = store.liveNamespace(catalog, namespace)
                namespaceFence?.checkRead(preNs) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
                if (table != null) store.liveTable(catalog, namespace, table)
            }
            val groups =
                atHead(catalog) { head ->
                    // The namespace and table this head sees, resolved by
                    // fold and then by id, so the walk reads only theirs.
                    val ns =
                        namespace?.let {
                            store.namespaceForRead(catalog, it, head, headRead = false, namespaceFence = namespaceFence)
                        }
                    val t = table?.let { store.tableAt(catalog, ns!!.namespaceId, namespace!!, it, head, ns.name) }
                    groupsAt(
                        catalog,
                        ns?.namespaceId,
                        t?.tableId,
                        head,
                        scope =
                            when {
                                table != null -> "table '$namespace.$table'"
                                namespace != null -> "namespace '$namespace'"
                                else -> "catalog '$catalog'"
                            },
                        narrow =
                            when {
                                table != null -> ""
                                namespace != null -> " Narrow it with 'table'."
                                else -> " Narrow it with 'namespace' or 'table'."
                            },
                    )
                }
            val order =
                compareByDescending<Pair<Group, Long>> { it.second }
                    .thenByDescending { it.first.smallFileBytes }
                    .thenBy { it.first.namespace }
                    .thenBy { it.first.table }
                    .thenBy { it.first.specId }
                    .thenComparator { a, b -> compareStatsValues(a.first.values, b.first.values) }
            // The top `cappedLimit` groups, a heap of that many with the
            // lowest-ranked on top, so only the rows returned are built.
            val top = java.util.PriorityQueue(cappedLimit + 1, order.reversed())
            for (g in groups) {
                top += g to g.debt(smallFileThresholdBytes, minInputFiles, maxInputFiles)
                if (top.size > cappedLimit) top.poll()
            }
            // Labels for the rows returned only: two reads per table.
            val names = fieldNames(catalog, top.map { it.first.tableId }.distinct())
            val partitions =
                top.sortedWith(order).map { (g, debt) ->
                    val fieldNames = g.specId?.let { names[g.tableId to it] } ?: emptyList()
                    PartitionDebt(
                        namespace = g.namespace,
                        table = g.table,
                        tableUuid = java.util.UUID.fromString(g.tableUuid),
                        partitionValues =
                            g.values.orEmpty().mapIndexed { i, value ->
                                PartitionValue(fieldNames.getOrElse(i) { "key_$i" }, value)
                            },
                        specId = g.specId,
                        fileCount = g.fileCount,
                        smallFileCount = g.smallFileCount.toLong(),
                        totalBytes = g.totalBytes,
                        smallFileBytes = g.smallFileBytes,
                        avgFileBytes = if (g.fileCount > 0) g.totalBytes / g.fileCount else 0,
                        dvCount = g.dvCount,
                        debtScore = debt,
                    )
                }
            return PartitionStatsReport(
                partitions = partitions,
                truncated = groups.size > cappedLimit,
                staleSpecGroups =
                    groups.count { it.specId != it.headSpecId }.toLong(),
                smallFileThresholdBytes = smallFileThresholdBytes,
                sampledAt = null,
            )
        }

    // ---- listing: one table's groups, decoded, filtered, paged --------------

    override fun listPartitions(
        catalog: String,
        namespace: String,
        table: String,
        sort: PartitionListingService.SortColumn,
        desc: Boolean?,
        limit: Int,
        offset: Int,
        filters: List<PartitionListingService.Filter>,
        allowedTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
    ): PartitionListing =
        store.catalogOperation(catalog) {
            if (limit <= 0) throw HoglakeException.Validation("limit must be positive (got $limit)")
            if (offset < 0) throw HoglakeException.Validation("offset must be >= 0 (got $offset)")
            val cappedLimit = limit.coerceAtMost(PartitionListingService.MAX_LIMIT)
            val descending = desc ?: sort.descendingByDefault

            // The 404 before the read, as on the Postgres path.
            if (namespaceFence != null) {
                val preNs = store.liveNamespace(catalog, namespace)
                namespaceFence.checkRead(preNs) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
            }
            val live = store.liveTable(catalog, namespace, table)
            if (allowedTableUuids != null && live.tableUuid.toString() !in allowedTableUuids) {
                throw HoglakeException.NotFound(
                    "table '$namespace.$table' in catalog '$catalog'",
                    auditAt = "append_table",
                )
            }
            val (t, headSpec, groups) =
                atHead(catalog) { head ->
                    // Both resolved at this head, as the manifest is.
                    val ns =
                        store.namespaceForRead(
                            catalog,
                            namespace,
                            head,
                            headRead = false,
                            namespaceFence = namespaceFence,
                        )
                    val t = store.tableAt(catalog, ns.namespaceId, namespace, table, head, ns.name)
                    if (allowedTableUuids != null && t.tableUuid.toString() !in allowedTableUuids) {
                        throw HoglakeException.NotFound(
                            "table '$namespace.$table' in catalog '$catalog'",
                            auditAt = "append_table",
                        )
                    }
                    val headSpec = store.specAt(catalog, t.tableId, head)
                    val arity = headSpec?.fields?.size ?: 0
                    filters.firstOrNull { it.keyIndex < 0 || it.keyIndex >= arity }?.let {
                        throw HoglakeException.Validation(
                            "partition key_index ${it.keyIndex} is out of range for table " +
                                "'$namespace.$table' ($arity partition keys)",
                        )
                    }
                    val groups =
                        groupsAt(catalog, ns.namespaceId, t.tableId, head, "table '$namespace.$table'") {
                            HoglakeException.Validation(
                                "table '$namespace.$table' has more than ${PartitionListingService.MAX_GROUPS} " +
                                    "partition groups; this listing decodes, sorts and pages them in memory and " +
                                    "refuses above that. A 'filter' does not help (it is applied after the read). " +
                                    "Use GET /v1/catalogs/{catalog}/stats/partitions for the catalog-wide ranking.",
                            )
                        }
                    Triple(t, headSpec, groups)
                }
            val names = fieldNames(catalog, listOf(t.tableId))
            // Field labels WITH transforms for decoding (PartitionFieldLabels'
            // Field carries transform + param; rebuild that here — the names
            // map above flattens them away).
            val fieldsBySpec = fieldDefs(catalog, t.tableId)
            val spec =
                headSpec?.let { s ->
                    val fields = fieldsBySpec[s.specId] ?: emptyList()
                    PartitionSpecSummary(
                        specId = s.specId,
                        fields =
                            s.fields.mapIndexed { i, f ->
                                PartitionSpecField(
                                    field = fields.getOrNull(i)?.first ?: "key_$i",
                                    transform = f.transform.wire,
                                    transformParam = f.transformParam,
                                    sourceFieldId = f.sourceFieldId,
                                )
                            },
                    )
                }
            val decoded =
                groups.map { g ->
                    val fields = g.specId?.let { fieldsBySpec[it] } ?: emptyList()
                    val values =
                        g.values.orEmpty().mapIndexed { i, raw ->
                            val f = fields.getOrNull(i)
                            PartitionListingValue(
                                field = f?.first ?: "key_$i",
                                raw = raw,
                                decoded =
                                    PartitionValueDecoding.decode(
                                        f?.second ?: "identity",
                                        raw,
                                        f?.third,
                                    ),
                            )
                        }
                    DecodedGroup(
                        specId = g.specId,
                        group =
                            PartitionGroup(
                                specId = g.specId,
                                values = values,
                                fileCount = g.fileCount,
                                smallFileCount = g.smallFileCount.toLong(),
                                totalBytes = g.totalBytes,
                                smallFileBytes = g.smallFileBytes,
                                avgFileBytes = if (g.fileCount > 0) g.totalBytes / g.fileCount else 0,
                                dvCount = g.dvCount,
                                debtScore = g.debt(smallFileThresholdBytes, minInputFiles, maxInputFiles),
                                // Always measured here — there is no sample to
                                // be unpublished.
                                recordCount = g.recordCount,
                                lastWrittenSnapshot = g.newestBeginSnapshot,
                            ),
                    )
                }
            val matching =
                decoded.filter { d ->
                    filters.all { f ->
                        val value = d.group.values.getOrNull(f.keyIndex) ?: return@all false
                        if (f.text.isEmpty()) {
                            value.decoded == null
                        } else {
                            value.decoded != null && value.decoded.startsWith(f.text, ignoreCase = true)
                        }
                    }
                }
            val ordered = matching.sortedWith(comparator(sort, descending))
            return PartitionListing(
                sampledAt = null,
                sampleStarted = null,
                sampledSnapshotId = null,
                spec = spec,
                total = matching.size,
                staleSpecGroups = matching.count { it.specId != headSpec?.specId },
                partitions = ordered.drop(offset).take(cappedLimit).map { it.group },
                tableUuid = t.tableUuid,
            )
        }

    /** (spec_id -> [(displayName, transform, transformParam)]) for one table — PartitionFieldLabels over the tenant. */
    private fun fieldDefs(
        catalog: String,
        tableId: Long,
    ): Map<Long, List<Triple<String, String, Int?>>> {
        val paths = columnPaths(catalog, tableId)
        val rows =
            store.queryCatalog(
                catalog,
                "SELECT spec_id, fields_json FROM partition_specs WHERE table_id = ?",
                tableId,
            ).rows
        return rows.associate { row ->
            val fields =
                store.json.readValue(
                    row[1].asString(),
                    Array<com.posthog.hoglake.model.PartitionFieldDef>::class.java,
                )
            row[0].asLong() to
                fields.map { f ->
                    val column = paths[f.sourceFieldId] ?: "field_${f.sourceFieldId}"
                    Triple(
                        if (f.transform.wire == "identity") column else "${column}_${f.transform.wire}",
                        f.transform.wire,
                        f.transformParam,
                    )
                }
        }
    }

    private class DecodedGroup(val specId: Long?, val group: PartitionGroup) {
        /** (decoded, raw) per value — the partition sort's key, nulls first. */
        val sortKey: List<Pair<String?, String?>> = group.values.map { it.decoded to it.raw }
    }

    /** The ordering, PartitionListingService.comparator verbatim. */
    private fun comparator(
        sort: PartitionListingService.SortColumn,
        descending: Boolean,
    ): Comparator<DecodedGroup> {
        val tuple = Comparator<DecodedGroup> { a, b -> compareTuples(a.sortKey, b.sortKey) }
        if (sort == PartitionListingService.SortColumn.PARTITION) {
            return if (descending) tuple.reversed() else tuple
        }
        val measure =
            Comparator<DecodedGroup> { a, b ->
                val x = measureOf(sort, a) ?: 0L
                val y = measureOf(sort, b) ?: 0L
                if (descending) y.compareTo(x) else x.compareTo(y)
            }
        return measure.thenComparing(tuple)
    }

    private fun measureOf(
        sort: PartitionListingService.SortColumn,
        d: DecodedGroup,
    ): Long? =
        when (sort) {
            PartitionListingService.SortColumn.PARTITION -> null
            PartitionListingService.SortColumn.FILES -> d.group.fileCount
            PartitionListingService.SortColumn.SMALL_FILES -> d.group.smallFileCount
            PartitionListingService.SortColumn.DEBT -> d.group.debtScore
            PartitionListingService.SortColumn.TOTAL_SIZE -> d.group.totalBytes
            PartitionListingService.SortColumn.AVG_SIZE -> d.group.avgFileBytes
            PartitionListingService.SortColumn.DVS -> d.group.dvCount
            PartitionListingService.SortColumn.ROWS -> d.group.recordCount
            PartitionListingService.SortColumn.LAST_WRITTEN -> d.group.lastWrittenSnapshot
        }

    /** Element-wise, nulls first; the shorter tuple sorts first on a tie. */
    private fun compareTuples(
        a: List<Pair<String?, String?>>,
        b: List<Pair<String?, String?>>,
    ): Int {
        for (i in 0 until minOf(a.size, b.size)) {
            val c = compareValue(a[i].first, b[i].first)
            if (c != 0) return c
            val r = compareValue(a[i].second, b[i].second)
            if (r != 0) return r
        }
        return a.size.compareTo(b.size)
    }

    private fun compareValue(
        a: String?,
        b: String?,
    ): Int =
        if (a == null && b == null) {
            0
        } else if (a == null) {
            -1
        } else if (b == null) {
            1
        } else {
            a.compareTo(b)
        }

    /**
     * PG's one-dimensional text[] order: whole NULL and null elements LAST,
     * shorter equal prefixes FIRST. Keep HG's deterministic text comparison;
     * PG's configured collation may differ outside the characterized fixtures.
     * This is separate from LIST's decoded/raw, nulls-FIRST comparator above.
     */
    private fun compareStatsValues(
        a: List<String?>?,
        b: List<String?>?,
    ): Int {
        if (a === b) return 0
        if (a == null) return 1
        if (b == null) return -1
        for (i in 0 until minOf(a.size, b.size)) {
            val x = a[i]
            val y = b[i]
            val c =
                when {
                    x == null && y == null -> 0
                    x == null -> 1
                    y == null -> -1
                    else -> x.compareTo(y)
                }
            if (c != 0) return c
        }
        return a.size.compareTo(b.size)
    }
}
