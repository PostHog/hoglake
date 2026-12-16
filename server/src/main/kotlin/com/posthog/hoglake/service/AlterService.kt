package com.posthog.hoglake.service

import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.SortSpec
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.model.icebergType
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import java.util.UUID

/**
 * PostgreSQL schema evolution: delegates [alterTable] directly to the shared
 * [MetadataDbAlterBackend] over [PostgresMetadataDb], and retains shared
 * partition/sort validation helpers and JDBI-handle spec installation helpers
 * used by [CatalogService.createTable].
 */
class AlterService(
    jdbi: Jdbi,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this service stages the
     * refusal of a name that collides with a live sibling after ASCII
     * case folding. See [CollidingNames].
     */
    internal val collidingNames: CollidingNames = CollidingNames(),
) : AlterBackend {
    private val backend = MetadataDbAlterBackend(PostgresMetadataDb(jdbi), collidingNames)

    override fun alterTable(
        catalog: String,
        namespace: String,
        table: String,
        ops: List<AlterOp>,
        expectedTableUuid: UUID?,
        readSnapshot: Long?,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): TableInfo =
        backend.alterTable(
            catalog = catalog,
            namespace = namespace,
            table = table,
            ops = ops,
            expectedTableUuid = expectedTableUuid,
            readSnapshot = readSnapshot,
            author = author,
            message = message,
            namespaceFence = namespaceFence,
            maxResponseBytes = maxResponseBytes,
        )

    internal fun installPartitionSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        columns: List<Column>,
        fields: List<PartitionFieldDef>,
    ): PartitionSpec? {
        validatePartitionFields(columns, fields)
        endOrDeleteSpec(h, catalogId, tableId, snapshot)
        if (fields.isEmpty()) {
            return null
        }
        val specId =
            h.createQuery(
                """
            SELECT COALESCE(MAX(spec_id), 0) + 1 FROM hog_partition_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .mapTo(Long::class.javaObjectType)
                .one()
        h.createUpdate(
            """
            INSERT INTO hog_partition_spec (catalog_id, table_id, spec_id, begin_snapshot)
            VALUES (:catalogId, :tableId, :specId, :beginSnapshot)
            """,
        )
            .bind("catalogId", catalogId)
            .bind("tableId", tableId)
            .bind("specId", specId)
            .bind("beginSnapshot", snapshot)
            .execute()
        val batch =
            h.prepareBatch(
                """
            INSERT INTO hog_partition_field
                (catalog_id, table_id, spec_id, key_index, source_field_id, transform, transform_param)
            VALUES (:catalogId, :tableId, :specId, :keyIndex, :sourceFieldId, :transform, :transformParam)
            """,
            )
        fields.forEachIndexed { i, f ->
            batch
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("specId", specId)
                .bind("keyIndex", i)
                .bind("sourceFieldId", f.sourceFieldId)
                .bind("transform", f.transform.wire)
                .bind("transformParam", f.transformParam)
                .add()
        }
        batch.execute()
        return PartitionSpec(specId, fields)
    }

    internal fun installSortSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        columns: List<Column>,
        fields: List<SortFieldDef>,
    ): SortSpec? {
        validateSortFields(columns, fields)
        endOrDeleteSortSpec(h, catalogId, tableId, snapshot)
        if (fields.isEmpty()) {
            return null
        }
        val sortId =
            h.createQuery(
                """
            SELECT COALESCE(MAX(sort_id), 0) + 1 FROM hog_sort_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .mapTo(Long::class.javaObjectType)
                .one()
        h.createUpdate(
            """
            INSERT INTO hog_sort_spec (catalog_id, table_id, sort_id, begin_snapshot)
            VALUES (:catalogId, :tableId, :sortId, :beginSnapshot)
            """,
        )
            .bind("catalogId", catalogId)
            .bind("tableId", tableId)
            .bind("sortId", sortId)
            .bind("beginSnapshot", snapshot)
            .execute()
        val batch =
            h.prepareBatch(
                """
            INSERT INTO hog_sort_field
                (catalog_id, table_id, sort_id, key_index, source_field_id, direction, null_order)
            VALUES (:catalogId, :tableId, :sortId, :keyIndex, :sourceFieldId, :direction, :nullOrder)
            """,
            )
        fields.forEachIndexed { i, f ->
            batch
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("sortId", sortId)
                .bind("keyIndex", i)
                .bind("sourceFieldId", f.sourceFieldId)
                .bind("direction", f.direction.wire)
                .bind("nullOrder", f.nullOrder.wire)
                .add()
        }
        batch.execute()
        return SortSpec(sortId, fields, snapshot)
    }

    private fun endOrDeleteSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ) {
        val deleted =
            h.createUpdate(
                """
            DELETE FROM hog_partition_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND end_snapshot IS NULL AND begin_snapshot = :snapshot
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        if (deleted == 0) {
            h.createUpdate(
                """
                UPDATE hog_partition_spec SET end_snapshot = :snapshot
                WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        }
    }

    private fun endOrDeleteSortSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ) {
        val deleted =
            h.createUpdate(
                """
            DELETE FROM hog_sort_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND end_snapshot IS NULL AND begin_snapshot = :snapshot
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        if (deleted == 0) {
            h.createUpdate(
                """
                UPDATE hog_sort_spec SET end_snapshot = :snapshot
                WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        }
    }

    internal fun validatePartitionFields(
        columns: List<Column>,
        fields: List<PartitionFieldDef>,
    ) = Companion.validatePartitionFields(columns, fields)

    internal fun validateSortFields(
        columns: List<Column>,
        fields: List<SortFieldDef>,
    ) = Companion.validateSortFields(columns, fields)

    internal fun requireSourceField(
        cols: List<Column>,
        fieldId: Long,
        what: String,
    ): Column = Companion.requireSourceField(cols, fieldId, what)

    companion object {
        internal fun validatePartitionFields(
            columns: List<Column>,
            fields: List<PartitionFieldDef>,
        ) {
            for (f in fields) {
                val col = requireSourceField(columns, f.sourceFieldId, "partition")
                when (f.transform) {
                    Transform.BUCKET -> {
                        if (f.transformParam == null || f.transformParam < 1) {
                            throw HoglakeException.Validation(
                                "bucket transform requires transform_param >= 1",
                            )
                        }
                        if (col.def.type !in BUCKETABLE_TYPES) {
                            val why =
                                when (col.def.type) {
                                    in HASH_DOMAIN_MISMATCHED ->
                                        "Iceberg hashes the MAPPED type's representation " +
                                            "('${col.def.type.wire}' maps to " +
                                            "'${col.def.type.icebergType.wire}'), and hoglake has no " +
                                            "cross-language contract for that hash yet"
                                    ColType.JSON ->
                                        "the bucket hash runs over bytes, and documents that are equal " +
                                            "as JSON can have different bytes (key order, whitespace, " +
                                            "number spelling), so bucket assignment would depend on " +
                                            "which writer serialized the value rather than on the value"
                                    else -> "the Iceberg spec excludes it from the bucket hash domain"
                                }
                            throw HoglakeException.Validation(
                                "bucket transform cannot be applied to column '${col.def.name}' of type " +
                                    "'${col.def.type.wire}': $why; bucketable types are " +
                                    "${BUCKETABLE_TYPES.map { it.wire }.sorted()}",
                            )
                        }
                    }
                    else ->
                        if (f.transformParam != null) {
                            throw HoglakeException.Validation(
                                "transform '${f.transform.wire}' does not take transform_param",
                            )
                        }
                }
                if (f.transform in TEMPORAL_TRANSFORMS && col.def.type !in TEMPORAL_TYPES) {
                    throw HoglakeException.Validation(
                        "transform '${f.transform.wire}' requires a date or timestamp column; " +
                            "'${col.def.name}' is '${col.def.type.wire}'",
                    )
                }
            }
        }

        internal fun validateSortFields(
            columns: List<Column>,
            fields: List<SortFieldDef>,
        ) {
            val seen = HashSet<Long>()
            for (f in fields) {
                requireSourceField(columns, f.sourceFieldId, "sort")
                if (!seen.add(f.sourceFieldId)) {
                    throw HoglakeException.Validation(
                        "duplicate sort source field_id ${f.sourceFieldId}",
                    )
                }
            }
        }

        internal fun requireSourceField(
            cols: List<Column>,
            fieldId: Long,
            what: String,
        ): Column {
            val chain =
                findChain(cols, fieldId, emptyList())
                    ?: throw HoglakeException.Validation(
                        "$what source field_id $fieldId is not a live column",
                    )
            val col = chain.last()
            val path = chain.joinToString(".") { it.def.name }
            if (col.def.type == ColType.VARIANT) {
                throw HoglakeException.Validation(
                    "$what source field_id $fieldId ('$path') is a 'variant': a variant has no single " +
                        "scalar value, so it cannot be a $what source",
                )
            }
            if (col.def.type.isNested) {
                throw HoglakeException.Validation(
                    "$what source field_id $fieldId ('$path') is a " +
                        "'${col.def.type.wire}': a nested " +
                        "container has no single value per row and cannot be a $what source; use one " +
                        "of its leaf fields",
                )
            }
            val repeated = chain.dropLast(1).firstOrNull { it.def.type == ColType.LIST || it.def.type == ColType.MAP }
            if (repeated != null) {
                throw HoglakeException.Validation(
                    "$what source field_id $fieldId ('$path') sits under " +
                        "'${repeated.def.name}', a " +
                        "'${repeated.def.type.wire}': a row has many such values, so it cannot be a " +
                        "$what source; struct leaves are the only nested fields that can",
                )
            }
            return col
        }

        internal fun findChain(
            siblings: List<Column>,
            fieldId: Long,
            prefix: List<Column>,
        ): List<Column>? {
            for (c in siblings) {
                val here = prefix + c
                if (c.fieldId == fieldId) return here
                findChain(c.children, fieldId, here)?.let { return it }
            }
            return null
        }

        /**
         * The field-id guard's count, exposed for `AlterGuardPlanIntegrationTest`
         * to EXPLAIN. Every predicate is the partial index's own
         * (`hog_data_file_missing_field_ids`, V26).
         */
        internal const val REQUIRE_FIELD_IDS_SQL: String =
            """
            SELECT count(*)
            FROM hog_data_file
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND missing_field_ids AND end_snapshot IS NULL
            """

        /**
         * `set_object_prefix_field`'s emptiness probe, exposed for
         * `AlterGuardPlanIntegrationTest`.
         */
        internal const val TABLE_HAS_LIVE_FILES_SQL: String =
            """
            SELECT (SELECT true FROM hog_data_file
                     WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                     ORDER BY begin_snapshot LIMIT 1) IS NOT NULL
                OR (SELECT true FROM hog_delete_file
                     WHERE catalog_id = :catalogId AND table_id >= :tableId AND table_id <= :tableId
                       AND end_snapshot IS NULL
                     ORDER BY table_id LIMIT 1) IS NOT NULL
            """

        val TEMPORAL_TRANSFORMS =
            setOf(Transform.YEAR, Transform.MONTH, Transform.DAY, Transform.HOUR)

        val TEMPORAL_TYPES =
            setOf(
                ColType.DATE,
                ColType.TIMESTAMP_S,
                ColType.TIMESTAMP_MS,
                ColType.TIMESTAMP,
                ColType.TIMESTAMP_NS,
                ColType.TIMESTAMPTZ,
            )

        val BUCKETABLE_TYPES =
            setOf(
                ColType.INT8,
                ColType.INT16,
                ColType.INT,
                ColType.LONG,
                ColType.UINT8,
                ColType.UINT16,
                ColType.DECIMAL,
                ColType.DATE,
                ColType.TIME,
                ColType.TIMESTAMP,
                ColType.TIMESTAMPTZ,
                ColType.STRING,
                ColType.UUID_T,
                ColType.BINARY,
            )

        /** Types whose bucket refusal is about the mapped type's hash domain. */
        val HASH_DOMAIN_MISMATCHED =
            setOf(
                ColType.UINT32,
                ColType.UINT64,
                ColType.TIMESTAMP_S,
                ColType.TIMESTAMP_MS,
                ColType.TIMESTAMP_NS,
            )
    }
}
