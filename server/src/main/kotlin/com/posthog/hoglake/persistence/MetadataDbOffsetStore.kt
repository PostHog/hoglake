package com.posthog.hoglake.persistence

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.model.ConsumerOffset
import com.posthog.hoglake.model.ConsumerTableOffset
import com.posthog.hoglake.model.HoglakeException
import java.util.UUID

/**
 * Shared `hog_consumer_offset` store backed by [MetadataDb].
 *
 * Runs identical SQL on PostgreSQL and converged SQLite (`hog_consumer_offset`,
 * `hog_table`, `hog_table_version`, `hog_namespace`), including monotonic
 * upserts and recursive release-on-reconcile walks along `replaced_table_id`.
 */
class MetadataDbOffsetStore(
    private val db: MetadataDb,
) {
    /**
     * Monotonic upsert: advances (or idempotently re-commits) the consumer's
     * offset on [tableUuid]. Returns `null` when a higher offset is already
     * stored (regression).
     */
    fun upsert(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
    ): ConsumerOffset? {
        validateConsumerId(consumerId)
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        var upsertIdx = -1
        val results =
            db.writeBatch(catalog, "offset-upsert") {
                upsertIdx =
                    query(
                        """
                        INSERT INTO hog_consumer_offset
                            (catalog_id, consumer_id, table_uuid, committed_snapshot, updated_at)
                        VALUES (:catalogId, :consumerId, :tableUuid, :snapshotId, ${d.nowSql()})
                        ON CONFLICT (catalog_id, consumer_id, table_uuid) DO UPDATE
                        SET committed_snapshot = EXCLUDED.committed_snapshot,
                            updated_at = ${d.nowSql()}
                        WHERE hog_consumer_offset.committed_snapshot <= EXCLUDED.committed_snapshot
                         RETURNING consumer_id, table_uuid, committed_snapshot, updated_at
                        """,
                        mapOf(
                            "catalogId" to catalogId,
                            "consumerId" to consumerId,
                            "tableUuid" to d.bindUuid(tableUuid),
                            "snapshotId" to snapshotId,
                        ),
                    )
            }
        return results[upsertIdx].firstRow()?.let(::mapOffset)
    }

    /**
     * Atomic monotonic upsert + release-on-reconcile for ancestors replaced by
     * [tableUuid]. Throws [onRegression] (and aborts before mutating anything)
     * when a higher offset is already stored.
     */
    fun upsertAndReleaseAncestors(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
        onRegression: () -> HoglakeException = {
            HoglakeException.CommitConflict(
                "offset regression for consumer '$consumerId' on table '$tableUuid'",
            )
        },
    ): ConsumerOffset {
        validateConsumerId(consumerId)
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        val boundUuid = d.bindUuid(tableUuid)
        var upsertIdx = -1
        val results =
            db.writeBatch(catalog, "offset-commit") {
                expectZero(
                    """
                    SELECT COUNT(*) FROM hog_consumer_offset
                     WHERE catalog_id = :catalogId
                       AND consumer_id = :consumerId
                       AND table_uuid = :tableUuid
                       AND committed_snapshot > :snapshotId
                    """,
                    mapOf(
                        "catalogId" to catalogId,
                        "consumerId" to consumerId,
                        "tableUuid" to boundUuid,
                        "snapshotId" to snapshotId,
                    ),
                    onFailure = onRegression,
                )
                upsertIdx =
                    query(
                        """
                        INSERT INTO hog_consumer_offset
                            (catalog_id, consumer_id, table_uuid, committed_snapshot, updated_at)
                        VALUES (:catalogId, :consumerId, :tableUuid, :snapshotId, ${d.nowSql()})
                        ON CONFLICT (catalog_id, consumer_id, table_uuid) DO UPDATE
                        SET committed_snapshot = EXCLUDED.committed_snapshot,
                            updated_at = ${d.nowSql()}
                        WHERE hog_consumer_offset.committed_snapshot <= EXCLUDED.committed_snapshot
                         RETURNING consumer_id, table_uuid, committed_snapshot, updated_at
                        """,
                        mapOf(
                            "catalogId" to catalogId,
                            "consumerId" to consumerId,
                            "tableUuid" to boundUuid,
                            "snapshotId" to snapshotId,
                        ),
                    )
                query(
                    RELEASE_ANCESTORS_SQL,
                    mapOf(
                        "catalogId" to catalogId,
                        "consumerId" to consumerId,
                        "tableUuid" to boundUuid,
                        "snapshotId" to snapshotId,
                    ),
                )
            }
        return results[upsertIdx].firstRow()?.let(::mapOffset) ?: throw onRegression()
    }

    /**
     * Backward release-on-reconcile from [tableUuid] along `replaced_table_id`
     * when [snapshotId] reached the committed incarnation's `created_snapshot`.
     */
    fun releaseAncestorsOf(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
    ): Int {
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        var deleteIdx = -1
        val results =
            db.writeBatch(catalog, "offset-release-ancestors") {
                deleteIdx =
                    query(
                        RELEASE_ANCESTORS_SQL,
                        mapOf(
                            "catalogId" to catalogId,
                            "consumerId" to consumerId,
                            "tableUuid" to d.bindUuid(tableUuid),
                            "snapshotId" to snapshotId,
                        ),
                    )
            }
        return results[deleteIdx].rows.size
    }

    /**
     * Forward all-consumer release-on-reconcile sweep (used by snapshot expiry).
     */
    fun releaseSupersededOffsets(catalog: String): Int {
        val catalogId = db.resolveCatalogId(catalog)
        var deleteIdx = -1
        val results =
            db.writeBatch(catalog, "offset-release-superseded") {
                deleteIdx =
                    query(
                        RELEASE_SUPERSEDED_SQL,
                        mapOf("catalogId" to catalogId),
                    )
            }
        return results[deleteIdx].rows.size
    }

    fun find(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
    ): ConsumerOffset? {
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        return db.query(
            catalog,
            """
            SELECT consumer_id, table_uuid, committed_snapshot, updated_at
              FROM hog_consumer_offset
             WHERE catalog_id = :catalogId
               AND consumer_id = :consumerId
               AND table_uuid = :tableUuid
            """,
            mapOf(
                "catalogId" to catalogId,
                "consumerId" to consumerId,
                "tableUuid" to d.bindUuid(tableUuid),
            ),
        ).firstRow()?.let(::mapOffset)
    }

    fun list(
        catalog: String,
        consumerId: String,
    ): List<ConsumerOffset> {
        val catalogId = db.resolveCatalogId(catalog)
        return db.query(
            catalog,
            """
            SELECT consumer_id, table_uuid, committed_snapshot, updated_at
              FROM hog_consumer_offset
             WHERE catalog_id = :catalogId AND consumer_id = :consumerId
             ORDER BY table_uuid
            """,
            mapOf("catalogId" to catalogId, "consumerId" to consumerId),
        ).rows.map(::mapOffset)
    }

    /**
     * Every offset row in [catalog], enriched with the table's latest version
     * name and dropped flag. Ordered by consumer, namespace, table name, uuid.
     */
    fun listAll(catalog: String): List<ConsumerTableOffset> {
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        return db.query(
            catalog,
            """
            SELECT o.consumer_id, o.table_uuid, o.committed_snapshot,
                   o.updated_at, ns.name AS namespace, tv.name AS table_name,
                   CASE WHEN t.dropped_snapshot IS NOT NULL
                        THEN ${d.boolLit(true)} ELSE ${d.boolLit(false)} END AS table_dropped
              FROM hog_consumer_offset o
              LEFT JOIN hog_table t
                ON t.catalog_id = o.catalog_id AND t.table_uuid = o.table_uuid
              LEFT JOIN hog_table_version tv
                ON tv.catalog_id = t.catalog_id
               AND tv.table_id = t.table_id
               AND tv.begin_snapshot = (
                   SELECT MAX(v.begin_snapshot)
                     FROM hog_table_version v
                    WHERE v.catalog_id = t.catalog_id AND v.table_id = t.table_id
               )
              LEFT JOIN hog_namespace ns
                ON ns.catalog_id = o.catalog_id
               AND ns.namespace_id = tv.namespace_id
             WHERE o.catalog_id = :catalogId
             ORDER BY o.consumer_id, ns.name NULLS LAST, tv.name NULLS LAST, o.table_uuid
            """,
            mapOf("catalogId" to catalogId),
        ).rows.map { row ->
            ConsumerTableOffset(
                consumerId = row.string("consumer_id"),
                tableUuid = row.uuid("table_uuid"),
                committedSnapshot = row.long("committed_snapshot"),
                updatedAt = row.instant("updated_at"),
                namespace = row.stringOrNull("namespace"),
                tableName = row.stringOrNull("table_name"),
                tableDropped = row.bool("table_dropped"),
            )
        }
    }

    private fun validateConsumerId(consumerId: String) {
        if (consumerId.isEmpty() || consumerId.length > 128) {
            throw HoglakeException.Validation("invalid consumer_id (length must be 1..128)")
        }
    }

    private fun mapOffset(row: MetadataRow): ConsumerOffset =
        ConsumerOffset(
            consumerId = row.string("consumer_id"),
            tableUuid = row.uuid("table_uuid"),
            committedSnapshot = row.long("committed_snapshot"),
            updatedAt = row.instant("updated_at"),
        )

    private companion object {
        private const val RELEASE_ANCESTORS_SQL: String =
            """
            WITH RECURSIVE ancestors AS (
                SELECT t.table_id, t.table_uuid, t.created_snapshot, t.replaced_table_id
                  FROM hog_table t
                 WHERE t.catalog_id = :catalogId
                   AND t.table_uuid = :tableUuid
                   AND :snapshotId >= t.created_snapshot
                UNION ALL
                SELECT a.table_id, a.table_uuid, a.created_snapshot, a.replaced_table_id
                  FROM ancestors l
                  JOIN hog_table a
                    ON a.catalog_id = :catalogId
                   AND a.table_id = l.replaced_table_id
                   AND a.created_snapshot < l.created_snapshot
            )
            DELETE FROM hog_consumer_offset
             WHERE catalog_id = :catalogId
               AND consumer_id = :consumerId
               AND table_uuid <> :tableUuid
               AND table_uuid IN (SELECT table_uuid FROM ancestors)
             RETURNING 1
            """

        private const val RELEASE_SUPERSEDED_SQL: String =
            """
            WITH RECURSIVE lineage AS (
                SELECT o.consumer_id,
                       o.table_uuid AS origin_uuid,
                       t.table_id,
                       t.table_uuid,
                       t.created_snapshot
                  FROM hog_consumer_offset o
                  JOIN hog_table t
                    ON t.catalog_id = o.catalog_id AND t.table_uuid = o.table_uuid
                 WHERE o.catalog_id = :catalogId
                   AND t.dropped_snapshot IS NOT NULL
                UNION ALL
                SELECT l.consumer_id, l.origin_uuid,
                       n.table_id, n.table_uuid, n.created_snapshot
                  FROM lineage l
                  JOIN hog_table n
                    ON n.catalog_id = :catalogId
                   AND n.replaced_table_id = l.table_id
                   AND n.created_snapshot > l.created_snapshot
            )
            DELETE FROM hog_consumer_offset
             WHERE catalog_id = :catalogId
               AND EXISTS (
                   SELECT 1
                     FROM lineage l
                     JOIN hog_consumer_offset reconciled
                       ON reconciled.catalog_id = :catalogId
                      AND reconciled.consumer_id = l.consumer_id
                      AND reconciled.table_uuid = l.table_uuid
                    WHERE l.consumer_id = hog_consumer_offset.consumer_id
                      AND l.origin_uuid = hog_consumer_offset.table_uuid
                      AND l.table_uuid <> hog_consumer_offset.table_uuid
                      AND reconciled.committed_snapshot >= l.created_snapshot
               )
             RETURNING 1
            """
    }
}
