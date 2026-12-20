package com.posthog.hoglake.persistence

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.model.ConsumerOffset
import com.posthog.hoglake.model.ConsumerTableOffset
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.WriteReplay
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
            db.writeBatch(catalog, "offset-upsert", replay = WriteReplay.UNCONDITIONAL) {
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
     * when a higher offset is already stored. When [requireRetainedFloor] is
     * true, also guards inside the same transaction that [snapshotId] has not
     * fallen below `hog_catalog.earliest_snapshot_id`.
     */
    fun upsertAndReleaseAncestors(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
        requireRetainedFloor: Boolean = false,
        onExpired: () -> HoglakeException = {
            HoglakeException.Expired(
                "cannot commit offset at snapshot $snapshotId: it is below the expiry floor; " +
                    "reconcile from a full scan at a retained snapshot",
            )
        },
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
            db.writeBatch(catalog, "offset-commit", replay = WriteReplay.UNCONDITIONAL) {
                if (requireRetainedFloor) {
                    expectOne(
                        """
                        SELECT COUNT(*) FROM hog_catalog
                         WHERE catalog_id = :catalogId
                           AND earliest_snapshot_id <= :snapshotId
                        """,
                        mapOf("catalogId" to catalogId, "snapshotId" to snapshotId),
                        onFailure = onExpired,
                    )
                }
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
                // Guard AFTER the upsert so if a concurrent PostgreSQL writer won the
                // race and inserted a higher offset, this batch aborts and rolls back
                // BEFORE deleting any ancestor offsets.
                expectOne(
                    """
                    SELECT COUNT(*) FROM hog_consumer_offset
                     WHERE catalog_id = :catalogId
                       AND consumer_id = :consumerId
                       AND table_uuid = :tableUuid
                       AND committed_snapshot = :snapshotId
                    """,
                    mapOf(
                        "catalogId" to catalogId,
                        "consumerId" to consumerId,
                        "tableUuid" to boundUuid,
                        "snapshotId" to snapshotId,
                    ),
                    onFailure = onRegression,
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
     * Runs in bounded batches so result rows stay small under Hoglite's
     * transaction result-size cap regardless of backlog depth.
     */
    fun releaseSupersededOffsets(
        catalog: String,
        batchSize: Int = SWEEP_BATCH_SIZE,
    ): Int {
        require(batchSize > 0) { "batchSize must be positive (got $batchSize)" }
        return db.inOperation(catalog, "offset release superseded") {
            val catalogId = db.resolveCatalogId(catalog)
            var total = 0
            while (true) {
                var deleteIdx = -1
                val results =
                    db.writeBatch(catalog, "offset-release-superseded") {
                        deleteIdx =
                            query(
                                RELEASE_SUPERSEDED_BATCH_SQL,
                                mapOf("catalogId" to catalogId, "batchSize" to batchSize),
                            )
                    }
                val deleted = results[deleteIdx].rows.size
                total += deleted
                if (deleted < batchSize) break
            }
            total
        }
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
        val len = consumerId.codePointCount(0, consumerId.length)
        if (len == 0 || len > 128) {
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
        private const val SWEEP_BATCH_SIZE: Int = 500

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

        private const val RELEASE_SUPERSEDED_BATCH_SQL: String =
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
            ),
            victims AS (
                SELECT DISTINCT l.consumer_id, l.origin_uuid
                  FROM lineage l
                  JOIN hog_consumer_offset reconciled
                    ON reconciled.catalog_id = :catalogId
                   AND reconciled.consumer_id = l.consumer_id
                   AND reconciled.table_uuid = l.table_uuid
                 WHERE l.table_uuid <> l.origin_uuid
                   AND reconciled.committed_snapshot >= l.created_snapshot
                 LIMIT :batchSize
            )
            DELETE FROM hog_consumer_offset
             WHERE catalog_id = :catalogId
               AND EXISTS (
                   SELECT 1
                     FROM victims v
                    WHERE v.consumer_id = hog_consumer_offset.consumer_id
                      AND v.origin_uuid = hog_consumer_offset.table_uuid
               )
             RETURNING 1
            """
    }
}
