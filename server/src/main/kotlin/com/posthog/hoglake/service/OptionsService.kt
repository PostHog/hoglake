package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.CatalogOptions
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.observability.Audit
import org.jdbi.v3.core.Jdbi

/**
 * A PATCH-style field: distinguishes "not mentioned" (leave unchanged)
 * from "explicitly set" — where the set value may itself be null (for
 * snapshot_retention_seconds, null = expiry disabled).
 */
sealed interface PatchField<out T> {
    /** Field absent from the request: leave the stored value unchanged. */
    data object Absent : PatchField<Nothing>

    /** Field present; [value] null means "set to NULL". */
    data class Set<T>(val value: T?) : PatchField<T>
}

/**
 * The options payload of a catalog row. The row itself comes from
 * CatalogRepo's single hog_catalog mapper (the LifecycleCatalog
 * duplicate that predated the retention columns is gone — the
 * mapper-coverage gate now pins the one mapping to the live schema).
 */
internal fun CatalogInfo.options() =
    CatalogOptions(
        snapshotRetentionSeconds = snapshotRetentionSeconds,
        consumerFloor = consumerFloor,
        earliestSnapshotId = earliestSnapshotId,
    )

/**
 * Database-specific persistence adapter for [OptionsService].
 *
 * The service owns validation, operation-metadata enforcement, and audit logging;
 * each backend adapter owns only its SQL read and transactional update.
 */
internal interface OptionsStorage {
    fun get(catalog: String): CatalogOptions

    /**
     * Apply [snapshotRetentionSeconds] and [consumerFloor] atomically.
     * The adapter invokes [validateNarrowing] whenever the update enables retention
     * (from null) or lowers it below the current value.
     */
    fun patch(
        catalog: String,
        snapshotRetentionSeconds: PatchField<Long>,
        consumerFloor: Boolean?,
        validateNarrowing: () -> Unit,
    ): CatalogOptions
}

/**
 * Shared [OptionsStorage] backed by [MetadataDb] on the converged `hog_catalog`
 * schema (works identically on PostgreSQL and converged SQLite).
 */
internal class MetadataDbOptionsStorage(
    private val db: MetadataDb,
) : OptionsStorage {
    override fun get(catalog: String): CatalogOptions {
        val catalogId = db.resolveCatalogId(catalog)
        val row =
            db.query(
                catalog,
                """
                SELECT snapshot_retention_seconds, consumer_floor, earliest_snapshot_id
                  FROM hog_catalog
                 WHERE catalog_id = :catalogId AND name = :catalog
                """,
                mapOf("catalogId" to catalogId, "catalog" to catalog),
            ).firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
        return CatalogOptions(
            snapshotRetentionSeconds = row.longOrNull("snapshot_retention_seconds"),
            consumerFloor = row.bool("consumer_floor"),
            earliestSnapshotId = row.long("earliest_snapshot_id"),
        )
    }

    override fun patch(
        catalog: String,
        snapshotRetentionSeconds: PatchField<Long>,
        consumerFloor: Boolean?,
        validateNarrowing: () -> Unit,
    ): CatalogOptions {
        if (snapshotRetentionSeconds is PatchField.Absent && consumerFloor == null) {
            return get(catalog)
        }
        val invalidMetadata =
            if (snapshotRetentionSeconds is PatchField.Set && snapshotRetentionSeconds.value != null) {
                try {
                    validateNarrowing()
                    null
                } catch (e: HoglakeException.Validation) {
                    e
                }
            } else {
                null
            }
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        var readback = -1
        val results =
            db.writeBatch(catalog, "options-patch", replay = WriteReplay.UNCONDITIONAL) {
                if (d.forUpdate().isNotEmpty()) {
                    query(
                        """
                        SELECT catalog_id
                          FROM hog_catalog
                         WHERE catalog_id = :catalogId AND name = :catalog${d.forUpdate()}
                        """,
                        mapOf("catalogId" to catalogId, "catalog" to catalog),
                    )
                }
                expectOne(
                    "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                ) { HoglakeException.NotFound("catalog '$catalog'") }
                if (invalidMetadata != null && snapshotRetentionSeconds is PatchField.Set &&
                    snapshotRetentionSeconds.value != null
                ) {
                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_catalog
                         WHERE catalog_id = :catalogId
                           AND (snapshot_retention_seconds IS NULL OR snapshot_retention_seconds > :v)
                        """,
                        mapOf("catalogId" to catalogId, "v" to snapshotRetentionSeconds.value),
                    ) { invalidMetadata }
                }
                if (snapshotRetentionSeconds is PatchField.Set) {
                    affectOne(
                        """
                        UPDATE hog_catalog
                           SET snapshot_retention_seconds = :v
                         WHERE catalog_id = :catalogId
                        """,
                        mapOf(
                            "catalogId" to catalogId,
                            "v" to (snapshotRetentionSeconds.value ?: TypedNull.BIGINT),
                        ),
                    ) { HoglakeException.NotFound("catalog '$catalog'") }
                }
                if (consumerFloor != null) {
                    affectOne(
                        """
                        UPDATE hog_catalog
                           SET consumer_floor = :v
                         WHERE catalog_id = :catalogId
                        """,
                        mapOf("catalogId" to catalogId, "v" to d.bindBool(consumerFloor)),
                    ) { HoglakeException.NotFound("catalog '$catalog'") }
                }
                readback =
                    query(
                        """
                        SELECT snapshot_retention_seconds, consumer_floor, earliest_snapshot_id
                          FROM hog_catalog
                         WHERE catalog_id = :catalogId
                        """,
                        mapOf("catalogId" to catalogId),
                    )
            }
        val row = results[readback].singleRow()
        return CatalogOptions(
            snapshotRetentionSeconds = row.longOrNull("snapshot_retention_seconds"),
            consumerFloor = row.bool("consumer_floor"),
            earliestSnapshotId = row.long("earliest_snapshot_id"),
        )
    }
}

/**
 * The catalog options surface (GET/PATCH /v1/catalogs/{catalog}/options):
 * retention as a catalog property the service enforces continuously
 * (README.md §6), never a cron bolted on outside it.
 *
 * PATCH semantics: a field absent from the request is unchanged; an
 * explicit null snapshot_retention_seconds disables expiry; a value
 * must be positive (mirrors the schema CHECK) or the patch is rejected
 * with Validation before touching the row.
 */
class OptionsService internal constructor(
    private val storage: OptionsStorage,
) : OptionsBackend {
    constructor(db: MetadataDb) : this(MetadataDbOptionsStorage(db))

    constructor(jdbi: Jdbi) : this(PostgresMetadataDb(jdbi))

    override fun get(catalog: String): CatalogOptions = storage.get(catalog)

    override fun patch(
        catalog: String,
        snapshotRetentionSeconds: PatchField<Long>,
        consumerFloor: Boolean?,
        author: String?,
        message: String?,
    ): CatalogOptions =
        Audit.audited(
            "options_patch",
            catalog,
            null,
            actor = { author },
            message = { message },
            detail = { opts ->
                "snapshot_retention_seconds=${opts.snapshotRetentionSeconds} " +
                    "consumer_floor=${opts.consumerFloor}"
            },
        ) {
            if (snapshotRetentionSeconds is PatchField.Set) {
                val v = snapshotRetentionSeconds.value
                if (v != null && v <= 0) {
                    throw HoglakeException.Validation(
                        "snapshot_retention_seconds must be positive (got $v); " +
                            "null disables expiry",
                    )
                }
            }
            storage.patch(catalog, snapshotRetentionSeconds, consumerFloor) {
                requireOperationMetadata(author, message)
            }
        }
}
