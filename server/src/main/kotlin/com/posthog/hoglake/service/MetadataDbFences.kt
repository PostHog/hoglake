package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.MetadataTxBuilder
import com.posthog.hoglake.db.SqlDialect
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.store.NamespaceFence

/**
 * Shared [NamespaceFence] and `hog_namespace` row helpers for [MetadataDb]-backed
 * services on the converged `hog_*` schema.
 */
internal object MetadataDbFences {
    fun mapNamespace(row: MetadataRow): NamespaceInfo {
        val field = row.stringOrNull("contained_field")
        val containment =
            if (field == null) {
                null
            } else {
                NamespaceContainment(
                    field = field,
                    value = row.long("contained_value"),
                    org = row.stringOrNull("contained_org"),
                )
            }
        return NamespaceInfo(
            namespaceId = row.long("namespace_id"),
            name = row.string("name"),
            containment = containment,
        )
    }

    /**
     * Guard inside a [MetadataTxBuilder] write batch that the fenced namespace
     * is still live and still carries [NamespaceFence.expectedContainment].
     * Takes a `FOR SHARE` row lock on PostgreSQL (no-op on serial SQLite).
     */
    fun addNamespaceFence(
        tx: MetadataTxBuilder,
        dialect: SqlDialect,
        catalogId: Long,
        fence: NamespaceFence,
        onFailure: () -> HoglakeException = { HoglakeException.Forbidden("access denied") },
    ) {
        if (dialect.forShare().isNotEmpty()) {
            tx.query(
                """
                SELECT namespace_id
                  FROM hog_namespace
                 WHERE catalog_id = :catalogId
                   AND namespace_id = :nsId
                   AND dropped = ${dialect.boolLit(false)}${dialect.forShare()}
                """,
                mapOf("catalogId" to catalogId, "nsId" to fence.expectedNamespaceId),
            )
        }
        val c = fence.expectedContainment
        if (c == null) {
            tx.expectOne(
                """
                SELECT COUNT(*) FROM hog_namespace
                 WHERE catalog_id = :catalogId
                   AND namespace_id = :nsId
                   AND dropped = ${dialect.boolLit(false)}
                   AND contained_field IS NULL
                   AND contained_value IS NULL
                   AND contained_org IS NULL
                """,
                mapOf("catalogId" to catalogId, "nsId" to fence.expectedNamespaceId),
                onFailure = onFailure,
            )
        } else if (c.org == null) {
            tx.expectOne(
                """
                SELECT COUNT(*) FROM hog_namespace
                 WHERE catalog_id = :catalogId
                   AND namespace_id = :nsId
                   AND dropped = ${dialect.boolLit(false)}
                   AND contained_field = :cField
                   AND contained_value = :cValue
                   AND contained_org IS NULL
                """,
                mapOf(
                    "catalogId" to catalogId,
                    "nsId" to fence.expectedNamespaceId,
                    "cField" to c.field,
                    "cValue" to c.value,
                ),
                onFailure = onFailure,
            )
        } else {
            tx.expectOne(
                """
                SELECT COUNT(*) FROM hog_namespace
                 WHERE catalog_id = :catalogId
                   AND namespace_id = :nsId
                   AND dropped = ${dialect.boolLit(false)}
                   AND contained_field = :cField
                   AND contained_value = :cValue
                   AND contained_org = :cOrg
                """,
                mapOf(
                    "catalogId" to catalogId,
                    "nsId" to fence.expectedNamespaceId,
                    "cField" to c.field,
                    "cValue" to c.value,
                    "cOrg" to c.org,
                ),
                onFailure = onFailure,
            )
        }
    }
}
