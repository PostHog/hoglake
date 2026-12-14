package com.posthog.hoglake.service

import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionLookup
import com.posthog.hoglake.model.PartitionLookupAggregates
import com.posthog.hoglake.model.PartitionLookupInvalidRequest
import com.posthog.hoglake.model.PartitionLookupUnavailable
import com.posthog.hoglake.model.validatePartitionLookupValues
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Parsed and validated partition-lookup request parameters. */
internal data class ValidatedPartitionLookup(
    val continuation: PartitionLookupCursor?,
    val effectiveLimit: Int,
)

/**
 * Shared partition lookup protocol used by both PostgreSQL ([PartitionLookupService])
 * and Hoglite ([com.posthog.hoglake.hoglite.HoglitePartitionLookup]).
 *
 * Owns request validation, admission acquire/release framing, snapshot/table/scope/arity
 * checks, deadline enforcement, and cursor + response assembly.
 */
internal object PartitionLookupExecutor {
    fun validateRequest(
        specId: Long,
        values: List<String?>,
        snapshot: Long?,
        limit: Int?,
        cursor: String?,
    ): ValidatedPartitionLookup {
        if (specId <= 0) throw PartitionLookupInvalidRequest("spec_id must be positive")
        if (limit != null && limit !in 1..500) {
            throw PartitionLookupInvalidRequest("limit must be between 1 and 500")
        }
        validatePartitionLookupValues(values)
        val continuation = cursor?.let { PartitionLookupCursor.parse(it) }
        val effectiveLimit = limit ?: continuation?.limit ?: 100
        if (continuation != null &&
            ((limit != null && continuation.limit != limit) || (snapshot != null && continuation.snapshot != snapshot))
        ) {
            throw PartitionLookupInvalidRequest("cursor does not match snapshot or limit")
        }
        return ValidatedPartitionLookup(continuation, effectiveLimit)
    }

    fun <T> withAdmission(
        acquire: (Long) -> Boolean,
        release: () -> Unit,
        deadline: Long,
        block: () -> T,
    ): T {
        try {
            if (!acquire(deadline)) {
                remainingMillis(deadline)
                busy()
            }
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            busy()
        }
        return try {
            block()
        } finally {
            release()
        }
    }

    fun resolveSnapshot(
        requested: Long?,
        continuation: PartitionLookupCursor?,
        headSnapshotId: Long,
        earliestSnapshotId: Long,
    ): Long {
        val at = requested ?: continuation?.snapshot ?: headSnapshotId
        if (at < 0 || at > headSnapshotId) {
            throw HoglakeException.Validation("snapshot must be between 0 and catalog head")
        }
        if (at < earliestSnapshotId) throw HoglakeException.Expired("snapshot $at has expired")
        return at
    }

    fun checkAllowedTable(
        allowedTableUuids: Set<String>?,
        tableUuid: UUID,
        catalog: String,
        namespace: String,
        table: String,
    ) {
        if (allowedTableUuids != null && tableUuid.toString() !in allowedTableUuids) {
            throw HoglakeException.NotFound(
                "table '$namespace.$table' in catalog '$catalog'",
                auditAt = "append_table",
            )
        }
    }

    fun computeAndVerifyScope(
        catalogKey: Long,
        tableId: Long,
        tableUuid: UUID,
        specId: Long,
        values: List<String?>,
        upper: Long,
        at: Long,
        effectiveLimit: Int,
        continuation: PartitionLookupCursor?,
    ): String {
        val scope =
            PartitionLookupCursor.scope(
                catalogKey,
                tableId,
                tableUuid,
                specId,
                values,
                upper,
                at,
                effectiveLimit,
            )
        if (continuation != null && continuation.scope != scope) {
            throw PartitionLookupInvalidRequest("cursor does not match lookup")
        }
        return scope
    }

    fun verifySpecArity(
        arity: Int?,
        specId: Long,
        at: Long,
        valuesCount: Int,
    ) {
        if (arity == null) {
            throw HoglakeException.Validation(
                "partition spec $specId is unavailable at snapshot $at (unknown, future, or expired definition)",
            )
        }
        if (arity != valuesCount) {
            throw HoglakeException.Validation(
                "values must contain the complete $arity-field tuple for spec $specId",
            )
        }
    }

    fun assembleResponse(
        at: Long,
        tableUuid: UUID,
        specId: Long,
        values: List<String?>,
        upper: Long,
        scope: String,
        aggregates: PartitionLookupAggregates,
        pageFiles: List<DataFile>,
        candidateCount: Int,
        candidateLimit: Int,
        lastExamined: Long?,
        effectiveLimit: Int,
    ): PartitionLookup {
        val returned = pageFiles.take(effectiveLimit)
        val nextAfter =
            when {
                pageFiles.size > effectiveLimit -> returned.last().dataFileId
                candidateCount > candidateLimit -> lastExamined
                else -> null
            }
        return PartitionLookup(
            at,
            tableUuid,
            specId,
            values,
            aggregates,
            returned,
            nextAfter?.let {
                PartitionLookupCursor(at, it, upper, effectiveLimit, scope).encode()
            },
        )
    }

    fun remainingMillis(deadline: Long): Long {
        val remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
        if (remaining <= 0) timeout()
        return remaining
    }

    fun busy(): Nothing = throw PartitionLookupUnavailable("busy", "partition lookup capacity is busy; retry shortly")

    fun timeout(): Nothing = throw PartitionLookupUnavailable("timeout", "partition lookup exceeded its time budget")
}
