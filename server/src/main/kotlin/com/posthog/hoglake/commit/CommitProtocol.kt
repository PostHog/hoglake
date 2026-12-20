package com.posthog.hoglake.commit

import com.posthog.hoglake.commit.CommitService.Companion.MAX_FILE_RECORD_COUNT
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.StatsSanity
import com.posthog.hoglake.model.validateFooterSize
import com.posthog.hoglake.model.validateSplitOffsets
import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.UUID

/** Minimal projection of an upload claim row needed for commit-time settlement decisions. */
internal data class ClaimSettlementRow<ID>(
    val id: ID,
    val owner: String,
    val path: String,
    val fileKind: String,
    val state: String,
)

/**
 * Shared commit admission validation and upload-claim settlement rules used by both
 * PostgreSQL ([CommitService], [com.posthog.hoglake.service.UploadService]) and Hoglite
 * ([com.posthog.hoglake.hoglite.HogliteCommit]).
 */
internal object CommitProtocol {
    private val log = KotlinLogging.logger {}

    /**
     * Validate a registered data file and sanitize its inline column statistics.
     * Returns sanitized [ColumnStats] for storage, or null when stats are deferred
     * (`stats_state = 'pending'`).
     */
    fun validateFile(
        file: FileRegistration,
        qualified: String,
        specFieldCount: Int?,
        liveColumnTypes: Map<Long, ColType>,
    ): List<ColumnStats>? {
        if (file.path.isBlank()) {
            throw HoglakeException.Validation("blank file path in append to $qualified")
        }
        if (file.recordCount < 0) {
            throw HoglakeException.Validation("negative record_count for ${file.path} in $qualified")
        }
        if (file.recordCount > MAX_FILE_RECORD_COUNT) {
            throw HoglakeException.Validation(
                "record_count ${file.recordCount} for ${file.path} in $qualified exceeds " +
                    "the per-file cap $MAX_FILE_RECORD_COUNT (2^48); no real file has that many rows",
            )
        }
        if (file.fileSizeBytes < 0) {
            throw HoglakeException.Validation("negative file_size_bytes for ${file.path} in $qualified")
        }
        file.validateFooterSize()
        file.validateSplitOffsets()
        val values = file.partitionValues
        if (specFieldCount != null) {
            if (values == null) {
                throw HoglakeException.Validation(
                    "$qualified is partitioned ($specFieldCount field(s)) but ${file.path} has no partition_values",
                )
            }
            if (values.size != specFieldCount) {
                throw HoglakeException.Validation(
                    "partition_values arity ${values.size} for ${file.path} in $qualified " +
                        "does not match the live spec's $specFieldCount field(s)",
                )
            }
        } else if (values != null) {
            throw HoglakeException.Validation(
                "partition_values given for ${file.path} but $qualified is not partitioned",
            )
        }
        val stats = file.columnStats ?: return null
        val seenFieldIds = HashSet<Long>()
        return stats.map { stat ->
            val colType =
                liveColumnTypes[stat.fieldId]
                    ?: throw HoglakeException.Validation(
                        "unknown field_id ${stat.fieldId} in stats for ${file.path} in $qualified",
                    )
            if (colType == ColType.VARIANT) {
                throw HoglakeException.Validation(
                    "variant column statistics are not supported; omit field_id ${stat.fieldId}",
                )
            }
            if (colType.isNested) {
                throw HoglakeException.Validation(
                    "field_id ${stat.fieldId} in stats for ${file.path} in $qualified is a " +
                        "'${colType.wire}' column; nested containers carry no values, so stats are " +
                        "per LEAF field — ship the element/key/value/struct-field ids instead",
                )
            }
            if (!seenFieldIds.add(stat.fieldId)) {
                throw HoglakeException.Validation(
                    "duplicate field_id ${stat.fieldId} in stats for ${file.path} in $qualified",
                )
            }
            if (stat.valueCount < 0 || stat.nullCount < 0) {
                throw HoglakeException.Validation(
                    "negative value_count/null_count for field_id ${stat.fieldId} in stats for " +
                        "${file.path} in $qualified",
                )
            }
            val checked = StatsSanity.check(stat, colType)
            if (checked.repairs.isNotEmpty()) {
                log.warn {
                    "repaired stats for field_id ${stat.fieldId} in ${file.path}: " +
                        checked.repairs.joinToString("; ")
                }
            }
            checked.stats
        }
    }

    fun validateAdmission(request: CommitRequest) {
        FileEnds.validate(request)
        if (request.allowPendingDeletes &&
            (
                request.idempotencyKey == null || request.readSnapshot == null ||
                    !request.requireUnchangedTables ||
                    request.appends.any { it.expectedTableUuid == null } ||
                    request.deletes.any { it.expectedTableUuid == null }
            )
        ) {
            throw HoglakeException.Validation("transaction requires guarded idempotent publication")
        }
        if (request.deletes.any { table -> table.files.any { it.dataFilePath != null } } &&
            !request.allowPendingDeletes
        ) {
            throw HoglakeException.Validation("pending delete targets require /commit/transaction")
        }
    }

    /**
     * Decide which active upload claims to settle as `'registered'`, or throw [HoglakeException.CommitConflict]
     * if any matching claim is fenced, belongs to another owner, has a mismatched file kind, or was
     * registered for an object no longer retained by any snapshot.
     */
    fun <ID> claimsToSettle(
        claims: List<ClaimSettlementRow<ID>>,
        retained: Set<Pair<String, String>>,
        kinds: Map<String, String>,
        owner: UUID?,
    ): List<ID> {
        val ownerText = owner?.toString()
        val settle = mutableListOf<ID>()
        for (claim in claims) {
            if (claim.state == "registered" && claim.fileKind == kinds[claim.path] &&
                (claim.path to claim.fileKind) in retained
            ) {
                continue
            }
            if (claim.state != "active" || claim.owner != ownerText || claim.fileKind != kinds[claim.path]) {
                throw HoglakeException.CommitConflict(
                    "upload is fenced, already registered, or belongs to another operation",
                )
            }
            settle += claim.id
        }
        return settle
    }
}
