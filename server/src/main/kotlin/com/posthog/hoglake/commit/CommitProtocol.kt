package com.posthog.hoglake.commit

import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.HoglakeException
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
