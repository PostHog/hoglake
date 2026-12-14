package com.posthog.hoglake.service

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.observability.Audit
import java.util.UUID

/**
 * Shared upload claim validation, path construction, identity verification, and audit
 * framing used by both PostgreSQL ([UploadService]) and Hoglite
 * ([com.posthog.hoglake.hoglite.HogliteUploads]).
 */
internal object UploadProtocol {
    const val MAX_ABANDON_PATHS = 10_000
    const val MAX_SCHEDULE_LIMIT = 10_000

    fun validateKind(kind: String) {
        if (kind !in setOf("data", "delete")) {
            throw HoglakeException.Validation("invalid upload file_kind")
        }
    }

    /** Normalize [prefix], mint a random object path, and verify it stays under [dataPath]. */
    fun buildUploadTarget(
        prefix: String,
        kind: String,
        dataPath: String,
    ): Pair<String, String> {
        val normalized = prefix.trimEnd('/')
        val ext = if (kind == "data") "parquet" else "puffin"
        val path = "$normalized/trino-upload/${UUID.randomUUID()}.$ext"
        val root = dataPath.trimEnd('/') + "/"
        if (!pathStaysUnder(path, root)) {
            throw HoglakeException.Validation("upload prefix must stay under the catalog data_path")
        }
        return normalized to path
    }

    fun verifyClaimIdentity(
        claim: UploadClaim,
        owner: UUID,
        normalizedPrefix: String,
        kind: String,
    ) {
        if (claim.owner != owner || claim.prefix != normalizedPrefix || claim.fileKind != kind) {
            throw HoglakeException.CommitConflict("upload identity was reused with a different definition")
        }
    }

    fun validateAbandonPaths(paths: List<String>) {
        if (paths.size > MAX_ABANDON_PATHS) {
            throw HoglakeException.Validation("too many upload paths")
        }
    }

    fun validateScheduleLimit(limit: Int) {
        if (limit !in 1..MAX_SCHEDULE_LIMIT) {
            throw HoglakeException.Validation("limit must be between 1 and $MAX_SCHEDULE_LIMIT")
        }
    }

    inline fun <T> audited(
        action: String,
        catalog: String,
        block: () -> T,
    ): T = Audit.audited(action, catalog, null) { block() }
}
