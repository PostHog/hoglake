package com.posthog.hoglake.service

import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.observability.Audit
import java.util.UUID

/**
 * Shared view validation, optimistic-concurrency conflict checks, and audit framing used by
 * both PostgreSQL ([ViewService]) and Hoglite ([com.posthog.hoglake.hoglite.HogliteViews]).
 */
internal object ViewProtocol {
    fun validateCreate(
        name: String,
        sql: String,
        dialect: String,
        replace: Boolean,
        expectedViewUuid: UUID?,
        expectedDialect: String?,
    ) {
        Identifiers.validate("view", name)
        if (sql.isBlank()) throw HoglakeException.Validation("view sql must not be blank")
        if (dialect.isBlank()) throw HoglakeException.Validation("view dialect must not be blank")
        if (expectedViewUuid != null && !replace) {
            throw HoglakeException.Validation("expected_view_uuid requires replace=true")
        }
        if (expectedDialect != null) {
            if (!replace) throw HoglakeException.Validation("expected_dialect requires replace=true")
            if (expectedDialect.isBlank()) throw HoglakeException.Validation("expected_dialect must not be blank")
        }
    }

    fun checkReplaceExpectations(
        namespace: String,
        name: String,
        existingUuid: UUID?,
        existingDialect: String?,
        expectedViewUuid: UUID?,
        expectedDialect: String?,
    ) {
        if (expectedViewUuid != null && existingUuid != expectedViewUuid) {
            throw HoglakeException.CommitConflict("view '$namespace.$name' expected_view_uuid mismatch")
        }
        if (expectedDialect != null &&
            existingDialect != null &&
            !existingDialect.equals(expectedDialect, ignoreCase = true)
        ) {
            throw HoglakeException.CommitConflict(
                "view '$namespace.$name' has dialect '$existingDialect', not '$expectedDialect'",
            )
        }
    }

    fun checkDropExpectedUuid(
        namespace: String,
        name: String,
        actualUuid: UUID,
        expectedViewUuid: UUID?,
    ) {
        if (expectedViewUuid != null && actualUuid != expectedViewUuid) {
            throw HoglakeException.CommitConflict("view '$namespace.$name' expected_view_uuid mismatch")
        }
    }

    inline fun auditedCreate(
        catalog: String,
        namespace: String,
        name: String,
        dialect: String,
        author: String?,
        message: String?,
        replace: Boolean,
        block: () -> ViewInfo,
    ): ViewInfo =
        Audit.audited(
            if (replace) "view_replace" else "view_create",
            catalog,
            "$namespace.$name",
            detail = { "dialect=$dialect" },
            actor = { author },
            message = { message },
        ) { block() }

    inline fun auditedDrop(
        catalog: String,
        namespace: String,
        name: String,
        author: String?,
        message: String?,
        block: () -> CommitResult,
    ): CommitResult =
        Audit.audited(
            "view_drop",
            catalog,
            "$namespace.$name",
            detail = { "snapshot=${it.snapshotId}" },
            actor = { author },
            message = { message },
        ) { block() }

    inline fun auditedRename(
        catalog: String,
        namespace: String,
        name: String,
        newName: String,
        author: String?,
        message: String?,
        block: () -> ViewInfo,
    ): ViewInfo =
        Audit.audited(
            "view_rename",
            catalog,
            "$namespace.$name",
            detail = { "new_name=$newName" },
            actor = { author },
            message = { message },
        ) { block() }
}
