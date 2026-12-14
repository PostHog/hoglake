package com.posthog.hoglake.hydrator

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.RehydrateResult
import com.posthog.hoglake.observability.Audit

/** Output of a backend's failed-file requeue, carrying an opaque post-requeue scope handle [S]. */
internal data class RequeueOutcome<S>(
    val requeued: Long,
    val scope: S,
)

/**
 * Database-specific persistence adapter for [HydratorRehydrateExecutor].
 *
 * Each adapter owns recording the manual hydrator run, resolving the catalog / optional table,
 * flipping failed live rows back to `pending`, and any optional post-requeue hook.
 */
internal interface HydratorRehydrateStorage<S> {
    fun recorded(
        catalog: String,
        trigger: MaintenanceTrigger,
        block: () -> RehydrateResult,
    ): RehydrateResult

    fun requeueFailed(
        catalog: String,
        namespace: String?,
        table: String?,
    ): RequeueOutcome<S>

    /** Optional hook invoked after the requeue transaction and ledger row commit. */
    fun onAfterRequeue(
        catalog: String,
        scope: S,
    ) {}
}

/**
 * Shared operator requeue orchestrator (`POST /v1/catalogs/{c}/maintenance/rehydrate`)
 * used by both PostgreSQL ([Hydrator]) and Hoglite ([com.posthog.hoglake.hoglite.HogliteHydrator]).
 *
 * Owns namespace/table pairing validation, audit emission, maintenance-ledger recording,
 * and post-requeue hook invocation.
 */
internal object HydratorRehydrateExecutor {
    fun <S> rehydrateFailed(
        storage: HydratorRehydrateStorage<S>,
        catalog: String,
        namespace: String?,
        table: String?,
    ): RehydrateResult {
        var hasScope = false
        var scopeValue: S? = null
        val result =
            storage.recorded(catalog, MaintenanceTrigger.MANUAL) {
                Audit.audited(
                    "rehydrate",
                    catalog,
                    table?.let { "$namespace.$it" },
                    detail = { "requeued=${it.requeued}" },
                ) {
                    if ((namespace == null) != (table == null)) {
                        throw HoglakeException.Validation(
                            "namespace and table must be supplied together (or neither, for the whole catalog)",
                        )
                    }
                    val outcome = storage.requeueFailed(catalog, namespace, table)
                    scopeValue = outcome.scope
                    hasScope = true
                    RehydrateResult(outcome.requeued)
                }
            }
        if (hasScope) {
            @Suppress("UNCHECKED_CAST")
            storage.onAfterRequeue(catalog, scopeValue as S)
        }
        return result
    }
}
