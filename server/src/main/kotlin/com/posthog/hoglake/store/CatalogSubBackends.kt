package com.posthog.hoglake.store

import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.ExpiryBackend
import com.posthog.hoglake.service.OptionsBackend
import com.posthog.hoglake.service.PartitionListingBackend
import com.posthog.hoglake.service.PartitionLookupBackend
import com.posthog.hoglake.service.PartitionStatsBackend
import com.posthog.hoglake.service.RetirementBackend
import com.posthog.hoglake.service.TableCreationBackend
import com.posthog.hoglake.service.UploadBackend
import com.posthog.hoglake.service.ViewBackend

/**
 * Internal capability interface implemented by non-PostgreSQL [CatalogStore] adapters
 * that supply their own **store-owned** sub-backend implementations (uploads, table
 * creations, alters, views, partition surfaces, options, expiry, and retirement).
 *
 * Selector-owned maintenance backends (`cleanup`, `compaction`, `hydratorMaintenance`,
 * `maintenanceStatus`) require selector-owned resources (`objectStore`, `removalStore`,
 * per-backend cursor caches) and remain dispatched explicitly through
 * [CatalogStoreSelector.handOut].
 *
 * Deliberately separate from [CatalogStore] so [BoundCatalogStore] can never expose raw,
 * grant-bypassing sub-backends and selection never invokes methods on plain [CatalogStore]
 * proxies; [CatalogStoreSelector] always wraps each returned backend in its matching
 * `Bound*` view.
 */
internal interface CatalogSubBackends {
    /**
     * Whether [CatalogStoreSelector] must always wrap this store in a [BoundCatalogStore]
     * even for non-scoped callers (e.g. when backend authentication is static/off and
     * Hoglake is the sole authorization boundary).
     */
    val enforcesGrantAlways: Boolean get() = false

    /**
     * Whether PostgreSQL-only fleet/instance operations are supported on this adapter.
     * Defaults to `false` (fail-closed) because this interface is implemented by
     * non-PostgreSQL adapters.
     */
    val supportsPostgresOnlyOps: Boolean get() = false

    fun uploadsBackend(): UploadBackend

    fun tableCreationsBackend(): TableCreationBackend

    fun altersBackend(): AlterBackend

    fun viewsBackend(): ViewBackend

    fun partitionStatsBackend(): PartitionStatsBackend

    fun partitionListingBackend(): PartitionListingBackend

    fun partitionLookupBackend(): PartitionLookupBackend

    fun optionsBackend(): OptionsBackend

    fun expiryBackend(): ExpiryBackend

    fun retirementBackend(): RetirementBackend
}
