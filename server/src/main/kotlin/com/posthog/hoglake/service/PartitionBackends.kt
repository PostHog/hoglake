package com.posthog.hoglake.service

import com.posthog.hoglake.model.PartitionListing
import com.posthog.hoglake.model.PartitionStatsReport
import com.posthog.hoglake.store.NamespaceFence

interface PartitionStatsBackend {
    fun partitionStats(
        catalog: String,
        namespace: String?,
        table: String?,
        limit: Int,
        namespaceFence: NamespaceFence? = null,
    ): PartitionStatsReport
}

interface PartitionListingBackend {
    fun listPartitions(
        catalog: String,
        namespace: String,
        table: String,
        sort: PartitionListingService.SortColumn = PartitionListingService.SortColumn.PARTITION,
        desc: Boolean? = null,
        limit: Int = PartitionListingService.DEFAULT_LIMIT,
        offset: Int = 0,
        filters: List<PartitionListingService.Filter> = emptyList(),
        allowedTableUuids: Set<String>? = null,
        namespaceFence: NamespaceFence? = null,
    ): PartitionListing
}
