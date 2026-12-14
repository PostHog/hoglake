package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.CatalogOptions
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.service.OptionsBackend
import com.posthog.hoglake.service.OptionsService
import com.posthog.hoglake.service.OptionsStorage
import com.posthog.hoglake.service.PatchField

/**
 * Thin SQLite persistence adapter for [OptionsService]: reads and patches retention
 * and consumer-floor columns on the tenant's `meta` row in one serial transaction.
 */
internal class HogliteOptionsStorage(
    private val store: HogliteCatalogStore,
) : OptionsStorage {
    override fun get(catalog: String): CatalogOptions =
        store.catalogOperation(catalog) {
            val m = store.meta(catalog)
            CatalogOptions(
                snapshotRetentionSeconds = m.retentionSeconds,
                consumerFloor = m.consumerFloor,
                earliestSnapshotId = m.earliestSnapshotId,
            )
        }

    override fun patch(
        catalog: String,
        snapshotRetentionSeconds: PatchField<Long>,
        consumerFloor: Boolean?,
        validateNarrowing: () -> Unit,
    ): CatalogOptions =
        store.catalogOperation(catalog) {
            val current = store.meta(catalog)
            val tx = HogliteTx()
            if (snapshotRetentionSeconds is PatchField.Set && snapshotRetentionSeconds.value != null) {
                val invalidMetadata =
                    try {
                        validateNarrowing()
                        null
                    } catch (e: HoglakeException.Validation) {
                        e
                    }
                if (invalidMetadata != null) {
                    // The serial transaction decides whether this write needs attribution.
                    tx.expectZero(
                        "SELECT COUNT(*) FROM meta WHERE id = 1 AND " +
                            "(snapshot_retention_seconds IS NULL OR snapshot_retention_seconds > ?)",
                        snapshotRetentionSeconds.value,
                    ) { invalidMetadata }
                }
            }
            if (snapshotRetentionSeconds is PatchField.Set) {
                tx.add(
                    "UPDATE meta SET snapshot_retention_seconds = ? WHERE id = 1",
                    snapshotRetentionSeconds.value,
                )
            }
            if (consumerFloor != null) {
                tx.add(
                    "UPDATE meta SET consumer_floor = ? WHERE id = 1",
                    if (consumerFloor) 1L else 0L,
                )
            }
            if (tx.size == 0) {
                CatalogOptions(current.retentionSeconds, current.consumerFloor, current.earliestSnapshotId)
            } else {
                val readback =
                    tx.add(
                        "SELECT snapshot_retention_seconds, consumer_floor, earliest_snapshot_id " +
                            "FROM meta WHERE id = 1",
                    )
                // Not replay-safe (#682): the patch sets values without a guard on the ones it
                // replaces, so a replay after another operator's patch undoes it.
                val row =
                    store.runTx(
                        catalog,
                        HogliteCatalogStore.freshTxid("options-patch"),
                        null,
                        tx,
                        replay = WriteReplay.UNCONDITIONAL,
                    )[readback].firstRow()!!
                CatalogOptions(row[0].asLongOrNull(), row[1].asLong() != 0L, row[2].asLong())
            }
        }
}

internal class HogliteOptions(
    store: HogliteCatalogStore,
) : OptionsBackend by OptionsService(HogliteOptionsStorage(store))
