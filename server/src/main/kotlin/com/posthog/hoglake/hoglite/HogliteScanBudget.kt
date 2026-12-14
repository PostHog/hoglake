package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.HoglakeException

/**
 * The unpaged scan's wire contract is one list: refuse oversized plans,
 * never truncate it. Each refusal names `GET .../scan/pages`, which has
 * none of these caps.
 */
internal class HogliteScanBudget(
    private val maxFiles: Int = HogliteCatalogStore.SCAN_MAX_FILES,
    private val maxBytes: Long = HogliteCatalogStore.SCAN_MAX_BYTES,
    private val maxMetadataBytes: Long = HogliteCatalogStore.SCAN_MAX_METADATA_BYTES,
) {
    private var files = 0
    private var bytes = 0L
    private var metadata = 0L

    fun add(
        rowBytes: Long,
        metadataBytes: Long = 0,
    ) {
        chargeMetadata(metadataBytes)
        files++
        bytes += rowBytes
        if (files > maxFiles) {
            throw HoglakeException.Validation(
                "scan plan exceeds maximum $maxFiles files$PAGED",
            )
        }
        checkBytes()
    }

    /**
     * Charge more bytes to a file already counted: a payload read alone
     * that came back longer than its page measured it, as a concurrent
     * type promotion rewriting `files.stats_json` in place can make it.
     */
    fun grow(
        rowBytes: Long,
        metadataBytes: Long,
    ) {
        chargeMetadata(metadataBytes)
        bytes += rowBytes
        checkBytes()
    }

    private fun chargeMetadata(metadataBytes: Long) {
        metadata += metadataBytes
        if (metadata > maxMetadataBytes) {
            throw HoglakeException.Validation(
                "scan plan requested metadata exceeds maximum $maxMetadataBytes " +
                    "bytes$PAGED",
            )
        }
    }

    private fun checkBytes() {
        if (bytes > maxBytes) {
            throw HoglakeException.Validation(
                "scan plan exceeds maximum $maxBytes bytes$PAGED",
            )
        }
    }

    private companion object {
        const val PAGED = "; GET .../scan/pages plans the table page by page without this cap"
    }
}
