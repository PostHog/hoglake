package com.posthog.hoglake.commit

import com.posthog.hoglake.model.HoglakeException
import java.time.Instant

/**
 * Validation and carry-forward rules for `hog_delete_file.purge_by`.
 *
 * When a deletion vector supersedes an existing live deletion vector on the
 * same data file, the replacement keeps the earliest non-null deadline so an
 * existing `purge_by` is never cleared or pushed back.
 */
internal object DeleteFilePurgeBy {
    /**
     * Bounded to 4-digit UTC years (`0001`..`9999`) so fixed-width 24-byte
     * ISO-8601 strings on SQLite compare identically to PostgreSQL
     * `timestamptz` and out-of-range instants fail cleanly with 422.
     */
    val MIN: Instant = Instant.parse("0001-01-01T00:00:00Z")
    val MAX: Instant = Instant.parse("9999-12-31T23:59:59.999Z")

    fun validate(
        purgeBy: Instant?,
        dataFileId: Long,
        qualified: String,
    ) {
        if (purgeBy == null) return
        if (purgeBy.isBefore(MIN) || purgeBy.isAfter(MAX)) {
            throw HoglakeException.Validation(
                "purge_by $purgeBy for data_file_id $dataFileId in $qualified " +
                    "must be between $MIN and $MAX",
            )
        }
    }

    /**
     * Effective `purge_by` when a new deletion vector ([incoming]) supersedes
     * an existing live deletion vector ([existing]):
     *  - `null` + `null` -> `null`
     *  - `null` + `T2` -> `T2`
     *  - `T1` + `null` -> `T1` (never clear an existing deadline)
     *  - `T1` + `T2` -> `min(T1, T2)` (earliest deadline wins)
     */
    fun effective(
        existing: Instant?,
        incoming: Instant?,
    ): Instant? =
        when {
            existing == null -> incoming
            incoming == null -> existing
            existing.isBefore(incoming) -> existing
            else -> incoming
        }
}
