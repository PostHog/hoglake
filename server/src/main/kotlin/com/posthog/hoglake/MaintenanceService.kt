package com.posthog.hoglake

/** Process roles, including the two samplers which have no maintenance ledger task. */
enum class MaintenanceService(
    internal val interval: (Config) -> Long,
) {
    MAINTENANCE_SUMMARY(Config::maintenanceSummaryIntervalMs),
    HYDRATOR(Config::hydratorIntervalMs),
    EXPIRY(Config::expiryIntervalMs),
    CLEANUP(Config::cleanupIntervalMs),
    COMPACTION(Config::compactionIntervalMs),
    RETIREMENT(Config::retirementIntervalMs),
    REINDEX(Config::reindexIntervalMs),
    METRICS(Config::metricsIntervalMs),
    ;

    internal val loopName = name.lowercase()

    // Mask inherited intervals before Config prices the pool and checks loop-specific bounds.
    internal fun configuredInterval(
        selected: MaintenanceService?,
        defaultMs: Long,
    ): Long {
        if (selected != null && selected != this) return 0
        val key = "HOGLAKE_${name}_INTERVAL_MS"
        val raw = System.getenv(key)?.takeIf { it.isNotBlank() } ?: return defaultMs
        return raw.toLongOrNull() ?: throw IllegalArgumentException("$key must be an integer, got '$raw'")
    }

    companion object {
        internal fun parse(raw: String?): MaintenanceService? {
            if (raw == null) return null
            return entries.singleOrNull { it.loopName == raw }
                ?: throw IllegalArgumentException(
                    "HOGLAKE_MAINTENANCE_SERVICE must be one of ${entries.map { it.loopName }}, got '$raw'",
                )
        }
    }
}
