package com.posthog.hoglake

import com.posthog.hoglake.compaction.CompactionService

/** Process roles, including the two samplers which have no maintenance ledger task. */
enum class MaintenanceService(
    internal val interval: (Config) -> Long,
    internal val bind: App.() -> () -> Unit,
) {
    MAINTENANCE_SUMMARY(Config::maintenanceSummaryIntervalMs, {
        val sampler = maintenanceSummarySampler
        { sampler.tick(cfg.maintenanceSummaryBatch) }
    }),
    HYDRATOR(Config::hydratorIntervalMs, {
        val service = hydrator
        { service.runOnce() }
    }),
    EXPIRY(Config::expiryIntervalMs, {
        val service = expiryService
        { service.runOnceAllCatalogs(cfg.expiryBatchSize) }
    }),
    CLEANUP(Config::cleanupIntervalMs, {
        val service = cleanupService
        { service.runOnceAllCatalogs(cfg.cleanupBatchSize) }
    }),
    COMPACTION(Config::compactionIntervalMs, {
        val service = compactionService
        { service.runOnceAllCatalogs() }
    }) {
        // Use the same pod identity that spreads the planners' bucket cursors.
        override fun jitter(app: App) =
            BackgroundLoops.Jitter(
                BackgroundLoops.COMPACTION_JITTER_FRACTION,
                CompactionService.identitySeed(app.plannerIdentity),
            )
    },
    RETIREMENT(Config::retirementIntervalMs, {
        val service = retirementService
        { service.runOnceAllCatalogs() }
    }),
    REINDEX(Config::reindexIntervalMs, {
        val service = reindexService
        {
            try {
                service.pollOnce()
            } finally {
                // Combined servers refresh on the metrics tick. A dedicated worker has no such tick.
                if (cfg.maintenanceService != null) service.refreshGauge()
            }
        }
    }),
    METRICS(Config::metricsIntervalMs, {
        if (cfg.maintenanceService == null) this::metricsTick else catalogMetrics::sampleOnce
    }),
    ;

    internal val loopName = name.lowercase()

    internal open fun jitter(app: App): BackgroundLoops.Jitter? = null

    internal fun register(
        app: App,
        loops: BackgroundLoops,
    ) {
        val ms = interval(app.cfg)
        if (ms <= 0) return
        // In lazy PostgreSQL mode the initialization callback holds the runtime monitor.
        // Resolve services on the coroutine, never inside that callback.
        val tick by lazy { app.dedicatedTick ?: bind(app) }
        loops.register(loopName, ms, jitter(app)) { tick() }
    }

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
