package com.posthog.hoglake.hoglite

/** Maps a Hoglake catalog name to its backing Hoglite tenant identifier. */
fun interface HogliteTenantResolver {
    fun tenantFor(catalog: String): String
}
