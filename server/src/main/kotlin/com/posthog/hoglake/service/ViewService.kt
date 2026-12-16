package com.posthog.hoglake.service

import com.posthog.hoglake.db.PostgresMetadataDb
import org.jdbi.v3.core.Jdbi

/**
 * PostgreSQL view DDL + reads, delegating directly to the shared
 * [MetadataDbViewBackend] over [PostgresMetadataDb].
 */
class ViewService private constructor(
    private val backend: MetadataDbViewBackend,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this service stages the
     * refusal of a name that collides with a live sibling after ASCII
     * case folding. See [CollidingNames].
     */
    internal val collidingNames: CollidingNames,
) : ViewBackend by backend {
    constructor(
        jdbi: Jdbi,
        collidingNames: CollidingNames = CollidingNames(),
    ) : this(MetadataDbViewBackend(PostgresMetadataDb(jdbi), collidingNames), collidingNames)
}
