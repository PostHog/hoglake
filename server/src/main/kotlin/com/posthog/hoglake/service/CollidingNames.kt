package com.posthog.hoglake.service

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.observability.Metrics
import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

/**
 * The staged refusal of a name that collides with a live sibling after
 * ASCII case folding (HOGLAKE_REFUSE_COLLIDING_NAMES; the rule is
 * docs/identifier-case.md, "Uniqueness").
 *
 * Every place that finds such a collision, on either backend, reports it
 * through [Site.found] and does nothing else about it. That call always
 * counts the request in `hoglake_colliding_names_total{catalog,kind}`.
 * With [refuse] on it throws the caller's refusal; with it off the
 * request goes ahead, and a WARN that quotes the refusal is logged once
 * per kind and resolved parent per pod. One class decides, so PostgreSQL
 * and Hoglite cannot stage the rule differently, and the flag is one
 * constructor argument on each service and store that creates names.
 *
 * NOT for an exact duplicate (`events` beside `events`): those were
 * refused before the fold existed and are refused whatever the flag says.
 * This is only for what the fold adds, [Kind] by [Kind].
 *
 * It does not decide resolution either. A lookup resolves by fold
 * whatever [refuse] is ([NameResolution]).
 */
class CollidingNames(val refuse: Boolean = true) {
    /** What collided: the `kind` label, and so who has to act on it. */
    enum class Kind(val wire: String) {
        /** A namespace fold-equal to another live namespace of the catalog. */
        NAMESPACE("namespace"),

        /** A table fold-equal to another live table of the namespace. */
        TABLE("table"),

        /** A view fold-equal to another live view of the namespace. */
        VIEW("view"),

        /** A table and a live view of one namespace with fold-equal names, the same spelling included. */
        TABLE_VIEW("table_view"),

        /** A column fold-equal to a sibling: in a definition, or against the table's live columns. */
        COLUMN("column"),

        /** A column name that starts with the reserved `_hog` prefix in another case. */
        RESERVED_COLUMN("reserved_column"),
    }

    /**
     * Where one request's collisions are reported. [catalog] is the
     * catalog's own name, which is lowercase by its pattern. [parentId] is
     * the RESOLVED id of what the name sits in: null for a namespace (its
     * parent is the catalog), the namespace's id for a table or a view,
     * and for a column the table's id, or the namespace's id while the
     * table is still being created.
     *
     * [parent] says which id space [parentId] is in. Its default is right
     * for every site but a column on an existing table, which passes
     * [Parent.TABLE]: table and namespace ids overlap.
     *
     * The WARN dedupes on those and on nothing a caller supplies: a key
     * holding a requested name lets one client fill [MAX_WARNED] and
     * silence the line for everyone else (AGENTS.md, invariant 12).
     */
    fun at(
        catalog: String,
        parentId: Long?,
        parent: Parent = if (parentId == null) Parent.CATALOG else Parent.NAMESPACE,
    ): Site = Site(this, catalog, parentId, parent)

    /** What a [Site]'s parent id identifies, so the WARN's key does not mix id spaces. */
    enum class Parent(val key: String) {
        CATALOG("catalog"),
        NAMESPACE("namespace"),
        TABLE("table"),
    }

    class Site internal constructor(
        private val policy: CollidingNames,
        private val catalog: String,
        private val parentId: Long?,
        private val parent: Parent,
    ) {
        /**
         * Report one collision of [kind]. [refusal] builds the exception
         * the request gets once the flag is on: 409 `AlreadyExists` for a
         * namespace, table or view, 422 `Validation` for a column. It is
         * thrown when [CollidingNames.refuse] is set; otherwise the
         * request is counted, warned about once, and this returns.
         */
        fun found(
            kind: Kind,
            refusal: () -> HoglakeException,
        ) {
            Metrics.collidingName(catalog, kind.wire)
            val error = refusal()
            if (policy.refuse) throw error
            warnOnce("$catalog/${kind.wire}/${parent.key}:${parentId ?: "-"}") {
                "colliding ${kind.wire} name accepted in catalog '$catalog': ${error.message}. " +
                    "This request is refused once HOGLAKE_REFUSE_COLLIDING_NAMES is on"
            }
        }
    }

    companion object {
        /**
         * The flag off: count and warn, never refuse. What
         * `HOGLAKE_REFUSE_COLLIDING_NAMES=false` builds, and what a test
         * that needs an accepted collision passes explicitly; every
         * constructor that takes a policy defaults to refusing.
         */
        val ACCEPT = CollidingNames(refuse = false)

        /**
         * Cap on the WARN's dedupe set. Its keys are ids, not names, so a
         * client cannot fill it by inventing spellings; the cap is for a
         * fleet with very many parents.
         */
        internal const val MAX_WARNED: Int = 512

        // ---- the refusals, worded once -------------------------------
        //
        // Both backends throw these, so a caller reads the same body from
        // either. Every name is the STORED spelling of what already holds
        // the name, never the request's: that is what tells a caller who
        // asked for `events` that `Events` is in the way. The text is
        // what an exact duplicate has always answered.

        /** 409: the live namespace [stored] holds the name. */
        fun namespaceExists(stored: String): HoglakeException =
            HoglakeException.AlreadyExists("namespace '$stored' already exists")

        /** 409: the live table [stored] of [namespace] holds the name, whether a table or a view asked for it. */
        fun tableExists(
            stored: String,
            namespace: String,
        ): HoglakeException = HoglakeException.AlreadyExists("table '$stored' already exists in namespace '$namespace'")

        /** 409: the live view [stored] of [namespace] holds the name, whether a view or a table asked for it. */
        fun viewExists(
            stored: String,
            namespace: String,
        ): HoglakeException = HoglakeException.AlreadyExists("view '$stored' already exists in namespace '$namespace'")

        /**
         * 422: the live column [stored] holds the name among its siblings.
         * [where] places a struct field as the alter path does today
         * (` of struct 'Payload'`, the parent in its STORED spelling) and
         * is empty at top level.
         */
        fun columnExists(
            stored: String,
            where: String = "",
        ): HoglakeException = HoglakeException.Validation("column '$stored'$where already exists")

        private val log = KotlinLogging.logger {}

        // Process-wide, not per instance: the services build each other
        // freely (CatalogService makes an AlterService per call), and
        // "once per pod" has to survive that.
        private val warned = ConcurrentHashMap.newKeySet<String>()
        private val warnedCapped = AtomicBoolean(false)

        private fun warnOnce(
            key: String,
            message: () -> String,
        ) {
            if (warned.size >= MAX_WARNED) {
                if (warnedCapped.compareAndSet(false, true)) {
                    log.warn {
                        "colliding names: no further per-parent warnings after $MAX_WARNED distinct parents; " +
                            "hoglake_colliding_names_total keeps counting"
                    }
                }
                return
            }
            if (warned.add(key)) log.warn(message)
        }
    }
}
