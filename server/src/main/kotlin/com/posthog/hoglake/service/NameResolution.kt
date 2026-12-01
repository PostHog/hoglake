package com.posthog.hoglake.service

import com.posthog.hoglake.model.HoglakeException

/**
 * The one rule every lookup by name runs, on both backends, at head or at
 * a snapshot (docs/identifier-case.md, "Resolution"):
 *
 *  1. read the visible siblings fold-equal to the requested name, the one
 *     spelled exactly as requested first, and stop after
 *     [CANDIDATE_LIMIT];
 *  2. none: not found;
 *  3. one: that is the object, whatever its spelling;
 *  4. several, one of them spelled exactly as requested: that one;
 *  5. several, none exact: [HoglakeException.AmbiguousName].
 *
 * Steps 4 and 5 are reachable only through siblings that were fold-equal
 * before uniqueness was enforced. Step 4 keeps such a pair addressable by
 * a client that spells names exactly; step 5 is all an engine that
 * lowercases every name can be told.
 *
 * The store does step 1, because only it can read: a statement whose
 * predicate is the fold ([Identifiers.fold]: `lower(name COLLATE "C")` on
 * PostgreSQL, `COLLATE NOCASE` on Hoglite), ordered exact spelling first
 * and limited to [CANDIDATE_LIMIT]. The ORDER matters as much as the
 * limit: among three fold-equal siblings an unordered `LIMIT 2` can leave
 * the exact one unread, and step 5 would then refuse a name that step 4
 * resolves. After the exact one the order is the name's bytes
 * (`name COLLATE "C"` on PostgreSQL, SQLite's default `BINARY`), so the
 * two stores read the SAME two of three and word the refusal alike. This
 * object does steps 2 to 5, so the two stores cannot come to different
 * answers from the same rows.
 */
object NameResolution {
    /** How many fold-equal siblings a lookup reads: enough to tell one from several. */
    const val CANDIDATE_LIMIT = 2

    /**
     * Steps 2 to 5 over [candidates], the rows a store's folded lookup of
     * [requested] returned. Null is "not found"; the caller throws its
     * own `NotFound`, worded as it is today.
     *
     * [kind] and [where] word the ambiguity refusal: `table` and
     * ` in namespace 'ns'`, with [where] built from STORED names, never
     * from the request. [name] reads a row's stored spelling.
     *
     * A candidate that is not fold-equal to [requested] is a store bug,
     * not a caller's mistake: the store's predicate has drifted from
     * [Identifiers.fold], and resolving to that row would hand the caller
     * an object it did not name. It fails as an internal error.
     */
    fun <T : Any> resolve(
        kind: String,
        requested: String,
        candidates: List<T>,
        where: String = "",
        name: (T) -> String,
    ): T? {
        for (candidate in candidates) {
            check(Identifiers.foldEquals(name(candidate), requested)) {
                "$kind lookup returned a candidate that is not fold-equal to the requested name"
            }
        }
        if (candidates.isEmpty()) return null
        candidates.firstOrNull { name(it) == requested }?.let { return it }
        if (candidates.size == 1) return candidates.single()
        // Sorted, so the refusal reads the same whatever order the store
        // returned the pair in.
        val named = candidates.map(name).sorted().take(CANDIDATE_LIMIT)
        throw HoglakeException.AmbiguousName(kind, requested, named, where)
    }

    /** [resolve]'s `where` for a table or a view: the STORED name of its namespace. */
    fun inNamespace(namespace: String): String = " in namespace '$namespace'"

    /** [resolve]'s `where` for a column: the STORED names of its table. */
    fun inTable(
        namespace: String,
        table: String,
    ): String = " in table '$namespace.$table'"

    /**
     * The whole rule over siblings already in memory: a table's live
     * columns, a struct's fields. Filters [siblings] to the fold-equal
     * ones and resolves among them.
     */
    fun <T : Any> among(
        kind: String,
        requested: String,
        siblings: Iterable<T>,
        where: String = "",
        name: (T) -> String,
    ): T? = resolve(kind, requested, siblings.filter { Identifiers.foldEquals(name(it), requested) }, where, name)
}
