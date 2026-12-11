package com.posthog.hoglake.hoglite

import com.posthog.hoglake.service.NameResolution

/**
 * Name lookups on a Hoglite tenant after ASCII case folding
 * (docs/identifier-case.md, "Hoglite"): the SQL each store statement uses
 * to read the fold-equal candidates of a requested name, in the order
 * [com.posthog.hoglake.service.NameResolution] requires.
 *
 * The fold is `COLLATE NOCASE` on the comparison, which SQLite defines as
 * folding the 26 ASCII capitals and nothing else — [com.posthog.hoglake.service.Identifiers.fold].
 * Never `lower()`: SQLite's ICU extension replaces it with a Unicode fold.
 *
 * Every candidate read is ordered exact spelling first (`name = ?`, the
 * column's BINARY collation), then by the name's bytes (`name`, BINARY),
 * and limited to [com.posthog.hoglake.service.NameResolution.CANDIDATE_LIMIT]:
 * the order the PostgreSQL store reads with `name COLLATE "C"`, so both
 * stores read the same two of three and word an ambiguity alike.
 *
 * The `..._FIRST` subselects are the same read with `LIMIT 1`. A batch
 * that needs the resolved row in another statement of the same read
 * transaction uses them: whenever resolution succeeds (one candidate, or
 * an exact one among several) the first candidate IS the resolved row,
 * and when it fails (ambiguous) the caller throws before reading the
 * statement that used the subselect.
 *
 * A table is resolved against `tables`' denormalized head name, keyed on
 * the namespace's STORED name, never on a folded one: the scan without
 * the index is then bounded by one namespace's live tables (the design's
 * measurement), and with [HogliteSchema]'s `tables_live_name_nocase` it is
 * one index search. Every statement repeats `dropped_snapshot IS NULL`,
 * the indexes' WHERE, so SQLite can use them.
 */
internal object HogliteNames {
    private const val ORDER = "ORDER BY name = ? DESC, name"

    /** Namespace columns, as [HogliteCatalogStore] reads them: id, name, contained_field, contained_value. */
    private const val NS_COLUMNS = "id, name, contained_field, contained_value"

    /** The live namespaces fold-equal to a name. Args: [nameArgs]. */
    const val LIVE_NAMESPACE_CANDIDATES =
        "SELECT $NS_COLUMNS FROM namespaces WHERE name = ? COLLATE NOCASE AND dropped_snapshot IS NULL " +
            "$ORDER LIMIT ${NameResolution.CANDIDATE_LIMIT}"

    /** The resolved live namespace's id, as a scalar subselect. Args: [nameArgs]. */
    const val LIVE_NAMESPACE_ID_FIRST =
        "(SELECT id FROM namespaces WHERE name = ? COLLATE NOCASE AND dropped_snapshot IS NULL $ORDER LIMIT 1)"

    /** The resolved live namespace's stored name, as a scalar subselect. Args: [nameArgs]. */
    const val LIVE_NAMESPACE_NAME_FIRST =
        "(SELECT name FROM namespaces WHERE name = ? COLLATE NOCASE AND dropped_snapshot IS NULL $ORDER LIMIT 1)"

    /** The namespaces alive at a snapshot fold-equal to a name. Args: name, at, at, name. */
    const val NAMESPACE_AT_CANDIDATES =
        "SELECT $NS_COLUMNS FROM namespaces WHERE name = ? COLLATE NOCASE AND created_snapshot <= ? " +
            "AND (dropped_snapshot IS NULL OR dropped_snapshot > ?) $ORDER LIMIT ${NameResolution.CANDIDATE_LIMIT}"

    /**
     * The resolved live table's id, as a scalar subselect. Args:
     * [tableArgs] (the namespace's requested spelling twice, the table's
     * twice).
     */
    const val LIVE_TABLE_ID_FIRST =
        "(SELECT id FROM tables WHERE namespace = $LIVE_NAMESPACE_NAME_FIRST " +
            "AND name = ? COLLATE NOCASE AND dropped_snapshot IS NULL $ORDER LIMIT 1)"

    /** A namespace name's arguments to the statements above: compared, then ordered. */
    fun nameArgs(name: String): List<Any?> = listOf(name, name)

    /** A (namespace, table) pair's arguments, both as requested. */
    fun tableArgs(
        namespace: String,
        table: String,
    ): List<Any?> = listOf(namespace, namespace, table, table)

    // ---- the colliding-name checks ----
    //
    // One statement per sibling set, used two ways (HogliteCatalogStore's
    // KDoc on collisions): as an in-transaction guard that must count 0
    // when HOGLAKE_REFUSE_COLLIDING_NAMES is on, and as an unguarded read
    // in the same transaction when it is off, whose rows are counted after
    // the commit. Either way the answer is the state the write committed
    // against, because hoglite serializes a tenant's transactions.
    //
    // The *_FOLD_COLLISION fragments do not exclude the exact spelling:
    // every caller puts the exact-duplicate guard EARLIER in the same
    // transaction, which aborts it first, so a row these find is another
    // spelling. Keep that order; an exact duplicate must not be counted.
    // A table and a view are one scope, so the other kind's fragment
    // answers for that kind in ANY spelling, the same one included.

    /** Live namespaces fold-equal to a name. Args: name. */
    const val NAMESPACE_FOLD_COLLISION =
        "FROM namespaces WHERE name = ? COLLATE NOCASE AND dropped_snapshot IS NULL"

    /**
     * Live tables of a namespace (by STORED name) fold-equal to a name,
     * other than the table with id `?` (the table being renamed; -1 for a
     * create). Args: namespace, name, id.
     */
    const val TABLE_FOLD_COLLISION =
        "FROM tables WHERE namespace = ? AND name = ? COLLATE NOCASE " +
            "AND dropped_snapshot IS NULL AND id <> ?"

    /**
     * Live views of a namespace (by STORED name) fold-equal to a name,
     * other than the view with id `?` (the view being renamed or replaced;
     * -1 for a create). Args: namespace, name, id.
     */
    const val VIEW_FOLD_COLLISION =
        "FROM views WHERE namespace = ? AND name = ? COLLATE NOCASE " +
            "AND dropped_snapshot IS NULL AND id <> ?"
}
