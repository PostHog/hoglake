package com.posthog.hoglake.service

import com.posthog.hoglake.model.HoglakeException

/**
 * Identifier policy for namespace, table, view, and column names
 * (decision 2026-09-05, after two reviews flagged that everything but
 * catalog names accepted slashes, markup, and 10KB blobs verbatim):
 * `^[A-Za-z_][A-Za-z0-9_-]{0,127}$`, enforced here (Validation -> 422)
 * and by CHECK constraints on hog_namespace.name, hog_table_version.name,
 * hog_view.name, and hog_column.name (V1__init.sql / schema.sql).
 *
 * Catalog names keep their own stricter CHECK (lowercase, 63 chars);
 * author/message/view SQL stay free-text by design.
 */
object Identifiers {
    const val PATTERN = "^[A-Za-z_][A-Za-z0-9_-]{0,127}$"

    /**
     * The catalog-name rule: the `hog_catalog_name_check` CHECK since V13
     * (numeric-leading names, for UUIDs). Postgres enforces it in the
     * database; a store without that CHECK enforces it with this pattern.
     */
    const val CATALOG_NAME_PATTERN = "^[a-z0-9][a-z0-9_-]{0,62}$"

    /**
     * The prefix hoglake reserves for its own columns.
     *
     * Compaction outputs carry `_hog_row_id`, a physical column that is
     * not a catalog column and binds by a reserved field id. A user
     * column of that name collides with it head-on: the rewriter builds
     * an output schema holding the name twice, and parquet-java throws
     * an untyped decoding error from deep inside the writer instead of
     * the server refusing the DDL that made it possible. The whole `_hog`
     * prefix is reserved rather than the one name, so the next physical
     * column hoglake needs does not repeat this.
     *
     * Enforced at EVERY nesting level: a struct field named `_hog_row_id`
     * is only harmless by accident today, and "harmless today" is how the
     * top-level one got in.
     */
    const val RESERVED_COLUMN_PREFIX = "_hog"

    private val regex = Regex(PATTERN)

    /**
     * [name] with ASCII `A`-`Z` lowered and nothing else changed: the fold
     * every identifier comparison uses (docs/identifier-case.md, "The
     * fold"). Namespace, table, view and column names are compared after
     * folding and stored as written.
     *
     * NOT `lowercase()`: Kotlin's maps the Kelvin sign (U+212A) to `k` and
     * `ſ` (U+017F) to `s`, so a request for either would resolve to an
     * ASCII name. Defined on any string, because a lookup folds a name
     * before anything has validated it; on a name [PATTERN] admits it
     * agrees with PostgreSQL's `lower(name COLLATE "C")`, SQLite's
     * `NOCASE` and Java's `toLowerCase(ENGLISH)`, which is what lets the
     * two stores and the engines in front of them resolve one name to one
     * object. `pyhoglake/tests/vectors/identifier_case_vectors.json` holds
     * every implementation to the same answers.
     *
     * `VariantShredding` folds with the JDK's `lowercase()` on purpose and
     * does not use this: it compares JSON keys, which may be any Unicode,
     * as the engine's Parquet reader does.
     */
    fun fold(name: String): String {
        var i = 0
        while (i < name.length && name[i] !in 'A'..'Z') i++
        // Most names are already lowercase; they come back as the same instance.
        if (i == name.length) return name
        return buildString(name.length) {
            append(name, 0, i)
            for (j in i until name.length) {
                val c = name[j]
                append(if (c in 'A'..'Z') c + ('a' - 'A') else c)
            }
        }
    }

    /** Whether [a] and [b] are the same name after [fold]: equal apart from the case of ASCII letters. */
    fun foldEquals(
        a: String,
        b: String,
    ): Boolean {
        if (a.length != b.length) return false
        for (i in a.indices) {
            val x = a[i]
            val y = b[i]
            if (x == y) continue
            val fx = if (x in 'A'..'Z') x + ('a' - 'A') else x
            val fy = if (y in 'A'..'Z') y + ('a' - 'A') else y
            if (fx != fy) return false
        }
        return true
    }

    /**
     * An UNVALIDATED caller fragment, capped for an error message.
     *
     * THE one place this is defined, because it is needed wherever a
     * message is built BEFORE [validate] has run — and those are exactly
     * the places that forget. A duplicate-name refusal, an
     * already-exists refusal, a synthetic child's name and a decimal
     * parameter all quote something the identifier policy has not vetted,
     * so "names are bounded by the pattern" is not yet true when the
     * message is assembled. Measured: two top-level columns named
     * `"z" * 5000` produced a 5,026-character 422 body, and a list whose
     * element was named the same produced 5,085.
     *
     * 64, matching [validate]'s own truncation — the two do the same job
     * and an operator should not get a different amount of their input
     * back depending on which refusal they hit. An earlier 40/37 split
     * was also applied to values that are NOT unvalidated (paths built
     * from stored catalog names, names already resolved against the live
     * schema), where it removed the half of a legitimately deep path the
     * operator actually needed. Apply this only to input the identifier
     * policy has not yet seen.
     */
    fun cap(value: Any?): String {
        val text = value.toString()
        return if (text.length > 64) text.take(61) + "..." else text
    }

    /** Validate [name] as a [kind] identifier; violation -> Validation (422). */
    fun validate(
        kind: String,
        name: String,
    ) {
        if (!regex.matches(name)) {
            // Hostile names can be huge; keep the error line bounded.
            val shown = if (name.length > 64) name.take(61) + "..." else name
            throw HoglakeException.Validation(
                "invalid $kind name '$shown' (must match $PATTERN)",
            )
        }
    }

    /**
     * Validate a COLUMN name at any nesting level: the identifier policy
     * plus the [RESERVED_COLUMN_PREFIX] refusal. [qualified] is the
     * dotted path for the message (the bare name for a top-level
     * column), so a rejected struct field says where it is.
     *
     * The prefix is reserved IN ANY CASE: an engine that lowercases
     * footer names reads `_HOG_ROW_ID` as compaction's `_hog_row_id`. The
     * exact prefix is refused outright, as it always was. Another case of
     * it is a new refusal on a path deployed writers use, so it is staged
     * through [colliding] ([CollidingNames]); with no site it is accepted,
     * as before the fold.
     */
    fun validateColumn(
        name: String,
        qualified: String = name,
        colliding: CollidingNames.Site? = null,
    ) {
        validate("column", name)
        if (name.startsWith(RESERVED_COLUMN_PREFIX)) throw reservedPrefix(qualified)
        if (colliding != null && fold(name).startsWith(RESERVED_COLUMN_PREFIX)) {
            colliding.found(CollidingNames.Kind.RESERVED_COLUMN) { reservedPrefix(qualified) }
        }
    }

    private fun reservedPrefix(qualified: String) =
        HoglakeException.Validation(
            "column name '$qualified' uses the reserved prefix " +
                "'$RESERVED_COLUMN_PREFIX': names starting with it belong to hoglake's own " +
                "physical columns (compaction's _hog_row_id)",
        )
}
