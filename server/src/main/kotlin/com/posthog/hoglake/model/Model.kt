package com.posthog.hoglake.model

import com.fasterxml.jackson.annotation.JsonInclude
import java.time.Instant
import java.util.UUID

/**
 * Domain model. These are the shapes the persistence layer returns and
 * the API layer serializes; they mirror the OpenAPI schemas
 * (src/main/resources/openapi/hoglake.yaml) and the tables in
 * db/migration/V1__init.sql.
 *
 * [ColType] below is the closed column-type vocabulary. Every member has
 * a defined Iceberg facade mapping ([ColType.icebergType],
 * docs/iceberg-federation.md §2) — that is the membership rule, not a
 * nice-to-have: a type whose facade story is undefined may not be used
 * in a hoglake table. Extending the set is a migration (the
 * hog_column.col_type CHECK) plus an §2 table row, never an ad-hoc enum
 * entry. Type names DuckLake has and hoglake permanently refuses live
 * in [ColType.REFUSALS], each with the reason, because "we will never
 * support this, and here is why" is a different answer from "typo".
 *
 * The last three members — [ColType.LIST], [ColType.STRUCT],
 * [ColType.MAP] — are CONTAINERS: they carry no values of their own,
 * they have children ([ColumnDef.children]), and they never carry
 * stats bounds. [ColType.isNested] is the one predicate every surface
 * asks; see docs/iceberg-federation.md §2.8.
 *
 * Member ORDER is load-bearing twice over: the migration CHECK and the
 * OpenAPI enum must list the same names in the same order
 * (`ScalarTypeParityTest`), and the fuzz seed corpus encodes
 * `ColType.ordinal` as its first byte — which is why new members are
 * APPENDED, never inserted (phase 1 inserted, and re-pointed every
 * committed seed at a different type).
 */
enum class ColType {
    BOOLEAN,
    INT8,
    INT16,
    INT,
    LONG,
    UINT8,
    UINT16,
    UINT32,
    UINT64,
    FLOAT,
    DOUBLE,
    DECIMAL,
    DATE,
    TIME,
    TIMESTAMP_S,
    TIMESTAMP_MS,
    TIMESTAMP,
    TIMESTAMP_NS,
    TIMESTAMPTZ,
    STRING,
    JSON,
    UUID_T,
    BINARY,

    /**
     * Iceberg V3 variant. A catalog SCALAR — no children, no
     * [ColumnDef.children] — whose PARQUET storage is nonetheless a
     * group (`metadata`/`value`/`typed_value`). "Scalar" here means one
     * catalog node, not one parquet node, and every surface that walks
     * parquet has to know the difference: see FooterStats' variant arm
     * and the compaction exclusion.
     */
    VARIANT,

    // ---- containers (phase 2) ----
    LIST,
    STRUCT,
    MAP,
    ;

    /** Wire/DB name (lowercase; UUID_T stored as "uuid"). */
    val wire: String get() = if (this == UUID_T) "uuid" else name.lowercase()

    /**
     * True for the three container types. A nested column holds no
     * values, so it gets no parquet leaf, no stats row and no bounds;
     * its scalar descendants are what data and statistics live on.
     */
    val isNested: Boolean get() = this == LIST || this == STRUCT || this == MAP

    /**
     * How many children this type requires, or null when the count is
     * not fixed (struct: one or more). `list` is exactly one (the
     * element); `map` is exactly two (key, value) — the parquet and
     * Iceberg shapes both say so, and a bare `list`/`map` with the wrong
     * child count is a named 422, never a 500 further down.
     */
    val requiredChildCount: Int?
        get() =
            when (this) {
                LIST -> 1
                MAP -> 2
                else -> null
            }

    companion object {
        /** The DuckLake geometry family — one refusal reason, many names. */
        private val GEOMETRY_TYPES =
            listOf(
                "point",
                "linestring",
                "polygon",
                "multipoint",
                "multilinestring",
                "multipolygon",
                "linestring_z",
                "geometrycollection",
            )

        /** The synthetic child name Iceberg (and parquet) give a list's element. */
        const val LIST_ELEMENT = "element"

        /** The synthetic child names Iceberg (and parquet) give a map's entries. */
        const val MAP_KEY = "key"
        const val MAP_VALUE = "value"

        /**
         * The canonical child names for a container, by ordinal. Struct
         * children keep the user's names, so struct is absent.
         */
        fun syntheticChildNames(type: ColType): List<String>? =
            when (type) {
                LIST -> listOf(LIST_ELEMENT)
                MAP -> listOf(MAP_KEY, MAP_VALUE)
                else -> null
            }

        /**
         * DuckLake type names hoglake refuses PERMANENTLY, mapped to the
         * 422 detail that names the type and the reason. These are not
         * "not yet": each is unmappable to Iceberg, so no facade story
         * exists to write (docs/iceberg-federation.md §2).
         */
        val REFUSALS: Map<String, String> =
            buildMap {
                for (t in listOf("int128", "uint128")) {
                    put(
                        t,
                        "type '$t' needs 39 decimal digits, which exceeds Iceberg's widest exact " +
                            "numeric type decimal(38), and is not supported",
                    )
                }
                for (t in listOf("timetz", "interval")) {
                    put(t, "type '$t' has no Iceberg mapping and is not supported")
                }
                for (t in GEOMETRY_TYPES) {
                    put(
                        t,
                        "type '$t' is a DuckLake geometry type; geometry is out of scope for " +
                            "hoglake and is not supported",
                    )
                }
            }

        /**
         * Strict parse: throws [IllegalArgumentException] on anything
         * outside the vocabulary. The persistence layer's reader (the
         * DB CHECK already narrowed the input) and internal callers use
         * this; request surfaces use [parseWire] so a refused name gets
         * its named reason instead of "unknown type".
         */
        fun fromWire(s: String): ColType {
            // Normalise ONCE, then decide. The previous shape
            // (`if (s == "uuid") UUID_T else valueOf(s.uppercase())`) made
            // uuid the single case-SENSITIVE name — "UUID" missed the
            // literal and fell into valueOf, which has no UUID entry — and
            // simultaneously let the internal spelling "UUID_T" through as
            // a valid wire name, because valueOf accepts it verbatim.
            val name = s.uppercase()
            if (name == "UUID_T") {
                throw IllegalArgumentException("'$s' is the internal enum name, not a wire type name")
            }
            return if (name == "UUID") UUID_T else valueOf(name)
        }

        /**
         * Wire parse for request surfaces. A name in [REFUSALS] fails
         * with that entry's reason; anything else unknown fails with
         * [unknown]'s message. Both are 422 Validation — the difference
         * is whether the caller should fix a typo or stop trying.
         *
         * The refusal lookup lowercases first because [fromWire] is
         * case-insensitive (it uppercases before `valueOf`). Without
         * that, "INT" was accepted while "INT128" fell through to the
         * generic unknown-type message — the one answer the refusals
         * exist to prevent.
         */
        fun parseWire(
            s: String,
            unknown: () -> String,
        ): ColType {
            REFUSALS[s.lowercase()]?.let { throw HoglakeException.Validation(it) }
            return try {
                fromWire(s)
            } catch (_: IllegalArgumentException) {
                throw HoglakeException.Validation(unknown())
            }
        }
    }
}

/**
 * The Iceberg type a [ColType] presents as through the read-only facade
 * (docs/iceberg-federation.md §2). Two invariants ride on this mapping:
 *
 *  1. `hog_file_column_stats.lower_bound`/`upper_bound` hold the Iceberg
 *     single-value serialization of the MAPPED type, so manifest
 *     generation is a mechanical copy. timestamp_s/timestamp_ms bounds
 *     are therefore microseconds, like plain timestamp.
 *  2. A type promotion is legal only when the induced Iceberg schema
 *     evolution is legal — same mapped type, or one of Iceberg's own
 *     widenings (int->long, float->double, decimal precision).
 */
enum class IcebergType {
    BOOLEAN,
    INT,
    LONG,
    FLOAT,
    DOUBLE,
    DECIMAL,
    DATE,
    TIME,
    TIMESTAMP,

    /** Iceberg V3 `timestamp_ns`; its single-value encoding is nanos, not micros. */
    TIMESTAMP_NS,
    TIMESTAMPTZ,
    STRING,
    UUID,
    BINARY,

    /**
     * Iceberg V3 variant. [isScalar] is true for it — it is ONE catalog
     * node with one field id — but it has no single-value encoding
     * either, so nothing ever writes a variant bound. The bounds paths
     * reach it through [ColType.VARIANT]'s own arms, which refuse.
     */
    VARIANT,

    /**
     * The three Iceberg V2 container types. They exist here so
     * [ColType.icebergType] stays TOTAL — every hoglake type names its
     * facade shape — but they carry neither a single-value encoding nor
     * a promotion: [isScalar] is the predicate the bounds and promotion
     * paths ask.
     */
    LIST,
    STRUCT,
    MAP,
    ;

    val wire: String get() = name.lowercase()

    /** False for the three containers, which have no single-value encoding. */
    val isScalar: Boolean get() = this != LIST && this != STRUCT && this != MAP
}

/**
 * The widest parquet INT(w, unsigned) leaf this type can read: the
 * largest w for which the type's own domain contains [0, 2^w), or -1
 * for "none" — either the type is not integral, or it cannot even hold
 * an 8-bit magnitude (int8 tops out at 127).
 *
 * Shared by the hydrator's footer decode and the compaction rewriter
 * ON PURPOSE. They used to disagree: the hydrator refused an
 * unsigned-annotated leaf it could not represent while the rewriter
 * copied it through IDENTITY and re-stamped it with the live column's
 * annotation, so compaction laundered exactly the files the hydrator
 * had rejected. One definition, two callers, no drift.
 *
 * Signed-width narrowing (an INT(16, signed) file under an int8 column)
 * is deliberately NOT covered here: no legal promotion produces it —
 * promotions only ever widen the COLUMN — so it can only come from a
 * writer disagreeing with its own DDL, which is the pre-existing
 * behaviour for int and long too.
 */
val ColType.maxUnsignedParquetWidth: Int
    get() =
        when (this) {
            ColType.UINT64 -> 64
            ColType.UINT32, ColType.LONG, ColType.TIME,
            ColType.TIMESTAMP_S, ColType.TIMESTAMP_MS, ColType.TIMESTAMP,
            ColType.TIMESTAMP_NS, ColType.TIMESTAMPTZ,
            -> 32
            ColType.UINT16, ColType.INT, ColType.DATE -> 16
            ColType.UINT8, ColType.INT16 -> 8
            else -> -1
        }

/** This type's Iceberg facade mapping — see [IcebergType]. */
val ColType.icebergType: IcebergType
    get() =
        when (this) {
            ColType.BOOLEAN -> IcebergType.BOOLEAN
            // int8/int16 and the small unsigned widths all fit int32 exactly.
            ColType.INT8, ColType.INT16, ColType.UINT8, ColType.UINT16, ColType.INT -> IcebergType.INT
            // uint32 needs 33 bits to stay value-preserving, so it maps to long.
            ColType.UINT32, ColType.LONG -> IcebergType.LONG
            // uint64 has no signed 64-bit home: decimal(20,0) is the narrowest
            // Iceberg type that holds [0, 2^64).
            ColType.UINT64 -> IcebergType.DECIMAL
            ColType.FLOAT -> IcebergType.FLOAT
            ColType.DOUBLE -> IcebergType.DOUBLE
            ColType.DECIMAL -> IcebergType.DECIMAL
            ColType.DATE -> IcebergType.DATE
            ColType.TIME -> IcebergType.TIME
            ColType.TIMESTAMP_S, ColType.TIMESTAMP_MS, ColType.TIMESTAMP -> IcebergType.TIMESTAMP
            ColType.TIMESTAMP_NS -> IcebergType.TIMESTAMP_NS
            ColType.TIMESTAMPTZ -> IcebergType.TIMESTAMPTZ
            ColType.STRING, ColType.JSON -> IcebergType.STRING
            ColType.UUID_T -> IcebergType.UUID
            ColType.BINARY -> IcebergType.BINARY
            ColType.VARIANT -> IcebergType.VARIANT
            // Native, one for one: an Iceberg list/struct/map with the
            // SAME field ids on element/key/value (docs/iceberg-federation.md
            // §2.8). No conversion, no synthesized ids — which is what
            // makes the round trip through the facade an identity.
            ColType.LIST -> IcebergType.LIST
            ColType.STRUCT -> IcebergType.STRUCT
            ColType.MAP -> IcebergType.MAP
        }

enum class StatsState {
    PROVIDED,
    PENDING,
    FAILED,
    ;

    val wire: String get() = name.lowercase()

    companion object {
        fun fromWire(s: String) = valueOf(s.uppercase())
    }
}

/** Typed conflict vocabulary — mirrors the CHECK constraint on hog_snapshot_change. */
enum class ChangeKind {
    NAMESPACE_CREATED,
    NAMESPACE_DROPPED,
    TABLE_CREATED,
    TABLE_DROPPED,
    TABLE_ALTERED,
    TABLE_INSERTED_INTO,
    TABLE_DELETED_FROM,
    TABLE_COMPACTED,
    TABLE_REPLACED,
    VIEW_CREATED,
    VIEW_DROPPED,
    ;

    val wire: String get() = name.lowercase()

    companion object {
        fun fromWire(s: String) = valueOf(s.uppercase())

        /**
         * The kinds whose `hog_snapshot_change.object_id` is a TABLE id.
         *
         * `object_id` is one column over three disjoint id spaces
         * (table, namespace, view — the schema comment says so), so any
         * query that reads a change row BY object id must say which
         * space it means or it silently counts a namespace's history
         * against a table that happens to share its id.
         *
         * WRITTEN OUT, not derived. The first version of this was
         * `entries.filter { it.name.startsWith("TABLE_") }` with a test
         * that compared it against the schema's kinds filtered by the
         * SAME prefix rule — so both sides agreed by construction and a
         * hypothetical `TABLE_NAMESPACE_MOVED` (a namespace-scoped kind
         * that happens to start with the word) would have joined this
         * set and passed the test. A membership decision that cannot be
         * wrong cannot be checked either.
         *
         * So: adding a change kind means deciding, HERE, whether its
         * `object_id` is a table id, and `TableSummaryVocabularyTest`
         * reds on any kind in schema.sql that this set has not
         * classified either way — it cannot tell you the right answer,
         * but it can refuse to let the question go unasked.
         */
        val TABLE_SCOPED: Set<ChangeKind> =
            setOf(
                TABLE_CREATED,
                TABLE_DROPPED,
                TABLE_ALTERED,
                TABLE_INSERTED_INTO,
                TABLE_DELETED_FROM,
                TABLE_COMPACTED,
                TABLE_REPLACED,
            )

        /**
         * The kinds whose `object_id` is NOT a table id.
         *
         * Its only purpose is to make [TABLE_SCOPED] a decision about
         * every kind rather than about seven of them: the two sets must
         * partition the vocabulary exactly, which is what the
         * vocabulary test asserts. A new kind that lands in neither
         * reds, and the author has to say which it is.
         */
        val NON_TABLE_SCOPED: Set<ChangeKind> =
            setOf(
                NAMESPACE_CREATED,
                NAMESPACE_DROPPED,
                VIEW_CREATED,
                VIEW_DROPPED,
            )
    }
}

/** Iceberg-semantics partition transforms (docs/iceberg-federation.md §3). */
enum class Transform {
    IDENTITY,
    BUCKET,
    YEAR,
    MONTH,
    DAY,
    HOUR,
    ;

    val wire: String get() = name.lowercase()

    companion object {
        fun fromWire(s: String) = valueOf(s.uppercase())
    }
}

data class PartitionFieldDef(
    val sourceFieldId: Long,
    val transform: Transform,
    /** bucket(n): required for BUCKET, forbidden otherwise. */
    val transformParam: Int? = null,
)

data class PartitionSpec(
    val specId: Long,
    val fields: List<PartitionFieldDef>,
)

/**
 * One partition field with the distinct stored values it takes across a
 * table's live files — the building block of a "filter by partition" UI.
 * [values] are the TRANSFORMED strings the writer stored (a day ordinal,
 * a bucket index, an identity value), capped at [PARTITION_VALUES_CAP]
 * and ordered most-frequent first; [truncated] marks a field whose
 * cardinality exceeded the cap, so the UI renders "too many to list"
 * rather than a misleading partial dropdown.
 */
data class PartitionFieldValues(
    val sourceFieldId: Long,
    val transform: Transform,
    val transformParam: Int?,
    val values: List<String?>,
    val truncated: Boolean,
)

data class PartitionValues(
    val specId: Long,
    val fields: List<PartitionFieldValues>,
) {
    companion object {
        const val PARTITION_VALUES_CAP = 500
    }
}

/** Sort direction for one sort-spec field (hog_sort_field.direction). */
enum class SortDirection {
    ASC,
    DESC,
    ;

    val wire: String get() = name.lowercase()

    companion object {
        fun fromWire(s: String) = valueOf(s.uppercase())
    }
}

/** Null placement for one sort-spec field (hog_sort_field.null_order). */
enum class NullOrder {
    NULLS_FIRST,
    NULLS_LAST,
    ;

    val wire: String get() = name.lowercase()

    companion object {
        fun fromWire(s: String) = valueOf(s.uppercase())
    }
}

data class SortFieldDef(
    val sourceFieldId: Long,
    val direction: SortDirection,
    val nullOrder: NullOrder,
)

/**
 * A table's versioned sort order. ADVISORY for writers (the server
 * never verifies file sortedness); BINDING for compaction rewrites.
 */
data class SortSpec(
    val sortId: Long,
    val fields: List<SortFieldDef>,
    /**
     * The snapshot this spec became live at (`hog_sort_spec.begin_snapshot`).
     * Compaction's trust predicate: an explicit-row-id file whose own
     * `begin_snapshot` is at or after this was written by a compaction
     * under THIS spec, so the sorted rewrite may read it as an
     * already-sorted run instead of spilling it (hoglake#134).
     */
    val beginSnapshot: Long,
)

/**
 * The promotions ALTER permits: exactly the INTERSECTION of two
 * independently-owned sets, neither of which hoglake gets to invent.
 *
 *  1. DuckLake's documented promotion table
 *     (https://ducklake.select/docs/stable/duckdb/usage/schema_evolution
 *     — "Only type promotions are supported. Type promotions must be
 *     lossless"): int8 -> int16/int32/int64; int16 -> int32/int64;
 *     int32 -> int64; uint8 -> uint16/uint32/uint64;
 *     uint16 -> uint32/uint64; uint32 -> uint64; float32 -> float64.
 *  2. Iceberg schema-evolution legality of the induced facade change
 *     ([icebergType]): same mapped type, or int -> long, float ->
 *     double, decimal precision widening.
 *
 * Being an intersection is the point, and it cuts both ways:
 *
 *  - Value-preserving is NOT sufficient. uint8 -> int and
 *    uint16 -> long lose nothing, and timestamp_s -> timestamp_ms ->
 *    timestamp is pure metadata, but DuckLake does not offer any of
 *    them, so neither do we — a hoglake catalog must never accept a
 *    DDL a DuckLake client would reject, or the two disagree about
 *    what the table IS.
 *  - DuckLake-legal is NOT sufficient either. uint8/uint16/uint32 ->
 *    uint64 are all in DuckLake's table, but uint64 maps to
 *    decimal(20,0), and int -> decimal / long -> decimal are not
 *    Iceberg evolutions: the promotion would silently make the lake
 *    unservable through the facade.
 *
 * `ScalarTypeParityTest` rebuilds both sets independently and asserts
 * this map equals their intersection, so a hand-edited entry fails.
 */
private val PROMOTIONS: Map<ColType, Set<ColType>> =
    mapOf(
        // Signed ladder: every step stays int-mapped or widens int -> long.
        ColType.INT8 to setOf(ColType.INT16, ColType.INT, ColType.LONG),
        ColType.INT16 to setOf(ColType.INT, ColType.LONG),
        ColType.INT to setOf(ColType.LONG),
        // Unsigned ladder, which stops at uint32: uint8/uint16 -> uint32
        // is int -> long in Iceberg terms, but anything -> uint64 would
        // be a jump into decimal(20,0).
        ColType.UINT8 to setOf(ColType.UINT16, ColType.UINT32),
        ColType.UINT16 to setOf(ColType.UINT32),
        ColType.FLOAT to setOf(ColType.DOUBLE),
    )

/** Widening promotions the ALTER path permits — see [PROMOTIONS]. */
fun ColType.canPromoteTo(target: ColType): Boolean = PROMOTIONS[this]?.contains(target) == true

/** What a promotion must do to the column's already-stored stats bounds. */
enum class BoundReencode {
    /** The mapped Iceberg type is unchanged, so the stored bytes already are correct. */
    NONE,

    /** 4-byte int bound -> 8-byte long bound, value preserved. */
    INT_TO_LONG,

    /** 4-byte float bound -> 8-byte double bound, value preserved. */
    FLOAT_TO_DOUBLE,
}

/**
 * Which re-encode a promotion forces on `hog_file_column_stats`.
 *
 * Keyed on the MAPPED Iceberg type rather than on the type names,
 * because the bound encoding is the mapped type's (§2.1). That is what
 * makes `uint8 -> uint32` widen (int -> long, 4 bytes to 8) while
 * `uint8 -> uint16` does not (both int), without either being a special
 * case — and it is why a hardcoded `INT -> LONG` pair would silently
 * leave the unsigned ladder's bounds at the wrong width.
 *
 * Extracted from AlterService so it can be tested over every promotion
 * edge without a database.
 */
fun boundReencodeFor(
    from: ColType,
    to: ColType,
): BoundReencode =
    when {
        from.icebergType == to.icebergType -> BoundReencode.NONE
        from.icebergType == IcebergType.INT && to.icebergType == IcebergType.LONG ->
            BoundReencode.INT_TO_LONG
        from.icebergType == IcebergType.FLOAT && to.icebergType == IcebergType.DOUBLE ->
            BoundReencode.FLOAT_TO_DOUBLE
        else -> BoundReencode.NONE
    }

/**
 * The types whose 4-byte bounds some permitted promotion widens to 8
 * ([boundReencodeFor] not NONE). A stats writer that bound one of them
 * before a promote committed re-checks its bounds against the field's
 * current type before its own COMMIT (#729): the hydrator's sweep and
 * compaction's group commit.
 */
val BOUND_WIDENING_TYPES: Set<ColType> =
    PROMOTIONS
        .filter { (from, targets) -> targets.any { boundReencodeFor(from, it) != BoundReencode.NONE } }
        .keys

/**
 * One typed ALTER TABLE operation.
 *
 * Column-addressing ops name their target by a DOTTED PATH of column
 * names — `addr` for a top-level column, `addr.zip` for a field of the
 * struct `addr`. The identifier policy forbids `.` in a name, so the
 * path is unambiguous. Only STRUCT interiors are addressable: a path
 * that steps through a `list` or a `map` is a named 422, because Iceberg
 * has no rename/drop/add for an element, a key or a value.
 */
sealed class AlterOp {
    /**
     * Add a column. [parent] null appends a top-level column; a dotted
     * path names an existing STRUCT to append a field to (new field id,
     * ordinal = max sibling + 1).
     */
    data class AddColumn(val def: ColumnDef, val parent: String? = null) : AlterOp()

    data class DropColumn(val name: String) : AlterOp()

    data class RenameColumn(val from: String, val to: String) : AlterOp()

    data class PromoteColumn(val name: String, val to: ColType) : AlterOp()

    data class RenameTable(val newName: String) : AlterOp()

    data class SetTableComment(val comment: String?) : AlterOp()

    data class SetColumnComment(val name: String, val comment: String?) : AlterOp()

    data class SetProperties(val properties: Map<String, String>) : AlterOp()

    /** Replace the partition spec (empty list = unpartitioned). */
    data class SetPartitionSpec(val fields: List<PartitionFieldDef>) : AlterOp()

    /** Replace the sort order (empty list = unsorted). */
    data class SetSortOrder(val fields: List<SortFieldDef>) : AlterOp()

    /**
     * Turn on the object-prefix layout ([ObjectPrefix]) with the
     * top-level integer column [name] as its field: from this snapshot
     * on, every data file and deletion vector the table registers must
     * live under `<table root><name>=<value>/`. Only on an EMPTY table
     * whose spec has exactly one identity field on [name], and there is
     * no unset: see AlterService.setObjectPrefixField.
     */
    data class SetObjectPrefixField(val name: String) : AlterOp()

    /**
     * Replace the shredded layout the top-level variant column [name]
     * declares in `type_params.shredding` ([shredding] is the JSON
     * declaration as the wire mapper decodes it; null clears it, and the
     * column then carries no `type_params`). The declaration is the
     * target writers and compaction lay the column out in; no file is
     * checked against it or rewritten for it. Validated as a column
     * definition's declaration is (VariantShredding), refused on a
     * column of another type or a nested variant. Re-declaring what the
     * column already declares (compared as JSON values) writes nothing,
     * and a request of only such ops mints no snapshot: see
     * AlterService.setVariantShredding.
     */
    data class SetVariantShredding(val name: String, val shredding: Any?) : AlterOp()
}

data class CatalogInfo(
    val catalogId: Long,
    val name: String,
    val dataPath: String,
    val headSnapshotId: Long,
    val schemaVersion: Long,
    /**
     * snapshot_time of the expiry floor snapshot, captured when the
     * sweep advanced the floor; null until expiry first advances it.
     * The reconciliation anchor: 410s below the floor cite this.
     */
    val earliestSnapshotTime: Instant? = null,
    /**
     * The lifecycle slice starts here (options/expiry/cleanup read it):
     * one hog_catalog row mapping serves every reader — the
     * OptionsService.LifecycleCatalog duplicate that drifted behind this
     * mapper is gone. null = snapshot expiry disabled.
     */
    val snapshotRetentionSeconds: Long? = null,
    /** Expiry never passes the min consumer offset when true. */
    val consumerFloor: Boolean = true,
    val earliestSnapshotId: Long = 0,
    /** False on a backend that cannot store a namespace's org mark; gates the `org-marked-containment-v1` capability. */
    val orgMarkedContainment: Boolean = true,
)

/**
 * What `DELETE /v1/catalogs/{catalog}` answers: the catalog that is gone
 * and the object-store prefix it owned.
 *
 * [dataPath] is the point of the body. The drop deletes METADATA ONLY —
 * nothing under the prefix is touched — and its preconditions make sure
 * every object hoglake still knew about was queued and drained first. So
 * whatever an operator finds under [dataPath] afterwards is either an
 * orphan nothing tracked (an upload that never registered, a prepared
 * table creation that never published) or not hoglake's at all, and the
 * response names the prefix so the listing is one command away rather
 * than a lookup against a catalog row that no longer exists.
 */
data class DroppedCatalog(
    val name: String,
    val dataPath: String,
)

/**
 * Why a catalog drop was refused (409 `catalog_not_empty`, the body's
 * `reason`). One value per precondition, each named for the state that
 * blocks the drop, so a client can branch on what to DO rather than
 * parse the detail.
 *
 * The ORDER IS THE RESOLUTION ORDER and it is load-bearing: the refusal
 * reports the FIRST failing precondition in declaration order as its
 * `reason` (the detail names every failing one). Dropping the namespaces
 * comes first because it is what makes the tables droppable; retirement
 * and expiry then turn the dropped tables' file rows into removal-queue
 * rows; the queue has to drain after that; compaction claims expire on
 * their own. Offsets and uploads are independent of that chain and
 * come last. A client that acts on `reason` and retries therefore walks the chain front to back instead
 * of waiting on a removal queue that the next step will refill.
 *
 * [wire] is the contract; the OpenAPI enum on `ApiError.reason` is read
 * against it by `CatalogDropSpecParityTest`.
 */
enum class CatalogNotEmptyReason(val wire: String) {
    /** A namespace is not dropped. Drop its tables and views, then the namespace. */
    LIVE_NAMESPACES("live_namespaces"),

    /**
     * Live (`end_snapshot IS NULL`) data or delete file rows remain. With
     * no live namespace these belong to dropped tables that
     * `RetirementService` has not reached, which it does only once the
     * expiry floor passes the drop (invariant 11).
     */
    TABLES_PENDING_RETIREMENT("tables_pending_retirement"),

    /**
     * Ended data-file rows remain (with any deletion vectors riding them)
     * — history that expiry's paged purge deletes (and queues for
     * removal) once the floor passes their end snapshot.
     */
    FILES_PENDING_EXPIRY("files_pending_expiry"),

    /** Undrained `hog_file_removal` rows: cleanup has not finished. */
    REMOVALS_PENDING("removals_pending"),

    /**
     * Unexpired `hog_compaction_claim` rows: a compactor may be mid-rewrite.
     * Its staging ticket is not a sufficient fence — cleanup can drain a
     * ticket `absent` while a streaming rewrite still uploads, and the
     * compactor re-stages at commit — so without this a drop in that
     * window orphans the output. Expires on its own (one hour at most).
     */
    ACTIVE_COMPACTION_CLAIMS("active_compaction_claims"),

    /** `hog_consumer_offset` rows: a consumer still has a position here. */
    CONSUMER_OFFSETS("consumer_offsets"),

    /** `hog_upload` claims in state `active`: a writer may be mid-PUT. */
    ACTIVE_UPLOADS("active_uploads"),

    /**
     * `hog_upload` tombstones that are not yet SETTLED: abandoned but never
     * offered to cleanup (`last_scheduled_at IS NULL`), or still inside
     * their claim's expiry window (`expires_at > now()`), during which the
     * writer's PUT can still land — after a DELETE that cleanup already
     * made, leaving an object nothing tracks once the catalog is gone.
     * `POST .../uploads/schedule-expired` offers the first kind; the second
     * only needs time (at most the claim's 24 h, less any renewal).
     * Tombstones scheduled once AND past their expiry cascade.
     */
    ABANDONED_UPLOADS_UNSETTLED("abandoned_uploads_unsettled"),
}

data class NamespaceInfo(
    val namespaceId: Long,
    val name: String,
    /** Set when the namespace is contained (V33); null otherwise. */
    val containment: NamespaceContainment? = null,
)

/**
 * A namespace marked contained for `field = value`: its tables register
 * files only under its prefix ([Containment.namespaceRoot]), and no other
 * table registers files there. What a `ten: scoped` caller holding `value`
 * for `field` is given; operator-managed.
 *
 * [org] is the optional org mark: it moves the prefix to
 * `<data_path>/org_id=<org>/<field>=<value>/`. It can be replaced or cleared only
 * while the namespace has never held a table or view and no file sits under its prefix.
 */
data class NamespaceContainment(
    val field: String,
    val value: Long,
    val org: String? = null,
)

/**
 * A requested column shape. Recursive: a container type
 * ([ColType.isNested]) carries its [children], which are themselves
 * [ColumnDef]s, and the server assigns their field ids at create/alter
 * time. Scalars carry `children = null`.
 *
 * Child naming follows Iceberg: a `list`'s single child is `element`, a
 * `map`'s two children are `key` and `value` (and the key is required),
 * while `struct` children keep the user's names. The server NORMALISES
 * nothing silently — a synthetic child sent under a different name is a
 * named 422, because a client that thinks it named the element
 * something else would then read a schema that disagrees with its own
 * DDL.
 */
data class ColumnDef(
    val name: String,
    val type: ColType,
    val typeParams: Map<String, Any?>? = null,
    val nullable: Boolean = true,
    val children: List<ColumnDef>? = null,
    val comment: String? = null,
)

/**
 * A materialized catalog column: the assigned [fieldId], the [ordinal]
 * that orders it AMONG ITS SIBLINGS (top-level columns share the null
 * parent), and, for containers, the materialized [children].
 *
 * [def]`.children` is deliberately NOT populated on a materialized
 * column — [children] is the one source of truth for the subtree, so
 * that "which field id is this child" has exactly one answer.
 */
data class Column(
    val fieldId: Long,
    val ordinal: Int,
    val def: ColumnDef,
    val children: List<Column> = emptyList(),
) {
    /** This node and every descendant, parents before children (depth-first). */
    fun selfAndDescendants(): List<Column> = buildList { collectInto(this) }

    private fun collectInto(out: MutableList<Column>) {
        out.add(this)
        for (c in children) c.collectInto(out)
    }
}

/**
 * Every node of a column FOREST, parents before children.
 *
 * The one thing callers reach for when "the table's columns" has to mean
 * every field id rather than every top-level column — which is what
 * hog_file_column_stats is keyed on, since bounds are per LEAF.
 */
fun List<Column>.allNodes(): List<Column> = flatMap { it.selfAndDescendants() }

/**
 * Depth of the deepest node in [defs], counting a top-level column as
 * depth 1, stopping at [cap]. Used by the create/alter depth cap.
 *
 * ITERATIVE, level by level, and that is the whole point: this function
 * is the depth CHECK, so it is the one place that must survive input the
 * check exists to refuse. The recursive version overflowed the stack at
 * roughly twenty thousand levels — a StackOverflowError out of the
 * validator, before the named 422 the caller was owed, from the code
 * whose documented job was preventing exactly that.
 *
 * [cap] bails early: past it the exact depth stops mattering, since
 * every answer means the same refusal. The return is therefore
 * `min(depth, cap)`, and a caller that needs to know whether it bailed
 * compares against [cap].
 */
fun columnDefDepth(
    defs: List<ColumnDef>,
    cap: Int = Int.MAX_VALUE,
): Int {
    var depth = 0
    var level = defs
    while (level.isNotEmpty() && depth < cap) {
        depth++
        level = level.flatMap { it.children ?: emptyList() }
    }
    return depth
}

/**
 * The maximum nesting depth a hoglake column may have, top-level
 * counting as 1. Eight is not a physical limit — parquet and Iceberg
 * have none — it is a blast-radius limit: every level multiplies the
 * field ids allocated, the parquet definition/repetition levels, and
 * the recursion every surface (DDL, footer stats, the compaction
 * rewriter, the client) performs per row. A request past it is a named
 * 422, refused BEFORE any field id is allocated.
 */
const val MAX_COLUMN_NESTING_DEPTH: Int = 8

/**
 * One row of a namespace's table listing.
 *
 * Deliberately NOT a [TableInfo] with empty columns, which is what the
 * listing used to return: the two answer different questions. A
 * TableInfo is one table read AT a snapshot, columns and specs
 * included; this is the per-table rollup a browser shows in a row, and
 * it carries two numbers a TableInfo has no business holding —
 * [snapshotCount] and [earliestSnapshotId], which are properties of a
 * table's HISTORY rather than of its state at any one snapshot.
 *
 * Every field here is resolved at the catalog's head, in ONE query (see
 * `TableRepo.listLiveSummaries`): the listing is head-only, so the
 * comment, the file aggregates and the history counts all answer for
 * the same snapshot without a per-table round trip.
 */
data class TableSummaryInfo(
    val tableId: Long,
    val tableUuid: UUID,
    val name: String,
    val comment: String?,
    /** Rows in the data files live at head — invariant 7, never hog_table_stats. */
    val recordCount: Long,
    val fileCount: Long,
    val fileSizeBytes: Long,
    /**
     * RETAINED snapshots that carry a change row for this table.
     *
     * Snapshots are catalog-wide, so "this table's snapshots" only
     * means anything through `hog_snapshot_change`: the count is of
     * distinct snapshot ids at or above the catalog's
     * `earliest_snapshot_id` whose change row names this table. Expiry
     * deletes snapshots below the floor, so this number SHRINKS as the
     * catalog ages — it is what a reader can still time-travel to, not
     * how many commits the table has ever taken.
     */
    val snapshotCount: Long,
    /** The smallest such snapshot id; null when the table has no retained change row. */
    val earliestSnapshotId: Long?,
)

data class TableInfo(
    val tableId: Long,
    val tableUuid: UUID,
    val namespace: String,
    val name: String,
    val columns: List<Column>,
    /**
     * The snapshot this whole response was RESOLVED AT: head when the
     * caller named no snapshot, the resolved one otherwise. Always set,
     * on every path including `totals=false`, because it describes the
     * read rather than the totals.
     *
     * WHAT IT IS FOR: a writer can cache a `TableInfo` and send this
     * back as a commit's `read_snapshot`, and the server's existing OCC
     * then validates the cache — a table GET per flush becomes zero
     * table GETs per flush. It is the identity read's other half.
     *
     * NOT [snapshotId], and the distinction is load-bearing rather than
     * cosmetic. That field is set ONLY by createTable/alterTable, and
     * its ABSENCE on a read is a contract PYHOGLAKE depends on:
     * `Table.__init__` stores a non-null `snapshot_id` as a DDL pin and
     * `_travel_for` makes it the default snapshot for every later
     * `files()` / `scan_plan()` (`client.py` `_ddl_snapshot_id`), so a
     * server that started sending it on reads would freeze a long-lived
     * `Table` at the snapshot of its first `info()` — appends land and
     * the client stops seeing them. Silent, in a shipped PyPI release.
     *
     * duckdb-client is NOT a second witness, and the earlier draft of
     * this comment was wrong to name it: it does branch on
     * `has_snapshot_id`, but only in `PostDDLTravel`, which is reached
     * solely from its create-table and alter paths — never from a read.
     * pyhoglake alone carries the argument, and it is enough.
     *
     * So this is its own field, and [snapshotId] keeps meaning exactly
     * what it meant.
     */
    val readSnapshotId: Long,
    /*
     * The three totals, and they are NULLABLE for three reasons (#232).
     *
     * A head read serves them from the MAINTENANCE SAMPLER's published
     * generation (`hog_maintenance_summary_tier`, summed per table), not
     * from the manifest — AGENTS.md's rule that a dashboard read never
     * scans the manifest. Null then means "the published generation does
     * not cover this table": the sampler has never published for the
     * catalog, or the table was created after the published generation's
     * snapshot. Never 0, because an unsampled table and an empty one are
     * different facts and only one of them is worth a number.
     *
     * `GET ...?totals=false` asks for the table's identity without them
     * at all: name, UUID, columns, partition and sort specs, and no file
     * read of any kind.
     *
     * A time-travel read (`snapshot` / `at_timestamp`) is the one path
     * that still aggregates the manifest, so its numbers are EXACT at
     * that snapshot and never null. See [totalsSnapshotId].
     */
    val recordCount: Long?,
    val fileCount: Long?,
    val fileSizeBytes: Long?,
    val deleteCount: Long? = null,
    /**
     * The snapshot the totals above are exact AS OF — the snapshot the
     * sampler captured when the published generation's scan began.
     *
     * THE PRIMARY FRESHNESS FIELD, because this repo dates a sample by
     * snapshot rather than by clock: `PartitionListingService`'s KDoc
     * says so outright ("the sample is at the sampler's snapshot, which
     * the response states"), and a snapshot is the only form a caller
     * can reconcile against a time-travel read of the same table.
     *
     * It is THE SAME VALUE `PartitionListing.sampledSnapshotId` carries,
     * from the same `hog_maintenance_summary` row. The `totals` prefix
     * scopes it to these three fields, which is necessary here and not
     * there: a `TableInfo` mixes measures from two sources — these from
     * the sample, everything else resolved at [readSnapshotId] — while a
     * `PartitionListing` is all sample.
     *
     * Null on every path where the numbers are not a sample: a
     * time-travel read (exact at the snapshot the caller named), a
     * create/alter receipt (exact at the snapshot the DDL just made),
     * `totals=false` (no numbers), an uncovered table (nothing to date).
     */
    val totalsSnapshotId: Long? = null,
    /**
     * When [totalsSnapshotId] was captured — the instant the published
     * generation's scan STARTED, not the instant it published.
     *
     * The distinction is load-bearing and `PartitionListing`'s own
     * comment is where it is written down: a generation runs for tens of
     * minutes, so `hog_maintenance_summary.sampled_at` (the publish) is
     * up to that far AFTER the numbers were true. `sample.startedAt` is
     * the instant the scan's snapshot was taken, so it is the instant
     * these totals describe — pairing it with [totalsSnapshotId] makes
     * one claim rather than two.
     *
     * It is THE SAME INSTANT `PartitionListing.sampleStarted` carries
     * (both read `sample.startedAt`), and deliberately NOT its
     * `sampledAt` twin: a `TableInfo` reports the age of its numbers and
     * nothing else, so it omits the publish instant rather than offering
     * a reader two timestamps and letting them pick the wrong one.
     *
     * Null exactly when [totalsSnapshotId] is.
     */
    val totalsAsOf: Instant? = null,
    /** Live partition spec; null = unpartitioned. */
    val partitionSpec: PartitionSpec? = null,
    /** Live sort order; null = unsorted. */
    val sortSpec: SortSpec? = null,
    /**
     * The object-prefix field's column NAME at the resolved snapshot
     * (`hog_table_layout`), null when the option is off there. A writer
     * reads it to learn that every file it registers must sit under
     * `<table root><name>=<value>/` ([ObjectPrefix]); the name cannot
     * change while the option is on, because renaming the column is
     * refused.
     */
    val objectPrefixField: String? = null,
    val comment: String? = null,
    val properties: Map<String, String> = emptyMap(),
    /**
     * The snapshot this DDL commit just created — set ONLY by createTable
     * and alterTable, where the snapshot is allocated in the same
     * transaction. Null on every READ (getTable resolves an arbitrary
     * snapshot; stamping it here would dress a read up as a commit).
     *
     * One producer is not a wire response: the internal createTable behind
     * TableCreationService.publish also returns a snapshotId-bearing
     * TableInfo, but publish consumes only its tableId/columns and never
     * serializes it — so the invariant "snapshotId set ⟺ a create/alter
     * wire receipt" holds today by construction, not by type. Do not take
     * a TableInfo from that path and toDto() it.
     */
    val snapshotId: Long? = null,
)

data class SnapshotResolution(val snapshotId: Long, val snapshotTime: Instant)

data class Snapshot(
    val snapshotId: Long,
    val snapshotTime: Instant,
    val schemaVersion: Long,
    val author: String?,
    val message: String?,
    val changes: List<SnapshotChange> = emptyList(),
)

data class SnapshotChange(
    val kind: ChangeKind,
    /** table_id, namespace_id, or view_id — every change kind names an object. */
    val objectId: Long,
)

data class DataFile(
    val dataFileId: Long,
    val tableId: Long,
    val path: String,
    val fileFormat: String,
    val recordCount: Long,
    val fileSizeBytes: Long,
    val footerSize: Long?,
    val rowIdStart: Long,
    val statsState: StatsState,
    val beginSnapshot: Long,
    val specId: Long? = null,
    /** Transformed partition values by key_index; null when unpartitioned. */
    val partitionValues: List<String?>? = null,
    /**
     * True for compaction outputs: row ids ride an explicit physical
     * `_hog_row_id` column (reserved parquet field id 2147483646) because
     * merged inputs need not be row-id-contiguous. When true,
     * row_id_start is min(input row ids) and has no positional meaning.
     */
    val explicitRowIds: Boolean = false,
    /**
     * The file's ORDERING-KEY range, populated by the files LISTING
     * alone (GET .../files). The changefeed and the scan plan leave it
     * null: they answer "what changed" and "what to read", neither of
     * which is a question about one column's span. The changefeed would
     * pay a stats join on every consumer poll; the scan plan can be
     * ASKED for bounds instead, in [columnStats] — opt-in, and only for
     * the columns `stats_fields` names when it is given, so a plan
     * carries the leading sort key's bounds only if the caller asked
     * for that column.
     */
    val orderingBounds: FileOrderingBounds? = null,
    /**
     * The file's stored stats rows, resolved against the columns visible
     * at the read snapshot — populated by the SCAN PLAN alone (GET
     * .../scan with include=column_stats, optionally narrowed to the
     * requested field ids), so a query engine can prune files at planning
     * time, and only for a `provided` file: pending and failed files have
     * no rows, and null here is "no stats", which is different from an
     * empty list. The listing and the changefeed leave it null.
     */
    val columnStats: List<FileColumnStats>? = null,
    /**
     * The file's row-group start offsets ([SplitOffsets]), ascending, one
     * per row group — populated by the SCAN PLAN alone (GET .../scan with
     * include=split_offsets), and only when the catalog has them: null
     * means "unknown, cut evenly". The listing and the changefeed leave
     * it null.
     */
    val splitOffsets: List<Long>? = null,
)

/**
 * The range a file covers along the key its rows are ORDERED by — the
 * one bound pair worth carrying beside a file, because it is the range
 * a reader prunes on and the range that says whether two files overlap.
 *
 * Which key that is follows the table, not the file:
 *
 *  - a table with a sort spec is ordered by its sort key, and
 *    [SortKey] carries the LEADING field's stored bounds. Row ids say
 *    nothing about such a table's layout — a sorted rewrite remaps
 *    them — so they are not offered.
 *  - an unsorted table has exactly one ordering: the row id, which is
 *    the append order. [RowIds] carries it.
 */
sealed class FileOrderingBounds {
    /**
     * The leading sort-spec field's stats row, kept in its STORED form
     * (Iceberg single-value bytes, plus the column identity to decode
     * them under) — decoding belongs to the wire layer, as it does for
     * the per-file stats endpoint, so there is one decode path and not
     * two.
     */
    data class SortKey(val column: FileColumnStats) : FileOrderingBounds()

    /**
     * The file's row-id span. [upper] is null when it CANNOT be known:
     * a compaction output carries explicit row ids, where row_id_start
     * is only min(input row ids) and `row_id_start + record_count - 1`
     * is arithmetic on a meaning the file does not have. The ids live
     * in the file's own `_hog_row_id` column, which is not a catalog
     * column and therefore has no `hog_file_column_stats` row to read
     * a maximum out of — so the honest answer is "unknown", not a
     * computed number that would be wrong by exactly the amount the
     * inputs were non-contiguous.
     */
    data class RowIds(val lower: Long, val upper: Long?) : FileOrderingBounds()
}

/** A registered deletion-vector file (one live DV per data file). */
data class DeleteFile(
    val deleteFileId: Long,
    val dataFileId: Long,
    val path: String,
    val fileFormat: String,
    val deleteCount: Long,
    val fileSizeBytes: Long,
    val beginSnapshot: Long,
) {
    companion object {
        /**
         * The one deletion-vector format: `hog_delete_file.file_format`'s
         * CHECK and the spec's `DeleteFile.file_format` enum. Hoglite's
         * `dvs` stores no format, so every Hoglite read stamps this one.
         */
        const val FORMAT = "puffin-dv"
    }
}

/** A data file paired with its live deletion vector, for read planning. */
data class ScanFile(
    val dataFile: DataFile,
    val deleteFile: DeleteFile?,
    /**
     * The file's team id — its proven partition value on a mount's source
     * field (`team_id`). Set only by a mount's scoped scan (plan row
     * 1.3h), so the Client can vend a per-team credential for each file;
     * null on every ordinary (non-mount) scan.
     */
    val teamId: Long? = null,
)

/**
 * One page of a paged scan plan (GET .../scan/pages): files in
 * `(row_id_start, data_file_id)` order, all read at [snapshotId], and the
 * token of the next page, or null when the plan is complete. A page may
 * hold no files and still have a next page.
 */
data class ScanPage(
    val snapshotId: Long,
    val tableUuid: UUID,
    val files: List<ScanFile>,
    val nextPageToken: String?,
)

data class ColumnStats(
    val fieldId: Long,
    val valueCount: Long,
    val nullCount: Long,
    val nanCount: Long?,
    val sizeBytes: Long?,
    val lowerBound: ByteArray?,
    val upperBound: ByteArray?,
) {
    override fun equals(other: Any?): Boolean =
        other is ColumnStats &&
            fieldId == other.fieldId && valueCount == other.valueCount &&
            nullCount == other.nullCount && nanCount == other.nanCount &&
            sizeBytes == other.sizeBytes &&
            lowerBound.contentEquals(other.lowerBound) &&
            upperBound.contentEquals(other.upperBound)

    override fun hashCode(): Int = fieldId.hashCode()
}

/**
 * One data file's per-column statistics, resolved against the columns
 * visible at the requested snapshot (GET .../files/{fileId}/stats; the
 * scan plan carries the same entries as [DataFile.columnStats]).
 * [columns] carries one entry per stored `hog_file_column_stats` row
 * whose field id resolves to a visible LEAF — nothing is fabricated:
 * variant columns and containers never have rows, and a row whose field
 * id is not visible at the snapshot (a dropped column) is omitted.
 */
data class FileStats(
    val dataFileId: Long,
    val statsState: StatsState,
    val columns: List<FileColumnStats>,
)

/** One stats row joined to its column identity at the resolved snapshot. */
data class FileColumnStats(
    val fieldId: Long,
    /** The leaf's own name (synthetic element/key/value included). */
    val name: String,
    /** Dotted path from the top level, e.g. `addr.zip` or `l.element`. */
    val path: String,
    val type: ColType,
    val typeParams: Map<String, Any?>?,
    val stats: ColumnStats,
)

/** One file offered to the commit endpoint. */
data class FileRegistration(
    val path: String,
    val recordCount: Long,
    val fileSizeBytes: Long,
    val footerSize: Long? = null,
    /** null = deferred stats: the file registers as PENDING for the hydrator. */
    val columnStats: List<ColumnStats>? = null,
    /**
     * Transformed partition values by key_index of the table's live spec.
     * Required (with matching arity) when the table is partitioned;
     * forbidden when it is not.
     */
    val partitionValues: List<String?>? = null,
    /**
     * Optional row-group start offsets from a writer that holds the
     * footer ([SplitOffsets]); validated at commit, stored verbatim.
     * Absent leaves `hog_data_file.split_offsets` NULL — for a pending
     * file the hydrator fills it from the footer; a provided-stats file
     * registered without it simply has none, and readers cut it evenly.
     * NON_NULL so a stored payload (commit receipt, table-creation
     * files) written without it reads back identically on a replica
     * that predates it.
     */
    @get:JsonInclude(JsonInclude.Include.NON_NULL)
    val splitOffsets: List<Long>? = null,
)

data class TableAppend(
    val namespace: String,
    val table: String,
    val files: List<FileRegistration>,
    /**
     * Optional incarnation guard: when present, the commit fails with
     * [HoglakeException.TableRecreated] (409 `table_recreated`) if the
     * live table resolved by name does not carry this table_uuid — the
     * atomic answer to the name-rebind race where a table is dropped and
     * recreated between a replicator's read and its commit.
     *
     * It is also the ONLY thing that closes that race:
     * CommitService.checkConflicts keys on the RESOLVED table id and
     * treats 'table_created' as a conflict only for a guarded request's
     * delete targets, so a drop+recreate is outside an append's conflict
     * window however fresh its read_snapshot is.
     */
    val expectedTableUuid: UUID? = null,
)

/** One deletion-vector registration: supersedes the file's live DV. */
data class DeleteFileRegistration(
    val dataFileId: Long,
    val path: String,
    val deleteCount: Long,
    val fileSizeBytes: Long,
    /** Transaction-only reference to an append in this same commit; dataFileId must be zero. */
    @get:com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    val dataFilePath: String? = null,
)

data class TableDeletes(
    val namespace: String,
    val table: String,
    val files: List<DeleteFileRegistration>,
    /** Optional incarnation guard; see [TableAppend.expectedTableUuid]. */
    val expectedTableUuid: UUID? = null,
)

data class CommitRequest(
    val readSnapshot: Long? = null,
    val appends: List<TableAppend> = emptyList(),
    val deletes: List<TableDeletes> = emptyList(),
    val author: String? = null,
    val message: String? = null,
    val idempotencyKey: UUID? = null,
    /**
     * Prepared mutations require the entire target read set to remain
     * unchanged; the requirement binds the tables this request DELETES
     * from (see CommitService.checkConflicts).
     *
     * NON_DEFAULT, like [allowPendingDeletes]: a commit receipt stores
     * this canonical payload, and a receipt that spells out every
     * defaulted field is a receipt an OLDER replica cannot decode during
     * a rolling deploy. Serializing only what was actually asked for
     * keeps the stored payload as small as the contract the writer used.
     */
    @get:com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
    val requireUnchangedTables: Boolean = false,
    @get:com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
    val allowPendingDeletes: Boolean = false,
    /**
     * Whole live data files to end in the same snapshot as [appends]
     * (`POST /commit/replacements/prepared` only). LAST, and nullable, so a
     * request without it serializes exactly as before: the receipt
     * fingerprint is a persisted format (see COMMIT_FINGERPRINT_VERSION),
     * and a property declared earlier or a non-null default would change
     * every existing key's digest.
     */
    val fileEnds: List<TableFileEnds>? = null,
)

/**
 * The live data files of one table a replacement ends: those whose
 * partition tuple is in [partitions], or every live file when [allFiles].
 * Exactly one of the two is set; [CommitService] and the hoglite commit
 * enforce it, as they enforce every other shape rule of a request.
 *
 * A tuple holds one value per field of the live partition spec, in the
 * encoding of [FileRegistration.partitionValues] (a `day` transform is the
 * days since the epoch as a decimal string; null is a null partition
 * value). A tuple that matches no live file ends nothing and is not an
 * error. [expectedTableUuid] is required: ending files is never blind.
 */
data class TableFileEnds(
    val namespace: String,
    val table: String,
    val expectedTableUuid: UUID,
    val partitions: List<List<String?>>? = null,
    val allFiles: Boolean = false,
)

data class CommitResult(
    val snapshotId: Long,
    val schemaVersion: Long,
    /** Data files ended by a replacement; null on every other commit, and on a receipt written before it was stored. */
    val endedFiles: Long? = null,
) {
    /** Identity of a dropped table or view when returned by a drop operation; excluded from wire JSON and equality. */
    @get:com.fasterxml.jackson.annotation.JsonIgnore
    var droppedObjectUuid: UUID? = null
        internal set

    internal fun withDroppedObjectUuid(uuid: UUID): CommitResult = apply { droppedObjectUuid = uuid }
}

data class ConsumerOffset(
    val consumerId: String,
    val tableUuid: UUID,
    val committedSnapshot: Long,
    val updatedAt: Instant,
)

data class ViewInfo(
    val viewId: Long,
    val viewUuid: UUID,
    val namespace: String,
    val name: String,
    val dialect: String,
    val sql: String,
) {
    /**
     * Snapshot that created or replaced this view (populated by [com.posthog.hoglake.service.ViewBackend.create]).
     * Kept out of the primary constructor and ignored by Jackson so `/v1/...` wire payloads and `data class`
     * equality stay unchanged while local-only view creation can surface `created_snapshot`.
     */
    @get:com.fasterxml.jackson.annotation.JsonIgnore
    var createdSnapshotId: Long? = null
        private set

    internal fun withCreatedSnapshotId(snapshotId: Long): ViewInfo = apply { createdSnapshotId = snapshotId }
}

/** Catalog retention/behavior options (the options API surface). */
data class CatalogOptions(
    /** null = snapshot expiry disabled. */
    val snapshotRetentionSeconds: Long?,
    /** Expiry never passes the min consumer offset when true. */
    val consumerFloor: Boolean,
    val earliestSnapshotId: Long,
)

/** One expiry sweep's outcome. */
data class ExpiryResult(
    val snapshotsExpired: Long,
    val dataFilesQueued: Long,
    val deleteFilesQueued: Long,
    val newEarliestSnapshotId: Long,
    /** Non-null when the consumer floor capped the sweep (page-worthy). */
    val flooredByConsumer: String?,
    /**
     * Consumer offsets the sweep DELETED because atomic replacement had
     * superseded them (OffsetRepo.releaseSupersededOffsets).
     *
     * Counted because it is the only work a retention-null catalog's
     * sweep can do, and an uncounted deletion of consumer positions is
     * exactly the kind of thing that should never be silent: without it
     * the run is logged as "nothing to do" and the ledger row says the
     * sweep changed nothing.
     *
     * Defaulted, and `@JsonInclude(NON_DEFAULT)` for the stored-payload
     * rule: a ledger row written before this counter existed replays
     * without it, and a rolling deploy has both versions reading each
     * other's rows.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val offsetsReleased: Long = 0,
    /**
     * `hog_data_file` rows phase B deleted below the floor.
     *
     * EQUAL TO [dataFilesQueued] BY CONSTRUCTION, and both are kept
     * because they answer different questions and the identity between
     * them is the thing worth being able to see. The page's delete and
     * its `hog_file_removal` insert are ONE statement (the
     * `RETURNING`-fed CTE in `ExpiryService.DATA_FILE_EXPIRY_SQL`), so a
     * row cannot be purged without its path being queued for the
     * cleanup drain or the other way round — which is what makes a
     * crash between the two phases, or a page that times out, leave no
     * orphaned object. If these two ever disagree on a ledger row,
     * something has split that statement.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val dataFilesPurged: Long = 0,
    /**
     * Pages phase B ran, across its data-file arm (whose pages also take
     * the vectors riding their files) and its superseded-vector arm.
     * Pages x `HOGLAKE_EXPIRY_PURGE_PAGE` is the row bound the sweep
     * actually spent.
     *
     * AN EMPTY PAGE IS NOT COUNTED, and that is load-bearing rather than
     * tidy: each arm must run one page to discover that nothing is
     * eligible, so counting those made every idle sweep report 2 — which
     * defeated the console's hide-quiet filter for every expiry row on a
     * fleet sweeping every 15 seconds.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val purgePages: Long = 0,
    /**
     * Pages that THREW — a statement bound fired, or the database was
     * unreachable.
     *
     * Separate from the row counters because 0 rows is the same number
     * for an idle sweep and for one whose every page timed out, and the
     * second is the state that matters: the purge would attempt the same
     * first page forever while the floor kept advancing and the console
     * kept reading healthy. Pages already committed are still counted as
     * purged — they are separate transactions, so a failure on page 11
     * does not un-delete pages 1-10. Rides
     * `hoglake_expiry_purge_failures_total`.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val purgeFailures: Long = 0,
    /**
     * True when phase B stopped with work possibly left: the run budget
     * expired, a page failed even after halving its way down to one row,
     * or the catalog's floor could not be read.
     *
     * A SUPERSET OF "the budget fired", deliberately. Every one of those
     * stops has the same consequence for an operator — rows below the
     * floor survived this sweep — and a flag that only covered the
     * budget would read `false` for the two cases that are worth acting
     * on. The log line names which one it was, and
     * `hoglake_expiry_purge_truncated_total` is the alertable form.
     *
     * A BOOLEAN, so it is NOT in `MaintenanceDto`'s
     * `EXPIRY_COUNTERS_ADDED_LATER` list: that normalizer fills a
     * missing field with the integer 0, which is not a boolean, and a
     * ledger row written before this field existed is better left
     * absent (the console's guard is undefined-safe) than filled with a
     * type its schema does not declare.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val purgeTruncated: Boolean = false,
    /**
     * File rows still eligible when a truncated phase B stopped — BOTH
     * tables, summed — each SATURATING at
     * `ExpiryService.PURGE_REMAINING_CAP`. Counting only `hog_data_file`
     * made a purge stopped inside the vector arm report
     * `truncated = true, remaining = 0`, which reads as "stopped,
     * nothing left".
     *
     * Counted only when [purgeTruncated] — an uncounted "how far behind
     * am I" is a backlog nobody sees until the table is the problem, and
     * an UNCAPPED count is itself the unbounded read this change exists
     * to remove. A value at the cap means "behind by more than any sweep
     * will catch up", which is the only reading that changes what an
     * operator does.
     *
     * NULL IS UNKNOWN, AND IS NOT 0. The count is best-effort: its
     * vector half has no index yet, so on a catalog with a large
     * `hog_delete_file` it is a scan, and it runs under the purge's own
     * 5 s bound rather than the session's 60 s so that one catalog's
     * unindexed count cannot delay every catalog behind it in the serial
     * fleet sweep. When that bound fires the answer is absent, because
     * "0" beside `purge_truncated = true` is the one thing that cannot
     * be true and is exactly the reading this field exists to prevent.
     * `@JsonInclude(NON_NULL)`: an unknown is an absent field on the
     * wire and in the ledger, and every console guard on it is
     * undefined-safe.
     */
    @get:JsonInclude(JsonInclude.Include.NON_NULL)
    val purgeRemaining: Long? = 0,
    /**
     * Times phase A halved `HOGLAKE_EXPIRY_BATCH` after its statement
     * bound fired, and retried inside the same run.
     *
     * ON THE WIRE AND NOT ONLY IN PROMETHEUS, because for one failure
     * mode the halvings are the ONLY evidence: a purge whose every page
     * times out spends its budget on rungs and reports no rows, and an
     * operator reading `GET /maintenance/runs` would otherwise see a
     * truncated sweep with no explanation of where the time went. The
     * counters say "a knob is too large for this catalog's work" and the
     * ledger is where that is read per run.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val advanceHalvings: Long = 0,
    /**
     * Times a phase-B page halved after failing, across both arms. See
     * [advanceHalvings] for why this is on the wire, and
     * `ExpiryService.settledPage` for why the reduced size survives the
     * sweep — a standing nonzero here with a falling
     * `data_files_purged` is a ladder that is not converging.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val purgeHalvings: Long = 0,
)

/** One compaction run's outcome (POST /maintenance/compact + the loop). */
data class CompactionResult(
    val groupsCompacted: Long,
    val filesIn: Long,
    val filesOut: Long,
    val bytesIn: Long,
    val bytesOut: Long,
    /**
     * Groups planned but aborted at commit time because an input file
     * was no longer live (or the compactor's staged output claim was
     * reclaimed by a concurrent cleanup drain) — resolved by re-planning
     * on the next run, never by blocking foreground.
     */
    val skippedConflicts: Long,
    /**
     * Groups aborted at commit time because an input's deletion-vector
     * state changed since planning (a DV appeared, or the planned DV was
     * superseded by a grown one). The rewrite applied the PLANNED
     * vectors, so committing would resurrect rows deleted after the
     * plan's read — the group skips and re-plans instead. Never a lost
     * delete.
     */
    val dvSuperseded: Long = 0,
    /**
     * Groups skipped because some live column's type cannot be produced
     * from an input file's parquet type (anything outside identity or
     * the int->long / float->double promotions). With
     * HOGLAKE_COMPACTION_VARIANT on, also groups holding a VARIANT input
     * not in its declared layout or written by DuckDB
     * (VariantLayoutMismatchException, counted again by reason in
     * hoglake_compaction_variant_layout_mismatch_total). Deterministic
     * until the schema or the file set changes; skip-with-reason, not a
     * failure.
     */
    val unconvertibleSchema: Long = 0,
    /**
     * Groups skipped for a fault that is DURABLE and the writer's:
     * a value that cannot exist under the type its own file declares (an
     * empty byte array under a decimal, an unscaled value wider than the
     * destination precision), a row large enough to threaten the heap,
     * or a file whose schema contradicts its own registration (the
     * reserved row-id field id present or absent against
     * `explicit_row_ids`).
     *
     * Skip-with-reason, like [unconvertibleSchema] — but that one clears
     * when the schema or the file set moves, and this one never does, so
     * the group is re-planned and re-refused every sweep. Durability and
     * fault are the axis, not values-versus-schema: nonzero means a
     * WRITER produced something its own registration or schema forbids.
     */
    val invalidData: Long = 0,
    /**
     * HISTORICAL. Groups the pre-hoglake#134 SORTED path declined because
     * materializing them would not fit CompactionConfig.sortedHeapBytes —
     * the sorted row ceiling's refusal, decided in metadata, plus an
     * OutOfMemoryError caught mid-rewrite.
     *
     * Nothing produces it any more: the sorted rewrite is an external
     * merge sort whose heap is bounded by its chunk and its runs, not by
     * the group, so a group is never refused for its size in rows. Its
     * successors are [spillBudgetExceeded] and [mergeBudgetExceeded]; an
     * OOM is now counted in [failedGroups]. KEPT, and always 0 for a new
     * run, because it is on the wire as a required field and in the run
     * ledger's rows from before the change (MaintenanceDto's
     * COMPACTION_COUNTERS_ADDED_LATER is append-only).
     */
    val heapBudgetExceeded: Long = 0,
    /**
     * Groups that FAILED outright (unreadable input, S3 error, corrupt
     * DV): the group is retried next run, and unlike the skip flavors
     * this is not self-healing signal — a nonzero count here with a
     * healthy-looking sweep was the "compactor silently chokes on S3"
     * failure mode; count it so the run ledger shows it.
     */
    val failedGroups: Long = 0,
    /**
     * Groups this sweep planned and then dropped because ANOTHER
     * maintenance replica holds a live claim over one or more of their
     * input files (`hog_compaction_claim`, V15).
     *
     * Not a conflict, not a failure, and not work lost: the sibling
     * replica is rewriting those files right now, and everything this
     * sweep would have spent on them would have been discarded at its
     * own commit — which is exactly the production shape the claims were
     * built for (a 547 s sweep on gigahog-prod-us committed 34 groups
     * and lost 30 to the other replica's commits, each one a full
     * rewrite and upload thrown away).
     *
     * Read it as the feature working. It spends no object-store IO, so
     * it does NOT consume HOGLAKE_COMPACTION_MAX_GROUPS_PER_RUN. Since
     * bucket claims, a standing ZERO here with two or more maintenance
     * replicas is ALSO the feature working, as long as
     * [bucketsSkippedClaimed] is nonzero: the planners found each
     * other's claims before probing instead of after. Both zero means
     * HOGLAKE_COMPACTION_CLAIMS_ENABLED is off or the replicas are not
     * in fact planning the same buckets.
     *
     * Defaulted, and `@JsonInclude(NON_DEFAULT)` for the stored-payload
     * rule: the maintenance ledger holds rows an older replica wrote and
     * a rolling deploy has both versions replaying each other's, so a
     * counter that postdates a row must be absent from it rather than
     * asserted as zero.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val claimedElsewhere: Long = 0,
    /**
     * Candidate file rows the sweep's planners READ, summed over every
     * table planned.
     *
     * Not a group outcome — a plan measure, and the one the planner's
     * own defect had no series for. Compaction planning used to select
     * every live file of a table under the target into a Kotlin list:
     * ~9.9M rows per table per sweep on gigahog-prod-us's
     * `ingest.events_raw`, with the packing that followed running long
     * enough inside the planning transaction that Postgres killed the
     * connection on `idle_in_transaction_session_timeout`. The fetch is
     * bounded now, per table plan, by
     * CompactionConfig.candidateBudget — and the number of STATEMENTS
     * one plan may issue is bounded as well, which rows alone would not
     * have covered. This is the number that says so.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val candidatesFetched: Long = 0,
    /**
     * Partition buckets the sweep's planners fetched candidates for,
     * of the [bucketsAvailable] their samples offered.
     *
     * Groups never span a (spec_id, partition_values) bucket, so the
     * planner picks BUCKETS before files, from the maintenance
     * sampler's published generation, best compaction value first.
     *
     * SUMMED ACROSS THE SWEEP'S TABLES, so the pair is a ratio and not
     * an equality: `considered` well below `available` means a fetch
     * budget (`candidateBudget`, `bucketLimit`, or the per-sweep
     * free-group budget `candidateHeadroom * maxGroups`) is the binding
     * constraint and the remaining buckets wait for a later sweep or a
     * sibling pod, which is correct and is why the planner rotates the
     * bucket it starts at (`CompactionService.bucketCursor`) rather than
     * re-visiting the top of a fixed order. Equality would only mean
     * "every table saw every bucket", which is a per-table statement
     * this sum cannot make.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val bucketsConsidered: Long = 0,
    /**
     * Partition buckets the published sample credits the sweep's tables
     * with enough ACTIONABLE debt to form a group — files the packer
     * would take (the sampler's `selected` accumulator), not files that
     * merely exist.
     *
     * Zero for a catalog whose sampler has published nothing yet, which
     * takes the bounded whole-table fallback. A published generation
     * that credits a table with no qualifying bucket means there is no
     * work, and the planner reads nothing at all — a different state
     * from the fallback, and one the first version of this change
     * conflated with it.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val bucketsAvailable: Long = 0,
    /**
     * Table plans whose candidate fetch stopped early at a fetch bound
     * (`candidateBudget`, `bucketLimit`, the per-sweep free-group budget
     * `candidateHeadroom * maxGroups`, or phase (a)'s in-transaction packing
     * cap), so the table has additional compactable buckets the plan did not
     * probe.
     *
     * Never an error: on sampled tables the planner rotates its per-pod bucket
     * cursor across value-ordered buckets so subsequent sweeps and sibling pods
     * cover the remaining buckets, and on the no-sample fallback the fetch is
     * size-ordered. A STANDING nonzero on a table that never drains is the
     * signal to raise HOGLAKE_COMPACTION_MAX_GROUPS_PER_RUN (or scale replicas)
     * rather than raising the candidate cap.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val candidatesTruncated: Long = 0,
    /**
     * Wall-clock milliseconds the sweep spent PLANNING, summed over
     * every table it planned.
     *
     * Here because the planner's failure was a time failure: the in-JVM
     * packing grew past the session's 30 s idle-in-transaction bound and
     * nothing in the ledger said planning had become slow until every
     * sweep started dying on the statement after it.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val planMs: Long = 0,
    /**
     * Inputs sorted rewrites read IN PLACE as already-sorted runs:
     * compaction outputs written under the live sort spec
     * (`explicit_row_ids` and `begin_snapshot >= spec.begin_snapshot`),
     * admitted by the merge's heap budget. Each is spill work not done.
     * Summed over every rewrite that completed, committed or not.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val runsTrusted: Long = 0,
    /**
     * Spill files (sorted chunks) sorted rewrites wrote to local disk and
     * merged — client-written inputs, outputs of an older sort spec, and
     * demoted trusted inputs.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val runsSpilled: Long = 0,
    /**
     * Trusted inputs the merge's heap budget sent down the spill path
     * instead of reading them in place. Changes work, never correctness;
     * a standing high count says HOGLAKE_COMPACTION_SORTED_HEAP_BYTES is
     * small for the group size.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val runsDemoted: Long = 0,
    /**
     * Local bytes sorted rewrites spilled (snappy), summed — including the
     * bytes a rewrite had spilled when a budget stopped it mid-run, as are
     * [runsSpilled] and [runsDemoted].
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val spillBytes: Long = 0,
    /**
     * Count sorted groups that exceed HOGLAKE_COMPACTION_SPILL_BYTES.
     * Metadata admission checks registered input sizes without IO.
     * Runtime guards stop before another write exceeds this allowance.
     * The rewrite discards aborted output.
     *
     * A spill-volume overrun can evict the pod.
     * Metadata-only refusals spend no attempt.
     * A runtime refusal spends one HOGLAKE_COMPACTION_MAX_GROUPS_PER_RUN slot.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val spillBudgetExceeded: Long = 0,
    /**
     * Sorted groups refused because their merge cannot fit the sorted
     * heap budget (HOGLAKE_COMPACTION_SORTED_HEAP_BYTES / parallel
     * groups) even with every trusted input spilled. Metadata-only refusals spend no attempt.
     * Runtime guards consume an attempt.
     * The worker caches deterministic memory refusals.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val mergeBudgetExceeded: Long = 0,
    /**
     * Sorted rewrites whose `hoglake-compaction-spill-<uuid>` directory could not be removed
     * afterwards. The output is good; the spill volume still holds the
     * files, and an emptyDir counts them until the process dies.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val spillCleanupFailures: Long = 0,
    /**
     * Inputs of sorted rewrites the sortedness pre-pass found already in
     * merge-key order (reading only their sort-key columns). Each became
     * a run read in place, never spilled, unless the heap budget demoted
     * it (counted in [runsDemoted] too). [runsTrusted] minus the verified
     * runs admitted is the metadata-trusted count.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val filesVerified: Long = 0,
    /**
     * Inputs the pre-pass found out of order, or not checkable (id-less
     * columns, a key under a container, an unsortable physical type, a
     * null row-id carrier), which took the spill path. Not an error.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val filesUnsorted: Long = 0,
    /**
     * Inputs under HOGLAKE_COMPACTION_VERIFY_MIN_BYTES (or of unknown
     * size) the pre-pass did not check: they went to the chunk phase,
     * where a small file is cheapest. Neither verified nor unsorted.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val filesUnchecked: Long = 0,
    /**
     * Input row groups copied into outputs byte for byte rather than
     * decoded and re-encoded (hoglake#134 package D1): prior compaction
     * outputs of the live schema with no live DV and row groups of at
     * least ParquetRewriter.APPEND_MIN_ROW_GROUP_BYTES — on a sorted table
     * only when their first-key range is disjoint from every other run's.
     * Work, not an outcome.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val rowGroupsAppended: Long = 0,
    /** Compressed bytes of [rowGroupsAppended]. */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val bytesAppended: Long = 0,
    /**
     * Groups whose every input was fully deleted by its live DV: the
     * rewrite read them all and wrote zero rows, so the inputs and their
     * DVs were end-snapshotted at a snapshot of their own and NO output
     * was registered (the empty object it uploaded is left to the cleanup
     * drain). Not in [groupsCompacted], [filesIn], [filesOut], [bytesIn]
     * or [bytesOut], which describe rewrites that produced a file;
     * charged to HOGLAKE_COMPACTION_MAX_GROUPS_PER_RUN like any attempt.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val groupsRetired: Long = 0,
    /**
     * Runs of sorted rewrites whose FIRST sort key's range the footer
     * statistics could not give (none recorded, a float/double key —
     * parquet leaves NaN out of min/max — or a key leaf of another type),
     * counted only in groups where they cost an append: some run passed
     * every other append condition and its range was disjoint from every
     * KNOWN range (other runs, spill chunks), so it would have appended
     * without them. Nothing is known to be disjoint from an unranged run,
     * so the group merges instead. Slower, never wrong.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val filesUnranged: Long = 0,
    /**
     * Partition buckets the sweep's planners SKIPPED WITHOUT PROBING,
     * because another run holds a live bucket claim on them: it planned
     * the bucket and claimed every group the bucket packed into
     * (`CompactionClaimRepo`, a `bucket:` row in `hog_compaction_claim`).
     * A plan measure, like [bucketsConsidered], and not in it.
     *
     * The pre-probe half of [claimedElsewhere]. On gigahog-prod-us on
     * 2026-10-21, nine maintenance pods each probed the same 123 buckets
     * of millpond-prod-us and dropped their predecessors' groups after
     * the probe — `claimed_elsewhere` 0, 64, 128, ... with 50,029
     * candidate rows read every time. A fleet whose planners divide the
     * buckets shows the skips here instead, with `claimed_elsewhere`
     * near zero. Zero on a single maintenance pod, and on a catalog with
     * no published sample (the whole-table fallback has no buckets to
     * skip).
     *
     * `NON_DEFAULT`, for [claimedElsewhere]'s stored-payload reason.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val bucketsSkippedClaimed: Long = 0,
    /**
     * Groups of a table with the object-prefix layout that the planner
     * refused in METADATA, before any IO, because their prefix cannot be
     * named: no partition spec, no single identity field on the prefix
     * column in their spec, or a missing or non-canonical value there —
     * or the layout itself cannot be resolved (its column is not live, or
     * not of an allowed type), which refuses EVERY group of the table.
     * The commit and DDL guards rule all four out through the API, so a
     * nonzero value is a broken invariant or a row written around it; the
     * group re-refuses every sweep until it is fixed by hand. Not charged
     * to HOGLAKE_COMPACTION_MAX_GROUPS_PER_RUN, like [spillBudgetExceeded];
     * also `hoglake_compaction_skipped_total{reason="object_prefix_unresolvable"}`.
     * `NON_DEFAULT`, for [claimedElsewhere]'s stored-payload reason.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val objectPrefixUnresolvable: Long = 0,
    /**
     * Groups of a VARIANT table (HOGLAKE_COMPACTION_VARIANT) whose
     * layout probe read every input's footer and found nothing worth a
     * rewrite: each variant layout among the inputs held too few files
     * for one, or every input was DuckDB-written. The files are left as
     * they are and the compactor remembers their layouts, so the same
     * group is not planned again until files of its layouts arrive; but
     * the footers were read, so this IS charged to
     * HOGLAKE_COMPACTION_MAX_GROUPS_PER_RUN. Also
     * `hoglake_compaction_skipped_total{reason="layout_probe_only"}`.
     * `NON_DEFAULT`, for [claimedElsewhere]'s stored-payload reason.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val layoutProbeOnly: Long = 0,
    /** Groups with a row above the byte allowance, included in [mergeBudgetExceeded]. */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val oversizedRowGroups: Long = 0,
)

/**
 * One rehydrate request's outcome (POST /maintenance/rehydrate):
 * how many 'failed' files were flipped back to 'pending' for the
 * hydrator to retry.
 */
data class RehydrateResult(
    val requeued: Long,
)

/**
 * One hydrator sweep's outcome for ONE catalog (the ledger row's result
 * payload): files the sweep claimed, and how the claims resolved.
 * Transient failures stay 'pending' (retried next sweep); structural
 * ones are marked 'failed' (the rehydrate endpoint's population).
 */
data class HydratorSweepResult(
    val claimed: Long,
    val hydrated: Long,
    val failed: Long,
    val transient: Long,
    /**
     * Of [hydrated], the files under the hydrator's size floor
     * (`HOGLAKE_HYDRATOR_MIN_FILE_BYTES`, #432): footer read and field-id
     * checked like any other, flipped to `provided` with NO
     * `hog_file_column_stats` rows. Always <= [hydrated].
     *
     * Defaulted and `@JsonInclude(NON_DEFAULT)` for the stored-payload
     * rule ([CleanupResult.objectsRemoved]'s): ledger rows written before
     * the counter lack it, a zero is omitted, and the read path fills 0
     * (`MaintenanceDto`'s added-later list).
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val statsSkippedBelowFloor: Long = 0,
    /**
     * Of [hydrated], the files of a table with the object-prefix layout
     * whose footer did not prove that every row holds the value their
     * prefix names ([ObjectPrefix.checkFieldStats]): flipped to
     * `provided` with `prefix_quarantined` set, below the floor or not.
     * Always <= [hydrated]. Defaulted and NON_DEFAULT for
     * [statsSkippedBelowFloor]'s reason.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val quarantined: Long = 0,
)

/** One cleanup drain's outcome. */
data class CleanupResult(
    /**
     * Queue ROWS settled `'deleted'`. Not a count of objects: two
     * undrained rows over one path are legitimate state (nothing makes a
     * file path unique — see V16), and one batched delete settles both.
     * [objectsRemoved] is the physical count.
     */
    val removed: Long,
    /** Queue rows settled `'absent'` — staging tickets only, since every
     *  other reason drains through a batched delete that cannot report a
     *  key that was not there. */
    val missing: Long,
    /** Entries skipped because the path is still referenced — an
     *  invariant violation worth alerting on, never a deletion. */
    val stillReferenced: Long,
    /**
     * DISTINCT paths whose object this run physically deleted — what
     * `hoglake_files_removed_total` counts, and one `file_deleted` audit
     * event each. Always <= [removed].
     *
     * Defaulted, and `@JsonInclude(NON_DEFAULT)` for the stored-payload
     * rule: the maintenance ledger holds rows an older replica wrote and
     * a rolling deploy has both versions replaying each other's, so a
     * counter that postdates a row must be absent from it rather than
     * asserted as zero.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val objectsRemoved: Long = 0,
    /**
     * Rows a sub-batch could not settle because the row was no longer its
     * own: another writer settled it (a compaction group's commit
     * settling its own staging ticket `'registered'`, which is that group
     * committing normally), or this worker's claim lease lapsed and
     * another worker took the row. Not a failure, and deliberately NOT a
     * `still_referenced` violation, which is what it used to be counted
     * as.
     *
     * THE ONE ALARMING MISS IS NOT COUNTED HERE. A row settled
     * `'registered'` over a path this sub-batch had already DELETED is a
     * live file row pointing at a deleted object; the drain reads the
     * missed rows back, and that case is counted in [stillReferenced]
     * with an ERROR and a `cleanup_violation` audit event. It is
     * unreachable while compaction refuses any ticket cleanup has
     * touched; it is counted because nothing else in the system could see
     * it.
     *
     * Defaulted and NON_DEFAULT for the same reason as [objectsRemoved].
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val settledElsewhere: Long = 0,
    /**
     * ALWAYS 0, and retained only because the ledger remembers it.
     *
     * It counted rows a sub-batch's hold budget stopped short of, and
     * that budget existed to bound a per-catalog commit-lock hold the
     * drain no longer takes (it claims rows instead and holds no lock at
     * all). The counter stays on the wire because the maintenance run
     * ledger holds rows that carry it and every client already reads it;
     * removing it from the schema would break a read of those rows.
     *
     * Defaulted and NON_DEFAULT for the same reason as [objectsRemoved].
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val deadlineSkipped: Long = 0,
    /**
     * Commit receipts this run purged for the catalog — rows past
     * `HOGLAKE_RECEIPT_RETENTION_SECONDS` (#240, V24).
     *
     * ZERO IS NOT "NOTHING TO DO" ON ITS OWN, which is what
     * [receiptsPurgeFailures] beside it is for: the purge is fenced so it
     * can never fail the drain, so a failed page also reports 0 purged.
     * A run whose budget expired before its first page reports 0 too, and
     * THAT one is distinguished only by the app log — deliberately, since
     * it is the benign case and a third counter on a hygiene task earns
     * nothing.
     *
     * Defaulted and NON_DEFAULT for [objectsRemoved]'s reason — the
     * ledger holds rows written before this counter existed, and a
     * counter that postdates a row must be absent from it rather than
     * asserted as zero.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val receiptsPurged: Long = 0,
    /**
     * Pages of the commit-receipt purge that THREW — a statement bound
     * fired, the pool failed, anything.
     *
     * IT EXISTS BECAUSE [receiptsPurged] ALONE IS AMBIGUOUS. The purge is
     * fenced so it can never fail the drain it rides, so a failing page
     * and an idle one both report 0 purged, and the failing one is the
     * state that matters: for the first retention window after V24 the
     * only eligible rows are the legacy ones, each carrying ~82 TOAST
     * chunk rows that `heap_delete` removes synchronously, and a page
     * that cannot finish inside its bound would otherwise retry forever
     * while every surface read exactly like a healthy instance and the
     * 58 GiB never went.
     *
     * Standing nonzero = the page size or the bound needs looking at,
     * not that anything is corrupt; the rows are still there and the
     * next run starts again from the oldest eligible one.
     * `hoglake_commit_receipt_purge_failures_total` is the same number.
     *
     * Defaulted and NON_DEFAULT for [objectsRemoved]'s reason.
     */
    @get:JsonInclude(JsonInclude.Include.NON_DEFAULT)
    val receiptsPurgeFailures: Long = 0,
)

/**
 * One retirement run's outcome for ONE catalog: what the paced deletion
 * of dropped tables' file rows got through this time.
 *
 * A run is bounded three ways — the queue ceiling, the wall-clock run
 * budget and the interval — so a partial result is the NORMAL result on
 * a large table. Nothing here is a failure; the next run continues from
 * where this one stopped, because the victim select is "whatever is
 * still live on this dropped table" and carries no cursor.
 */
data class RetirementResult(
    /**
     * Eligible dropped tables this run committed at least one batch
     * against.
     *
     * A table the run budget interrupted is counted HERE and in
     * [tablesRemaining] both, and that is not double counting: this one
     * says work was done on it, that one says work is left on it, and
     * on an interrupted table both are true. `tables +
     * tables_remaining` is therefore not the candidate count and must
     * not be read as one.
     */
    val tables: Long,
    /** hog_data_file rows deleted. */
    val rowsRetired: Long,
    /** hog_delete_file rows deleted — DVs, superseded ones included. */
    val dvsRetired: Long,
    /**
     * Paths queued into hog_file_removal with reason `table_drop_gc`.
     * Carried separately because it is what the cleanup drain has to
     * absorb. On PostgreSQL it is [rowsRetired] + [dvsRetired], since
     * every deleted row queues its path exactly once. On Hoglite each
     * distinct path is queued once, by the batch that removes its last
     * reference (no other file, deletion vector or active upload), so a
     * shared object (one puffin file of several vectors, a path two
     * tables registered) leaves it below the sum, and that gap is not a
     * leak.
     */
    val pathsQueued: Long,
    /** Batch transactions that committed. */
    val batches: Long,
    /**
     * Batches cancelled by their own `statement_timeout` and rolled
     * back whole. The batch size is NOT changed in response (#263): the
     * per-row cost is flat in the batch, so a cancelled batch was cold
     * rather than big, and the table is simply left for the next run at
     * the same size, its cancelled statement having warmed the pages it
     * touched.
     *
     * So an occasional nonzero here is a cache miss, not a
     * misconfiguration. The shape that needs a human is the SAME TABLE
     * timing out run after run, which this per-run total cannot show
     * and `hoglake_retirement_consecutive_timeouts{catalog,table}` is
     * the series for. The remedy there is a smaller
     * HOGLAKE_RETIREMENT_BATCH for that catalog.
     */
    val timeouts: Long,
    /**
     * Tables skipped because a batch deleted none of its selected rows
     * or reached a row belonging to another table. A table-guard failure
     * rolls back the batch, including its removal-queue inserts. The run
     * logs the reason and continues with the next table. These failures
     * require operator repair; the loop does not retry them in this run.
     */
    val skippedTables: Long,
    /**
     * 1 when this run declined to start because the catalog's undrained
     * cleanup queue was already over HOGLAKE_RETIREMENT_QUEUE_CEILING,
     * 0 otherwise. Retirement's output IS cleanup's input, so a run
     * that ignored a backed-up drain would trade a bounded metadata
     * problem for an unbounded queue.
     */
    val skippedQueueFull: Long,
    /**
     * 1 when another maintainer already held this catalog's retirement
     * lock and this run stepped aside, 0 otherwise.
     *
     * Not a failure and not contention to fix: single flight per
     * catalog is the design (queueing W maintainers behind each other's
     * commit-lock holds taxes every foreground commit by
     * `(W - 0.5) x hold` and buys nothing, the work being idempotent).
     * It is counted because a run row that says "0 rows retired" with
     * no reason attached is indistinguishable from a broken loop.
     */
    val skippedLocked: Long,
    /**
     * Runs that gave up because the per-catalog COMMIT LOCK was not
     * available inside `HOGLAKE_COMMIT_LOCK_TIMEOUT_MS` (0 or 1 — a
     * convoy ends the run).
     *
     * Separate from [timeouts] because the two ask for opposite
     * remedies. A timeout says the BATCH is too big for the table and
     * the answer is a smaller batch; a convoy says somebody else holds
     * the catalog's lock and the answer is to look at what. Summed into
     * one counter they cancel each other out as a signal.
     */
    val convoyed: Long,
    /**
     * Eligible tables this run did not FINISH — the one it was
     * interrupted part way through, if any, plus the ones after it that
     * the run budget never reached. The honest reading of a run that
     * "did nothing": the loop is pacing itself, not idle.
     *
     * "Did not finish" rather than "did not reach", because an
     * interrupted table is both reached and remaining; see [tables].
     * There is no cursor to carry, so the next run simply re-selects
     * what is still live and continues.
     */
    val tablesRemaining: Long,
)

/**
 * Why a reindex run did not REINDEX anything although something may have
 * been over threshold. A small fixed vocabulary, stored as its [wire]
 * spelling in [ReindexResult.skippedReason].
 */
enum class ReindexSkip {
    /**
     * A dropped table's rows are eligible for retirement in some catalog
     * (`RetirementService.ELIGIBLE_PREDICATE`). Retirement is what MAKES
     * the bloat — 13.9M deleted manifest rows on prod-us — so an index
     * rebuilt mid-retirement is rebuilt again within hours.
     */
    RETIREMENT_PENDING,

    /**
     * Some catalog's latest expiry run left `purge_remaining` at
     * `ExpiryService.PURGE_REMAINING_CAP`, or was truncated with the count
     * unknown: a mass below-floor delete is still under way, the same
     * argument as [RETIREMENT_PENDING]. Routine lag does not count.
     *
     * BOUNDED (#429): once every such catalog's purge has sat at the cap
     * for `HOGLAKE_REINDEX_PURGE_WAIT_WINDOWS` hours without once
     * draining below it, the purge is not going to finish, waiting buys
     * nothing, and the run proceeds with
     * [ReindexResult.purgePendingOverridden] set. See
     * `ReindexService.PURGE_PENDING_SQL`.
     */
    PURGE_PENDING,

    /**
     * A replica holds the migration advisory lock, or Flyway's history
     * has a failed row. A migration's own `CREATE INDEX CONCURRENTLY` and
     * a REINDEX CONCURRENTLY wait out each other's snapshots, and a
     * half-applied migration is an operator's to repair first.
     */
    MIGRATION_PENDING,

    /**
     * `pg_stat_progress_create_index` shows a REINDEX in this database,
     * or another maintainer holds the reindex single-flight lock. Two
     * concurrent rebuilds compete for the same I/O and one of them would
     * queue on the other's table lock for its whole duration.
     */
    REINDEX_IN_PROGRESS,

    /**
     * Another session holds the reindex single-flight lock
     * (`Locks.REINDEX_LOCK_CLASS`). Not merged into [REINDEX_IN_PROGRESS]
     * because the two ask for opposite gates: the holder is THIS task's
     * own rebuild — a second pod configured by mistake, or the orphaned
     * backend of a pod killed mid-rebuild, which runs on until it ends —
     * so this hour's rebuild is already happening, and retrying on every
     * poll would rebuild a second index the same hour (or the same one
     * again if the orphan timed out without writing an attempt row). This
     * one CLOSES the hour; [REINDEX_IN_PROGRESS] is retried.
     */
    REINDEX_LOCK_HELD,

    /**
     * Every over-threshold candidate is excluded, and the first of them is
     * expected to rebuild to more than `ReindexService.MAX_REBUILD_EXPECTED_BYTES`
     * (16 GiB): its WAL, temp spill and second copy are an operator's call,
     * off-peak. The row names the index and its `expected_bytes`.
     */
    TOO_LARGE,

    /**
     * Every candidate is excluded, and the first of them failed its newest
     * rebuild attempt. Retrying hourly would repeat the same hour of I/O
     * and the same failure; the exclusion lasts until that attempt's row
     * leaves the ledger (7 days) or a human rebuilds it.
     */
    LAST_ATTEMPT_FAILED,
    ;

    val wire: String get() = name.lowercase()
}

/**
 * One reindex run's outcome (#268): the hourly index-bloat check and at
 * most one `REINDEX INDEX CONCURRENTLY`.
 *
 * The run is INSTANCE-WIDE — an index belongs to the database, not to a
 * catalog — and the ledger is per-catalog, so the same payload is
 * recorded once per catalog (`MaintenanceRunStore.recordedAllCatalogs`).
 *
 * Nullable fields are ABSENT on the wire when null (the ledger's
 * serializer drops nulls), so a run that rebuilt nothing carries only
 * the three counters.
 */
data class ReindexResult(
    /** Valid btree indexes on hog_* tables the estimate looked at. */
    val checked: Long,
    /**
     * Indexes whose estimate crossed the threshold
     * (`ReindexService.overThreshold`). Counted before the guards, so a
     * skipped run still says how much was waiting.
     */
    val overThreshold: Long,
    /**
     * The index rebuilt, whose rebuild failed, or — with `too_large` /
     * `last_attempt_failed` — the excluded one that would have gone first.
     * Null otherwise.
     */
    val index: String? = null,
    /** [index]'s table. */
    val table: String? = null,
    /**
     * [index]'s estimated freshly-built size, the figure the
     * `too_large` cap is compared with. Present whenever [index] is.
     */
    val expectedBytes: Long? = null,
    /** `pg_relation_size` of [index] immediately before the rebuild. */
    val beforeBytes: Long? = null,
    /** `pg_relation_size` of [index] after the rebuild; null on a failed one. */
    val afterBytes: Long? = null,
    /** Wall clock of the REINDEX statement alone, in ms. */
    val durationMs: Long? = null,
    /**
     * Set when the REINDEX SUCCEEDED but reading the result back (the
     * post-rebuild estimate, `pg_relation_size`) failed: the row stays
     * `ok` — the rebuild happened, and a failed row would exclude the
     * index from later runs — with [afterBytes] null and this error text. Not the
     * row's `error`: the ledger's CHECK ties `error` to `status =
     * 'failed'`.
     */
    val postStepError: String? = null,
    /**
     * Candidates over threshold that this run passed over (too large, or
     * last attempt failed) on its way to the one it rebuilt. Set only on
     * a run that rebuilt something; an over-cap index is otherwise
     * invisible in the ledger while a smaller one keeps being rebuilt.
     */
    val excluded: Long? = null,
    /** One of [ReindexSkip]'s wire values, or null when no guard fired. */
    val skippedReason: String? = null,
    /**
     * True when [ReindexSkip.PURGE_PENDING] WOULD have fired but every
     * catalog it fired for has had its purge at the cap for the whole
     * bounded wait (#429), so this run rebuilt (or attempted) [index]
     * anyway. Null — ABSENT on the wire — otherwise, which is also what
     * every row written before the field existed reads as: none of them
     * overrode anything.
     */
    val purgePendingOverridden: Boolean? = null,
    /**
     * Invalid `*_ccnew` / `*_ccold` leftovers of a failed REINDEX
     * CONCURRENTLY dropped before the run. Each one is maintained on
     * every write to its table and read by nothing.
     */
    val invalidDropped: Long = 0,
)

/**
 * One btree index's bloat estimate, from `ReindexService.ESTIMATE_SQL`
 * (the check_postgres / ioguix pg_stats arithmetic).
 *
 * [expectedBytes] is null when the estimate cannot be made — a column of
 * the index has no `pg_stats` row (never analyzed), or the index's
 * `reltuples` is -1 (never vacuumed). A missing column width would
 * otherwise shrink the expected size and INFLATE the bloat, which is the
 * direction that triggers a rebuild.
 */
data class IndexBloatEstimate(
    val table: String,
    val index: String,
    /** `relpages x block_size`: the size the estimate's `reltuples` is consistent with. */
    val sizeBytes: Long,
    val expectedBytes: Long?,
    val constraintBacking: Boolean,
    /** The index has a predicate (`pg_index.indpred`): it covers only the rows matching it. */
    val partial: Boolean = false,
    /**
     * The index's `reltuples` — for a [partial] index, the rows matching
     * its predicate at the last VACUUM/ANALYZE. Null when never vacuumed.
     */
    val liveEntries: Long? = null,
) {
    /** Bytes beyond the freshly-built size; never negative. */
    val excessBytes: Long?
        get() = expectedBytes?.let { maxOf(0L, sizeBytes - it) }

    /** Actual over expected; 1.0 is a freshly built index. */
    val ratio: Double?
        get() = expectedBytes?.takeIf { it > 0 }?.let { sizeBytes.toDouble() / it }
}

// ---- the maintenance run ledger (hog_maintenance_run) ---------------------

/** The maintenance-task vocabulary (hog_maintenance_run.task's CHECK). */
enum class MaintenanceTask(
    /**
     * False for a task no background loop ever drives: today only
     * [VERIFY], whose subsystem is gone. It is what keeps
     * MaintenanceRunStore.recentLoopRunsAll from asking for
     * `run_trigger = 'loop'` rows that cannot exist.
     */
    val hasLoop: Boolean,
    /**
     * True when EVERY loop sweep records a run row, which is what makes
     * the gaps between recorded runs the loop's cadence. The hydrator's
     * sweep is instance-wide and records only for the catalogs it
     * claimed files for (V2__maintenance.sql), so its gaps measure when
     * work arrived, not how often the loop ran.
     */
    val loopRecordsEverySweep: Boolean,
) {
    HYDRATOR(hasLoop = true, loopRecordsEverySweep = false),
    EXPIRY(hasLoop = true, loopRecordsEverySweep = true),
    CLEANUP(hasLoop = true, loopRecordsEverySweep = true),
    COMPACTION(hasLoop = true, loopRecordsEverySweep = true),

    /**
     * REMOVED SUBSYSTEM, RETAINED VOCABULARY. #261 deleted
     * `VerifyService`, its loop, its route and its console panel;
     * nothing writes a `verify` row any more and
     * `MaintenanceStatusService` does not list the task.
     *
     * The value stays because `hog_maintenance_run.task`'s CHECK
     * (V2__maintenance.sql, in the frozen append-only chain) still
     * admits `'verify'` and the ledger still HOLDS those rows for
     * `HOGLAKE_MAINTENANCE_LEDGER_RETENTION_SECONDS` (7 days by
     * default, longer wherever it is tuned up).
     * `MaintenanceRunStore.runMapper` does `fromWire(...) ?: error(...)`,
     * so deleting the value would not degrade one row — it would make
     * every unfiltered `GET /maintenance/runs` throw for as long as one
     * historical verify row survives, which is the console's main
     * screen. It is removable once the retention window has passed
     * everywhere.
     *
     * `hasLoop = false` is now the truth and is load-bearing: it keeps
     * `recentLoopRunsAll` from asking for `run_trigger = 'loop'` rows
     * that nothing can write.
     */
    VERIFY(hasLoop = false, loopRecordsEverySweep = false),

    // Every retirement sweep records a row too — including the ones that
    // retire nothing because no drop has sunk under the floor yet, and
    // the ones the queue ceiling or the run budget cut short. That is
    // the point: a catalog whose dropped tables are not shrinking needs
    // to be distinguishable from a catalog nobody is sweeping, and only
    // a row per sweep can do that.
    RETIREMENT(hasLoop = true, loopRecordsEverySweep = true),

    // The hourly index-bloat check (#268). Its loop POLLS on
    // HOGLAKE_REINDEX_INTERVAL_MS and records only when the hour's run
    // is due, so the polls are not recorded — but every RUN is, and
    // the gap between runs is the cadence an operator wants to read
    // (~1 h). True, because silence here does mean nothing is running
    // the task.
    REINDEX(hasLoop = true, loopRecordsEverySweep = true),
    ;

    val wire: String get() = name.lowercase()

    companion object {
        /** Null-tolerant parse (routes turn an unknown name into a 422). */
        fun fromWire(s: String): MaintenanceTask? = entries.firstOrNull { it.wire == s }
    }
}

/** Who drove a recorded run (hog_maintenance_run.run_trigger's CHECK). */
enum class MaintenanceTrigger {
    LOOP,
    MANUAL,
    ;

    val wire: String get() = name.lowercase()

    companion object {
        fun fromWire(s: String) = valueOf(s.uppercase())
    }
}

enum class MaintenanceRunStatus {
    OK,
    FAILED,
    ;

    val wire: String get() = name.lowercase()

    companion object {
        fun fromWire(s: String) = valueOf(s.uppercase())
    }
}

/**
 * One recorded maintenance run. [resultJson] is the task's result
 * payload as raw JSON — serialized with the wire's snake_case shape (the
 * matching POST maintenance-trigger response body) so the ledger reads
 * exactly like the API; null for failed runs.
 */
data class MaintenanceRun(
    val runId: Long,
    /** The catalog the run acted on (the ledger is per-catalog). */
    val catalog: String,
    /**
     * The task name exactly as stored. A pod can meet a name it does not
     * know (a rolling deploy where a newer pod added a task), so the row
     * keeps the raw string; [task] is the enum when the name is known.
     */
    val taskName: String,
    val trigger: MaintenanceTrigger,
    val startedAt: Instant,
    val finishedAt: Instant,
    val status: MaintenanceRunStatus,
    val error: String?,
    val resultJson: String?,
) {
    /** The parsed task, or null for a name this build does not know. */
    val task: MaintenanceTask? get() = MaintenanceTask.fromWire(taskName)
}

data class MaintenanceRunPage(
    val runs: List<MaintenanceRun>,
    val hasMore: Boolean,
)

/**
 * Task-specific live backlog, computed from the catalog at read time —
 * never derived from the ledger (a run from before boot is history, not
 * state).
 */
sealed interface MaintenanceBacklog {
    /** stats_state counts: files awaiting hydration, files that failed loudly. */
    data class HydratorBacklog(
        val pendingFiles: Long?,
        val failedFiles: Long?,
    ) : MaintenanceBacklog

    data class ExpiryBacklog(
        /** null = snapshot expiry disabled. */
        val snapshotRetentionSeconds: Long?,
        val consumerFloor: Boolean,
        val earliestSnapshotId: Long,
        val headSnapshotId: Long,
    ) : MaintenanceBacklog

    data class CleanupBacklog(
        /** Undrained hog_file_removal entries. */
        val queuedRemovals: Long?,
        /** Age of the oldest undrained entry; null on an empty queue. */
        val oldestQueuedAgeSeconds: Double?,
    ) : MaintenanceBacklog

    data class CompactionBacklog(
        /** Live files under the compaction target = the debt a sweep plans against. */
        val smallFiles: Long?,
        val targetBytes: Long,
    ) : MaintenanceBacklog

    /**
     * No backlog number, deliberately: an empty object on the wire.
     *
     * The honest backlog here is "live file rows on dropped tables",
     * and that is a count over the MANIFEST — the one thing the
     * dashboard path may never do (MaintenanceStatusService's KDoc).
     * A count of dropped TABLES would be cheap but would answer a
     * different question: a catalog with one dropped 3M-row table and
     * one with forty dropped empty ones read identically. So this
     * carries nothing, and what an operator reads instead is the run
     * ledger's own counters (`rows_retired`, `tables_remaining`),
     * which are already per-run facts rather than a per-request scan.
     * The verify subsystem's orphans check was the second source until
     * #261 removed it.
     */
    data object RetirementBacklog : MaintenanceBacklog

    /**
     * No backlog number either, for the opposite reason: the honest one
     * — indexes over the bloat threshold — is a cheap catalog read, but
     * it is a property of the DATABASE, not of this catalog, and the
     * health page (`GET /v1/database/health`, `indexes[].estimated_bloat_*`
     * and the `index_bloat` finding) is where it lives.
     */
    data object ReindexBacklog : MaintenanceBacklog
}

/**
 * What the run ledger says about a task's background loop. Read from
 * hog_maintenance_run, so it describes the FLEET: the loop may live in a
 * different deployment from the one answering the request (gigahog runs
 * compaction only on gigahog-maintenance), and that process's local
 * config cannot answer "is this task running".
 */
data class LoopObservation(
    /**
     * The gap the loop is currently keeping, or null when the ledger
     * cannot say: fewer than two recorded loop runs, a task whose sweeps
     * are not all recorded ([MaintenanceTask.loopRecordsEverySweep]), or
     * a loop that has since stopped — a cadence is a claim about now, so
     * a dead loop must not keep advertising the rhythm it used to keep.
     */
    val intervalMs: Long?,
    /** Most recent loop run; null = none inside the ledger's retention. */
    val lastRunAt: Instant?,
    /**
     * [MaintenanceTask.loopRecordsEverySweep], carried so a reader knows
     * how to read SILENCE here. Where it is true, no runs means no loop
     * is running the task; where it is false, it only means no work
     * arrived for this catalog, and the loop may be perfectly healthy.
     */
    val recordsEverySweep: Boolean,
)

data class MaintenanceTaskStatus(
    val task: MaintenanceTask,
    /**
     * The RESPONDING PROCESS's configured cadence; 0 = disabled here,
     * null = the task has no loop at all. Every task has one today, so
     * null now only means an older server. Says nothing about any other
     * process, so it must not be read as "the task is disabled" —
     * [loop] is the fleet-wide answer.
     */
    val loopIntervalMs: Long?,
    /** The task's most recent recorded run; null = never recorded. */
    val lastRun: MaintenanceRun?,
    val backlog: MaintenanceBacklog,
    /** Ledger evidence about the loop; null for a task with no loop (none today). */
    val loop: LoopObservation? = null,
)

data class MaintenanceStatus(
    val catalog: String,
    /** All six tasks, always present. */
    val tasks: List<MaintenanceTaskStatus>,
    /** Absent until the first complete async sample; backlogs then remain unknown. */
    val sampledAt: Instant? = null,
    val sampleStartedAt: Instant? = null,
    val sampledSnapshotId: Long? = null,
    /**
     * How many times the published sample's scan re-anchored because
     * expiry overtook it (`MaintenanceSummarySampler`): 0 = its file
     * measures are exact at [sampledSnapshotId], more = they are an
     * observation over the window that starts there. Null with the rest
     * of the sample.
     */
    val sampleReanchored: Int? = null,
)

/** Instance-wide rollup (GET /v1/maintenance/status): every catalog, by name. */
data class InstanceMaintenanceStatus(
    val catalogs: List<MaintenanceStatus>,
    val hasMore: Boolean = false,
    val nextAfter: String? = null,
)

/** Changefeed plan for (from, to]: appended files + DVs registered in range. */
data class ChangesPlan(
    val tableUuid: UUID,
    val fromSnapshot: Long,
    val toSnapshot: Long,
    val files: List<DataFile>,
    val deleteFiles: List<DeleteFile>,
)

/**
 * What a blind replay of a hoglite write would do once its outcome is
 * unknown ([HoglakeException.CommitOutcomeUnknown]), and so whether the
 * 503 invites one with `Retry-After` (#682). Every hoglite write is one
 * engine transaction under a fresh txid, so an API caller's retry is a
 * NEW transaction; the server's own retry of the same txid is exactly-once
 * and is not what this classifies. The replay runs after the original
 * applied and after anything another writer did in between, so a write
 * converges only when its replay is a no-op against both. `runTx`
 * defaults to [CONVERGES]; the write whose replay does not converge
 * names its class at its call.
 */
enum class WriteReplay {
    /**
     * The replay reaches the same state and answers 200, so the 503
     * carries `Retry-After`. `runTx`'s default, so every write not named
     * below: a commit under its idempotency_key (the receipt is
     * replayed), an upload claim (keyed by its upload id), renewal or
     * abandonment, a table creation's prepare, publish or abort (keyed by
     * its operation id), and the maintenance writes (server README,
     * "Backends"). A maintenance task's replay runs the NEXT batch (an
     * expiry with `batch=1` plans from the floor the lost run advanced;
     * a `schedule-expired` with `limit=1` fences the next eligible
     * claim): work the next run would do anyway, which undoes nothing
     * and is refused by nothing. A renewal's replay is likewise a fresh
     * renewal: it extends the owner's claims active when it runs, from
     * its own clock, as the owner's next renewal would.
     */
    CONVERGES,

    /**
     * A commit without an idempotency_key: duplicate paths are legal, so
     * a replay registers the same files a second time and answers 200.
     * No `Retry-After`; the detail says to read the table and to send a
     * key next time.
     */
    KEYLESS_COMMIT,

    /**
     * A write that sets a value without a guard on the value it replaces:
     * an options patch, a containment mark or clear, an offset commit. A
     * replay alone converges, but one after another writer's change
     * undoes that change (a patch that disabled `consumer_floor`
     * disables the floor another operator re-enabled, and expiry passes
     * active consumer offsets; a clear clears a mark set in between) or
     * is refused by it (an offset behind one another worker committed
     * answers 409 `offset_regression` for a write that applied). No
     * `Retry-After`; the detail says to read the current value before
     * deciding.
     */
    UNCONDITIONAL,

    /**
     * A DDL: the replay applies a second time (a truncate ends the files
     * committed in between; a sort-order change re-applies; a catalog
     * drop deletes a catalog another operator recreated under the name
     * after the drop finished) or is refused as already applied (a
     * create answers 409, a namespace, table or view drop 404, an
     * add-column 422 "already exists"), which reads as the DDL's own
     * failure. No `Retry-After`; the detail says to read the object
     * before deciding.
     */
    DDL,
}

/** Service-level failures the API layer maps to status codes. */
sealed class HoglakeException(message: String) : RuntimeException(message) {
    /** The selected backend does not implement this operation. */
    class NotSupported(detail: String) : HoglakeException(detail)

    /** Any non-read route on a mount, which is read-only -> 403 `read_only_catalog`. */
    class ReadOnlyCatalog(detail: String) : HoglakeException(detail)

    /** A read route a mount does not serve -> 501 `mount_operation_unavailable`. */
    class MountOperationUnavailable(detail: String) : HoglakeException(detail)

    /**
     * A mount scan whose scoped plan would return more files than the
     * instance's file-count budget -> 422 `mount_scan_too_many_files`. The
     * scope is the token's, so the caller cannot narrow it; the budget
     * protects the Host from a whale org's cold scan (plan row 1.3h, M10).
     */
    class MountScanTooManyFiles(detail: String) : HoglakeException(detail)

    /**
     * A mount scan that ran past the instance's scan deadline -> 503
     * `mount_scan_timeout` + Retry-After. Retryable backpressure: the DB
     * was slow, not the scan unbounded (the file budget bounds that).
     */
    class MountScanTimeout(detail: String) : HoglakeException(detail)

    /**
     * A mount scan refused because the one shared export-scan concurrency
     * cap is full -> 503 `mount_scan_busy` + Retry-After. Non-blocking, so
     * Trino reads cannot starve ingest writers on the request dispatcher.
     */
    class MountScanBusy(detail: String) : HoglakeException(detail)

    /**
     * On a mount Client (HOGLAKE_MOUNT_HOSTS_FILE): the Host could not be
     * reached, or did not answer inside the deadline -> 503
     * `mount_host_unavailable` + Retry-After. Nothing was refused.
     */
    class MountHostUnavailable(detail: String) : HoglakeException(detail)

    /**
     * On a mount Client: the Host answered with something that is not its
     * contract (a redirect, a body that is not JSON, an error without a
     * code, a body over the cap) -> 502 `mount_host_invalid_response`. The
     * detail never carries what the Host sent.
     */
    class MountHostInvalidResponse(detail: String) : HoglakeException(detail)

    /**
     * On a mount Client: the host's cap over proxied requests in flight is
     * full -> 503 `mount_proxy_busy` + Retry-After. Non-blocking, as
     * [MountScanBusy] is on the Host.
     */
    class MountProxyBusy(detail: String) : HoglakeException(detail)

    /**
     * On a mount Client: the Host's own typed refusal, answered to the
     * caller with the Host's [status], [code] and detail (and Retry-After
     * when the Host sent one). [code] has passed the error-code grammar and
     * the detail is capped, so nothing of an unexpected shape gets through.
     */
    class MountHostRefused(
        val status: Int,
        val code: String,
        detail: String,
        val retryAfterSeconds: Long? = null,
    ) : HoglakeException(detail)

    /** Narrow the result before retrying. This refusal is not backend unavailability. */
    class BackendResultTooLarge(detail: String) : HoglakeException(detail)

    /** Narrow the query before retrying. This refusal is not backend unavailability. */
    class BackendQueryTimeout(detail: String) : HoglakeException(detail)

    class PartitionLookupInvalidRequest(detail: String) : HoglakeException(detail)

    /**
     * A paged scan's `page_token` that is malformed, or that belongs to a
     * different request -> 400 `bad_request`, the code of every malformed
     * request: a client that repeats the first page's parameters gets it
     * only for a token this server did not issue, so it needs no code of
     * its own. [reason] is `malformed` or `mismatch`, for the refusal
     * counter. The token cannot be used again; the client plans again from
     * the first page.
     */
    class ScanPageTokenInvalid(
        val reason: String,
        detail: String,
    ) : HoglakeException(detail)

    class PartitionLookupUnavailable(val reason: String, detail: String) : HoglakeException(detail)

    class NotFound(
        what: String,
        /** Internal audit tag for append-only table refusals; never sent on the wire. */
        val auditAt: String? = null,
    ) : HoglakeException(what)

    class AlreadyExists(what: String) : HoglakeException(what)

    /**
     * A lookup by name that two visible siblings answer, neither of them
     * spelled as requested -> HTTP 422 `ambiguous_name`
     * (docs/identifier-case.md, "Resolution").
     *
     * Names are compared after folding ASCII case, and no two live
     * siblings may be fold-equal, so this is reachable only through a
     * pair that predates that rule (`Events` beside `EVENTS`, asked for as
     * `events`). Not retryable as sent: the caller spells one of
     * [candidates] exactly, which always resolves, or the pair's owner
     * renames one. [kind] is `namespace`, `table`, `view` or `column`;
     * [where] places the name (` in namespace 'ns'`) and is empty for a
     * namespace.
     *
     * NOT a [NotFound] and not a [Validation] subtype: a client must be
     * able to tell "nothing has this name" (create it) from "two things
     * do" (never create a third), and a 422 `validation` reads as a
     * malformed request. A scoped caller on a namespace-gated route is
     * answered 404 instead, as for a missing namespace; the gate maps
     * that, not this type.
     */
    class AmbiguousName(
        val kind: String,
        val requested: String,
        val candidates: List<String>,
        where: String = "",
    ) : HoglakeException(
            // The requested name has not passed the identifier pattern, so
            // it is capped as Identifiers.cap caps one; the candidates are
            // stored names and are not.
            "$kind name '${if (requested.length > 64) requested.take(61) + "..." else requested}' " +
                "is ambiguous$where: it matches ${candidates.joinToString(" and ") { "'$it'" }}, " +
                "which differ only by case. Spell one of them exactly",
        )

    /**
     * A changefeed window crosses a deletion it cannot represent; never blindly retry or skip it.
     *
     * [barrierSnapshot] is the earliest snapshot in the requested `(from_snapshot, to_snapshot]`
     * window at which the table was truncated or replaced, when the refusal is caused by a barrier
     * change row. It is `null` when reconciliation is required without a single barrier snapshot
     * (for example, withheld rows whose path lies outside the catalog's trusted `data_path`).
     */
    class ReconciliationRequired(
        detail: String,
        val barrierSnapshot: Long? = null,
    ) : HoglakeException(detail)

    /**
     * A partition-based file end on a table that still has live files
     * written under another partition spec -> HTTP 409
     * `partition_spec_mismatch`. A tuple means different things under
     * different specs, so the ends cannot be addressed by partition;
     * `all_files` still works. Not retryable as sent: the table has to be
     * compacted or rewritten onto the live spec first.
     */
    class PartitionSpecMismatch(detail: String) : HoglakeException(detail)

    /**
     * OPEN, for [DdlSinceReadSnapshot] alone. Subclassing is what keeps
     * the re-typing backwards compatible: every client that discriminates
     * with an `isinstance` ladder (millpond's `is_retryable` does, and it
     * is wired into its retry budget) keeps classifying the DDL refusal as
     * it does today, while the WIRE code changes so a client that wants
     * the finer answer can have it. The same trade as
     * `ReadSnapshotExpiredError(ExpiredError)` on the pyhoglake side.
     *
     * Every `when` over this hierarchy must therefore put the SUBCLASS
     * arm first — `ErrorMapping`, `Metrics.commitFailureResult` and
     * `Audit.failureOutcome` all do, and each says so.
     *
     * THE RULE for a future refusal, because the asymmetry here is
     * principled and not arbitrary: **what decides whether a new refusal
     * subclasses this is the CLIENT-side mapping, not the server's.**
     * Nothing in `server/src/main` catches `CommitConflict` at all, so
     * the server cannot tell. [DdlSinceReadSnapshot] subclasses because
     * pyhoglake maps it into `CommitConflictError`, which sits in
     * millpond's `isinstance` ladder ahead of its "any other 4xx"
     * re-raise — un-subclassing would have bypassed a working recovery
     * arm. [TableRecreated] does NOT subclass because pyhoglake maps it
     * to `IncarnationChangedError`, which was never a
     * `CommitConflictError` and already has its own ladder arm. Split a
     * refusal out only after checking which client arm it lands in.
     */
    open class CommitConflict(detail: String) : HoglakeException(detail)

    /**
     * -> 422. [overlaps] and [redacted] are set together, by a catalog
     * create alone: its data_path overlaps the data_path of catalog
     * [overlaps], and the detail names that catalog and its S3 prefix,
     * which only a caller whose token names [overlaps] may read. A
     * catalog-bound operator gets [redacted] instead
     * (store/BoundCatalogStore.kt, #667). Fields, not a subclass, so every
     * subtype keeps its own wire code (CommitConflictSpecParityTest).
     * PostgreSQL only: the Hoglite store's overlap refusal (hoglite's
     * own check) names a tenant, not a catalog, so it is always the
     * redacted wording, with no [overlaps].
     */
    open class Validation(
        detail: String,
        val overlaps: String? = null,
        val redacted: String? = null,
        val auditAt: String? = null,
    ) : HoglakeException(detail)

    /**
     * A scan plan's `column_stats` payload would exceed
     * [com.posthog.hoglake.service.ScanService.SCAN_COLUMN_STATS_MAX_ENTRIES]
     * -> HTTP 422 `column_stats_cap_exceeded`.
     *
     * Subclasses [Validation] so callers branching on [Validation] keep working;
     * its own wire code lets a query engine distinguish the optional stats cap
     * from a malformed or invalid scan request and retry without `column_stats`
     * (or with narrower `stats_fields`).
     */
    class ColumnStatsCapExceeded(detail: String) : Validation(detail)

    /**
     * No credential, or one that does not verify -> HTTP 401 with
     * `WWW-Authenticate: Bearer`. [reason] is a closed token from the
     * verifier's vocabulary (`invalid_token`, `token_expired`, …), never
     * a parser message: a 401 body that echoed "illegal base64 character
     * at index 43" would tell an attacker which byte to change.
     *
     * Deliberately NOT a [NotFound]: a caller with no credential is told
     * it has no credential. Only a caller that authenticated and asked
     * about someone else's catalog is given the 404 treatment.
     */
    class Unauthenticated(
        val reason: String,
        detail: String,
    ) : HoglakeException(detail)

    /**
     * Authenticated, entitled to the catalog, but short of the scope the
     * route requires -> HTTP 403 `forbidden`.
     *
     * The distinction from a 404 is a security property, not a nicety
     * (docs/auth-tenancy.md §7): a tenant asking about a catalog it does
     * not own must be indistinguishable from one asking about a catalog
     * that does not exist, or an org UUID becomes an enumeration oracle.
     * A 403 is only ever returned for a catalog the caller already knows
     * is its own.
     */
    open class Forbidden(detail: String) : HoglakeException(detail)

    /**
     * A backend that verifies the token itself (hoglite) answered 401 for a
     * token hoglake verified and that has not expired -> HTTP 403
     * `backend_refused_authority`, with no bearer challenge. The two
     * verifiers' rules differ (docs/auth.md, "Backends that verify the
     * token themselves"), so a fresh token with the same claims is refused
     * again: a 401 sent clients into a re-mint loop (#681).
     *
     * Subclasses [Forbidden] so audit, metrics and the clients' 403 arm
     * treat it as a refused credential; its own code tells an operator
     * that the backend, not hoglake, refused it.
     */
    class BackendRefusedAuthority(detail: String) : Forbidden(detail)

    /** A read-only operator token cannot authorize this operation: HTTP 403 `insufficient_scope`. */
    class InsufficientScope(detail: String) : HoglakeException(detail)

    class OffsetRegression(detail: String) : HoglakeException(detail)

    /** Requested range fell below the catalog's expiry floor -> HTTP 410. */
    class Expired(detail: String) : HoglakeException(detail)

    /**
     * The commit transaction's lock_timeout expired while queuing on the
     * per-catalog advisory commit lock (B2 admission control) -> HTTP
     * 503 `commit_queue_timeout` with Retry-After. Retryable
     * backpressure — the catalog is convoyed, not broken.
     */
    class CommitQueueTimeout(detail: String) : HoglakeException(detail)

    /**
     * A column rename was refused because live data files without
     * parquet field ids exist (`hog_data_file.missing_field_ids`):
     * id-less files bind columns by name, so the rename would silently
     * NULL their history in readers -> HTTP 409.
     */
    class IdlessFilesPresent(detail: String) : HoglakeException(detail)

    /**
     * A namespace drop was refused because live tables or views remain
     * (the emptiness precondition — no CASCADE, matching DROP TABLE's
     * no-CASCADE position) -> HTTP 409.
     */
    class NamespaceNotEmpty(detail: String) : HoglakeException(detail)

    /**
     * A catalog drop was refused because one of its emptiness
     * preconditions does not hold -> HTTP 409 `catalog_not_empty`, with
     * [reason] on the body as `reason`.
     *
     * ONE type with a reason rather than one type per precondition: the
     * server's mapping is the same for all of them (a 409 that nothing
     * retries blindly), and the parity test that gives every type its own
     * wire code would otherwise mint seven codes for one refusal. The
     * per-reason TYPES live on the client, where an `except` ladder is
     * what a caller branches with (pyhoglake's `CatalogNotEmptyError`
     * subclasses).
     *
     * Not a [CommitConflict] subclass, by the rule on [CommitConflict]:
     * no client maps it into `CommitConflictError`, and none should —
     * replaying the drop does not succeed until somebody (or some loop)
     * changes the catalog.
     */
    class CatalogNotEmpty(
        detail: String,
        val reason: CatalogNotEmptyReason,
    ) : HoglakeException(detail)

    /**
     * A commit named a table that EXISTS but has been dropped -> HTTP
     * 409 `table_dropped`, carrying the snapshot it was dropped in.
     *
     * Typed because the two cases a writer has to tell apart used to
     * arrive as the same 422 `unknown table`: a typo or a stale
     * namespace (fix the request) and a table someone dropped out from
     * under a running writer (stop, or recreate — and the drop snapshot
     * says when it happened, which the writer can line up against its
     * own last successful commit). 409 rather than 404 for the same
     * reason [CommitConflict] is: the request was well-formed against
     * the catalog it was planned against, and the catalog moved.
     *
     * Raised only after the live resolution MISSES, so it costs nothing
     * on the commit path (one extra statement on a path that is already
     * failing).
     */
    class TableDropped(detail: String) : HoglakeException(detail)

    /**
     * A request's `expected_table_uuid` is not the live table's ->
     * HTTP 409 `table_recreated`: the name resolved, but to a different
     * INCARNATION, so the table was dropped and recreated since the
     * caller read it.
     *
     * The same family as [DdlSinceReadSnapshot] and for the same reason:
     * the expected incarnation is gone and its history does not carry
     * over, so replaying a payload that names it can only be refused
     * again. It was a [CommitConflict] — which the clients that matter
     * map to a RETRYABLE error — and pyhoglake could only tell the two
     * apart by looking for the phrase "the table was recreated" in the
     * detail string. A code is the contract; prose is not.
     */
    class TableRecreated(
        detail: String,
        /** Qualified `namespace.table`, so a client knows what to re-read. */
        val table: String,
        val expectedTableUuid: UUID,
        val currentTableUuid: UUID,
    ) : HoglakeException(detail)

    /**
     * DDL landed on a touched table after the commit's `read_snapshot`
     * -> HTTP 409 `ddl_since_read_snapshot`, naming the tables and the
     * snapshot.
     *
     * This is the DDL arm of [CommitService.checkConflicts], split out
     * of [CommitConflict] — as a SUBCLASS of it, see there — because the
     * two answers need opposite client behaviour and used to arrive as
     * the same code. A CommitConflict is
     * REPLAYABLE: the read set moved, so refresh the read snapshot and
     * send the same files. This one is not, and cannot be — a prepared
     * request's `read_snapshot` is part of a durable payload that must
     * be replayed byte-identically, so the condition that refused it is
     * permanent and a retry loop on it is a livelock. The recovery is to
     * re-prepare: read the table again and build a new request.
     *
     * THAT is what makes a prepared append a check-and-set on the
     * table's shape. A partition-spec change between the writer's read
     * and its commit arrives here, atomically and with zero writes —
     * which is why #233 needs no new wire field: `read_snapshot` was
     * always the token, it was only ever answered with the wrong code.
     *
     * Named for the wire code rather than for appends, because a DELETE
     * commit takes the same refusal for the same reason: its
     * `read_snapshot` is fixed too.
     *
     * Not all of [CommitService.checkConflicts]' refusals are this:
     * ROW-CONTENT conflicts ('table_created' / 'table_inserted_into' /
     * 'table_deleted_from' / 'table_replaced' on a guarded request's delete targets) stay
     * [CommitConflict], because re-reading and replanning IS the
     * recovery there and the same payload can succeed on the next try.
     * A refusal that mixes both is the conservative answer, i.e. also
     * [CommitConflict].
     */
    class DdlSinceReadSnapshot(
        detail: String,
        /** The qualified `namespace.table` names the DDL landed on. */
        val tables: List<String>,
        val readSnapshot: Long,
    ) : CommitConflict(detail)

    /**
     * The configured database backend did not answer inside its budget
     * (all hoglite pools unreachable, a tripped circuit breaker, or a
     * retry budget exhausted on transient errors) -> HTTP 503
     * `backend_unavailable` with `Retry-After`.
     *
     * Retryable: nothing about the request was refused. Caveat the
     * caller must know: a commit whose TRANSACTION timed out may have
     * applied — the client got no answer, not a rollback — so a retried
     * write needs its own idempotency (an idempotency key, or the
     * acceptance of a typed AlreadyExists/Conflict on the retry).
     * Distinct from [CommitQueueTimeout] — that
     * one is a catalog convoying on its own commit lock while the
     * database is healthy; this one is the database itself not
     * answering, which an operator pages on differently.
     */
    open class BackendUnavailable(detail: String) : HoglakeException(detail)

    /**
     * hoglite refused, with its 401, a token hoglake verified whose `iat` or
     * `nbf` is more than hoglite's fixed 60 s ahead of hoglite's clock (the
     * refusal's `Date`) -> HTTP 503 `backend_unavailable` with
     * [retryAfterSeconds] as the `Retry-After`. hoglake admits such a token
     * within `HOGLAKE_AUTH_CLOCK_SKEW_SECONDS`, hoglite within its 60 s, so
     * the same token passes once hoglite's clock catches up (#681).
     *
     * It IS a [BackendUnavailable] on the wire: nothing was applied, and a
     * client that tells a 503 that applied nothing by its code (the DuckDB
     * extension's commit retry) retries it as one, with the same token, not
     * a re-mint. Audit (and the counters that take its outcome) gives it its
     * own outcome: the cause is a caller's clock, hoglake's skew setting or
     * hoglite's clock, not the database failing to answer, and an operator
     * pages on the latter.
     */
    class BackendTokenNotYetValid(
        detail: String,
        val retryAfterSeconds: Long,
    ) : BackendUnavailable(detail)

    /**
     * A write the backend may or may not have applied -> HTTP 503
     * `commit_outcome_unknown`, with `Retry-After` only when [replaySafe].
     * Raised by the hoglite backend when a transaction's attempts ended
     * after at least one that may have applied (the engine's 504
     * `outcome_unknown`: applied, then the owner failed before durability
     * was confirmed; a transport failure after the request was sent) and
     * no later answer settled it.
     *
     * It IS a [BackendUnavailable] (never a refusal: the write may have
     * landed, so nothing may treat it as final), with its own code so a
     * writer can tell "the database did not answer" from "your write may
     * be durable". Inside the server, a retry of the SAME backend
     * transaction ([txid]) is exactly-once. The txid is server-generated,
     * so the message tells an API caller only what it can do. [txid]
     * stays in the message for operators.
     *
     * [replay] says what a blind replay of the REQUEST does, and so
     * whether the 503 may invite one with `Retry-After` (#682): only a
     * [WriteReplay.CONVERGES] write is [replaySafe]. The other classes
     * carry NO Retry-After, as PostgreSQL's lost COMMIT acknowledgement
     * (a 500) carries none, and their detail says to read before
     * deciding. The hoglite client raises every unknown outcome as
     * [WriteReplay.CONVERGES]; the write that knows better re-raises it
     * through [withReplay] at its `runTx` call.
     *
     * [applied] marks the other case with this code: [txid] did apply and
     * a later call of the same request failed in a way that cannot mean
     * "nothing ran" (hoglite refusing a token that expired mid-request).
     * The request partly applied, so the message says so rather than that
     * the outcome is unknown, followed by what [replay] says of a retry.
     *
     * [tokenLapsed] marks a 401 that ended a call after an earlier
     * transaction of the request applied or may have. [txid] names that
     * earlier transaction, or the failing call's own when one of its
     * attempts was ambiguous. A best-effort maintenance step fails its run
     * only on that: an ambiguous outcome with no lapse is a step failure
     * like any other.
     */
    class CommitOutcomeUnknown(
        val txid: String,
        /** What the backend answered, or did not: the message's tail. */
        val detail: String,
        val replay: WriteReplay = WriteReplay.CONVERGES,
        val applied: Boolean = false,
        val tokenLapsed: Boolean = false,
    ) : BackendUnavailable(
            (
                if (applied) {
                    "request partly applied: backend transaction '$txid' applied and a later step failed. "
                } else {
                    ""
                }
            ) +
                when (replay) {
                    // A partly applied request promises exactly-once only under a key,
                    // and convergence, not a repeat, to the rest.
                    WriteReplay.CONVERGES ->
                        if (applied) {
                            "Only an operation that takes an idempotency_key is exactly-once on a retry with " +
                                "the same key; a retry of any other converges rather than repeats: a maintenance " +
                                "task runs its next batch, and any other write lands the same state again " +
                                "(backend transaction '$txid'): $detail"
                        } else {
                            "write outcome unknown: it may or may not have been applied. A retry converges: a " +
                                "commit replays its receipt under the same idempotency_key, a maintenance task " +
                                "runs its next batch, and any other write lands the same state again (backend " +
                                "transaction '$txid'): $detail"
                        }
                    WriteReplay.KEYLESS_COMMIT ->
                        (if (applied) "" else "commit outcome unknown: it may or may not have been applied. ") +
                            "Do not retry it blindly: without an idempotency_key a replay registers the same " +
                            "files a second time. Read the table to learn whether it landed, and send an " +
                            "idempotency_key with every commit so that a retry is exactly-once (backend " +
                            "transaction '$txid'): $detail"
                    WriteReplay.UNCONDITIONAL ->
                        (if (applied) "" else "write outcome unknown: it may or may not have been applied. ") +
                            "Do not retry it blindly: a replay would undo, or be refused by, a write that " +
                            "landed after it. Read the current value to learn whether it landed (backend " +
                            "transaction '$txid'): $detail"
                    WriteReplay.DDL ->
                        (if (applied) "" else "operation outcome unknown: it may or may not have been applied. ") +
                            "Do not retry it blindly: a replay would apply it a second time or be refused as " +
                            "already applied. Read the catalog, namespace, table or view to learn whether it " +
                            "landed (backend transaction '$txid'): $detail"
                },
        ) {
        /** Whether the 503 carries `Retry-After`: a blind replay of the request converges. */
        val replaySafe: Boolean get() = replay == WriteReplay.CONVERGES

        /** The same unknown outcome with the write's own replay class; this one, the client's report, as cause. */
        fun withReplay(replay: WriteReplay): CommitOutcomeUnknown =
            CommitOutcomeUnknown(txid, detail, replay, applied, tokenLapsed).apply {
                initCause(this@CommitOutcomeUnknown)
            }
    }

    /**
     * A commit to a table with the object-prefix layout registered a file
     * the layout does not admit -> HTTP 422 `object_prefix_violation`,
     * naming [table] and `retry: re-prepare`.
     *
     * Its own code rather than a [Validation], because the usual cause is
     * not a malformed request but a writer that does not know the table
     * has the option: one that strips `read_snapshot` (so no DDL arm can
     * tell it the table changed) and writes under the table root. The
     * detail names the expected prefix and up to five offending paths, and
     * the code tells such a writer, without parsing prose, that replaying
     * the payload cannot succeed: it has to re-read the table and write
     * its files again under the prefix.
     *
     * Not a [CommitConflict] subclass: nothing raced the request, and no
     * client should retry it as a conflict.
     */
    class ObjectPrefixViolation(
        detail: String,
        /** Qualified `namespace.table`. */
        val table: String,
    ) : HoglakeException(detail)

    /**
     * A registered path that namespace containment (V33) does not admit:
     * a contained namespace's table writing outside its prefix, or any
     * other table writing inside one. 422 `containment_violation`.
     */
    class ContainmentViolation(
        detail: String,
        /** Qualified `namespace.table`. */
        val table: String,
    ) : HoglakeException(detail)

    /**
     * Marking a namespace contained could not prove, within its time
     * bound, that no other table's file lives under the prefix. 503
     * `containment_unverified`: the namespace is left unmarked.
     */
    class ContainmentUnverified(detail: String) : HoglakeException(detail)

    /**
     * A Hoglite catalog whose tenant manifest records no `data_path`
     * (created before hoglite held the trusted copy) asked for work that
     * acts on object storage: cleanup, compaction or an upload claim. 409
     * `data_path_unverified`: the catalog's row is the only source of its
     * prefix and the row is writable by any tenant writer (#668), so
     * nothing deletes or writes under it until the catalog is recreated.
     * Reads, commits, expiry, retirement and the expired-upload sweep
     * (which only queue removal rows) are unaffected, so the catalog can
     * still be emptied; the API drop takes it only while no removal is
     * queued (a queued one never drains), and otherwise an operator
     * removes it by hand (server/README.md, "Hoglite cleanup").
     */
    class DataPathUnverified(detail: String) : HoglakeException(detail)
}
