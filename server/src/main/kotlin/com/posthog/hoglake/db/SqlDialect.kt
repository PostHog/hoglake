package com.posthog.hoglake.db

import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.hoglite.HogliteConvergedSchema
import java.sql.Timestamp
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Base64
import java.util.UUID
import java.sql.Array as SqlArray

/** Physical database engine backing a [MetadataDb] instance. */
enum class DbEngine {
    POSTGRES,
    SQLITE,
}

/**
 * Sentinel wrapper for a nullable `bigint[]` parameter so callers can pass one
 * typed value across PostgreSQL (bound via JDBC array / `Types.ARRAY`) and
 * SQLite (serialized as JSON text).
 */
internal data class BigintArrayParam(val values: List<Long>?)

/** Sentinel wrapper for a PostgreSQL `text[]` array parameter (for `= ANY(:param)`). */
internal data class StringArrayParam(val values: List<String>)

/**
 * Minimal SQL dialect encapsulating genuine syntax and type-representation
 * differences between PostgreSQL and SQLite on the converged `hog_*` schema.
 *
 * Shared queries use standard SQL with `:named` parameters and call into this
 * interface only for dialect-specific expressions (clocks, intervals, ASCII
 * case folding, row locks, insert-ignore, casts, and array/binary encodings).
 */
sealed interface SqlDialect {
    val engine: DbEngine

    /** Current transaction timestamp expression (`now()` vs fixed-width UTC ISO-8601 millis). */
    fun nowSql(): String

    /** Statement-time clock expression (`clock_timestamp()` vs fixed-width UTC ISO-8601 millis). */
    fun clockNowSql(): String

    /** Timestamp expression for `now() - :<secondsParam> seconds`. */
    fun nowMinusSecondsSql(secondsParam: String): String

    /** Timestamp expression for `now() + :<secondsParam> seconds`. */
    fun nowPlusSecondsSql(secondsParam: String): String

    /** SQL boolean literal (`true`/`false` on PG, `1`/`0` on SQLite). */
    fun boolLit(value: Boolean): String

    /** Bind value for a boolean column. */
    fun bindBool(value: Boolean): Any

    /** Read a boolean value returned from either engine. */
    fun readBool(value: Any?): Boolean

    /** Bind value for a UUID column. */
    fun bindUuid(value: UUID): Any

    /** Read a UUID value returned from either engine. */
    fun readUuid(value: Any?): UUID

    /** Bind value for a timestamp column. */
    fun bindInstant(value: Instant): Any

    /** Read a timestamp value returned from either engine. */
    fun readInstant(value: Any?): Instant

    /** Bind value for a binary column (`bytea` on PG, base64 `TEXT` on SQLite). */
    fun bindBytes(value: ByteArray?): Any?

    /** Read a binary column value (`ByteArray` on PG, base64 `String` on SQLite). */
    fun readBytes(value: Any?): ByteArray?

    /** Bind value for a `bigint[]` column (PostgreSQL array vs SQLite JSON array). */
    fun bindLongList(values: List<Long>?): Any?

    /** Read a `bigint[]` column value. */
    fun readLongList(value: Any?): List<Long>?

    /**
     * ASCII case-folded equality predicate on [column] against `:<param>`,
     * matching the V38/V39 folded-name indexes on both engines.
     */
    fun foldedEquals(
        column: String,
        param: String = "name",
    ): String

    /**
     * Exact-match-first ordering and limit for [com.posthog.hoglake.service.NameResolution],
     * matching both engines' byte-order tie-breaking.
     */
    fun exactFirstOrderBy(
        column: String,
        param: String = "name",
        limit: Int,
    ): String

    /** Row-level exclusive lock clause (` FOR UPDATE` on PG, empty on serial SQLite). */
    fun forUpdate(): String

    /** Row-level shared lock clause (` FOR SHARE` on PG, empty on serial SQLite). */
    fun forShare(): String

    /** Non-blocking row claim clause (` FOR UPDATE SKIP LOCKED` on PG, empty on serial SQLite). */
    fun forUpdateSkipLocked(): String

    /**
     * Prefix for an idempotent insert (`INSERT INTO` on both PG and SQLite).
     * Always pair with [insertIgnoreSuffix] so only the named conflict target is ignored
     * (never `INSERT OR IGNORE`, which would also swallow FK/CHECK/NOT NULL errors on SQLite).
     */
    fun insertIgnorePrefix(): String

    /**
     * Suffix for an idempotent insert (`ON CONFLICT (<conflictTarget>) DO NOTHING` on both PG and SQLite).
     * Always pair with [insertIgnorePrefix].
     */
    fun insertIgnoreSuffix(conflictTarget: String): String

    /** Parameter expression for a JSON column (`CAST(:<param> AS jsonb)` on PG, `:<param>` on SQLite). */
    fun jsonParam(param: String): String

    /** Parameter expression for a timestamp column (`CAST(:<param> AS timestamptz)` on PG, `:<param>` on SQLite). */
    fun timestampParam(param: String): String

    /** UTF-8 byte length expression (`octet_length(expr)` on PG, `length(CAST(expr AS BLOB))` on SQLite). */
    fun byteLength(expr: String): String

    /** Element count of a `bigint[]` / JSON array column, returning 0 for NULL. */
    fun longListLength(expr: String): String

    /** SQL predicate testing whether a binary column holds exactly [byteCount] raw bytes. */
    fun binaryByteLengthEquals(
        expr: String,
        byteCount: Int,
    ): String

    /**
     * SQL boolean predicate testing whether the normalized partition-value tuple
     * of `hog_data_file` aliased [fileAlias] (ordered by `key_index`) equals any
     * tuple in the JSON array of string-or-null arrays bound at `:[tuplesParam]`.
     */
    fun filePartitionTupleInJsonArray(
        fileAlias: String,
        tuplesParam: String,
    ): String
}

/** PostgreSQL implementation of [SqlDialect]. */
object PostgresSqlDialect : SqlDialect {
    override val engine: DbEngine = DbEngine.POSTGRES

    override fun nowSql(): String = "now()"

    override fun clockNowSql(): String = "clock_timestamp()"

    override fun nowMinusSecondsSql(secondsParam: String): String = "(now() - make_interval(secs => :$secondsParam))"

    override fun nowPlusSecondsSql(secondsParam: String): String = "(now() + make_interval(secs => :$secondsParam))"

    override fun boolLit(value: Boolean): String = if (value) "true" else "false"

    override fun bindBool(value: Boolean): Any = value

    override fun readBool(value: Any?): Boolean =
        when (value) {
            is Boolean -> value
            is Number -> value.toLong() != 0L
            else -> throw IllegalStateException("expected boolean, got $value")
        }

    override fun bindUuid(value: UUID): Any = value

    override fun readUuid(value: Any?): UUID =
        when (value) {
            is UUID -> value
            is String -> UUID.fromString(value)
            else -> throw IllegalStateException("expected UUID, got $value")
        }

    override fun bindInstant(value: Instant): Any = OffsetDateTime.ofInstant(value, ZoneOffset.UTC)

    override fun readInstant(value: Any?): Instant =
        when (value) {
            is Instant -> value
            is OffsetDateTime -> value.toInstant()
            is Timestamp -> value.toInstant()
            is String -> Instant.parse(value)
            else -> throw IllegalStateException("expected timestamp, got $value")
        }

    override fun bindBytes(value: ByteArray?): Any? = value

    override fun readBytes(value: Any?): ByteArray? =
        when (value) {
            null -> null
            is ByteArray -> value
            else -> throw IllegalStateException("expected bytea, got ${value::class.java.name}")
        }

    override fun bindLongList(values: List<Long>?): Any = BigintArrayParam(values)

    override fun readLongList(value: Any?): List<Long>? =
        when (value) {
            null -> null
            is SqlArray -> (value.array as Array<*>).map { (it as Number).toLong() }
            is Array<*> -> value.map { (it as Number).toLong() }
            is List<*> -> value.map { (it as Number).toLong() }
            else -> throw IllegalStateException("expected bigint[], got ${value::class.java.name}")
        }

    override fun foldedEquals(
        column: String,
        param: String,
    ): String = "lower($column COLLATE \"C\") = lower(CAST(:$param AS text) COLLATE \"C\")"

    override fun exactFirstOrderBy(
        column: String,
        param: String,
        limit: Int,
    ): String = "ORDER BY ($column = :$param) DESC, $column COLLATE \"C\" LIMIT $limit"

    override fun forUpdate(): String = " FOR UPDATE"

    override fun forShare(): String = " FOR SHARE"

    override fun forUpdateSkipLocked(): String = " FOR UPDATE SKIP LOCKED"

    override fun insertIgnorePrefix(): String = "INSERT INTO"

    override fun insertIgnoreSuffix(conflictTarget: String): String = "ON CONFLICT ($conflictTarget) DO NOTHING"

    override fun jsonParam(param: String): String = "CAST(:$param AS jsonb)"

    override fun timestampParam(param: String): String = "CAST(:$param AS timestamptz)"

    override fun byteLength(expr: String): String = "octet_length($expr)"

    override fun longListLength(expr: String): String = "COALESCE(cardinality($expr), 0)"

    override fun binaryByteLengthEquals(
        expr: String,
        byteCount: Int,
    ): String {
        require(byteCount >= 0) { "byteCount must be >= 0 (got $byteCount)" }
        return "octet_length($expr) = $byteCount"
    }

    override fun filePartitionTupleInJsonArray(
        fileAlias: String,
        tuplesParam: String,
    ): String =
        "(SELECT jsonb_agg(v.value ORDER BY v.key_index) " +
            "FROM hog_file_partition_value v " +
            "WHERE v.catalog_id = $fileAlias.catalog_id AND v.data_file_id = $fileAlias.data_file_id) " +
            "IN (SELECT jsonb_array_elements(CAST(:$tuplesParam AS jsonb)))"
}

/** SQLite / Hoglite implementation of [SqlDialect]. */
object SqliteSqlDialect : SqlDialect {
    private val json: ObjectMapper = jacksonObjectMapper()
    private val longListType = object : TypeReference<List<Long>>() {}

    override val engine: DbEngine = DbEngine.SQLITE

    override fun nowSql(): String = HogliteConvergedSchema.NOW_SQL

    override fun clockNowSql(): String = HogliteConvergedSchema.NOW_SQL

    override fun nowMinusSecondsSql(secondsParam: String): String =
        "strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || CAST(:$secondsParam AS TEXT) || ' seconds')"

    override fun nowPlusSecondsSql(secondsParam: String): String =
        "strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+' || CAST(:$secondsParam AS TEXT) || ' seconds')"

    override fun boolLit(value: Boolean): String = if (value) "1" else "0"

    override fun bindBool(value: Boolean): Any = if (value) 1L else 0L

    override fun readBool(value: Any?): Boolean =
        when (value) {
            is Boolean -> value
            is Number -> value.toLong() != 0L
            else -> throw IllegalStateException("expected integer/boolean, got $value")
        }

    override fun bindUuid(value: UUID): Any = value.toString()

    override fun readUuid(value: Any?): UUID =
        when (value) {
            is UUID -> value
            is String -> UUID.fromString(value)
            else -> throw IllegalStateException("expected UUID string, got $value")
        }

    override fun bindInstant(value: Instant): Any = HogliteConvergedSchema.fmt(value)

    override fun readInstant(value: Any?): Instant =
        when (value) {
            is Instant -> value
            is String -> HogliteConvergedSchema.parse(value)
            else -> throw IllegalStateException("expected ISO-8601 timestamp string, got $value")
        }

    /**
     * Binary columns on SQLite are stored as base64 `TEXT` rather than raw
     * `BLOB` because hoglite's JSON wire format decodes `[]byte` values via
     * Go string conversion (which is UTF-8 lossy for arbitrary binary bounds).
     */
    override fun bindBytes(value: ByteArray?): Any? = value?.let { Base64.getEncoder().encodeToString(it) }

    override fun readBytes(value: Any?): ByteArray? =
        when (value) {
            null -> null
            is ByteArray -> value
            is String -> Base64.getDecoder().decode(value)
            else -> throw IllegalStateException("expected base64 string, got ${value::class.java.name}")
        }

    override fun bindLongList(values: List<Long>?): Any? = values?.let { json.writeValueAsString(it) }

    override fun readLongList(value: Any?): List<Long>? =
        when (value) {
            null -> null
            is String -> json.readValue(value, longListType)
            is List<*> -> value.map { (it as Number).toLong() }
            else -> throw IllegalStateException("expected JSON bigint array, got ${value::class.java.name}")
        }

    override fun foldedEquals(
        column: String,
        param: String,
    ): String = "$column COLLATE NOCASE = :$param"

    override fun exactFirstOrderBy(
        column: String,
        param: String,
        limit: Int,
    ): String = "ORDER BY ($column = :$param) DESC, $column COLLATE BINARY LIMIT $limit"

    override fun forUpdate(): String = ""

    override fun forShare(): String = ""

    override fun forUpdateSkipLocked(): String = ""

    override fun insertIgnorePrefix(): String = "INSERT INTO"

    override fun insertIgnoreSuffix(conflictTarget: String): String = "ON CONFLICT ($conflictTarget) DO NOTHING"

    override fun jsonParam(param: String): String = ":$param"

    override fun timestampParam(param: String): String = ":$param"

    override fun byteLength(expr: String): String = "length(CAST($expr AS BLOB))"

    override fun longListLength(expr: String): String = "COALESCE(json_array_length($expr), 0)"

    /**
     * Binary values on SQLite are base64-encoded TEXT. Match the exact encoded
     * length AND exact trailing `=` padding count for [byteCount] raw bytes.
     */
    override fun binaryByteLengthEquals(
        expr: String,
        byteCount: Int,
    ): String {
        require(byteCount >= 0) { "byteCount must be >= 0 (got $byteCount)" }
        if (byteCount == 0) return "length($expr) = 0"
        val encodedLen = ((byteCount + 2) / 3) * 4
        val pad = (3 - (byteCount % 3)) % 3
        return when (pad) {
            0 -> "(length($expr) = $encodedLen AND substr($expr, $encodedLen, 1) != '=')"
            1 ->
                "(length($expr) = $encodedLen AND substr($expr, $encodedLen, 1) = '=' " +
                    "AND substr($expr, ${encodedLen - 1}, 1) != '=')"
            else -> "(length($expr) = $encodedLen AND substr($expr, ${encodedLen - 1}, 2) = '==')"
        }
    }

    override fun filePartitionTupleInJsonArray(
        fileAlias: String,
        tuplesParam: String,
    ): String =
        "EXISTS (" +
            "SELECT 1 FROM json_each(:$tuplesParam) jt " +
            "WHERE (SELECT COUNT(*) FROM hog_file_partition_value v " +
            "JOIN json_each(jt.value) je ON CAST(je.key AS INTEGER) = v.key_index " +
            "WHERE v.catalog_id = $fileAlias.catalog_id " +
            "AND v.data_file_id = $fileAlias.data_file_id " +
            "AND v.value IS je.value) = json_array_length(jt.value) " +
            "AND (SELECT COUNT(*) FROM hog_file_partition_value v " +
            "WHERE v.catalog_id = $fileAlias.catalog_id " +
            "AND v.data_file_id = $fileAlias.data_file_id) = json_array_length(jt.value)" +
            ")"
}
