package com.posthog.hoglake.db

import com.posthog.hoglake.hoglite.HogliteClient
import com.posthog.hoglake.hoglite.HogliteGuardFailure
import com.posthog.hoglake.hoglite.HogliteMigrations
import com.posthog.hoglake.hoglite.HogliteQueryResult
import com.posthog.hoglake.hoglite.HogliteRejected
import com.posthog.hoglake.hoglite.HogliteStatement
import com.posthog.hoglake.hoglite.HogliteTenantResolver
import com.posthog.hoglake.hoglite.HogliteTx
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.persistence.bindBigintArrayOrNull
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.jdbi.v3.core.statement.SqlStatement
import org.jdbi.v3.core.statement.UnableToExecuteStatementException
import org.jdbi.v3.core.transaction.TransactionIsolationLevel
import java.sql.ResultSet
import java.sql.Types
import java.time.Instant
import java.util.UUID

/**
 * Explicit SQL null with a JDBC type hint for PostgreSQL statements where a
 * parameter's type cannot be inferred from context (e.g. `(:x IS NULL OR ...)`).
 * On SQLite this binds as plain SQL `NULL`.
 */
data class TypedNull(val sqlType: Int) {
    companion object {
        val BIGINT = TypedNull(Types.BIGINT)
        val INTEGER = TypedNull(Types.INTEGER)
        val VARCHAR = TypedNull(Types.VARCHAR)
        val BOOLEAN = TypedNull(Types.BOOLEAN)
        val TIMESTAMP = TypedNull(Types.TIMESTAMP_WITH_TIMEZONE)
        val BINARY = TypedNull(Types.BINARY)
        val UUID = TypedNull(Types.OTHER)
    }
}

/** One row returned from a [MetadataResult], with dialect-aware typed accessors. */
class MetadataRow(
    private val values: List<Any?>,
    private val columnIndex: Map<String, Int>,
    private val dialect: SqlDialect,
) {
    val size: Int get() = values.size

    operator fun get(index: Int): Any? = values[index]

    operator fun get(column: String): Any? = values[indexOf(column)]

    fun long(index: Int): Long =
        when (val v = values[index]) {
            is Number -> v.toLong()
            else -> throw IllegalStateException("expected number at column $index, got $v")
        }

    fun long(column: String): Long = long(indexOf(column))

    fun longOrNull(index: Int): Long? =
        when (val v = values[index]) {
            null -> null
            is Number -> v.toLong()
            else -> throw IllegalStateException("expected nullable number at column $index, got $v")
        }

    fun longOrNull(column: String): Long? = longOrNull(indexOf(column))

    fun int(index: Int): Int = long(index).toInt()

    fun int(column: String): Int = long(column).toInt()

    fun intOrNull(index: Int): Int? = longOrNull(index)?.toInt()

    fun intOrNull(column: String): Int? = longOrNull(column)?.toInt()

    fun string(index: Int): String =
        values[index]?.toString() ?: throw IllegalStateException("expected string at column $index, got null")

    fun string(column: String): String = string(indexOf(column))

    fun stringOrNull(index: Int): String? = values[index]?.toString()

    fun stringOrNull(column: String): String? = stringOrNull(indexOf(column))

    fun bool(index: Int): Boolean = dialect.readBool(values[index])

    fun bool(column: String): Boolean = bool(indexOf(column))

    fun uuid(index: Int): UUID = dialect.readUuid(values[index])

    fun uuid(column: String): UUID = uuid(indexOf(column))

    fun uuidOrNull(index: Int): UUID? = values[index]?.let { dialect.readUuid(it) }

    fun uuidOrNull(column: String): UUID? = uuidOrNull(indexOf(column))

    fun instant(index: Int): Instant = dialect.readInstant(values[index])

    fun instant(column: String): Instant = instant(indexOf(column))

    fun instantOrNull(index: Int): Instant? = values[index]?.let { dialect.readInstant(it) }

    fun instantOrNull(column: String): Instant? = instantOrNull(indexOf(column))

    fun bytesOrNull(index: Int): ByteArray? = dialect.readBytes(values[index])

    fun bytesOrNull(column: String): ByteArray? = bytesOrNull(indexOf(column))

    fun longListOrNull(index: Int): List<Long>? = dialect.readLongList(values[index])

    fun longListOrNull(column: String): List<Long>? = longListOrNull(indexOf(column))

    private fun indexOf(column: String): Int =
        columnIndex[column.lowercase()]
            ?: throw IllegalArgumentException("column '$column' not in result columns ${columnIndex.keys}")
}

/** Result of one SQL statement executed through [MetadataDb]. */
class MetadataResult(
    val cols: List<String>,
    val rows: List<MetadataRow>,
    val affected: Long,
) {
    fun firstRow(): MetadataRow? = rows.firstOrNull()

    fun singleRow(): MetadataRow {
        check(rows.size == 1) { "expected 1 row, got ${rows.size}" }
        return rows[0]
    }

    companion object {
        fun fromRaw(
            cols: List<String>,
            rawRows: List<List<Any?>>,
            affected: Long,
            dialect: SqlDialect,
        ): MetadataResult {
            val indexMap =
                buildMap(cols.size) {
                    cols.forEachIndexed { idx, col -> putIfAbsent(col.lowercase(), idx) }
                }
            val mapped = rawRows.map { MetadataRow(it, indexMap, dialect) }
            return MetadataResult(cols, mapped, affected)
        }

        fun affectedOnly(count: Long): MetadataResult = MetadataResult(emptyList(), emptyList(), count)
    }
}

/** Compiled positional SQL (`?`) + ordered arguments for engines without named parameters. */
internal data class PositionalSql(
    val sql: String,
    val args: List<Any?>,
)

/**
 * Compiles JDBI-style `:named` parameter SQL into positional `?` placeholders
 * while respecting single-quoted literals, double-quoted and backtick-quoted
 * identifiers, SQL comments (`--` and `/* */`), and PostgreSQL `::` casts.
 *
 * Fails with [IllegalArgumentException] on input it does not support rather
 * than binding something else: a `:name` missing from the parameters, a
 * parameter the statement never names (JDBI refuses the same on
 * PostgreSQL), a collection or array value (one `?` binds one value; use
 * [BigintArrayParam] for an array column), and a bare `?` placeholder.
 */
internal object NamedSql {
    fun compilePositional(
        sql: String,
        params: Map<String, Any?>,
    ): PositionalSql {
        val out = StringBuilder(sql.length)
        val args = mutableListOf<Any?>()
        val used = HashSet<String>()
        var i = 0
        val n = sql.length
        while (i < n) {
            val c = sql[i]
            when {
                // Single-quoted string literal (handles escaped '' pairs).
                c == '\'' -> {
                    out.append(c)
                    i++
                    while (i < n) {
                        val sc = sql[i]
                        out.append(sc)
                        i++
                        if (sc == '\'') {
                            if (i < n && sql[i] == '\'') {
                                out.append('\'')
                                i++
                            } else {
                                break
                            }
                        }
                    }
                }
                // Double-quoted or backtick-quoted identifier (handles escaped "" / `` pairs).
                c == '"' || c == '`' -> {
                    out.append(c)
                    i++
                    while (i < n) {
                        val dc = sql[i]
                        out.append(dc)
                        i++
                        if (dc == c) {
                            if (i < n && sql[i] == c) {
                                out.append(c)
                                i++
                            } else {
                                break
                            }
                        }
                    }
                }
                // Line comment (-- ... \n).
                c == '-' && i + 1 < n && sql[i + 1] == '-' -> {
                    while (i < n && sql[i] != '\n') {
                        out.append(sql[i])
                        i++
                    }
                }
                // Block comment (/* ... */).
                c == '/' && i + 1 < n && sql[i + 1] == '*' -> {
                    out.append("/*")
                    i += 2
                    while (i < n) {
                        if (sql[i] == '*' && i + 1 < n && sql[i + 1] == '/') {
                            out.append("*/")
                            i += 2
                            break
                        }
                        out.append(sql[i])
                        i++
                    }
                }
                // PostgreSQL type cast (::type) — never a named parameter.
                c == ':' && i + 1 < n && sql[i + 1] == ':' -> {
                    out.append("::")
                    i += 2
                }
                // Named parameter (:ident).
                c == ':' && i + 1 < n && isParamStart(sql[i + 1]) -> {
                    var j = i + 2
                    while (j < n && isParamPart(sql[j])) j++
                    val name = sql.substring(i + 1, j)
                    if (!params.containsKey(name)) {
                        throw IllegalArgumentException("missing SQL parameter ':$name' in statement: $sql")
                    }
                    val value = params[name]
                    if (value is Collection<*> || value is Array<*> || isPrimitiveArray(value)) {
                        throw IllegalArgumentException(
                            "SQL parameter ':$name' is a collection or array, which binds as one value; " +
                                "expand it into one parameter per element: $sql",
                        )
                    }
                    used += name
                    out.append('?')
                    args += unwrapSqliteArg(value)
                    i = j
                }
                c == '?' ->
                    throw IllegalArgumentException("bare '?' placeholder; name every parameter: $sql")
                else -> {
                    out.append(c)
                    i++
                }
            }
        }
        val unused = params.keys - used
        if (unused.isNotEmpty()) {
            throw IllegalArgumentException(
                "SQL parameter(s) ${unused.sorted().joinToString { ":$it" }} not named in statement: $sql",
            )
        }
        return PositionalSql(out.toString(), args)
    }

    /** A primitive array other than [ByteArray], which binds as one BLOB. */
    private fun isPrimitiveArray(value: Any?): Boolean =
        value is LongArray || value is IntArray || value is ShortArray ||
            value is DoubleArray || value is FloatArray || value is BooleanArray || value is CharArray

    private fun isParamStart(c: Char): Boolean = c == '_' || c in 'a'..'z' || c in 'A'..'Z'

    private fun isParamPart(c: Char): Boolean = isParamStart(c) || c in '0'..'9'

    private fun unwrapSqliteArg(value: Any?): Any? =
        when (value) {
            null, is TypedNull -> null
            is Boolean -> if (value) 1L else 0L
            is Int -> value.toLong()
            is Short -> value.toLong()
            is Byte -> value.toLong()
            is UUID -> value.toString()
            is Instant -> SqliteSqlDialect.bindInstant(value)
            is ByteArray -> SqliteSqlDialect.bindBytes(value)
            is BigintArrayParam -> SqliteSqlDialect.bindLongList(value.values)
            else -> value
        }
}

/** One statement inside a [MetadataTxBuilder] batch. */
internal data class MetadataStatement(
    val sql: String,
    val params: Map<String, Any?>,
    val returnsRows: Boolean,
    val expectAffected: Long? = null,
    val expectScalarInt: Long? = null,
    val onGuardFailure: (() -> HoglakeException)? = null,
)

/**
 * Consistent multi-SELECT snapshot batch builder.
 *
 * Every statement must be a plain `SELECT` query (no leading `WITH` CTEs or
 * DML) so execution is identical across PostgreSQL `REPEATABLE READ` and
 * Hoglite single-snapshot `readTx` batches regardless of batch size.
 */
class MetadataReadBatch {
    internal val statements = mutableListOf<MetadataStatement>()

    fun query(
        sql: String,
        params: Map<String, Any?> = emptyMap(),
    ): Int {
        val normalized = normalizePlainSelect(sql)
        statements += MetadataStatement(sql = normalized, params = params, returnsRows = true)
        return statements.lastIndex
    }

    val size: Int get() = statements.size
}

private val PLAIN_SELECT_PREFIX = Regex("^\\s*SELECT\\s+", RegexOption.IGNORE_CASE)

/** Validate and normalize a plain `SELECT` statement consistently across engines and batch sizes. */
internal fun normalizePlainSelect(sql: String): String {
    val match = PLAIN_SELECT_PREFIX.find(sql)
    require(match != null) {
        "MetadataDb read statements must begin with a plain SELECT (CTEs and DML are not permitted): $sql"
    }
    return "SELECT " + sql.substring(match.range.last + 1)
}

/**
 * Atomic, guarded write-transaction batch builder.
 *
 * On PostgreSQL each statement executes in order inside one JDBI transaction,
 * rolling back and throwing [onFailure] immediately if a guard fails.
 * On Hoglite all statements are sent in one atomic `/v1/t/{tid}/tx` request
 * with declarative `expect_affected` / `expect_scalar_int` guards and exact
 * `txid` idempotency.
 */
class MetadataTxBuilder {
    internal val statements = mutableListOf<MetadataStatement>()

    val size: Int get() = statements.size

    /** Execute a DML statement (INSERT/UPDATE/DELETE) without returning rows. */
    fun execute(
        sql: String,
        params: Map<String, Any?> = emptyMap(),
    ): Int {
        statements += MetadataStatement(sql = sql, params = params, returnsRows = false)
        return statements.lastIndex
    }

    /** Execute a statement that returns rows (SELECT, or INSERT/UPDATE ... RETURNING). */
    fun query(
        sql: String,
        params: Map<String, Any?> = emptyMap(),
    ): Int {
        statements += MetadataStatement(sql = sql, params = params, returnsRows = true)
        return statements.lastIndex
    }

    /** DML statement that must affect exactly [expected] rows, else abort with [onFailure]. */
    fun expectAffected(
        expected: Long,
        sql: String,
        params: Map<String, Any?> = emptyMap(),
        onFailure: () -> HoglakeException,
    ): Int {
        statements +=
            MetadataStatement(
                sql = sql,
                params = params,
                returnsRows = false,
                expectAffected = expected,
                onGuardFailure = onFailure,
            )
        return statements.lastIndex
    }

    /** Shorthand for [expectAffected] with `expected = 1`. */
    fun affectOne(
        sql: String,
        params: Map<String, Any?> = emptyMap(),
        onFailure: () -> HoglakeException,
    ): Int = expectAffected(1L, sql, params, onFailure)

    /** Scalar SELECT whose first column of the first row must equal [expected], else abort with [onFailure]. */
    fun expectScalarInt(
        expected: Long,
        sql: String,
        params: Map<String, Any?> = emptyMap(),
        onFailure: () -> HoglakeException,
    ): Int {
        statements +=
            MetadataStatement(
                sql = sql,
                params = params,
                returnsRows = true,
                expectScalarInt = expected,
                onGuardFailure = onFailure,
            )
        return statements.lastIndex
    }

    /** Guard that a `SELECT COUNT(*)` returns 0. */
    fun expectZero(
        sql: String,
        params: Map<String, Any?> = emptyMap(),
        onFailure: () -> HoglakeException,
    ): Int = expectScalarInt(0L, sql, params, onFailure)

    /** Guard that a `SELECT COUNT(*)` returns 1. */
    fun expectOne(
        sql: String,
        params: Map<String, Any?> = emptyMap(),
        onFailure: () -> HoglakeException,
    ): Int = expectScalarInt(1L, sql, params, onFailure)
}

/**
 * Minimal database seam shared by PostgreSQL and Hoglite (SQLite) on the
 * converged `hog_*` schema.
 *
 * Shared SQL scopes its rows by `catalog_id`, bound from [resolveCatalogId]
 * (the catalog's numeric identity on PostgreSQL, `1L` inside every
 * single-tenant Hoglite SQLite database), so the same SQL queries and guarded
 * write batches execute on both engines with zero duplicated domain logic.
 */
interface MetadataDb {
    val dialect: SqlDialect

    /** Resolve a catalog's numeric id (`hog_catalog.catalog_id` on PG, `1L` on single-tenant SQLite). */
    fun resolveCatalogId(catalog: String): Long

    /**
     * Run a multi-statement operation under one backend admission scope (for
     * example, holding one Hoglite request permit across a paged sweep).
     * Default is a pass-through.
     */
    fun <T> inOperation(
        catalog: String,
        description: String,
        block: () -> T,
    ): T = block()

    /** Execute a single read query against [catalog]. */
    fun query(
        catalog: String,
        sql: String,
        params: Map<String, Any?> = emptyMap(),
    ): MetadataResult

    /** Execute multiple read queries in one consistent snapshot against [catalog]. */
    fun readBatch(
        catalog: String,
        block: MetadataReadBatch.() -> Unit,
    ): List<MetadataResult>

    /**
     * Execute an atomic, guarded batch of writes (and optional readbacks) against [catalog].
     *
     * [txidPrefix] prefixes the Hoglite transaction id (a fresh one per call, so a
     * lost answer surfaces as `CommitOutcomeUnknown`); [replay] classifies retry
     * safety on such an ambiguous outcome. [fenced] prepends the catalog name guard
     * and drop fence on Hoglite (PostgreSQL ignores it); `false` skips only those,
     * never [HogliteMetadataDb]'s schema gate.
     */
    fun writeBatch(
        catalog: String,
        txidPrefix: String,
        replay: WriteReplay = WriteReplay.CONVERGES,
        fenced: Boolean = true,
        commitLock: CommitLockPath? = null,
        block: MetadataTxBuilder.() -> Unit,
    ): List<MetadataResult>
}

/**
 * PostgreSQL [MetadataDb] backed by JDBI.
 *
 * Uses `REPEATABLE READ` for multi-statement read batches (matching SQLite's
 * consistent read transaction) and standard JDBI transactions for write batches.
 */
class PostgresMetadataDb(
    private val jdbi: Jdbi,
) : MetadataDb {
    override val dialect: SqlDialect = PostgresSqlDialect

    override fun resolveCatalogId(catalog: String): Long =
        jdbi.withHandleUnchecked { h -> CatalogRepo.require(h, catalog).catalogId }

    override fun query(
        catalog: String,
        sql: String,
        params: Map<String, Any?>,
    ): MetadataResult {
        val normalized = normalizePlainSelect(sql)
        return jdbi.withHandleUnchecked { h -> executeQuery(h, normalized, params) }
    }

    override fun readBatch(
        catalog: String,
        block: MetadataReadBatch.() -> Unit,
    ): List<MetadataResult> {
        val batch = MetadataReadBatch().apply(block)
        require(batch.size > 0) { "readBatch requires at least one statement" }
        return jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ) { h ->
            batch.statements.map { st -> executeQuery(h, st.sql, st.params) }
        }
    }

    override fun writeBatch(
        catalog: String,
        txidPrefix: String,
        replay: WriteReplay,
        fenced: Boolean,
        commitLock: CommitLockPath?,
        block: MetadataTxBuilder.() -> Unit,
    ): List<MetadataResult> {
        val tx = MetadataTxBuilder().apply(block)
        require(tx.size > 0) { "writeBatch requires at least one statement" }
        return try {
            jdbi.inTransactionUnchecked { h ->
                if (commitLock != null) {
                    val cat = CatalogRepo.require(h, catalog)
                    acquireCommitLock(h, cat.catalogId, cat.name, commitLock)
                }
                executeTxOnHandle(h, tx)
            }
        } catch (e: UnableToExecuteStatementException) {
            if (Pg.isCatalogForeignKeyViolation(e)) {
                throw HoglakeException.NotFound("catalog '$catalog'")
            }
            throw e
        }
    }

    private fun acquireCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
        path: CommitLockPath,
    ) {
        when (path) {
            CommitLockPath.DDL -> acquireDdlCommitLock(handle, catalogId, catalog)
            CommitLockPath.DROP -> acquireDropCommitLock(handle, catalogId, catalog)
            else -> throw UnsupportedOperationException("MetadataDb commit lock path not yet wired: $path")
        }
    }

    private fun acquireDdlCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.DDL)

    private fun acquireDropCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.DROP)

    /**
     * Execute a [MetadataTxBuilder] on an already-open JDBI [Handle] (for callers
     * that already hold a transaction or advisory lock).
     */
    internal fun executeTxOnHandle(
        handle: Handle,
        tx: MetadataTxBuilder,
    ): List<MetadataResult> =
        tx.statements.map { st ->
            if (st.returnsRows) {
                val res = executeQuery(handle, st.sql, st.params)
                val expected = st.expectScalarInt
                if (expected != null) {
                    // A PostgreSQL boolean reads as 1/0, the integer SQLite answers for the same
                    // predicate, so one guard passes or fails alike on both engines.
                    val actual =
                        when (val v = res.firstRow()?.get(0)) {
                            is Boolean -> if (v) 1L else 0L
                            is Number -> v.toLong()
                            else -> null
                        }
                    if (actual != expected) {
                        throw (
                            st.onGuardFailure?.invoke()
                                ?: IllegalStateException("scalar guard failed: expected $expected, got $actual")
                        )
                    }
                }
                res
            } else {
                val affected = executeUpdate(handle, st.sql, st.params)
                val expected = st.expectAffected
                if (expected != null && affected != expected) {
                    throw (
                        st.onGuardFailure?.invoke()
                            ?: IllegalStateException("affected guard failed: expected $expected, got $affected")
                    )
                }
                MetadataResult.affectedOnly(affected)
            }
        }

    private fun executeQuery(
        handle: Handle,
        sql: String,
        params: Map<String, Any?>,
    ): MetadataResult {
        val query = handle.createQuery(sql)
        bindParams(query, params)
        return query.execute { stmtSupplier, _ ->
            val ps = stmtSupplier.get()
            ps.resultSet.use { rs -> readResultSet(rs) }
        }
    }

    private fun executeUpdate(
        handle: Handle,
        sql: String,
        params: Map<String, Any?>,
    ): Long {
        val update = handle.createUpdate(sql)
        bindParams(update, params)
        return update.execute().toLong()
    }

    private fun <T : SqlStatement<T>> bindParams(
        statement: T,
        params: Map<String, Any?>,
    ) {
        for ((name, value) in params) {
            when (value) {
                null -> statement.bindNull(name, Types.OTHER)
                is TypedNull -> statement.bindNull(name, value.sqlType)
                is BigintArrayParam -> statement.bindBigintArrayOrNull(name, value.values)
                is StringArrayParam -> statement.bindArray(name, String::class.java, value.values)
                is Instant -> statement.bind(name, PostgresSqlDialect.bindInstant(value))
                else -> statement.bind(name, value)
            }
        }
    }

    private fun readResultSet(rs: ResultSet): MetadataResult {
        val meta = rs.metaData
        val count = meta.columnCount
        val cols = List(count) { i -> meta.getColumnLabel(i + 1) }
        val rows = mutableListOf<List<Any?>>()
        while (rs.next()) {
            val row = ArrayList<Any?>(count)
            for (i in 1..count) {
                row += rs.getObject(i)
            }
            rows += row
        }
        return MetadataResult.fromRaw(cols, rows, affected = 0L, dialect = dialect)
    }
}

/**
 * Hoglite (SQLite) [MetadataDb] backed directly by [HogliteClient] over
 * `/query` and `/tx`.
 *
 * Single-tenant catalogs always use `catalog_id = 1L` on the converged `hog_*`
 * schema. Every read, single or batched, runs as one `client.readTx` snapshot,
 * and every write batch executes in one atomic `/v1/t/{tid}/tx` with
 * declarative `expect_affected` / `expect_scalar_int` guards.
 *
 * Every read batch and every write batch (fenced or not) opens with the
 * SCHEMA GATE: `hog_schema_migrations` must stand at
 * [HogliteMigrations.LATEST_VERSION] in the same snapshot or transaction as
 * the statements it guards. A legacy tenant (no ledger), one being migrated
 * (the `hog_*` tables exist and are partly copied, but no version is
 * recorded) and one at a newer version are refused with
 * [HoglakeException.BackendUnavailable], before any caller statement's answer
 * is used or any write applies: a mid-migration read would answer from a
 * partial copy, and a write would land rows the migration's parity check
 * then refuses forever.
 */
class HogliteMetadataDb(
    private val client: HogliteClient,
    private val tenants: HogliteTenantResolver,
) : MetadataDb {
    override val dialect: SqlDialect = SqliteSqlDialect

    override fun resolveCatalogId(catalog: String): Long = SINGLE_TENANT_CATALOG_ID

    override fun <T> inOperation(
        catalog: String,
        description: String,
        block: () -> T,
    ): T = client.underRequestPermit("$description on catalog '$catalog'", block)

    override fun query(
        catalog: String,
        sql: String,
        params: Map<String, Any?>,
    ): MetadataResult = readBatch(catalog) { query(sql, params) }.single()

    override fun readBatch(
        catalog: String,
        block: MetadataReadBatch.() -> Unit,
    ): List<MetadataResult> {
        val batch = MetadataReadBatch().apply(block)
        require(batch.size > 0) { "readBatch requires at least one statement" }
        return client.underRequestPermit("read batch on catalog '$catalog'") {
            val tenant = tenants.tenantFor(catalog)
            val callerStatements =
                batch.statements.map { st ->
                    val compiled = NamedSql.compilePositional(st.sql, st.params)
                    HogliteStatement(compiled.sql, compiled.args)
                }
            val guarded =
                listOf(
                    HogliteStatement(SCHEMA_VERSION_SQL),
                    HogliteStatement(CATALOG_NAME_GUARD_SQL, listOf(catalog)),
                ) + callerStatements
            val raw =
                try {
                    client.readTx(tenant, guarded)
                } catch (r: HogliteRejected) {
                    throw mapRejection(catalog, r)
                }
            val version = (raw[0].firstRow()?.get(0) as? Number)?.toLong()
            if (version != HogliteMigrations.LATEST_VERSION) {
                throw schemaNotCurrent(catalog, version)
            }
            val matchedCatalog = (raw[1].firstRow()?.get(0) as? Number)?.toLong() == 1L
            if (!matchedCatalog) {
                throw HoglakeException.NotFound("catalog '$catalog'")
            }
            raw.subList(READ_GUARD_STATEMENTS, raw.size).map { it.toMetadataResult() }
        }
    }

    override fun writeBatch(
        catalog: String,
        txidPrefix: String,
        replay: WriteReplay,
        fenced: Boolean,
        commitLock: CommitLockPath?,
        block: MetadataTxBuilder.() -> Unit,
    ): List<MetadataResult> {
        val tx = MetadataTxBuilder().apply(block)
        require(tx.size > 0) { "writeBatch requires at least one statement" }
        return client.underRequestPermit("write batch on catalog '$catalog'") {
            val tenant = tenants.tenantFor(catalog)
            val hogliteTx = HogliteTx()
            for (st in tx.statements) {
                val compiled = NamedSql.compilePositional(st.sql, st.params)
                when {
                    st.expectAffected != null ->
                        hogliteTx.affectExactly(
                            st.expectAffected,
                            compiled.sql,
                            *compiled.args.toTypedArray(),
                            failure =
                                st.onGuardFailure
                                    ?: {
                                        HoglakeException.CommitConflict(
                                            "affected guard failed: expected ${st.expectAffected}",
                                        )
                                    },
                        )
                    st.expectScalarInt != null ->
                        hogliteTx.expectScalar(
                            st.expectScalarInt,
                            compiled.sql,
                            *compiled.args.toTypedArray(),
                            failure =
                                st.onGuardFailure
                                    ?: {
                                        HoglakeException.CommitConflict(
                                            "scalar guard failed: expected ${st.expectScalarInt}",
                                        )
                                    },
                        )
                    else -> hogliteTx.add(compiled.sql, *compiled.args.toTypedArray())
                }
            }
            val gate = HogliteStatement(SCHEMA_VERSION_SQL, expectScalarInt = HogliteMigrations.LATEST_VERSION)
            val statements =
                if (fenced) {
                    listOf(
                        gate,
                        HogliteStatement(CATALOG_NAME_GUARD_SQL, listOf(catalog), expectScalarInt = 1L),
                        HogliteStatement(CATALOG_DROP_FENCE_SQL, emptyList(), expectScalarInt = 1L),
                    ) + hogliteTx.statements()
                } else {
                    listOf(gate) + hogliteTx.statements()
                }
            val prefixed = if (fenced) FENCED_WRITE_GUARD_STATEMENTS else 1
            val txid = "$txidPrefix-${UUID.randomUUID()}"
            val raw =
                try {
                    client.tx(tenant, txid, null, statements)
                } catch (g: HogliteGuardFailure) {
                    when {
                        g.statementIndex == 0 -> throw schemaNotCurrent(catalog, null)
                        fenced && g.statementIndex == 1 -> throw HoglakeException.NotFound("catalog '$catalog'")
                        fenced && g.statementIndex == 2 ->
                            throw HoglakeException.NotFound("catalog '$catalog' (it is being dropped)")
                    }
                    throw hogliteTx.classify(
                        HogliteGuardFailure(g.statementIndex - prefixed, g.message ?: "guard failed"),
                    )
                } catch (r: HogliteRejected) {
                    throw mapRejection(catalog, r)
                } catch (u: HoglakeException.CommitOutcomeUnknown) {
                    if (replay == WriteReplay.CONVERGES) throw u
                    throw u.withReplay(replay)
                }
            raw.subList(prefixed, raw.size).map { it.toMetadataResult() }
        }
    }

    private fun HogliteQueryResult.toMetadataResult(): MetadataResult =
        MetadataResult.fromRaw(cols, rows, affected, dialect)

    /** The schema gate refused: the tenant is not on the converged schema at the supported version. */
    private fun schemaNotCurrent(
        catalog: String,
        version: Long?,
    ): HoglakeException.BackendUnavailable =
        HoglakeException.BackendUnavailable(
            "catalog '$catalog' is not on the converged tenant schema at version " +
                "${HogliteMigrations.LATEST_VERSION}" + (version?.let { " (it records version $it)" } ?: "") +
                ": it is legacy, being migrated, or newer than this server",
        )

    private fun mapRejection(
        catalog: String,
        r: HogliteRejected,
    ): RuntimeException =
        when {
            // A legacy tenant has no migration ledger: the schema gate's statement fails to prepare.
            r.status in setOf(400, 409, 422) && r.body.contains("no such table: hog_schema_migrations") ->
                schemaNotCurrent(catalog, null)
            else -> mapStatus(catalog, r)
        }

    private fun mapStatus(
        catalog: String,
        r: HogliteRejected,
    ): RuntimeException =
        when (r.status) {
            404 -> HoglakeException.NotFound("catalog '$catalog'")
            401 ->
                if (client.usesStaticAuth) {
                    HoglakeException.BackendUnavailable("hoglite rejected backend credentials (401): ${r.body}")
                } else {
                    client.authorityRefusal(r.backendClockSeconds)
                }
            403 ->
                if (client.usesStaticAuth) {
                    HoglakeException.BackendUnavailable("hoglite rejected backend credentials (403): ${r.body}")
                } else {
                    HoglakeException.Forbidden("backend refused request authority")
                }
            else -> r
        }

    companion object {
        /** Every single-tenant Hoglite SQLite catalog uses `catalog_id = 1`. */
        const val SINGLE_TENANT_CATALOG_ID: Long = 1L

        /** Schema gate + catalog name guard, prepended to every read batch. */
        private const val READ_GUARD_STATEMENTS: Int = 2

        /** Schema gate + catalog name guard + drop fence, prepended to every fenced write batch. */
        private const val FENCED_WRITE_GUARD_STATEMENTS: Int = 3
        private const val SCHEMA_VERSION_SQL: String =
            "SELECT COALESCE(MAX(version), 0) FROM hog_schema_migrations"
        private const val CATALOG_NAME_GUARD_SQL: String =
            "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = 1 AND name = ?"
        private const val CATALOG_DROP_FENCE_SQL: String =
            "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = 1 AND dropping = 0"
    }
}
