package com.posthog.hoglake.db

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.hoglite.HogliteClient
import com.posthog.hoglake.hoglite.HogliteGuardFailure
import com.posthog.hoglake.hoglite.HogliteIntegrityViolation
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
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException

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
    val servedDataPath: String? = null,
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
            servedDataPath: String? = null,
        ): MetadataResult {
            val indexMap =
                buildMap(cols.size) {
                    cols.forEachIndexed { idx, col -> putIfAbsent(col.lowercase(), idx) }
                }
            val mapped = rawRows.map { MetadataRow(it, indexMap, dialect) }
            return MetadataResult(cols, mapped, affected, servedDataPath)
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
 * while respecting single-quoted literals, double-quoted identifiers, SQL
 * comments (`--` and `/* */`), and PostgreSQL `::` casts.
 */
internal object NamedSql {
    fun compilePositional(
        sql: String,
        params: Map<String, Any?>,
    ): PositionalSql {
        val out = StringBuilder(sql.length)
        val args = mutableListOf<Any?>()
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
                // Double-quoted identifier (handles escaped "" pairs).
                c == '"' -> {
                    out.append(c)
                    i++
                    while (i < n) {
                        val dc = sql[i]
                        out.append(dc)
                        i++
                        if (dc == '"') {
                            if (i < n && sql[i] == '"') {
                                out.append('"')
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
                    out.append('?')
                    args += unwrapSqliteArg(params[name])
                    i = j
                }
                else -> {
                    out.append(c)
                    i++
                }
            }
        }
        return PositionalSql(out.toString(), args)
    }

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
 * Every query takes an explicit `:catalogId` parameter (the catalog's numeric
 * identity on PostgreSQL, and `1L` inside every single-tenant Hoglite SQLite
 * database), so the same SQL queries and guarded write batches execute on both
 * engines with zero duplicated domain logic.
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

    /**
     * Bound database calls executed inside [block] by the monotonic deadline
     * [deadlineNanos] (`System.nanoTime()` units).
     */
    fun <T> withDeadline(
        deadlineNanos: Long,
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
     * [txidPrefix] names the operation for Hoglite transaction idempotency;
     * [replay] classifies retry safety on ambiguous outcomes (`CommitOutcomeUnknown`).
     */
    fun writeBatch(
        catalog: String,
        txidPrefix: String,
        replay: WriteReplay = WriteReplay.CONVERGES,
        fenced: Boolean = true,
        commitLock: CommitLockPath? = null,
        commitLockTimeoutMs: Long = 0,
        promoteStatsFence: Boolean = false,
        block: MetadataTxBuilder.() -> Unit,
    ): List<MetadataResult>

    /**
     * Run a read-then-write operation inside a single commit-locked database
     * transaction on engines that support interactive transactions
     * ([PostgresMetadataDb]). On stateless single-request engines (SQLite over
     * HTTP), this is a pass-through and [writeBatch] enforces declarative
     * optimistic guards.
     */
    fun <T> inLockedWrite(
        catalog: String,
        commitLock: CommitLockPath,
        commitLockTimeoutMs: Long = 0,
        promoteStatsFence: Boolean = false,
        block: () -> T,
    ): T = block()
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

    private data class BoundTx(
        val handle: Handle,
        val catalog: String,
        val catalogId: Long,
        val commitLock: CommitLockPath,
    )

    private val queryDeadlineNanos = ThreadLocal<Long?>()
    private val boundTx = ThreadLocal<BoundTx?>()

    override fun resolveCatalogId(catalog: String): Long {
        val active = boundTx.get()
        if (active != null) {
            if (active.catalog == catalog) return active.catalogId
            return CatalogRepo.require(active.handle, catalog).catalogId
        }
        return jdbi.withHandleUnchecked { h -> CatalogRepo.require(h, catalog).catalogId }
    }

    override fun <T> withDeadline(
        deadlineNanos: Long,
        block: () -> T,
    ): T {
        val outer = queryDeadlineNanos.get()
        val effective = if (outer != null && outer - deadlineNanos < 0) outer else deadlineNanos
        queryDeadlineNanos.set(effective)
        return try {
            block()
        } finally {
            if (outer == null) queryDeadlineNanos.remove() else queryDeadlineNanos.set(outer)
        }
    }

    private fun applyPgDeadline(handle: Handle) {
        val deadline = queryDeadlineNanos.get() ?: return
        val remainingMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
        if (remainingMs <= 0L) {
            throw HoglakeException.PartitionLookupUnavailable(
                "timeout",
                "operation exceeded its time budget",
            )
        }
        handle.createQuery("SELECT set_config('statement_timeout', :ms, true)")
            .bind("ms", "${remainingMs}ms")
            .mapTo(String::class.java)
            .one()
    }

    override fun query(
        catalog: String,
        sql: String,
        params: Map<String, Any?>,
    ): MetadataResult {
        val normalized = normalizePlainSelect(sql)
        val active = boundTx.get()
        if (active != null) {
            applyPgDeadline(active.handle)
            return executeQuery(active.handle, normalized, params)
        }
        return if (queryDeadlineNanos.get() != null) {
            jdbi.inTransactionUnchecked { h ->
                applyPgDeadline(h)
                executeQuery(h, normalized, params)
            }
        } else {
            jdbi.withHandleUnchecked { h -> executeQuery(h, normalized, params) }
        }
    }

    override fun readBatch(
        catalog: String,
        block: MetadataReadBatch.() -> Unit,
    ): List<MetadataResult> {
        val batch = MetadataReadBatch().apply(block)
        require(batch.size > 0) { "readBatch requires at least one statement" }
        val active = boundTx.get()
        if (active != null) {
            return batch.statements.map { st ->
                applyPgDeadline(active.handle)
                executeQuery(active.handle, st.sql, st.params)
            }
        }
        return jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ) { h ->
            batch.statements.map { st ->
                applyPgDeadline(h)
                executeQuery(h, st.sql, st.params)
            }
        }
    }

    override fun writeBatch(
        catalog: String,
        txidPrefix: String,
        replay: WriteReplay,
        fenced: Boolean,
        commitLock: CommitLockPath?,
        commitLockTimeoutMs: Long,
        promoteStatsFence: Boolean,
        block: MetadataTxBuilder.() -> Unit,
    ): List<MetadataResult> {
        val tx = MetadataTxBuilder().apply(block)
        require(tx.size > 0) { "writeBatch requires at least one statement" }
        val active = boundTx.get()
        if (active != null) {
            require(active.catalog == catalog) {
                "nested writeBatch catalog '$catalog' does not match active locked catalog '${active.catalog}'"
            }
            if (commitLock != null) {
                require(active.commitLock == commitLock) {
                    "nested writeBatch commitLock $commitLock does not match active ${active.commitLock}"
                }
            }
            require(!promoteStatsFence) {
                "nested writeBatch cannot acquire promoteStatsFence; pass it to inLockedWrite or acquire on handle"
            }
            applyPgDeadline(active.handle)
            return executeTxOnHandle(active.handle, tx)
        }
        return inTransaction(
            catalog = catalog,
            commitLock = commitLock,
            commitLockTimeoutMs = commitLockTimeoutMs,
            promoteStatsFence = promoteStatsFence,
        ) { h ->
            executeTxOnHandle(h, tx)
        }
    }

    override fun <T> inLockedWrite(
        catalog: String,
        commitLock: CommitLockPath,
        commitLockTimeoutMs: Long,
        promoteStatsFence: Boolean,
        block: () -> T,
    ): T {
        check(boundTx.get() == null) { "nested inLockedWrite is not supported" }
        return inTransactionWithCatalog(
            catalog = catalog,
            commitLock = commitLock,
            commitLockTimeoutMs = commitLockTimeoutMs,
            promoteStatsFence = promoteStatsFence,
        ) { h, lockedCatalogId ->
            val cid = checkNotNull(lockedCatalogId) { "commitLock requires resolved catalogId" }
            boundTx.set(BoundTx(h, catalog, cid, commitLock))
            try {
                block()
            } finally {
                boundTx.remove()
            }
        }
    }

    /**
     * Run [block] on the active [inLockedWrite] transaction handle if present,
     * otherwise on a fresh JDBI handle.
     */
    internal fun <T> withHandle(block: (Handle) -> T): T {
        val active = boundTx.get()
        if (active != null) return block(active.handle)
        return jdbi.withHandleUnchecked(block)
    }

    /**
     * Run [block] inside a single PostgreSQL transaction on [jdbi] with the
     * active query deadline, optional commit lock / promote stats fence /
     * transaction-scoped `lock_timeout`, and lock-timeout / catalog foreign-key
     * violation mapping.
     */
    internal fun <T> inTransaction(
        catalog: String,
        commitLock: CommitLockPath? = null,
        commitLockTimeoutMs: Long = 0,
        lockTimeoutMs: Long = 0,
        promoteStatsFence: Boolean = false,
        block: (Handle) -> T,
    ): T =
        inTransactionWithCatalog(
            catalog = catalog,
            commitLock = commitLock,
            commitLockTimeoutMs = commitLockTimeoutMs,
            lockTimeoutMs = lockTimeoutMs,
            promoteStatsFence = promoteStatsFence,
        ) { h, _ -> block(h) }

    /**
     * Resolves [catalog] once before acquiring any commit lock, then re-checks
     * that the exact locked `catalog_id` still exists once the lock is granted
     * so a drop-and-recreate under the same name while queued fails with 404
     * rather than running unprotected against the new catalog id.
     */
    private fun <T> inTransactionWithCatalog(
        catalog: String,
        commitLock: CommitLockPath? = null,
        commitLockTimeoutMs: Long = 0,
        lockTimeoutMs: Long = 0,
        promoteStatsFence: Boolean = false,
        block: (Handle, Long?) -> T,
    ): T {
        check(boundTx.get() == null) { "nested inTransaction inside inLockedWrite is not supported" }
        val effectiveLockTimeoutMs = if (lockTimeoutMs > 0) lockTimeoutMs else commitLockTimeoutMs
        return try {
            jdbi.inTransactionUnchecked { h ->
                applyPgDeadline(h)
                if (lockTimeoutMs > 0) {
                    h.createQuery("SELECT set_config('lock_timeout', :timeout, true)")
                        .bind("timeout", lockTimeoutMs.toString())
                        .mapTo(String::class.java)
                        .one()
                }
                var lockedCatalogId: Long? = null
                if (commitLock != null || promoteStatsFence) {
                    val cat = CatalogRepo.require(h, catalog)
                    lockedCatalogId = cat.catalogId
                    if (commitLock != null) {
                        acquireCommitLock(h, cat.catalogId, cat.name, commitLock, commitLockTimeoutMs)
                        val stillPresent =
                            h.createQuery("SELECT 1 FROM hog_catalog WHERE catalog_id = :cid")
                                .bind("cid", cat.catalogId)
                                .mapTo(Int::class.javaObjectType)
                                .findOne()
                                .isPresent
                        if (!stillPresent) {
                            throw CatalogRepo.droppedWhileQueued(cat.catalogId)
                        }
                    }
                    if (promoteStatsFence) {
                        Locks.acquirePromoteStatsFence(h, cat.catalogId)
                    }
                }
                block(h, lockedCatalogId)
            }
        } catch (e: UnableToExecuteStatementException) {
            if (Pg.isLockTimeout(e)) {
                throw HoglakeException.CommitQueueTimeout(
                    "catalog '$catalog' lock timed out after ${effectiveLockTimeoutMs}ms",
                )
            }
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
        lockTimeoutMs: Long,
    ) {
        when (path) {
            CommitLockPath.DDL -> acquireDdlCommitLock(handle, catalogId, catalog, lockTimeoutMs)
            CommitLockPath.DROP -> acquireDropCommitLock(handle, catalogId, catalog, lockTimeoutMs)
            CommitLockPath.COMMIT -> acquireCommitCommitLock(handle, catalogId, catalog, lockTimeoutMs)
            CommitLockPath.COMPACTION -> acquireCompactionCommitLock(handle, catalogId, catalog, lockTimeoutMs)
            CommitLockPath.EXPIRY -> acquireExpiryCommitLock(handle, catalogId, catalog, lockTimeoutMs)
            CommitLockPath.RETIREMENT -> acquireRetirementCommitLock(handle, catalogId, catalog, lockTimeoutMs)
        }
    }

    private fun acquireDdlCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
        lockTimeoutMs: Long,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.DDL, lockTimeoutMs)

    private fun acquireDropCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
        lockTimeoutMs: Long,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.DROP, lockTimeoutMs)

    private fun acquireCommitCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
        lockTimeoutMs: Long,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.COMMIT, lockTimeoutMs)

    private fun acquireCompactionCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
        lockTimeoutMs: Long,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.COMPACTION, lockTimeoutMs)

    private fun acquireExpiryCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
        lockTimeoutMs: Long,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.EXPIRY, lockTimeoutMs)

    private fun acquireRetirementCommitLock(
        handle: Handle,
        catalogId: Long,
        catalog: String,
        lockTimeoutMs: Long,
    ) = Locks.acquireCatalogCommitLock(handle, catalogId, catalog, CommitLockPath.RETIREMENT, lockTimeoutMs)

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
                    val actual = res.firstRow()?.longOrNull(0)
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
 * schema. Every multi-statement read uses `client.readTx` for snapshot
 * consistency, and every write batch executes in one atomic `/v1/t/{tid}/tx`
 * with declarative `expect_affected` / `expect_scalar_int` guards.
 */
class HogliteMetadataDb internal constructor(
    private val client: HogliteClient,
    private val tenants: HogliteTenantResolver,
    private val migratedTenants: MutableSet<String>?,
    private val inFlightMigrations: ConcurrentHashMap<String, CompletableFuture<Unit>> = ConcurrentHashMap(),
    private val migrateTenant: (HogliteClient, String) -> Unit = { c, t -> HogliteMigrations.ensureMigrated(c, t) },
) : MetadataDb {
    constructor(
        client: HogliteClient,
        tenants: HogliteTenantResolver,
    ) : this(client, tenants, null)

    private val pinnedTenant = ThreadLocal<Pair<String, String>?>()

    internal val hogliteClient: HogliteClient get() = client

    internal val tenantResolver: HogliteTenantResolver get() = tenants

    internal fun markMigrated(tenant: String) {
        migratedTenants?.add(tenant)
    }

    internal fun evictMigrated(tenant: String) {
        migratedTenants?.remove(tenant)
    }

    internal fun resolveTenantId(catalog: String): String = resolveTenant(catalog)

    override val dialect: SqlDialect = SqliteSqlDialect

    override fun resolveCatalogId(catalog: String): Long = SINGLE_TENANT_CATALOG_ID

    private fun resolveTenant(catalog: String): String {
        val pinned = pinnedTenant.get()
        if (pinned != null && pinned.first == catalog) return pinned.second
        return tenants.tenantFor(catalog)
    }

    private fun ensureMigratedIfNeeded(
        catalog: String,
        tenant: String,
    ) {
        if (migratedTenants == null || tenant in migratedTenants) return
        ensureMigrated(catalog, tenant)
    }

    /**
     * Run [migrateTenant] for [tenant] with per-tenant in-process singleflight so
     * concurrent requests on the same server share one migration pass instead of
     * issuing redundant DDL/probe traffic against the backend.
     */
    internal fun ensureMigrated(
        catalog: String,
        tenant: String,
    ) {
        if (migratedTenants != null && tenant in migratedTenants) return
        val existing = inFlightMigrations[tenant]
        if (existing != null) {
            awaitInFlightMigration(catalog, existing)
            return
        }
        val ours = CompletableFuture<Unit>()
        val raced = inFlightMigrations.putIfAbsent(tenant, ours)
        if (raced != null) {
            awaitInFlightMigration(catalog, raced)
            return
        }
        try {
            if (migratedTenants == null || tenant !in migratedTenants) {
                migrateTenant(client, tenant)
                migratedTenants?.add(tenant)
            }
            inFlightMigrations.remove(tenant, ours)
            ours.complete(Unit)
        } catch (r: HogliteRejected) {
            inFlightMigrations.remove(tenant, ours)
            ours.completeExceptionally(r)
            throw mapRejection(catalog, r)
        } catch (t: Throwable) {
            inFlightMigrations.remove(tenant, ours)
            ours.completeExceptionally(t)
            throw t
        } finally {
            inFlightMigrations.remove(tenant, ours)
        }
    }

    private fun awaitInFlightMigration(
        catalog: String,
        future: CompletableFuture<Unit>,
    ) {
        try {
            future.get()
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw HoglakeException.BackendUnavailable(
                "interrupted while waiting for migration of catalog '$catalog'",
            ).apply { initCause(e) }
        } catch (e: ExecutionException) {
            when (val cause = e.cause) {
                is HogliteRejected -> throw mapRejection(catalog, cause)
                is RuntimeException -> throw cause
                is Error -> throw cause
                else -> throw HoglakeException.BackendUnavailable(
                    "migration failed for catalog '$catalog'",
                ).apply { initCause(cause ?: e) }
            }
        }
    }

    override fun <T> inOperation(
        catalog: String,
        description: String,
        block: () -> T,
    ): T =
        client.underRequestPermit("$description on catalog '$catalog'") {
            val prev = pinnedTenant.get()
            val tid = if (prev != null && prev.first == catalog) prev.second else tenants.tenantFor(catalog)
            pinnedTenant.set(catalog to tid)
            try {
                block()
            } finally {
                if (prev == null) pinnedTenant.remove() else pinnedTenant.set(prev)
            }
        }

    override fun <T> withDeadline(
        deadlineNanos: Long,
        block: () -> T,
    ): T = HogliteClient.withDeadline(deadlineNanos, block)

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
            val tenant = resolveTenant(catalog)
            ensureMigratedIfNeeded(catalog, tenant)
            val callerStatements =
                batch.statements.map { st ->
                    val compiled = NamedSql.compilePositional(st.sql, st.params)
                    HogliteStatement(compiled.sql, compiled.args)
                }
            val guarded = listOf(HogliteStatement(CATALOG_NAME_GUARD_SQL, listOf(catalog))) + callerStatements
            val raw =
                try {
                    client.readTx(tenant, guarded)
                } catch (r: HogliteRejected) {
                    if (r.status == 404) {
                        evictMigrated(tenant)
                        throw mapRejection(catalog, r)
                    }
                    if (migratedTenants != null && isMissingConvergedTable(r)) {
                        evictMigrated(tenant)
                        ensureMigratedIfNeeded(catalog, tenant)
                        try {
                            client.readTx(tenant, guarded)
                        } catch (r2: HogliteRejected) {
                            throw mapRejection(catalog, r2)
                        }
                    } else {
                        throw mapRejection(catalog, r)
                    }
                }
            val matchedCatalog = (raw[0].firstRow()?.get(0) as? Number)?.toLong() == 1L
            if (!matchedCatalog) {
                throw HoglakeException.NotFound("catalog '$catalog'")
            }
            raw.subList(1, raw.size).map { it.toMetadataResult() }
        }
    }

    override fun writeBatch(
        catalog: String,
        txidPrefix: String,
        replay: WriteReplay,
        fenced: Boolean,
        commitLock: CommitLockPath?,
        commitLockTimeoutMs: Long,
        promoteStatsFence: Boolean,
        block: MetadataTxBuilder.() -> Unit,
    ): List<MetadataResult> {
        val tx = MetadataTxBuilder().apply(block)
        require(tx.size > 0) { "writeBatch requires at least one statement" }
        return client.underRequestPermit("write batch on catalog '$catalog'") {
            val tenant = resolveTenant(catalog)
            ensureMigratedIfNeeded(catalog, tenant)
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
            val statements =
                if (fenced) {
                    listOf(
                        HogliteStatement(CATALOG_NAME_GUARD_SQL, listOf(catalog), expectScalarInt = 1L),
                        HogliteStatement(CATALOG_DROP_FENCE_SQL, emptyList(), expectScalarInt = 1L),
                    ) + hogliteTx.statements()
                } else {
                    hogliteTx.statements()
                }
            val txid = "$txidPrefix-${UUID.randomUUID()}"
            val raw =
                try {
                    client.tx(tenant, txid, null, statements)
                } catch (g: HogliteGuardFailure) {
                    if (fenced) {
                        when (g.statementIndex) {
                            0 -> throw HoglakeException.NotFound("catalog '$catalog'")
                            1 -> throw HoglakeException.NotFound("catalog '$catalog' (it is being dropped)")
                        }
                        throw hogliteTx.classify(
                            HogliteGuardFailure(g.statementIndex - FENCE_STATEMENTS, g.message ?: "guard failed"),
                        )
                    }
                    throw hogliteTx.classify(g)
                } catch (r: HogliteRejected) {
                    if (r.status == 404) {
                        evictMigrated(tenant)
                        throw mapRejection(catalog, r)
                    }
                    if (migratedTenants != null && isMissingConvergedTable(r)) {
                        evictMigrated(tenant)
                        ensureMigratedIfNeeded(catalog, tenant)
                        try {
                            client.tx(tenant, "$txidPrefix-${UUID.randomUUID()}", null, statements)
                        } catch (g2: HogliteGuardFailure) {
                            if (fenced) {
                                when (g2.statementIndex) {
                                    0 -> throw HoglakeException.NotFound("catalog '$catalog'")
                                    1 -> throw HoglakeException.NotFound("catalog '$catalog' (it is being dropped)")
                                }
                                throw hogliteTx.classify(
                                    HogliteGuardFailure(
                                        g2.statementIndex - FENCE_STATEMENTS,
                                        g2.message ?: "guard failed",
                                    ),
                                )
                            }
                            throw hogliteTx.classify(g2)
                        } catch (r2: HogliteRejected) {
                            throw mapRejection(catalog, r2)
                        } catch (u2: HoglakeException.CommitOutcomeUnknown) {
                            if (replay == WriteReplay.CONVERGES) throw u2
                            throw u2.withReplay(replay)
                        }
                    } else {
                        throw mapRejection(catalog, r)
                    }
                } catch (u: HoglakeException.CommitOutcomeUnknown) {
                    if (replay == WriteReplay.CONVERGES) throw u
                    throw u.withReplay(replay)
                }
            val callerResults = if (fenced) raw.subList(FENCE_STATEMENTS, raw.size) else raw
            callerResults.map { it.toMetadataResult() }
        }
    }

    private fun HogliteQueryResult.toMetadataResult(): MetadataResult =
        MetadataResult.fromRaw(cols, rows, affected, dialect, servedDataPath = dataPath)

    internal fun mapRejection(
        catalog: String,
        r: HogliteRejected,
    ): RuntimeException {
        val body = runCatching { JSON.readTree(r.body) }.getOrNull()
        val code = body?.get("code")?.asText()
        val detail = body?.get("error")?.asText() ?: r.body
        return when {
            r.status == 401 ->
                if (client.usesStaticAuth) {
                    HoglakeException.BackendUnavailable("hoglite rejected backend credentials (401): $detail")
                } else {
                    client.authorityRefusal(r.backendClockSeconds)
                }
            r.status == 403 ->
                if (client.usesStaticAuth) {
                    HoglakeException.BackendUnavailable("hoglite rejected backend credentials (403): $detail")
                } else {
                    HoglakeException.Forbidden("backend refused request authority")
                }
            r.status == 404 -> HoglakeException.NotFound("catalog '$catalog'")
            code == "result_too_large" ->
                HoglakeException.BackendResultTooLarge(
                    "hoglite result exceeds the engine limit; narrow the request: $detail",
                )
            code == "query_timeout" ->
                HoglakeException.BackendQueryTimeout(
                    "hoglite query exceeded the engine deadline; narrow the request: $detail",
                )
            FOREIGN_KEY_REFUSAL in detail && (code == "refused" || r.status in setOf(409, 422)) ->
                HogliteIntegrityViolation(catalog, detail)
            code in setOf("refused", "out_of_memory") || r.status in setOf(400, 409, 422) ->
                HoglakeException.Validation("hoglite refused the statement: $detail")
            else -> HoglakeException.BackendUnavailable("hoglite answered ${r.status}: $detail")
        }
    }

    private fun isMissingConvergedTable(r: HogliteRejected): Boolean =
        r.status in setOf(400, 409, 422) && "no such table: hog_catalog" in r.body

    companion object {
        /** Every single-tenant Hoglite SQLite catalog uses `catalog_id = 1`. */
        const val SINGLE_TENANT_CATALOG_ID: Long = 1L

        private val JSON: ObjectMapper = jacksonObjectMapper()
        private const val FOREIGN_KEY_REFUSAL: String = "FOREIGN KEY constraint failed"
        private const val FENCE_STATEMENTS: Int = 2
        private const val CATALOG_NAME_GUARD_SQL: String =
            "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = 1 AND name = ?"
        private const val CATALOG_DROP_FENCE_SQL: String =
            "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = 1 AND dropping = 0"
    }
}
