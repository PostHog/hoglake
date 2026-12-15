package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.RequestAdmission
import com.posthog.hoglake.api.toDto
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.CatalogNotEmptyReason
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.NameResolution
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.assertj.core.api.Assertions.entry
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertTimeoutPreemptively
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.InetSocketAddress
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * The catalog lifecycle of [HogliteCatalogStore] (create, list, drop and
 * the drop fence) and namespace containment, against an in-process fake
 * of hoglite's HTTP API. The fake keeps only the state these paths read:
 * which tenants exist, each tenant's meta row, its drop fence, and the
 * namespace and path rows the containment paths read. It evaluates the
 * guards these paths send by their SQL text. No hoglite binary and no
 * Docker.
 */
class HogliteCatalogStoreTest {
    private val json = jacksonObjectMapper()

    private class Ns(
        val id: Long,
        val name: String,
        var dropped: Boolean = false,
        var field: String? = null,
        var value: Long? = null,
    )

    private class Tenant {
        var name: String? = null
        var dataPath: String? = null

        /** The manifest's data_path, served in X-Hoglite-Data-Path; null is a legacy tenant. */
        var manifestDataPath: String? = null

        /** The `meta` table exists but its row was deleted with raw SQL (with [name] null). */
        var metaRowDeleted = false
        var dropping = false

        /**
         * A converged-schema migration holds the tenant and has frozen its writes
         * (`meta.dropping = 2`). False: a legacy tenant, whose migration probe the
         * engine refuses (no `hog_catalog` table).
         */
        var migrationFrozen = false
        val namespaces = mutableListOf<Ns>()

        /** Namespace ids with a table version or a view row. */
        val held = mutableSetOf<Long>()

        /** Namespace ids with a live table. */
        val liveTables = mutableSetOf<Long>()

        /** Paths per table: files, dvs, uploads, removals. */
        val paths = mutableMapOf<String, MutableList<String>>()

        /** Rows the mark transaction's prefix guard counts. */
        var raceHits = 0L

        fun live(name: String) = namespaces.firstOrNull { it.name == name && !it.dropped }

        /** The live namespaces fold-equal to [name], exact spelling first, then by bytes: the store's candidate read. */
        fun candidates(name: String) =
            namespaces.filter { !it.dropped && Identifiers.foldEquals(it.name, name) }
                .sortedWith(compareBy<Ns>({ it.name != name }, { it.name })).take(NameResolution.CANDIDATE_LIMIT)

        fun byId(id: Long) = namespaces.first { it.id == id }
    }

    private val tenants = ConcurrentHashMap<String, Tenant>()

    /** One entry per request: "METHOD path", plus the first SQL statement of a /tx. */
    private val requests = CopyOnWriteArrayList<String>()

    /** A fence guard whose SQL contains this text counts this many rows (the catalog is not empty). */
    private var nonEmpty: Pair<String, Long>? = null

    /** What the bootstrap's `pragma_foreign_keys` probe reads: 1 on every real hoglite connection. */
    private var foreignKeys = 1L

    /** When set, the /query probe is refused with this (status, body) instead of answered. */
    private var probeRefusal: Pair<Int, Map<String, Any?>>? = null

    /** The storage-usage reads' answer: file bytes, DV bytes, undrained removals, in one range. */
    private var usage: List<Long> = listOf(0, 0, 0)

    /** The keys (table id, begin snapshot, id) the file range-end lookups return, in order; the last repeats. */
    private val rangeEnds = ArrayDeque<List<Long>>()

    /** The SQL of every statement of every write /tx, in order. */
    private val txStatements = CopyOnWriteArrayList<List<String>>()

    /** Runs once, before the next write /tx: a write that lands after the pre-flight reads. */
    private var beforeWrite: ((Tenant) -> Unit)? = null

    /** Reads of [HogliteCatalogStore.MIGRATION_PROBE_SQL] the store sent. */
    private var migrationProbes = 0

    /** When set, a containment scan read answers with this (status, body). */
    private var scanAnswer: Pair<Int, Map<String, Any?>>? = null
    private var authorityRefusal: Pair<String, Int>? = null

    /**
     * The statuses the next tenant DELETEs answer, in order, before the
     * fake serves them normally: a 504 deletes the tenant and loses the
     * answer (`outcome_unknown`), a 500 or 502 deletes it and then
     * fails (an engine or proxy after the delete), a [RESET] deletes it
     * and drops the connection after the request arrived, any other
     * status refuses.
     */
    private val deleteScript = ArrayDeque<Int>()

    /** When set, every /query-batch item answers with this (status, body): a per-tenant failure the list retries. */
    private var batchItemAnswer: Pair<Int, Map<String, Any?>>? = null

    /**
     * When set, a request ("METHOD path") this names a latch for parks on
     * it, after it is recorded and before it is served: a stalled engine.
     */
    private var park: ((String) -> CountDownLatch?)? = null

    private val server: HttpServer =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/") { ex -> handle(ex) }
            start()
        }

    private val client = HogliteClient("http://127.0.0.1:${server.address.port}", sleeper = {})

    private val resolved = AtomicInteger()

    /** Incarnation-style ids: the store must use exactly what the resolver names. */
    private val store =
        HogliteCatalogStore(
            client,
            { catalog ->
                resolved.incrementAndGet()
                "t-$catalog-1"
            },
            dataPathTemplate = "s3://bucket/{catalog}",
        )

    /** The executors of [concurrentServer]s: shut down after each test, with their servers stopped. */
    private val executors = mutableListOf<ExecutorService>()

    @AfterEach
    fun stop() {
        server.stop(0)
        executors.forEach { it.shutdownNow() }
    }

    private fun handle(ex: HttpExchange) {
        val path = ex.requestURI.path
        val body = ex.requestBody.readBytes().takeIf { it.isNotEmpty() }?.let { json.readTree(it) }
        val tenantId = path.removePrefix("/v1/t/").removePrefix("/v1/tenants/").substringBefore('/')
        val first = body?.get("statements")?.get(0)?.get("sql")?.asText()
        requests += "${ex.requestMethod} $path" + (first?.let { " :: $it" } ?: "")
        park?.invoke("${ex.requestMethod} $path")?.await(10, TimeUnit.SECONDS)
        val (status, answer) =
            when {
                path == authorityRefusal?.first ->
                    authorityRefusal!!.second to mapOf("code" to "refused", "error" to "authority refused")
                ex.requestMethod == "PUT" -> {
                    // hoglite's create: the body's data_path is stored in the
                    // manifest on a fresh tenant, must equal the stored one on
                    // an existing tenant (a legacy tenant holds none, so any
                    // claim mismatches), and is omitted when echoHeader is off
                    // (an engine that predates the field). The answer never
                    // says `existing`: hoglite omits it when the receiving
                    // pod holds the tenant itself, so a duplicate create of
                    // a live catalog looks exactly like a fresh one, and the
                    // store must not read anything into its absence.
                    beforePut?.let {
                        beforePut = null
                        it()
                    }
                    val claimed = body?.get("data_path")?.asText()
                    val existing = tenants[tenantId]
                    if (claimed != null && claimed == invalidDataPath) {
                        400 to
                            mapOf(
                                "code" to "invalid_data_path",
                                "error" to "data_path \"$claimed\" lies inside hoglite's own storage root",
                            )
                    } else if (echoHeader && existing != null && claimed != null &&
                        existing.manifestDataPath != claimed
                    ) {
                        409 to mapOf("code" to "data_path_mismatch", "error" to "tenant holds another data_path")
                    } else if (existing == null && claimed != null && overlapWith != null) {
                        409 to
                            mapOf(
                                "code" to "data_path_overlap",
                                "error" to
                                    "tenant $tenantId cannot take data_path \"$claimed\": it overlaps tenant " +
                                    "t-other-1 (data_path \"$overlapWith\"); tenant data_paths must be disjoint",
                            )
                    } else {
                        val t = tenants.computeIfAbsent(tenantId) { Tenant() }
                        if (existing == null && echoHeader) t.manifestDataPath = claimed
                        200 to mapOf("tenant" to tenantId, "owner" to "pod-1")
                    }
                }
                ex.requestMethod == "DELETE" ->
                    when (val scripted = deleteScript.removeFirstOrNull()) {
                        null -> {
                            tenants.remove(tenantId)
                            200 to mapOf("ok" to true)
                        }
                        504 -> {
                            tenants.remove(tenantId)
                            504 to mapOf("code" to "outcome_unknown", "error" to "answer lost")
                        }
                        500, 502 -> {
                            tenants.remove(tenantId)
                            scripted to mapOf("error" to "failed after the delete")
                        }
                        RESET -> {
                            tenants.remove(tenantId)
                            // HttpServer closes the connection on a handler's exception.
                            throw IllegalStateException("scripted connection reset")
                        }
                        else -> scripted to mapOf("code" to "refused", "error" to "authority refused")
                    }
                path == "/v1/query-batch" -> 200 to mapOf("results" to body!!["queries"].map { batchItem(it) })
                path.endsWith("/release") -> 200 to mapOf("ok" to true)
                tenants[tenantId] == null -> 404 to mapOf("error" to "tenant does not exist")
                path.endsWith("/query") -> {
                    val sql = body!!["sql"].asText()
                    if (scanAnswer != null && sql.contains("instr(path, '%') > 0 ORDER BY path")) {
                        scanAnswer!!
                    } else if (probeRefusal != null && sql == HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL) {
                        probeRefusal!!
                    } else if (sql == HogliteCatalogStore.MIGRATION_PROBE_SQL) {
                        migrationProbes++
                        val t = tenants[tenantId]!!
                        if (t.migrationFrozen) {
                            200 to result(listOf(2, t.name, t.name))
                        } else {
                            409 to mapOf("code" to "refused", "error" to "no such table: hog_catalog")
                        }
                    } else {
                        200 to query(tenants[tenantId]!!, sql, body["args"])
                    }
                }
                path.endsWith("/tx") && body!!["txid"].asText().startsWith(HogliteClient.READ_TXID_PREFIX) -> {
                    val t = tenants[tenantId]!!
                    200 to mapOf("results" to body["statements"].map { query(t, it["sql"].asText(), it["args"]) })
                }
                path.endsWith("/tx") -> tx(tenants[tenantId]!!, body!!["statements"])
                else -> 400 to mapOf("error" to "unexpected $path")
            }
        val bytes = json.writeValueAsBytes(answer)
        // Every tenant-scoped answer repeats the manifest's data_path, as hoglite does.
        if (path != "/v1/query-batch") {
            tenants[tenantId]?.manifestDataPath?.let { ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, it) }
        }
        ex.sendResponseHeaders(status, bytes.size.toLong())
        ex.responseBody.use { it.write(bytes) }
    }

    /** False fakes an engine that predates the manifest data_path: no header, nothing stored. */
    private var echoHeader = true

    /** When set, a create of a NEW tenant with a data_path is refused as overlapping tenant `t-other-1`'s. */
    private var overlapWith: String? = null

    /** A data_path hoglite's own validation refuses (400 `invalid_data_path`). */
    private var invalidDataPath: String? = null

    /** Runs once, before the next tenant PUT is handled: a racing create that lands between the probe and the PUT. */
    private var beforePut: (() -> Unit)? = null

    private fun result(vararg rows: List<Any?>): Map<String, Any?> =
        mapOf("cols" to List(rows.firstOrNull()?.size ?: 0) { "c$it" }, "rows" to rows.toList(), "affected" to 0)

    private fun metaRow(t: Tenant): List<Any?> = listOf(t.name, t.dataPath, 0, 0, 0, null, null, 0)

    private fun nsRow(n: Ns): List<Any?> = listOf(n.id, n.name, n.field, n.value)

    /** The rows of [table] in [lo, hi), sorted as an index walk returns them. */
    private fun pathsIn(
        t: Tenant,
        table: String,
        lo: String,
        hi: String,
    ) = t.paths[table].orEmpty().filter { it >= lo && it < hi }.sorted()

    private fun query(
        t: Tenant,
        sql: String,
        args: JsonNode? = null,
    ): Map<String, Any?> =
        when {
            sql == HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL -> result(listOf(foreignKeys))
            sql == HogliteCatalogStore.META_TABLE_EXISTS_SQL ->
                result(listOf(if (t.name == null && !t.metaRowDeleted) 0 else 1))
            sql.startsWith("SELECT name, data_path,") -> if (t.name == null) result() else result(metaRow(t))
            // One range: a file, a DV and the staging removals, fewer than a
            // range of each, and no other removal.
            sql == HogliteCatalogStore.STORAGE_RANGE_SQL ->
                result(listOf(1, usage[0], 1, 1, usage[1], 1, usage[2], 0, usage[2], null, 0, 0))
            sql.contains("INDEXED BY files_table") ->
                result(if (rangeEnds.size > 1) rangeEnds.removeFirst() else rangeEnds.first())
            sql == HogliteNames.LIVE_NAMESPACE_CANDIDATES ->
                result(*t.candidates(args!![0].asText()).map { nsRow(it) }.toTypedArray())
            // The listing's one page of live namespaces at head 0 (fewer
            // than a page), and none dropped after head 0.
            sql.startsWith(
                "SELECT id, name, contained_field, contained_value FROM namespaces INDEXED BY namespaces_live",
            ) ->
                result(*t.namespaces.filter { !it.dropped }.sortedBy { it.name }.map { nsRow(it) }.toTypedArray())
            sql.startsWith(
                "SELECT id, name, contained_field, contained_value, dropped_snapshot FROM namespaces WHERE",
            ) -> result()
            sql.startsWith("SELECT contained_field, contained_value FROM namespaces WHERE id = ?") ->
                t.byId(args!![0].asLong()).let { result(listOf(it.field, it.value)) }
            sql.startsWith("SELECT (SELECT next_file_id") -> result(listOf(1, 0, 0))
            sql.startsWith("SELECT (SELECT COUNT(*) FROM table_versions") ->
                result(listOf(if (t.candidates(args!![0].asText()).firstOrNull()?.id in t.held) 1 else 0))
            sql.startsWith("SELECT COUNT(*) FROM namespaces WHERE name = ? COLLATE NOCASE AND id <> (") -> {
                val live = t.candidates(args!![0].asText()).firstOrNull()
                result(listOf(t.namespaces.count { Identifiers.foldEquals(it.name, args[0].asText()) && it !== live }))
            }
            sql.contains("instr(path, '%') > 0 ORDER BY path") -> {
                val table = sql.substringAfter("FROM ").substringBefore(" ")
                val after = args!![0].asText()
                val inclusive = sql.contains("path >= ?")
                val rows =
                    pathsIn(t, table, after, args[1].asText())
                        .filter { '%' in it && (inclusive || it > after) }
                        .take(HogliteCatalogStore.CONTAINMENT_SCAN_PAGE)
                result(*rows.map { listOf(it) }.toTypedArray())
            }
            sql.startsWith("SELECT path FROM ") && sql.endsWith("LIMIT 1") -> {
                val table = sql.substringAfter("FROM ").substringBefore(" ")
                pathsIn(t, table, args!![0].asText(), args[1].asText()).firstOrNull()?.let { result(listOf(it)) }
                    ?: result()
            }
            // The count a CatalogNotEmpty message reports.
            else -> result(listOf(nonEmpty?.second ?: 0))
        }

    private fun batchItem(q: JsonNode): Map<String, Any?> {
        batchItemAnswer?.let { return mapOf("status" to it.first, "body" to it.second) }
        val t =
            tenants[q["tenant"].asText()]
                ?: return mapOf("status" to 404, "body" to mapOf("error" to "tenant does not exist"))
        return buildMap {
            put("status", 200)
            put("body", query(t, q["sql"].asText()))
            t.manifestDataPath?.let { put("data_path", it) }
        }
    }

    /** The value a guard's COUNT(*) returns on [t]. */
    private fun count(
        t: Tenant,
        sql: String,
        args: JsonNode?,
    ): Long {
        fun nsArg() = t.byId(args!![0].asLong())
        return when {
            sql.contains("sqlite_master") && sql.contains("'meta'") -> if (t.name == null) 0 else 1
            sql == HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL -> foreignKeys
            sql == HogliteCatalogStore.NAME_GUARD_SQL -> if (t.name == args!![0].asText()) 1 else 0
            sql == HogliteCatalogStore.DROP_FENCE_SQL -> if (t.dropping || t.migrationFrozen) 0 else 1
            nonEmpty != null && sql.contains(nonEmpty!!.first) -> nonEmpty!!.second
            sql == "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL" ->
                if (nsArg().dropped) 0 else 1
            sql == "SELECT COUNT(*) FROM namespaces WHERE id = ? AND contained_field IS NOT NULL" ->
                if (nsArg().field != null) 1 else 0
            sql == "SELECT COUNT(*) FROM table_versions WHERE namespace_id = ?" ||
                sql == "SELECT COUNT(*) FROM views WHERE namespace_id = ?" ->
                if (args!![0].asLong() in t.held) 1 else 0
            sql.startsWith("SELECT COUNT(*) FROM tables WHERE namespace_id = ?") ->
                if (args!![0].asLong() in t.liveTables) 1 else 0
            sql == "SELECT COUNT(*) FROM namespaces WHERE name = ? COLLATE NOCASE AND id <> ?" ->
                t.namespaces.count {
                    Identifiers.foldEquals(it.name, args!![0].asText()) && it.id != args[1].asLong()
                }.toLong()
            sql.startsWith("SELECT (SELECT COUNT(*) FROM files WHERE path >= ?") -> t.raceHits
            sql.startsWith("SELECT COUNT(*) FROM namespaces WHERE contained_field = ?") ->
                t.namespaces.count {
                    !it.dropped && it.field == args!![0].asText() && it.value == args[1].asLong() &&
                        it.id != args[2].asLong()
                }.toLong()
            else -> -1 // "passes": the statement's own expectation
        }
    }

    private fun tx(
        t: Tenant,
        statements: JsonNode,
    ): Pair<Int, Map<String, Any?>> {
        beforeWrite?.let {
            beforeWrite = null
            it(t)
        }
        txStatements += statements.map { it["sql"].asText() }
        for ((i, st) in statements.withIndex()) {
            val expected = st["expect_scalar_int"]?.asLong() ?: continue
            val actual = count(t, st["sql"].asText(), st["args"]).takeIf { it >= 0 } ?: expected
            if (actual != expected) {
                val error = "expect_failed: expectation failed at statement $i"
                return 409 to mapOf("error" to error, "guard_index" to i + 1)
            }
        }
        for (st in statements) {
            val sql = st["sql"].asText()
            if (sql.startsWith("INSERT INTO meta")) {
                t.name = st["args"][0].asText()
                t.dataPath = st["args"][1].asText()
            }
            if (sql == "UPDATE meta SET dropping = 1 WHERE id = 1") t.dropping = true
            if (sql.startsWith("UPDATE namespaces SET contained_field")) {
                val args = st["args"]
                t.byId(args[2].asLong()).apply {
                    field = args[0].takeUnless { it.isNull }?.asText()
                    value = args[1].takeUnless { it.isNull }?.asLong()
                }
            }
        }
        // A create reads its meta row back in the transaction (#682).
        val results =
            statements.map {
                val sql = it["sql"].asText()
                when {
                    sql == store.metaSql && t.name != null -> result(metaRow(t))
                    sql == HogliteSql.READBACK_DDL ->
                        result(listOf(1L, 1L, 1L, (t.namespaces.maxOfOrNull { n -> n.id } ?: 0L) + 1L))
                    else -> result()
                }
            }
        return 200 to mapOf("results" to results)
    }

    private fun seed(
        tenantId: String,
        name: String,
        dataPath: String = "s3://bucket/$name",
        /** The manifest's value; defaults to the row's. Null seeds a legacy tenant. */
        manifestDataPath: String? = dataPath,
    ) {
        tenants[tenantId] =
            Tenant().apply {
                this.name = name
                this.dataPath = dataPath
                this.manifestDataPath = manifestDataPath
            }
    }

    @Test
    fun `create bootstraps the tenant the resolver names in one guarded transaction`() {
        val info = store.createCatalog("wh", "s3://bucket/wh", "me", "hello")

        assertThat(info.name).isEqualTo("wh")
        assertThat(info.dataPath).isEqualTo("s3://bucket/wh")
        assertThat(info.headSnapshotId).isZero()
        assertThat(tenants.keys).containsExactly("t-wh-1")
        // The tenant is probed (absent: this call's PUT makes it) before the create.
        assertThat(requests[0]).isEqualTo("POST /v1/t/t-wh-1/query")
        assertThat(requests[1]).isEqualTo("PUT /v1/tenants/t-wh-1")
        // The enforcement probe reads the new tenant before anything is written to it.
        assertThat(requests[2]).isEqualTo("POST /v1/t/t-wh-1/query")
        // The duplicate guard is statement 0, before any DDL.
        assertThat(requests[3]).startsWith("POST /v1/t/t-wh-1/tx :: SELECT COUNT(*) FROM sqlite_master")
        // The enforcement probe is statement 1, still before any DDL.
        assertThat(txStatements.single()[1]).isEqualTo(HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL)
        // Snapshot 0 is stamped by the engine's clock in the transaction, not
        // a time this pod bound (#672): author and message are the only
        // parameters.
        val boot = txStatements.single()
        assertThat(boot[boot.size - 2]).isEqualTo(
            "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                "VALUES (0, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), ?, ?, 0)",
        )
        // The new catalog is read back in the transaction, not after it (#682).
        assertThat(boot.last()).isEqualTo(store.metaSql)
        assertThat(requests).hasSize(4)
        assertThat(resolved.get()).isEqualTo(1)
    }

    /**
     * The schema's FOREIGN KEYs hold only with `PRAGMA foreign_keys` on,
     * which hoglite sets on every tenant connection. A connection that
     * reads 0 is a misconfigured engine: the bootstrap refuses (503, so
     * the caller retries once it is fixed) and lays no schema down.
     */
    @Test
    fun `create refuses a tenant whose connection does not enforce foreign keys`() {
        foreignKeys = 0

        val failure = catchThrowable { store.createCatalog("wh", "s3://bucket/wh", null, null) }

        assertThat(failure)
            .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("does not enforce foreign keys")
            .hasMessageContaining("t-wh-1")
        assertThat(tenants["t-wh-1"]!!.name).isNull()
        assertThat(catchThrowable { store.getCatalog("wh") }).isInstanceOf(HoglakeException.NotFound::class.java)
    }

    /**
     * An engine that refuses to report the flag at all (a build denying the
     * pragma) is the same misconfiguration: 503, not the Validation the
     * generic refusal mapping would give the caller, and no bootstrap sent.
     */
    @ParameterizedTest
    @ValueSource(ints = [409, 422])
    fun `create refuses a tenant whose engine will not report foreign-key enforcement`(status: Int) {
        probeRefusal = status to mapOf("code" to "refused", "error" to "not authorized")

        val failure = catchThrowable { store.createCatalog("wh", "s3://bucket/wh", null, null) }

        assertThat(failure)
            .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("refused to report PRAGMA foreign_keys")
            .hasMessageContaining("not authorized")
        assertThat(txStatements).isEmpty()
        assertThat(tenants["t-wh-1"]!!.name).isNull()
    }

    /**
     * An engine that cannot answer the probe (503) is unavailable now, not
     * a refused bootstrap later: the in-transaction guard would map a 409
     * or 422 there to Validation.
     */
    @Test
    fun `create answers 503 when the engine cannot answer the foreign-key probe`() {
        probeRefusal = 503 to mapOf("error" to "lease lost")

        val failure = catchThrowable { store.createCatalog("wh", "s3://bucket/wh", null, null) }

        assertThat(failure)
            .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("lease lost")
        assertThat(txStatements).isEmpty()
        assertThat(tenants["t-wh-1"]!!.name).isNull()
    }

    @Test
    fun `a create on a tenant that already holds a catalog is AlreadyExists and changes nothing`() {
        val untemplated = HogliteCatalogStore(client, { "t-$it-1" })
        seed("t-wh-1", "wh", "s3://bucket/old")

        val failure = catchThrowable { untemplated.createCatalog("wh", "s3://bucket/new", null, null) }

        assertThat(failure)
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessageContaining("'wh'")
            .hasMessageContaining("set at create")
        assertThat(tenants["t-wh-1"]!!.dataPath).isEqualTo("s3://bucket/old")
        // Decided from the tenant's own schema: no PUT, no bootstrap statement.
        assertThat(requests).containsExactly("POST /v1/t/t-wh-1/query", "POST /v1/t/t-wh-1/query")

        // The same path is the plain duplicate.
        requests.clear()
        assertThatThrownBy { untemplated.createCatalog("wh", "s3://bucket/old", null, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("catalog 'wh' already exists")
        assertThat(requests).containsExactly("POST /v1/t/t-wh-1/query", "POST /v1/t/t-wh-1/query")
    }

    @Test
    fun `a duplicate create of a live catalog leaves it intact whatever shape hoglite's answer has`() {
        // The tenant is absent at the probe and a racing create bootstraps
        // it before this call's PUT, which hoglite then answers exactly as
        // it answers a fresh create (no `existing`: the pod holds the
        // tenant). The bootstrap guard, not the answer, says AlreadyExists,
        // and the live catalog is never deleted.
        beforePut = { seed("t-wh-1", "wh") }

        assertThatThrownBy { store.createCatalog("wh", "s3://bucket/wh", null, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
        assertThat(requests.map { it.substringBefore(" ::") })
            .containsExactly(
                "POST /v1/t/t-wh-1/query",
                "PUT /v1/tenants/t-wh-1",
                "POST /v1/t/t-wh-1/query",
                "POST /v1/t/t-wh-1/tx",
            )
        assertThat(tenants["t-wh-1"]!!.name).isEqualTo("wh")
        assertThat(tenants["t-wh-1"]!!.dataPath).isEqualTo("s3://bucket/wh")
    }

    @Test
    fun `a create whose bootstrap fails never deletes the tenant, and a retry completes it`() {
        authorityRefusal = "/v1/t/t-wh-1/tx" to 403

        assertThatThrownBy { store.createCatalog("wh", "s3://bucket/wh", null, null) }
            .isInstanceOf(HoglakeException.Forbidden::class.java)
        // MUTATION: delete the tenant after a failed bootstrap and this
        // request list grows a DELETE and the tenant is gone.
        assertThat(requests.map { it.substringBefore(" ::") })
            .containsExactly(
                "POST /v1/t/t-wh-1/query",
                "PUT /v1/tenants/t-wh-1",
                "POST /v1/t/t-wh-1/query",
                "POST /v1/t/t-wh-1/tx",
            )
        assertThat(tenants).containsKey("t-wh-1")
        assertThat(tenants["t-wh-1"]!!.name).isNull()

        // The same create again completes it: the probe finds no catalog,
        // the PUT is idempotent, and the bootstrap runs.
        authorityRefusal = null
        requests.clear()
        assertThat(store.createCatalog("wh", "s3://bucket/wh", null, null).name).isEqualTo("wh")
        assertThat(tenants["t-wh-1"]!!.name).isEqualTo("wh")

        // AlreadyExists from the bootstrap guard: a racing create's catalog
        // landed after the PUT, and it stays.
        tenants.clear()
        beforeWrite = { t ->
            t.name = "wh"
            t.dataPath = "s3://bucket/wh"
        }
        requests.clear()
        assertThatThrownBy { store.createCatalog("wh", "s3://bucket/wh", null, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
        assertThat(requests.map { it.substringBefore(" ::") })
            .containsExactly(
                "POST /v1/t/t-wh-1/query",
                "PUT /v1/tenants/t-wh-1",
                "POST /v1/t/t-wh-1/query",
                "POST /v1/t/t-wh-1/tx",
            )
        assertThat(tenants["t-wh-1"]!!.name).isEqualTo("wh")
    }

    @Test
    fun `a failed bootstrap on a tenant that holds a catalog by then leaves the catalog`() {
        // Absent at the probe; a racing create bootstraps it before the PUT
        // (hoglite's 200 says nothing of it); this call's bootstrap then
        // fails for a reason other than the guard. Nothing is deleted and
        // the failure surfaces as it is.
        beforePut = { seed("t-wh-1", "wh") }
        authorityRefusal = "/v1/t/t-wh-1/tx" to 403

        assertThatThrownBy { store.createCatalog("wh", "s3://bucket/wh", null, null) }
            .isInstanceOf(HoglakeException.Forbidden::class.java)
        assertThat(requests.map { it.substringBefore(" ::") })
            .containsExactly(
                "POST /v1/t/t-wh-1/query",
                "PUT /v1/tenants/t-wh-1",
                "POST /v1/t/t-wh-1/query",
                "POST /v1/t/t-wh-1/tx",
            )
        assertThat(tenants["t-wh-1"]!!.name).isEqualTo("wh")
    }

    @Test
    fun `a drop never deletes a tenant whose catalog never bootstrapped`() {
        for (tenant in listOf("t-wh-1", "t-x-1")) {
            val catalog = tenant.removePrefix("t-").removeSuffix("-1")
            tenants[tenant] = Tenant().apply { manifestDataPath = "s3://bucket/$catalog" }
            requests.clear()
            assertThatThrownBy { store.dropCatalog(catalog, null, null) }
                .describedAs(catalog)
                .isInstanceOf(HoglakeException.NotFound::class.java)
                .hasMessageContaining("holds no catalog")
                .hasMessageContaining("an operator removes the tenant")
            assertThat(requests.map { it.substringBefore(" ::") })
                .describedAs(catalog)
                .containsExactly("POST /v1/t/$tenant/query")
            assertThat(tenants).describedAs(catalog).containsKey(tenant)
        }
        // A create completes the catalog on an unbootstrapped tenant, which then
        // drops the fenced way.
        assertThat(store.createCatalog("wh", "s3://bucket/wh", null, null).dataPath).isEqualTo("s3://bucket/wh")
        assertThat(store.dropCatalog("wh", null, null).dataPath).isEqualTo("s3://bucket/wh")
        assertThat(tenants).doesNotContainKey("t-wh-1")

        // A `meta` table WITHOUT its row is not an unbootstrapped tenant: the
        // bootstrap writes both at once, so only raw SQL leaves this shape.
        // Refused as damage; the tenant stays, with no fence and no delete.
        // The third read is the refusal's migration probe (migrationRefusal):
        // an empty `meta` is also what a converged-schema cutover leaves.
        tenants["t-y-1"] = Tenant().apply { metaRowDeleted = true }
        requests.clear()
        assertThatThrownBy { store.dropCatalog("y", null, null) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("no metadata row")
        assertThat(requests.map { it.substringBefore(" ::") })
            .containsExactly("POST /v1/t/t-y-1/query", "POST /v1/t/t-y-1/query", "POST /v1/t/t-y-1/query")
        assertThat(tenants).containsKey("t-y-1")
    }

    @Test
    fun `a drop refused for undrained removals names the pending count`() {
        nonEmpty = "FROM removals" to 2L
        seed("t-ok-1", "ok")
        val placedStore = HogliteCatalogStore(client, { "t-$it-1" }, dataPathTemplate = "s3://bucket/{catalog}")
        val failure = catchThrowable { placedStore.dropCatalog("ok", null, null) }
        assertThat(failure).isInstanceOf(HoglakeException.CatalogNotEmpty::class.java)
        assertThat((failure as HoglakeException.CatalogNotEmpty).reason)
            .isEqualTo(CatalogNotEmptyReason.REMOVALS_PENDING)
        assertThat(failure)
            .hasMessageContaining("2 removal(s) are not drained")
            .hasMessageContaining("outside the catalog's data_path stays queued")
            .hasMessageContaining("an operator deletes that row")

        // Without a placement template or legacy manifest header (unverified data_path), cleanup refuses it.
        seed("t-legacy-1", "legacy")
        tenants["t-legacy-1"]!!.manifestDataPath = null
        val untemplated = HogliteCatalogStore(client, { "t-$it-1" })
        val unverified = catchThrowable { untemplated.dropCatalog("legacy", null, null) }
        assertThat(unverified).isInstanceOf(HoglakeException.CatalogNotEmpty::class.java)
        assertThat(unverified).hasMessageContaining("predates the trusted data_path")
    }

    @Test
    fun `an answer drops and counts each file outside the trusted prefix, and a legacy tenant drops none`() {
        val trusted =
            HogliteCatalogStore.MetaRow("wh", "s3://bucket/wh", 1, 1, 0, null, null, false, dataPathTrusted = true)
        val legacy =
            HogliteCatalogStore.MetaRow("wh", "s3://bucket/wh", 1, 1, 0, null, null, false, dataPathTrusted = false)
        val inside = listOf("s3://bucket/wh/data/a.parquet", "s3://bucket/wh/data/b.parquet")
        val outside = listOf("s3://victim/x.parquet", "s3://bucket/wh2/y.parquet", "s3://bucket/wh/../z.parquet")
        val meters = SimpleMeterRegistry()
        Metrics.bind(meters)
        try {
            for (surface in listOf("scan", "files", "changes")) {
                assertThat(store.underTrustedPrefix("wh", trusted, surface, inside + outside) { listOf(it) })
                    .describedAs(surface)
                    .containsExactlyElementsOf(inside)
                assertThat(
                    meters.find("hoglake_path_outside_data_path_total")
                        .tags("catalog", "wh", "surface", surface).counter()?.count(),
                ).describedAs(surface).isEqualTo(3.0)
            }
            // An item is judged on EVERY path it carries (a file and its DV):
            // one outside takes the item with it.
            val pairs = listOf(inside[0] to inside[1], inside[0] to outside[0])
            assertThat(
                store.underTrustedPrefix("wh", trusted.dataPath, "compaction", pairs) { listOf(it.first, it.second) },
            ).containsExactly(pairs[0])
            assertThat(
                meters.find("hoglake_path_outside_data_path_total")
                    .tags("catalog", "wh", "surface", "compaction").counter()?.count(),
            ).isEqualTo(1.0)
            // A legacy tenant's only prefix is the row's own: nothing is judged.
            assertThat(store.underTrustedPrefix("wh", legacy, "scan", inside + outside) { listOf(it) })
                .containsExactlyElementsOf(inside + outside)
            assertThat(
                meters.find("hoglake_path_outside_data_path_total").tags("catalog", "wh", "surface", "scan")
                    .counter()?.count(),
            ).isEqualTo(3.0)
        } finally {
            Metrics.clear()
            meters.close()
        }
    }

    @Test
    fun `create refuses an invalid name or data path before any request`() {
        for ((name, path) in listOf("Bad" to "s3://bucket/x", "ok" to "s3://", "ok" to "s3://b/../x", "ok" to "/tmp")) {
            assertThat(catchThrowable { store.createCatalog(name, path, null, null) })
                .`as`("$name $path")
                .isInstanceOf(HoglakeException.Validation::class.java)
        }
        // The Hoglite-only rule (the header carries printable ASCII alone),
        // before the tenant PUT; PostgreSQL accepts this path.
        assertThat(catchThrowable { store.createCatalog("ok", "s3://bucket/café", null, null) })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("printable ASCII")
        assertThat(requests).isEmpty()
    }

    @Test
    fun `create refuses a data_path overlapping another backend's catalog before any request`() {
        // The selector's view of the other backend: one PostgreSQL catalog.
        val peers = listOf(CatalogInfo(7, "pg", "s3://bucket/pg", 0, 0))
        val checked = HogliteCatalogStore(client, { "t-$it-1" }, peerCatalogs = { peers })

        // Equal, trailing-slash, nested-under and parent-of, as the
        // PostgreSQL check refuses them (CatalogServiceIntegrationTest).
        for (bad in listOf("s3://bucket/pg", "s3://bucket/pg/", "s3://bucket/pg/deeper", "s3://bucket")) {
            assertThat(catchThrowable { checked.createCatalog("wh", bad, null, null) })
                .`as`(bad)
                .isInstanceOf(HoglakeException.Validation::class.java)
                .hasMessageContaining("overlaps catalog 'pg'")
        }
        // A same-name catalog on the other backend is another catalog, not a recreate.
        assertThat(catchThrowable { checked.createCatalog("pg", "s3://bucket/pg", null, null) })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("overlaps catalog 'pg'")
        // Refused before the tenant PUT: no tenant to clean up.
        assertThat(requests).isEmpty()
        assertThat(tenants).isEmpty()

        // The string-prefix sibling stays legal.
        val placed =
            HogliteCatalogStore(
                client,
                { "t-$it-1" },
                peerCatalogs = { peers },
                dataPathTemplate = "s3://bucket/{catalog}",
            )
        assertThat(placed.createCatalog("pg2", "s3://bucket/pg2", null, null).dataPath).isEqualTo("s3://bucket/pg2")
        assertThat(tenants.keys).containsExactly("t-pg2-1")
    }

    @Test
    fun `with a data_path template the placement is checked first and the overlap check still runs`() {
        // HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE keeps hoglite placements apart,
        // not off a PostgreSQL catalog under the same prefix.
        val reads = AtomicInteger()
        val peers = listOf(CatalogInfo(7, "pg", "s3://warehouse", 0, 0))
        val checked =
            HogliteCatalogStore(
                client,
                { "t-$it-1" },
                peerCatalogs = { peers.also { reads.incrementAndGet() } },
                dataPathTemplate = "s3://warehouse/{catalog}",
            )

        // A misplaced create is the template's 422, and reads no peers.
        assertThat(catchThrowable { checked.createCatalog("wh", "s3://elsewhere/wh", null, null) })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
        assertThat(reads.get()).isZero()

        // Its own placement, nested under the PostgreSQL catalog, is the overlap 422.
        assertThat(catchThrowable { checked.createCatalog("wh", "s3://warehouse/wh", null, null) })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("overlaps catalog 'pg'")
        assertThat(reads.get()).isOne()
        assertThat(requests).isEmpty()
        assertThat(tenants).isEmpty()
    }

    @Test
    fun `create accepts a numeric-leading name as Postgres does since V13`() {
        val name = "0e9b1c52-7f3a-4d6e-9a41-2b8c5d7e1f60"

        assertThat(store.createCatalog(name, "s3://bucket/$name", null, null).name).isEqualTo(name)
    }

    @Test
    fun `storage usage counts every file and DV row and only undrained removals`() {
        seed("t-wh-1", "wh")
        usage = listOf(100, 20, 3)

        val footprint = store.storageUsage("wh")

        assertThat(footprint.trackedBytes).isEqualTo(120)
        assertThat(footprint.pendingDeleteFiles).isEqualTo(3)
        // StorageUsageRepo's contract: ended rows still occupy storage.
        assertThat(HogliteCatalogStore.STORAGE_RANGE_SQL).doesNotContain("end_snapshot")
        assertThat(HogliteCatalogStore.STORAGE_RANGE_SQL).contains("FROM removals WHERE drained_at IS NULL")
    }

    @Test
    fun `storage usage refuses a byte total that overflows`() {
        seed("t-wh-1", "wh")
        usage = listOf(Long.MAX_VALUE, 1, 0)

        assertThat(catchThrowable { store.storageUsage("wh") }).isInstanceOf(ArithmeticException::class.java)
    }

    @Test
    fun `a file range end that does not pass the range start fails the read`() {
        seed("t-wh-1", "wh")
        rangeEnds.addAll(listOf(listOf(1, 5, 10), listOf(1, 4, 20)))
        val ranges = AtomicInteger()

        // Without the guard the walk reads the same range forever.
        val thrown =
            catchThrowable {
                assertTimeoutPreemptively(Duration.ofSeconds(10)) {
                    store.catalogOperation("wh") {
                        store.fileRanges("wh", listOf(1L), 5, 10) { ranges.incrementAndGet() }
                    }
                }
            }

        assertThat(thrown)
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("FileKey(tableId=1, begin=4, id=20)")
            .hasMessageContaining("FileKey(tableId=1, begin=5, id=10)")
        assertThat(ranges.get()).isEqualTo(1)
    }

    @Test
    fun `get of a catalog whose tenant does not exist is NotFound`() {
        assertThat(catchThrowable { store.getCatalog("gone") })
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("'gone'")
    }

    /**
     * The resolver is the caller's mapping, and a wrong one (a token whose
     * `cat` is one catalog and whose `rtg.t` is another's tenant) must not
     * serve the other catalog under the requested name (#670). The answer
     * is the missing-catalog 404, naming only the requested catalog.
     */
    @Test
    fun `get of a catalog whose tenant holds another catalog is NotFound and does not name that catalog`() {
        seed("t-acme-1", "globex") // acme's tenant id holds globex

        val failure = catchThrowable { store.getCatalog("acme") }

        assertThat(failure)
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("'acme'")
        assertThat(failure.message).doesNotContain("globex")
    }

    @Test
    fun `a read of a catalog whose tenant holds another catalog is NotFound`() {
        seed("t-acme-1", "globex")
        usage = listOf(100, 20, 3)

        assertThat(catchThrowable { store.storageUsage("acme") })
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("'acme'")
        // The containment read answers "no catalog" rather than globex's mark.
        tenants["t-acme-1"]!!.namespaces += Ns(1, "team_42", field = "team_id", value = 42)
        assertThat(store.liveContainment("acme", "team_42")).isNull()
    }

    /**
     * A namespace- or table-scoped write answers from its pre-flight read
     * before the transaction: a stale expected id is a 409, a contained
     * namespace a 403, a stale table UUID a 409 carrying the live one.
     * Under a mis-mapped tenant those would be the OTHER catalog's rows,
     * so the pre-flight read (liveNamespace, with the meta row) refuses
     * first with the plain missing-catalog 404, and nothing is sent.
     */
    @Test
    fun `a write to a catalog whose tenant holds another catalog is NotFound before its pre-flight answers`() {
        seed("t-acme-1", "globex")
        val t = tenants["t-acme-1"]!!.apply { namespaces += Ns(1, "team_42", field = "team_id", value = 42) }

        // Would be CommitConflict (identity) or Forbidden (contained) from globex's rows.
        val drop = catchThrowable { store.dropNamespace("acme", "team_42", 99, "me", "drop", false) }
        // Would be TableRecreated, naming globex's live table UUID.
        val truncate = catchThrowable { store.truncateTable("acme", "team_42", "t", UUID.randomUUID(), "me", "cut") }

        for (failure in listOf(drop, truncate)) {
            assertThat(failure)
                .isExactlyInstanceOf(HoglakeException.NotFound::class.java)
                .hasMessageContaining("'acme'")
            assertThat(failure.message).doesNotContain("globex", "contained", "identity", "incarnation")
        }
        assertThat(writes()).isEmpty()
        assertThat(t.byId(1).dropped).isFalse()
    }

    /**
     * A write whose pre-flight reads pass (here, the tenant is remapped
     * between them and the transaction; the same shape as a write with
     * no pre-flight read) reaches the engine, and the fence's name guard
     * refuses it inside the transaction, so nothing is written to the
     * other catalog and the answer is the plain missing-catalog 404.
     */
    @Test
    fun `a write that reaches another catalog's tenant is refused by the name guard and writes nothing`() {
        seed("t-acme-1", "acme")
        val t = tenants["t-acme-1"]!!.apply { namespaces += Ns(1, "ns") }
        beforeWrite = { it.name = "globex" }

        val failure = catchThrowable { store.dropNamespace("acme", "ns", null, "me", "drop", true) }

        assertThat(failure)
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("'acme'")
        assertThat(failure.message).doesNotContain("globex", "being dropped")
        assertThat(writes().single()[0]).isEqualTo(HogliteCatalogStore.NAME_GUARD_SQL)
        assertThat(t.byId(1).dropped).isFalse()
    }

    @Test
    fun `drop of a catalog whose tenant holds another catalog is NotFound and deletes nothing`() {
        seed("t-acme-1", "globex")

        val failure = catchThrowable { store.dropCatalog("acme", null, null) }

        assertThat(failure)
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("'acme'")
        assertThat(failure.message).doesNotContain("globex")
        assertThat(tenants["t-acme-1"]!!.name).isEqualTo("globex")
        assertThat(tenants["t-acme-1"]!!.dropping).isFalse()
        assertThat(requests.filterNot { it.contains("/query") }).isEmpty()
    }

    @Test
    fun `list reads the named catalogs in one batch and skips missing or foreign tenants`() {
        seed("t-a-1", "a")
        seed("t-b-1", "b")
        seed("t-d-1", "a") // a tenant whose meta names another catalog

        val listed = store.listCatalogs(setOf("b", "a", "c", "d", "a"))

        assertThat(listed.map { it.name }).containsExactly("b", "a")
        assertThat(listed.map { it.dataPath }).containsExactly("s3://bucket/b", "s3://bucket/a")
        assertThat(requests).containsExactly("POST /v1/query-batch")
    }

    @Test
    fun `list via query-batch honors legacy manifest data_path when it disagrees with meta row`() {
        seed("t-b-1", "b")
        tenants["t-b-1"]!!.manifestDataPath = "s3://bucket/manifest-b"

        val listed = store.listCatalogs(setOf("b"))

        assertThat(listed.map { it.name }).containsExactly("b")
        assertThat(listed.map { it.dataPath }).containsExactly("s3://bucket/manifest-b")
        assertThat(requests).containsExactly("POST /v1/query-batch")
    }

    @Test
    fun `missing manifest data_path header after previously serving one fails closed on single and batch reads`() {
        seed("t-a-1", "a")
        seed("t-b-1", "b")
        // First read observes and remembers legacy manifest data_path for both tenants.
        assertThat(store.getCatalog("a").dataPath).isEqualTo("s3://bucket/a")
        assertThat(store.listCatalogs(setOf("b")).map { it.dataPath }).containsExactly("s3://bucket/b")

        // If the manifest data_path subsequently disappears, both single and batch reads fail closed (503).
        tenants["t-a-1"]!!.manifestDataPath = null
        tenants["t-b-1"]!!.manifestDataPath = null
        assertThat(catchThrowable { store.getCatalog("a") })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining(HogliteClient.DATA_PATH_HEADER)
        assertThat(catchThrowable { store.listCatalogs(setOf("b")) })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining(HogliteClient.DATA_PATH_HEADER)

        // A tenant that has never served a manifest data_path is still allowed.
        seed("t-c-1", "c")
        tenants["t-c-1"]!!.manifestDataPath = null
        assertThat(store.getCatalog("c").dataPath).isEqualTo("s3://bucket/c")

        // An acknowledged write whose 200 response drops X-Hoglite-Data-Path preserves CommitOutcomeUnknown.
        seed("t-w-1", "w")
        assertThat(store.getCatalog("w").dataPath).isEqualTo("s3://bucket/w")
        tenants["t-w-1"]!!.manifestDataPath = null
        val writeFailure =
            catchThrowable {
                client.tx(
                    "t-w-1",
                    "tx-drop-header",
                    null,
                    listOf(HogliteStatement("SELECT 1")),
                )
            }
        assertThat(writeFailure).isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        assertThat((writeFailure as HoglakeException.CommitOutcomeUnknown).applied).isTrue()
    }

    @Test
    fun `createCatalog refuses an unbootstrapped partial tenant whose legacy manifest data_path differs`() {
        // An unbootstrapped tenant left behind by an older create holding a mismatched legacy manifest data_path.
        tenants["t-partial-1"] = Tenant().apply { manifestDataPath = "s3://bucket/other-prefix" }
        val placedStore = HogliteCatalogStore(client, { "t-$it-1" }, dataPathTemplate = "s3://bucket/{catalog}")

        val failure = catchThrowable { placedStore.createCatalog("partial", "s3://bucket/partial", null, null) }

        assertThat(failure)
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessageContaining("data_path")
        // Refused before bootstrap: tenant still has no catalog name.
        assertThat(tenants["t-partial-1"]!!.name).isNull()
    }

    @Test
    fun `cold process createCatalog refuses template provisioning that overlaps a durable legacy prefix`() {
        // Fresh client (empty liveDataPaths cache, as after a pod restart) provisioning under a template
        // while a legacy tenant durably owns an overlapping parent prefix.
        overlapWith = "s3://bucket"
        val coldClient = HogliteClient("http://127.0.0.1:${server.address.port}")
        val coldStore = HogliteCatalogStore(coldClient, { "t-$it-1" }, dataPathTemplate = "s3://bucket/{catalog}")

        val failure = catchThrowable { coldStore.createCatalog("sub", "s3://bucket/sub", null, null) }

        assertThat(failure)
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("overlaps another catalog's")
        assertThat(tenants).doesNotContainKey("t-sub-1")
        overlapWith = null

        // Reading a legacy tenant whose manifest data_path disagrees with the current template still caches
        // its prefix so subsequent template creates in the same process cannot overlap it either.
        seed("t-legacy-1", "legacy", dataPath = "s3://bucket/sub/nested")
        tenants["t-legacy-1"]!!.manifestDataPath = "s3://bucket/sub/nested"
        coldStore.getCatalog("legacy")
        val overlapAfterRead = catchThrowable { coldStore.createCatalog("sub", "s3://bucket/sub", null, null) }
        assertThat(overlapAfterRead)
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("overlaps")
        assertThat(tenants).doesNotContainKey("t-sub-1")
    }

    @Test
    fun `createCatalog without template accepts engine-served data_path and refuses when none is served`() {
        val noTemplateStore = HogliteCatalogStore(client, { "t-$it-1" }, dataPathTemplate = null)

        // Legacy engine echoes X-Hoglite-Data-Path: provisioning succeeds without a template.
        echoHeader = true
        val created = noTemplateStore.createCatalog("legacy_ok", "s3://bucket/legacy_ok", null, null)
        assertThat(created.dataPath).isEqualTo("s3://bucket/legacy_ok")

        // Dumb-DB engine serves no X-Hoglite-Data-Path: refused 503 before bootstrap without deleting the tenant.
        echoHeader = false
        val refused = catchThrowable { noTemplateStore.createCatalog("no_anchor", "s3://bucket/no_anchor", null, null) }
        assertThat(refused)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
        assertThat(tenants["t-no_anchor-1"]?.name).isNull()
        assertThat(requests.none { it.startsWith("DELETE /v1/tenants/t-no_anchor-1") }).isTrue()
    }

    @Test
    fun `unanchored createCatalog refusal never deletes a tenant concurrently bootstrapped by another replica`() {
        val noTemplateStore = HogliteCatalogStore(client, { "t-$it-1" }, dataPathTemplate = null)
        echoHeader = false
        // Simulate another replica (with HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE set) creating and bootstrapping the
        // tenant between this replica's 404 probe and its idempotent tenant PUT.
        beforePut = {
            seed("t-raced-1", "raced", "s3://bucket/raced")
            tenants["t-raced-1"]!!.manifestDataPath = null
        }
        val refused = catchThrowable { noTemplateStore.createCatalog("raced", "s3://bucket/raced", null, null) }
        assertThat(refused)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
        assertThat(tenants["t-raced-1"]?.name).isEqualTo("raced")
        assertThat(requests.none { it.startsWith("DELETE /v1/tenants/t-raced-1") }).isTrue()
    }

    @Test
    fun `legacy engine-served data_path stays trusted for reads even when template points elsewhere`() {
        val relocatedStore = HogliteCatalogStore(client, { "t-$it-1" }, dataPathTemplate = "s3://new-bucket/{catalog}")
        val row = listOf<Any?>("legacy", "s3://legacy-bucket/legacy", 1L, 1L, 0L, null, null, 0L)
        val meta = relocatedStore.metaRow("legacy", row, served = "s3://legacy-bucket/legacy")
        assertThat(meta.dataPath).isEqualTo("s3://legacy-bucket/legacy")
        assertThat(meta.dataPathTrusted).isTrue()

        // Storage-acting paths still refuse template mismatch via placedDataPath.
        val trusted = relocatedStore.trustedDataPath("legacy", meta)
        assertThat(
            catchThrowable {
                relocatedStore.placedDataPath(
                    catalog = "legacy",
                    trusted = trusted,
                    template = "s3://new-bucket/{catalog}",
                    surface = "cleanup",
                ) { placed -> IllegalStateException("mismatch:$placed") }
            },
        )
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("s3://new-bucket/legacy")
    }

    @Test
    fun `createOrReplaceTable rejects initial files whose totals overflow 64-bit integer`() {
        seed("t-ov-1", "ov")
        tenants["t-ov-1"]!!.namespaces += Ns(1L, "ns")
        val files =
            listOf(
                com.posthog.hoglake.model.FileRegistration(
                    path = "s3://bucket/ov/data/ns/t/f1.parquet",
                    recordCount = 1L,
                    fileSizeBytes = Long.MAX_VALUE,
                ),
                com.posthog.hoglake.model.FileRegistration(
                    path = "s3://bucket/ov/data/ns/t/f2.parquet",
                    recordCount = 1L,
                    fileSizeBytes = 1L,
                ),
            )
        assertThat(
            catchThrowable {
                store.createOrReplaceTable(
                    catalog = "ov",
                    namespace = "ns",
                    name = "t",
                    columns =
                        listOf(
                            com.posthog.hoglake.model.ColumnDef(
                                "id",
                                com.posthog.hoglake.model.ColType.LONG,
                            ),
                        ),
                    initialFiles = files,
                )
            },
        )
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("overflow")
    }

    @Test
    fun `list skips a name the resolver does not know and keeps the other names`() {
        seed("t-a-1", "a")
        // A drop can remove "gone" from the mapping while a list is running.
        val partial =
            HogliteCatalogStore(client, { catalog ->
                if (catalog == "gone") throw HoglakeException.NotFound("catalog '$catalog'")
                "t-$catalog-1"
            })

        assertThat(partial.listCatalogs(setOf("gone", "a")).map { it.name }).containsExactly("a")
    }

    @Test
    fun `list refuses a request for all catalogs because there is no list to enumerate`() {
        assertThat(catchThrowable { store.listCatalogs(null) })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("name the catalogs to list")
        assertThat(requests).isEmpty()
    }

    @Test
    fun `list fails when the resolver fails for a reason other than NotFound`() {
        val broken = HogliteCatalogStore(client, { throw IllegalStateException("routing is down") })

        assertThat(catchThrowable { broken.listCatalogs(setOf("a")) })
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessage("routing is down")
    }

    @Test
    fun `a list's fan-out runs under the one permit its request holds, and the next request is refused`() {
        // #679's own scenario: an owner failover answers every batch
        // item 503, so the list retries each catalog on its own, on the
        // fan-out pool, while the request thread waits — and the engine
        // stalls those retries. With one permit, the request holds it for
        // the whole list: the workers' reads reach the engine (they run
        // under the request's permit, not as background, and not waiting
        // for a second one), a second request is refused before it sends
        // anything, and the list completes once the engine answers.
        //
        // MUTATION: drop `underRequestPermit` around `readMetas` and the
        // refusal reds (the second request is served). Drop the
        // `holders.add` check in the client and the workers wait 200 ms
        // for the permit the request holds, are refused, and the list
        // fails instead of naming both catalogs. (That the workers carry
        // the admission at all is the budget test below.)
        seed("t-a-1", "a")
        seed("t-b-1", "b")
        batchItemAnswer = 503 to mapOf("error" to "owner lost")
        val parked = CountDownLatch(1)
        park = { if (it.endsWith("/query")) parked else null }
        val engine = concurrentServer()
        try {
            val (gated, gatedStore) = gatedStore(engine)

            var listed: List<CatalogInfo>? = null
            val lister = Thread { listed = underRequest { gatedStore.listCatalogs(setOf("a", "b")) } }
            lister.start()
            await { requests.count { it.endsWith("/query") } == 2 }
            assertThat(gated.callsInFlight).describedAs("one permit for the whole list").isEqualTo(1)

            val sent = requests.size
            val refused = underRequest { catchThrowable { gatedStore.getCatalog("a") } }
            assertThat(refused)
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("max_concurrent_calls")
            assertThat(requests).describedAs("a refused operation sends nothing").hasSize(sent)

            parked.countDown()
            lister.join(10_000)
            assertThat(listed!!.map { it.name }).containsExactly("a", "b")
            assertThat(gated.callsInFlight).isEqualTo(0)
        } finally {
            parked.countDown()
            engine.stop(0)
        }
    }

    @Test
    fun `a list's fan-out reads run under the request's budget cap, not the configured retry budget`() {
        // What proves the workers CARRY the request's admission
        // (`RequestAdmission.carrying` in `parallelReads`): a request that
        // queued 29.5 s of its 30 s bound has the 1 s floor left, so its
        // calls — the workers' retries included — are capped at 1 s of
        // the client's 10 s retry budget. The engine parks every read for
        // 3 s: the workers give up at ~1 s and the list fails naming the
        // cap. A worker reading with no admission would be background
        // work with the full 10 s, would wait out the 3 s, and the list
        // would SUCCEED — for a caller the dispatcher had already charged
        // 29.5 s.
        //
        // MUTATION: drop `RequestAdmission.carrying` from `parallelReads`
        // (submit `read(i)` bare) and this reds: no throw, after 3 s.
        seed("t-a-1", "a")
        seed("t-b-1", "b")
        batchItemAnswer = 503 to mapOf("error" to "owner lost")
        val parked = CountDownLatch(1)
        park = { if (it.endsWith("/query")) parked else null }
        Thread {
            Thread.sleep(3_000)
            parked.countDown()
        }.apply { isDaemon = true }.start()
        val engine = concurrentServer()
        try {
            val (_, gatedStore) = gatedStore(engine)
            val started = System.nanoTime()
            val failure =
                underRequest(admission(queuedMs = 29_500)) {
                    catchThrowable { gatedStore.listCatalogs(setOf("a", "b")) }
                }
            assertThat((System.nanoTime() - started) / 1_000_000).isLessThan(2_500)
            assertThat(failure)
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("1000ms retry budget")
                .hasMessageContaining("capped")
        } finally {
            parked.countDown()
            engine.stop(0)
        }
    }

    @Test
    fun `an interrupted list keeps its permit until its fan-out reads have finished`() {
        // The request thread is told to leave while its workers are
        // parked on the engine. It does not leave them behind: the
        // admission they carry is only good while the request holds its
        // permit, so the thread waits for them (they finish within their
        // own budget), then restores the interrupt and fails the list as
        // the client fails an interrupted call. Leaving at once would
        // release the permit under two running reads, and the next read
        // to start would take a permit of its own.
        //
        // MUTATION: let `f.get()`'s InterruptedException propagate (the
        // plain `try { f.get() }` loop) and the lister is gone within the
        // join: `isAlive` reds, `callsInFlight` reds at 0 under two parked
        // reads, and the outcome is a raw InterruptedException.
        seed("t-a-1", "a")
        seed("t-b-1", "b")
        batchItemAnswer = 503 to mapOf("error" to "owner lost")
        val parked = CountDownLatch(1)
        park = { if (it.endsWith("/query")) parked else null }
        val engine = concurrentServer()
        try {
            val (gated, gatedStore) = gatedStore(engine)
            var outcome: Throwable? = null
            var interruptRestored = false
            val lister =
                Thread {
                    outcome = underRequest { catchThrowable { gatedStore.listCatalogs(setOf("a", "b")) } }
                    interruptRestored = Thread.currentThread().isInterrupted
                }
            lister.start()
            await { requests.count { it.endsWith("/query") } == 2 }

            lister.interrupt()
            lister.join(500)
            assertThat(lister.isAlive).describedAs("waits for its workers").isTrue()
            assertThat(gated.callsInFlight).describedAs("the permit outlives the interrupt").isEqualTo(1)

            parked.countDown()
            lister.join(10_000)
            assertThat(outcome)
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("interrupted")
            assertThat(interruptRestored).describedAs("the interrupt is restored").isTrue()
            assertThat(gated.callsInFlight).isEqualTo(0)
        } finally {
            parked.countDown()
            engine.stop(0)
        }
    }

    @Test
    fun `a recorded maintenance run holds its request's permit from before its first call to after the ledger write`() {
        // What makes a manual sweep (POST .../maintenance/compact, and
        // its kin) ONE bulkhead permit rather than one per store call
        // (#679): the executor runs the sweep inside `recorded`, and
        // `recorded` is one catalog operation. Between two store calls of
        // the body — while it does no hoglite work at all — the permit is
        // still held: a rival request is refused, and the body's later
        // call runs under the same permit rather than taking a second.
        //
        // MUTATION: drop `catalogOperation` from `recorded` (run the body
        // and the ledger write bare) and the first in-body assertion reds
        // at 0, and the rival is served.
        seed("t-wh-1", "wh")
        seed("t-rival-1", "rival")
        val engine = concurrentServer()
        try {
            val (gated, gatedStore) = gatedStore(engine)
            val swept =
                underRequest {
                    gatedStore.recorded("wh", MaintenanceTask.COMPACTION, MaintenanceTrigger.MANUAL) {
                        gatedStore.getCatalog("wh")
                        assertThat(gated.callsInFlight).describedAs("held between the sweep's calls").isEqualTo(1)
                        val rival = underRequest(admission()) { catchThrowable { gatedStore.getCatalog("rival") } }
                        assertThat(rival)
                            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                            .hasMessageContaining("max_concurrent_calls")
                        gatedStore.getCatalog("wh")
                        assertThat(gated.callsInFlight).describedAs("no second permit for a later call").isEqualTo(1)
                        "swept"
                    }
                }
            assertThat(swept).isEqualTo("swept")
            assertThat(gated.callsInFlight).isEqualTo(0)
            assertThat(requests.filter { it.contains("t-rival-1") }).describedAs("the rival sent nothing").isEmpty()
            assertThat(requests.last()).startsWith("POST /v1/t/t-wh-1/tx :: ")
        } finally {
            engine.stop(0)
        }
    }

    @Test
    fun `a create that has probed its tenant is not refused its boot transaction`() {
        // The operation-level hold of `catalogOperation` (#679): with a
        // rival queued for the one permit while the foreign-keys probe is
        // in flight, the create's boot transaction runs under the permit
        // the create took before its first call. Were the permit per
        // call, the fair semaphore would hand it to the rival the moment
        // the probe returned it; the rival's read is parked, so the create
        // would wait 200 ms and be refused before it bootstrapped. The
        // create reads its answer in the boot transaction (#682), so no
        // call follows that one.
        //
        // MUTATION: make `catalogOperation` run its body bare (no
        // `underRequestPermit`) and the create fails BackendUnavailable
        // after the probe.
        seed("t-rival-1", "rival")
        val engine = concurrentServer()
        try {
            val (gated, gatedStore) = gatedStore(engine)
            val (created, failure) =
                heldAcross(gated, gatedStore, parkedCall = "POST /v1/t/t-wh-1/query") {
                    gatedStore.createCatalog("wh", "s3://bucket/wh", "me", null)
                }
            assertThat(failure).isNull()
            assertThat(created!!.name).isEqualTo("wh")
            assertThat(requests.count { it == "POST /v1/t/t-wh-1/query" })
                .describedAs("the tenant and enforcement probes only: the answer is read in the boot transaction")
                .isEqualTo(2)
            assertThat(requests.last { !it.contains("t-rival-1") }).startsWith("POST /v1/t/t-wh-1/tx :: ")
        } finally {
            engine.stop(0)
        }
    }

    @Test
    fun `a create reads the other backend's catalogs before it takes its bulkhead permit`() {
        // The peer read waits on PostgreSQL (its pool, a lazy open, a 5 s
        // socket bound), so it must not hold a permit of this backend
        // while it does: a rival request is served during it, and the
        // create then takes the permit for its engine calls.
        //
        // MUTATION: move the `peerCatalogs()` overlap check back inside
        // `catalogOperation` and the read sees a permit held, and the
        // rival is refused.
        seed("t-rival-1", "rival")
        val engine = concurrentServer()
        try {
            val gated =
                HogliteClient(
                    "http://127.0.0.1:${engine.address.port}",
                    retryBudgetMs = 10_000,
                    maxConcurrentCalls = 1,
                    sleeper = {},
                )
            var heldDuringRead = -1
            var rival: Throwable? = IllegalStateException("never read")
            lateinit var checked: HogliteCatalogStore
            checked =
                HogliteCatalogStore(
                    gated,
                    { "t-$it-1" },
                    peerCatalogs = {
                        heldDuringRead = gated.callsInFlight
                        rival = underRequest(admission()) { catchThrowable { checked.getCatalog("rival") } }
                        listOf(CatalogInfo(7, "pg", "s3://bucket/pg", 0, 0))
                    },
                    dataPathTemplate = "s3://bucket/{catalog}",
                )

            val created = underRequest { checked.createCatalog("wh", "s3://bucket/wh", null, null) }

            assertThat(heldDuringRead).describedAs("permits held during the peer read").isZero()
            assertThat(rival).describedAs("a rival during the peer read is served").isNull()
            assertThat(created.name).isEqualTo("wh")
            assertThat(gated.callsInFlight).isZero()
        } finally {
            engine.stop(0)
        }
    }

    @Test
    fun `a drop that has fenced is not refused its release and delete`() {
        // The same hold for `dropCatalog`, which runs outside
        // `catalogOperation` and takes its permit itself: with a rival
        // queued while the fence transaction is in flight, the release
        // and the tenant delete run under the drop's permit (#683's
        // half-way drop is a transport failure's to cause, not the
        // bulkhead's).
        //
        // MUTATION: call `dropHeld` bare in `dropCatalog` and the drop
        // fails BackendUnavailable with the catalog fenced and its tenant
        // still there.
        seed("t-wh-1", "wh")
        seed("t-rival-1", "rival")
        val engine = concurrentServer()
        try {
            val (gated, gatedStore) = gatedStore(engine)
            val (dropped, failure) =
                heldAcross(gated, gatedStore, parkedCall = "POST /v1/t/t-wh-1/tx") {
                    gatedStore.dropCatalog("wh", null, null)
                }
            assertThat(failure).isNull()
            assertThat(dropped!!.name).isEqualTo("wh")
            assertThat(tenants.keys).containsExactly("t-rival-1")
            assertThat(requests.filter { it.contains("t-wh-1") }.takeLast(2))
                .containsExactly("POST /v1/t/t-wh-1/release", "DELETE /v1/tenants/t-wh-1")
        } finally {
            engine.stop(0)
        }
    }

    @Test
    fun `a late drop's release and delete run on the full retry budget, not the request's capped remainder`() {
        // A drop for a request that queued 29.5 s of its 30 s bound has
        // the 1 s floor left for its reads, and the engine takes 1.5 s
        // over the release and again over the delete. Neither carries a
        // txid, but neither is a read: after the fence has committed,
        // one cut to 1 s would fail the drop with the catalog fenced
        // against writes and its tenant still there. Both run on the
        // client's retry budget, as the fence does, and the drop
        // completes.
        //
        // MUTATION: drop `lifecycle = true` from `release` (or from
        // `deleteTenant`) and this reds: BackendUnavailable naming the
        // capped 1000ms budget, with the tenant still there.
        seed("t-wh-1", "wh")
        park = { call ->
            if (call == "POST /v1/t/t-wh-1/release" || call == "DELETE /v1/tenants/t-wh-1") {
                CountDownLatch(1).also { slow ->
                    Thread {
                        Thread.sleep(1_500)
                        slow.countDown()
                    }.apply { isDaemon = true }.start()
                }
            } else {
                null
            }
        }
        val engine = concurrentServer()
        try {
            val (gated, gatedStore) = gatedStore(engine)
            val dropped = underRequest(admission(queuedMs = 29_500)) { gatedStore.dropCatalog("wh", null, null) }
            assertThat(dropped.name).isEqualTo("wh")
            assertThat(tenants.keys).isEmpty()
            assertThat(requests.takeLast(2))
                .containsExactly("POST /v1/t/t-wh-1/release", "DELETE /v1/tenants/t-wh-1")
            assertThat(gated.callsInFlight).isEqualTo(0)
        } finally {
            engine.stop(0)
        }
    }

    /**
     * Run [operation] under a request on a one-permit store while a RIVAL
     * request queues for that permit from the moment [parkedCall] (one of
     * the operation's calls, "METHOD path", parked on the engine) is in
     * flight. The permit is fair, so the rival is served the moment the
     * permit is given back: an operation that gave it back between two
     * calls would find the rival holding it (the rival's read is parked)
     * past the 200 ms it waits, and be refused midway. Returns what
     * [operation] did; the rival's read, if it got one, is checked to
     * have come after the operation's last call.
     */
    private fun <T> heldAcross(
        gated: HogliteClient,
        gatedStore: HogliteCatalogStore,
        parkedCall: String,
        operation: () -> T,
    ): Pair<T?, Throwable?> {
        val parkedOperation = CountDownLatch(1)
        val parkedRival = CountDownLatch(1)
        park = { call ->
            when (call) {
                parkedCall -> parkedOperation
                "POST /v1/t/t-rival-1/query" -> parkedRival
                else -> null
            }
        }
        var result: T? = null
        var failure: Throwable? = null
        val runner =
            Thread {
                try {
                    result = underRequest { operation() }
                } catch (e: Throwable) {
                    failure = e
                }
            }
        runner.start()
        try {
            await { requests.any { it.startsWith(parkedCall) } }
            val rival = Thread { underRequest { catchThrowable { gatedStore.getCatalog("rival") } } }
            rival.start()
            await { gated.permitWaiters == 1 }
            parkedOperation.countDown()
            runner.join(10_000)
            parkedRival.countDown()
            rival.join(10_000)
        } finally {
            parkedOperation.countDown()
            parkedRival.countDown()
        }
        val rivalRead = requests.indexOfFirst { it == "POST /v1/t/t-rival-1/query" }
        if (rivalRead >= 0) {
            assertThat(rivalRead)
                .describedAs("the rival read only after the operation's last call")
                .isGreaterThan(requests.indexOfLast { !it.contains("t-rival-1") })
        }
        assertThat(gated.callsInFlight).isEqualTo(0)
        return result to failure
    }

    /**
     * A server that serves exchanges concurrently: the shared [server]
     * answers one at a time, which would make the engine the bulkhead.
     */
    private fun concurrentServer(): HttpServer =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            executor = Executors.newCachedThreadPool().also { executors += it }
            createContext("/") { ex -> handle(ex) }
            start()
        }

    /** A store on [engine] whose client admits one request thread at a time, with a budget the cap can bite into. */
    private fun gatedStore(engine: HttpServer): Pair<HogliteClient, HogliteCatalogStore> {
        val gated =
            HogliteClient(
                "http://127.0.0.1:${engine.address.port}",
                retryBudgetMs = 10_000,
                maxConcurrentCalls = 1,
                sleeper = {},
            )
        return gated to HogliteCatalogStore(gated, { "t-$it-1" }, dataPathTemplate = "s3://bucket/{catalog}")
    }

    /** An admission that queued [queuedMs] of a 30 s bound and was admitted now. */
    private fun admission(queuedMs: Long = 0): RequestAdmission =
        RequestAdmission(System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(queuedMs), 30_000)
            .also { it.admit(System.nanoTime()) }

    /** Run [block] under an ambient [admission], as the dispatch seam's context element leaves a handler. */
    private fun <T> underRequest(
        admission: RequestAdmission = admission(),
        block: () -> T,
    ): T = RequestAdmission.carrying(admission, block)

    private fun await(condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (!condition()) {
            check(System.nanoTime() < deadline) { "condition not met within 5s" }
            Thread.sleep(10)
        }
    }

    @Test
    fun `drop fences the catalog, then releases and deletes its tenant`() {
        seed("t-wh-1", "wh")

        val dropped = store.dropCatalog("wh", null, null)

        assertThat(dropped.name).isEqualTo("wh")
        assertThat(dropped.dataPath).isEqualTo("s3://bucket/wh")
        assertThat(tenants).isEmpty()
        val writes = requests.filterNot { it.contains("/query") }
        assertThat(writes).hasSize(3)
        assertThat(writes[0]).startsWith("POST /v1/t/t-wh-1/tx :: ${HogliteCatalogStore.NAME_GUARD_SQL}")
        assertThat(writes[1]).isEqualTo("POST /v1/t/t-wh-1/release")
        assertThat(writes[2]).isEqualTo("DELETE /v1/tenants/t-wh-1")
    }

    @Test
    fun `drop of a catalog whose tenant does not exist is NotFound and deletes nothing`() {
        assertThat(catchThrowable { store.dropCatalog("gone", null, null) })
            .isInstanceOf(HoglakeException.NotFound::class.java)
        assertThat(requests.filter { it.startsWith("DELETE") || it.endsWith("/release") }).isEmpty()
    }

    @Test
    fun `drop of a catalog that is not empty names the reason and keeps the tenant`() {
        seed("t-wh-1", "wh")
        nonEmpty = "FROM offsets" to 2L

        val failure = catchThrowable { store.dropCatalog("wh", null, null) }

        assertThat(failure).isInstanceOf(HoglakeException.CatalogNotEmpty::class.java)
        assertThat((failure as HoglakeException.CatalogNotEmpty).reason)
            .isEqualTo(CatalogNotEmptyReason.CONSUMER_OFFSETS)
        assertThat(failure).hasMessageContaining("2 consumer offset(s) remain")
        assertThat(tenants["t-wh-1"]!!.dropping).isFalse()
        assertThat(requests.filter { it.startsWith("DELETE") || it.endsWith("/release") }).isEmpty()
    }

    /** A drop that failed after its fence (release or delete) is resumed by a retry, not refused as "being dropped". */
    @Test
    fun `a retried drop of a fenced catalog releases and deletes its tenant`() {
        seed("t-wh-1", "wh")
        tenants["t-wh-1"]!!.dropping = true

        assertThat(store.dropCatalog("wh", null, null).name).isEqualTo("wh")

        assertThat(tenants).isEmpty()
        val writes = requests.filterNot { it.contains("/query") }
        assertThat(writes).containsExactly(
            writes[0],
            "POST /v1/t/t-wh-1/release",
            "DELETE /v1/tenants/t-wh-1",
        )
        assertThat(writes[0]).startsWith("POST /v1/t/t-wh-1/tx :: ${HogliteCatalogStore.NAME_GUARD_SQL}")
        // The fake passes a guard whose SQL it does not recognise, so
        // pin the fence: besides the UPDATE, its only statement naming
        // `dropping` is the migration-freeze guard, which refuses 2 alone.
        // A guard admitting only 0 would refuse every retry (#683); the
        // retry against a real engine is HogliteCatalogLifecycleIntegrationTest's
        // `a drop that fails after its fence is completed by a retry`.
        val fence = txStatements.single()
        assertThat(fence.filter { "dropping" in it })
            .containsExactly(
                "SELECT COUNT(*) FROM meta WHERE id = 1 AND dropping = ${HogliteCatalogStore.MIGRATING_DROP_FENCE}",
                "UPDATE meta SET dropping = 1 WHERE id = 1",
            )
        assertThat(fence.last()).isEqualTo("UPDATE meta SET dropping = 1 WHERE id = 1")
    }

    // ---- namespace containment -------------------------------------------

    /**
     * An authority refusal after the fence keeps its status, but its
     * detail names the fence it leaves behind (#680: a token can expire
     * inside the release/delete loop).
     */
    @ParameterizedTest
    @ValueSource(ints = [401, 403])
    fun `release authority refusal retains its definite API type and names the fence`(status: Int) {
        seed("t-wh-1", "wh")
        authorityRefusal = "/v1/t/t-wh-1/release" to status
        val expected =
            if (status == 401) {
                HoglakeException.BackendRefusedAuthority::class.java
            } else {
                HoglakeException.Forbidden::class.java
            }
        val failure = catchThrowable { store.dropCatalog("wh", null, null) }
        assertThat(failure).isExactlyInstanceOf(expected)
        assertThat(failure).hasMessageContaining("the catalog is fenced")
        assertThat(failure).hasMessageContaining("sending DELETE again with valid authority finishes the drop")
        assertThat(failure.cause).isExactlyInstanceOf(expected)
        assertThat(tenants["t-wh-1"]!!.dropping).isTrue()
        assertThat(requests.none { it.startsWith("DELETE") }).isTrue()
    }

    /**
     * The fence has applied by the time the release runs, so any other
     * refusal of it (a proxy's 502 included) is the fence's unknown
     * outcome (#682), not a raw [HogliteRejected] that answers 500. A 409
     * is "not owned here", and the delete goes ahead.
     */
    @ParameterizedTest
    @ValueSource(ints = [404, 409, 413, 502])
    fun `a release refusal after the fence is the fence's unknown outcome`(status: Int) {
        seed("t-wh-1", "wh")
        authorityRefusal = "/v1/t/t-wh-1/release" to status
        val failure = catchThrowable { store.dropCatalog("wh", null, null) }
        if (status == 409) {
            assertThat(failure).isNull()
            assertThat(requests.any { it.startsWith("DELETE") }).isTrue()
        } else {
            assertThat(failure).isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            val unknown = failure as HoglakeException.CommitOutcomeUnknown
            assertThat(unknown.txid).startsWith("drop-fence:")
            assertThat(unknown.replay).isEqualTo(WriteReplay.DDL)
            assertThat(unknown.cause).isNotInstanceOf(HogliteRejected::class.java)
            assertThat(tenants["t-wh-1"]!!.dropping).isTrue()
            assertThat(requests.none { it.startsWith("DELETE") }).isTrue()
        }
    }

    /**
     * A DELETE that removed the tenant but lost its answer (a 504, or a
     * connection reset after it was sent) is retried, and a 401 or 403 on
     * the retry cannot say the catalog is still fenced: it may be gone,
     * and a DELETE with fresh authority may drop a replacement under the
     * name. The outcome is unknown, with no Retry-After, and the detail
     * tells the original from a replacement by a namespace create, not
     * by data_path. Both through the shared client, where the 401 reaches
     * the store as a refusal, and a request-bound one, where the client
     * makes it the fence's partly applied outcome (#680).
     *
     * MUTATION: in HogliteClient's transport arm, only flag a tx
     * (`if (txid != null && !neverSent(e))`) and the reset rows red: the
     * 401 or 403 keeps its type and says "with valid authority".
     */
    @ParameterizedTest
    @CsvSource(
        "504,401,false",
        "504,403,false",
        "504,401,true",
        "504,403,true",
        "$RESET,401,false",
        "$RESET,403,false",
        "$RESET,401,true",
        "$RESET,403,true",
    )
    fun `an authority refusal after a lost DELETE answer is an unknown outcome, not a fence`(
        lost: Int,
        status: Int,
        bound: Boolean,
    ) {
        seed("t-wh-1", "wh")
        deleteScript += listOf(lost, status)
        val dropper = if (bound) HogliteCatalogStore(client.forRequest(null), { "t-wh-1" }) else store
        val failure = catchThrowable { dropper.dropCatalog("wh", null, null) }

        assertThat(failure).isExactlyInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        val unknown = failure as HoglakeException.CommitOutcomeUnknown
        assertThat(unknown.txid).startsWith("drop-fence:")
        assertThat(unknown.replay).isEqualTo(WriteReplay.DDL)
        assertThat(unknown.replaySafe).isFalse()
        assertThat(unknown.applied).isTrue()
        assertThat(unknown.tokenLapsed).isEqualTo(status == 401)
        assertThat(unknown.cause).isInstanceOf(HogliteDeleteOutcomeUnknown::class.java)
        assertThat(unknown.message)
            .contains(
                "may have applied",
                "answers 404 the drop finished",
                "POST a namespace create",
                "only a 404 whose detail says 'being dropped' means it is this catalog",
                "Any other answer (a 201, or a 409 because the namespace already exists)",
                "means it is a replacement created since: do not send DELETE for the catalog",
                "drop the probe namespace only if the probe answered 201",
                "not atomic",
            ).doesNotContain("with valid authority", "while it stays fenced", "data_path", "a 201 means")
        assertThat(tenants).doesNotContainKey("t-wh-1")
        assertThat(requests.count { it.startsWith("DELETE") }).isEqualTo(2)
    }

    /**
     * An initial 500 or 502 on the tenant DELETE (an engine or a proxy
     * failing after the delete took effect) is not retried and cannot
     * say the catalog is still fenced: it is the same unknown outcome as
     * a lost answer, with the namespace-create probe in its detail.
     *
     * MUTATION: in HogliteClient.deleteTenant, drop the `500, 502` arm
     * and both rows red: the drop's cause is the bare status, and its
     * detail says "while it stays fenced".
     */
    @ParameterizedTest
    @ValueSource(ints = [500, 502])
    fun `an initial 500 or 502 on the tenant DELETE is an unknown outcome, not a fence`(status: Int) {
        seed("t-wh-1", "wh")
        deleteScript += status
        val failure = catchThrowable { store.dropCatalog("wh", null, null) }

        assertThat(failure).isExactlyInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        val unknown = failure as HoglakeException.CommitOutcomeUnknown
        assertThat(unknown.txid).startsWith("drop-fence:")
        assertThat(unknown.replay).isEqualTo(WriteReplay.DDL)
        assertThat(unknown.replaySafe).isFalse()
        assertThat(unknown.applied).isTrue()
        assertThat(unknown.tokenLapsed).isFalse()
        assertThat(unknown.cause).isInstanceOf(HogliteDeleteOutcomeUnknown::class.java)
        assertThat((unknown.cause as HogliteDeleteOutcomeUnknown).failure)
            .isInstanceOf(HogliteRejected::class.java)
            .extracting { (it as HogliteRejected).status }
            .isEqualTo(status)
        assertThat(unknown.message)
            .contains(
                "may have applied",
                "answers 404 the drop finished",
                "POST a namespace create",
                "only a 404 whose detail says 'being dropped' means it is this catalog",
                "means it is a replacement created since: do not send DELETE for the catalog",
            ).doesNotContain("while it stays fenced", "with valid authority")
        assertThat(requests.count { it.startsWith("DELETE") }).isEqualTo(1)
    }

    /** A 401 or 403 on a DELETE with no lost answer before it: the tenant is there, fenced. */
    @ParameterizedTest
    @ValueSource(ints = [401, 403])
    fun `a DELETE authority refusal with no lost answer before it keeps its type and names the fence`(status: Int) {
        seed("t-wh-1", "wh")
        deleteScript += status
        val failure = catchThrowable { store.dropCatalog("wh", null, null) }
        val expected =
            if (status == 401) {
                HoglakeException.BackendRefusedAuthority::class.java
            } else {
                HoglakeException.Forbidden::class.java
            }
        assertThat(failure).isExactlyInstanceOf(expected)
        assertThat(failure).hasMessageContaining("sending DELETE again with valid authority finishes the drop")
        assertThat(tenants["t-wh-1"]!!.dropping).isTrue()
    }

    /** A lost DELETE answer alone settles on the retry: the tenant is gone (404) or deleted now. */
    @Test
    fun `a DELETE retried after a lost answer finishes the drop`() {
        seed("t-wh-1", "wh")
        deleteScript += 504
        assertThat(store.dropCatalog("wh", null, null).name).isEqualTo("wh")
        assertThat(tenants).isEmpty()
        assertThat(requests.count { it.startsWith("DELETE") }).isEqualTo(2)
    }

    @Test
    fun `tenant lifecycle refusal precedes every storage call and fence`() {
        seed("t-wh-1", "wh")
        val tenantStore = HogliteCatalogStore(client, { "t-wh-1" }, operatorAuthority = false)
        assertThat(catchThrowable { tenantStore.dropCatalog("wh", null, null) })
            .isInstanceOf(HoglakeException.Forbidden::class.java)
        assertThat(requests).isEmpty()
        assertThat(tenants["t-wh-1"]!!.dropping).isFalse()
    }

    private val team42 = NamespaceContainment("team_id", 42)

    /** Catalog "wh" with live namespaces "team_42" (id 1) and "other" (id 2). */
    private fun seedNamespaces(): Tenant {
        seed("t-wh-1", "wh")
        return tenants["t-wh-1"]!!.apply {
            namespaces += Ns(1, "team_42")
            namespaces += Ns(2, "other")
        }
    }

    private fun writes() = txStatements.toList()

    @Test
    fun `liveContainment reads the live row and is null for an uncontained, dropped or missing namespace`() {
        val t = seedNamespaces()
        t.byId(1).apply {
            field = "team_id"
            value = 42
        }
        t.namespaces += Ns(3, "gone", dropped = true, field = "team_id", value = 7)

        assertThat(store.liveContainment("wh", "team_42")).isEqualTo(team42)
        assertThat(store.liveContainment("wh", "other")).isNull()
        assertThat(store.liveContainment("wh", "gone")).isNull()
        assertThat(store.liveContainment("wh", "absent")).isNull()
    }

    @Test
    fun `liveContainment of a missing catalog is null, as the namespace gate expects`() {
        assertThat(store.liveContainment("gone", "team_42")).isNull()
        val unknown =
            HogliteCatalogStore(client, { catalog -> throw HoglakeException.NotFound("catalog '$catalog'") })
        assertThat(unknown.liveContainment("gone", "team_42")).isNull()
    }

    @Test
    fun `namespace reads carry the containment`() {
        val t = seedNamespaces()
        t.byId(1).apply {
            field = "team_id"
            value = 42
        }

        assertThat(store.getNamespace("wh", "team_42").containment).isEqualTo(team42)
        assertThat(store.getNamespace("wh", "other").containment).isNull()
        assertThat(store.listNamespaces("wh").associate { it.name to it.containment })
            .containsExactly(entry("other", null), entry("team_42", team42))
    }

    @Test
    fun `a mark is one guarded transaction with no snapshot and no change row`() {
        val t = seedNamespaces()

        val marked = store.setNamespaceContainment("wh", "team_42", team42, "op")

        assertThat(marked.containment).isEqualTo(team42)
        assertThat(t.byId(1).field).isEqualTo("team_id")
        assertThat(t.byId(1).value).isEqualTo(42)
        val tx = writes().single()
        // The fence (name guard, drop fence), then the guards in CatalogService's order, then the UPDATE.
        assertThat(tx.map { it.substringBefore(" WHERE") }).containsExactly(
            "SELECT COUNT(*) FROM meta",
            "SELECT COUNT(*) FROM meta",
            "SELECT COUNT(*) FROM namespaces",
            "SELECT COUNT(*) FROM namespaces",
            "SELECT COUNT(*) FROM table_versions",
            "SELECT COUNT(*) FROM views",
            "SELECT COUNT(*) FROM namespaces",
            "SELECT (SELECT COUNT(*) FROM files",
            "SELECT COUNT(*) FROM namespaces",
            "UPDATE namespaces SET contained_field = ?, contained_value = ?",
        )
        assertThat(tx[0]).isEqualTo(HogliteCatalogStore.NAME_GUARD_SQL)
        assertThat(tx[1]).isEqualTo(HogliteCatalogStore.DROP_FENCE_SQL)
        assertThat(tx[3]).contains("contained_field IS NOT NULL")
        assertThat(tx[8]).contains("contained_field = ? AND contained_value = ?")
    }

    @Test
    fun `an org mark is refused before any write, and the catalog does not advertise it`() {
        seedNamespaces()

        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42.copy(org = "acme"), "op") })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("needs the Postgres backend")
        assertThat(writes()).isEmpty()
        assertThat(store.getCatalog("wh").toDto().capabilities)
            .contains("object-prefix-layout-v1")
            .doesNotContain("org-marked-containment-v1")
    }

    @Test
    fun `creating a namespace with a containment mark stamps it atomically and refuses org marks`() {
        seedNamespaces()

        assertThat(catchThrowable { store.createNamespace("wh", "team_43", "op", null, team42.copy(org = "acme")) })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("needs the Postgres backend")
        assertThat(writes()).isEmpty()

        val created = store.createNamespace("wh", "team_43", "op", null, team42)
        assertThat(created.containment).isEqualTo(team42)
        assertThat(writes()).hasSize(1)
    }

    @Test
    fun `static DB auth classifies engine 401 and 403 as BackendUnavailable rather than caller auth errors`() {
        val staticClient =
            HogliteClient.fromConfig(
                HogliteBackend(
                    id = UUID.randomUUID(),
                    url = "http://127.0.0.1:${server.address.port}",
                    authMode = "token",
                    bearerToken = "db-secret",
                ),
            )
        val staticStore = HogliteCatalogStore(staticClient, { "t-$it-1" })
        seed("t-wh-1", "wh")

        for (status in listOf(401, 403)) {
            authorityRefusal = "/v1/t/t-wh-1/query" to status
            assertThatThrownBy { staticStore.getCatalog("wh") }
                .describedAs("status=$status")
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("backend credentials")
        }
    }

    @Test
    fun `marking the same containment again and clearing an uncontained namespace send no write`() {
        val t = seedNamespaces()
        t.byId(1).apply {
            field = "team_id"
            value = 42
        }

        assertThat(store.setNamespaceContainment("wh", "team_42", team42, null).containment).isEqualTo(team42)
        assertThat(store.setNamespaceContainment("wh", "other", null, null).containment).isNull()
        assertThat(writes()).isEmpty()
    }

    @Test
    fun `a different containment must be cleared first`() {
        val t = seedNamespaces()
        t.byId(1).apply {
            field = "team_id"
            value = 41
        }

        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
            .isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("already contained for team_id = 41; clear it first")
        assertThat(writes()).isEmpty()
    }

    @Test
    fun `a bad field or value is refused before any request`() {
        for (bad in listOf(NamespaceContainment("Team", 1), NamespaceContainment("team_id", 0))) {
            assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", bad, null) })
                .`as`("$bad")
                .isInstanceOf(HoglakeException.Validation::class.java)
        }
        assertThat(requests).isEmpty()
    }

    @Test
    fun `a missing catalog or namespace is NotFound`() {
        seedNamespaces()

        assertThat(catchThrowable { store.setNamespaceContainment("gone", "team_42", team42, null) })
            .isInstanceOf(HoglakeException.NotFound::class.java)
        assertThat(catchThrowable { store.setNamespaceContainment("wh", "absent", team42, null) })
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("namespace 'absent'")
    }

    @Test
    fun `a namespace that held a table, or whose name was used before, is refused before the scan`() {
        val t = seedNamespaces()
        t.held += 1
        t.namespaces += Ns(3, "other", dropped = true)

        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
            .isInstanceOf(HoglakeException.NamespaceNotEmpty::class.java)
            .hasMessageContaining("has held a table or view")
        assertThat(catchThrowable { store.setNamespaceContainment("wh", "other", team42, null) })
            .isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("has belonged to another, dropped namespace")
        assertThat(writes()).isEmpty()
        assertThat(requests.filter { it.contains("/query") }).isEmpty()
    }

    @Test
    fun `a foreign path under the prefix refuses the mark, in a literal or an escaped spelling`() {
        val t = seedNamespaces()
        val root = "s3://bucket/wh/"
        for ((table, path) in listOf(
            "files" to "${root}data/team_42/a.parquet",
            "removals" to "${root}data/team_42/b.parquet",
            "dvs" to "${root}d%61ta/team_42/c.puffin",
            "uploads" to "${root}data/team%5F42/d.parquet",
        )) {
            t.paths.clear()
            t.paths[table] = mutableListOf(path)

            assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
                .`as`(path)
                .isInstanceOf(HoglakeException.CommitConflict::class.java)
                .hasMessageContaining("'$path' is already registered or claimed under its prefix")
        }
        assertThat(writes()).isEmpty()
    }

    @Test
    fun `escaped paths that name another namespace do not block the mark`() {
        val t = seedNamespaces()
        val root = "s3://bucket/wh/"
        t.paths["files"] =
            (1..HogliteCatalogStore.CONTAINMENT_SCAN_PAGE + 5)
                .map { "${root}data/ot%68er/$it.parquet" }.toMutableList()
        t.paths["dvs"] = mutableListOf("${root}data/team_420/x.puffin", "s3://bucket/wh2/data/team_42/y.puffin")

        assertThat(store.setNamespaceContainment("wh", "team_42", team42, null).containment).isEqualTo(team42)
        // Two pages of escaped file paths.
        assertThat(requests.count { it.contains("/query") }).isEqualTo(5)
    }

    @Test
    fun `deterministic engine limits during containment scans stay nonretryable and do not mark the namespace`() {
        seedNamespaces()
        val limits =
            listOf(
                Triple(504, "query_timeout", HoglakeException.BackendQueryTimeout::class.java),
                Triple(413, "result_too_large", HoglakeException.BackendResultTooLarge::class.java),
                Triple(507, "out_of_memory", HoglakeException.Validation::class.java),
            )
        for ((status, code, type) in limits) {
            scanAnswer = status to mapOf("error" to "engine refused the scan", "code" to code)
            assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
                .isExactlyInstanceOf(type)
            assertThat(writes()).isEmpty()
        }
    }

    /** A token that lapses mid-request is not a scan that ran out of time. */
    @Test
    fun `a refused token during a containment scan after an applied transaction keeps the unknown outcome`() {
        seedNamespaces()
        val request = HogliteCatalogStore(client.forRequest("synthetic-expiring"), { "t-$it-1" })
        request.setNamespaceContainment("wh", "team_42", team42, null)
        val marked = writes().size
        scanAnswer = 401 to mapOf("error" to "request not authorized", "code" to "refused")

        val failure =
            catchThrowable { request.setNamespaceContainment("wh", "other", NamespaceContainment("team_id", 43), null) }
        assertThat(failure).isExactlyInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        assertThat((failure as HoglakeException.CommitOutcomeUnknown).applied).isTrue()
        assertThat(writes()).hasSize(marked)
    }

    @Test
    fun `a write between the pre-flight and the mark is refused by the guards`() {
        val t = seedNamespaces()
        beforeWrite = {
            it.byId(1).apply {
                field = "team_id"
                value = 41
            }
        }
        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
            .isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("already contained for team_id = 41; clear it first")

        t.byId(1).apply {
            field = null
            value = null
        }
        beforeWrite = { it.held += 1 }
        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
            .isInstanceOf(HoglakeException.NamespaceNotEmpty::class.java)

        t.held.clear()
        beforeWrite = { it.raceHits = 1 }
        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
            .isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("cannot mark namespace 'team_42' contained")

        t.raceHits = 0
        beforeWrite = {
            it.byId(2).apply {
                field = "team_id"
                value = 42
            }
        }
        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", team42, null) })
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("another namespace is already contained for team_id = 42")
        assertThat(t.byId(1).field).isNull()
    }

    @Test
    fun `a clear refuses a namespace with live tables and otherwise sets the columns to null`() {
        val t = seedNamespaces()
        t.byId(1).apply {
            field = "team_id"
            value = 42
        }
        t.liveTables += 1

        assertThat(catchThrowable { store.setNamespaceContainment("wh", "team_42", null, null) })
            .isInstanceOf(HoglakeException.NamespaceNotEmpty::class.java)
            .hasMessageContaining("containment can only be cleared from an empty namespace")
        assertThat(t.byId(1).field).isEqualTo("team_id")

        t.liveTables.clear()
        assertThat(store.setNamespaceContainment("wh", "team_42", null, null).containment).isNull()
        assertThat(t.byId(1).field).isNull()
        assertThat(t.byId(1).value).isNull()
        // No state guard on a clear: Postgres clears what is there under the lock.
        assertThat(writes().last().none { it.contains("contained_field IS NOT NULL") }).isTrue()
    }

    @Test
    fun `a non-operator drop of a contained namespace is Forbidden, before and inside the transaction`() {
        val t = seedNamespaces()
        t.byId(1).apply {
            field = "team_id"
            value = 42
        }

        assertThat(catchThrowable { store.dropNamespace("wh", "team_42", null, "me", "drop", false) })
            .isInstanceOf(HoglakeException.Forbidden::class.java)
            .hasMessage("namespace 'team_42' is contained; only an operator may drop it")
        assertThat(writes()).isEmpty()

        beforeWrite = {
            it.byId(2).apply {
                field = "team_id"
                value = 7
            }
        }
        assertThat(catchThrowable { store.dropNamespace("wh", "other", null, "me", "drop", false) })
            .isInstanceOf(HoglakeException.Forbidden::class.java)
            .hasMessage("namespace 'other' is contained; only an operator may drop it")
        assertThat(t.byId(2).dropped).isFalse()
    }

    @Test
    fun `a write after the drop fence is NotFound because the catalog is being dropped`() {
        seed("t-wh-1", "wh")
        tenants["t-wh-1"]!!.dropping = true

        val failure = catchThrowable { store.createNamespace("wh", "ns", null, null) }

        assertThat(failure).isInstanceOf(HoglakeException.NotFound::class.java).hasMessageContaining("being dropped")
        assertThat(tenants["t-wh-1"]!!.namespaces).isEmpty()
    }

    /**
     * The migration probe runs in front of both fence refusals; on a tenant no
     * migration holds (the engine refuses the probe) each keeps its exact answer.
     */
    @Test
    fun `fence refusals keep their exact 404 when the migration probe finds no migration`() {
        seed("t-wh-1", "wh")
        tenants["t-wh-1"]!!.dropping = true
        val dropped = catchThrowable { store.createNamespace("wh", "ns", null, null) }
        assertThat(dropped).isExactlyInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessage("catalog 'wh' (it is being dropped)")
        assertThat(migrationProbes).isEqualTo(1)

        seed("t-acme-1", "acme")
        tenants["t-acme-1"]!!.namespaces += Ns(1, "ns")
        beforeWrite = { it.name = "globex" }
        val misrouted = catchThrowable { store.dropNamespace("acme", "ns", null, "me", "drop", true) }
        assertThat(misrouted).isExactlyInstanceOf(HoglakeException.NotFound::class.java).hasMessage("catalog 'acme'")
        assertThat(migrationProbes).isEqualTo(2)
    }

    @Test
    fun `a write to a catalog a migration has frozen is a retryable 503, not the drop's 404`() {
        seed("t-wh-1", "wh")
        tenants["t-wh-1"]!!.migrationFrozen = true

        val failure = catchThrowable { store.createNamespace("wh", "ns", null, null) }

        assertThat(failure).isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("catalog 'wh' is being migrated")
        assertThat(tenants["t-wh-1"]!!.namespaces).isEmpty()
    }

    /** The probe compares the tenant's catalog name: another catalog's freeze is not this one's. */
    @Test
    fun `a write routed to another catalog's frozen tenant keeps the name guard's 404`() {
        seed("t-acme-1", "acme")
        val t = tenants["t-acme-1"]!!.apply { namespaces += Ns(1, "ns") }
        beforeWrite = {
            it.name = "globex"
            it.migrationFrozen = true
        }

        val failure = catchThrowable { store.dropNamespace("acme", "ns", null, "me", "drop", true) }

        assertThat(failure).isExactlyInstanceOf(HoglakeException.NotFound::class.java).hasMessage("catalog 'acme'")
        assertThat(t.byId(1).dropped).isFalse()
    }

    private companion object {
        /** A [deleteScript] entry: delete the tenant, then drop the connection unanswered. */
        const val RESET = 0
    }
}
