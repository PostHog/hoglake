package com.posthog.hoglake.auth

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.posthog.hoglake.Config
import com.posthog.hoglake.api.installApiRoutes
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.api.installScanRoutes
import com.posthog.hoglake.auth.ReadSessionProfile.Companion.LOCAL_ONLY_MARKER
import com.posthog.hoglake.auth.ReadSessionProfile.Companion.LOCAL_ONLY_PREFIX
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DeleteFile
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.TableSummaryInfo
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.TableResponseBudget
import com.posthog.hoglake.service.ViewBackend
import com.posthog.hoglake.service.ViewPage
import com.posthog.hoglake.service.ViewResponseBudget
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.MountHostResolver
import com.posthog.hoglake.store.NamespaceFence
import com.posthog.hoglake.store.StaticMountHosts
import com.sun.net.httpserver.HttpServer
import io.ktor.client.request.delete
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.Application
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong

/**
 * End-to-end dispatch tests for dedicated read-session and `/v1/local-only/...`
 * routes executing locally inside Hoglake over [CatalogStore], [AlterBackend],
 * and [ViewBackend] (with zero scoped-proxy calls to Hoglite).
 */
class ScopedNamespaceDispatchTest {
    @TempDir
    lateinit var dir: Path

    private val mapper = ObjectMapper()
    private val vectors =
        javaClass.getResourceAsStream("/oauth/read-session-vectors.json").use { mapper.readTree(requireNotNull(it)) }
    private val readVector = vectors["vectors"].single { it["name"].asText() == "complete read session" }
    private val readBackend = UUID.fromString(vectors["config"]["backend_id"].asText())
    private val readPath = "/v1/catalogs/example-catalog/namespaces/reports"
    private val readTablePath = "$readPath/tables/metrics"
    private val readScanPath = "$readTablePath/scan"
    private val tableUuid = UUID.fromString("11111111-1111-4111-8111-1111111111aa")

    private var server: HttpServer? = null
    private var remoteServer: HttpServer? = null
    private var mountHosts: StaticMountHosts? = null
    private val remoteAuthorizations = CopyOnWriteArrayList<String>()
    private val httpPaths = CopyOnWriteArrayList<Pair<String, String?>>()

    @AfterEach
    fun stop() {
        mountHosts?.close()
        remoteServer?.stop(0)
        server?.stop(0)
        Metrics.clear()
    }

    private fun signedRead(change: (ObjectNode) -> Unit = {}): String {
        val claims = (readVector["claims"] as ObjectNode).deepCopy().also(change)
        val header = mapper.createObjectNode().put("alg", "ES256").put("kid", ContractVectors.KID).put("typ", "JWT")
        return ContractVectors.sign(header, claims)
    }

    private fun writableToken(change: (ObjectNode) -> Unit = {}): String =
        signedRead { claims ->
            val cat = claims["cat"] as ObjectNode
            cat.putArray("example-catalog").add("read").add("write")
            val prd = claims["prd"] as ObjectNode
            (prd["team_id"] as ObjectNode).put("42", "write")
            val grants = claims["grants"] as com.fasterxml.jackson.databind.node.ArrayNode
            val primary = grants[0] as ObjectNode
            primary.remove("object_key")
            primary.put("prefix", "tables/")
            val actions = primary.putArray("actions")
            for (action in ReadSessionProfile.WRITE_ACTIONS) actions.add(action)
            change(claims)
        }

    private fun config(
        withReadSession: Boolean = true,
        mountHostsJson: String? = null,
        reservedNamespaceNames: Set<String> = emptySet(),
        relay: Boolean = false,
    ): Config {
        val peer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server = peer
        peer.createContext("/") { exchange ->
            exchange.requestBody.readBytes()
            val reqLine = "${exchange.requestMethod} ${exchange.requestURI}"
            httpPaths += reqLine to exchange.requestHeaders.getFirst("Authorization")
            val body = """{"error":"tenant does not exist"}""".toByteArray()
            exchange.responseHeaders.set("Content-Type", "application/json")
            exchange.sendResponseHeaders(404, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        peer.start()
        val backendsFile =
            Files.writeString(
                dir.resolve("backends.json"),
                """{"backends":[{"id":"$readBackend","kind":"hoglite",""" +
                    """"url":"http://127.0.0.1:${peer.address.port}"}]}""",
            )
        val hostsFile = mountHostsJson?.let { Files.writeString(dir.resolve("hosts.json"), it).toString() } ?: ""
        val targets = vectors["config"]["remote_targets"].map { it.asText() }.joinToString(",")
        return Config(
            backendsFile = backendsFile.toString(),
            readSessionProfile = if (withReadSession) vectors["config"]["profile"].asText() else "",
            readSessionRemoteTargets = if (withReadSession) targets else "",
            readSessionRelay = if (relay) "on" else "off",
            mountHostsFile = hostsFile,
            reservedNamespaceNames = reservedNamespaceNames,
            authMode = "enforce",
            authJwksFile = "mounted-public-jwks.json",
            authPredicateFields = "team_id",
            authSessionProfile = if (mountHostsJson != null) "on" else "off",
        )
    }

    /** Lightweight in-memory CatalogStore + AlterBackend + ViewBackend for fast unit tests. */
    private inner class FakeCatalog {
        val snap = AtomicLong(5)
        val nextNsId = AtomicLong(20)
        val nextTableId = AtomicLong(102)
        val nextViewId = AtomicLong(200)
        val namespaces = linkedMapOf<String, NamespaceInfo>()
        val tables = linkedMapOf<Pair<String, String>, TableInfo>()
        val scanFiles = linkedMapOf<Pair<String, String>, MutableList<ScanFile>>()
        val views = linkedMapOf<Pair<String, String>, ViewInfo>()
        var namespaceIdAtOverride: Long? = null
        var callCount = 0

        init {
            namespaces["reports"] = NamespaceInfo(17L, "reports", NamespaceContainment("team_id", 42L))
            namespaces["other_team"] = NamespaceInfo(18L, "other_team", NamespaceContainment("team_id", 99L))
            namespaces["org_shared"] = NamespaceInfo(19L, "org_shared", null)
            tables["reports" to "metrics"] =
                TableInfo(
                    tableId = 101L,
                    tableUuid = tableUuid,
                    namespace = "reports",
                    name = "metrics",
                    columns =
                        listOf(
                            Column(1L, 0, ColumnDef("id", ColType.LONG, nullable = false)),
                            Column(
                                2L,
                                1,
                                ColumnDef(
                                    "amount",
                                    ColType.DECIMAL,
                                    typeParams = mapOf("precision" to 10, "scale" to 2),
                                    nullable = true,
                                    comment = "total amount",
                                ),
                            ),
                        ),
                    readSnapshotId = 5L,
                    recordCount = 3L,
                    fileCount = 1L,
                    fileSizeBytes = 1024L,
                    deleteCount = 0L,
                )
            scanFiles["reports" to "metrics"] =
                mutableListOf(
                    ScanFile(
                        dataFile =
                            DataFile(
                                dataFileId = 1L,
                                tableId = 101L,
                                path = "s3://example-customer/tables/data.parquet",
                                fileFormat = "parquet",
                                recordCount = 3L,
                                fileSizeBytes = 1024L,
                                footerSize = 256L,
                                rowIdStart = 0L,
                                statsState = StatsState.PENDING,
                                beginSnapshot = 1L,
                            ),
                        deleteFile = null,
                    ),
                )
        }

        private fun findNs(name: String): NamespaceInfo =
            namespaces.values.firstOrNull { Identifiers.foldEquals(it.name, name) }
                ?: throw HoglakeException.NotFound("namespace '$name'")

        private fun findTableKey(
            ns: String,
            table: String,
        ): Pair<String, String> {
            val resolvedNs = findNs(ns).name
            return tables.keys.firstOrNull { it.first == resolvedNs && Identifiers.foldEquals(it.second, table) }
                ?: throw HoglakeException.NotFound("table '$table'")
        }

        var lastPlanScanArgs: Triple<Int?, Long?, Boolean>? = null
        var lastNamespaceFence: NamespaceFence? = null
        var lastDropViewUuid: UUID? = null
        var usedKeysetListing = false
        var lastReadDeadlineNanos: Long? = null
        var lastViewMaxResponseBytes: Int? = null
        var onBeforeDropNamespace: (() -> Unit)? = null
        var onBeforeGetTable: (() -> Unit)? = null
        var onBeforeDropTable: (() -> Unit)? = null
        var getTableCalls = 0
        var getViewCalls = 0
        var listNamespacesPageCalls = 0

        val store: CatalogStore =
            Proxy.newProxyInstance(
                CatalogStore::class.java.classLoader,
                arrayOf(CatalogStore::class.java),
            ) { _, method, args ->
                callCount++
                when (method.name) {
                    "listNamespaces" -> namespaces.values.toList()
                    "listNamespacesPage" -> {
                        usedKeysetListing = true
                        listNamespacesPageCalls++
                        lastReadDeadlineNanos = com.posthog.hoglake.hoglite.HogliteClient.activeDeadlineNanos()
                        val after = args!![1] as String?
                        val limit = args[2] as Int
                        val filter =
                            args.getOrNull(3) as? com.posthog.hoglake.store.NamespaceContainmentFilter
                        val filtered =
                            namespaces.values.sortedBy { it.name }
                                .let { l -> if (after != null) l.filter { it.name > after } else l }
                                .let { l -> if (filter != null) l.filter { filter.matches(it.containment) } else l }
                        filtered.take(limit) to (filtered.size > limit)
                    }
                    "getNamespace" -> findNs(args!![1] as String)
                    "namespaceIdAt" -> namespaceIdAtOverride ?: findNs(args!![1] as String).namespaceId
                    "createNamespace" -> {
                        val name = args!![1] as String
                        val containment = args[4] as NamespaceContainment?
                        val maxLive = args[5] as Int?
                        if (namespaces.values.any { Identifiers.foldEquals(it.name, name) }) {
                            throw HoglakeException.AlreadyExists("namespace '$name' already exists")
                        }
                        if (containment != null && maxLive != null &&
                            namespaces.values.count { it.containment == containment } >= maxLive
                        ) {
                            throw HoglakeException.Forbidden("live namespace limit reached")
                        }
                        val info = NamespaceInfo(nextNsId.incrementAndGet(), name, containment)
                        namespaces[name] = info
                        info
                    }
                    "dropNamespace" -> {
                        onBeforeDropNamespace?.invoke()
                        val ns = findNs(args!![1] as String)
                        val expected = args[2] as Long?
                        val fence = args[6] as NamespaceFence?
                        lastNamespaceFence = fence
                        fence?.check(ns)
                        if (expected != null && ns.namespaceId != expected) {
                            throw HoglakeException.CommitConflict("namespace id mismatch")
                        }
                        if (tables.keys.any { it.first == ns.name } || views.keys.any { it.first == ns.name }) {
                            throw HoglakeException.NamespaceNotEmpty("namespace '${ns.name}' is not empty")
                        }
                        namespaces.remove(ns.name)
                        CommitResult(snap.incrementAndGet(), 1L)
                    }
                    "listTables" -> {
                        val ns = findNs(args!![1] as String).name
                        tables.values.filter { it.namespace == ns }.map {
                            TableSummaryInfo(
                                tableId = it.tableId,
                                tableUuid = it.tableUuid,
                                name = it.name,
                                comment = it.comment,
                                recordCount = it.recordCount ?: 0L,
                                fileCount = it.fileCount ?: 0L,
                                fileSizeBytes = it.fileSizeBytes ?: 0L,
                                snapshotCount = 1L,
                                earliestSnapshotId = 1L,
                            )
                        }
                    }
                    "listTablesPage" -> {
                        usedKeysetListing = true
                        val ns = findNs(args!![1] as String).name
                        val after = args[2] as String?
                        val limit = args[3] as Int
                        val filtered =
                            tables.values.filter { it.namespace == ns }.sortedBy { it.name }
                                .let { l -> if (after != null) l.filter { it.name > after } else l }
                                .map {
                                    TableSummaryInfo(
                                        tableId = it.tableId,
                                        tableUuid = it.tableUuid,
                                        name = it.name,
                                        comment = it.comment,
                                        recordCount = it.recordCount ?: 0L,
                                        fileCount = it.fileCount ?: 0L,
                                        fileSizeBytes = it.fileSizeBytes ?: 0L,
                                        snapshotCount = 1L,
                                        earliestSnapshotId = 1L,
                                    )
                                }
                        filtered.take(limit) to (filtered.size > limit)
                    }
                    "getTable" -> {
                        getTableCalls++
                        onBeforeGetTable?.invoke()
                        val nsInfo = findNs(args!![1] as String)
                        val fence = args[6] as NamespaceFence?
                        lastNamespaceFence = fence
                        if (fence != null &&
                            (
                                nsInfo.namespaceId != fence.expectedNamespaceId ||
                                    nsInfo.containment != fence.expectedContainment
                            )
                        ) {
                            throw HoglakeException.NotFound("table")
                        }
                        val key = findTableKey(args[1] as String, args[2] as String)
                        val t = tables.getValue(key)
                        val includeTotals = args[5] as Boolean
                        if (includeTotals) {
                            t
                        } else {
                            t.copy(recordCount = null, fileCount = null, fileSizeBytes = null, deleteCount = null)
                        }
                    }
                    "createTable" -> {
                        val nsInfo = findNs(args!![1] as String)
                        val ns = nsInfo.name
                        val name = args[2] as String
                        val fence = args[6] as NamespaceFence?
                        lastNamespaceFence = fence
                        fence?.check(nsInfo)

                        @Suppress("UNCHECKED_CAST")
                        val colDefs = args[3] as List<ColumnDef>
                        if (tables.keys.any { it.first == ns && Identifiers.foldEquals(it.second, name) }) {
                            throw HoglakeException.AlreadyExists("table '$name' already exists")
                        }
                        val s = snap.incrementAndGet()
                        val info =
                            TableInfo(
                                tableId = nextTableId.incrementAndGet(),
                                tableUuid = UUID.randomUUID(),
                                namespace = ns,
                                name = name,
                                columns = colDefs.mapIndexed { idx, c -> Column(idx + 1L, idx, c) },
                                readSnapshotId = s,
                                recordCount = 0L,
                                fileCount = 0L,
                                fileSizeBytes = 0L,
                                snapshotId = s,
                            )
                        tables[ns to name] = info
                        scanFiles[ns to name] = mutableListOf()
                        info
                    }
                    "createOrReplaceTable" -> {
                        val nsInfo = findNs(args!![1] as String)
                        val ns = nsInfo.name
                        val name = args[2] as String

                        @Suppress("UNCHECKED_CAST")
                        val colDefs = args[3] as List<ColumnDef>
                        val comment = args[4] as String?
                        val replace = args[5] as Boolean
                        val expectedUuid = args[6] as UUID?

                        @Suppress("UNCHECKED_CAST")
                        val initialFiles = args[7] as List<FileRegistration>
                        val fence = args[10] as NamespaceFence?
                        lastNamespaceFence = fence
                        fence?.check(nsInfo)
                        val existingKey =
                            tables.keys.firstOrNull { it.first == ns && Identifiers.foldEquals(it.second, name) }
                        val existing = existingKey?.let { tables[it] }
                        if (!replace && existing != null) {
                            throw HoglakeException.AlreadyExists("table '$name' already exists")
                        }
                        if (expectedUuid != null && existing?.tableUuid != expectedUuid) {
                            throw HoglakeException.CommitConflict("expected_table_uuid mismatch")
                        }
                        if (existingKey != null) {
                            tables.remove(existingKey)
                            scanFiles.remove(existingKey)
                        }
                        val s = snap.incrementAndGet()
                        val tableId = nextTableId.incrementAndGet()
                        val info =
                            TableInfo(
                                tableId = tableId,
                                tableUuid = UUID.randomUUID(),
                                namespace = ns,
                                name = name,
                                columns = colDefs.mapIndexed { idx, c -> Column(idx + 1L, idx, c) },
                                comment = comment,
                                readSnapshotId = s,
                                recordCount = initialFiles.sumOf { it.recordCount },
                                fileCount = initialFiles.size.toLong(),
                                fileSizeBytes = initialFiles.sumOf { it.fileSizeBytes },
                                snapshotId = s,
                            )
                        tables[ns to name] = info
                        val files =
                            initialFiles.mapIndexed { idx, f ->
                                ScanFile(
                                    dataFile =
                                        DataFile(
                                            dataFileId = (idx + 1).toLong(),
                                            tableId = tableId,
                                            path = f.path,
                                            fileFormat = "parquet",
                                            recordCount = f.recordCount,
                                            fileSizeBytes = f.fileSizeBytes,
                                            footerSize = f.footerSize,
                                            rowIdStart = 0L,
                                            statsState = StatsState.PENDING,
                                            beginSnapshot = s,
                                        ),
                                    deleteFile = null,
                                )
                            }.toMutableList()
                        scanFiles[ns to name] = files
                        info
                    }
                    "dropTable" -> {
                        onBeforeDropTable?.invoke()
                        val nsInfo = findNs(args!![1] as String)
                        val fence = args[6] as NamespaceFence?
                        lastNamespaceFence = fence
                        fence?.check(nsInfo)
                        val key = findTableKey(args[1] as String, args[2] as String)
                        val expectedUuid = args[3] as UUID?
                        val existing = tables.getValue(key)
                        if (expectedUuid != null && existing.tableUuid != expectedUuid) {
                            throw HoglakeException.TableRecreated(
                                "table '${existing.namespace}.${existing.name}' no longer has the expected UUID",
                                table = "${existing.namespace}.${existing.name}",
                                expectedTableUuid = expectedUuid,
                                currentTableUuid = existing.tableUuid,
                            )
                        }
                        tables.remove(key)
                        scanFiles.remove(key)
                        CommitResult(snap.incrementAndGet(), 1L).withDroppedObjectUuid(existing.tableUuid)
                    }
                    "truncateTable" -> {
                        val nsInfo = findNs(args!![1] as String)
                        val fence = args[6] as NamespaceFence?
                        lastNamespaceFence = fence
                        fence?.check(nsInfo)
                        val key = findTableKey(args[1] as String, args[2] as String)
                        val expectedUuid = args[3] as UUID
                        val existing = tables.getValue(key)
                        if (existing.tableUuid != expectedUuid) {
                            throw HoglakeException.CommitConflict("table_uuid mismatch")
                        }
                        scanFiles[key]?.clear()
                        CommitResult(snap.incrementAndGet(), 1L)
                    }
                    "planScan" -> {
                        val nsInfo = findNs(args!![1] as String)
                        val key = findTableKey(args[1] as String, args[2] as String)
                        val expectedUuid = args[9] as UUID?
                        val maxFiles = args[10] as Int?
                        val maxBytes = args[11] as Long?
                        val failOnOffPrefix = args[12] as Boolean
                        val fence = args[13] as NamespaceFence?
                        lastPlanScanArgs = Triple(maxFiles, maxBytes, failOnOffPrefix)
                        if (fence != null) {
                            val atId = namespaceIdAtOverride ?: nsInfo.namespaceId
                            if (atId != fence.expectedNamespaceId || nsInfo.containment != fence.expectedContainment) {
                                throw HoglakeException.NotFound("table")
                            }
                        }
                        val existing = tables.getValue(key)
                        if (expectedUuid != null && existing.tableUuid != expectedUuid) {
                            throw HoglakeException.NotFound("table")
                        }
                        scanFiles[key].orEmpty().toList()
                    }
                    "commit" -> {
                        val req = args!![1] as CommitRequest
                        val fence = args[4] as NamespaceFence?
                        lastNamespaceFence = fence
                        if (fence != null) {
                            val nsInfo =
                                namespaces.values.firstOrNull { it.namespaceId == fence.expectedNamespaceId }
                                    ?: throw HoglakeException.Forbidden("access denied")
                            fence.check(nsInfo)
                        }
                        val s = snap.incrementAndGet()
                        for (app in req.appends) {
                            val key = findTableKey(app.namespace, app.table)
                            val existing = tables.getValue(key)
                            if (app.expectedTableUuid != null && existing.tableUuid != app.expectedTableUuid) {
                                throw HoglakeException.CommitConflict("table_uuid mismatch")
                            }
                            if (req.readSnapshot != null && req.readSnapshot < existing.readSnapshotId) {
                                throw HoglakeException.CommitConflict("stale base_snapshot_id")
                            }
                            val list = scanFiles.getOrPut(key) { mutableListOf() }
                            for (f in app.files) {
                                list +=
                                    ScanFile(
                                        dataFile =
                                            DataFile(
                                                dataFileId = (list.size + 1).toLong(),
                                                tableId = existing.tableId,
                                                path = f.path,
                                                fileFormat = "parquet",
                                                recordCount = f.recordCount,
                                                fileSizeBytes = f.fileSizeBytes,
                                                footerSize = f.footerSize,
                                                rowIdStart = 0L,
                                                statsState = StatsState.PENDING,
                                                beginSnapshot = s,
                                            ),
                                        deleteFile = null,
                                    )
                            }
                            tables[key] = existing.copy(readSnapshotId = s)
                        }
                        CommitResult(s, 1L)
                    }
                    else -> error("unexpected FakeCatalog method: ${method.name}")
                }
            } as CatalogStore

        val alters: AlterBackend =
            object : AlterBackend {
                override fun alterTable(
                    catalog: String,
                    namespace: String,
                    table: String,
                    ops: List<AlterOp>,
                    expectedTableUuid: UUID?,
                    readSnapshot: Long?,
                    author: String?,
                    message: String?,
                    namespaceFence: NamespaceFence?,
                    maxResponseBytes: Int?,
                ): TableInfo {
                    callCount++
                    lastNamespaceFence = namespaceFence
                    val nsInfo = findNs(namespace)
                    namespaceFence?.check(nsInfo)
                    val key = findTableKey(namespace, table)
                    var current = tables.getValue(key)
                    if (expectedTableUuid != null && current.tableUuid != expectedTableUuid) {
                        throw HoglakeException.CommitConflict("table_uuid mismatch")
                    }
                    if (readSnapshot != null && readSnapshot < current.readSnapshotId) {
                        throw HoglakeException.CommitConflict("stale readSnapshot")
                    }
                    val s = snap.incrementAndGet()
                    var renamedFrom: Pair<String, String>? = null
                    for (op in ops) {
                        current =
                            when (op) {
                                is AlterOp.AddColumn -> {
                                    val nextFid = (current.columns.maxOfOrNull { it.fieldId } ?: 0L) + 1L
                                    current.copy(
                                        columns = current.columns + Column(nextFid, current.columns.size, op.def),
                                        readSnapshotId = s,
                                    )
                                }
                                is AlterOp.DropColumn ->
                                    current.copy(
                                        columns = current.columns.filterNot { it.def.name == op.name },
                                        readSnapshotId = s,
                                    )
                                is AlterOp.RenameColumn ->
                                    current.copy(
                                        columns =
                                            current.columns.map { col ->
                                                if (col.def.name == op.from) {
                                                    col.copy(def = col.def.copy(name = op.to))
                                                } else {
                                                    col
                                                }
                                            },
                                        readSnapshotId = s,
                                    )
                                is AlterOp.PromoteColumn ->
                                    current.copy(
                                        columns =
                                            current.columns.map { col ->
                                                if (col.def.name == op.name) {
                                                    col.copy(def = col.def.copy(type = op.to))
                                                } else {
                                                    col
                                                }
                                            },
                                        readSnapshotId = s,
                                    )
                                is AlterOp.RenameTable -> {
                                    renamedFrom = key
                                    current.copy(name = op.newName, readSnapshotId = s)
                                }
                                is AlterOp.SetTableComment -> current.copy(comment = op.comment, readSnapshotId = s)
                                else -> current
                            }
                    }
                    if (maxResponseBytes != null) {
                        TableResponseBudget.checkLocalTable(
                            maxResponseBytes,
                            nsInfo,
                            current.name,
                            current.columns,
                            tableId = current.tableId,
                            tableUuid = current.tableUuid,
                            readSnapshotId = current.readSnapshotId,
                        )
                    }
                    if (renamedFrom != null) tables.remove(renamedFrom)
                    tables[current.namespace to current.name] = current
                    return current
                }
            }

        val viewBackend: ViewBackend =
            object : ViewBackend {
                override fun create(
                    catalog: String,
                    namespace: String,
                    name: String,
                    sql: String,
                    dialect: String,
                    author: String?,
                    message: String?,
                    replace: Boolean,
                    expectedViewUuid: UUID?,
                    expectedDialect: String?,
                    namespaceFence: NamespaceFence?,
                ): ViewInfo {
                    callCount++
                    val nsInfo = findNs(namespace)
                    lastNamespaceFence = namespaceFence
                    namespaceFence?.check(nsInfo)
                    val ns = nsInfo.name
                    val existing = views[ns to name]
                    if (existing != null && !replace) {
                        throw HoglakeException.AlreadyExists("view '$name' already exists")
                    }
                    if (expectedViewUuid != null && existing?.viewUuid != expectedViewUuid) {
                        throw HoglakeException.CommitConflict("view_uuid mismatch")
                    }
                    val info =
                        ViewInfo(nextViewId.incrementAndGet(), UUID.randomUUID(), ns, name, dialect, sql)
                            .withCreatedSnapshotId(snap.incrementAndGet())
                    views[ns to name] = info
                    return info
                }

                override fun get(
                    catalog: String,
                    namespace: String,
                    name: String,
                    namespaceFence: NamespaceFence?,
                    maxResponseBytes: Int?,
                ): ViewInfo {
                    callCount++
                    getViewCalls++
                    val nsInfo = findNs(namespace)
                    if (namespaceFence != null &&
                        (
                            nsInfo.namespaceId != namespaceFence.expectedNamespaceId ||
                                nsInfo.containment != namespaceFence.expectedContainment
                        )
                    ) {
                        throw HoglakeException.NotFound("view '$name'")
                    }
                    val v = views[nsInfo.name to name] ?: throw HoglakeException.NotFound("view '$name'")
                    if (maxResponseBytes != null &&
                        v.name.length + v.dialect.length + v.sql.length +
                        com.posthog.hoglake.service.ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD > maxResponseBytes
                    ) {
                        throw HoglakeException.BackendResultTooLarge("view exceeds budget")
                    }
                    return v
                }

                override fun list(
                    catalog: String,
                    namespace: String,
                    namespaceFence: NamespaceFence?,
                ): List<ViewInfo> {
                    callCount++
                    val nsInfo = findNs(namespace)
                    namespaceFence?.checkRead(nsInfo) { HoglakeException.NotFound("namespace '$namespace'") }
                    return views.values.filter { it.namespace == nsInfo.name }
                }

                override fun listPage(
                    catalog: String,
                    namespace: String,
                    after: String?,
                    limit: Int,
                    namespaceFence: NamespaceFence?,
                    maxResponseBytes: Int?,
                ): ViewPage {
                    callCount++
                    usedKeysetListing = true
                    lastViewMaxResponseBytes = maxResponseBytes
                    val nsInfo = findNs(namespace)
                    if (namespaceFence != null &&
                        (
                            nsInfo.namespaceId != namespaceFence.expectedNamespaceId ||
                                nsInfo.containment != namespaceFence.expectedContainment
                        )
                    ) {
                        throw HoglakeException.NotFound("namespace '$namespace'")
                    }
                    val filtered =
                        views.values.filter { it.namespace == nsInfo.name }.sortedBy { it.name }
                            .let { l -> if (after != null) l.filter { it.name > after } else l }
                    if (maxResponseBytes == null) {
                        val page = filtered.take(limit)
                        val hasMore = filtered.size > limit
                        return ViewPage(page, hasMore, if (hasMore) page.lastOrNull()?.name else null)
                    }
                    val budget = maxResponseBytes.toLong()
                    val chosen = mutableListOf<ViewInfo>()
                    var used = 0L
                    for (v in filtered.take(limit)) {
                        val est =
                            v.name.length + v.dialect.length + v.sql.length +
                                com.posthog.hoglake.service.ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD
                        if (chosen.isNotEmpty() && used + est > budget) break
                        if (est > budget) {
                            val hasMore = filtered.size > 1
                            return ViewPage(emptyList(), hasMore, if (hasMore) v.name else null)
                        }
                        chosen += v
                        used += est
                    }
                    val hasMore = filtered.size > chosen.size
                    return ViewPage(chosen, hasMore, if (hasMore) chosen.lastOrNull()?.name else null)
                }

                override fun drop(
                    catalog: String,
                    namespace: String,
                    name: String,
                    author: String?,
                    message: String?,
                    expectedViewUuid: UUID?,
                    namespaceFence: NamespaceFence?,
                ): CommitResult {
                    callCount++
                    val nsInfo = findNs(namespace)
                    lastNamespaceFence = namespaceFence
                    lastDropViewUuid = expectedViewUuid
                    namespaceFence?.check(nsInfo)
                    val ns = nsInfo.name
                    val existing = views[ns to name] ?: throw HoglakeException.NotFound("view '$name'")
                    if (expectedViewUuid != null && existing.viewUuid != expectedViewUuid) {
                        throw HoglakeException.CommitConflict("view_uuid mismatch")
                    }
                    views.remove(ns to name)
                    return CommitResult(snap.incrementAndGet(), 1L).withDroppedObjectUuid(existing.viewUuid)
                }

                override fun rename(
                    catalog: String,
                    namespace: String,
                    name: String,
                    newName: String,
                    author: String?,
                    message: String?,
                    namespaceFence: NamespaceFence?,
                    maxResponseBytes: Int?,
                ): ViewInfo {
                    callCount++
                    val nsInfo = findNs(namespace)
                    lastNamespaceFence = namespaceFence
                    namespaceFence?.check(nsInfo)
                    val ns = nsInfo.name
                    val existing = views[ns to name] ?: throw HoglakeException.NotFound("view '$name'")
                    if (maxResponseBytes != null) {
                        ViewResponseBudget.checkRenamed(maxResponseBytes, existing, newName)
                    }
                    views.remove(ns to name)
                    val renamed = existing.copy(name = newName)
                    views[ns to newName] = renamed
                    return renamed
                }
            }
    }

    private fun Application.harness(
        cfg: Config,
        fake: FakeCatalog? = null,
        publicListener: Boolean = false,
    ) {
        val resolver =
            if (cfg.mountHosts.isNotEmpty()) {
                StaticMountHosts(cfg.mountHosts).also { mountHosts = it }
            } else {
                MountHostResolver.NONE
            }
        val selector = CatalogStoreSelector(null, cfg, resolver)
        if (fake != null) {
            selector.readSessionBackendOverride = { _, _ -> Triple(fake.store, fake.alters, fake.viewBackend) }
        }
        val jwks = Files.writeString(dir.resolve("test-jwks.json"), vectors["jwks"].toString())
        val service =
            AuthService(
                AuthMode.ENFORCE,
                JwtVerifier(
                    vectors["issuer"].asText(),
                    TestTokens.AUDIENCE,
                    JwksSigningKeys.fromFile(jwks),
                    predicateFields = setOf("team_id"),
                    backends = cfg.backendKinds,
                    sessionProfile = cfg.authSessionProfileEnabled,
                ) { readVector["verify_at"].asLong() },
            )
        if (publicListener) {
            installAuth(service.forPublicListener())
        } else {
            installAuth(
                service,
                cfg.readSession?.let {
                    ReadSessionConfig(
                        it,
                        cfg.reservedNamespaces,
                        relays = selector::relaysReadSession,
                    )
                },
            )
        }
        installNamespaceGate(selector)
        install(ContentNegotiation) { jackson { configureHoglakeWire() } }
        install(StatusPages) { installErrorMapping() }
        installApiRoutes(selector, reservedNamespaces = cfg.reservedNamespaces)
        installScanRoutes(selector)
    }

    @Test
    fun `read session executes namespace, table, and scan reads locally with containment and grant checks`() =
        testApplication {
            val fake = FakeCatalog()
            val cfg = config(withReadSession = true)
            application { harness(cfg, fake) }
            val tok = signedRead()

            // Namespace GET returns contained namespace; other team's namespace is 404.
            val nsResp = client.get(readPath) { header(HttpHeaders.Authorization, "Bearer $tok") }
            assertThat(nsResp.status).isEqualTo(HttpStatusCode.OK)
            assertThat(mapper.readTree(nsResp.bodyAsText())["namespace_id"].asLong()).isEqualTo(17L)

            val otherNs =
                client.get("/v1/catalogs/example-catalog/namespaces/other_team") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(otherNs.status).isEqualTo(HttpStatusCode.NotFound)

            // Table GET omits totals by default, includes totals when ?totals=true.
            val tableNoTotals = client.get(readTablePath) { header(HttpHeaders.Authorization, "Bearer $tok") }
            assertThat(tableNoTotals.status).isEqualTo(HttpStatusCode.OK)
            val tableJson = mapper.readTree(tableNoTotals.bodyAsText())
            assertThat(tableJson["table_uuid"].asText()).isEqualTo(tableUuid.toString())
            assertThat(tableJson.has("record_count")).isFalse()

            val tableWithTotals =
                client.get(
                    "$LOCAL_ONLY_PREFIX/catalogs/example-catalog/namespaces/reports/tables/metrics?totals=true",
                ) {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(tableWithTotals.status).isEqualTo(HttpStatusCode.OK)
            assertThat(tableWithTotals.headers[LOCAL_ONLY_MARKER]).isEqualTo("true")
            assertThat(mapper.readTree(tableWithTotals.bodyAsText())["record_count"].asLong()).isEqualTo(3L)

            // Scan GET returns files inside primary grant, refuses files or DVs outside grant with 403.
            val scanOk =
                client.get("$readScanPath?snapshot=5&table_uuid=$tableUuid") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(scanOk.status).isEqualTo(HttpStatusCode.OK)
            assertThat(mapper.readTree(scanOk.bodyAsText())).hasSize(1)

            // Snapshot namespace incarnation mismatch (concurrent drop+recreate) returns 404.
            fake.namespaceIdAtOverride = 999L
            val scanStaleNs =
                client.get("$readScanPath?snapshot=5&table_uuid=$tableUuid") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(scanStaleNs.status).isEqualTo(HttpStatusCode.NotFound)
            fake.namespaceIdAtOverride = null

            // Out-of-grant data file is refused 403.
            fake.scanFiles["reports" to "metrics"]!![0] =
                fake.scanFiles["reports" to "metrics"]!![0].let { sf ->
                    sf.copy(dataFile = sf.dataFile.copy(path = "s3://other-bucket/leak.parquet"))
                }
            val scanOutOfGrant =
                client.get("$readScanPath?snapshot=5&table_uuid=$tableUuid") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(scanOutOfGrant.status).isEqualTo(HttpStatusCode.Forbidden)

            // Out-of-grant DV is also refused 403.
            fake.scanFiles["reports" to "metrics"]!![0] =
                fake.scanFiles["reports" to "metrics"]!![0].let { sf ->
                    sf.copy(
                        dataFile = sf.dataFile.copy(path = "s3://example-customer/tables/data.parquet"),
                        deleteFile = DeleteFile(1L, 1L, "s3://other-bucket/leak.dv", "puffin-dv", 1L, 64L, 2L),
                    )
                }
            val scanDvOutOfGrant =
                client.get("$readScanPath?snapshot=5&table_uuid=$tableUuid") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(scanDvOutOfGrant.status).isEqualTo(HttpStatusCode.Forbidden)
        }

    @Test
    fun `dumb-DB guarantee - read session hits generic SQL and never forwards caller JWT or calls scoped-namespace`() =
        testApplication {
            val cfg = config(withReadSession = true)
            // No readSessionBackendOverride -> uses real HogliteCatalogStore over HogliteClient!
            application { harness(cfg, fake = null) }
            val tok = signedRead()

            val resp = client.get(readPath) { header(HttpHeaders.Authorization, "Bearer $tok") }
            assertThat(resp.status).isEqualTo(HttpStatusCode.NotFound)
            assertThat(httpPaths).isNotEmpty()
            for ((reqLine, authHeader) in httpPaths) {
                assertThat(reqLine).doesNotContain("scoped-namespace")
                assertThat(reqLine).contains("/v1/t/")
                assertThat(authHeader).describedAs("caller JWT must never be forwarded to Hoglite").isNull()
            }
        }

    @Test
    fun `local-only routes enforce reserved names, public listener refusal, query allowlist, and relay isolation`() =
        testApplication {
            val remote = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
            remoteServer = remote
            remote.createContext("/") { ex ->
                ex.requestBody.readBytes()
                remoteAuthorizations += ex.requestHeaders.getFirst("Authorization").orEmpty()
                val out = """{"name":"team_42","namespace_id":1}""".toByteArray()
                ex.responseHeaders.set("Content-Type", "application/json")
                ex.sendResponseHeaders(200, out.size.toLong())
                ex.responseBody.use { it.write(out) }
            }
            remote.start()
            val hostsJson =
                """{"hosts":[{"id":"00c48f66-0d57-4219-bdb5-0d1c7ff53e33","match":{"type":"namespace_family",""" +
                    """"family":"team"},"kind":"hoglake","url":"http://127.0.0.1:${remote.address.port}",""" +
                    """"allow_insecure_http":true,"auth":"forward"}]}"""
            val fake = FakeCatalog()
            val cfg =
                config(
                    withReadSession = true,
                    mountHostsJson = hostsJson,
                    reservedNamespaceNames = setOf("reserved_ns"),
                    relay = true,
                )
            application { harness(cfg, fake) }
            val tok = writableToken()

            // Shared path relays team_42 to mount host with exact caller token.
            val relayed =
                client.get("/v1/catalogs/example-catalog/namespaces/team_42") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(relayed.status).isEqualTo(HttpStatusCode.OK)
            assertThat(remoteAuthorizations).containsExactly("Bearer $tok")

            // Local-only refuses reserved_ns and team_42 with zero relay calls.
            for (badNs in listOf("reserved_ns", "team_42")) {
                val r =
                    client.get("$LOCAL_ONLY_PREFIX/catalogs/example-catalog/namespaces/$badNs") {
                        header(HttpHeaders.Authorization, "Bearer $tok")
                    }
                assertThat(r.status).isEqualTo(HttpStatusCode.NotFound)
                assertThat(r.headers[LOCAL_ONLY_MARKER]).isEqualTo("true")
            }
            assertThat(remoteAuthorizations).hasSize(1)

            // Smuggled query params fail with 400 before touching store.
            val callsBefore = fake.callCount
            val smuggled =
                client.get("$LOCAL_ONLY_PREFIX/catalogs/example-catalog/namespaces?after=a&extra=1") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(smuggled.status).isEqualTo(HttpStatusCode.BadRequest)
            assertThat(fake.callCount).isEqualTo(callsBefore)

            // Paged scan is refused for read sessions.
            val paged =
                client.get("/v1/catalogs/example-catalog/namespaces/reports/tables/metrics/scan/pages") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }
            assertThat(paged.status).isEqualTo(HttpStatusCode.Unauthorized)
        }

    @Test
    fun `public listener refuses read-session and local-only routes`() =
        testApplication {
            val fake = FakeCatalog()
            val cfg = config(withReadSession = true)
            application { harness(cfg, fake, publicListener = true) }
            val tok = signedRead()

            assertThat(
                client.get(readPath) { header(HttpHeaders.Authorization, "Bearer $tok") }.status,
            ).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(
                client.get("$LOCAL_ONLY_PREFIX/catalogs/example-catalog/namespaces/reports") {
                    header(HttpHeaders.Authorization, "Bearer $tok")
                }.status,
            ).isEqualTo(HttpStatusCode.NotImplemented)
            assertThat(fake.callCount).isZero()
        }

    @Test
    fun `local-only full CRUD lifecycle enforces writable grants, prefix bounds, alters, truncates, and views`() =
        testApplication {
            val fake = FakeCatalog()
            val cfg = config(withReadSession = true, reservedNamespaceNames = setOf("reserved_ns"))
            application { harness(cfg, fake) }
            val roTok = signedRead()
            val rwTok = writableToken()
            val base = "$LOCAL_ONLY_PREFIX/catalogs/example-catalog"

            // Read-only session cannot mutate.
            val roCreate =
                client.post("$base/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $roTok")
                    setBody("""{"name":"analytics"}""")
                }
            assertThat(roCreate.status).isEqualTo(HttpStatusCode.Forbidden)

            // List namespaces hides other_team and reserved names, includes org_shared and reports.
            val listedNs =
                client.get("$base/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $roTok")
                }
            assertThat(listedNs.status).isEqualTo(HttpStatusCode.OK)
            val nsNames = mapper.readTree(listedNs.bodyAsText())["namespaces"].map { it["name"].asText() }
            assertThat(nsNames).containsExactly("org_shared", "reports")

            // Create reserved or managed local_team_<id> namespace is 403; dropping local_team_<id> is also 403.
            fake.namespaces["local_team_42"] = NamespaceInfo(25L, "local_team_42", NamespaceContainment("team_id", 42L))
            for (badName in listOf("reserved_ns", "local_team_42")) {
                val badNsCreate =
                    client.post("$base/namespaces") {
                        header(HttpHeaders.Authorization, "Bearer $rwTok")
                        setBody("""{"name":"$badName"}""")
                    }
                assertThat(badNsCreate.status).describedAs("create $badName").isEqualTo(HttpStatusCode.Forbidden)
            }
            assertThat(
                client.delete("$base/namespaces/local_team_42?namespace_id=25") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)
            // Reading tables inside local_team_42 is still permitted for team 42.
            assertThat(
                client.get("$base/namespaces/local_team_42/tables") {
                    header(HttpHeaders.Authorization, "Bearer $roTok")
                }.status,
            ).isEqualTo(HttpStatusCode.OK)

            // Create namespace -> 201.
            val nsCreate =
                client.post("$base/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"analytics"}""")
                }
            assertThat(nsCreate.status).isEqualTo(HttpStatusCode.Created)
            val nsId = mapper.readTree(nsCreate.bodyAsText())["namespace_id"].asLong()

            // Create table with CTAS add_files inside grant -> 201; outside grant -> 403; _hog column -> 400/422.
            val badCol =
                client.post("$base/namespaces/analytics/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"t1","columns":[{"name":"_hog_bad","type":"long"}]}""")
                }
            assertThat(badCol.status).isEqualTo(HttpStatusCode.UnprocessableEntity)

            val badPath =
                client.post("$base/namespaces/analytics/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"name":"t1","columns":[{"name":"id","type":"long"}],""" +
                            """"add_files":[{"path":"s3://other-bucket/x.parquet",""" +
                            """"record_count":1,"file_size_bytes":10}]}""",
                    )
                }
            assertThat(badPath.status).isEqualTo(HttpStatusCode.Forbidden)

            val createdTbl =
                client.post("$base/namespaces/analytics/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"name":"t1","columns":[{"name":"id","type":"int"}],""" +
                            """"add_files":[{"path":"s3://example-customer/tables/ctas.parquet",""" +
                            """"record_count":5,"file_size_bytes":512}]}""",
                    )
                }
            assertThat(createdTbl.status).isEqualTo(HttpStatusCode.Created)
            val tblJson = mapper.readTree(createdTbl.bodyAsText())
            val createdUuid = tblJson["table_uuid"].asText()
            val createdSnap = tblJson["read_snapshot_id"].asLong()

            // Commit rejects traversal/backslash/whitespace paths, accepts valid path.
            for (evil in listOf(
                "s3://example-customer/tables/%2e%2e/escape.parquet",
                "s3://example-customer/tables/a\\b.parquet",
                "s3://example-customer/tables/a b.parquet",
            )) {
                val evilResp =
                    client.post("$base/namespaces/analytics/tables/t1/commit") {
                        header(HttpHeaders.Authorization, "Bearer $rwTok")
                        setBody(
                            """{"table_uuid":"$createdUuid","base_snapshot_id":$createdSnap,""" +
                                """"add_files":[{"path":"$evil","record_count":1,"file_size_bytes":10}]}""",
                        )
                    }
                assertThat(evilResp.status).describedAs(evil).isEqualTo(HttpStatusCode.Forbidden)
            }

            val commitOk =
                client.post("$base/namespaces/analytics/tables/t1/commit") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$createdUuid","base_snapshot_id":$createdSnap,""" +
                            """"add_files":[{"path":"s3://example-customer/tables/more.parquet",""" +
                            """"record_count":2,"file_size_bytes":128}]}""",
                    )
                }
            assertThat(commitOk.status).isEqualTo(HttpStatusCode.OK)
            assertThat(mapper.readTree(commitOk.bodyAsText())["files_added"].asInt()).isEqualTo(1)

            // Alter table (add_column + promote + rename) and truncate.
            val altered =
                client.post("$base/namespaces/analytics/tables/t1/alter") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$createdUuid","op":"add_column",""" +
                            """"column":{"name":"extra","type":"string","nullable":true}}""",
                    )
                }
            assertThat(altered.status).isEqualTo(HttpStatusCode.OK)
            assertThat(mapper.readTree(altered.bodyAsText())["columns"].map { it["name"].asText() })
                .containsExactly("id", "extra")

            val truncated =
                client.post("$base/namespaces/analytics/tables/t1/truncate") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"table_uuid":"$createdUuid"}""")
                }
            assertThat(truncated.status).isEqualTo(HttpStatusCode.OK)

            // Views: create, get, list, rename, drop.
            val viewCreate =
                client.post("$base/namespaces/analytics/views") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"v1","dialect":"trino","sql":"SELECT 1"}""")
                }
            assertThat(viewCreate.status).isEqualTo(HttpStatusCode.Created)
            val viewCreateJson = mapper.readTree(viewCreate.bodyAsText())
            val viewUuid = viewCreateJson["view_uuid"].asText()
            assertThat(viewCreateJson["created_snapshot"].asLong()).isGreaterThan(0L)

            assertThat(
                client.get("$base/namespaces/analytics/views/v1") {
                    header(HttpHeaders.Authorization, "Bearer $roTok")
                }.status,
            ).isEqualTo(HttpStatusCode.OK)

            val viewRename =
                client.post("$base/namespaces/analytics/views/v1/rename") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"new_name":"v2"}""")
                }
            assertThat(viewRename.status).isEqualTo(HttpStatusCode.OK)

            val viewDrop =
                client.delete("$base/namespaces/analytics/views/v2?view_uuid=$viewUuid") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(viewDrop.status).isEqualTo(HttpStatusCode.OK)

            // Drop table and drop namespace.
            val tblDrop =
                client.delete("$base/namespaces/analytics/tables/t1?table_uuid=$createdUuid") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(tblDrop.status).isEqualTo(HttpStatusCode.OK)

            val nsDrop =
                client.delete("$base/namespaces/analytics?namespace_id=$nsId") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(nsDrop.status).isEqualTo(HttpStatusCode.OK)
            assertThat(fake.lastDropViewUuid).isEqualTo(UUID.fromString(viewUuid))
            assertThat(fake.usedKeysetListing).isTrue()
        }

    @Test
    fun `namespace containment fence rejects concurrent marking and set_column_type rejects type_params`() =
        testApplication {
            val fake = FakeCatalog()
            application { harness(config(), fake = fake) }
            val rwTok = writableToken()
            val base = "$LOCAL_ONLY_PREFIX/catalogs/example-catalog"

            val nsCreate =
                client.post("$base/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"raced"}""")
                }
            assertThat(nsCreate.status).isEqualTo(HttpStatusCode.Created)
            val nsId = mapper.readTree(nsCreate.bodyAsText())["namespace_id"].asLong()
            assertThat(fake.namespaces["raced"]?.containment).isEqualTo(NamespaceContainment("team_id", 42L, null))

            // Simulate an operator changing the namespace containment to another team between preflight and drop.
            fake.onBeforeDropNamespace = {
                fake.namespaces["raced"] =
                    NamespaceInfo(nsId, "raced", NamespaceContainment("team_id", 999L, null))
            }
            val racedDrop =
                client.delete("$base/namespaces/raced?namespace_id=$nsId") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(racedDrop.status).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(fake.namespaces).containsKey("raced")
            fake.onBeforeDropNamespace = null

            // set_column_type with type_params is explicitly rejected rather than silently ignored.
            fake.namespaces["local_team_42"] =
                NamespaceInfo(
                    fake.nextNsId.incrementAndGet(),
                    "local_team_42",
                    NamespaceContainment("team_id", 42L, null),
                )
            val tblCreate =
                client.post("$base/namespaces/local_team_42/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"typed","columns":[{"name":"x","type":"int"}]}""")
                }
            assertThat(tblCreate.status).isEqualTo(HttpStatusCode.Created)
            val tblUuid = mapper.readTree(tblCreate.bodyAsText())["table_uuid"].asText()

            val badAlter =
                client.post("$base/namespaces/local_team_42/tables/typed/alter") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$tblUuid","op":"set_column_type","name":"x",""" +
                            """"type":"decimal","type_params":{"precision":10,"scale":2}}""",
                    )
                }
            assertThat(badAlter.status).isEqualTo(HttpStatusCode.BadRequest)

            // Scoped scan passes dedicated 100,000-file / 128 MiB budget and failOnOffPrefix = true.
            val scanResp =
                client.get(
                    "/v1/catalogs/example-catalog/namespaces/local_team_42/tables/typed/scan" +
                        "?snapshot=1&table_uuid=$tblUuid",
                ) {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(scanResp.status).isEqualTo(HttpStatusCode.OK)
            assertThat(fake.lastPlanScanArgs).isEqualTo(Triple(100_000, 128L * 1024 * 1024, true))
        }

    @Test
    fun `unmarked shared namespaces do not consume team quota and malformed inputs are rejected`() =
        testApplication {
            val fake = FakeCatalog()
            // Populate 100 unmarked shared namespaces: these must not count toward team 42's 100-namespace quota.
            repeat(100) { i ->
                val name = "shared_$i"
                fake.namespaces[name] = NamespaceInfo(fake.nextNsId.incrementAndGet(), name, null)
            }
            application { harness(config(), fake = fake) }
            val rwTok = writableToken()
            val base = "$LOCAL_ONLY_PREFIX/catalogs/example-catalog"

            val nsCreate =
                client.post("$base/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"team42_own"}""")
                }
            assertThat(nsCreate.status).isEqualTo(HttpStatusCode.Created)

            val tblCreate =
                client.post("$base/namespaces/team42_own/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"events","columns":[{"name":"x","type":"int"}]}""")
                }
            assertThat(tblCreate.status).isEqualTo(HttpStatusCode.Created)
            val tblUuid = mapper.readTree(tblCreate.bodyAsText())["table_uuid"].asText()

            // Out-of-range integer (> Long.MAX_VALUE) must be rejected with 400 Bad Request, not clamped to 0.
            val overflowCommit =
                client.post("$base/namespaces/team42_own/tables/events/commit") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$tblUuid","base_snapshot_id":999999999999999999999999999,""" +
                            """"add_files":[{"path":"s3://example-customer/tables/a.parquet",""" +
                            """"record_count":1,"file_size_bytes":10}]}""",
                    )
                }
            assertThat(overflowCommit.status).isEqualTo(HttpStatusCode.BadRequest)

            val overflowAlter =
                client.post("$base/namespaces/team42_own/tables/events/alter") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$tblUuid","base_snapshot_id":999999999999999999999999999,""" +
                            """"op":"drop_column","name":"x"}""",
                    )
                }
            assertThat(overflowAlter.status).isEqualTo(HttpStatusCode.BadRequest)

            val overflowRecordCount =
                client.post("$base/namespaces/team42_own/tables/events/commit") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$tblUuid","base_snapshot_id":1,""" +
                            """"add_files":[{"path":"s3://example-customer/tables/a.parquet",""" +
                            """"record_count":999999999999999999999999999,"file_size_bytes":10}]}""",
                    )
                }
            assertThat(overflowRecordCount.status).isEqualTo(HttpStatusCode.BadRequest)

            // Malformed expected_dialect (non-string or blank) must be rejected with 400 Bad Request.
            val nonStringDialect =
                client.post("$base/namespaces/team42_own/views") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"name":"v1","dialect":"trino","sql":"SELECT 1",""" +
                            """"replace":true,"expected_dialect":123}""",
                    )
                }
            assertThat(nonStringDialect.status).isEqualTo(HttpStatusCode.BadRequest)

            val blankDialect =
                client.post("$base/namespaces/team42_own/views") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"name":"v1","dialect":"trino","sql":"SELECT 1",""" +
                            """"replace":true,"expected_dialect":"   "}""",
                    )
                }
            assertThat(blankDialect.status).isEqualTo(HttpStatusCode.BadRequest)
        }

    @Test
    fun `writable scoped session cannot mutate unmarked shared namespaces and reads enforce a shared deadline`() =
        testApplication {
            val fake = FakeCatalog()
            // Add an empty unmarked shared namespace plus a table and view in unmarked `org_shared`.
            val emptySharedId = fake.nextNsId.incrementAndGet()
            fake.namespaces["shared_empty"] = NamespaceInfo(emptySharedId, "shared_empty", null)
            val sharedTableUuid = UUID.randomUUID()
            fake.tables["org_shared" to "shared_metrics"] =
                TableInfo(
                    tableId = 199L,
                    tableUuid = sharedTableUuid,
                    namespace = "org_shared",
                    name = "shared_metrics",
                    columns = listOf(Column(1L, 0, ColumnDef("id", ColType.LONG, nullable = false))),
                    readSnapshotId = 5L,
                    recordCount = 1L,
                    fileCount = 1L,
                    fileSizeBytes = 128L,
                    deleteCount = 0L,
                )
            val sharedViewUuid = UUID.randomUUID()
            fake.views["org_shared" to "shared_v"] =
                ViewInfo(
                    viewId = 900L,
                    viewUuid = sharedViewUuid,
                    namespace = "org_shared",
                    name = "shared_v",
                    dialect = "trino",
                    sql = "SELECT 1",
                )
            application { harness(config(), fake = fake) }
            val rwTok = writableToken()
            val base = "$LOCAL_ONLY_PREFIX/catalogs/example-catalog"

            // Reads of unmarked shared namespaces remain allowed.
            assertThat(
                client.get("$base/namespaces/org_shared/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }.status,
            ).isEqualTo(HttpStatusCode.OK)

            // Every mutation against an unmarked shared namespace must be refused with 403 Forbidden.
            assertThat(
                client.delete("$base/namespaces/shared_empty?namespace_id=$emptySharedId") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(fake.namespaces).containsKey("shared_empty")

            assertThat(
                client.post("$base/namespaces/org_shared/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"hijack","columns":[{"name":"x","type":"int"}]}""")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            assertThat(
                client.delete("$base/namespaces/org_shared/tables/shared_metrics?table_uuid=$sharedTableUuid") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            assertThat(
                client.post("$base/namespaces/org_shared/tables/shared_metrics/commit") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$sharedTableUuid","base_snapshot_id":1,""" +
                            """"add_files":[{"path":"s3://example-customer/tables/a.parquet",""" +
                            """"record_count":1,"file_size_bytes":10}]}""",
                    )
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            assertThat(
                client.post("$base/namespaces/org_shared/tables/shared_metrics/alter") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        """{"table_uuid":"$sharedTableUuid","op":"add_column",""" +
                            """"column":{"name":"z","type":"int","nullable":true}}""",
                    )
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            assertThat(
                client.post("$base/namespaces/org_shared/tables/shared_metrics/truncate") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"table_uuid":"$sharedTableUuid"}""")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            assertThat(
                client.post("$base/namespaces/org_shared/views") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"name":"bad_v","dialect":"trino","sql":"SELECT 1"}""")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            assertThat(
                client.delete("$base/namespaces/org_shared/views/shared_v?view_uuid=$sharedViewUuid") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            assertThat(
                client.post("$base/namespaces/org_shared/views/shared_v/rename") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"new_name":"renamed_v"}""")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            // Dedicated scoped reads enforce a shared 5-second deadline on the request thread.
            fake.lastReadDeadlineNanos = null
            val beforeNsRead = System.nanoTime()
            val nsListResp =
                client.get("$base/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(nsListResp.status).isEqualTo(HttpStatusCode.OK)
            val seenDeadline = fake.lastReadDeadlineNanos
            assertThat(seenDeadline).isNotNull()
            val remainingMs = (seenDeadline!! - beforeNsRead) / 1_000_000L
            assertThat(remainingMs).isBetween(1L, 6_000L)

            // dropTable fences directly in the drop operation without calling getTable (no 409 leak across teams).
            val otherUuid = UUID.randomUUID()
            val getTableBeforeDrop = fake.getTableCalls
            fake.onBeforeDropTable = {
                fake.namespaces["reports"] =
                    NamespaceInfo(fake.nextNsId.incrementAndGet(), "reports", NamespaceContainment("team_id", 99L))
            }
            val racedDropTable =
                client.delete("$base/namespaces/reports/tables/metrics?table_uuid=$otherUuid") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(racedDropTable.status).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(fake.getTableCalls).isEqualTo(getTableBeforeDrop)
            fake.onBeforeDropTable = null
            fake.namespaces["reports"] = NamespaceInfo(17L, "reports", NamespaceContainment("team_id", 42L))

            // Stale table_uuid on local-only dropTable maps production TableRecreated to 409 conflict.
            val staleDropTable =
                client.delete("$base/namespaces/reports/tables/metrics?table_uuid=$otherUuid") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(staleDropTable.status).isEqualTo(HttpStatusCode.Conflict)
            assertThat(mapper.readTree(staleDropTable.bodyAsText())["error"].asText()).isEqualTo("conflict")

            // Dedicated view listing caps response bytes at 256 KiB and advances next_after from the last returned view.
            val bigSql = "SELECT '" + "x".repeat(120 * 1024) + "'"
            fake.views["reports" to "v_a"] = ViewInfo(901L, UUID.randomUUID(), "reports", "v_a", "trino", bigSql)
            fake.views["reports" to "v_b"] = ViewInfo(902L, UUID.randomUUID(), "reports", "v_b", "trino", bigSql)
            fake.views["reports" to "v_c"] = ViewInfo(903L, UUID.randomUUID(), "reports", "v_c", "trino", bigSql)
            val page1 =
                client.get("$base/namespaces/reports/views") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(page1.status).isEqualTo(HttpStatusCode.OK)
            assertThat(fake.lastViewMaxResponseBytes).isEqualTo(256 * 1024)
            assertThat(page1.bodyAsText().toByteArray().size).isLessThanOrEqualTo(256 * 1024)
            val page1Json = mapper.readTree(page1.bodyAsText())
            assertThat(page1Json["views"].map { it["name"].asText() }).containsExactly("v_a", "v_b")
            assertThat(page1Json["next_after"].asText()).isEqualTo("v_b")

            // Escaped SQL views that fit raw backend byte caps but double in JSON size paginate cleanly
            // within the 256 KiB cap with exact continuation cursors.
            fake.views.entries.removeIf { it.key.first == "reports" }
            val escapedChunkSql = "\"".repeat(45 * 1024)
            for (i in 1..6) {
                val vName = "ev_${i.toString().padStart(2, '0')}"
                fake.views["reports" to vName] =
                    ViewInfo(920L + i, UUID.randomUUID(), "reports", vName, "trino", escapedChunkSql)
            }
            val escapedSeen = mutableListOf<String>()
            var escapedCursor: String? = null
            var pages = 0
            do {
                pages++
                val url =
                    if (escapedCursor == null) {
                        "$base/namespaces/reports/views"
                    } else {
                        "$base/namespaces/reports/views?after=$escapedCursor"
                    }
                val resp =
                    client.get(url) {
                        header(HttpHeaders.Authorization, "Bearer $rwTok")
                    }
                assertThat(resp.status).isEqualTo(HttpStatusCode.OK)
                val body = resp.bodyAsText()
                assertThat(body.toByteArray().size).isLessThanOrEqualTo(256 * 1024)
                val node = mapper.readTree(body)
                escapedSeen += node["views"].map { it["name"].asText() }
                escapedCursor = node.get("next_after")?.asText()
            } while (escapedCursor != null && pages < 10)
            assertThat(escapedSeen).containsExactly("ev_01", "ev_02", "ev_03", "ev_04", "ev_05", "ev_06")
            assertThat(pages).isEqualTo(3)

            // Single-view GET enforces the 256 KiB dedicated read budget, while view listing advances past an
            // oversized view so small views on both sides remain reachable.
            fake.views.entries.removeIf { it.key.first == "reports" }
            val hugeSql = "SELECT '" + "x".repeat(300 * 1024) + "'"
            fake.views["reports" to "a_small"] =
                ViewInfo(904L, UUID.randomUUID(), "reports", "a_small", "trino", "SELECT 1")
            fake.views["reports" to "b_huge"] =
                ViewInfo(905L, UUID.randomUUID(), "reports", "b_huge", "trino", hugeSql)
            fake.views["reports" to "c_small"] =
                ViewInfo(906L, UUID.randomUUID(), "reports", "c_small", "trino", "SELECT 2")

            val hugeGet =
                client.get("$base/namespaces/reports/views/b_huge") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(hugeGet.status).isEqualTo(HttpStatusCode.UnprocessableEntity)

            // View rename also enforces the 256 KiB budget before committing the rename.
            val hugeRename =
                client.post("$base/namespaces/reports/views/b_huge/rename") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"new_name":"b_huge_renamed"}""")
                }
            assertThat(hugeRename.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
            assertThat(fake.views).containsKey("reports" to "b_huge")
            assertThat(fake.views).doesNotContainKey("reports" to "b_huge_renamed")

            // Escaped SQL that fits the raw byte cap (< 256 KiB) but exceeds 256 KiB after JSON escaping
            // must be rejected BEFORE committing the rename, leaving the original view and UUID intact.
            val escapedSql = "\"".repeat(200 * 1024)
            val escapedUuid = UUID.randomUUID()
            fake.views["reports" to "b_escaped"] =
                ViewInfo(907L, escapedUuid, "reports", "b_escaped", "trino", escapedSql)
            val escapedRename =
                client.post("$base/namespaces/reports/views/b_escaped/rename") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"new_name":"b_escaped_renamed"}""")
                }
            assertThat(escapedRename.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
            assertThat(fake.views["reports" to "b_escaped"]?.viewUuid).isEqualTo(escapedUuid)
            assertThat(fake.views).doesNotContainKey("reports" to "b_escaped_renamed")
            fake.views.remove("reports" to "b_escaped")

            // A rename to a SHORTER name whose new serialized payload fits 256 KiB succeeds even if the old name was over.
            val longName = "v_" + "a".repeat(120)
            val tightSql = "x".repeat(256 * 1024 - 220)
            fake.views["reports" to longName] =
                ViewInfo(908L, UUID.randomUUID(), "reports", longName, "trino", tightSql)
            val shorterRename =
                client.post("$base/namespaces/reports/views/$longName/rename") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"new_name":"v_s"}""")
                }
            assertThat(shorterRename.status).isEqualTo(HttpStatusCode.OK)
            assertThat(fake.views).containsKey("reports" to "v_s")
            fake.views.remove("reports" to "v_s")

            // Local-only createView rejects a request whose body fits 256 KiB but whose response (with generated
            // view_id/view_uuid/namespace) exceeds 256 KiB, BEFORE committing.
            val nearCapCreateViewSql = "x".repeat(256 * 1024 - 110)
            val hugeCreateView =
                client.post("$base/namespaces/reports/views") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        mapper.writeValueAsString(
                            mapOf("name" to "v_too_big", "dialect" to "trino", "sql" to nearCapCreateViewSql),
                        ),
                    )
                }
            assertThat(hugeCreateView.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
            assertThat(fake.views).doesNotContainKey("reports" to "v_too_big")

            // A view near the 256 KiB cap (261,900 bytes of plain ASCII SQL) passes create, GET, and list.
            val nearLimitSql = "SELECT '" + "a".repeat(261_890) + "'"
            val nearLimitCreate =
                client.post("$base/namespaces/reports/views") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        mapper.writeValueAsString(
                            mapOf("name" to "v_near", "dialect" to "trino", "sql" to nearLimitSql),
                        ),
                    )
                }
            assertThat(nearLimitCreate.status).isEqualTo(HttpStatusCode.Created)
            val nearLimitGet =
                client.get("$base/namespaces/reports/views/v_near") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(nearLimitGet.status).isEqualTo(HttpStatusCode.OK)
            assertThat(nearLimitGet.bodyAsText().toByteArray().size).isLessThanOrEqualTo(256 * 1024)
            val nearLimitList =
                client.get("$base/namespaces/reports/views?after=c_small") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(nearLimitList.status).isEqualTo(HttpStatusCode.OK)
            assertThat(mapper.readTree(nearLimitList.bodyAsText())["views"].map { it["name"].asText() })
                .containsExactly("v_near")
            val nearLimitRename =
                client.post("$base/namespaces/reports/views/v_near/rename") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody("""{"new_name":"v_new"}""")
                }
            assertThat(nearLimitRename.status).isEqualTo(HttpStatusCode.OK)
            assertThat(nearLimitRename.bodyAsText().toByteArray().size).isLessThanOrEqualTo(256 * 1024)
            fake.views.remove("reports" to "v_new")

            // Local-only createTable rejects a request whose body fits 256 KiB but whose response (with generated
            // field_id/nullable/ordinal metadata) exceeds 256 KiB, BEFORE committing.
            val wideCols = (1..2900).map { mapOf("name" to "c_${it}_${"x".repeat(22)}", "type" to "string") }
            val hugeCreateTable =
                client.post("$base/namespaces/reports/tables") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(mapper.writeValueAsString(mapOf("name" to "t_too_wide", "columns" to wideCols)))
                }
            assertThat(hugeCreateTable.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
            assertThat(fake.tables).doesNotContainKey("reports" to "t_too_wide")

            // Local-only ALTER on an already-wide table rejects an oversized response BEFORE committing.
            val nearCapUuid = UUID.randomUUID()
            val nearCapCols =
                (1..2350).map { idx ->
                    Column(
                        idx.toLong(),
                        idx - 1,
                        ColumnDef("c_${idx}_${"y".repeat(45)}", ColType.STRING),
                    )
                }
            fake.tables["reports" to "wide_tbl"] =
                TableInfo(
                    tableId = 990L,
                    tableUuid = nearCapUuid,
                    namespace = "reports",
                    name = "wide_tbl",
                    columns = nearCapCols,
                    readSnapshotId = 1L,
                    recordCount = 0L,
                    fileCount = 0L,
                    fileSizeBytes = 0L,
                )
            val wideAlter =
                client.post("$base/namespaces/reports/tables/wide_tbl/alter") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                    setBody(
                        mapper.writeValueAsString(
                            mapOf(
                                "table_uuid" to nearCapUuid.toString(),
                                "op" to "add_column",
                                "column" to mapOf("name" to "extra_${"z".repeat(120)}", "type" to "string"),
                            ),
                        ),
                    )
                }
            assertThat(wideAlter.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
            assertThat(fake.tables["reports" to "wide_tbl"]?.columns).hasSize(nearCapCols.size)
            fake.tables.remove("reports" to "wide_tbl")

            val list1 =
                mapper.readTree(
                    client.get("$base/namespaces/reports/views") {
                        header(HttpHeaders.Authorization, "Bearer $rwTok")
                    }.bodyAsText(),
                )
            assertThat(list1["views"].map { it["name"].asText() }).containsExactly("a_small")
            assertThat(list1["next_after"].asText()).isEqualTo("a_small")

            val list2 =
                mapper.readTree(
                    client.get("$base/namespaces/reports/views?after=a_small") {
                        header(HttpHeaders.Authorization, "Bearer $rwTok")
                    }.bodyAsText(),
                )
            assertThat(list2["views"]).isEmpty()
            assertThat(list2["next_after"].asText()).isEqualTo("b_huge")

            val list3 =
                mapper.readTree(
                    client.get("$base/namespaces/reports/views?after=b_huge") {
                        header(HttpHeaders.Authorization, "Bearer $rwTok")
                    }.bodyAsText(),
                )
            assertThat(list3["views"].map { it["name"].asText() }).containsExactly("c_small")
            assertThat(list3.get("next_after")).isNull()

            // Dropping a huge (> 256 KiB) view succeeds via identity-only drop without calling views.get.
            val getViewBeforeDrop = fake.getViewCalls
            val hugeUuid = fake.views.getValue("reports" to "b_huge").viewUuid
            val dropHugeView =
                client.delete("$base/namespaces/reports/views/b_huge") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(dropHugeView.status).isEqualTo(HttpStatusCode.OK)
            assertThat(fake.getViewCalls).isEqualTo(getViewBeforeDrop)
            assertThat(mapper.readTree(dropHugeView.bodyAsText())["view_uuid"].asText()).isEqualTo(hugeUuid.toString())
            assertThat(fake.views).doesNotContainKey("reports" to "b_huge")

            // Sparse namespace listing pushes containment filtering into the backend so hundreds of other
            // teams' namespaces do not require multi-page scanning or hit the scoped read deadline.
            for (i in 1..500) {
                val otherName = "other_team_${i.toString().padStart(4, '0')}"
                fake.namespaces[otherName] =
                    NamespaceInfo(10_000L + i, otherName, NamespaceContainment("team_id", 9000L + i))
            }
            fake.namespaces["z_team42_sparse"] =
                NamespaceInfo(20_001L, "z_team42_sparse", NamespaceContainment("team_id", 42L))
            val callsBeforeSparse = fake.listNamespacesPageCalls
            val sparseResp =
                client.get("$base/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $rwTok")
                }
            assertThat(sparseResp.status).isEqualTo(HttpStatusCode.OK)
            val sparseNames = mapper.readTree(sparseResp.bodyAsText())["namespaces"].map { it["name"].asText() }
            assertThat(sparseNames).contains("reports", "z_team42_sparse")
            assertThat(sparseNames.none { it.startsWith("other_team_") }).isTrue()
            assertThat(fake.listNamespacesPageCalls - callsBeforeSparse).isEqualTo(1)
        }
}
