package com.posthog.hoglake.auth

import com.posthog.hoglake.api.installApiRoutes
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.api.installPartitionListingRoutes
import com.posthog.hoglake.api.installPartitionLookupRoutes
import com.posthog.hoglake.api.installScanRoutes
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.ChangesPlan
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionListing
import com.posthog.hoglake.model.PartitionLookup
import com.posthog.hoglake.model.PartitionLookupAggregates
import com.posthog.hoglake.model.PartitionLookupStatsState
import com.posthog.hoglake.model.PartitionLookupTotals
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.service.PartitionListingBackend
import com.posthog.hoglake.service.PartitionListingService
import com.posthog.hoglake.service.PartitionLookupBackend
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.NamespaceFence
import io.ktor.client.request.delete
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.security.interfaces.ECPublicKey
import java.util.UUID

/**
 * End-to-end HTTP tests for append-only table tokens in both `enforce` and
 * `warn` modes (docs/auth.md, "Append-only table tokens").
 */
class AppendTableTokenHttpTest {
    private val pair = TestTokens.keyPair()
    private val allowedUuid = UUID.fromString("0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c5d")
    private val oldIncarnationUuid = UUID.fromString("0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c50")
    private val otherUuid = UUID.fromString("0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c5e")
    private val recreatedUuid = UUID.fromString("0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c5f")
    private val dataPath = "s3://bucket/lake"

    private fun appendToken(vararg uuids: UUID = arrayOf(allowedUuid)): String {
        val list = uuids.joinToString(",") { "\"$it\"" }
        val claims =
            """
            {
                "iss":"${TestTokens.ISSUER}",
                "aud":"${TestTokens.AUDIENCE}",
                "sub":"hlc_stream",
                "jti":"jti-http",
                "ten":"tenant",
                "org":"org-1",
                "cat":{"lake":["append"]},
                "tab":{"lake":[$list]},
                "cli":"stream-writer",
                "iat":1700000000,
                "exp":1700000900
            }
            """.trimIndent()
        return TestTokens.mint(pair, claims)
    }

    private fun invalidToken(): String =
        TestTokens.mint(
            pair,
            """
            {
                "iss":"${TestTokens.ISSUER}",
                "aud":"${TestTokens.AUDIENCE}",
                "sub":"hlc_bad",
                "jti":"jti-bad",
                "ten":"tenant",
                "org":"org-1",
                "cat":{"lake":["append"]},
                "iat":1700000000,
                "exp":1700000900
            }
            """.trimIndent(),
        )

    private inner class FakeState {
        val recordedPaths = linkedSetOf<String>()
        val receipts = linkedMapOf<UUID, CommitResult>()
        val totalsRequestedFor = mutableListOf<Pair<String, Long?>>()
        val preflightSnapshots = mutableListOf<Pair<String, Long?>>()
        val downstreamSnapshots = mutableListOf<Pair<String, Long?>>()
        var nextSnapshot = 3L

        private val idCol =
            listOf(
                Column(fieldId = 1, ordinal = 0, def = ColumnDef(name = "id", type = ColType.LONG, nullable = false)),
            )

        fun tableInfo(
            namespace: String,
            table: String,
            snapshot: Long?,
        ): TableInfo =
            when {
                table == "Events" ->
                    throw HoglakeException.AmbiguousName(
                        "ambiguous table 'Events': 'events', 'EVENTS'",
                        requested = "Events",
                        candidates = listOf("events", "EVENTS"),
                    )
                table == "events" && snapshot == 1L ->
                    TableInfo(
                        tableId = 1,
                        tableUuid = oldIncarnationUuid,
                        namespace = namespace,
                        name = "events",
                        columns = idCol,
                        readSnapshotId = 1L,
                        recordCount = null,
                        fileCount = null,
                        fileSizeBytes = null,
                    )
                table == "events" ->
                    TableInfo(
                        tableId = 2,
                        tableUuid = allowedUuid,
                        namespace = namespace,
                        name = "events",
                        columns = idCol,
                        readSnapshotId = snapshot ?: 2L,
                        recordCount = null,
                        fileCount = null,
                        fileSizeBytes = null,
                    )
                table == "recreated" ->
                    TableInfo(
                        tableId = 3,
                        tableUuid = otherUuid,
                        namespace = namespace,
                        name = "recreated",
                        columns = idCol,
                        readSnapshotId = snapshot ?: 2L,
                        recordCount = null,
                        fileCount = null,
                        fileSizeBytes = null,
                    )
                table == "other" ->
                    TableInfo(
                        tableId = 4,
                        tableUuid = otherUuid,
                        namespace = namespace,
                        name = "other",
                        columns = idCol,
                        readSnapshotId = snapshot ?: 2L,
                        recordCount = null,
                        fileCount = null,
                        fileSizeBytes = null,
                    )
                else -> throw HoglakeException.NotFound("table '$namespace.$table' in catalog 'lake'")
            }

        fun store(): CatalogStore =
            Proxy.newProxyInstance(CatalogStore::class.java.classLoader, arrayOf(CatalogStore::class.java)) {
                    _,
                    method,
                    args,
                ->
                when (method.name) {
                    "listCatalogs" -> {
                        @Suppress("UNCHECKED_CAST")
                        val visible = args?.get(0) as? Set<String>
                        listOf(
                            CatalogInfo(1, "lake", dataPath, 2, 1),
                            CatalogInfo(2, "other", "s3://bucket/other", 1, 1),
                        ).filter { visible == null || it.name in visible }
                    }
                    "getCatalog" -> CatalogInfo(1, args!![0] as String, dataPath, 2, 1)
                    "getTable" -> {
                        val table = args!![2] as String
                        val snapshot = args[3] as Long?
                        val totals = args[5] as Boolean
                        if (totals) {
                            totalsRequestedFor += table to snapshot
                        } else {
                            preflightSnapshots += table to snapshot
                        }
                        tableInfo(args[1] as String, table, snapshot)
                    }
                    "planScan" -> {
                        downstreamSnapshots += (args!![2] as String) to (args[3] as Long?)
                        emptyList<Any>()
                    }
                    "listFiles" -> {
                        downstreamSnapshots += (args!![2] as String) to (args[3] as Long?)
                        emptyList<Any>()
                    }
                    "changes" -> {
                        val toSnap = args!![4] as Long?
                        downstreamSnapshots += (args[2] as String) to toSnap
                        ChangesPlan(
                            tableUuid = allowedUuid,
                            fromSnapshot = args[3] as Long,
                            toSnapshot = toSnap ?: 2L,
                            files = emptyList(),
                            deleteFiles = emptyList(),
                        )
                    }
                    "dropTable" -> CommitResult(nextSnapshot++, 1)
                    "commit" -> {
                        val req = args!![1] as CommitRequest

                        @Suppress("UNCHECKED_CAST")
                        val allowedUuids = args[3] as Set<String>?
                        val appendRestricted = allowedUuids != null
                        req.idempotencyKey?.let { key ->
                            receipts[key]?.let { return@newProxyInstance it }
                        }
                        for (append in req.appends) {
                            val live = tableInfo(append.namespace, append.table, null)
                            if (allowedUuids != null && live.tableUuid.toString() !in allowedUuids) {
                                if (append.table == "recreated" && append.expectedTableUuid == recreatedUuid) {
                                    throw HoglakeException.TableRecreated(
                                        "table '${append.namespace}.${append.table}' was recreated; " +
                                            "expected ${append.expectedTableUuid} is no longer live",
                                        table = "${append.namespace}.${append.table}",
                                        expectedTableUuid = append.expectedTableUuid,
                                        currentTableUuid = live.tableUuid,
                                    )
                                }
                                throw HoglakeException.NotFound(
                                    "table '${append.namespace}.${append.table}' in catalog 'lake'",
                                    auditAt = "append_table",
                                )
                            }
                            if (append.expectedTableUuid != null && append.expectedTableUuid != live.tableUuid) {
                                throw HoglakeException.TableRecreated(
                                    "table '${live.namespace}.${live.name}' recreated",
                                    table = "${live.namespace}.${live.name}",
                                    expectedTableUuid = append.expectedTableUuid,
                                    currentTableUuid = live.tableUuid,
                                )
                            }
                            for (file in append.files) {
                                if (file.columnStats.orEmpty().any { it.fieldId != 1L }) {
                                    throw HoglakeException.Validation("unknown field id in column_stats")
                                }
                                if (appendRestricted) {
                                    val prefix = "$dataPath/data/${live.namespace}/${live.name}/"
                                    if (!pathStaysUnder(file.path, prefix)) {
                                        throw HoglakeException.Validation(
                                            "table '${live.namespace}.${live.name}': append path outside prefix",
                                            auditAt = "append_path",
                                        )
                                    }
                                    if (file.path in recordedPaths) {
                                        throw HoglakeException.Validation(
                                            "table '${live.namespace}.${live.name}': path already recorded",
                                            auditAt = "append_path",
                                        )
                                    }
                                }
                            }
                        }
                        req.appends.flatMap { it.files }.forEach { recordedPaths += it.path }
                        val res = CommitResult(nextSnapshot++, 1)
                        req.idempotencyKey?.let { receipts[it] = res }
                        res
                    }
                    "toString" -> "FakeCatalogStore"
                    else -> error("unexpected store call: ${method.name}")
                }
            } as CatalogStore

        fun partitionListing(): PartitionListingBackend =
            object : PartitionListingBackend {
                override fun listPartitions(
                    catalog: String,
                    namespace: String,
                    table: String,
                    sort: PartitionListingService.SortColumn,
                    desc: Boolean?,
                    limit: Int,
                    offset: Int,
                    filters: List<PartitionListingService.Filter>,
                    allowedTableUuids: Set<String>?,
                    namespaceFence: NamespaceFence?,
                ): PartitionListing {
                    val info = tableInfo(namespace, table, null)
                    if (allowedTableUuids != null && info.tableUuid.toString() !in allowedTableUuids) {
                        throw HoglakeException.NotFound(
                            "table '$namespace.$table' in catalog '$catalog'",
                            auditAt = "append_table",
                        )
                    }
                    return PartitionListing(
                        sampledAt = null,
                        sampleStarted = null,
                        sampledSnapshotId = null,
                        spec = null,
                        total = 0,
                        staleSpecGroups = 0,
                        partitions = emptyList(),
                        tableUuid = info.tableUuid,
                    )
                }
            }

        fun partitionLookup(): PartitionLookupBackend =
            object : PartitionLookupBackend {
                override fun lookup(
                    catalog: String,
                    namespace: String,
                    table: String,
                    specId: Long,
                    values: List<String?>,
                    snapshot: Long?,
                    limit: Int?,
                    cursor: String?,
                    allowedTableUuids: Set<String>?,
                    namespaceFence: NamespaceFence?,
                ): PartitionLookup {
                    val info = tableInfo(namespace, table, snapshot)
                    if (allowedTableUuids != null && info.tableUuid.toString() !in allowedTableUuids) {
                        throw HoglakeException.NotFound(
                            "table '$namespace.$table' in catalog '$catalog'",
                            auditAt = "append_table",
                        )
                    }
                    return PartitionLookup(
                        snapshotId = info.readSnapshotId,
                        tableUuid = info.tableUuid,
                        specId = specId,
                        values = values,
                        aggregates =
                            PartitionLookupAggregates(
                                "ok",
                                null,
                                PartitionLookupTotals(0, 0, 0, 0, PartitionLookupStatsState(0, 0, 0), null),
                            ),
                        files = emptyList(),
                        nextCursor = null,
                    )
                }
            }
    }

    private fun withServer(
        mode: AuthMode,
        block: suspend ApplicationTestBuilder.(FakeState) -> Unit,
    ) = testApplication {
        val state = FakeState()
        val selector = CatalogStoreSelector(state.store())
        val verifier =
            JwtVerifier(
                TestTokens.ISSUER,
                TestTokens.AUDIENCE,
                StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                skewSeconds = 60,
                clock = { 1_700_000_060L },
            )
        application {
            install(ContentNegotiation) { jackson { configureHoglakeWire() } }
            install(StatusPages) { installErrorMapping() }
            installAuth(AuthService(mode, verifier))
            installApiRoutes(selector)
            installScanRoutes(selector)
            installPartitionListingRoutes(state.partitionListing(), selector)
            installPartitionLookupRoutes(state.partitionLookup(), selector)
        }
        block(state)
    }

    private fun appendBody(
        table: String = "events",
        expectedUuid: UUID? = allowedUuid,
        path: String = "$dataPath/data/ns/events/part-1.parquet",
        idempotencyKey: UUID? = null,
        withDelete: Boolean = false,
        unknownStatField: Boolean = false,
    ): String {
        val expField = if (expectedUuid != null) ""","expected_table_uuid":"$expectedUuid"""" else ""
        val keyField = if (idempotencyKey != null) ""","idempotency_key":"$idempotencyKey"""" else ""
        val stats =
            if (unknownStatField) {
                ""","column_stats":[{"field_id":999,"value_count":1,"null_count":0}]"""
            } else {
                ""
            }
        val deletes =
            if (withDelete) {
                """[{"namespace":"ns","table":"$table","files":[""" +
                    """{"path":"$dataPath/data/ns/$table/dv.puffin",""" +
                    """"file_size_bytes":10,"delete_count":1,"data_file_id":1}]}]"""
            } else {
                "[]"
            }
        return """
            {
                "appends": [
                    {
                        "namespace": "ns",
                        "table": "$table"$expField,
                        "files": [{"path": "$path", "file_size_bytes": 100, "record_count": 5$stats}]
                    }
                ],
                "deletes": $deletes$keyField
            }
            """.trimIndent()
    }

    @Test
    fun `enforce mode allows listed table reads and appends and refuses every forbidden operation`() =
        withServer(AuthMode.ENFORCE) { state ->
            val token = appendToken(allowedUuid, recreatedUuid)

            // Catalogs filtered to granted catalog.
            val catalogs =
                client.get("/v1/catalogs") { header(HttpHeaders.Authorization, "Bearer $token") }
            assertThat(catalogs.status).isEqualTo(HttpStatusCode.OK)
            assertThat(catalogs.bodyAsText()).contains("\"lake\"").doesNotContain("\"other\"")
            assertThat(
                client.get("/v1/catalogs/lake") { header(HttpHeaders.Authorization, "Bearer $token") }.status,
            ).isEqualTo(HttpStatusCode.OK)

            // Allowed table reads succeed.
            for (path in listOf(
                "/v1/catalogs/lake/namespaces/ns/tables/events",
                "/v1/catalogs/lake/namespaces/ns/tables/events/scan",
                "/v1/catalogs/lake/namespaces/ns/tables/events/files",
                "/v1/catalogs/lake/namespaces/ns/tables/events/partitions",
                "/v1/catalogs/lake/namespaces/ns/tables/events/changes?from_snapshot=0",
            )) {
                val res = client.get(path) { header(HttpHeaders.Authorization, "Bearer $token") }
                assertThat(res.status).describedAs(path).isEqualTo(HttpStatusCode.OK)
            }
            val lookupOk =
                client.post("/v1/catalogs/lake/namespaces/ns/tables/events/partitions/lookup?spec_id=1") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody("""["2026-01-01"]""")
                }
            assertThat(lookupOk.status).isEqualTo(HttpStatusCode.OK)

            // Unlisted table, fold-equal sibling, and pinned older incarnation all return 404.
            for (path in listOf(
                "/v1/catalogs/lake/namespaces/ns/tables/other",
                "/v1/catalogs/lake/namespaces/ns/tables/other/scan",
                "/v1/catalogs/lake/namespaces/ns/tables/other/files",
                "/v1/catalogs/lake/namespaces/ns/tables/other/partitions",
                "/v1/catalogs/lake/namespaces/ns/tables/other/changes?from_snapshot=0",
                "/v1/catalogs/lake/namespaces/ns/tables/Events",
                "/v1/catalogs/lake/namespaces/ns/tables/Events/scan",
                "/v1/catalogs/lake/namespaces/ns/tables/events?snapshot=1",
                "/v1/catalogs/lake/namespaces/ns/tables/events/scan?snapshot=1",
            )) {
                val res = client.get(path) { header(HttpHeaders.Authorization, "Bearer $token") }
                assertThat(res.status).describedAs(path).isEqualTo(HttpStatusCode.NotFound)
                assertThat(res.bodyAsText()).describedAs(path).doesNotContain("EVENTS")
            }
            val lookupOther =
                client.post("/v1/catalogs/lake/namespaces/ns/tables/other/partitions/lookup?spec_id=1") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody("""["2026-01-01"]""")
                }
            assertThat(lookupOther.status).isEqualTo(HttpStatusCode.NotFound)
            // Table totals are never computed for ungranted or non-current tables,
            // and unpinned table reads stay unpinned (snapshot=null) for fast sampled totals.
            assertThat(state.totalsRequestedFor).containsOnly("events" to null)
            // Unpinned downstream reads (scan, files, changes) pin the preflight getTable
            // and downstream read to the exact same head snapshot (2L).
            assertThat(state.preflightSnapshots).isNotEmpty()
            assertThat(state.preflightSnapshots.map { it.second }).allMatch { it != null }
            assertThat(state.downstreamSnapshots).isNotEmpty()
            assertThat(state.downstreamSnapshots).containsOnly("events" to 2L)

            // Drop, truncate, alter, and listings are refused with 403.
            assertThat(
                client.delete("/v1/catalogs/lake/namespaces/ns/tables/events") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(
                client.post("/v1/catalogs/lake/namespaces/ns/tables/events/truncate") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(
                client.post("/v1/catalogs/lake/namespaces/ns/tables/events/alter") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(
                client.get("/v1/catalogs/lake/namespaces") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)

            // Commit with deletes -> 403.
            val deletesRes =
                client.post("/v1/catalogs/lake/commit") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(appendBody(withDelete = true))
                }
            assertThat(deletesRes.status).isEqualTo(HttpStatusCode.Forbidden)

            // Commit without expected_table_uuid or with unlisted UUID -> 404.
            for (body in listOf(appendBody(expectedUuid = null), appendBody(expectedUuid = otherUuid))) {
                val res =
                    client.post("/v1/catalogs/lake/commit") {
                        header(HttpHeaders.Authorization, "Bearer $token")
                        contentType(ContentType.Application.Json)
                        setBody(body)
                    }
                assertThat(res.status).isEqualTo(HttpStatusCode.NotFound)
            }

            // Commit against recreated table -> 409 table_recreated.
            val recreatedRes =
                client.post("/v1/catalogs/lake/commit") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(
                        appendBody(
                            table = "recreated",
                            expectedUuid = recreatedUuid,
                            path = "$dataPath/data/ns/recreated/p1.parquet",
                        ),
                    )
                }
            assertThat(recreatedRes.status).isEqualTo(HttpStatusCode.Conflict)
            assertThat(recreatedRes.bodyAsText()).contains("table_recreated")

            // Unowned path outside table prefix -> 422.
            val unownedRes =
                client.post("/v1/catalogs/lake/commit") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(appendBody(path = "$dataPath/data/ns/other/stolen.parquet"))
                }
            assertThat(unownedRes.status).isEqualTo(HttpStatusCode.UnprocessableEntity)

            // Prepared append succeeds and lost-response retry replays 200.
            val opKey = UUID.randomUUID()
            val preparedBody =
                appendBody(path = "$dataPath/data/ns/events/prepared-1.parquet", idempotencyKey = opKey)
            val first =
                client.post("/v1/catalogs/lake/commit/prepared") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(preparedBody)
                }
            assertThat(first.status).isEqualTo(HttpStatusCode.OK)
            val retry =
                client.post("/v1/catalogs/lake/commit/prepared") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(preparedBody)
                }
            assertThat(retry.status).isEqualTo(HttpStatusCode.OK)
            assertThat(retry.bodyAsText()).isEqualTo(first.bodyAsText())

            // Re-registering an already-recorded path with a new commit -> 422.
            val duplicatePathRes =
                client.post("/v1/catalogs/lake/commit") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(appendBody(path = "$dataPath/data/ns/events/prepared-1.parquet"))
                }
            assertThat(duplicatePathRes.status).isEqualTo(HttpStatusCode.UnprocessableEntity)

            // Schema drift: unknown field id in stats -> 422.
            val driftRes =
                client.post("/v1/catalogs/lake/commit") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(appendBody(path = "$dataPath/data/ns/events/drift.parquet", unknownStatField = true))
                }
            assertThat(driftRes.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
        }

    @Test
    fun `warn mode enforces verified append tokens while serving missing or refused tokens anonymously`() =
        withServer(AuthMode.WARN) { _ ->
            val token = appendToken()

            // Verified tab caller is still enforced in warn mode.
            assertThat(
                client.delete("/v1/catalogs/lake/namespaces/ns/tables/events") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(
                client.get("/v1/catalogs/lake/namespaces/ns/tables/other") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                }.status,
            ).isEqualTo(HttpStatusCode.NotFound)
            assertThat(
                client.post("/v1/catalogs/lake/commit") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(appendBody(withDelete = true))
                }.status,
            ).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(
                client.post("/v1/catalogs/lake/commit") {
                    header(HttpHeaders.Authorization, "Bearer $token")
                    contentType(ContentType.Application.Json)
                    setBody(appendBody(path = "$dataPath/data/ns/other/unowned.parquet"))
                }.status,
            ).isEqualTo(HttpStatusCode.UnprocessableEntity)

            // Missing or refused token is served anonymously in warn mode (pinning the documented gap).
            assertThat(
                client.delete("/v1/catalogs/lake/namespaces/ns/tables/events").status,
            ).isEqualTo(HttpStatusCode.OK)
            assertThat(
                client.delete("/v1/catalogs/lake/namespaces/ns/tables/events") {
                    header(HttpHeaders.Authorization, "Bearer ${invalidToken()}")
                }.status,
            ).isEqualTo(HttpStatusCode.OK)
        }
}
