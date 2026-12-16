package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.App
import com.posthog.hoglake.Config
import com.posthog.hoglake.auth.AuthMode
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.JwksSigningKeys
import com.posthog.hoglake.auth.JwtVerifier
import com.posthog.hoglake.auth.ReadSessionProfile
import com.posthog.hoglake.auth.ReadSessionProfile.Companion.LOCAL_ONLY_PREFIX
import com.posthog.hoglake.auth.StaticSigningKeys
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.model.HoglakeException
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
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.security.interfaces.ECPublicKey
import java.time.Instant
import java.util.UUID

/**
 * End-to-end integration tests of Hoglake's auth enforcement against a live
 * Hoglite engine running in dumb-DB mode (`-auth-mode token` and `-auth-mode off`).
 *
 * Hoglake owns all caller JWT verification, scope checks, containment checks,
 * and `/v1/local-only/...` execution; Hoglite receives only generic tenant and
 * SQL calls authenticated with its static database token (or no token in `off`
 * mode behind network isolation).
 */
@Tag("integration")
class HogliteJwtIntegrationTest {
    @TempDir
    lateinit var dir: Path

    private val json = jacksonObjectMapper()

    @Test
    fun `hoglake enforces caller JWTs and local-only CRUD over live hoglited in static token mode`() {
        val pair = TestTokens.keyPair()
        val backendId = "7c9e2a14-3f51-4b8d-9e60-2d5a1f8c44aa"
        val dbSecret = "live-test-static-db-token"
        val tokenFile = dir.resolve("hoglite.token")
        Files.writeString(tokenFile, "$dbSecret\n")
        val jwksFile = dir.resolve("jwks.json")
        Files.writeString(jwksFile, TestTokens.jwks(pair))

        HogliteConformanceEngine(
            listOf("-auth-mode", "token", "-auth-token", dbSecret),
        ).use { engine ->
            val backends = dir.resolve("backends.json")
            Files.writeString(
                backends,
                """{"backends":[{"id":"$backendId","kind":"hoglite","url":"${engine.url()}",""" +
                    """"auth":"token","bearer_token_file":"$tokenFile"}]}""",
            )
            val cfg =
                Config(
                    defaultBackend = "none",
                    backendsFile = backends.toString(),
                    authMode = "enforce",
                    authJwksFile = jwksFile.toString(),
                    authPredicateFields = "team_id",
                    authSessionProfile = "on",
                    readSessionProfile = "example.aws-session",
                    readSessionRemoteTargets = "remote:events,remote:imports",
                    hogliteDataPathTemplate = "s3://example-customer/{catalog}",
                    jdbcUrl = "jdbc:no-driver:must-not-open",
                    dbUser = "",
                    dbPassword = "",
                )
            val auth =
                AuthService(
                    AuthMode.ENFORCE,
                    JwtVerifier(
                        TestTokens.ISSUER,
                        "hoglake",
                        JwksSigningKeys.fromFile(jwksFile),
                        predicateFields = setOf("team_id"),
                        backends = cfg.backendKinds,
                        sessionProfile = true,
                        readOnlyOperatorAudience = TestTokens.CONSOLE_AUDIENCE,
                        readWriteOperatorAudience = TestTokens.CONSOLE_RW_AUDIENCE,
                    ),
                )
            val now = Instant.now().epochSecond

            fun token(
                kind: String,
                scope: String,
                tenant: String = "opaque_1",
                catalog: String = "lake",
            ): String =
                TestTokens.mint(
                    pair,
                    """{"iss":"${TestTokens.ISSUER}","aud":["hoglake"],"sub":"test-client",""" +
                        """"jti":"test-$kind-$scope","ten":"$kind","org":"org-1",""" +
                        """"cat":{"$catalog":["$scope"]},"iat":$now,"nbf":$now,"exp":${now + 900},""" +
                        """"rtg":{"b":"hoglite","be":"$backendId","t":"$tenant"}}""",
                )

            fun readSessionToken(
                tenant: String,
                catalog: String = "lake",
                writable: Boolean = true,
                teamId: String = "42",
            ): String {
                val actions = if (writable) ReadSessionProfile.WRITE_ACTIONS else ReadSessionProfile.READ_ACTIONS
                val catScopes = if (writable) listOf("read", "write") else listOf("read")
                val teamScope = if (writable) "write" else "read"
                var hash = 0x811c9dc5u
                for (ch in tenant) hash = (hash xor ch.code.toUInt()) * 0x01000193u
                val shard = (hash and 0xffu).toString(16).padStart(2, '0')
                val primaryGrant =
                    if (writable) {
                        mapOf(
                            "catalog" to catalog,
                            "target" to catalog,
                            "bucket" to "example-customer",
                            "prefix" to "$catalog/",
                            "region" to "us-east-1",
                            "actions" to actions,
                        )
                    } else {
                        mapOf(
                            "catalog" to catalog,
                            "target" to catalog,
                            "bucket" to "example-customer",
                            "object_key" to "$catalog/tables/data.parquet",
                            "region" to "us-east-1",
                            "actions" to actions,
                        )
                    }
                val claims =
                    mapOf(
                        "iss" to TestTokens.ISSUER,
                        "aud" to listOf("trino-session", "hoglake-session", "hoglite-session"),
                        "sub" to "example.alice",
                        "usr" to "example.alice",
                        "jti" to "rs-$tenant-$writable-$teamId",
                        "profile" to "example.aws-session",
                        "version" to 1,
                        "purpose" to "user-session",
                        "ten" to "scoped",
                        "org" to "example-org",
                        "primary_catalog" to catalog,
                        "sid" to "session-1",
                        "generation" to 1,
                        "session_deadline" to now + 900,
                        "iat" to now,
                        "nbf" to now,
                        "exp" to now + 600,
                        "cat" to mapOf(catalog to catScopes),
                        "prd" to mapOf("team_id" to mapOf(teamId to teamScope)),
                        "rtg" to mapOf("b" to "hoglite", "be" to backendId, "t" to tenant),
                        "remote_schemas" to mapOf("team" to listOf("read")),
                        "aws" to
                            mapOf(
                                "access_key_id" to "k",
                                "secret_access_key" to "s",
                                "session_token" to "t",
                                "region" to "us-east-1",
                                "expires_at" to now + 600,
                            ),
                        "grants" to
                            listOf(
                                primaryGrant,
                                mapOf(
                                    "catalog" to catalog,
                                    "target" to backendId,
                                    "bucket" to "example-owner",
                                    "object_key" to "root/$shard/t/$tenant/manifest",
                                    "region" to "us-east-1",
                                    "actions" to listOf("s3:GetObject"),
                                ),
                                mapOf(
                                    "catalog" to catalog,
                                    "target" to "remote:events",
                                    "bucket" to "example-remote",
                                    "prefix" to "events/team_id=42/",
                                    "region" to "us-east-1",
                                    "actions" to listOf("s3:GetObject"),
                                ),
                                mapOf(
                                    "catalog" to catalog,
                                    "target" to "remote:imports",
                                    "bucket" to "example-remote",
                                    "prefix" to "imports/team_id=42/",
                                    "region" to "us-east-1",
                                    "actions" to listOf("s3:GetObject"),
                                ),
                            ),
                    )
                val header = json.createObjectNode().put("alg", "ES256").put("kid", TestTokens.KID).put("typ", "JWT")
                val payload = json.valueToTree<ObjectNode>(claims)
                return TestTokens.mint(pair, payload.toString())
            }

            val operator = token("operator", "admin")
            val reader = token("tenant", "read")
            val writer = token("tenant", "write")

            // Direct HTTP request to hoglited with a caller JWT is refused 401 (only static DB token is accepted).
            val http = HttpClient.newHttpClient()
            val direct =
                http.send(
                    HttpRequest.newBuilder(URI.create("${engine.url()}/v1/t/opaque_1/query"))
                        .header("Authorization", "Bearer $operator")
                        .POST(HttpRequest.BodyPublishers.ofString("""{"sql":"SELECT 1"}"""))
                        .build(),
                    HttpResponse.BodyHandlers.ofString(),
                )
            assertThat(direct.statusCode()).isEqualTo(401)

            testApplication {
                App.build(cfg).use { app ->
                    application { app.module(this, auth) }

                    // 1. Operator creates catalog; tenant writer writes; tenant reader reads but cannot write.
                    val created =
                        client.post("/v1/catalogs") {
                            header(HttpHeaders.Authorization, "Bearer $operator")
                            contentType(ContentType.Application.Json)
                            setBody("""{"name":"lake","data_path":"s3://example-customer/lake"}""")
                        }
                    assertThat(created.status).isEqualTo(HttpStatusCode.Created)

                    val nsCreated =
                        client.post("/v1/catalogs/lake/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $writer")
                            contentType(ContentType.Application.Json)
                            setBody("""{"name":"analytics"}""")
                        }
                    assertThat(nsCreated.status).isEqualTo(HttpStatusCode.Created)

                    val readerWrite =
                        client.post("/v1/catalogs/lake/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $reader")
                            contentType(ContentType.Application.Json)
                            setBody("""{"name":"denied"}""")
                        }
                    assertThat(readerWrite.status).isEqualTo(HttpStatusCode.Forbidden)

                    val readerGet =
                        client.get("/v1/catalogs/lake/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $reader")
                        }
                    assertThat(readerGet.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(readerGet.bodyAsText()).contains("analytics")

                    // 2. Full /v1/local-only CRUD lifecycle over generic SQL on live hoglited!
                    val rwSession = readSessionToken("opaque_1", writable = true)
                    val roSession = readSessionToken("opaque_1", writable = false)
                    val base = "$LOCAL_ONLY_PREFIX/catalogs/lake"

                    val localNsCreate =
                        client.post("$base/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody("""{"name":"team_work"}""")
                        }
                    assertThat(localNsCreate.status).isEqualTo(HttpStatusCode.Created)
                    val nsId = json.readTree(localNsCreate.bodyAsText())["namespace_id"].asLong()

                    // The same team can create a second distinct local schema (multi-containment index).
                    val secondNsCreate =
                        client.post("$base/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody("""{"name":"team_work_2"}""")
                        }
                    assertThat(secondNsCreate.status).isEqualTo(HttpStatusCode.Created)
                    val secondNsId = json.readTree(secondNsCreate.bodyAsText())["namespace_id"].asLong()
                    assertThat(
                        client.post("$base/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody("""{"name":"team_work"}""")
                        }.status,
                    ).isEqualTo(HttpStatusCode.Conflict)
                    assertThat(
                        client.delete("$base/namespaces/team_work_2?namespace_id=$secondNsId") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)

                    // Another team in the same catalog cannot see team 42's newly created schema.
                    val otherTeamSession = readSessionToken("opaque_1", writable = true, teamId = "99")
                    assertThat(
                        client.get("$base/namespaces/team_work/tables") {
                            header(HttpHeaders.Authorization, "Bearer $otherTeamSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.NotFound)

                    // Non-writable session cannot create table.
                    assertThat(
                        client.post("$base/namespaces/team_work/tables") {
                            header(HttpHeaders.Authorization, "Bearer $roSession")
                            setBody("""{"name":"t1","columns":[{"name":"id","type":"long"}]}""")
                        }.status,
                    ).isEqualTo(HttpStatusCode.Forbidden)

                    // Failed CTAS (bad duplicate file) is atomic and leaves no empty table behind.
                    val failedCtas =
                        client.post("$base/namespaces/team_work/tables") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                """{"name":"t1","columns":[{"name":"id","type":"int"}],""" +
                                    """"add_files":[""" +
                                    """{"path":"s3://example-customer/lake/data/team_work/dup.parquet",""" +
                                    """"record_count":1,"file_size_bytes":100},""" +
                                    """{"path":"s3://example-customer/lake/data/team_work/dup.parquet",""" +
                                    """"record_count":1,"file_size_bytes":100}]}""",
                            )
                        }
                    assertThat(failedCtas.status).isEqualTo(HttpStatusCode.BadRequest)

                    // Off-namespace CTAS file is refused by namespace containment (403).
                    val offNamespaceCtas =
                        client.post("$base/namespaces/team_work/tables") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                """{"name":"t1","columns":[{"name":"id","type":"int"}],""" +
                                    """"add_files":[{"path":"s3://example-customer/lake/data/outside.parquet",""" +
                                    """"record_count":1,"file_size_bytes":100}]}""",
                            )
                        }
                    assertThat(offNamespaceCtas.status).isEqualTo(HttpStatusCode.Forbidden)

                    // Create table with CTAS add_files -> failed replace leaves original intact -> scan -> alter.
                    val tblResp =
                        client.post("$base/namespaces/team_work/tables") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                """{"name":"t1","columns":[{"name":"id","type":"int"}],""" +
                                    """"add_files":[{"path":"s3://example-customer/lake/data/team_work/f1.parquet",""" +
                                    """"record_count":3,"file_size_bytes":256}]}""",
                            )
                        }
                    assertThat(tblResp.status).isEqualTo(HttpStatusCode.Created)
                    val tblNode = json.readTree(tblResp.bodyAsText())
                    val tblUuid = tblNode["table_uuid"].asText()
                    val tblSnap = tblNode["read_snapshot_id"].asLong()

                    // Failed replacement (duplicate column name) leaves the original table intact.
                    val failedReplace =
                        client.post("$base/namespaces/team_work/tables") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                """{"name":"t1","replace":true,"expected_table_uuid":"$tblUuid",""" +
                                    """"columns":[{"name":"id","type":"int"},{"name":"id","type":"string"}]}""",
                            )
                        }
                    assertThat(failedReplace.status).isEqualTo(HttpStatusCode.BadRequest)
                    val stillOriginal =
                        client.get("$base/namespaces/team_work/tables/t1") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }
                    assertThat(stillOriginal.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(json.readTree(stillOriginal.bodyAsText())["table_uuid"].asText()).isEqualTo(tblUuid)

                    val scanResp =
                        client.get("$base/namespaces/team_work/tables/t1/scan?snapshot=$tblSnap&table_uuid=$tblUuid") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }
                    assertThat(scanResp.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(json.readTree(scanResp.bodyAsText())).hasSize(1)

                    // Local-only /commit appends a second file under namespace containment and advances snapshot.
                    val commitResp =
                        client.post("$base/namespaces/team_work/tables/t1/commit") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                """{"table_uuid":"$tblUuid","base_snapshot_id":$tblSnap,""" +
                                    """"add_files":[{"path":"s3://example-customer/lake/data/team_work/f2.parquet",""" +
                                    """"record_count":4,"file_size_bytes":512}]}""",
                            )
                        }
                    assertThat(commitResp.status).isEqualTo(HttpStatusCode.OK)
                    val committedSnap = json.readTree(commitResp.bodyAsText())["snapshot_id"].asLong()
                    assertThat(committedSnap).isGreaterThan(tblSnap)
                    val scanAfterCommit =
                        client.get(
                            "$base/namespaces/team_work/tables/t1/scan?snapshot=$committedSnap&table_uuid=$tblUuid",
                        ) {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }
                    assertThat(scanAfterCommit.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(json.readTree(scanAfterCommit.bodyAsText())).hasSize(2)

                    val alterResp =
                        client.post("$base/namespaces/team_work/tables/t1/alter") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                """{"table_uuid":"$tblUuid","op":"add_column",""" +
                                    """"column":{"name":"label","type":"string","nullable":true}}""",
                            )
                        }
                    assertThat(alterResp.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(json.readTree(alterResp.bodyAsText())["columns"].map { it["name"].asText() })
                        .containsExactly("id", "label")

                    // Views CRUD (including fenced list and get).
                    val viewResp =
                        client.post("$base/namespaces/team_work/views") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody("""{"name":"v1","dialect":"trino","sql":"SELECT 1"}""")
                        }
                    assertThat(viewResp.status).isEqualTo(HttpStatusCode.Created)
                    val viewUuid = json.readTree(viewResp.bodyAsText())["view_uuid"].asText()
                    assertThat(
                        client.get("$base/namespaces/team_work/views") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)
                    assertThat(
                        client.get("$base/namespaces/team_work/views/v1") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)
                    assertThat(
                        client.get("$base/namespaces/team_work/views/v1") {
                            header(HttpHeaders.Authorization, "Bearer $otherTeamSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.NotFound)
                    assertThat(
                        client.delete("$base/namespaces/team_work/views/v1?view_uuid=$viewUuid") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)

                    // A view right below the 256 KiB cap (261,900 B ASCII SQL) must round-trip through
                    // create, GET, and list without being falsely rejected or skipped by SQL prefiltering.
                    val nearLimitSql = "SELECT '" + "a".repeat(261_890) + "'"
                    val nearCreate =
                        client.post("$base/namespaces/team_work/views") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                json.writeValueAsString(
                                    mapOf("name" to "v_near", "dialect" to "trino", "sql" to nearLimitSql),
                                ),
                            )
                        }
                    assertThat(nearCreate.status).isEqualTo(HttpStatusCode.Created)
                    val nearUuid = json.readTree(nearCreate.bodyAsText())["view_uuid"].asText()
                    val nearGet =
                        client.get("$base/namespaces/team_work/views/v_near") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }
                    assertThat(nearGet.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(json.readTree(nearGet.bodyAsText())["sql"].asText()).isEqualTo(nearLimitSql)
                    val nearList =
                        client.get("$base/namespaces/team_work/views") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }
                    assertThat(nearList.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(json.readTree(nearList.bodyAsText())["views"].map { it["name"].asText() })
                        .containsExactly("v_near")
                    val nearRename =
                        client.post("$base/namespaces/team_work/views/v_near/rename") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody("""{"new_name":"v_new"}""")
                        }
                    assertThat(nearRename.status).isEqualTo(HttpStatusCode.OK)
                    val renamedNearUuid = json.readTree(nearRename.bodyAsText())["view_uuid"].asText()
                    val nearReplace =
                        client.post("$base/namespaces/team_work/views") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody(
                                """{"name":"v_new","dialect":"trino","sql":"SELECT 42",""" +
                                    """"replace":true,"expected_view_uuid":"$renamedNearUuid",""" +
                                    """"expected_dialect":"trino"}""",
                            )
                        }
                    assertThat(nearReplace.status).isEqualTo(HttpStatusCode.Created)
                    val replacedNearUuid = json.readTree(nearReplace.bodyAsText())["view_uuid"].asText()
                    assertThat(
                        client.delete("$base/namespaces/team_work/views/v_new?view_uuid=$replacedNearUuid") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)

                    assertThat(
                        client.post("$base/namespaces/team_work/tables/t1/truncate") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody("""{"table_uuid":"$tblUuid"}""")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)

                    assertThat(
                        client.delete("$base/namespaces/team_work/tables/t1?table_uuid=$tblUuid") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)

                    assertThat(
                        client.delete("$base/namespaces/team_work?namespace_id=$nsId") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                        }.status,
                    ).isEqualTo(HttpStatusCode.OK)

                    // Contained namespace creation refuses a prefix already occupied by another table's file (409).
                    val occupantTbl =
                        client.post("/v1/catalogs/lake/namespaces/analytics/tables") {
                            header(HttpHeaders.Authorization, "Bearer $writer")
                            contentType(ContentType.Application.Json)
                            setBody("""{"name":"occupant","columns":[{"name":"id","type":"long"}]}""")
                        }
                    assertThat(occupantTbl.status).isEqualTo(HttpStatusCode.Created)
                    val occupantCommit =
                        client.post("/v1/catalogs/lake/commit") {
                            header(HttpHeaders.Authorization, "Bearer $writer")
                            contentType(ContentType.Application.Json)
                            setBody(
                                """{"appends":[{"namespace":"analytics","table":"occupant",""" +
                                    """"files":[{"path":"s3://example-customer/lake/data/occupied_ns/f.parquet",""" +
                                    """"record_count":1,"file_size_bytes":64}]}]}""",
                            )
                        }
                    assertThat(occupantCommit.status).isEqualTo(HttpStatusCode.OK)
                    assertThat(
                        client.post("$base/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $rwSession")
                            setBody("""{"name":"occupied_ns"}""")
                        }.status,
                    ).isEqualTo(HttpStatusCode.Conflict)

                    // 3. Incarnation isolation: a token pointing at another tenant ID (e.g. a dropped incarnation) gets 404.
                    val staleIncarnation = readSessionToken("opaque_999", writable = false)
                    assertThat(
                        client.get("$base/namespaces/analytics") {
                            header(HttpHeaders.Authorization, "Bearer $staleIncarnation")
                        }.status,
                    ).isEqualTo(HttpStatusCode.NotFound)
                }
            }
        }
    }

    @Test
    fun `wrong static DB token is refused without leaking credentials`() {
        val pair = TestTokens.keyPair()
        val backendId = "7c9e2a14-3f51-4b8d-9e60-2d5a1f8c44aa"
        val tokenFile = dir.resolve("wrong.token")
        Files.writeString(tokenFile, "wrong-db-secret")

        HogliteConformanceEngine(
            listOf("-auth-mode", "token", "-auth-token", "correct-db-secret"),
        ).use { engine ->
            val backends = dir.resolve("backends-wrong.json")
            Files.writeString(
                backends,
                """{"backends":[{"id":"$backendId","kind":"hoglite","url":"${engine.url()}",""" +
                    """"auth":"token","bearer_token_file":"$tokenFile"}]}""",
            )
            val cfg =
                Config(
                    defaultBackend = "none",
                    backendsFile = backends.toString(),
                    authMode = "enforce",
                    hogliteDataPathTemplate = "s3://example-customer/{catalog}",
                    jdbcUrl = "jdbc:no-driver:must-not-open",
                    dbUser = "",
                    dbPassword = "",
                )
            val auth =
                AuthService(
                    AuthMode.ENFORCE,
                    JwtVerifier(
                        TestTokens.ISSUER,
                        "hoglake",
                        StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                        backends = cfg.backendKinds,
                    ),
                )
            val now = Instant.now().epochSecond
            val op =
                TestTokens.mint(
                    pair,
                    """{"iss":"${TestTokens.ISSUER}","aud":["hoglake"],"sub":"test-client",""" +
                        """"jti":"jti-wrong","ten":"operator","org":"org-1",""" +
                        """"cat":{"lake":["admin"]},"iat":$now,"nbf":$now,"exp":${now + 900},""" +
                        """"rtg":{"b":"hoglite","be":"$backendId","t":"opaque_1"}}""",
                )
            testApplication {
                App.build(cfg).use { app ->
                    application { app.module(this, auth) }
                    val resp =
                        client.post("/v1/catalogs") {
                            header(HttpHeaders.Authorization, "Bearer $op")
                            contentType(ContentType.Application.Json)
                            setBody("""{"name":"lake","data_path":"s3://example-customer/lake"}""")
                        }
                    assertThat(resp.status).isEqualTo(HttpStatusCode.ServiceUnavailable)
                    assertThat(resp.bodyAsText()).doesNotContain("wrong-db-secret").doesNotContain("correct-db-secret")
                }
            }
        }
    }

    @Test
    fun `warn mode enforces read-only tenant scope on static hoglite and fences view list and paged scan`() {
        val pair = TestTokens.keyPair()
        val backendId = "7c9e2a14-3f51-4b8d-9e60-2d5a1f8c44aa"
        val dbSecret = "warn-mode-static-db-token"
        val tokenFile = dir.resolve("warn-hoglite.token")
        Files.writeString(tokenFile, "$dbSecret\n")
        val jwksFile = dir.resolve("warn-jwks.json")
        Files.writeString(jwksFile, TestTokens.jwks(pair))

        HogliteConformanceEngine(
            listOf("-auth-mode", "token", "-auth-token", dbSecret),
        ).use { engine ->
            val backends = dir.resolve("backends-warn.json")
            Files.writeString(
                backends,
                """{"backends":[{"id":"$backendId","kind":"hoglite","url":"${engine.url()}",""" +
                    """"auth":"token","bearer_token_file":"$tokenFile"}]}""",
            )
            val cfg =
                Config(
                    defaultBackend = "none",
                    backendsFile = backends.toString(),
                    authMode = "warn",
                    authJwksFile = jwksFile.toString(),
                    authPredicateFields = "team_id",
                    hogliteDataPathTemplate = "s3://example-customer/{catalog}",
                    jdbcUrl = "jdbc:no-driver:must-not-open",
                    dbUser = "",
                    dbPassword = "",
                )
            val auth =
                AuthService(
                    AuthMode.WARN,
                    JwtVerifier(
                        TestTokens.ISSUER,
                        "hoglake",
                        JwksSigningKeys.fromFile(jwksFile),
                        predicateFields = setOf("team_id"),
                        backends = cfg.backendKinds,
                    ),
                )
            val now = Instant.now().epochSecond
            val opTok =
                TestTokens.mint(
                    pair,
                    """{"iss":"${TestTokens.ISSUER}","aud":["hoglake"],"sub":"op",""" +
                        """"jti":"warn-op","ten":"operator","org":"org-1",""" +
                        """"cat":{"lake":["admin"]},"iat":$now,"nbf":$now,"exp":${now + 900},""" +
                        """"rtg":{"b":"hoglite","be":"$backendId","t":"opaque_warn"}}""",
                )
            val roTenantTok =
                TestTokens.mint(
                    pair,
                    """{"iss":"${TestTokens.ISSUER}","aud":["hoglake"],"sub":"ro-tenant",""" +
                        """"jti":"warn-ro","ten":"tenant","org":"org-1",""" +
                        """"cat":{"lake":["read"]},"iat":$now,"nbf":$now,"exp":${now + 900},""" +
                        """"rtg":{"b":"hoglite","be":"$backendId","t":"opaque_warn"}}""",
                )

            testApplication {
                App.build(cfg).use { app ->
                    application { app.module(this, auth) }
                    // Bootstrap catalog and a team-contained namespace with operator token.
                    val createCat =
                        client.post("/v1/catalogs") {
                            header(HttpHeaders.Authorization, "Bearer $opTok")
                            contentType(ContentType.Application.Json)
                            setBody("""{"name":"lake","data_path":"s3://example-customer/lake"}""")
                        }
                    assertThat(createCat.status).isEqualTo(HttpStatusCode.Created)
                    val createNs =
                        client.post("/v1/catalogs/lake/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $opTok")
                            contentType(ContentType.Application.Json)
                            setBody(
                                """{"name":"team_42","containment":{"field":"team_id","value":42}}""",
                            )
                        }
                    assertThat(createNs.status).isEqualTo(HttpStatusCode.Created)

                    // Under warn mode, a read-only tenant JWT attempting a write MUST still be refused (403)
                    // before static DB credentials touch hoglited!
                    val roWrite =
                        client.post("/v1/catalogs/lake/namespaces") {
                            header(HttpHeaders.Authorization, "Bearer $roTenantTok")
                            contentType(ContentType.Application.Json)
                            setBody("""{"name":"unauthorized_ns"}""")
                        }
                    assertThat(roWrite.status).isEqualTo(HttpStatusCode.Forbidden)
                    // Verify the namespace was NOT created in hoglited.
                    val checkMissing =
                        client.get("/v1/catalogs/lake/namespaces/unauthorized_ns") {
                            header(HttpHeaders.Authorization, "Bearer $opTok")
                        }
                    assertThat(checkMissing.status).isEqualTo(HttpStatusCode.NotFound)

                    // Direct fence check against live MetadataDbCatalogStore / MetadataDbViewBackend:
                    // after clearing and reassigning team_42 to team 99, a stale team 42 fence is refused (404/403).
                    val db =
                        com.posthog.hoglake.db.HogliteMetadataDb(
                            HogliteClient.fromConfig(
                                HogliteBackend(
                                    id = UUID.fromString(backendId),
                                    url = engine.url(),
                                    authMode = "token",
                                    bearerToken = dbSecret,
                                ),
                            ),
                            { "opaque_warn" },
                        )
                    val store =
                        com.posthog.hoglake.store.MetadataDbCatalogStore(
                            db = db,
                            lifecycle = HogliteCatalogLifecycle(db, dataPathTemplate = cfg.hogliteDataPathTemplate),
                        )
                    val nsBefore = store.getNamespace("lake", "team_42")
                    val staleFence =
                        com.posthog.hoglake.store.NamespaceFence(nsBefore.namespaceId, nsBefore.containment)
                    // Prepare a table creation while team_42 still belongs to team 42.
                    val opId = UUID.randomUUID()
                    store.tableCreationsBackend().prepare(
                        "lake",
                        opId,
                        com.posthog.hoglake.service.TableCreationDefinition(
                            namespace = "team_42",
                            name = "raced_created",
                            columns =
                                listOf(
                                    com.posthog.hoglake.model.ColumnDef(
                                        "id",
                                        com.posthog.hoglake.model.ColType.LONG,
                                    ),
                                ),
                        ),
                        namespaceFence = staleFence,
                    )
                    // Reassign empty namespace team_42 from team 42 -> team 99 and populate a view + table.
                    store.setNamespaceContainment("lake", "team_42", null, "op")
                    store.setNamespaceContainment(
                        "lake",
                        "team_42",
                        com.posthog.hoglake.model.NamespaceContainment("team_id", 99L),
                        "op",
                    )
                    // Publishing the prepared creation under the stale team-42 fence MUST be refused (403)
                    // and leave no table created in team 99's namespace.
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.tableCreationsBackend()
                                .publish("lake", opId, emptyList(), namespaceFence = staleFence)
                        },
                    ).isInstanceOf(HoglakeException.Forbidden::class.java)
                    // An ordinary scoped upload claim under the stale team-42 fence MUST also be refused (403)
                    // when team_42 has been reassigned to team 99, inserting no active upload reservation.
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.uploadsBackend().claim(
                                catalog = "lake",
                                id = UUID.randomUUID(),
                                owner = UUID.randomUUID(),
                                prefix = "s3://example-customer/lake/data/team_42",
                                kind = "data",
                                namespaceFence = staleFence,
                            )
                        },
                    ).isInstanceOf(HoglakeException.Forbidden::class.java)
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.getTable("lake", "team_42", "raced_created")
                        },
                    ).isInstanceOf(HoglakeException.NotFound::class.java)
                    store.viewsBackend().create("lake", "team_42", "secret_v", "SELECT 99", "trino", "op", "init")
                    store.createTable(
                        "lake",
                        "team_42",
                        "secret_t",
                        listOf(com.posthog.hoglake.model.ColumnDef("id", com.posthog.hoglake.model.ColType.LONG)),
                        "op",
                        "init",
                    )
                    // Also verify dropTable fences the resolved stored name in-tx (dropping under an old name
                    // cannot drop a renamed table).
                    val dropped = store.dropTable("lake", "team_42", "secret_t", null, "op", "cleanup")
                    assertThat(dropped.droppedObjectUuid).isNotNull()
                    store.createTable(
                        "lake",
                        "team_42",
                        "secret_t",
                        listOf(com.posthog.hoglake.model.ColumnDef("id", com.posthog.hoglake.model.ColType.LONG)),
                        "op",
                        "recreate",
                    )
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.viewsBackend().list("lake", "team_42", namespaceFence = staleFence)
                        },
                    ).isInstanceOf(HoglakeException.NotFound::class.java)
                    // Fenced view rename (including same-name no-op), replace, and drop under a stale fence
                    // must fail with Forbidden BEFORE disclosing the new team's view SQL, dialect, or existence.
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.viewsBackend().rename(
                                "lake",
                                "team_42",
                                "secret_v",
                                "secret_v",
                                author = "op",
                                message = "same-name rename",
                                namespaceFence = staleFence,
                            )
                        },
                    ).isInstanceOf(HoglakeException.Forbidden::class.java)
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.viewsBackend().create(
                                "lake",
                                "team_42",
                                "secret_v",
                                "SELECT 1",
                                dialect = "trino",
                                author = "op",
                                message = "raced replace",
                                replace = true,
                                expectedDialect = "spark",
                                namespaceFence = staleFence,
                            )
                        },
                    ).isInstanceOf(HoglakeException.Forbidden::class.java)
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.viewsBackend().drop(
                                "lake",
                                "team_42",
                                "secret_v",
                                author = "op",
                                message = "raced drop",
                                expectedViewUuid = UUID.randomUUID(),
                                namespaceFence = staleFence,
                            )
                        },
                    ).isInstanceOf(HoglakeException.Forbidden::class.java)
                    assertThat(
                        org.assertj.core.api.Assertions.catchThrowable {
                            store.planScanPage(
                                "lake",
                                "team_42",
                                "secret_t",
                                null,
                                null,
                                null,
                                false,
                                com.posthog.hoglake.service.ScanPaging(null, null),
                                namespaceFence = staleFence,
                            )
                        },
                    ).isInstanceOf(HoglakeException.NotFound::class.java)

                    // Backend containment filtering on listNamespacesPage skips hidden teams' namespaces in SQL.
                    for (i in 1..5) {
                        store.createNamespace(
                            "lake",
                            "hidden_team_$i",
                            "op",
                            "seed",
                            containment = com.posthog.hoglake.model.NamespaceContainment("team_id", 1000L + i),
                        )
                    }
                    val (filteredNs, filteredMore) =
                        store.listNamespacesPage(
                            "lake",
                            null,
                            10,
                            com.posthog.hoglake.store.NamespaceContainmentFilter(
                                includeUncontained = false,
                                allowedFieldValues = mapOf("team_id" to setOf(99L)),
                            ),
                        )
                    assertThat(filteredNs.map { it.name }).containsExactly("team_42")
                    assertThat(filteredMore).isFalse()

                    // Truncate table fences the resolved stored table name in-tx: if the table is renamed between
                    // lookup and the truncate /tx, truncate fails with NotFound and leaves the renamed table's
                    // live files intact.
                    val truncTbl =
                        store.createTable(
                            "lake",
                            "team_42",
                            "trunc_old",
                            listOf(com.posthog.hoglake.model.ColumnDef("id", com.posthog.hoglake.model.ColType.LONG)),
                            "op",
                            "init",
                        )
                    store.commit(
                        "lake",
                        com.posthog.hoglake.model.CommitRequest(
                            readSnapshot = truncTbl.readSnapshotId,
                            author = "op",
                            message = "add file",
                            appends =
                                listOf(
                                    com.posthog.hoglake.model.TableAppend(
                                        namespace = "team_42",
                                        table = "trunc_old",
                                        files =
                                            listOf(
                                                com.posthog.hoglake.model.FileRegistration(
                                                    path =
                                                        "s3://example-customer/lake/data/team_42/trunc_old/f1.parquet",
                                                    recordCount = 5L,
                                                    fileSizeBytes = 100L,
                                                ),
                                            ),
                                    ),
                                ),
                        ),
                    )
                    val upstream = HttpClient.newHttpClient()
                    val renamedOnTx = java.util.concurrent.atomic.AtomicBoolean(false)
                    val proxyResponses = java.util.concurrent.CopyOnWriteArrayList<String>()
                    val proxy = com.sun.net.httpserver.HttpServer.create(java.net.InetSocketAddress(0), 0)
                    proxy.createContext("/") { ex ->
                        val bodyBytes = ex.requestBody.readAllBytes()
                        if (ex.requestURI.path.endsWith("/tx") &&
                            String(bodyBytes).contains("\"txid\":\"truncate-table-") &&
                            renamedOnTx.compareAndSet(false, true)
                        ) {
                            store.altersBackend().alterTable(
                                "lake",
                                "team_42",
                                "trunc_old",
                                listOf(com.posthog.hoglake.model.AlterOp.RenameTable("trunc_new")),
                                author = "op",
                                message = "concurrent rename",
                            )
                        }
                        val req =
                            HttpRequest.newBuilder(URI.create(engine.url() + ex.requestURI.rawPath))
                                .method(
                                    ex.requestMethod,
                                    if (bodyBytes.isEmpty()) {
                                        HttpRequest.BodyPublishers.noBody()
                                    } else {
                                        HttpRequest.BodyPublishers.ofByteArray(bodyBytes)
                                    },
                                )
                                .apply {
                                    ex.requestHeaders.getFirst("Authorization")?.let { header("Authorization", it) }
                                    ex.requestHeaders.getFirst("Content-Type")?.let { header("Content-Type", it) }
                                }
                                .build()
                        val res = upstream.send(req, HttpResponse.BodyHandlers.ofByteArray())
                        proxyResponses += String(res.body())
                        res.headers().firstValue("Content-Type").ifPresent {
                            ex.responseHeaders.add("Content-Type", it)
                        }
                        res.headers().firstValue(HogliteClient.DATA_PATH_HEADER).ifPresent {
                            ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, it)
                        }
                        ex.sendResponseHeaders(res.statusCode(), res.body().size.toLong())
                        ex.responseBody.use { it.write(res.body()) }
                    }
                    proxy.start()
                    try {
                        val proxyDb =
                            com.posthog.hoglake.db.HogliteMetadataDb(
                                HogliteClient.fromConfig(
                                    HogliteBackend(
                                        id = UUID.fromString(backendId),
                                        url = "http://127.0.0.1:${proxy.address.port}",
                                        authMode = "token",
                                        bearerToken = dbSecret,
                                    ),
                                ),
                                { "opaque_warn" },
                            )
                        val proxyStore =
                            com.posthog.hoglake.store.MetadataDbCatalogStore(
                                db = proxyDb,
                                lifecycle = HogliteCatalogLifecycle(proxyDb),
                            )
                        val racedTruncate =
                            org.assertj.core.api.Assertions.catchThrowable {
                                proxyStore.truncateTable(
                                    "lake",
                                    "team_42",
                                    "trunc_old",
                                    truncTbl.tableUuid,
                                    "op",
                                    "raced truncate",
                                )
                            }
                        assertThat(racedTruncate).isInstanceOf(HoglakeException.NotFound::class.java)
                        assertThat(renamedOnTx.get()).isTrue()
                        assertThat(store.listFiles("lake", "team_42", "trunc_new")).hasSize(1)

                        // View replacement must never fetch the old view's sql_text from the backend.
                        val oldSentinel = "OLD_VIEW_SQL_MUST_NOT_BE_READ"
                        val sentinelView =
                            store.viewsBackend().create(
                                "lake",
                                "team_42",
                                "replace_sentinel_v",
                                "SELECT '$oldSentinel'",
                                "trino",
                                "op",
                                "seed sentinel",
                            )
                        val team99Ns = store.getNamespace("lake", "team_42")
                        val team99Fence =
                            com.posthog.hoglake.store.NamespaceFence(team99Ns.namespaceId, team99Ns.containment)
                        proxyResponses.clear()
                        val replaced =
                            proxyStore.viewsBackend().create(
                                catalog = "lake",
                                namespace = "team_42",
                                name = "replace_sentinel_v",
                                sql = "SELECT 123",
                                dialect = "trino",
                                author = "op",
                                message = "replace without reading old sql",
                                replace = true,
                                expectedViewUuid = sentinelView.viewUuid,
                                expectedDialect = "trino",
                                namespaceFence = team99Fence,
                            )
                        assertThat(replaced.sql).isEqualTo("SELECT 123")
                        assertThat(proxyResponses).isNotEmpty()
                        assertThat(proxyResponses.none { it.contains(oldSentinel) }).isTrue()

                        // Fenced rename (including same-name no-op), replace, and drop against a reassigned
                        // namespace must execute in a single SQLite read snapshot AND filter the view SELECT
                        // with the fence predicate so the new team's SQL/metadata never appears in any backend
                        // response (neither leaking SQL nor triggering result-size errors before 403).
                        proxyResponses.clear()
                        assertThat(
                            org.assertj.core.api.Assertions.catchThrowable {
                                proxyStore.viewsBackend().rename(
                                    "lake",
                                    "team_42",
                                    "secret_v",
                                    "secret_v",
                                    author = "op",
                                    message = "stale same-name rename",
                                    namespaceFence = staleFence,
                                )
                            },
                        ).isInstanceOf(HoglakeException.Forbidden::class.java)
                        assertThat(proxyResponses).hasSize(1)
                        assertThat(proxyResponses.none { it.contains("SELECT 99") }).isTrue()

                        proxyResponses.clear()
                        assertThat(
                            org.assertj.core.api.Assertions.catchThrowable {
                                proxyStore.viewsBackend().create(
                                    "lake",
                                    "team_42",
                                    "secret_v",
                                    "SELECT 1",
                                    dialect = "trino",
                                    author = "op",
                                    message = "stale replace",
                                    replace = true,
                                    expectedDialect = "spark",
                                    namespaceFence = staleFence,
                                )
                            },
                        ).isInstanceOf(HoglakeException.Forbidden::class.java)
                        assertThat(proxyResponses).hasSize(1)
                        assertThat(proxyResponses.none { it.contains("secret_v") }).isTrue()

                        proxyResponses.clear()
                        assertThat(
                            org.assertj.core.api.Assertions.catchThrowable {
                                proxyStore.viewsBackend().drop(
                                    "lake",
                                    "team_42",
                                    "secret_v",
                                    author = "op",
                                    message = "stale drop",
                                    expectedViewUuid = UUID.randomUUID(),
                                    namespaceFence = staleFence,
                                )
                            },
                        ).isInstanceOf(HoglakeException.Forbidden::class.java)
                        assertThat(proxyResponses).hasSize(1)
                        assertThat(proxyResponses.none { it.contains("secret_v") }).isTrue()
                    } finally {
                        proxy.stop(0)
                    }
                }
            }
        }
    }
}
