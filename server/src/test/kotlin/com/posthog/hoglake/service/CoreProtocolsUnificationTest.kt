package com.posthog.hoglake.service

import com.posthog.hoglake.auth.AuthMode
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.JwtVerifier
import com.posthog.hoglake.auth.StaticSigningKeys
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.auth.installAuth
import com.posthog.hoglake.commit.ClaimSettlementRow
import com.posthog.hoglake.commit.CommitProtocol
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.CatalogSubBackends
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.security.interfaces.ECPublicKey
import java.time.Instant
import java.util.UUID

class CoreProtocolsUnificationTest {
    @Test
    fun `AlterProtocol validates ops, table UUID, read snapshot, and dotted column paths`() {
        assertThat(
            AlterProtocol.summarize(
                listOf(
                    AlterOp.SetTableComment("a"),
                    AlterOp.SetTableComment("b"),
                    AlterOp.DropColumn("x"),
                ),
            ),
        ).isEqualTo("SetTableCommentx2,DropColumn")

        assertThatThrownBy {
            AlterProtocol.auditedAlter("cat", "ns", "tbl", emptyList(), null, null) {
                error("should not run")
            }
        }.isInstanceOf(HoglakeException.Validation::class.java)

        val expected = UUID.randomUUID()
        val actual = UUID.randomUUID()
        assertThatThrownBy {
            AlterProtocol.checkExpectedTableUuid("ns", "tbl", expected, actual)
        }.isInstanceOf(HoglakeException.TableRecreated::class.java)

        assertThatThrownBy {
            AlterProtocol.checkReadSnapshot(10L, headSnapshotId = 5L, earliestSnapshotId = 0L, "ns", "tbl") { false }
        }.isInstanceOf(HoglakeException.Validation::class.java)

        assertThatThrownBy {
            AlterProtocol.checkReadSnapshot(1L, headSnapshotId = 5L, earliestSnapshotId = 2L, "ns", "tbl") { false }
        }.isInstanceOf(HoglakeException.Expired::class.java)

        assertThatThrownBy {
            AlterProtocol.checkReadSnapshot(3L, headSnapshotId = 5L, earliestSnapshotId = 0L, "ns", "tbl") { true }
        }.isInstanceOf(HoglakeException.DdlSinceReadSnapshot::class.java)

        val leaf = Column(2L, 0, ColumnDef("UserId", ColType.LONG))
        val structCol = Column(1L, 0, ColumnDef("Payload", ColType.STRUCT), children = listOf(leaf))
        val listCol =
            Column(
                3L,
                1,
                ColumnDef("Tags", ColType.LIST),
                children = listOf(Column(4L, 0, ColumnDef("element", ColType.STRING))),
            )
        val cols = listOf(structCol, listCol)

        val located = AlterProtocol.requireColumn(cols, "in table 'ns.tbl'", "payload.userid")
        assertThat(located.column.fieldId).isEqualTo(2L)
        assertThat(located.parent?.fieldId).isEqualTo(1L)
        assertThat(located.storedPath).isEqualTo("Payload.UserId")
        assertThat(AlterProtocol.depthOf(cols, located.column)).isEqualTo(2)

        assertThatThrownBy {
            AlterProtocol.requireColumn(cols, "in table 'ns.tbl'", "Tags.element")
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("list/map internals")

        val replaced =
            AlterProtocol.replaceNode(cols, 2L) { c ->
                c.copy(def = c.def.copy(name = "user_id"))
            }
        assertThat(replaced.first().children.single().def.name).isEqualTo("user_id")
    }

    @Test
    fun `CommitProtocol validates transaction admission and upload claim settlement`() {
        val pendingDelete =
            CommitRequest(
                deletes =
                    listOf(
                        TableDeletes(
                            namespace = "ns",
                            table = "tbl",
                            files =
                                listOf(
                                    DeleteFileRegistration(
                                        path = "s3://b/dv.puffin",
                                        dataFileId = 0L,
                                        dataFilePath = "s3://b/d.parquet",
                                        deleteCount = 1,
                                        fileSizeBytes = 10,
                                    ),
                                ),
                        ),
                    ),
                allowPendingDeletes = false,
            )
        assertThatThrownBy { CommitProtocol.validateAdmission(pendingDelete) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("/commit/transaction")

        val unguardedTx = pendingDelete.copy(allowPendingDeletes = true)
        assertThatThrownBy { CommitProtocol.validateAdmission(unguardedTx) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("guarded idempotent")

        val owner = UUID.randomUUID()
        val claims =
            listOf(
                ClaimSettlementRow("c1", owner.toString(), "s3://b/a.parquet", "data", "active"),
                ClaimSettlementRow("c2", UUID.randomUUID().toString(), "s3://b/retained.parquet", "data", "registered"),
            )
        val settled =
            CommitProtocol.claimsToSettle(
                claims = claims,
                retained = setOf("s3://b/retained.parquet" to "data"),
                kinds = mapOf("s3://b/a.parquet" to "data", "s3://b/retained.parquet" to "data"),
                owner = owner,
            )
        assertThat(settled).containsExactly("c1")

        assertThatThrownBy {
            CommitProtocol.claimsToSettle(
                claims = listOf(ClaimSettlementRow("c3", owner.toString(), "s3://b/a.parquet", "data", "abandoned")),
                retained = emptySet(),
                kinds = mapOf("s3://b/a.parquet" to "data"),
                owner = owner,
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        // PostgreSQL UploadService.claimsToSettle delegates to CommitProtocol.claimsToSettle.
        val pgClaimId = UUID.randomUUID()
        val pgSettled =
            UploadService.claimsToSettle(
                claims =
                    listOf(
                        UploadClaim(
                            uploadId = pgClaimId,
                            owner = owner,
                            prefix = "s3://b",
                            path = "s3://b/a.parquet",
                            fileKind = "data",
                            state = "active",
                            expiresAt = Instant.EPOCH.plusSeconds(60),
                        ),
                    ),
                retained = emptySet(),
                kinds = mapOf("s3://b/a.parquet" to "data"),
                owner = owner,
            )
        assertThat(pgSettled).containsExactly(pgClaimId)
    }

    @Test
    fun `CatalogStoreSelector dispatches via CatalogSubBackends capabilities for non-Hoglite providers`() {
        val sentinelOptions =
            com.posthog.hoglake.model.CatalogOptions(
                snapshotRetentionSeconds = 42L,
                consumerFloor = false,
                earliestSnapshotId = 0L,
            )
        var customOptionsCalled = false
        val customOptions =
            Proxy.newProxyInstance(
                OptionsBackend::class.java.classLoader,
                arrayOf(OptionsBackend::class.java),
            ) { _, method, _ ->
                if (method.name == "get") {
                    customOptionsCalled = true
                    sentinelOptions
                } else {
                    error("unexpected call: ${method.name}")
                }
            } as OptionsBackend
        val pgOptions =
            Proxy.newProxyInstance(
                OptionsBackend::class.java.classLoader,
                arrayOf(OptionsBackend::class.java),
            ) { _, method, _ -> error("unexpected call: ${method.name}") } as OptionsBackend
        val unusedStore =
            Proxy.newProxyInstance(
                CatalogStore::class.java.classLoader,
                arrayOf(CatalogStore::class.java),
            ) { _, method, _ -> error("unexpected store call: ${method.name}") } as CatalogStore

        val provider =
            object : CatalogStore by unusedStore, CatalogSubBackends {
                override val enforcesGrantAlways: Boolean = true

                override fun uploadsBackend(): UploadBackend = error("unused")

                override fun tableCreationsBackend(): TableCreationBackend = error("unused")

                override fun altersBackend(): AlterBackend = error("unused")

                override fun viewsBackend(): ViewBackend = error("unused")

                override fun partitionStatsBackend(): PartitionStatsBackend = error("unused")

                override fun partitionListingBackend(): PartitionListingBackend = error("unused")

                override fun partitionLookupBackend(): PartitionLookupBackend = error("unused")

                override fun optionsBackend(): OptionsBackend = customOptions

                override fun expiryBackend(): ExpiryBackend = error("unused")

                override fun retirementBackend(): RetirementBackend = error("unused")
            }
        // Fail-closed default for non-PostgreSQL capability providers.
        assertThat(provider.supportsPostgresOnlyOps).isFalse()

        val selector = CatalogStoreSelector(provider)
        val pair = TestTokens.keyPair()
        val auth =
            AuthService(
                AuthMode.WARN,
                JwtVerifier(
                    TestTokens.ISSUER,
                    TestTokens.AUDIENCE,
                    StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                ) { 1_700_000_100L },
            )
        val tenantToken = TestTokens.mint(pair, TestTokens.tenantClaims(catalogs = mapOf("alpha" to listOf("read"))))

        var handedStore: CatalogStore? = null
        var handedOptions: OptionsBackend? = null
        var pgOnlyThrew = false
        testApplication {
            application {
                installAuth(auth)
                routing {
                    get("/v1/catalogs/{catalog}") {
                        handedStore = selector.forCatalog(call, "alpha")
                        handedOptions = selector.options(call, "alpha") { pgOptions }
                        pgOnlyThrew =
                            try {
                                selector.requirePostgres(call, "alpha")
                                false
                            } catch (_: HoglakeException.NotSupported) {
                                true
                            }
                        call.respondText("ok")
                    }
                }
            }
            val resp =
                client.get("/v1/catalogs/alpha") {
                    header(HttpHeaders.Authorization, "Bearer $tenantToken")
                }
            assertThat(resp.status).isEqualTo(HttpStatusCode.OK)
        }
        // Even in WARN mode, enforcesGrantAlways=true wraps the provider in BoundCatalogStore,
        // and the bound wrapper must never expose raw CatalogSubBackends.
        assertThat(handedStore).isNotNull().isNotSameAs(provider)
        assertThat(handedStore).isNotInstanceOf(CatalogSubBackends::class.java)
        // Dispatch chose provider.optionsBackend() (wrapped in BoundOptions), never pgOptions.
        assertThat(handedOptions).isNotNull().isNotSameAs(pgOptions)
        assertThat(handedOptions!!.get("alpha")).isEqualTo(sentinelOptions)
        assertThat(customOptionsCalled).isTrue()
        assertThat(pgOnlyThrew).isTrue()
    }
}
