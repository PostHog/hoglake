package com.posthog.hoglake.db

import com.posthog.hoglake.hoglite.HogliteClient
import com.posthog.hoglake.hoglite.HogliteMigrations
import com.posthog.hoglake.hoglite.HogliteRejected
import com.posthog.hoglake.hoglite.HogliteTenantResolver
import com.posthog.hoglake.model.HoglakeException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class MetadataDbTest {
    @Test
    fun `compilePositional replaces named parameters and preserves literals, identifiers, comments, and casts`() {
        val sql =
            """
            SELECT ':not_a_param', 'it''s :still_not', "col:name", CAST(:val AS text)::text
            -- line comment :ignored
            /* block comment :also_ignored */
            FROM hog_table
            WHERE catalog_id = :catalogId AND table_id = :tableId AND catalog_id = :catalogId
            """.trimIndent()

        val compiled =
            NamedSql.compilePositional(
                sql,
                mapOf("val" to "hello", "catalogId" to 1L, "tableId" to 42),
            )

        assertThat(compiled.sql).contains("':not_a_param'")
        assertThat(compiled.sql).contains("'it''s :still_not'")
        assertThat(compiled.sql).contains("\"col:name\"")
        assertThat(compiled.sql).contains("CAST(? AS text)::text")
        assertThat(compiled.sql).contains("-- line comment :ignored")
        assertThat(compiled.sql).contains("/* block comment :also_ignored */")
        assertThat(compiled.sql).contains("WHERE catalog_id = ? AND table_id = ? AND catalog_id = ?")
        assertThat(compiled.args).containsExactly("hello", 1L, 42L, 1L)
    }

    @Test
    fun `compilePositional fails loudly on missing parameter`() {
        assertThatThrownBy {
            NamedSql.compilePositional("SELECT * FROM hog_catalog WHERE catalog_id = :missing", emptyMap())
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining(":missing")
    }

    @Test
    fun `compilePositional coerces SQLite parameter types cleanly`() {
        val id = UUID.fromString("123e4567-e89b-12d3-a456-426614174000")
        val ts = Instant.parse("2026-12-15T10:20:30.456Z")
        val rawBytes = byteArrayOf(0x00, 0xFF.toByte(), 0x7F, 0x80.toByte())

        val compiled =
            NamedSql.compilePositional(
                "INSERT INTO t VALUES (:b1, :b2, :u, :t, :bytes, :arr, :nil)",
                mapOf(
                    "b1" to true,
                    "b2" to false,
                    "u" to id,
                    "t" to ts,
                    "bytes" to rawBytes,
                    "arr" to BigintArrayParam(listOf(10L, 20L, 30L)),
                    "nil" to TypedNull.BIGINT,
                ),
            )

        assertThat(compiled.args[0]).isEqualTo(1L)
        assertThat(compiled.args[1]).isEqualTo(0L)
        assertThat(compiled.args[2]).isEqualTo(id.toString())
        assertThat(compiled.args[3]).isEqualTo("2026-12-15T10:20:30.456Z")
        assertThat(SqliteSqlDialect.readBytes(compiled.args[4])).isEqualTo(rawBytes)
        assertThat(SqliteSqlDialect.readLongList(compiled.args[5])).containsExactly(10L, 20L, 30L)
        assertThat(compiled.args[6]).isNull()
    }

    @Test
    fun `dialects produce expected SQL fragments and round-trip values`() {
        val bytes = byteArrayOf(1, -2, 3, -128, 127)
        val uuid = UUID.randomUUID()
        val now = Instant.parse("2026-12-15T12:00:00.123Z")

        for (d in listOf(PostgresSqlDialect, SqliteSqlDialect)) {
            assertThat(d.readBool(d.bindBool(true))).isTrue()
            assertThat(d.readBool(d.bindBool(false))).isFalse()
            assertThat(d.readUuid(d.bindUuid(uuid))).isEqualTo(uuid)
            assertThat(d.readInstant(d.bindInstant(now))).isEqualTo(now)
            assertThat(d.readBytes(d.bindBytes(bytes))).isEqualTo(bytes)
            assertThat(d.readBytes(d.bindBytes(null))).isNull()
        }

        assertThat(PostgresSqlDialect.forUpdate()).isEqualTo(" FOR UPDATE")
        assertThat(SqliteSqlDialect.forUpdate()).isEmpty()
        assertThat(PostgresSqlDialect.foldedEquals("name")).contains("COLLATE \"C\"")
        assertThat(SqliteSqlDialect.foldedEquals("name")).isEqualTo("name COLLATE NOCASE = :name")
        assertThat(PostgresSqlDialect.insertIgnorePrefix()).isEqualTo("INSERT INTO")
        assertThat(PostgresSqlDialect.insertIgnoreSuffix("catalog_id, upload_id"))
            .isEqualTo("ON CONFLICT (catalog_id, upload_id) DO NOTHING")
        assertThat(SqliteSqlDialect.insertIgnorePrefix()).isEqualTo("INSERT INTO")
        assertThat(SqliteSqlDialect.insertIgnoreSuffix("catalog_id, upload_id"))
            .isEqualTo("ON CONFLICT (catalog_id, upload_id) DO NOTHING")
        assertThat(PostgresSqlDialect.binaryByteLengthEquals("lower_bound", 4))
            .isEqualTo("octet_length(lower_bound) = 4")
        assertThat(SqliteSqlDialect.binaryByteLengthEquals("lower_bound", 4))
            .isEqualTo("(length(lower_bound) = 8 AND substr(lower_bound, 7, 2) = '==')")
        assertThat(SqliteSqlDialect.binaryByteLengthEquals("lower_bound", 5))
            .isEqualTo(
                "(length(lower_bound) = 8 AND substr(lower_bound, 8, 1) = '=' AND substr(lower_bound, 7, 1) != '=')",
            )
        assertThat(SqliteSqlDialect.binaryByteLengthEquals("lower_bound", 6))
            .isEqualTo("(length(lower_bound) = 8 AND substr(lower_bound, 8, 1) != '=')")
        assertThat(SqliteSqlDialect.binaryByteLengthEquals("lower_bound", 8))
            .isEqualTo(
                "(length(lower_bound) = 12 AND substr(lower_bound, 12, 1) = '=' AND substr(lower_bound, 11, 1) != '=')",
            )
    }

    @Test
    fun `MetadataRow supports positional and case-insensitive column-name access`() {
        val uuid = UUID.randomUUID()
        val ts = Instant.parse("2026-12-15T15:30:00.000Z")
        val res =
            MetadataResult.fromRaw(
                cols = listOf("Catalog_Id", "Name", "Active", "Table_Uuid", "Updated_At", "Opt"),
                rawRows = listOf(listOf(1, "demo", 1L, uuid.toString(), "2026-12-15T15:30:00.000Z", null)),
                affected = 0L,
                dialect = SqliteSqlDialect,
            )

        val row = res.singleRow()
        assertThat(row.long("catalog_id")).isEqualTo(1L)
        assertThat(row.long(0)).isEqualTo(1L)
        assertThat(row.string("name")).isEqualTo("demo")
        assertThat(row.bool("active")).isTrue()
        assertThat(row.uuid("table_uuid")).isEqualTo(uuid)
        assertThat(row.instant("updated_at")).isEqualTo(ts)
        assertThat(row.longOrNull("opt")).isNull()
        assertThat(row.stringOrNull("opt")).isNull()
    }

    @Test
    fun `hexFingerprintToBase64 converts legacy hex SHA-256 digests cleanly`() {
        val raw = byteArrayOf(0x00, 0x0f, 0x7f, 0x80.toByte(), 0xff.toByte(), 0xab.toByte())
        val hex = "000f7f80ffab"
        val converted = HogliteMigrations.hexFingerprintToBase64(hex)
        assertThat(SqliteSqlDialect.readBytes(converted)).isEqualTo(raw)
        assertThat(HogliteMigrations.hexFingerprintToBase64(null)).isNull()
    }

    @Test
    fun `normalizePlainSelect normalizes multiline SELECT and rejects CTEs and DML`() {
        assertThat(normalizePlainSelect("\n  SELECT\n  catalog_id FROM hog_catalog"))
            .isEqualTo("SELECT catalog_id FROM hog_catalog")
        assertThatThrownBy { normalizePlainSelect("WITH cte AS (SELECT 1) SELECT * FROM cte") }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { normalizePlainSelect("DELETE FROM hog_catalog") }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `readWithShrinkingPage halves page limit on result_too_large and fails closed at 1`() {
        val seenLimits = mutableListOf<Int>()
        val (result, usedLimit) =
            HogliteMigrations.readWithShrinkingPage(200) { lim ->
                seenLimits += lim
                if (lim > 25) {
                    throw HogliteRejected(422, """{"error":"result_too_large"}""")
                }
                "ok-$lim"
            }
        assertThat(result).isEqualTo("ok-25")
        assertThat(usedLimit).isEqualTo(25)
        assertThat(seenLimits).containsExactly(200, 100, 50, 25)

        assertThatThrownBy {
            HogliteMigrations.readWithShrinkingPage(2) {
                throw HogliteRejected(422, """{"error":"result_too_large"}""")
            }
        }.isInstanceOf(HoglakeException.BackendResultTooLarge::class.java)
    }

    @Test
    fun `HogliteMetadataDb deduplicates concurrent in-process migrations per tenant and retries after failure`() {
        val migrated = ConcurrentHashMap.newKeySet<String>()
        val inFlight = ConcurrentHashMap<String, CompletableFuture<Unit>>()
        val calls = AtomicInteger(0)
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val dummyClient = HogliteClient(standardUrl = "http://127.0.0.1:1")
        try {
            val db =
                HogliteMetadataDb(
                    client = dummyClient,
                    tenants = HogliteTenantResolver { "t-$it" },
                    migratedTenants = migrated,
                    inFlightMigrations = inFlight,
                ) { _, _ ->
                    calls.incrementAndGet()
                    entered.countDown()
                    assertThat(release.await(10, TimeUnit.SECONDS)).isTrue()
                }

            val pool = Executors.newFixedThreadPool(8)
            try {
                val futures =
                    (1..8).map {
                        pool.submit(Callable { db.ensureMigrated("cat-a", "t-cat-a") })
                    }
                assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue()
                // Give sibling threads a moment to join the in-flight future.
                Thread.sleep(50)
                assertThat(calls.get()).isEqualTo(1)
                release.countDown()
                futures.forEach { it.get(10, TimeUnit.SECONDS) }
                assertThat(calls.get()).isEqualTo(1)
                assertThat(migrated).contains("t-cat-a")
                assertThat(inFlight).isEmpty()

                // Subsequent calls hit the cache directly.
                db.ensureMigrated("cat-a", "t-cat-a")
                assertThat(calls.get()).isEqualTo(1)

                // A failed migration propagates per-caller mapped NotFound and clears inFlight for retry.
                val failCalls = AtomicInteger(0)
                val failEntered = CountDownLatch(1)
                val failRelease = CountDownLatch(1)
                val failDb =
                    HogliteMetadataDb(
                        client = dummyClient,
                        tenants = HogliteTenantResolver { "t-$it" },
                        migratedTenants = ConcurrentHashMap.newKeySet(),
                        inFlightMigrations = ConcurrentHashMap(),
                    ) { _, _ ->
                        val n = failCalls.incrementAndGet()
                        if (n == 1) {
                            failEntered.countDown()
                            assertThat(failRelease.await(10, TimeUnit.SECONDS)).isTrue()
                            throw HogliteRejected(404, """{"error":"tenant_not_found"}""")
                        }
                    }
                val f1 = pool.submit(Callable { failDb.ensureMigrated("cat-one", "t-missing") })
                assertThat(failEntered.await(10, TimeUnit.SECONDS)).isTrue()
                val f2 = pool.submit(Callable { failDb.ensureMigrated("cat-two", "t-missing") })
                Thread.sleep(50)
                failRelease.countDown()
                assertThatThrownBy { f1.get(10, TimeUnit.SECONDS) }
                    .hasCauseInstanceOf(HoglakeException.NotFound::class.java)
                    .hasMessageContaining("cat-one")
                assertThatThrownBy { f2.get(10, TimeUnit.SECONDS) }
                    .hasCauseInstanceOf(HoglakeException.NotFound::class.java)
                    .hasMessageContaining("cat-two")
                assertThat(failCalls.get()).isEqualTo(1)

                // Retry after failure succeeds cleanly.
                failDb.ensureMigrated("cat-one", "t-missing")
                assertThat(failCalls.get()).isEqualTo(2)
            } finally {
                pool.shutdownNow()
            }
        } finally {
            dummyClient.close()
        }
    }
}
