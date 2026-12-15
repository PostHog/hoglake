package com.posthog.hoglake.db

import com.posthog.hoglake.hoglite.HogliteMigrations
import com.posthog.hoglake.hoglite.HogliteRejected
import com.posthog.hoglake.model.HoglakeException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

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
    fun `compilePositional leaves a colon inside a backtick-quoted identifier alone`() {
        val compiled = NamedSql.compilePositional("SELECT `a:b` FROM t WHERE x = :x", mapOf("x" to 1L))
        assertThat(compiled.sql).isEqualTo("SELECT `a:b` FROM t WHERE x = ?")
        assertThat(compiled.args).containsExactly(1L)
    }

    @Test
    fun `compilePositional refuses a parameter the statement never names`() {
        assertThatThrownBy {
            NamedSql.compilePositional("SELECT 1 WHERE a = :a", mapOf("a" to 1L, "typo_b" to 2L))
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("typo_b")
    }

    @Test
    fun `compilePositional refuses a collection or array value`() {
        assertThatThrownBy {
            NamedSql.compilePositional("SELECT 1 WHERE id IN (:ids)", mapOf("ids" to listOf(1L, 2L)))
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining(":ids")
        assertThatThrownBy {
            NamedSql.compilePositional("SELECT 1 WHERE id IN (:ids)", mapOf("ids" to arrayOf(1L, 2L)))
        }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy {
            NamedSql.compilePositional("SELECT 1 WHERE id IN (:ids)", mapOf("ids" to longArrayOf(1L, 2L)))
        }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `compilePositional refuses a bare positional placeholder outside literals and comments`() {
        assertThatThrownBy {
            NamedSql.compilePositional("SELECT 1 WHERE a = ? AND b = :b", mapOf("b" to 1L))
        }.isInstanceOf(IllegalArgumentException::class.java)
        val quoted =
            NamedSql.compilePositional(
                "SELECT '?', \"q?\", `r?` -- ?\n/* ? */ FROM t WHERE b = :b",
                mapOf("b" to 1L),
            )
        assertThat(quoted.sql).isEqualTo("SELECT '?', \"q?\", `r?` -- ?\n/* ? */ FROM t WHERE b = ?")
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = [400, 409, 422])
    fun `HogliteMetadataDb refuses a tenant with no migration ledger as a retryable 503`(status: Int) {
        val server = com.sun.net.httpserver.HttpServer.create(java.net.InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            val bytes = """{"code":"refused","error":"no such table: hog_schema_migrations"}""".toByteArray()
            ex.sendResponseHeaders(status, bytes.size.toLong())
            ex.responseBody.use { it.write(bytes) }
        }
        server.start()
        try {
            com.posthog.hoglake.hoglite.HogliteClient("http://127.0.0.1:${server.address.port}").use { client ->
                val db = HogliteMetadataDb(client) { "t-legacy" }
                assertThatThrownBy { db.query("cat", "SELECT 1") }
                    .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
                    .hasMessageContaining("converged tenant schema")
                // On /tx a 409 is the engine's guard answer, not a refusal: only 400/422 reach mapRejection.
                if (status != 409) {
                    assertThatThrownBy { db.writeBatch("cat", "w") { execute("UPDATE hog_catalog SET dropping = 0") } }
                        .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
                        .hasMessageContaining("converged tenant schema")
                }
            }
        } finally {
            server.stop(0)
        }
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
}
