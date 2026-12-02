package com.posthog.hoglake.hydrator

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.compaction.CompactionConfig
import com.posthog.hoglake.compaction.CompactionService
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.testing.TestImages
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.io.LocalInputFile
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import org.assertj.core.api.Assertions.assertThat
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.testcontainers.containers.MinIOContainer
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

/**
 * [com.posthog.hoglake.hoglite.HogliteIdlessBindingIntegrationTest]'s
 * scenario on PostgreSQL, through the real [Hydrator] sweep and
 * [CompactionService]: a file without field ids whose footer spells a
 * column in another case than the catalog's (the Trino import path,
 * docs/identifier-case.md §Ingestion and file registration) is hydrated
 * by fold and keeps its values through compaction; two id-less fields
 * fold-equal to one column bind neither, so that column gets no stats
 * row and the group is skipped as `unconvertible_schema`. The same data
 * and the same assertions as the Hoglite class, so the two stores are
 * held to one answer.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class IdlessBindingIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(db.jdbi)
    private val commits = CommitService(db.jdbi)
    private val hydrator by lazy { Hydrator(db.jdbi, store) }
    private val counter = AtomicInteger(0)
    private val config = CompactionConfig(targetBytes = 1L shl 30, minInputFiles = 2, maxGroupsPerRun = 10)
    private val compaction by lazy { CompactionService(db.jdbi, store, config) }

    @AfterAll
    fun tearDown() = db.close()

    private companion object {
        const val BUCKET = "hoglake-idless-test"
        const val FOLDED = "message t { required int64 UserId; required int64 v; }"

        val minio: MinIOContainer by lazy { TestImages.minio().also { it.start() } }

        val store: ObjectStore by lazy {
            ObjectStore(
                endpoint = minio.s3URL,
                region = "us-east-1",
                accessKey = minio.userName,
                secretKey = minio.password,
                pathStyle = true,
            ).also { it.createBucket(BUCKET) }
        }
    }

    private fun catalog(): String {
        val c = "idless-${counter.incrementAndGet()}"
        catalogs.createCatalog(c, "s3://$BUCKET/$c")
        catalogs.createNamespace(c, "ns")
        catalogs.createTable(c, "ns", "t", listOf(ColumnDef("userid", ColType.LONG), ColumnDef("v", ColType.LONG)))
        return c
    }

    /** An id-less parquet file of [schema] holding [rows] (one value per field, by name), registered with deferred stats. */
    private fun appendIdless(
        c: String,
        name: String,
        schema: String,
        rows: List<Map<String, Long>>,
    ): String {
        val type = MessageTypeParser.parseMessageType(schema)
        val tmp = Files.createTempFile("idless", ".parquet")
        Files.delete(tmp)
        val factory = SimpleGroupFactory(type)
        ExampleParquetWriter.builder(LocalOutputFile(tmp)).withType(type).build().use { w ->
            for (row in rows) w.write(factory.newGroup().apply { row.forEach { (k, v) -> append(k, v) } })
        }
        val bytes = Files.readAllBytes(tmp)
        Files.delete(tmp)
        val path = "s3://$BUCKET/$c/data/ns/t/$name"
        store.put(path, bytes)
        val footer = ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(ByteOrder.LITTLE_ENDIAN).int.toLong()
        commits.commit(
            c,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ns",
                            "t",
                            listOf(
                                FileRegistration(path, rows.size.toLong(), bytes.size.toLong(), footerSize = footer),
                            ),
                        ),
                    ),
            ),
        )
        return path
    }

    /** The stats rows of [path]: field id to (value count, lower, upper). */
    private fun statsOf(path: String): Map<Long, Triple<Long, ByteArray?, ByteArray?>> =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT s.field_id, s.value_count, s.lower_bound, s.upper_bound
                FROM hog_file_column_stats s
                JOIN hog_data_file f ON f.catalog_id = s.catalog_id AND f.data_file_id = s.data_file_id
                WHERE f.path = :path
                """,
            )
                .bind("path", path)
                .map { rs, _ ->
                    rs.getLong("field_id") to
                        Triple(rs.getLong("value_count"), rs.getBytes("lower_bound"), rs.getBytes("upper_bound"))
                }
                .list()
                .toMap()
        }

    private fun livePaths(c: String): List<String> = catalogs.listFiles(c, "ns", "t").map { it.path }

    private fun le8(v: Long): ByteArray = IcebergSingleValue.encodeLong(v)

    @Test
    fun `an id-less field spelled in another case is hydrated and survives compaction`() {
        val c = catalog()
        val a =
            appendIdless(
                c,
                "a.parquet",
                FOLDED,
                listOf(mapOf("UserId" to 7L, "v" to 1L), mapOf("UserId" to 9L, "v" to 2L)),
            )
        val b = appendIdless(c, "b.parquet", FOLDED, listOf(mapOf("UserId" to 3L, "v" to 3L)))
        assertThat(hydrator.runOnce()).isEqualTo(2)

        val stats = statsOf(a)
        assertThat(stats.keys).containsExactlyInAnyOrder(1L, 2L)
        with(stats.getValue(1L)) {
            assertThat(first).isEqualTo(2)
            assertThat(listOf(second, third)).containsExactly(le8(7), le8(9))
        }
        assertThat(statsOf(b).getValue(1L).third).isEqualTo(le8(3))

        val result = compaction.runOnce(c, config)
        assertThat(result.groupsCompacted).isEqualTo(1)
        val output = livePaths(c).single()
        // The output binds by id now, and carries the values exact-only binding would have nulled.
        assertThat(userIds(output)).containsExactlyInAnyOrder(7L, 9L, 3L)
    }

    @Test
    fun `two id-less fields fold-equal to one column bind neither, and compaction refuses the file`() {
        val c = catalog()
        val twins = "message t { required int64 UserId; required int64 USERID; required int64 v; }"
        val path = appendIdless(c, "twins.parquet", twins, listOf(mapOf("UserId" to 1L, "USERID" to 2L, "v" to 5L)))
        appendIdless(c, "twins2.parquet", twins, listOf(mapOf("UserId" to 3L, "USERID" to 4L, "v" to 6L)))
        assertThat(hydrator.runOnce()).isEqualTo(2)
        val stats = statsOf(path)
        assertThat(stats.keys).containsExactly(2L)
        assertThat(stats.getValue(2L).third).isEqualTo(le8(5))

        val result = compaction.runOnce(c, config)
        assertThat(result.groupsCompacted).isZero()
        assertThat(result.unconvertibleSchema).isEqualTo(1)
        assertThat(livePaths(c)).hasSize(2)
    }

    /** The `userid` (field 1) values of a compaction output, which carries field ids. */
    private fun userIds(path: String): List<Long> {
        val tmp = Files.createTempFile("idless-output", ".parquet")
        try {
            Files.write(tmp, store.get(path))
            ParquetFileReader.open(LocalInputFile(tmp)).use { reader ->
                val schema = reader.footer.fileMetaData.schema
                val index = schema.fields.indexOfFirst { it.id?.intValue() == 1 }
                val out = mutableListOf<Long>()
                var pages = reader.readNextRowGroup()
                while (pages != null) {
                    val records =
                        ColumnIOFactory().getColumnIO(schema).getRecordReader(pages, GroupRecordConverter(schema))
                    repeat(pages.rowCount.toInt()) {
                        val g = records.read()
                        if (g.getFieldRepetitionCount(index) > 0) out += g.getLong(index, 0)
                    }
                    pages = reader.readNextRowGroup()
                }
                return out
            }
        } finally {
            Files.deleteIfExists(tmp)
        }
    }
}
