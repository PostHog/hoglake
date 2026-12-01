package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.compaction.CompactionConfig
import com.posthog.hoglake.hydrator.ObjectStore
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.TableAppend
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.io.LocalInputFile
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import software.amazon.awssdk.core.sync.RequestBody
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files

/**
 * A file without field ids whose footer spells a column in another case
 * than the catalog's, on a live hoglited: the Trino import path's shape
 * (docs/identifier-case.md §Ingestion and file registration). Hoglite
 * hydrates and compacts through the same `FooterStats.bindIndex` as
 * PostgreSQL, so the file binds by fold here too: its stats are recorded
 * and compaction keeps its values. Two id-less fields fold-equal to one
 * column bind neither: that column gets no stats and the file is not
 * compacted.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteIdlessBindingIntegrationTest {
    private val engine by lazy { HogliteConformanceEngine() }
    private val store get() = engine.store
    private val objects by lazy { ObjectStore(engine.config()) }

    @AfterAll
    fun close() {
        objects.close()
        engine.close()
    }

    private val columns = listOf(ColumnDef("userid", ColType.LONG), ColumnDef("v", ColType.LONG))

    private fun catalog(): String {
        val c = HogliteConformanceEngine.uniqueName("idless")
        store.createCatalog(c, "s3://hoglake-it/$c")
        store.createNamespace(c, "ns")
        store.createTable(c, "ns", "t", columns)
        return c
    }

    /** An id-less parquet file of [schema] at [name] holding [rows] (one value per field, by name), registered pending. */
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
        val path = "s3://hoglake-it/$c/data/ns/t/$name"
        engine.s3Client().use { s3 ->
            s3.putObject(
                { it.bucket(HogliteConformanceEngine.DATA_BUCKET).key(path.removePrefix("s3://hoglake-it/")) },
                RequestBody.fromBytes(bytes),
            )
        }
        store.commit(
            c,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend("ns", "t", listOf(FileRegistration(path, rows.size.toLong(), bytes.size.toLong()))),
                    ),
            ),
        )
        return path
    }

    private fun hydrate(c: String) =
        HogliteHydrator(store, { objects }, minFileBytes = 0, dataPathTemplate = "s3://hoglake-it/{catalog}")
            .hydratePending(c, null)

    private fun statsOf(
        c: String,
        path: String,
    ): Map<Long, ColumnStats> =
        store.catalogOperation(c) {
            val row =
                store.queryCatalog(
                    c,
                    "SELECT stats_state, stats_json FROM files WHERE path = ?",
                    path,
                ).firstRow()!!
            assertThat(row[0]).isEqualTo("provided")
            store.json.readValue<List<ColumnStats>>(row[1].asString()).associateBy { it.fieldId }
        }

    private fun le8(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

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
        assertThat(hydrate(c).hydrated).isEqualTo(2)

        val stats = statsOf(c, a)
        assertThat(stats.keys).containsExactlyInAnyOrder(1L, 2L)
        with(stats.getValue(1L)) {
            assertThat(valueCount).isEqualTo(2)
            assertThat(listOf(lowerBound, upperBound)).containsExactly(le8(7), le8(9))
        }
        assertThat(statsOf(c, b).getValue(1L).upperBound).isEqualTo(le8(3))

        val result = compactor().runOnce(c, null, MaintenanceTrigger.MANUAL)
        assertThat(result.groupsCompacted).isEqualTo(1)
        val output =
            store.catalogOperation(c) {
                store.queryCatalog(c, "SELECT path FROM files WHERE end_snapshot IS NULL").rows.single()[0].asString()
            }
        // The output binds by id now, and carries the values exact-only binding would have nulled.
        assertThat(userIds(output)).containsExactlyInAnyOrder(7L, 9L, 3L)
    }

    @Test
    fun `two id-less fields fold-equal to one column bind neither, and compaction refuses the file`() {
        val c = catalog()
        val twins = "message t { required int64 UserId; required int64 USERID; required int64 v; }"
        val path = appendIdless(c, "twins.parquet", twins, listOf(mapOf("UserId" to 1L, "USERID" to 2L, "v" to 5L)))
        appendIdless(c, "twins2.parquet", twins, listOf(mapOf("UserId" to 3L, "USERID" to 4L, "v" to 6L)))
        assertThat(hydrate(c).hydrated).isEqualTo(2)
        val stats = statsOf(c, path)
        assertThat(stats.keys).containsExactly(2L)
        assertThat(stats.getValue(2L).upperBound).isEqualTo(le8(5))

        val result = compactor().runOnce(c, null, MaintenanceTrigger.MANUAL)
        assertThat(result.groupsCompacted).isZero()
        assertThat(result.unconvertibleSchema).isEqualTo(1)
        val live =
            store.catalogOperation(c) {
                store.queryCatalog(c, "SELECT COUNT(*) FROM files WHERE end_snapshot IS NULL").firstRow()!![0].asLong()
            }
        assertThat(live).isEqualTo(2)
    }

    private fun compactor() =
        HogliteCompaction(
            store,
            objects,
            CompactionConfig(
                targetBytes = 1L shl 30,
                minInputFiles = 2,
                maxInputFiles = 2,
                maxFanIn = 2,
                maxGroupsPerRun = 10,
                maxCandidates = 100,
            ),
        )

    /** The `userid` (field 1) values of a compaction output, which carries field ids. */
    private fun userIds(path: String): List<Long> {
        val tmp = Files.createTempFile("idless-output", ".parquet")
        try {
            Files.write(tmp, objects.get(path))
            ParquetFileReader.open(LocalInputFile(tmp)).use { reader ->
                val schema = reader.footer.fileMetaData.schema
                val index = schema.fields.indexOfFirst { it.id?.intValue() == 1 }
                val out = mutableListOf<Long>()
                var pages = reader.readNextRowGroup()
                while (pages != null) {
                    val records =
                        ColumnIOFactory().getColumnIO(
                            schema,
                        ).getRecordReader(pages, GroupRecordConverter(schema))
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

    private companion object {
        const val FOLDED = "message t { required int64 UserId; required int64 v; }"
    }
}
