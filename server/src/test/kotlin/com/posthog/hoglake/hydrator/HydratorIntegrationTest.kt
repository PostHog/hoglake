package com.posthog.hoglake.hydrator

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.observability.CatalogMetrics
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.getBigintListOrNull
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.testing.TestImages
import com.posthog.hoglake.testing.ThriftRowGroupStarts
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import org.testcontainers.containers.MinIOContainer
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.time.Duration

/**
 * End-to-end hydrator test: real parquet files written with parquet-java
 * (field ids included — the registration contract), uploaded to MinIO,
 * registered as 'pending' hog_data_file rows, hydrated, and verified
 * against the known column statistics. Also the field-id contract: a
 * file whose schema lacks ids hydrates via name fallback but is flagged
 * missing_field_ids; the reserved `_hog_row_id` id never trips it.
 */
@Tag("integration")
class HydratorIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val jdbi get() = db.jdbi
    private val hydrator by lazy { Hydrator(jdbi, store) }

    // Per-method lifecycle mints a fresh database (and pool) per test;
    // closing it is what keeps the shared PG container under
    // max_connections across the whole suite.
    @org.junit.jupiter.api.AfterEach
    fun tearDown() = db.close()

    // ---- known file content ------------------------------------------------
    //
    // 25 rows:
    //   id    (long, required, field id 1): 0..24
    //   score (double, id 2)              : null when i % 5 == 0 (5 nulls), else i * 1.5
    //   name  (string, id 3)              : null when i == 13 (1 null), else "row-%02d"
    //   ts    (timestamptz, id 4)         : epoch second 1_700_000_000 + i, micros

    private companion object {
        const val ROWS = 25
        const val BUCKET = "hoglake-test"
        const val EPOCH0 = 1_700_000_000L
        const val ROW_ID_FIELD_ID = 2147483646

        val minio: MinIOContainer by lazy {
            TestImages.minio().also { it.start() }
        }

        val store: ObjectStore by lazy {
            ObjectStore(
                endpoint = minio.s3URL,
                region = "us-east-1",
                accessKey = minio.userName,
                secretKey = minio.password,
                pathStyle = true,
            ).also { it.createBucket(BUCKET) }
        }

        /** The sample schema; [withIds] false drops every field id. */
        fun sampleSchema(withIds: Boolean): MessageType {
            fun Types.PrimitiveBuilder<PrimitiveType>.maybeId(id: Int) = if (withIds) id(id) else this

            return MessageType(
                "hoglake_test",
                Types.required(PrimitiveType.PrimitiveTypeName.INT64).maybeId(1).named("id"),
                Types.optional(PrimitiveType.PrimitiveTypeName.DOUBLE).maybeId(2).named("score"),
                Types.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                    .`as`(LogicalTypeAnnotation.stringType()).maybeId(3).named("name"),
                Types.optional(PrimitiveType.PrimitiveTypeName.INT64)
                    .`as`(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
                    .maybeId(4)
                    .named("ts"),
            )
        }

        /** [rowGroupRows] non-null closes a row group every that many rows. */
        fun writeSampleParquet(
            schema: MessageType,
            rowGroupRows: Int? = null,
        ): ByteArray {
            val tmp = Files.createTempFile("hoglake-hydrator", ".parquet")
            try {
                Files.deleteIfExists(tmp)
                val factory = SimpleGroupFactory(schema)
                ExampleParquetWriter.builder(LocalOutputFile(tmp))
                    .withType(schema)
                    .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                    .apply {
                        if (rowGroupRows != null) {
                            withRowGroupRowCountLimit(rowGroupRows)
                            // The row-group check otherwise first runs at
                            // 100 records, past this file's 25.
                            withMinRowCountForPageSizeCheck(1)
                        }
                    }
                    .build()
                    .use { writer ->
                        for (i in 0 until ROWS) {
                            val g = factory.newGroup()
                            if (schema.containsField("bucket")) g.add("bucket", (i % 2).toLong())
                            g.add("id", i.toLong())
                            if (i % 5 != 0) g.add("score", i * 1.5)
                            if (i != 13) g.add("name", "row-%02d".format(i))
                            g.add("ts", (EPOCH0 + i) * 1_000_000L)
                            writer.write(g)
                        }
                    }
                return Files.readAllBytes(tmp)
            } finally {
                Files.deleteIfExists(tmp)
            }
        }

        val parquetBytes: ByteArray by lazy { writeSampleParquet(sampleSchema(withIds = true)) }

        /** Thrift footer length, from the 4 LE bytes before the trailing magic. */
        fun footerSizeOf(bytes: ByteArray): Long =
            ByteBuffer.wrap(bytes, bytes.size - 8, 4)
                .order(ByteOrder.LITTLE_ENDIAN).int.toLong()

        val footerSize: Long by lazy { footerSizeOf(parquetBytes) }
    }

    // ---- catalog seeding ---------------------------------------------------

    private var catalogSeq = 0

    private fun seedCatalogAndTable(): Long {
        val name = "cat${catalogSeq++}"
        val catalogId =
            jdbi.withHandle<Long, Exception> { h ->
                h.createQuery(
                    "INSERT INTO hog_catalog (name, data_path) VALUES (:n, 's3://$BUCKET/') RETURNING catalog_id",
                ).bind("n", name).mapTo(Long::class.java).one()
            }
        jdbi.useHandle<Exception> { h ->
            h.execute(
                "INSERT INTO hog_namespace (catalog_id, namespace_id, name) VALUES (?, 1, 'ns')",
                catalogId,
            )
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot) VALUES (?, 1, 1)",
                catalogId,
            )
            var ordinal = 0
            for ((fieldId, spec) in listOf(
                1L to ("id" to "long"),
                2L to ("score" to "double"),
                3L to ("name" to "string"),
                4L to ("ts" to "timestamptz"),
            )) {
                h.execute(
                    """
                    INSERT INTO hog_column
                        (catalog_id, table_id, field_id, begin_snapshot, name, col_type, ordinal)
                    VALUES (?, 1, ?, 1, ?, ?, ?)
                    """,
                    catalogId,
                    fieldId,
                    spec.first,
                    spec.second,
                    ordinal++,
                )
            }
        }
        return catalogId
    }

    private fun seedDataFile(
        catalogId: Long,
        dataFileId: Long,
        path: String,
        recordCount: Long,
        fileSizeBytes: Long,
        footerSize: Long?,
    ) {
        jdbi.useHandle<Exception> { h ->
            h.execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, path,
                     record_count, file_size_bytes, footer_size, row_id_start, stats_state)
                VALUES (?, ?, 1, 1, ?, ?, ?, ?, 0, 'pending')
                """,
                catalogId,
                dataFileId,
                path,
                recordCount,
                fileSizeBytes,
                footerSize,
            )
        }
    }

    private fun statsState(
        catalogId: Long,
        dataFileId: Long,
    ): String =
        jdbi.withHandle<String, Exception> { h ->
            h.createQuery(
                "SELECT stats_state FROM hog_data_file WHERE catalog_id = ? AND data_file_id = ?",
            ).bind(0, catalogId).bind(1, dataFileId).mapTo(String::class.java).one()
        }

    private fun missingFieldIds(
        catalogId: Long,
        dataFileId: Long,
    ): Boolean =
        jdbi.withHandle<Boolean, Exception> { h ->
            h.createQuery(
                "SELECT missing_field_ids FROM hog_data_file WHERE catalog_id = ? AND data_file_id = ?",
            ).bind(0, catalogId).bind(1, dataFileId).mapTo(Boolean::class.java).one()
        }

    private data class StatsRow(
        val valueCount: Long,
        val nullCount: Long,
        val nanCount: Long?,
        val sizeBytes: Long?,
        val lower: ByteArray?,
        val upper: ByteArray?,
    )

    private fun statsRows(
        catalogId: Long,
        dataFileId: Long,
    ): Map<Long, StatsRow> =
        jdbi.withHandle<Map<Long, StatsRow>, Exception> { h ->
            h.createQuery(
                """
                SELECT field_id, value_count, null_count, nan_count, size_bytes,
                       lower_bound, upper_bound
                FROM hog_file_column_stats
                WHERE catalog_id = ? AND data_file_id = ?
                """,
            ).bind(0, catalogId).bind(1, dataFileId)
                .map { rs, _ ->
                    rs.getLong("field_id") to
                        StatsRow(
                            valueCount = rs.getLong("value_count"),
                            nullCount = rs.getLong("null_count"),
                            nanCount = rs.getObject("nan_count", java.lang.Long::class.java)?.toLong(),
                            sizeBytes = rs.getObject("size_bytes", java.lang.Long::class.java)?.toLong(),
                            lower = rs.getBytes("lower_bound"),
                            upper = rs.getBytes("upper_bound"),
                        )
                }
                .list().toMap()
        }

    private fun assertSampleStats(
        catalogId: Long,
        dataFileId: Long,
    ) {
        val stats = statsRows(catalogId, dataFileId)
        assertThat(stats).containsOnlyKeys(1L, 2L, 3L, 4L)

        with(stats[1L]!!) { // id: 0..24, no nulls
            assertThat(valueCount).isEqualTo(25)
            assertThat(nullCount).isEqualTo(0)
            assertThat(sizeBytes).isGreaterThan(0)
            assertThat(lower).isEqualTo(IcebergSingleValue.encodeLong(0))
            assertThat(upper).isEqualTo(IcebergSingleValue.encodeLong(24))
        }
        with(stats[2L]!!) { // score: 5 nulls, min 1.5, max 36.0
            assertThat(valueCount).isEqualTo(25)
            assertThat(nullCount).isEqualTo(5)
            assertThat(lower).isEqualTo(IcebergSingleValue.encodeDouble(1.5))
            assertThat(upper).isEqualTo(IcebergSingleValue.encodeDouble(36.0))
        }
        with(stats[3L]!!) { // name: 1 null, "row-00".."row-24"
            assertThat(valueCount).isEqualTo(25)
            assertThat(nullCount).isEqualTo(1)
            assertThat(lower).isEqualTo(IcebergSingleValue.encodeString("row-00"))
            assertThat(upper).isEqualTo(IcebergSingleValue.encodeString("row-24"))
        }
        with(stats[4L]!!) { // ts: micros since epoch
            assertThat(valueCount).isEqualTo(25)
            assertThat(nullCount).isEqualTo(0)
            assertThat(lower).isEqualTo(IcebergSingleValue.encodeTimestampMicros(EPOCH0 * 1_000_000L))
            assertThat(upper).isEqualTo(IcebergSingleValue.encodeTimestampMicros((EPOCH0 + 24) * 1_000_000L))
        }
    }

    // ---- tests -------------------------------------------------------------

    @Test
    fun `hydrates a pending file end to end - field ids present so the flag stays false`() {
        val catalogId = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/good.parquet"
        store.put(path, parquetBytes)
        // footer_size seeded -> exercises the ranged tail read.
        seedDataFile(catalogId, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertThat(missingFieldIds(catalogId, 1)).isFalse()
        assertSampleStats(catalogId, 1)

        // Nothing left pending.
        assertThat(hydrator.runOnce()).isEqualTo(0)
    }

    @Test
    fun `a file without field ids hydrates by name fallback but is flagged`() {
        val catalogId = seedCatalogAndTable()
        val idless = writeSampleParquet(sampleSchema(withIds = false))
        val path = "s3://$BUCKET/t1/idless.parquet"
        store.put(path, idless)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), idless.size.toLong(), footerSizeOf(idless))

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertThat(missingFieldIds(catalogId, 1)).isTrue()
        // Name fallback still produced honest stats.
        assertSampleStats(catalogId, 1)
    }

    @Test
    fun `the reserved _hog_row_id field id does not trip the flag`() {
        val catalogId = seedCatalogAndTable()
        // A compacted-style file: the sample schema (with ids) plus the
        // explicit row-id column under the reserved id.
        val schema =
            MessageType(
                "hoglake_test",
                sampleSchema(withIds = true).fields +
                    Types.required(PrimitiveType.PrimitiveTypeName.INT64)
                        .id(ROW_ID_FIELD_ID)
                        .named("_hog_row_id"),
            )
        val factory = SimpleGroupFactory(schema)
        val tmp = Files.createTempFile("hoglake-rowid", ".parquet")
        Files.deleteIfExists(tmp)
        ExampleParquetWriter.builder(LocalOutputFile(tmp))
            .withType(schema)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
            .build()
            .use { writer ->
                for (i in 0 until ROWS) {
                    val g = factory.newGroup()
                    g.add("id", i.toLong())
                    if (i % 5 != 0) g.add("score", i * 1.5)
                    if (i != 13) g.add("name", "row-%02d".format(i))
                    g.add("ts", (EPOCH0 + i) * 1_000_000L)
                    g.add("_hog_row_id", 1000L + i)
                    writer.write(g)
                }
            }
        val bytes = Files.readAllBytes(tmp)
        Files.deleteIfExists(tmp)

        val path = "s3://$BUCKET/t1/compacted.parquet"
        store.put(path, bytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), bytes.size.toLong(), footerSizeOf(bytes))

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertThat(missingFieldIds(catalogId, 1)).isFalse()
    }

    @Test
    fun `record count mismatch fails the file and writes no stats`() {
        val catalogId = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/mismatch.parquet"
        store.put(path, parquetBytes)
        // Registration lied: claims 26 rows, footer says 25.
        seedDataFile(catalogId, 1, path, ROWS + 1L, parquetBytes.size.toLong(), null)

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("failed")
        assertThat(statsRows(catalogId, 1)).isEmpty()
        val result =
            jdbi.withHandle<String, Exception> { h ->
                h.createQuery(
                    "SELECT result::text FROM hog_maintenance_run WHERE catalog_id = ? ORDER BY run_id DESC LIMIT 1",
                )
                    .bind(0, catalogId).mapTo(String::class.java).one()
            }
        val node = com.fasterxml.jackson.databind.ObjectMapper().readTree(result)
        assertThat(node["hydrated"].asLong()).isZero()
        assertThat(node["failed"].asLong()).isEqualTo(1)
    }

    @Test
    fun `a sweep transaction rollback records failure for every claimed catalog`() {
        val ids = listOf(seedCatalogAndTable(), seedCatalogAndTable())
        for ((i, id) in ids.withIndex()) {
            val path = "s3://$BUCKET/rollback-probe-$i.parquet"
            store.put(path, parquetBytes)
            seedDataFile(id, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)
        }
        jdbi.useHandle<Exception> { h ->
            h.execute(
                """
                CREATE FUNCTION reject_hydration_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.path LIKE '%/rollback-probe-%' AND NEW.stats_state = 'provided' THEN
                        RAISE EXCEPTION 'rollback-probe';
                    END IF;
                    RETURN NULL;
                END $$
                """,
            )
            h.execute(
                """
                CREATE CONSTRAINT TRIGGER reject_hydration_commit
                AFTER UPDATE ON hog_data_file DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW EXECUTE FUNCTION reject_hydration_commit()
                """,
            )
        }
        try {
            org.assertj.core.api.Assertions.assertThatThrownBy { hydrator.runOnce() }
                .rootCause().hasMessageContaining("rollback-probe")
            for (id in ids) {
                assertThat(statsState(id, 1)).isEqualTo("pending")
                val row =
                    jdbi.withHandle<Pair<String, String>, Exception> { h ->
                        h.createQuery(
                            """
                            SELECT status, error FROM hog_maintenance_run
                            WHERE catalog_id = ? ORDER BY run_id DESC LIMIT 1
                            """,
                        )
                            .bind(0, id).map { rs, _ -> rs.getString("status") to rs.getString("error") }.one()
                    }
                assertThat(row.first).isEqualTo("failed")
                assertThat(row.second).contains("rollback-probe")
            }
        } finally {
            jdbi.useHandle<Exception> { h ->
                h.execute("DROP TRIGGER reject_hydration_commit ON hog_data_file")
                h.execute("DROP FUNCTION reject_hydration_commit()")
                // Don't leave pending files for other sweep tests in this shared DB.
                h.execute("UPDATE hog_data_file SET stats_state = 'failed' WHERE path LIKE '%/rollback-probe-%'")
            }
        }
    }

    /**
     * MUTATION: increment `hoglake_stats_hydrated_total` or log the per-file
     * WARN/ERROR inside the sweep transaction, before commit, and the
     * rolled-back half goes red — the deferred trigger undoes the flip and
     * the file stays pending (#488). Skipping the post-commit emit makes
     * the committed half red.
     */
    @Test
    fun `a rolled-back sweep does not count or log files that stayed pending`() {
        val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
        Metrics.bind(registry)
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger(Hydrator::class.java) as Logger
        logger.addAppender(capture)
        try {
            val providedId = seedCatalogAndTable()
            val providedPath = "s3://$BUCKET/rollback-metrics-provided.parquet"
            store.put(providedPath, parquetBytes)
            seedDataFile(providedId, 1, providedPath, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)
            installDeferredReject("rollback-metrics-provided", "provided")
            try {
                assertThatThrownBy { hydrator.runOnce() }
                    .rootCause().hasMessageContaining("rollback-metrics-provided")
                assertThat(statsState(providedId, 1)).isEqualTo("pending")
                assertThat(hydratedCount(registry, "provided")).isZero()
                assertThat(hydratedCount(registry, "failed")).isZero()
                assertThat(hydratedCount(registry, "quarantined")).isZero()
                assertThat(outcomeLines(capture)).isEmpty()
            } finally {
                dropDeferredReject()
            }

            capture.list.clear()
            assertThat(hydrator.runOnce()).isEqualTo(1)
            assertThat(statsState(providedId, 1)).isEqualTo("provided")
            assertThat(hydratedCount(registry, "provided")).isEqualTo(1.0)
            assertThat(outcomeLines(capture)).isEmpty()

            val failedId = seedCatalogAndTable()
            val failedPath = "s3://$BUCKET/rollback-metrics-failed.parquet"
            store.put(failedPath, parquetBytes)
            // Registration lies about the row count, so the sweep marks the file failed.
            seedDataFile(failedId, 1, failedPath, ROWS + 1L, parquetBytes.size.toLong(), null)
            capture.list.clear()
            installDeferredReject("rollback-metrics-failed", "failed")
            try {
                assertThatThrownBy { hydrator.runOnce() }
                    .rootCause().hasMessageContaining("rollback-metrics-failed")
                assertThat(statsState(failedId, 1)).isEqualTo("pending")
                assertThat(hydratedCount(registry, "failed")).isZero()
                assertThat(outcomeLines(capture)).isEmpty()
            } finally {
                dropDeferredReject()
            }

            capture.list.clear()
            assertThat(hydrator.runOnce()).isEqualTo(1)
            assertThat(statsState(failedId, 1)).isEqualTo("failed")
            assertThat(hydratedCount(registry, "failed")).isEqualTo(1.0)
            assertThat(outcomeLines(capture).joinToString("\n") { it.formattedMessage })
                .contains("REGISTRATION MISMATCH")
        } finally {
            capture.stop()
            logger.detachAppender(capture)
            Metrics.clear()
            dropDeferredReject()
        }
    }

    /**
     * MUTATION: route the transient counter/warning through the post-commit
     * list and a throttle storm inside a rolled-back sweep goes silent.
     * Those signals describe an object-store event, not committed state, so
     * they must show even though the sweep rolls back (#488).
     */
    @Test
    fun `a transient fetch failure is counted and logged even when the sweep rolls back`() {
        val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
        Metrics.bind(registry)
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger(Hydrator::class.java) as Logger
        logger.addAppender(capture)
        val flakyPath = "s3://$BUCKET/rollback-transient-flaky.parquet"
        val flaky =
            object : ObjectStore(minio.s3URL, "us-east-1", minio.userName, minio.password, true) {
                override fun get(pathUri: String): ByteArray {
                    if (pathUri == flakyPath) throw IllegalStateException("simulated throttle")
                    return super.get(pathUri)
                }
            }
        try {
            val catalogId = seedCatalogAndTable()
            // data_file_id 1 (processed first) is throttled; 2 would flip to provided.
            seedDataFile(catalogId, 1, flakyPath, ROWS.toLong(), parquetBytes.size.toLong(), null)
            val goodPath = "s3://$BUCKET/rollback-transient-good.parquet"
            store.put(goodPath, parquetBytes)
            seedDataFile(catalogId, 2, goodPath, ROWS.toLong(), parquetBytes.size.toLong(), null)
            installDeferredReject("rollback-transient-good", "provided")
            try {
                assertThatThrownBy { Hydrator(jdbi, flaky).runOnce() }
                    .rootCause().hasMessageContaining("rollback-transient-good")
            } finally {
                dropDeferredReject()
            }
            assertThat(statsState(catalogId, 1)).isEqualTo("pending")
            assertThat(statsState(catalogId, 2)).isEqualTo("pending")
            // Outcome signals stay deferred and are discarded with the rollback...
            assertThat(hydratedCount(registry, "provided")).isZero()
            // ...the object-store event is not.
            assertThat(
                registry.find("hoglake_hydrator_transient_errors_total").tag("reason", "object_store")
                    .counter()?.count(),
            ).isEqualTo(1.0)
            assertThat(
                capture.list.filter { it.level == Level.WARN }.map { it.formattedMessage },
            ).anyMatch { it.contains("transient object-store failure hydrating file 1") }
        } finally {
            flaky.close()
            capture.stop()
            logger.detachAppender(capture)
            Metrics.clear()
            dropDeferredReject()
        }
    }

    /**
     * MUTATION: defer the "could not mark file failed" error and it is
     * discarded with the very rollback it explains: markFailed's UPDATE
     * fails inside a transaction Postgres has aborted, so the sweep's
     * COMMIT becomes a ROLLBACK and the operator would see no cause (#488).
     */
    @Test
    fun `a failed markFailed update is logged although the sweep rolls back`() {
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger(Hydrator::class.java) as Logger
        logger.addAppender(capture)
        try {
            val catalogId = seedCatalogAndTable()
            val path = "s3://$BUCKET/markfailed-rollback.parquet"
            store.put(path, parquetBytes)
            // Registration lies about the row count, so the sweep tries to mark the file failed.
            seedDataFile(catalogId, 1, path, ROWS + 1L, parquetBytes.size.toLong(), null)
            // A second file the aborted transaction cannot serve, so the sweep itself fails.
            val nextPath = "s3://$BUCKET/markfailed-rollback-next.parquet"
            store.put(nextPath, parquetBytes)
            seedDataFile(catalogId, 2, nextPath, ROWS.toLong(), parquetBytes.size.toLong(), null)
            jdbi.useHandle<Exception> { h ->
                h.execute(
                    """
                    CREATE FUNCTION reject_mark_failed() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.stats_state = 'failed' THEN
                            RAISE EXCEPTION 'mark-failed-probe';
                        END IF;
                        RETURN NEW;
                    END $$
                    """,
                )
                h.execute(
                    """
                    CREATE TRIGGER reject_mark_failed BEFORE UPDATE ON hog_data_file
                    FOR EACH ROW EXECUTE FUNCTION reject_mark_failed()
                    """,
                )
            }
            try {
                assertThatThrownBy { hydrator.runOnce() }
            } finally {
                jdbi.useHandle<Exception> { h ->
                    h.execute("DROP TRIGGER IF EXISTS reject_mark_failed ON hog_data_file")
                    h.execute("DROP FUNCTION IF EXISTS reject_mark_failed()")
                }
            }
            assertThat(statsState(catalogId, 1)).isEqualTo("pending")
            assertThat(statsState(catalogId, 2)).isEqualTo("pending")
            assertThat(
                capture.list.filter { it.level == Level.ERROR }.map { it.formattedMessage },
            ).anyMatch { it.contains("could not mark file 1 failed") }
        } finally {
            capture.stop()
            logger.detachAppender(capture)
        }
    }

    /**
     * Deferred constraint trigger: the named flip commits as a ROLLBACK.
     * [pathFragment] and [statsState] are fixed literals from this class.
     */
    private fun installDeferredReject(
        pathFragment: String,
        statsState: String,
    ) {
        val fragment = pathFragment.replace("'", "")
        val state = statsState.replace("'", "")
        jdbi.useHandle<Exception> { h ->
            h.execute(
                """
                CREATE FUNCTION reject_hydration_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.path LIKE '%/$fragment%' AND NEW.stats_state = '$state' THEN
                        RAISE EXCEPTION '$fragment';
                    END IF;
                    RETURN NULL;
                END $$
                """,
            )
            h.execute(
                """
                CREATE CONSTRAINT TRIGGER reject_hydration_commit
                AFTER UPDATE ON hog_data_file DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW EXECUTE FUNCTION reject_hydration_commit()
                """,
            )
        }
    }

    private fun dropDeferredReject() {
        jdbi.useHandle<Exception> { h ->
            h.execute("DROP TRIGGER IF EXISTS reject_hydration_commit ON hog_data_file")
            h.execute("DROP FUNCTION IF EXISTS reject_hydration_commit()")
        }
    }

    private fun hydratedCount(
        registry: PrometheusMeterRegistry,
        result: String,
    ): Double = registry.find("hoglake_stats_hydrated_total").tags("result", result).counter()?.count() ?: 0.0

    private fun outcomeLines(capture: ListAppender<ILoggingEvent>): List<ILoggingEvent> =
        capture.list.filter { it.level == Level.WARN || it.level == Level.ERROR }

    @Test
    fun `a missing object fails without wedging the next file`() {
        val catalogId = seedCatalogAndTable()
        val goodPath = "s3://$BUCKET/t1/after-missing.parquet"
        store.put(goodPath, parquetBytes)
        // data_file_id 1 (processed first) points at nothing.
        seedDataFile(catalogId, 1, "s3://$BUCKET/t1/nope.parquet", ROWS.toLong(), parquetBytes.size.toLong(), null)
        seedDataFile(catalogId, 2, goodPath, ROWS.toLong(), parquetBytes.size.toLong(), null)

        assertThat(hydrator.runOnce()).isEqualTo(2)
        assertThat(statsState(catalogId, 1)).isEqualTo("failed")
        assertThat(statsRows(catalogId, 1)).isEmpty()
        assertThat(statsState(catalogId, 2)).isEqualTo("provided")
        assertThat(statsRows(catalogId, 2)).containsOnlyKeys(1L, 2L, 3L, 4L)
    }

    private fun catalogName(catalogId: Long): String =
        jdbi.withHandle<String, Exception> { h ->
            h.createQuery("SELECT name FROM hog_catalog WHERE catalog_id = ?")
                .bind(0, catalogId).mapTo(String::class.java).one()
        }

    @Test
    fun `a transient store failure leaves the file pending and the next sweep hydrates it`() {
        // Pinned regression (bug hunt #8): S3 throttle/connection failures
        // used to flip files to terminal 'failed'. They must stay pending.
        val catalogId = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/transient.parquet"
        store.put(path, parquetBytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)

        // A store pointing at a closed port: every fetch fails with a
        // connection error — transient by classification.
        ObjectStore(
            endpoint = "http://127.0.0.1:9",
            region = "us-east-1",
            accessKey = "unused",
            secretKey = "unused",
            pathStyle = true,
        ).use { broken ->
            assertThat(Hydrator(jdbi, broken).runOnce()).isEqualTo(1)
        }
        assertThat(statsState(catalogId, 1)).isEqualTo("pending")
        assertThat(statsRows(catalogId, 1)).isEmpty()

        // The condition "clears" (the real store): same row hydrates.
        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertSampleStats(catalogId, 1)
    }

    @Test
    fun `rehydrate flips failed back to pending and the sweep retries them`() {
        val catalogId = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/rehydrate.parquet"
        store.put(path, parquetBytes)
        // Structural failure: the registration lies about record_count.
        seedDataFile(catalogId, 1, path, ROWS + 1L, parquetBytes.size.toLong(), null)
        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("failed")

        // Operator fixes the registration, then requeues the catalog.
        jdbi.useHandle<Exception> { h ->
            h.execute(
                "UPDATE hog_data_file SET record_count = ? WHERE catalog_id = ? AND data_file_id = 1",
                ROWS.toLong(),
                catalogId,
            )
        }
        val result = hydrator.rehydrateFailed(catalogName(catalogId))
        assertThat(result.requeued).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("pending")
        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
    }

    @Test
    fun `a dropped table's pending files are never claimed, and rehydrate refuses the table`() {
        // Since #193 a drop touches no file row, so a dropped table's
        // `pending` rows stay pending forever unless this sweep
        // declines them. Two things would go wrong if it did not: the
        // sweep would fetch footers from S3 to write stats onto rows
        // the retirement loop is about to delete, and — because the
        // claim is ordered by (catalog_id, data_file_id) and the sweep
        // is instance-wide — a big dropped table's backlog would sit at
        // the head of the queue and starve every live table behind it.
        //
        // It is also what lets the retirement batch's victim select
        // drop its `FOR UPDATE`: the hydrator was the only row-level
        // writer that could otherwise touch a dropped table's rows.
        val catalogId = seedCatalogAndTable()
        val live = "s3://$BUCKET/t1/live-table.parquet"
        val dropped = "s3://$BUCKET/t2/dropped-table.parquet"
        store.put(live, parquetBytes)
        store.put(dropped, parquetBytes)
        jdbi.useHandle<Exception> { h ->
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot, dropped_snapshot) " +
                    "VALUES (?, 2, 1, 2)",
                catalogId,
            )
            h.execute(
                """
                INSERT INTO hog_table_version
                    (catalog_id, table_id, begin_snapshot, end_snapshot, namespace_id, name)
                VALUES (?, 1, 1, NULL, 1, 't_live'), (?, 2, 1, 2, 1, 't_dropped')
                """,
                catalogId,
                catalogId,
            )
            // The dropped table's row is FIRST by data_file_id, which is
            // the order the claim uses: without the guard it is what a
            // limited sweep would pick.
            h.execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (?, 1, 2, 1, ?, ?, ?, 0, 'pending')
                """,
                catalogId,
                dropped,
                ROWS.toLong(),
                parquetBytes.size.toLong(),
            )
            h.execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (?, 2, 1, 1, ?, ?, ?, 0, 'pending')
                """,
                catalogId,
                live,
                ROWS.toLong(),
                parquetBytes.size.toLong(),
            )
        }

        // MUTATION: remove the `hog_table` join (or its
        // `dropped_snapshot IS NULL` clause) from `claimPending` and
        // this reds — the sweep processes two files and the dropped
        // table's row leaves 'pending'.
        assertThat(hydrator.runOnce()).describedAs("only the live table's file is work").isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("pending")
        assertThat(statsState(catalogId, 2)).isEqualTo("provided")

        // REHYDRATE, both forms. The named-table form resolves through
        // TableRepo.findLive, which excludes a dropped table, so it is
        // a 404 rather than a requeue of rows nothing will claim.
        val cat = catalogName(catalogId)
        org.assertj.core.api.Assertions.assertThatThrownBy {
            hydrator.rehydrateFailed(cat, "ns", "t_dropped")
        }.isInstanceOf(com.posthog.hoglake.model.HoglakeException.NotFound::class.java)

        // The whole-catalog form must skip it too. MUTATION: remove the
        // `EXISTS` clause from the requeue UPDATE and this reds — the
        // dropped table's failed row flips to 'pending' and joins a
        // backlog nothing drains, which the hydrator gauge then
        // reports as work.
        jdbi.useHandle<Exception> { h ->
            h.execute(
                "UPDATE hog_data_file SET stats_state = 'failed' WHERE catalog_id = ?",
                catalogId,
            )
        }
        assertThat(hydrator.rehydrateFailed(cat).requeued)
            .describedAs("only the live table's row is requeued")
            .isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("failed")
        assertThat(statsState(catalogId, 2)).isEqualTo("pending")
    }

    @Test
    fun `rehydrate table scope hits only that table and half a scope is a validation`() {
        val catalogId = seedCatalogAndTable()
        // A second table with its own failed file, plus a live version row
        // so the name resolves.
        jdbi.useHandle<Exception> { h ->
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot) VALUES (?, 2, 1)",
                catalogId,
            )
            h.execute(
                """
                INSERT INTO hog_table_version (catalog_id, table_id, begin_snapshot, namespace_id, name)
                VALUES (?, 1, 1, 1, 't_one'), (?, 2, 1, 1, 't_two')
                """,
                catalogId,
                catalogId,
            )
            for ((fileId, tableId) in listOf(1L to 1L, 2L to 2L)) {
                h.execute(
                    """
                    INSERT INTO hog_data_file
                        (catalog_id, data_file_id, table_id, begin_snapshot, path,
                         record_count, file_size_bytes, row_id_start, stats_state)
                    VALUES (?, ?, ?, 1, 's3://$BUCKET/t$tableId/failed.parquet', 10, 100, 0, 'failed')
                    """,
                    catalogId,
                    fileId,
                    tableId,
                )
            }
        }
        val cat = catalogName(catalogId)
        val scoped = hydrator.rehydrateFailed(cat, "ns", "t_two")
        assertThat(scoped.requeued).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("failed") // other table untouched
        assertThat(statsState(catalogId, 2)).isEqualTo("pending")

        org.assertj.core.api.Assertions.assertThatThrownBy { hydrator.rehydrateFailed(cat, "ns", null) }
            .isInstanceOf(com.posthog.hoglake.model.HoglakeException.Validation::class.java)
        org.assertj.core.api.Assertions.assertThatThrownBy { hydrator.rehydrateFailed(cat, "ns", "nope") }
            .isInstanceOf(com.posthog.hoglake.model.HoglakeException.NotFound::class.java)
    }

    @Test
    fun `name fallback binds at the file's begin snapshot, not live-at-hydration`() {
        // Pinned regression (bug hunt #9): drop+add same-name between the
        // commit and the sweep. The id-less file's stats must land under
        // the ORIGINAL field id (the incarnation the file was written
        // against), never the new one.
        val catalogId = seedCatalogAndTable()
        val idless = writeSampleParquet(sampleSchema(withIds = false))
        val path = "s3://$BUCKET/t1/idless-rebind.parquet"
        store.put(path, idless)
        // The file lands at snapshot 2 (columns began at snapshot 1).
        jdbi.useHandle<Exception> { h ->
            h.execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, path,
                     record_count, file_size_bytes, footer_size, row_id_start, stats_state)
                VALUES (?, 1, 1, 2, ?, ?, ?, ?, 0, 'pending')
                """,
                catalogId,
                path,
                ROWS.toLong(),
                idless.size.toLong(),
                footerSizeOf(idless),
            )
            // Snapshot 3: drop 'score' (field 2), add a NEW 'score' (field 5).
            h.execute(
                "UPDATE hog_column SET end_snapshot = 3 WHERE catalog_id = ? AND field_id = 2",
                catalogId,
            )
            h.execute(
                """
                INSERT INTO hog_column
                    (catalog_id, table_id, field_id, begin_snapshot, name, col_type, ordinal)
                VALUES (?, 1, 5, 3, 'score', 'double', 4)
                """,
                catalogId,
            )
        }

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        val stats = statsRows(catalogId, 1)
        // Everything under the ORIGINAL ids — 'score' under field 2, and
        // NOTHING under the new incarnation's field 5.
        assertThat(stats).containsOnlyKeys(1L, 2L, 3L, 4L)
        assertSampleStats(catalogId, 1)
    }

    @Test
    fun `whole-object fallback is capped - at the cap hydrates, over it fails structurally`() {
        // Pinned regression (bug hunt #11): the whole-object fallback used
        // to buffer arbitrarily large objects on the heap. file_size_bytes
        // is fabricated around the cap; footer_size is absent so both rows
        // take the fallback path.
        val catalogId = seedCatalogAndTable()
        val cap = parquetBytes.size.toLong()
        val atCap = "s3://$BUCKET/t1/at-cap.parquet"
        val overCap = "s3://$BUCKET/t1/over-cap.parquet"
        store.put(atCap, parquetBytes)
        store.put(overCap, parquetBytes)
        seedDataFile(catalogId, 1, atCap, ROWS.toLong(), cap, null)
        seedDataFile(catalogId, 2, overCap, ROWS.toLong(), cap + 1, null)

        val capped = Hydrator(jdbi, store, maxWholeObjectBytes = cap)
        assertThat(capped.runOnce()).isEqualTo(2)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided") // boundary: == cap is allowed
        assertThat(statsState(catalogId, 2)).isEqualTo("failed") // cap + 1: structural
        assertThat(statsRows(catalogId, 2)).isEmpty()
    }

    @Test
    fun `the whole-object cap does not bound a tail read`() {
        // The cap guards the whole-object fallback only: a file with a
        // usable footer_size reads its tail under any cap, here one byte
        // shorter than that tail.
        // MUTATION: bound the tail by the cap and the file falls to the
        // capped fallback and fails.
        val catalogId = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/tail-under-cap.parquet"
        store.put(path, parquetBytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)

        assertThat(Hydrator(jdbi, store, maxWholeObjectBytes = footerSize + 7).runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
    }

    @Test
    fun `an object longer than its registration still hydrates on PostgreSQL`() {
        // The Hoglite sweep holds its reads to the tenant's registration
        // (#675) and fails such a file; PostgreSQL reads as it did before,
        // the whole object, whatever file_size_bytes says.
        // MUTATION: give the Hydrator's FooterFetch a footer cap and the
        // read stops one byte past the registration: the file fails.
        val catalogId = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/longer-than-registered.parquet"
        store.put(path, parquetBytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), parquetBytes.size - 1L, null)

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
    }

    @Test
    fun `the claim shares the batch across catalogs instead of draining the lowest id first`() {
        // #269: one catalog's backlog used to sit at the head of an
        // instance-wide queue. Two catalogs with 5 pending each and a
        // limit of 4: two each, never four from the first.
        val a = seedCatalogAndTable()
        val b = seedCatalogAndTable()
        for (i in 1L..5L) {
            seedDataFile(a, i, "s3://$BUCKET/t1/fair-a-$i.parquet", ROWS.toLong(), 100, null)
            seedDataFile(b, i, "s3://$BUCKET/t1/fair-b-$i.parquet", ROWS.toLong(), 100, null)
        }
        val h = jdbi.open()
        try {
            h.begin()
            val claimed = hydrator.claimPending(h, 4)
            assertThat(claimed.groupBy { it.catalogId }.mapValues { it.value.size })
                .containsEntry(a, 2)
                .containsEntry(b, 2)
        } finally {
            h.rollback()
            h.close()
        }
    }

    @Test
    fun `unused share flows to a catalog with more work, continuing past what it already holds`() {
        // Catalog a has 1 pending, b has 6, limit 6: a takes its one, b
        // takes its share of 3 and then the 2 nobody else wanted — the
        // same 5 distinct rows a single ordered claim would have given it,
        // never a row twice (our own locks are not skipped by SKIP LOCKED).
        val a = seedCatalogAndTable()
        val b = seedCatalogAndTable()
        seedDataFile(a, 1, "s3://$BUCKET/t1/flow-a-1.parquet", ROWS.toLong(), 100, null)
        for (i in 1L..6L) seedDataFile(b, i, "s3://$BUCKET/t1/flow-b-$i.parquet", ROWS.toLong(), 100, null)
        val h = jdbi.open()
        try {
            h.begin()
            val claimed = hydrator.claimPending(h, 6)
            assertThat(claimed).hasSize(6)
            assertThat(claimed.filter { it.catalogId == a }).hasSize(1)
            val fromB = claimed.filter { it.catalogId == b }.map { it.dataFileId }
            assertThat(fromB).hasSize(5).doesNotHaveDuplicates()
        } finally {
            h.rollback()
            h.close()
        }
    }

    @Test
    fun `an ended pending row is not claimed`() {
        // Compacted away or expired before the hydrator reached it: its
        // stats would land on a row no scan returns, after a footer read
        // for nothing. MUTATION: drop `end_snapshot IS NULL` from the
        // claim and this reads 2.
        val catalogId = seedCatalogAndTable()
        seedDataFile(catalogId, 1, "s3://$BUCKET/t1/ended.parquet", ROWS.toLong(), 100, null)
        seedDataFile(catalogId, 2, "s3://$BUCKET/t1/alive.parquet", ROWS.toLong(), 100, null)
        jdbi.useHandle<Exception> { h ->
            h.execute("UPDATE hog_data_file SET end_snapshot = 2 WHERE catalog_id = ? AND data_file_id = 1", catalogId)
        }
        val h = jdbi.open()
        try {
            h.begin()
            assertThat(hydrator.claimPending(h, 10).map { it.dataFileId }).containsExactly(2L)
        } finally {
            h.rollback()
            h.close()
        }
    }

    // ---- the size floor (#432): it gates the stats rows, not the read ----

    private fun lastSweep(catalogId: Long): com.fasterxml.jackson.databind.JsonNode =
        jdbi.withHandle<String, Exception> { h ->
            h.createQuery(
                "SELECT result::text FROM hog_maintenance_run WHERE catalog_id = ? ORDER BY run_id DESC LIMIT 1",
            ).bind(0, catalogId).mapTo(String::class.java).one()
        }.let { com.fasterxml.jackson.databind.ObjectMapper().readTree(it) }

    /** A real sample file registered pending; returns its size. */
    private fun seedRealFile(
        catalogId: Long,
        dataFileId: Long,
        bytes: ByteArray = parquetBytes,
    ): Long {
        val path = "s3://$BUCKET/t1/floor-$dataFileId.parquet"
        store.put(path, bytes)
        seedDataFile(catalogId, dataFileId, path, ROWS.toLong(), bytes.size.toLong(), footerSizeOf(bytes))
        return bytes.size.toLong()
    }

    @Test
    fun `a file below the floor is provided with no stats rows, its footer still checked`() {
        // MUTATION: ignore the floor (write the rows anyway) and the stats
        // rows appear; drop the counter increment and the ledger reads 0.
        val catalogId = seedCatalogAndTable()
        val size = seedRealFile(catalogId, 1)
        assertThat(Hydrator(jdbi, store, minFileBytes = size + 1).runOnce()).isEqualTo(1)

        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertThat(statsRows(catalogId, 1)).describedAs("no rows under the floor").isEmpty()
        // Everything else the footer read decides is decided as for any file.
        assertThat(missingFieldIds(catalogId, 1)).isFalse()
        assertThat(splitOffsets(catalogId, 1)).isNotNull().isNotEmpty()
        val sweep = lastSweep(catalogId)
        assertThat(sweep["hydrated"].asLong()).isEqualTo(1)
        assertThat(sweep["stats_skipped_below_floor"].asLong()).isEqualTo(1)
    }

    @Test
    fun `a file exactly at the floor gets its rows, and floor 0 writes rows for every file`() {
        // MUTATION: `<` -> `<=` in the floor test and the at-the-floor
        // file loses its rows.
        val catalogId = seedCatalogAndTable()
        val size = seedRealFile(catalogId, 1)
        assertThat(Hydrator(jdbi, store, minFileBytes = size).runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertThat(statsRows(catalogId, 1)).hasSize(4)
        assertThat(lastSweep(catalogId).has("stats_skipped_below_floor"))
            .describedAs("a zero is omitted from the stored row (NON_DEFAULT)")
            .isFalse()

        val other = seedCatalogAndTable()
        seedRealFile(other, 1)
        assertThat(Hydrator(jdbi, store, minFileBytes = 0).runOnce()).isEqualTo(1)
        assertThat(statsRows(other, 1)).hasSize(4)
    }

    // ---- DDL over the hydrator's verdicts (#445) -------------------------
    //
    // A REAL catalog (CatalogService, CommitService) rather than the raw
    // seed above, because the guard under test is AlterService's and it
    // addresses the table by name.

    /** Catalog [cat] with `ns.t` under the sample schema; every service built on the test's Jdbi. */
    private fun ddlTable(cat: String): Triple<CatalogService, CommitService, AlterService> {
        val catalogs = CatalogService(jdbi)
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(
            cat,
            "ns",
            "t",
            listOf(
                ColumnDef("id", ColType.LONG, nullable = false),
                ColumnDef("score", ColType.DOUBLE),
                ColumnDef("name", ColType.STRING),
                ColumnDef("ts", ColType.TIMESTAMPTZ),
            ),
        )
        return Triple(catalogs, CommitService(jdbi), AlterService(jdbi))
    }

    /**
     * Upload [bytes] under [cat] and register them DEFERRED (no
     * column_stats, so `pending`). [footerSize] null registers without
     * one, which sends the hydrator down the whole-object fallback.
     */
    private fun commitDeferred(
        cat: String,
        commits: CommitService,
        name: String,
        bytes: ByteArray,
        recordCount: Long = ROWS.toLong(),
        footerSize: Long? = footerSizeOf(bytes),
    ): String {
        val path = "s3://$BUCKET/$cat/$name.parquet"
        store.put(path, bytes)
        commits.commit(
            cat,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ns",
                            "t",
                            listOf(FileRegistration(path, recordCount, bytes.size.toLong(), footerSize)),
                        ),
                    ),
            ),
        )
        return path
    }

    private fun rowByPath(path: String): Map<String, Any?> =
        jdbi.withHandle<Map<String, Any?>, Exception> { h ->
            h.createQuery("SELECT stats_state, missing_field_ids FROM hog_data_file WHERE path = ?")
                .bind(0, path).mapToMap().one()
        }

    private fun addOp(name: String) = AlterOp.AddColumn(ColumnDef(name, ColType.LONG))

    private fun assertRefusedIdless(
        alter: AlterService,
        cat: String,
        vararg ops: AlterOp,
    ) {
        for (op in ops) {
            assertThatThrownBy { alter.alterTable(cat, "ns", "t", listOf(op)) }
                .describedAs("%s", op::class.simpleName)
                .isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
                .hasMessageContaining("id-less")
        }
    }

    @Test
    fun `an id-less file below the floor is still flagged missing_field_ids, and the flag blocks DDL`() {
        // The field-id verdict is what the under-floor footer read still
        // buys (#432 kept the read; #445 narrowed what the verdict gates).
        val cat = "floor-idless"
        val (_, commits, alter) = ddlTable(cat)
        val idless = writeSampleParquet(sampleSchema(withIds = false))
        val path = commitDeferred(cat, commits, "tiny-idless", idless)
        assertThat(Hydrator(jdbi, store, minFileBytes = idless.size + 1L).runOnce()).isEqualTo(1)
        val row = rowByPath(path)
        assertThat(row["stats_state"]).isEqualTo("provided")
        assertThat(row["missing_field_ids"]).isEqualTo(true)
        assertThat(
            jdbi.withHandle<Long, Exception> { h ->
                h.createQuery(
                    """
                    SELECT count(*) FROM hog_file_column_stats s
                    JOIN hog_data_file f USING (catalog_id, data_file_id) WHERE f.path = ?
                    """,
                )
                    .bind(0, path).mapTo(Long::class.java).one()
            },
        ).isZero()
        // A flagged file under the floor is as much of a blocker as one
        // over it: the floor spares the rows, not the verdict.
        assertRefusedIdless(alter, cat, addOp("added"), AlterOp.RenameColumn("name", "label"))
    }

    @Test
    fun `add_column and rename_column succeed over pending files, before and after the floored sweep`() {
        // #432's shape left tiny files `provided` without rows so that
        // the DDL guard of the day — which refused over `pending` — would
        // clear. #445 removed that clause: the DDLs go through WHILE the
        // files are pending, and go through again once the floored sweep
        // has read the footers and found ids. MUTATION: restore the
        // pending clause and the first alter is refused.
        val cat = "floor-ddl"
        val (_, commits, alter) = ddlTable(cat)
        for (i in 1..2) commitDeferred(cat, commits, "f$i", parquetBytes)

        val pendingShape =
            alter.alterTable(
                cat,
                "ns",
                "t",
                listOf(addOp("added_while_pending"), AlterOp.RenameColumn("name", "label")),
            )
                .columns.map { it.def.name }
        assertThat(pendingShape).contains("added_while_pending", "label").doesNotContain("name")

        val floored = Hydrator(jdbi, store, minFileBytes = parquetBytes.size + 1L)
        assertThat(floored.runOnce()).isEqualTo(2)

        val columns =
            alter.alterTable(cat, "ns", "t", listOf(addOp("added"), AlterOp.RenameColumn("label", "title")))
                .columns.map { it.def.name }
        assertThat(columns).contains("added", "title").doesNotContain("label")
    }

    @Test
    fun `a rename can precede the flag - the sweep then flags the file, the gauge rises, the next rename is refused`() {
        // THE RACE, pinned as what it is: the flag is an after-the-fact
        // audit, not a guard. A deferred id-less file is trusted until
        // the sweep reaches it, so the first rename lands; what the
        // sweep buys is that no SECOND rename does, and that the
        // operator can see why (`hoglake_missing_field_id_files`). The
        // first rename's damage (the id-less file's `name` column now
        // reads as NULL under `label`) is the same damage an inline-stats
        // id-less file has always done, undetected.
        val cat = "rename-race"
        val (_, commits, alter) = ddlTable(cat)
        val registry = SimpleMeterRegistry()
        val metrics = CatalogMetrics(jdbi, registry)

        fun flaggedGauge(): Double? {
            metrics.sampleOnce()
            return registry.find("hoglake_missing_field_id_files").tag("catalog", cat).gauge()?.value()
        }
        val path = commitDeferred(cat, commits, "idless", writeSampleParquet(sampleSchema(withIds = false)))
        assertThat(flaggedGauge()).isEqualTo(0.0)

        val renamed =
            alter.alterTable(cat, "ns", "t", listOf(AlterOp.RenameColumn("name", "label")))
                .columns.map { it.def.name }
        assertThat(renamed).describedAs("before the sweep the file is trusted").contains("label")

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(rowByPath(path)["missing_field_ids"]).isEqualTo(true)
        assertThat(flaggedGauge()).isEqualTo(1.0)
        assertRefusedIdless(alter, cat, AlterOp.RenameColumn("label", "title"), addOp("added"))
    }

    /**
     * The production path for "failed without a verdict": an id-less
     * file registered without a footer_size and over the whole-object
     * cap fails structurally BEFORE any byte is parsed, so markFailed has
     * no verdict and COALESCE keeps the default. Returns the file's path.
     */
    private fun failWithoutVerdict(
        cat: String,
        commits: CommitService,
    ): String {
        val idless = writeSampleParquet(sampleSchema(withIds = false))
        val path = commitDeferred(cat, commits, "idless-over-cap", idless, footerSize = null)
        assertThat(Hydrator(jdbi, store, maxWholeObjectBytes = idless.size - 1L).runOnce()).isEqualTo(1)
        assertThat(rowByPath(path)).containsEntry("stats_state", "failed").containsEntry("missing_field_ids", false)
        return path
    }

    @Test
    fun `a failure before the footer parse leaves the file unflagged, and the guard trusts it`() {
        // #445: an unflagged `failed` file is trusted exactly as an
        // inline-stats file is. MUTATION: restore the pending/failed
        // clause and both alters are refused.
        val cat = "no-verdict"
        val (_, commits, alter) = ddlTable(cat)
        failWithoutVerdict(cat, commits)
        val shape =
            alter.alterTable(cat, "ns", "t", listOf(addOp("added_while_failed"), AlterOp.RenameColumn("name", "label")))
                .columns.map { it.def.name }
        assertThat(shape).contains("added_while_failed", "label").doesNotContain("name")
    }

    @Test
    fun `the late verdict - a rehydrate under a cap the file fits flags it, and the next DDL is refused`() {
        // The same file, read on a second sweep whose cap it fits: the
        // footer parses, the flag lands, the guard refuses. MUTATION:
        // negate the missing_field_ids predicate and the refusal is gone.
        val cat = "late-verdict"
        val (_, commits, alter) = ddlTable(cat)
        val path = failWithoutVerdict(cat, commits)
        assertThat(hydrator.rehydrateFailed(cat).requeued).isEqualTo(1)
        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(rowByPath(path)).containsEntry("stats_state", "provided").containsEntry("missing_field_ids", true)
        assertRefusedIdless(alter, cat, AlterOp.RenameColumn("name", "label"), addOp("added_after_flag"))
    }

    @Test
    fun `a failed verdict keeps its flag through a rehydrate and a second sweep`() {
        // An id-less file whose registration lies about its row count:
        // the footer parses, the verdict is written, and the file fails
        // on the mismatch. `failed` is trusted now (#445), but the FLAG
        // is what the guard reads, and nothing on the rehydrate path
        // clears it: the requeue flips only stats_state, and the second
        // sweep writes the same verdict again.
        val cat = "failed-verdict"
        val (_, commits, alter) = ddlTable(cat)
        val idless = writeSampleParquet(sampleSchema(withIds = false))
        val path = commitDeferred(cat, commits, "idless-miscounted", idless, recordCount = ROWS + 1L)
        val rename = AlterOp.RenameColumn("name", "label")

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(rowByPath(path)).containsEntry("stats_state", "failed").containsEntry("missing_field_ids", true)
        assertRefusedIdless(alter, cat, rename, addOp("added"))

        assertThat(hydrator.rehydrateFailed(cat).requeued).isEqualTo(1)
        assertThat(rowByPath(path))
            .describedAs("the requeue flips the state and leaves the verdict")
            .containsEntry("stats_state", "pending").containsEntry("missing_field_ids", true)
        assertRefusedIdless(alter, cat, rename, addOp("added"))

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(rowByPath(path)).containsEntry("stats_state", "failed").containsEntry("missing_field_ids", true)
        assertRefusedIdless(alter, cat, rename, addOp("added"))
    }

    @Test
    fun `the claim's starting catalog rotates by the catalogs served`() {
        // Two catalogs, one pending row each, a limit of 1: the first
        // sweep serves one of them and the next must serve the other.
        // MUTATION: drop the rotation (start at 0 every sweep) and both
        // sweeps serve the lower id.
        val a = seedCatalogAndTable()
        val b = seedCatalogAndTable()
        seedDataFile(a, 1, "s3://$BUCKET/t1/rot-a.parquet", ROWS.toLong(), 100, null)
        seedDataFile(b, 1, "s3://$BUCKET/t1/rot-b.parquet", ROWS.toLong(), 100, null)

        fun sweep(): Long {
            val h = jdbi.open()
            try {
                h.begin()
                return hydrator.claimPending(h, 1).single().catalogId
            } finally {
                h.rollback()
                h.close()
            }
        }
        val first = sweep()
        val second = sweep()
        assertThat(setOf(first, second)).containsExactlyInAnyOrder(a, b)
        // And round again: the third sweep is back to the first.
        assertThat(sweep()).isEqualTo(first)
    }

    @Test
    fun `a catalog whose claim times out loses its share, and no other catalog's sweep`() {
        // A dropped table's pending rows are index entries the claim
        // walks and the hog_table join discards — every sweep, until
        // retirement deletes them. Half a million of them, unvacuumed
        // so each is a heap fetch, against a 50 ms claim timeout: that
        // catalog's claim is cancelled, and the sweep — ONE transaction
        // — must still hydrate the healthy catalog's file. MUTATION:
        // claim without the savepoint and the cancelled statement
        // aborts the transaction; the healthy file stays pending.
        val wedged = seedCatalogAndTable()
        val healthy = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/healthy.parquet"
        store.put(path, parquetBytes)
        seedDataFile(healthy, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)
        jdbi.useHandle<Exception> { h ->
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot, dropped_snapshot) VALUES (?, 2, 1, 2)",
                wedged,
            )
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, path,
                                           record_count, file_size_bytes, row_id_start, stats_state)
                SELECT ?, g, 2, 1, 's3://$BUCKET/t2/backlog-' || g, 1, 1, g, 'pending'
                  FROM generate_series(1, 500000) g
                """,
                wedged,
            )
        }
        val registry = io.micrometer.core.instrument.simple.SimpleMeterRegistry()
        com.posthog.hoglake.observability.Metrics.bind(registry)
        val bounded = Hydrator(jdbi, store, claimTimeoutMs = 50)
        assertThat(bounded.runOnce()).isEqualTo(1)
        assertThat(statsState(healthy, 1)).isEqualTo("provided")
        assertThat(
            registry.find("hoglake_hydrator_claim_timeouts_total").tag("catalog", catalogName(wedged)).counter()
                ?.count(),
        ).isEqualTo(1.0)
        // The sweep's own statement budget is back to the session's
        // after the claim: the per-file work ran under it, and so does
        // a plain statement on a fresh transaction.
        assertThat(
            jdbi.withHandle<String, Exception> { h ->
                h.createQuery("SELECT current_setting('statement_timeout')").mapTo(String::class.java).one()
            },
        ).isNotEqualTo("50ms")
    }

    @Test
    fun `rehydrate leaves an ended failed row alone - the sweep would never take it`() {
        // An ended row the claim skips must not be requeued to a state
        // nothing drains. MUTATION: drop `end_snapshot IS NULL` from the
        // requeue and `requeued` reads 2 with a pending row forever.
        val catalogId = seedCatalogAndTable()
        seedDataFile(catalogId, 1, "s3://$BUCKET/t1/failed-live.parquet", ROWS.toLong(), 100, null)
        seedDataFile(catalogId, 2, "s3://$BUCKET/t1/failed-ended.parquet", ROWS.toLong(), 100, null)
        jdbi.useHandle<Exception> { h ->
            h.execute("UPDATE hog_data_file SET stats_state = 'failed' WHERE catalog_id = ?", catalogId)
            h.execute("UPDATE hog_data_file SET end_snapshot = 2 WHERE catalog_id = ? AND data_file_id = 2", catalogId)
        }
        assertThat(hydrator.rehydrateFailed(catalogName(catalogId)).requeued).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("pending")
        assertThat(statsState(catalogId, 2)).isEqualTo("failed")
    }

    @Test
    fun `concurrent claims are disjoint - FOR UPDATE SKIP LOCKED`() {
        // Pinned regression (bug hunt #12): N replicas used to select the
        // same pending head and burn N x the S3 GETs on identical files.
        val catalogId = seedCatalogAndTable()
        seedDataFile(catalogId, 1, "s3://$BUCKET/t1/claim-a.parquet", ROWS.toLong(), 100, null)
        seedDataFile(catalogId, 2, "s3://$BUCKET/t1/claim-b.parquet", ROWS.toLong(), 100, null)

        val h1 = jdbi.open()
        val h2 = jdbi.open()
        try {
            h1.begin()
            h2.begin()
            val first = hydrator.claimPending(h1, 1)
            assertThat(first).hasSize(1)
            val second = hydrator.claimPending(h2, 10)
            // Disjoint sets: the second replica skips the first's locked row.
            assertThat(second.map { it.dataFileId }).doesNotContainAnyElementsOf(first.map { it.dataFileId })
            assertThat(first.map { it.dataFileId } + second.map { it.dataFileId })
                .containsExactlyInAnyOrder(1L, 2L)
        } finally {
            h1.rollback()
            h2.rollback()
            h1.close()
            h2.close()
        }
    }

    @Test
    fun `background loop hydrates and a non-positive interval is a no-op`() {
        // interval <= 0: nothing registers, close is safe.
        com.posthog.hoglake.BackgroundLoops().use { it.register("hydrator", 0) { hydrator.runOnce() } }
        com.posthog.hoglake.BackgroundLoops().use { it.register("hydrator", -1) { hydrator.runOnce() } }

        val catalogId = seedCatalogAndTable()
        val path = "s3://$BUCKET/t1/loop.parquet"
        store.put(path, parquetBytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)

        com.posthog.hoglake.BackgroundLoops().use { loops ->
            loops.register("hydrator", 50) { hydrator.runOnce() }
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                assertThat(statsState(catalogId, 1)).isEqualTo("provided")
            }
        }
    }

    // ---- split_offsets ----------------------------------------------------

    private fun splitOffsets(
        catalogId: Long,
        dataFileId: Long,
    ): List<Long>? =
        jdbi.withHandle<List<Long>?, Exception> { h ->
            h.createQuery(
                "SELECT split_offsets FROM hog_data_file WHERE catalog_id = ? AND data_file_id = ?",
            ).bind(0, catalogId).bind(1, dataFileId)
                .map { rs, _ -> rs.getBigintListOrNull("split_offsets") }
                .one()
        }

    /**
     * The sample schema behind a leading low-cardinality `bucket` column
     * (i % 2, field id 5 — not a catalog column, so the hydrator binds no
     * stats to it). parquet-java drops a dictionary that does not pay for
     * itself, which a row group of seven unique ids never does, so without
     * this lead column the dictionary arm of the starting-position rule
     * would never be exercised.
     */
    private fun bucketFirstSchema(): MessageType =
        MessageType(
            "hoglake_test",
            listOf(Types.required(PrimitiveType.PrimitiveTypeName.INT64).id(5).named("bucket")) +
                sampleSchema(withIds = true).fields,
        )

    @Test
    fun `a multi-row-group file stores each row group's first column chunk start as split_offsets`() {
        val catalogId = seedCatalogAndTable()
        val bytes = writeSampleParquet(bucketFirstSchema(), rowGroupRows = 7)
        val (expected, dictionaryFirst) = ThriftRowGroupStarts.of(bytes)
        // 25 rows at 7 per group: 7 + 7 + 7 + 4. Pinned so a writer
        // change that silently made this a one-group file cannot pass.
        assertThat(expected).hasSize(4)
        // The two-value `bucket` column leads every row group and keeps
        // its dictionary, so the list must be the DICTIONARY page
        // offsets, not the data page ones (the arm a wrong rule misses).
        assertThat(dictionaryFirst).isEqualTo(4)
        val path = "s3://$BUCKET/t1/rowgroups.parquet"
        store.put(path, bytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), bytes.size.toLong(), footerSizeOf(bytes))

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertThat(splitOffsets(catalogId, 1)).containsExactlyElementsOf(expected)
        // Stats still aggregate across all four groups.
        assertSampleStats(catalogId, 1)
    }

    @Test
    fun `a single-row-group file stores a one-element list`() {
        val catalogId = seedCatalogAndTable()
        val expected = ThriftRowGroupStarts.of(parquetBytes).offsets
        assertThat(expected).hasSize(1)
        val path = "s3://$BUCKET/t1/one-group.parquet"
        store.put(path, parquetBytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(splitOffsets(catalogId, 1)).containsExactlyElementsOf(expected)
    }

    @Test
    fun `over the row-group cap the file still hydrates, with no split_offsets`() {
        val catalogId = seedCatalogAndTable()
        val bytes = writeSampleParquet(bucketFirstSchema(), rowGroupRows = 7)
        val path = "s3://$BUCKET/t1/over-cap.parquet"
        store.put(path, bytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), bytes.size.toLong(), footerSizeOf(bytes))
        // Four row groups against a cap of three. The production cap
        // (100,000) is pinned on constructed metadata in
        // FooterSplitOffsetsTest; this is the same branch end to end.
        val capped = Hydrator(jdbi, store, maxSplitOffsetRowGroups = 3)

        assertThat(capped.runOnce()).isEqualTo(1)
        assertThat(statsState(catalogId, 1)).isEqualTo("provided")
        assertThat(splitOffsets(catalogId, 1)).isNull()
        assertSampleStats(catalogId, 1)
    }

    @Test
    fun `the footer replaces a list the pending registration shipped`() {
        val catalogId = seedCatalogAndTable()
        val expected = ThriftRowGroupStarts.of(parquetBytes).offsets
        val path = "s3://$BUCKET/t1/shipped.parquet"
        store.put(path, parquetBytes)
        seedDataFile(catalogId, 1, path, ROWS.toLong(), parquetBytes.size.toLong(), footerSize)
        jdbi.useHandle<Exception> { h ->
            h.execute("UPDATE hog_data_file SET split_offsets = '{1,2}' WHERE catalog_id = ?", catalogId)
        }

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(splitOffsets(catalogId, 1)).containsExactlyElementsOf(expected)
    }
}
