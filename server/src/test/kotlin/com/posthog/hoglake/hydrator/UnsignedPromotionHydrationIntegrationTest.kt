package com.posthog.hoglake.hydrator

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.testing.TestImages
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.jdbi.v3.core.Handle
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.containers.MinIOContainer
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/**
 * The regression fence for the unsigned-bounds bug class, walked end to
 * end through the real services rather than asserted on a hand-built
 * footer.
 *
 * The scenario is ordinary, which is the point. A client declares a
 * column as `long` and writes it the way pyarrow and DuckDB natively
 * write unsigned 32-bit data — parquet INT32 with INT(32, unsigned) —
 * then registers with DEFERRED stats, so the HYDRATOR, not the writer,
 * produces the bounds. Nothing here is a type error: a long column's
 * domain contains every uint32 value, and the file is exactly what a
 * foreign writer emits.
 *
 * Read with a sign extension, the file's max of 4294967295 became -1:
 * an upper bound BELOW the lower bound, which every range pruner reads
 * as "no rows can match" — the file silently disappears from scans while
 * every count and status field still looks healthy.
 *
 * (This used to arrive via a uint32 -> long PROMOTION. That rung left
 * the matrix when PROMOTIONS was pinned to DuckLake's documented set,
 * but the defect never depended on it: the hazard is a foreign file's
 * annotation, and declaring the column long up front reaches it just as
 * directly.)
 */
@Tag("integration")
class UnsignedPromotionHydrationIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val jdbi get() = db.jdbi

    private val catalogs by lazy { CatalogService(jdbi) }
    private val commits by lazy { CommitService(jdbi) }
    private val hydrator by lazy { Hydrator(jdbi, store) }

    @AfterEach
    fun tearDown() = db.close()

    private companion object {
        const val BUCKET = "hoglake-unsigned-test"

        /** The unsigned domain's edges: 0, the sign boundary, and the max. */
        val VALUES = listOf(0, Int.MIN_VALUE, -1) // bits for 0, 2^31, 2^32-1
        const val MIN_UNSIGNED = 0L
        const val MAX_UNSIGNED = 4_294_967_295L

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

        /**
         * A file shaped exactly like pyarrow's or DuckDB's native uint32
         * output: INT32 physical, INT(32, unsigned) logical. parquet-java
         * computes this chunk's min/max in UNSIGNED order because of that
         * annotation, so the stored max really is the 0xFFFFFFFF bits.
         */
        fun unsignedInt32Parquet(fieldId: Int): ByteArray {
            val schema =
                MessageType(
                    "hoglake_test",
                    Types.optional(PrimitiveType.PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.intType(32, false))
                        .id(fieldId)
                        .named("v"),
                )
            val tmp = Files.createTempFile("hoglake-unsigned", ".parquet")
            return try {
                Files.deleteIfExists(tmp)
                val factory = SimpleGroupFactory(schema)
                ExampleParquetWriter.builder(LocalOutputFile(tmp))
                    .withType(schema)
                    .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                    .build()
                    .use { w -> for (bits in VALUES) w.write(factory.newGroup().append("v", bits)) }
                Files.readAllBytes(tmp)
            } finally {
                Files.deleteIfExists(tmp)
            }
        }

        fun footerSizeOf(bytes: ByteArray): Long =
            ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(ByteOrder.LITTLE_ENDIAN).int.toLong()

        /**
         * A parquet file of [schema] holding [rows], written without field
         * ids unless [schema] has them, [rowGroupRows] rows to a row group
         * when given.
         */
        fun parquetOf(
            schema: MessageType,
            rowGroupRows: Int? = null,
            rows: (SimpleGroupFactory) -> List<Group>,
        ): ByteArray {
            val tmp = Files.createTempFile("hoglake-promote", ".parquet")
            return try {
                Files.deleteIfExists(tmp)
                ExampleParquetWriter.builder(LocalOutputFile(tmp))
                    .withType(schema)
                    .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                    .apply { rowGroupRows?.let { withRowGroupRowCountLimit(it) } }
                    .build()
                    .use { w -> rows(SimpleGroupFactory(schema)).forEach(w::write) }
                Files.readAllBytes(tmp)
            } finally {
                Files.deleteIfExists(tmp)
            }
        }

        /** An id-less file of one INT32 column `v`, [rowGroupRows] rows to a row group when given. */
        fun idlessInts(
            vararg values: Int,
            rowGroupRows: Int? = null,
        ): ByteArray =
            parquetOf(
                MessageType("hoglake_test", Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("v")),
                rowGroupRows,
            ) { factory ->
                values.map { factory.newGroup().append("v", it) }
            }
    }

    @Test
    fun `a foreign unsigned int32 file hydrates correctly under a long column`() {
        val cat = "unsigned-long"
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.LONG)))
        val fieldId = catalogs.getTable(cat, "ns", "t").columns.single().fieldId

        val bytes = unsignedInt32Parquet(Math.toIntExact(fieldId))
        val path = "s3://$BUCKET/t/unsigned.parquet"
        store.put(path, bytes)
        commits.commit(
            cat,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ns",
                            "t",
                            listOf(
                                FileRegistration(
                                    path = path,
                                    recordCount = VALUES.size.toLong(),
                                    fileSizeBytes = bytes.size.toLong(),
                                    footerSize = footerSizeOf(bytes),
                                    // Deferred stats: the HYDRATOR decodes this
                                    // footer, which is the path under test.
                                    columnStats = null,
                                ),
                            ),
                        ),
                    ),
            ),
        )

        assertThat(hydrator.runOnce()).isEqualTo(1)

        val (lower, upper) = boundsOf(cat, fieldId)
        assertThat(lower).describedAs("lower bound was written").isNotNull()
        assertThat(upper).describedAs("upper bound was written").isNotNull()

        // Decode under the LIVE column type, exactly as a pruner does.
        val live = catalogs.getTable(cat, "ns", "t").columns.single().def.type
        val lo = IcebergSingleValue.decode(live, lower!!) as Long
        val hi = IcebergSingleValue.decode(live, upper!!) as Long

        // The invariant that the bug broke, asserted first because it is
        // the one that makes the file vanish from scans.
        assertThat(lo)
            .describedAs("lower bound must not exceed the upper bound")
            .isLessThanOrEqualTo(hi)
        assertThat(lo).isEqualTo(MIN_UNSIGNED)
        assertThat(hi).describedAs("0xFFFFFFFF must zero-extend, not become -1").isEqualTo(MAX_UNSIGNED)
    }

    @Test
    fun `the same file under a uint32 column produces byte-identical bounds`() {
        // The control. uint32 and long share a mapped Iceberg type, so
        // the DECLARED type must not change a single byte of the stored
        // bound — if it did, the two columns would prune differently over
        // identical data, and the "bounds are the mapped type's encoding"
        // invariant would be false.
        val cat = "unsigned-uint32"
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.UINT32)))
        val fieldId = catalogs.getTable(cat, "ns", "t").columns.single().fieldId

        val bytes = unsignedInt32Parquet(Math.toIntExact(fieldId))
        val path = "s3://$BUCKET/t2/unsigned.parquet"
        store.put(path, bytes)
        commits.commit(
            cat,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ns",
                            "t",
                            listOf(
                                FileRegistration(
                                    path = path,
                                    recordCount = VALUES.size.toLong(),
                                    fileSizeBytes = bytes.size.toLong(),
                                    footerSize = footerSizeOf(bytes),
                                    columnStats = null,
                                ),
                            ),
                        ),
                    ),
            ),
        )
        assertThat(hydrator.runOnce()).isEqualTo(1)

        val (lower, upper) = boundsOf(cat, fieldId)
        assertThat(IcebergSingleValue.decode(ColType.UINT32, lower!!)).isEqualTo(MIN_UNSIGNED)
        assertThat(IcebergSingleValue.decode(ColType.UINT32, upper!!)).isEqualTo(MAX_UNSIGNED)

        // The same bytes the long column stored for the same file.
        assertThat(lower).isEqualTo(IcebergSingleValue.encode(ColType.LONG, MIN_UNSIGNED))
        assertThat(upper).isEqualTo(IcebergSingleValue.encode(ColType.LONG, MAX_UNSIGNED))
    }

    @Test
    fun `an id-less file pending across an int to long promote gets 8-byte bounds`() {
        // The promote re-encodes only stats that exist; this file gets its
        // own in the sweep, bound by name at its begin_snapshot, where v
        // is still an INT. Its bounds must be the live LONG's width.
        val cat = "idless-promote"
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT)))
        val fieldId = catalogs.getTable(cat, "ns", "t").columns.single().fieldId

        commitDeferred(cat, mapOf("s3://$BUCKET/t3/idless.parquet" to idlessInts(-3, 7)))
        AlterService(jdbi).alterTable(cat, "ns", "t", listOf(AlterOp.PromoteColumn("v", ColType.LONG)))

        assertThat(hydrator.runOnce()).isEqualTo(1)

        val (lower, upper) = boundsOf(cat, fieldId)
        assertThat(lower).isEqualTo(IcebergSingleValue.encode(ColType.LONG, -3L))
        assertThat(upper).isEqualTo(IcebergSingleValue.encode(ColType.LONG, 7L))
    }

    @Test
    fun `an id-less file pending across a nested float to double promote gets 8-byte bounds`() {
        // The struct leaf takes its live type by field id at any depth, and
        // float widens like int: a retype of top-level columns only, or of
        // ints only, leaves these bounds at 4 bytes under a live DOUBLE.
        val cat = "idless-nested-promote"
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(
            cat,
            "ns",
            "t",
            listOf(ColumnDef("s", ColType.STRUCT, children = listOf(ColumnDef("f", ColType.FLOAT)))),
        )
        val fieldId =
            catalogs.getTable(cat, "ns", "t").columns.single().children.single().fieldId

        val schema =
            MessageType(
                "hoglake_test",
                Types.optionalGroup()
                    .addField(Types.optional(PrimitiveType.PrimitiveTypeName.FLOAT).named("f"))
                    .named("s"),
            )
        val bytes =
            parquetOf(schema) { factory ->
                listOf(1.5f, -2.25f).map { v -> factory.newGroup().also { it.addGroup("s").append("f", v) } }
            }
        commitDeferred(cat, mapOf("s3://$BUCKET/t4/idless-nested.parquet" to bytes))
        AlterService(jdbi).alterTable(cat, "ns", "t", listOf(AlterOp.PromoteColumn("s.f", ColType.DOUBLE)))

        assertThat(hydrator.runOnce()).isEqualTo(1)

        val (lower, upper) = boundsOf(cat, fieldId)
        assertThat(lower).isEqualTo(IcebergSingleValue.encode(ColType.DOUBLE, -2.25))
        assertThat(upper).isEqualTo(IcebergSingleValue.encode(ColType.DOUBLE, 1.5))
    }

    @Test
    fun `a promote that commits mid-sweep still leaves the sweep's bounds at 8 bytes`() {
        // The race the promote stats fence closes (#729): file a is bound
        // under INT and its 4-byte bounds aggregated, then the promote
        // commits before the sweep does, so its stats scan never sees them.
        // The sweep's type read before its COMMIT must widen them; file b,
        // read after the promote, binds the LONG directly.
        val cat = "promote-mid-sweep"
        val (fieldId, a, b) = promoteMidSweep(cat, listOf(AlterOp.PromoteColumn("v", ColType.LONG)))
        assertLongBounds(boundsOf(cat, fieldId, a), -3L, 7L)
        assertLongBounds(boundsOf(cat, fieldId, b), 1L, 2L)
    }

    @Test
    fun `a promote then a drop mid-sweep still widens the bounds a pinned snapshot reads`() {
        // P2 of the #729 review: once v is dropped it has no live row, but a
        // snapshot between the promote and the drop reads v as LONG, and
        // file a is in it. The sweep must widen by v's LATEST type.
        val cat = "promote-drop-mid-sweep"
        val (fieldId, a, _) =
            promoteMidSweep(
                cat,
                listOf(AlterOp.PromoteColumn("v", ColType.LONG)),
                listOf(AlterOp.DropColumn("v")),
            )
        assertLongBounds(boundsOf(cat, fieldId, a), -3L, 7L)
    }

    @Test
    fun `an id-less file pending across a promote then a drop gets 8-byte bounds`() {
        // The same P2 on the binding itself: the file binds v by name at
        // its begin_snapshot, where v is still an INT, and v has no live
        // row by the sweep. Its type must be v's latest, the LONG. The
        // sweep's end-of-sweep type read takes the latest too, so only a
        // live-only lookup in BOTH places fails this.
        val cat = "idless-promote-drop"
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT), ColumnDef("w", ColType.STRING)))
        val fieldId = catalogs.getTable(cat, "ns", "t").columns.first { it.def.name == "v" }.fieldId

        commitDeferred(cat, mapOf("s3://$BUCKET/t8/idless.parquet" to idlessInts(-3, 7)))
        val alter = AlterService(jdbi)
        alter.alterTable(cat, "ns", "t", listOf(AlterOp.PromoteColumn("v", ColType.LONG)))
        alter.alterTable(cat, "ns", "t", listOf(AlterOp.DropColumn("v")))

        assertThat(hydrator.runOnce()).isEqualTo(1)

        assertLongBounds(boundsOf(cat, fieldId), -3L, 7L)
    }

    /**
     * Two id-less files a and b of `v INT` in [cat], swept with each of
     * [alters] committed, in order, between a's footer read and b's.
     * Returns v's field id and the two paths.
     */
    private fun promoteMidSweep(
        cat: String,
        vararg alters: List<AlterOp>,
    ): Triple<Long, String, String> {
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT), ColumnDef("w", ColType.STRING)))
        val fieldId = catalogs.getTable(cat, "ns", "t").columns.first { it.def.name == "v" }.fieldId
        val a = "s3://$BUCKET/$cat/a.parquet"
        val b = "s3://$BUCKET/$cat/b.parquet"
        commitDeferred(cat, linkedMapOf(a to idlessInts(-3, 7), b to idlessInts(1, 2)))

        val fetched = mutableListOf<String>()
        val racing =
            object : ObjectStore(minio.s3URL, "us-east-1", minio.userName, minio.password, true) {
                fun fetching(pathUri: String) {
                    if (pathUri == b && a in fetched && b !in fetched) {
                        // On another connection, bounded: a promote that waited
                        // on this sweep would never return and fail here.
                        CompletableFuture.runAsync {
                            for (ops in alters) AlterService(jdbi).alterTable(cat, "ns", "t", ops)
                        }.get(30, TimeUnit.SECONDS)
                    }
                    fetched += pathUri
                }

                override fun get(pathUri: String): ByteArray {
                    fetching(pathUri)
                    return super.get(pathUri)
                }

                override fun getTail(
                    pathUri: String,
                    startInclusive: Long,
                ): ByteArray {
                    fetching(pathUri)
                    return super.getTail(pathUri, startInclusive)
                }
            }

        assertThat(Hydrator(jdbi, racing).runOnce()).isEqualTo(2)

        assertThat(fetched).containsExactly(a, b)
        return Triple(fieldId, a, b)
    }

    @Test
    fun `a promote that reaches its stats scan during a sweep's narrow writes waits for the sweep's commit`() {
        // The other order: the sweep holds the fence for its re-check and has
        // not committed its 4-byte row, which the promote's scan cannot see
        // yet. The promote must wait for that COMMIT, then widen the row.
        val cat = "promote-waits"
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT)))
        val fieldId = catalogs.getTable(cat, "ns", "t").columns.single().fieldId
        val path = "s3://$BUCKET/t6/a.parquet"
        commitDeferred(cat, mapOf(path to idlessInts(-3, 7)))
        val (catalogId, dataFileId) =
            jdbi.withHandle<Pair<Long, Long>, Exception> { h ->
                h.createQuery("SELECT catalog_id, data_file_id FROM hog_data_file WHERE path = :path")
                    .bind("path", path)
                    .map { rs, _ -> rs.getLong("catalog_id") to rs.getLong("data_file_id") }
                    .one()
            }

        lateinit var promote: CompletableFuture<Void>
        jdbi.useTransaction<Exception> { h ->
            // The sweep's tail, by hand: the shared fence, then its row.
            assertThat(Locks.tryAcquirePromoteStatsFenceShared(h, catalogId)).isTrue()
            h.createUpdate(
                """
                INSERT INTO hog_file_column_stats
                    (catalog_id, data_file_id, field_id, value_count, null_count, lower_bound, upper_bound)
                VALUES (:catalogId, :dataFileId, :fieldId, 2, 0, :lower, :upper)
                """,
            )
                .bind("catalogId", catalogId)
                .bind("dataFileId", dataFileId)
                .bind("fieldId", fieldId)
                .bind("lower", IcebergSingleValue.encode(ColType.INT, -3))
                .bind("upper", IcebergSingleValue.encode(ColType.INT, 7))
                .execute()
            promote =
                CompletableFuture.runAsync {
                    AlterService(jdbi).alterTable(cat, "ns", "t", listOf(AlterOp.PromoteColumn("v", ColType.LONG)))
                }
            await().atMost(Duration.ofSeconds(30)).until { fenceWaiters(catalogId) == 1 }
            assertThat(promote).isNotDone()
        }
        promote.get(30, TimeUnit.SECONDS)

        assertLongBounds(boundsOf(cat, fieldId), -3L, 7L)
    }

    @Test
    fun `a sweep that finds a promote holding the fence leaves its narrow file pending`() {
        // The hydrator's side of the fence: the promote holds it and has
        // run its stats scan, which could not see the sweep's uncommitted
        // 4-byte row, and its LONG is not committed yet either, so the
        // sweep binds the INT. The sweep must not wait for that COMMIT
        // (#729 review P1) nor write the 4-byte row: the file stays
        // pending, and the next sweep binds the LONG.
        val cat = "sweep-defers"
        catalogs.createCatalog(cat, "s3://$BUCKET/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT)))
        val fieldId = catalogs.getTable(cat, "ns", "t").columns.single().fieldId
        val path = "s3://$BUCKET/t7/a.parquet"
        commitDeferred(cat, mapOf(path to idlessInts(-3, 7)))
        val catalogId = catalogs.getCatalog(cat).catalogId

        withMeters { meters ->
            jdbi.useTransaction<Exception> { h ->
                promoteByHand(h, catalogId, fieldId)
                // Bounded: a sweep that waited on this transaction would
                // never return and fail here.
                assertThat(CompletableFuture.supplyAsync { hydrator.runOnce() }.get(30, TimeUnit.SECONDS))
                    .isEqualTo(1)
                assertThat(statsStateOf(path)).isEqualTo("pending")
                assertThat(statsRows(path)).isZero()
            }
            // MUTATION: drop the counter and a catalog whose promotes keep
            // its files pending shows only in the ledger.
            assertThat(transientErrors(meters, "promote_fence")).isEqualTo(1.0)
        }

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertThat(statsStateOf(path)).isEqualTo("provided")
        assertLongBounds(boundsOf(cat, fieldId), -3L, 7L)
    }

    @Test
    fun `a promote holding one catalog's fence holds back only that catalog's narrow files`() {
        // #729 review P1: a sweep that WAITED on catalog A's fence held
        // every catalog's claimed files, and their commit, behind A's DDL.
        // With A's fence held by an uncommitted promote, the sweep must
        // return at once, write catalog B's narrow file and A's file
        // without narrow bounds, and leave only A's narrow file pending.
        val catA = "fence-held"
        val catB = "fence-free"
        for (cat in listOf(catA, catB)) {
            // Data paths must be disjoint across catalogs.
            catalogs.createCatalog(cat, "s3://$BUCKET/$cat/")
            catalogs.createNamespace(cat, "ns")
            catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT)))
            catalogs.createTable(cat, "ns", "u", listOf(ColumnDef("v", ColType.LONG)))
        }
        val fieldA = catalogs.getTable(catA, "ns", "t").columns.single().fieldId
        val fieldB = catalogs.getTable(catB, "ns", "t").columns.single().fieldId
        val narrowA = "s3://$BUCKET/$catA/narrow.parquet"
        val wideA = "s3://$BUCKET/$catA/wide.parquet"
        val narrowB = "s3://$BUCKET/$catB/narrow.parquet"
        commitDeferred(catA, mapOf(narrowA to idlessInts(-3, 7)))
        commitDeferred(catA, mapOf(wideA to idlessInts(4, 5)), table = "u")
        commitDeferred(catB, mapOf(narrowB to idlessInts(-1, 9)))
        val catalogIdA = catalogs.getCatalog(catA).catalogId

        jdbi.useTransaction<Exception> { h ->
            promoteByHand(h, catalogIdA, fieldA)
            assertThat(CompletableFuture.supplyAsync { hydrator.runOnce() }.get(30, TimeUnit.SECONDS)).isEqualTo(3)
            assertThat(statsStateOf(narrowA)).isEqualTo("pending")
            assertThat(statsStateOf(wideA)).isEqualTo("provided")
            assertThat(statsStateOf(narrowB)).isEqualTo("provided")
        }
        val (lowerB, upperB) = boundsOf(catB, fieldB, narrowB)
        assertThat(lowerB).isEqualTo(IcebergSingleValue.encode(ColType.INT, -1))
        assertThat(upperB).isEqualTo(IcebergSingleValue.encode(ColType.INT, 9))

        assertThat(hydrator.runOnce()).isEqualTo(1)
        assertLongBounds(boundsOf(catA, fieldA, narrowA), -3L, 7L)
    }

    @Test
    fun `a sweep past its staged narrow entries leaves the rest pending for the next`() {
        // #729 review P2: narrow files wait, footer and all, for the
        // sweep's last statements, so their number is capped by stats
        // entries, not files. With a budget of one entry the first narrow
        // file is staged (one always is), the second is left pending,
        // and a file without narrow bounds is written as usual.
        val cat = "staged-budget"
        catalogs.createCatalog(cat, "s3://$BUCKET/$cat/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT)))
        catalogs.createTable(cat, "ns", "u", listOf(ColumnDef("v", ColType.LONG)))
        val first = "s3://$BUCKET/$cat/first.parquet"
        val second = "s3://$BUCKET/$cat/second.parquet"
        val wide = "s3://$BUCKET/$cat/wide.parquet"
        commitDeferred(cat, mapOf(first to idlessInts(-3, 7)))
        commitDeferred(cat, mapOf(second to idlessInts(1, 2)))
        commitDeferred(cat, mapOf(wide to idlessInts(4, 5)), table = "u")
        val budgeted = Hydrator(jdbi, store, maxStagedNarrowEntries = 1)

        withMeters { meters ->
            // MUTATION: stage every narrow file regardless of the budget and `second` is provided here.
            assertThat(budgeted.runOnce()).isEqualTo(3)
            // MUTATION: drop the counter and a catalog over the budget every
            // sweep, its footers re-read and discarded, shows only in the ledger.
            assertThat(transientErrors(meters, "staged_budget")).isEqualTo(1.0)
        }
        assertThat(listOf(first, second, wide).map(::statsStateOf)).containsExactly("provided", "pending", "provided")
        assertThat(statsRows(second)).isZero()
        val result = sweepResult(cat)
        assertThat(listOf("claimed", "hydrated", "failed", "transient").map { result[it].asLong() })
            .containsExactly(3L, 2L, 0L, 1L)

        assertThat(budgeted.runOnce()).isEqualTo(1)
        assertThat(statsStateOf(second)).isEqualTo("provided")
    }

    @Test
    fun `past the staged budget a table's later files are left pending unread`() {
        // #729 review P2: a footer read only to be discarded is repeated
        // every sweep the backlog lasts. Once one of a table's narrow
        // files is over the budget, its later files are not read: one
        // whose object is gone stays pending instead of being failed.
        val cat = "staged-unread"
        catalogs.createCatalog(cat, "s3://$BUCKET/$cat/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT)))
        val first = "s3://$BUCKET/$cat/first.parquet"
        val second = "s3://$BUCKET/$cat/second.parquet"
        val gone = "s3://$BUCKET/$cat/gone.parquet"
        commitDeferred(cat, mapOf(first to idlessInts(-3, 7)))
        commitDeferred(cat, mapOf(second to idlessInts(1, 2)))
        commits.commit(
            cat,
            CommitRequest(appends = listOf(TableAppend("ns", "t", listOf(FileRegistration(gone, 2, 100))))),
        )
        val budgeted = Hydrator(jdbi, store, maxStagedNarrowEntries = 1)

        withMeters { meters ->
            // MUTATION: read every file of the deferred table and `gone` is failed here.
            assertThat(budgeted.runOnce()).isEqualTo(3)
            assertThat(transientErrors(meters, "staged_budget")).isEqualTo(2.0)
        }
        assertThat(listOf(first, second, gone).map(::statsStateOf)).containsExactly("provided", "pending", "pending")
        // The next sweep stages `second` and reads `gone`, which fails.
        assertThat(budgeted.runOnce()).isEqualTo(2)
        assertThat(listOf(second, gone).map(::statsStateOf)).containsExactly("provided", "failed")
    }

    @Test
    fun `a narrow file's split offsets count toward the staged budget`() {
        // #729 review: a narrow file's offset list waits for [writeNarrow]
        // with its stats, so each offset counts one entry. `first` is one
        // stats entry and three row groups, four entries; `second` is one
        // and one, two. Over a budget of five `second` is left pending.
        // The two sizes differ so that leaving offsets out of either the
        // budget check or the running count, or both, stages `second`.
        val cat = "staged-offsets"
        catalogs.createCatalog(cat, "s3://$BUCKET/$cat/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT)))
        val first = "s3://$BUCKET/$cat/first.parquet"
        val second = "s3://$BUCKET/$cat/second.parquet"
        commitDeferred(cat, mapOf(first to idlessInts(-3, 7, 9, rowGroupRows = 1)), rows = 3)
        commitDeferred(cat, mapOf(second to idlessInts(1, 2, 3)), rows = 3)
        val budgeted = Hydrator(jdbi, store, maxStagedNarrowEntries = 5)

        withMeters { meters ->
            // MUTATION: count only `prepared.aggs.size` in the check, the sum or both and `second` is staged.
            assertThat(budgeted.runOnce()).isEqualTo(2)
            assertThat(transientErrors(meters, "staged_budget")).isEqualTo(1.0)
        }
        assertThat(listOf(first, second).map(::statsStateOf)).containsExactly("provided", "pending")
        assertThat(splitOffsetsOf(first)).hasSize(3)
        assertThat(statsRows(second)).isZero()
    }

    @Test
    fun `a narrow file wider than the staged budget is still staged when it comes first`() {
        // The budget skips a narrow file only once another is staged:
        // otherwise a file with more stats entries than the budget, a
        // table past 250,000 columns, would stay pending forever, its
        // footer re-read every sweep. With a budget of one entry, `two`'s
        // two entries are staged, and `one` is then left pending.
        val cat = "staged-first"
        catalogs.createCatalog(cat, "s3://$BUCKET/$cat/")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("v", ColType.INT), ColumnDef("w", ColType.INT)))
        catalogs.createTable(cat, "ns", "u", listOf(ColumnDef("v", ColType.INT)))
        val two = "s3://$BUCKET/$cat/two.parquet"
        val one = "s3://$BUCKET/$cat/one.parquet"
        val schema =
            MessageType(
                "hoglake_test",
                Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("v"),
                Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("w"),
            )
        val rows =
            parquetOf(schema) { f -> listOf(f.newGroup().append("v", -3).append("w", 7), f.newGroup().append("v", 4)) }
        commitDeferred(cat, mapOf(two to rows))
        commitDeferred(cat, mapOf(one to idlessInts(1, 2)), table = "u")
        val budgeted = Hydrator(jdbi, store, maxStagedNarrowEntries = 1)

        // MUTATION: drop `staged > 0 &&` and `two` is skipped every sweep, never provided.
        assertThat(budgeted.runOnce()).isEqualTo(2)
        assertThat(listOf(two, one).map(::statsStateOf)).containsExactly("provided", "pending")
        assertThat(statsRows(two)).isEqualTo(2)
        assertThat(statsRows(one)).isZero()
    }

    /**
     * A width-changing promote of [fieldId] to LONG, by hand on [h] and
     * left uncommitted: the exclusive fence, then the column's INT row
     * ended and its LONG row begun at the next snapshot.
     */
    private fun promoteByHand(
        h: Handle,
        catalogId: Long,
        fieldId: Long,
    ) {
        Locks.acquirePromoteStatsFence(h, catalogId)
        val snapshot =
            h.createQuery("SELECT last_snapshot_id + 1 FROM hog_catalog WHERE catalog_id = :catalogId")
                .bind("catalogId", catalogId)
                .mapTo(Long::class.javaObjectType)
                .one()
        h.createUpdate(
            """
            UPDATE hog_column SET end_snapshot = :snapshot
            WHERE catalog_id = :catalogId AND field_id = :fieldId AND end_snapshot IS NULL
            """,
        )
            .bind("snapshot", snapshot)
            .bind("catalogId", catalogId)
            .bind("fieldId", fieldId)
            .execute()
        h.createUpdate(
            """
            INSERT INTO hog_column (catalog_id, table_id, field_id, begin_snapshot, name, col_type,
                                    type_params, nullable, ordinal, parent_field_id)
            SELECT catalog_id, table_id, field_id, :snapshot, name, 'long',
                   type_params, nullable, ordinal, parent_field_id
            FROM hog_column
            WHERE catalog_id = :catalogId AND field_id = :fieldId AND end_snapshot = :snapshot
            """,
        )
            .bind("snapshot", snapshot)
            .bind("catalogId", catalogId)
            .bind("fieldId", fieldId)
            .execute()
    }

    /** Runs [block] with [Metrics] bound to a fresh registry. */
    private fun withMeters(block: (SimpleMeterRegistry) -> Unit) {
        val meters = SimpleMeterRegistry()
        Metrics.bind(meters)
        try {
            block(meters)
        } finally {
            Metrics.clear()
            meters.close()
        }
    }

    private fun transientErrors(
        meters: SimpleMeterRegistry,
        reason: String,
    ): Double? = meters.find("hoglake_hydrator_transient_errors_total").tag("reason", reason).counter()?.count()

    /** The newest hydrator ledger row's result for [catalog]. */
    private fun sweepResult(catalog: String): JsonNode =
        jdbi.withHandle<JsonNode, Exception> { h ->
            ObjectMapper().readTree(
                h.createQuery(
                    """
                    SELECT CAST(result AS text) FROM hog_maintenance_run
                    WHERE task = 'hydrator'
                      AND catalog_id = (SELECT catalog_id FROM hog_catalog WHERE name = :catalog)
                    ORDER BY run_id DESC LIMIT 1
                    """,
                )
                    .bind("catalog", catalog)
                    .mapTo(String::class.java)
                    .one(),
            )
        }

    private fun statsStateOf(path: String): String =
        jdbi.withHandle<String, Exception> { h ->
            h.createQuery("SELECT stats_state FROM hog_data_file WHERE path = :path")
                .bind("path", path)
                .mapTo(String::class.java)
                .one()
        }

    private fun splitOffsetsOf(path: String): List<Long> =
        jdbi.withHandle<List<Long>, Exception> { h ->
            h.createQuery("SELECT unnest(split_offsets) FROM hog_data_file WHERE path = :path")
                .bind("path", path)
                .mapTo(Long::class.javaObjectType)
                .list()
        }

    private fun statsRows(path: String): Int =
        jdbi.withHandle<Int, Exception> { h ->
            h.createQuery(
                """
                SELECT count(*) FROM hog_file_column_stats s
                JOIN hog_data_file f ON f.catalog_id = s.catalog_id AND f.data_file_id = s.data_file_id
                WHERE f.path = :path
                """,
            )
                .bind("path", path)
                .mapTo(Int::class.javaObjectType)
                .one()
        }

    /** [bounds] are [lower]..[upper] in the 8-byte LONG encoding. */
    private fun assertLongBounds(
        bounds: Pair<ByteArray?, ByteArray?>,
        lower: Long,
        upper: Long,
    ) {
        assertThat(bounds.first).isEqualTo(IcebergSingleValue.encode(ColType.LONG, lower))
        assertThat(bounds.second).isEqualTo(IcebergSingleValue.encode(ColType.LONG, upper))
    }

    /** Sessions waiting on [catalogId]'s promote stats fence. */
    private fun fenceWaiters(catalogId: Long): Int =
        jdbi.withHandle<Int, Exception> { h ->
            h.createQuery(
                """
                SELECT count(*) FROM pg_locks
                WHERE locktype = 'advisory' AND NOT granted
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND classid::bigint = :cls AND objid::bigint = :catalogId AND objsubid = 1
                """,
            )
                .bind("cls", Locks.PROMOTE_STATS_FENCE_LOCK_CLASS.toLong())
                .bind("catalogId", catalogId)
                .mapTo(Int::class.javaObjectType)
                .one()
        }

    /**
     * Registers [files] (path -> bytes, in order, [rows] rows each) in one
     * append to `ns.<table>`, stats deferred to the hydrator.
     */
    private fun commitDeferred(
        catalog: String,
        files: Map<String, ByteArray>,
        rows: Long = 2,
        table: String = "t",
    ) {
        for ((path, bytes) in files) store.put(path, bytes)
        commits.commit(
            catalog,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ns",
                            table,
                            files.map { (path, bytes) ->
                                FileRegistration(path, rows, bytes.size.toLong(), footerSizeOf(bytes))
                            },
                        ),
                    ),
            ),
        )
    }

    /** The one live stats row's bounds, straight from the hydrator's output. */
    private fun boundsOf(
        catalog: String,
        fieldId: Long,
        path: String? = null,
    ): Pair<ByteArray?, ByteArray?> =
        jdbi.withHandle<Pair<ByteArray?, ByteArray?>, Exception> { h ->
            h.createQuery(
                """
                SELECT s.lower_bound, s.upper_bound
                FROM hog_file_column_stats s
                JOIN hog_catalog c ON c.catalog_id = s.catalog_id
                JOIN hog_data_file f ON f.catalog_id = s.catalog_id AND f.data_file_id = s.data_file_id
                WHERE c.name = :catalog AND s.field_id = :fieldId
                  AND (CAST(:path AS text) IS NULL OR f.path = :path)
                """,
            )
                .bind("catalog", catalog)
                .bind("fieldId", fieldId)
                .bind("path", path)
                .map { rs, _ -> rs.getBytes("lower_bound") to rs.getBytes("upper_bound") }
                .one()
        }
}
