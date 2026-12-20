package com.posthog.hoglake.db

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.service.MetadataDbAlterBackend
import com.posthog.hoglake.store.NamespaceFence
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * Shared behavioral parity contract for [MetadataDbAlterBackend] covering all
 * 12 [AlterOp] variants, multi-op atomic chaining, width-changing promote stats
 * re-encoding (4-byte -> 8-byte), id-less file guards, object-prefix invariants,
 * no-op variant shredding, and DDL fences (`expectedTableUuid`, `readSnapshot`).
 *
 * Subclassed once against real PostgreSQL and once against real converged
 * Hoglite so both engines execute the exact same SQL.
 */
abstract class MetadataDbAlterContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private fun leInt(v: Int): ByteArray = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(v).array()

    private fun leLong(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    private data class SeededTable(
        val catalog: String,
        val dataPath: String,
        val catalogId: Long,
        val namespaceId: Long,
        val tableId: Long,
        val tableUuid: UUID,
        val fence: NamespaceFence,
    )

    private fun seedTable(
        prefix: String,
        withFile: Boolean = false,
        missingFieldIds: Boolean = false,
    ): SeededTable {
        val (catalog, dataPath) = freshCatalog(prefix)
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        val tableUuid = UUID.randomUUID()
        val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)

        db.writeBatch(catalog, "seed-alter-fixture") {
            execute(
                """
                UPDATE hog_catalog
                   SET last_snapshot_id = 1, schema_version = 1,
                       next_namespace_id = 2, next_table_id = 2, next_file_id = 5
                 WHERE catalog_id = :cid
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                ${d.insertIgnorePrefix()} hog_snapshot
                    (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
                VALUES (:cid, 1, :ts, 1, 'alice', 'create table')
                ${d.insertIgnoreSuffix("catalog_id, snapshot_id")}
                """,
                mapOf("cid" to cid, "ts" to now),
            )
            execute(
                """
                INSERT INTO hog_namespace
                    (catalog_id, namespace_id, name, dropped, created_at, contained_field, contained_value)
                VALUES (:cid, 1, 'analytics', ${d.boolLit(false)}, :ts, 'team_id', 42)
                """,
                mapOf("cid" to cid, "ts" to now),
            )
            execute(
                """
                INSERT INTO hog_table
                    (catalog_id, table_id, table_uuid, created_snapshot, next_field_id)
                VALUES (:cid, 1, :uuid, 1, 7)
                """,
                mapOf("cid" to cid, "uuid" to d.bindUuid(tableUuid)),
            )
            execute(
                """
                INSERT INTO hog_table_version
                    (catalog_id, table_id, begin_snapshot, namespace_id, name, comment, properties)
                VALUES (:cid, 1, 1, 1, 'Events', 'initial', ${d.jsonParam("props")})
                """,
                mapOf("cid" to cid, "props" to "{}"),
            )
            // Columns:
            //   1: id (int, non-null)
            //   2: team_id (long, non-null)
            //   3: payload (variant, nullable)
            //   4: meta (struct, nullable) -> 5: meta.tag (string, nullable), 6: meta.score (int, nullable)
            val cols =
                listOf(
                    arrayOf<Any?>(1L, null, "id", ColType.INT.wire, false, 0),
                    arrayOf<Any?>(2L, null, "team_id", ColType.LONG.wire, false, 1),
                    arrayOf<Any?>(3L, null, "payload", ColType.VARIANT.wire, true, 2),
                    arrayOf<Any?>(4L, null, "meta", ColType.STRUCT.wire, true, 3),
                    arrayOf<Any?>(5L, 4L, "tag", ColType.STRING.wire, true, 0),
                    arrayOf<Any?>(6L, 4L, "score", ColType.INT.wire, true, 1),
                )
            for (c in cols) {
                execute(
                    """
                    INSERT INTO hog_column
                        (catalog_id, table_id, field_id, begin_snapshot, name, col_type,
                         nullable, ordinal, parent_field_id)
                    VALUES (:cid, 1, :fid, 1, :name, :type, :nullable, :ord, :parent)
                    """,
                    mapOf(
                        "cid" to cid,
                        "fid" to c[0],
                        "parent" to (c[1] ?: TypedNull.BIGINT),
                        "name" to c[2],
                        "type" to c[3],
                        "nullable" to d.bindBool(c[4] as Boolean),
                        "ord" to c[5],
                    ),
                )
            }
            if (withFile) {
                execute(
                    """
                    INSERT INTO hog_data_file
                        (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path, file_format,
                         record_count, file_size_bytes, row_id_start, stats_state, missing_field_ids)
                    VALUES (:cid, 1, 1, 1, NULL, :p, 'parquet', 100, 4096, 0, 'provided', :mfi)
                    """,
                    mapOf(
                        "cid" to cid,
                        "p" to "$dataPath/f1.parquet",
                        "mfi" to d.bindBool(missingFieldIds),
                    ),
                )
                // 4-byte Iceberg int bounds for field 1 (id) and nested leaf field 6 (meta.score).
                execute(
                    """
                    INSERT INTO hog_file_column_stats
                        (catalog_id, data_file_id, field_id, value_count, null_count, lower_bound, upper_bound)
                    VALUES (:cid, 1, 1, 100, 0, :lo, :hi)
                    """,
                    mapOf("cid" to cid, "lo" to d.bindBytes(leInt(-5)), "hi" to d.bindBytes(leInt(999))),
                )
                execute(
                    """
                    INSERT INTO hog_file_column_stats
                        (catalog_id, data_file_id, field_id, value_count, null_count, lower_bound, upper_bound)
                    VALUES (:cid, 1, 6, 100, 2, :lo, :hi)
                    """,
                    mapOf("cid" to cid, "lo" to d.bindBytes(leInt(10)), "hi" to d.bindBytes(leInt(250))),
                )
            }
        }
        return SeededTable(
            catalog = catalog,
            dataPath = dataPath,
            catalogId = cid,
            namespaceId = 1L,
            tableId = 1L,
            tableUuid = tableUuid,
            fence = NamespaceFence(1L, NamespaceContainment("team_id", 42L)),
        )
    }

    @Test
    fun `chained column ops, comments, properties, specs, and rename apply atomically in one snapshot`() {
        val fx = seedTable("chain")
        val alter = MetadataDbAlterBackend(db)
        val reader = MetadataDbCatalogReader(db)

        val receipt =
            alter.alterTable(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                ops =
                    listOf(
                        AlterOp.AddColumn(ColumnDef("extra", ColType.STRING, nullable = true)),
                        AlterOp.RenameColumn("extra", "note"),
                        AlterOp.SetColumnComment("note", "freeform note"),
                        AlterOp.AddColumn(ColumnDef("sub", ColType.INT, nullable = true), parent = "meta"),
                        AlterOp.DropColumn("meta.tag"),
                        AlterOp.SetTableComment("updated table"),
                        AlterOp.SetProperties(mapOf("owner" to "data")),
                        AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(2L, Transform.IDENTITY))),
                        AlterOp.SetSortOrder(
                            listOf(SortFieldDef(1L, SortDirection.DESC, NullOrder.NULLS_LAST)),
                        ),
                        AlterOp.RenameTable("events_v2"),
                    ),
                expectedTableUuid = fx.tableUuid,
                readSnapshot = 1L,
                author = "bob",
                message = "evolve schema",
                namespaceFence = fx.fence,
            )

        assertThat(receipt.snapshotId).isEqualTo(2L)
        assertThat(receipt.name).isEqualTo("events_v2")
        assertThat(receipt.comment).isEqualTo("updated table")
        assertThat(receipt.properties).containsEntry("owner", "data")
        assertThat(receipt.partitionSpec?.specId).isEqualTo(1L)
        assertThat(receipt.sortSpec?.sortId).isEqualTo(1L)
        assertThat(receipt.sortSpec?.beginSnapshot).isEqualTo(2L)

        // Verify top-level columns + nested struct diff at snapshot 2.
        assertThat(receipt.columns.map { it.def.name }).containsExactly("id", "team_id", "payload", "meta", "note")
        val noteCol = receipt.columns.single { it.def.name == "note" }
        assertThat(noteCol.fieldId).isEqualTo(7L)
        assertThat(noteCol.def.comment).isEqualTo("freeform note")
        val metaCol = receipt.columns.single { it.def.name == "meta" }
        assertThat(metaCol.children.map { it.def.name }).containsExactly("score", "sub")

        // Verify time-travel at snapshot 1 still sees the original schema!
        val snap1Cols = reader.loadColumnsAt(fx.catalog, fx.catalogId, fx.tableId, 1L)
        assertThat(snap1Cols.map { it.def.name }).containsExactly("id", "team_id", "payload", "meta")
        assertThat(snap1Cols[3].children.map { it.def.name }).containsExactly("tag", "score")

        // Stale readSnapshot = 1 now fails with DdlSinceReadSnapshot.
        assertThatThrownBy {
            alter.alterTable(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events_v2",
                ops = listOf(AlterOp.SetTableComment("stale")),
                readSnapshot = 1L,
                namespaceFence = fx.fence,
            )
        }.isInstanceOf(HoglakeException.DdlSinceReadSnapshot::class.java)
    }

    @Test
    fun `promoteColumn widens 4-byte Iceberg bounds to 8-byte losslessly on both engines`() {
        val fx = seedTable("promo", withFile = true)
        val alter = MetadataDbAlterBackend(db)

        val receipt =
            alter.alterTable(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                ops =
                    listOf(
                        AlterOp.PromoteColumn("id", ColType.LONG),
                        AlterOp.PromoteColumn("meta.score", ColType.LONG),
                    ),
                namespaceFence = fx.fence,
            )

        assertThat(receipt.snapshotId).isEqualTo(2L)
        assertThat(receipt.fileCount).isEqualTo(1L)
        assertThat(receipt.recordCount).isEqualTo(100L)
        assertThat(receipt.fileSizeBytes).isEqualTo(4096L)
        assertThat(receipt.columns.single { it.fieldId == 1L }.def.type).isEqualTo(ColType.LONG)
        assertThat(receipt.columns.single { it.fieldId == 4L }.children.single { it.fieldId == 6L }.def.type)
            .isEqualTo(ColType.LONG)

        // Verify persisted column stats bounds were widened from 4-byte LE int to 8-byte LE long!
        val rows =
            db.query(
                fx.catalog,
                """
                SELECT field_id, lower_bound, upper_bound
                  FROM hog_file_column_stats
                 WHERE catalog_id = :cid AND data_file_id = 1
                 ORDER BY field_id ASC
                """,
                mapOf("cid" to fx.catalogId),
            ).rows
        assertThat(rows).hasSize(2)
        assertThat(rows[0].bytesOrNull("lower_bound")).isEqualTo(leLong(-5L))
        assertThat(rows[0].bytesOrNull("upper_bound")).isEqualTo(leLong(999L))
        assertThat(rows[1].bytesOrNull("lower_bound")).isEqualTo(leLong(10L))
        assertThat(rows[1].bytesOrNull("upper_bound")).isEqualTo(leLong(250L))
    }

    @Test
    fun `object-prefix layout, id-less file guard, and no-op variant shredding match AlterService`() {
        // 1. Object-prefix layout opt-in on empty table + immutability guards.
        val emptyFx = seedTable("pref", withFile = false)
        val alter = MetadataDbAlterBackend(db)

        val optIn =
            alter.alterTable(
                catalog = emptyFx.catalog,
                namespace = "analytics",
                table = "events",
                ops =
                    listOf(
                        AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(2L, Transform.IDENTITY))),
                        AlterOp.SetObjectPrefixField("team_id"),
                    ),
                namespaceFence = emptyFx.fence,
            )
        assertThat(optIn.objectPrefixField).isEqualTo("team_id")

        // Renaming table, renaming prefix column, dropping prefix column, or removing its identity spec are refused.
        assertThatThrownBy {
            alter.alterTable(
                emptyFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.RenameTable("other")),
                namespaceFence = emptyFx.fence,
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(
                emptyFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.RenameColumn("team_id", "org_id")),
                namespaceFence = emptyFx.fence,
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(
                emptyFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.DropColumn("team_id")),
                namespaceFence = emptyFx.fence,
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(
                emptyFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.SetPartitionSpec(emptyList())),
                namespaceFence = emptyFx.fence,
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // 2. Variant shredding change mints snapshot; re-declaring same shredding mints NO snapshot!
        val shredSpec =
            mapOf(
                "type" to "object",
                "fields" to listOf(mapOf("name" to "k", "type" to "string")),
            )
        val shredded =
            alter.alterTable(
                emptyFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.SetVariantShredding("payload", shredSpec)),
                namespaceFence = emptyFx.fence,
            )
        assertThat(shredded.snapshotId).isEqualTo(3L)

        val noop =
            alter.alterTable(
                emptyFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.SetVariantShredding("payload", shredSpec)),
                namespaceFence = emptyFx.fence,
            )
        assertThat(noop.snapshotId).isEqualTo(3L)

        // 3. Id-less live file blocks AddColumn and RenameColumn with IdlessFilesPresent (409).
        val idlessFx = seedTable("idls", withFile = true, missingFieldIds = true)
        assertThatThrownBy {
            alter.alterTable(
                idlessFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.AddColumn(ColumnDef("c2", ColType.STRING, nullable = true))),
                namespaceFence = idlessFx.fence,
            )
        }.isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
        assertThatThrownBy {
            alter.alterTable(
                idlessFx.catalog,
                "analytics",
                "events",
                listOf(AlterOp.RenameColumn("id", "event_id")),
                namespaceFence = idlessFx.fence,
            )
        }.isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)

        // Non-empty table refuses SetObjectPrefixField.
        assertThatThrownBy {
            alter.alterTable(
                idlessFx.catalog,
                "analytics",
                "events",
                listOf(
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(2L, Transform.IDENTITY))),
                    AlterOp.SetObjectPrefixField("team_id"),
                ),
                namespaceFence = idlessFx.fence,
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
    }
}
