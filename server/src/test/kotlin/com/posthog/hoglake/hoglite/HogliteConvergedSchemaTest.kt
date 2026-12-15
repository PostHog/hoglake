package com.posthog.hoglake.hoglite

import com.posthog.hoglake.persistence.HogSchemaColumns
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * Invariants of [HogliteConvergedSchema]: PostgreSQL table/column parity,
 * PRAGMA foreign_keys = ON safety, overflow-page avoidance, index coverage,
 * and complete legacy drop-order coverage.
 */
class HogliteConvergedSchemaTest {
    private fun normalized(sql: String): String = sql.replace(Regex("\\s+"), " ").trim()

    private fun createTable(name: String): String =
        HogliteConvergedSchema.DDL.single { it.contains("CREATE TABLE IF NOT EXISTS $name(") }

    private fun table(name: String): String = normalized(createTable(name))

    private fun columnDefinitions(ddl: String): List<String> {
        val body = normalized(ddl).substringAfter("(").substringBeforeLast(")")
        val parts = mutableListOf<String>()
        val current = StringBuilder()
        var depth = 0
        for (ch in body) {
            when {
                ch == '(' -> depth++
                ch == ')' -> depth--
                ch == ',' && depth == 0 -> {
                    parts += current.toString().trim()
                    current.clear()
                    continue
                }
            }
            current.append(ch)
        }
        parts += current.toString().trim()
        return parts.filterNot { part ->
            listOf("CHECK", "CONSTRAINT", "PRIMARY KEY", "UNIQUE", "FOREIGN KEY").any { part.startsWith(it) }
        }
    }

    @Test
    fun `every catalog table carries catalog_id and matches PostgreSQL hog_* table names`() {
        val created =
            HogliteConvergedSchema.DDL
                .map(::normalized)
                .mapNotNull { Regex("""CREATE TABLE IF NOT EXISTS (\w+)\(""").find(it)?.groupValues?.get(1) }

        assertThat(created).containsExactlyInAnyOrderElementsOf(EXPECTED_CONVERGED_TABLES)
        for (name in created - "hog_schema_migrations") {
            assertThat(table(name)).describedAs(name).contains("catalog_id INTEGER")
        }
    }

    @Test
    fun `shared converged tables match HogSchemaColumns column sets verbatim`() {
        val pgOnlyTables =
            setOf(
                "hog_maintenance_summary",
                "hog_maintenance_summary_tier",
                "hog_mount_switch",
                "hog_mount",
            )
        val sqliteOnlyExtraColumns =
            mapOf(
                // SQLite drop-catalog fence column checked by HogliteMetadataDb write batches.
                "hog_catalog" to setOf("dropping"),
            )
        val expectedSharedTables = HogSchemaColumns.TABLES.keys - pgOnlyTables
        val createdSharedTables =
            HogliteConvergedSchema.DDL
                .map(::normalized)
                .mapNotNull { Regex("""CREATE TABLE IF NOT EXISTS (\w+)\(""").find(it)?.groupValues?.get(1) }
                .toSet() - "hog_schema_migrations"

        assertThat(createdSharedTables).containsExactlyInAnyOrderElementsOf(expectedSharedTables)
        for (name in expectedSharedTables) {
            val sqliteColumns =
                columnDefinitions(createTable(name)).map { it.substringBefore(" ") }.toSet()
            val expectedColumns = HogSchemaColumns.TABLES.getValue(name) + (sqliteOnlyExtraColumns[name].orEmpty())
            assertThat(sqliteColumns)
                .describedAs("column parity for $name against HogSchemaColumns")
                .containsExactlyInAnyOrderElementsOf(expectedColumns)
        }
    }

    @Test
    fun `foreign-key parent tables carry no vocabulary IN check constraints`() {
        val parents =
            listOf(
                "hog_catalog",
                "hog_snapshot",
                "hog_namespace",
                "hog_table",
                "hog_data_file",
                "hog_partition_spec",
                "hog_sort_spec",
                "hog_commit_receipt",
            )
        for (parent in parents) {
            assertThat(table(parent)).describedAs(parent).doesNotContain(" IN (")
        }
    }

    @Test
    fun `hog_data_file keeps every fixed-width integer column before path and split_offsets`() {
        val cols = columnDefinitions(createTable("hog_data_file")).map { it.split(" ") }
        val names = cols.map { it[0] }
        val integers = cols.filter { it[1] == "INTEGER" }.map { names.indexOf(it[0]) }
        val pathIdx = names.indexOf("path")
        val splitIdx = names.indexOf("split_offsets")

        assertThat(pathIdx).isGreaterThan(integers.max())
        assertThat(splitIdx).isGreaterThan(pathIdx)
    }

    @Test
    fun `every versioned table enforces non-empty snapshot windows`() {
        val versioned =
            listOf(
                "hog_table_version",
                "hog_column",
                "hog_data_file",
                "hog_partition_spec",
                "hog_sort_spec",
                "hog_table_layout",
                "hog_delete_file",
                "hog_view",
            )
        for (name in versioned) {
            assertThat(table(name)).describedAs(name).contains(HogliteConvergedSchema.WINDOW_CHECK)
        }
    }

    @Test
    fun `every cascading foreign key edge is backed by a leading non-partial index or primary key`() {
        val edges =
            listOf(
                "hog_snapshot" to "catalog_id, snapshot_id",
                "hog_snapshot_change" to "catalog_id, snapshot_id",
                "hog_table_version" to "catalog_id, table_id",
                "hog_column" to "catalog_id, table_id",
                "hog_table_stats" to "catalog_id, table_id",
                "hog_data_file" to "catalog_id, table_id",
                "hog_file_column_stats" to "catalog_id, data_file_id",
                "hog_partition_spec" to "catalog_id, table_id",
                "hog_partition_field" to "catalog_id, table_id, spec_id",
                "hog_file_partition_value" to "catalog_id, data_file_id",
                "hog_sort_spec" to "catalog_id, table_id",
                "hog_sort_field" to "catalog_id, table_id, sort_id",
                "hog_table_layout" to "catalog_id, table_id",
                "hog_delete_file" to "catalog_id, table_id",
                "hog_delete_file" to "catalog_id, data_file_id",
            )
        val nonPartialIndexes =
            HogliteConvergedSchema.DDL
                .map(::normalized)
                .filter { it.startsWith("CREATE ") && it.contains(" INDEX ") && !it.contains(" WHERE ") }

        for ((tbl, prefix) in edges) {
            val ddl = table(tbl)
            val pkLeads = ddl.contains("PRIMARY KEY ($prefix,") || ddl.contains("PRIMARY KEY ($prefix)")
            val idxLeads =
                nonPartialIndexes.any {
                    it.contains(" ON $tbl($prefix,") || it.contains(" ON $tbl($prefix)")
                }
            assertThat(pkLeads || idxLeads).describedAs("$tbl($prefix)").isTrue()
        }
    }

    @Test
    fun `namespace foreign keys are deferred no-action matching PostgreSQL schema`() {
        for (name in listOf("hog_table_version", "hog_view")) {
            assertThat(table(name))
                .describedAs(name)
                .contains(
                    "FOREIGN KEY (catalog_id, namespace_id) " +
                        "REFERENCES hog_namespace(catalog_id, namespace_id) DEFERRABLE INITIALLY DEFERRED",
                )
        }
    }

    @Test
    fun `legacy drop order plus retained meta fence covers every table in HogliteSchema`() {
        val legacyTables =
            (HogliteSchema.DDL + HogliteSchema.RECEIPT_ENDED_DDL)
                .map(::normalized)
                .mapNotNull { Regex("""CREATE TABLE IF NOT EXISTS (\w+)\(""").find(it)?.groupValues?.get(1) }
                .toSet()

        assertThat(HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER)
            .doesNotContain(HogliteConvergedSchema.LEGACY_FENCE_TABLE)
        assertThat(HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER + HogliteConvergedSchema.LEGACY_FENCE_TABLE)
            .containsExactlyInAnyOrderElementsOf(legacyTables)
    }

    private companion object {
        val EXPECTED_CONVERGED_TABLES =
            listOf(
                "hog_schema_migrations",
                "hog_catalog",
                "hog_snapshot",
                "hog_snapshot_change",
                "hog_namespace",
                "hog_table",
                "hog_table_version",
                "hog_column",
                "hog_table_stats",
                "hog_data_file",
                "hog_file_column_stats",
                "hog_consumer_offset",
                "hog_partition_spec",
                "hog_partition_field",
                "hog_file_partition_value",
                "hog_sort_spec",
                "hog_sort_field",
                "hog_table_layout",
                "hog_delete_file",
                "hog_view",
                "hog_file_removal",
                "hog_maintenance_run",
                "hog_table_creation",
                "hog_commit_receipt",
                "hog_upload",
                "hog_compaction_claim",
            )
    }
}
