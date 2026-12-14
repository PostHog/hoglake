package com.posthog.hoglake.testing

import com.posthog.hoglake.testing.OpenApiResponseAssertions.assertMatchesSpec
import com.posthog.hoglake.testing.OpenApiResponseAssertions.componentViolations
import com.posthog.hoglake.testing.OpenApiResponseAssertions.violations
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

/**
 * The validator's own polarity, without a container: each check it claims
 * is shown rejecting a body that breaks it, beside a body that passes. A
 * validator that accepts everything would make every applied call site green,
 * so these are what the route tests' assertions rest on.
 */
class OpenApiResponseAssertionsTest {
    private val dataFile =
        """{"data_file_id": 1, "path": "s3://hog/sc/f1.parquet", "file_format": "parquet",
           "record_count": 10, "file_size_bytes": 1000, "row_id_start": 0,
           "stats_state": "provided", "begin_snapshot": 3, "spec_id": 1,
           "partition_values": ["2026-01-01", null]}"""

    private fun deleteFile(fileFormat: String? = "puffin-dv"): String {
        val format = fileFormat?.let { """"file_format": "$it", """ } ?: ""
        return """{"delete_file_id": 3, "data_file_id": 1, "path": "s3://hog/sc/dv1.puffin", $format
           "delete_count": 4, "file_size_bytes": 64, "begin_snapshot": 4}"""
    }

    private fun changePlan(tableUuid: String = "123e4567-e89b-12d3-a456-426614174000") =
        """{"table_uuid": "$tableUuid", "from_snapshot": 0, "to_snapshot": 4,
           "files": [$dataFile], "delete_files": [${deleteFile()}]}"""

    @Test
    fun `a scan file with its deletion vector, and one with the DV correctly omitted, both pass`() {
        val body = """[{"data_file": $dataFile, "delete_file": ${deleteFile()}}, {"data_file": $dataFile}]"""
        assertThat(violations("planScan", 200, body)).isEmpty()
        assertThat(violations("planLocalOnlyScan", 200, body)).isEmpty()
        assertMatchesSpec("planScan", 200, body)
    }

    @Test
    fun `a deletion vector served as puffin is rejected`() {
        val body = """[{"data_file": $dataFile, "delete_file": ${deleteFile("puffin")}}]"""
        for (operation in listOf("planScan", "planLocalOnlyScan")) {
            assertThat(violations(operation, 200, body))
                .anySatisfy { assertThat(it).contains("/0/delete_file/file_format").contains("[enum]") }
        }
        assertThat(violations("getChanges", 200, changePlan().replace("\"puffin-dv\"", "\"puffin\"")))
            .anySatisfy { assertThat(it).contains("/delete_files/0/file_format").contains("[enum]") }
        assertThatThrownBy { assertMatchesSpec("planScan", 200, body) }
            .isInstanceOf(AssertionError::class.java)
            .hasMessageContaining("planScan 200")
            .hasMessageContaining("/0/delete_file/file_format")
    }

    @Test
    fun `a deletion vector without file_format is rejected`() {
        val body = """[{"data_file": $dataFile, "delete_file": ${deleteFile(null)}}]"""
        assertThat(violations("planScan", 200, body))
            .anySatisfy { assertThat(it).contains("/0/delete_file").contains("[required]").contains("file_format") }
    }

    @Test
    fun `an invalid stats_state is rejected`() {
        val body = """[{"data_file": ${dataFile.replace("\"provided\"", "\"hydrated\"")}}]"""
        assertThat(violations("planScan", 200, body))
            .anySatisfy { assertThat(it).contains("/0/data_file/stats_state").contains("[enum]") }
    }

    @Test
    fun `an undeclared key is rejected at every depth`() {
        val topLevel = """[{"data_file": $dataFile, "extra": 1}]"""
        assertThat(violations("planScan", 200, topLevel))
            .anySatisfy { assertThat(it).contains("[additionalProperties]").contains("extra") }
        val nested = """[{"data_file": ${dataFile.replace(
            "{\"data_file_id\"",
            "{\"renamed\": 1, \"data_file_id\"",
        )}}]"""
        assertThat(violations("planScan", 200, nested))
            .anySatisfy {
                assertThat(
                    it,
                ).contains("/0/data_file").contains("[additionalProperties]").contains("renamed")
            }
        val inPlan = changePlan().replace("{\"table_uuid\"", "{\"cursor\": null, \"table_uuid\"")
        assertThat(violations("getChanges", 200, inPlan))
            .anySatisfy { assertThat(it).contains("[additionalProperties]").contains("cursor") }
    }

    @Test
    fun `a present-but-null deletion vector is not an omitted one`() {
        val body = """[{"data_file": $dataFile, "delete_file": null}]"""
        assertThat(violations("planScan", 200, body))
            .anySatisfy { assertThat(it).contains("/0/delete_file").contains("[type]") }
    }

    @Test
    fun `nullable array elements pass and a non-nullable null does not`() {
        // partition_values items are `nullable: true`; record_count is not.
        assertThat(violations("planScan", 200, """[{"data_file": $dataFile}]""")).isEmpty()
        val nullCount = dataFile.replace("\"record_count\": 10", "\"record_count\": null")
        assertThat(violations("planScan", 200, """[{"data_file": $nullCount}]"""))
            .anySatisfy { assertThat(it).contains("/0/data_file/record_count").contains("[type]") }
    }

    @Test
    fun `the change plan passes, and formats and types are asserted`() {
        assertThat(violations("getChanges", 200, changePlan())).isEmpty()
        assertThat(violations("getChanges", 200, changePlan(tableUuid = "not-a-uuid")))
            .anySatisfy { assertThat(it).contains("/table_uuid").contains("[format]") }
        assertThat(violations("getChanges", 200, changePlan().replace("\"to_snapshot\": 4", "\"to_snapshot\": \"4\"")))
            .anySatisfy { assertThat(it).contains("/to_snapshot").contains("[type]") }
        assertThat(violations("getChanges", 200, "[]")).anySatisfy { assertThat(it).contains("[type]") }
    }

    @Test
    fun `error responses resolve through components responses`() {
        val error = """{"error": "not_found", "detail": "table not found"}"""
        assertThat(violations("planScan", 404, error)).isEmpty()
        assertThat(violations("planScan", 404, """{"detail": "table not found"}"""))
            .anySatisfy { assertThat(it).contains("[required]").contains("error") }
    }

    @Test
    fun `a lookup that names no declared body fails closed`() {
        assertThatThrownBy { violations("planScanTypo", 200, "[]") }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("no operationId 'planScanTypo'")
        assertThatThrownBy { violations("planScan", 418, "[]") }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("declares no 418 response")
        // createLocalOnlyNamespace's 409 is `{ description: ... }` with no content.
        assertThatThrownBy { violations("createLocalOnlyNamespace", 409, "{}") }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("declares no body")
        assertThatThrownBy { violations("planScan", 200, "[]", mediaType = "text/plain") }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("no 'text/plain' body")
        assertThat(violations("planScan", 200, "not json")).anySatisfy { assertThat(it).contains("not JSON") }
    }

    @Test
    fun `allOf is closed at the composite, so Column takes ColumnDef's keys and its own and nothing else`() {
        val column =
            """{"name": "s", "type": "struct", "nullable": true, "field_id": 1, "ordinal": 0,
               "children": [{"name": "a", "type": "int", "field_id": 2, "ordinal": 0}]}"""
        assertThat(componentViolations("Column", column)).isEmpty()
        assertThat(componentViolations("Column", column.replace("\"ordinal\": 0,", "\"ordinal\": 0, \"extra\": 1,")))
            .anySatisfy { assertThat(it).contains("[additionalProperties]").contains("extra") }
        // A child is a Column (the last declaration of `children`), so it needs field_id.
        assertThat(componentViolations("Column", column.replace("\"field_id\": 2, ", "")))
            .anySatisfy { assertThat(it).contains("/children/0").contains("[required]").contains("field_id") }
        // ColumnDef on its own stays closed: a Column's own keys are undeclared there.
        assertThat(componentViolations("ColumnDef", """{"name": "a", "type": "int", "field_id": 2}"""))
            .anySatisfy { assertThat(it).contains("[additionalProperties]").contains("field_id") }
    }

    @Test
    fun `an explicit additionalProperties is kept and a property named properties is a property`() {
        // CustomProperties: additionalProperties is a string schema, not false.
        assertThat(componentViolations("CustomProperties", """{"owner": "team-a"}""")).isEmpty()
        assertThat(componentViolations("CustomProperties", """{"owner": 1}"""))
            .anySatisfy { assertThat(it).contains("/owner").contains("[type]") }
        // Table declares a property NAMED `properties`: the walk descends into
        // it as a property, so its keys are free and the Table stays closed.
        val table =
            """{"name": "t", "namespace": "ns", "table_uuid": "123e4567-e89b-12d3-a456-426614174000",
               "read_snapshot_id": 3, "properties": {"owner": "team-a"},
               "columns": [{"name": "a", "type": "int", "field_id": 1, "ordinal": 0}]}"""
        assertThat(componentViolations("Table", table)).isEmpty()
        assertThat(
            componentViolations("Table", table.replace("\"read_snapshot_id\"", "\"extra\": 1, \"read_snapshot_id\"")),
        )
            .anySatisfy { assertThat(it).contains("[additionalProperties]").contains("extra") }
    }
}
