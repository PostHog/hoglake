package com.posthog.hoglake.testing

import com.posthog.hoglake.testing.OpenApiResponseAssertions.assertMatchesSpec
import com.posthog.hoglake.testing.OpenApiResponseAssertions.componentViolations
import com.posthog.hoglake.testing.OpenApiResponseAssertions.openLocations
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

    @Test
    fun `int64 asserts its range`() {
        fun scanWithId(id: String) =
            """[{"data_file": ${dataFile.replace("\"data_file_id\": 1", "\"data_file_id\": $id")}}]"""
        assertThat(violations("planScan", 200, scanWithId("${Long.MAX_VALUE}"))).isEmpty()
        assertThat(violations("planScan", 200, scanWithId("${Long.MIN_VALUE}"))).isEmpty()
        for (outside in listOf("9223372036854775808", "-9223372036854775809", "123456789012345678901234567890")) {
            assertThat(violations("planScan", 200, scanWithId(outside)))
                .describedAs(outside)
                .anySatisfy { assertThat(it).contains("/0/data_file/data_file_id").contains("[format]") }
        }
    }

    // Synthetic specs below. `@ref` stands for `$ref`, which a Kotlin string template would take.
    private fun synthetic(other: String): OpenApiResponseValidator =
        OpenApiResponseValidator.fromYaml(
            """
            openapi: 3.0.3
            info: { title: synthetic, version: "1" }
            paths:
              /derived:
                get:
                  operationId: getDerived
                  responses:
                    "200":
                      description: ok
                      content:
                        application/json:
                          schema: { @ref: "#/components/schemas/Derived" }
              /other:
                get:
                  operationId: getOther
                  responses:
                    "200":
                      description: ok
                      content:
                        application/json:
                          schema: { @ref: "#/components/schemas/Other" }
            components:
              schemas:
            """.trimIndent().replace("@ref", "\$ref") + "\n" +
                (base + "\n" + other.trimIndent()).prependIndent("    ").replace("@ref", "\$ref"),
        )

    private val base =
        """
        Base:
          type: object
          required: [name]
          properties:
            name: { type: string }
            children:
              type: array
              maxItems: 1
              items: { @ref: "#/components/schemas/Base" }
        Derived:
          allOf:
            - @ref: "#/components/schemas/Base"
            - type: object
              properties:
                id: { type: integer, format: int64 }
                children:
                  type: array
                  items: { @ref: "#/components/schemas/Derived" }
        """.trimIndent()

    @Test
    fun `an allOf member keeps its constraints on a property a later member redeclares`() {
        val spec = synthetic("Other: { type: string }")
        val one = """{"name": "a", "id": 1, "children": [{"name": "b", "id": 2}]}"""
        assertThat(spec.violations("getDerived", 200, one, OpenApiResponseAssertions.JSON)).isEmpty()
        // Base.children's maxItems: the earlier declaration still holds (it was dropped before).
        val two = """{"name": "a", "id": 1, "children": [{"name": "b", "id": 2}, {"name": "c", "id": 3}]}"""
        assertThat(spec.violations("getDerived", 200, two, OpenApiResponseAssertions.JSON))
            .anySatisfy { assertThat(it).contains("/children").contains("[maxItems]") }
        // A child is closed over Derived's union, and keeps Base's required name.
        assertThat(
            spec.violations(
                "getDerived",
                200,
                """{"name": "a", "children": [{"name": "b", "x": 1}]}""",
                OpenApiResponseAssertions.JSON,
            ),
        )
            .anySatisfy { assertThat(it).contains("/children/0").contains("[additionalProperties]").contains("x") }
        assertThat(
            spec.violations(
                "getDerived",
                200,
                """{"name": "a", "children": [{"id": 2}]}""",
                OpenApiResponseAssertions.JSON,
            ),
        )
            .anySatisfy { assertThat(it).contains("/children/0").contains("[required]").contains("name") }
    }

    @Test
    fun `an allOf overlap that cannot be merged exactly fails loudly`() {
        val spec =
            synthetic(
                """
                Other:
                  allOf:
                    - @ref: "#/components/schemas/Base"
                    - type: object
                      properties:
                        children: { type: string }
                """,
            )
        assertThatThrownBy { spec.violations("getOther", 200, "{}", OpenApiResponseAssertions.JSON) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("both declare 'children'")
    }

    @Test
    fun `formats fail closed, and only for the responses that reach them`() {
        val spec =
            synthetic(
                """
                Other:
                  type: object
                  properties:
                    address: { type: string, format: ipv5 }
                """,
            )
        assertThat(spec.violations("getDerived", 200, """{"name": "a"}""", OpenApiResponseAssertions.JSON)).isEmpty()
        assertThatThrownBy { spec.violations("getOther", 200, "{}", OpenApiResponseAssertions.JSON) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("format 'ipv5' at Other/properties/address")
    }

    @Test
    fun `an unrelated broken schema does not reach the requested response`() {
        val spec = synthetic("Other: { @ref: \"#/components/schemas/Missing\" }")
        assertThat(spec.violations("getDerived", 200, """{"name": "a"}""", OpenApiResponseAssertions.JSON)).isEmpty()
        assertThatThrownBy { spec.violations("getOther", 200, "{}", OpenApiResponseAssertions.JSON) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("dangling")
    }

    @Test
    fun `int32, double and byte are checked too`() {
        val spec =
            synthetic(
                """
                Other:
                  type: object
                  properties:
                    small: { type: integer, format: int32 }
                    ratio: { type: number, format: double }
                    bytes: { type: string, format: byte }
                """,
            )

        fun check(body: String) = spec.violations("getOther", 200, body, OpenApiResponseAssertions.JSON)
        assertThat(check("""{"small": 2147483647, "ratio": 0.5, "bytes": "AAE="}""")).isEmpty()
        assertThat(
            check("""{"small": 2147483648}"""),
        ).anySatisfy { assertThat(it).contains("/small").contains("[format]") }
        assertThat(check("""{"ratio": 1e400}""")).anySatisfy { assertThat(it).contains("/ratio").contains("[format]") }
        assertThat(check("""{"bytes": "AAE"}""")).anySatisfy { assertThat(it).contains("/bytes").contains("[format]") }
        assertThat(
            check("""{"bytes": "not base64!"}"""),
        ).anySatisfy { assertThat(it).contains("/bytes").contains("[format]") }
    }

    @Test
    fun `the open places scan and changes reach are pinned`() {
        val statuses =
            mapOf(
                "planScan" to listOf(200, 400, 401, 403, 404, 410, 422, 503),
                "planLocalOnlyScan" to listOf(200, 400, 401, 403, 404, 405, 422, 501, 503),
                "getChanges" to listOf(200, 404, 409, 410, 422, 503),
            )
        // The four bounds (hoglake.yaml ScanColumnStats lower_bound/upper_bound,
        // FileOrderingBounds lower_bound/upper_bound) declare no type because a
        // bound is a decoded value of the column's type, which varies. That is
        // intended, but it is also a gap: an object or array passes there too,
        // where the prose allows only a scalar. Every other reachable schema is
        // closed. A change to this list is a decision about the contract.
        val bounds =
            listOf(
                "FileOrderingBounds/properties/lower_bound: any value",
                "FileOrderingBounds/properties/upper_bound: any value",
                "ScanColumnStats/properties/lower_bound: any value",
                "ScanColumnStats/properties/upper_bound: any value",
            )

        fun byStatus(locations: (String, Int) -> List<String>) =
            statuses.flatMap { (op, codes) -> codes.map { "$op $it" to locations(op, it) } }.toMap()
        val expected = byStatus { _, status -> if (status == 200) bounds else emptyList() }
        val actual = byStatus { op, status -> openLocations(op, status) }
        assertThat(actual).isEqualTo(expected)
    }

    @Test
    fun `a body followed by more JSON is not JSON`() {
        val body = """[{"data_file": $dataFile}]"""
        assertThat(violations("planScan", 200, body)).isEmpty()
        for (trailing in listOf("$body $body", "$body {}", "$body x", "$body]")) {
            assertThat(violations("planScan", 200, trailing)).singleElement().asString().contains("body is not JSON")
        }
        assertThat(violations("planScan", 200, "")).singleElement().asString().contains("body is not JSON")
    }

    @Test
    fun `an allOf member with additionalProperties fails loudly`() {
        // Column's shape, with its second member opened.
        val spec =
            synthetic(
                """
                Other:
                  allOf:
                    - @ref: "#/components/schemas/Base"
                    - type: object
                      additionalProperties: true
                      properties:
                        children:
                          type: array
                          items: { @ref: "#/components/schemas/Other" }
                """,
            )
        assertThat(spec.violations("getDerived", 200, """{"name": "a"}""", OpenApiResponseAssertions.JSON)).isEmpty()
        assertThatThrownBy { spec.violations("getOther", 200, """{"name": "a"}""", OpenApiResponseAssertions.JSON) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("Other/allOf/1 sets additionalProperties inside the allOf at Other")
    }

    @Test
    fun `a type array is validated as a union and counted for open places`() {
        val spec =
            synthetic(
                """
                Other:
                  type: object
                  properties:
                    note: { type: [string, "null"] }
                    shredding: { type: [object, "null"] }
                """,
            )
        assertThat(spec.openLocations("getOther", 200, OpenApiResponseAssertions.JSON))
            .containsExactly("Other/properties/shredding: bare object")
        val ok = """{"note": null, "shredding": {"any": 1}}"""
        assertThat(spec.violations("getOther", 200, ok, OpenApiResponseAssertions.JSON)).isEmpty()
        assertThat(
            spec.violations("getOther", 200, """{"note": "n", "shredding": null}""", OpenApiResponseAssertions.JSON),
        )
            .isEmpty()
        assertThat(spec.violations("getOther", 200, """{"note": 1}""", OpenApiResponseAssertions.JSON))
            .singleElement().asString().contains("/note [type]")
        assertThat(spec.violations("getOther", 200, """{"shredding": "s"}""", OpenApiResponseAssertions.JSON))
            .singleElement().asString().contains("/shredding [type]")

        val unknown = synthetic("Other: { type: [string, nothing] }")
        assertThatThrownBy { unknown.violations("getOther", 200, "\"s\"", OpenApiResponseAssertions.JSON) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("at Other is not a JSON type name")
    }

    @Test
    fun `keywords outside the dialect fail closed, and propertyNames is enforced`() {
        val unknown =
            synthetic(
                """
                Other:
                  type: object
                  properties:
                    tags:
                      type: object
                      patternProperties: { "^x": { type: string } }
                """,
            )
        assertThat(unknown.violations("getDerived", 200, """{"name": "a"}""", OpenApiResponseAssertions.JSON)).isEmpty()
        assertThatThrownBy { unknown.violations("getOther", 200, "{}", OpenApiResponseAssertions.JSON) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("keyword 'patternProperties' at Other/properties/tags")

        // Checked inside propertyNames too.
        val nested =
            synthetic(
                """
                Other:
                  type: object
                  propertyNames: { type: string, format: ipv5 }
                  additionalProperties: { type: string }
                """,
            )
        assertThatThrownBy { nested.violations("getOther", 200, "{}", OpenApiResponseAssertions.JSON) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("format 'ipv5' at Other/propertyNames")

        // OpenAPI 3.0's boolean exclusiveMinimum is accepted, and enforced.
        val exclusive =
            synthetic(
                """
                Other:
                  type: object
                  properties:
                    count: { type: integer, minimum: 0, exclusiveMinimum: true }
                """,
            )
        assertThat(exclusive.violations("getOther", 200, """{"count": 1}""", OpenApiResponseAssertions.JSON)).isEmpty()
        assertThat(exclusive.violations("getOther", 200, """{"count": 0}""", OpenApiResponseAssertions.JSON))
            .singleElement().asString().contains("/count [minimum]")

        assertThat(componentViolations("CustomProperties", """{"owner.team": "lake"}""")).isEmpty()
        assertThat(componentViolations("CustomProperties", """{"Owner Team": "lake"}"""))
            .singleElement().asString().contains("[propertyNames]")
    }
}
