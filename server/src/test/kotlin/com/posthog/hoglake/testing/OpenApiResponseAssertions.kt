package com.posthog.hoglake.testing

import com.networknt.schema.InputFormat
import com.networknt.schema.Schema
import com.networknt.schema.SchemaLocation
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.dialect.Dialects
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.contentType
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import tools.jackson.databind.node.ArrayNode
import tools.jackson.databind.node.ObjectNode
import tools.jackson.dataformat.yaml.YAMLMapper
import java.util.concurrent.ConcurrentHashMap

/**
 * Validates a response body against the packaged OpenAPI 3.0 contract
 * (`/openapi/hoglake.yaml` on the classpath, the file the server ships).
 *
 * Call [assertMatchesSpec] with the `operationId`, the HTTP status and the
 * raw body text a real route returned. It picks the response declared for
 * that (operation, status, media type) and fails with every violation when
 * the body does not conform. It fails closed: an unknown `operationId`, a
 * status the operation does not declare, a response that declares no body,
 * or a media type it does not declare is an [IllegalArgumentException], not
 * a pass.
 *
 * The JSON Schema work is [networknt json-schema-validator](https://github.com/networknt/json-schema-validator)'s
 * OpenAPI 3.0 dialect: `$ref`, `required`, `nullable` (on the value or on a
 * composing ancestor), `enum`, `type`, `format` (e.g. `uuid`, `date-time`),
 * array bounds. That library is on Jackson 3 (`tools.jackson`), the server on
 * Jackson 2, which is why this API takes the body as a string and exposes no
 * library type.
 *
 * One thing is ADDED to the spec before validation, because OpenAPI's default
 * is the opposite: EVERY KEY MUST BE A DECLARED PROPERTY. Every object schema
 * that declares `properties` and says nothing about `additionalProperties`
 * is validated as `additionalProperties: false`. An explicit
 * `additionalProperties` (true, false or a schema; about nine in the spec) is
 * kept as written. This is what makes an undeclared key, or a key the server
 * renamed, a failure rather than a silent pass.
 *
 * Closing every schema would make `allOf` unsatisfiable (each closed branch
 * rejects the other branches' keys), so an `allOf` with more than one member,
 * or with `properties` beside it, is closed ONCE at the composite: the
 * composite gets the union of its members' property names, and each member
 * is validated open at its top level (a `$ref` member through an open copy of
 * the referenced schema; nested schemas inside it stay closed). `Column`
 * (`allOf: [ColumnDef, {field_id, ordinal, children}]`) is the case in the
 * spec today. A property two members declare is checked against the last
 * declaration only (see `closeComposite`). A member that is itself a
 * `oneOf`/`anyOf` is refused at load time rather than guessed at. `oneOf`/`anyOf` branches are each closed on their own,
 * which is the right reading: each branch is a complete description.
 *
 * The walk that closes schemas is schema-aware (it descends `properties`
 * values, `items`, `additionalProperties`, `allOf`/`oneOf`/`anyOf`, `not`),
 * so a property NAMED `properties` (`Table.properties`, a `CustomProperties`)
 * is a property, not a keyword.
 *
 * This is test-only. Nothing in the server reads it.
 */
object OpenApiResponseAssertions {
    const val JSON = "application/json"

    private const val SPEC_RESOURCE = "/openapi/hoglake.yaml"
    private const val DOCUMENT_IRI = "https://hoglake.test/openapi/hoglake.json"
    private const val SCHEMAS_POINTER = "#/components/schemas/"

    /** Synthetic component names: hoisted response schemas and open copies of `allOf` members. */
    private const val RESPONSE_PREFIX = "__hoglake_test_response_"
    private const val OPEN_PREFIX = "__hoglake_test_open_"

    private val HTTP_METHODS = setOf("get", "put", "post", "delete", "patch", "head", "options", "trace")

    private val jsonMapper = JsonMapper()

    private class Spec(
        val registry: SchemaRegistry,
        /**
         * (operationId, status) -> media type -> synthetic component name.
         * A null map: the response declares no body. A null name: the media
         * type is declared without a schema (`/metrics`' text/plain).
         */
        val responses: Map<Pair<String, Int>, Map<String, String?>?>,
        val operations: Set<String>,
        val componentNames: Set<String>,
    )

    private val spec: Spec by lazy { load() }
    private val compiled = ConcurrentHashMap<String, Schema>()

    /**
     * Asserts [body] is a valid [mediaType] body of [operationId]'s [status]
     * response. The entry point; see the class KDoc for what is checked.
     */
    fun assertMatchesSpec(
        operationId: String,
        status: Int,
        body: String,
        mediaType: String = JSON,
    ) {
        val violations = violations(operationId, status, body, mediaType)
        if (violations.isNotEmpty()) {
            throw AssertionError(
                "response of $operationId $status ($mediaType) does not match openapi/hoglake.yaml:\n" +
                    violations.joinToString("\n") { "  - $it" } +
                    "\nbody: ${body.take(4_000)}",
            )
        }
    }

    /**
     * [assertMatchesSpec] over a Ktor test-client response, by its status and
     * Content-Type; returns the body text for the caller's own assertions.
     */
    suspend fun HttpResponse.bodyMatchingSpec(operationId: String): String {
        val body = bodyAsText()
        val mediaType =
            requireNotNull(contentType()) { "$operationId ${status.value}: response has no Content-Type" }
                .withoutParameters().toString()
        assertMatchesSpec(operationId, status.value, body, mediaType)
        return body
    }

    /**
     * The violations of [body] against [operationId]'s [status] response;
     * empty when it conforms. Throws
     * [IllegalArgumentException] for a lookup that names no declared body.
     */
    fun violations(
        operationId: String,
        status: Int,
        body: String,
        mediaType: String = JSON,
    ): List<String> {
        val s = spec
        require(operationId in s.operations) { "openapi/hoglake.yaml has no operationId '$operationId'" }
        require((operationId to status) in s.responses) {
            "operation '$operationId' declares no $status response"
        }
        val byMedia =
            requireNotNull(s.responses[operationId to status]) {
                "operation '$operationId' $status response declares no body"
            }
        require(mediaType in byMedia) {
            "operation '$operationId' $status response declares no '$mediaType' body (declared: ${byMedia.keys})"
        }
        val component =
            requireNotNull(byMedia[mediaType]) {
                "operation '$operationId' $status '$mediaType' body declares no schema to validate against"
            }
        return validate(component, body)
    }

    /**
     * Violations of [body] against `#/components/schemas/[schemaName]`, with
     * the same closing rules. For the self-tests of the
     * composition handling; route tests use [assertMatchesSpec].
     */
    internal fun componentViolations(
        schemaName: String,
        body: String,
    ): List<String> {
        require(schemaName in spec.componentNames) { "openapi/hoglake.yaml has no component schema '$schemaName'" }
        return validate(schemaName, body)
    }

    private fun validate(
        component: String,
        body: String,
    ): List<String> {
        val schema =
            compiled.computeIfAbsent(component) {
                spec.registry.getSchema(SchemaLocation.of("$DOCUMENT_IRI$SCHEMAS_POINTER$it"))
            }
        // Parse first, so a body that is not JSON is a named failure rather
        // than whatever the validator makes of it.
        try {
            jsonMapper.readTree(body)
        } catch (e: JacksonException) {
            return listOf("body is not JSON: ${e.originalMessage}")
        }
        return schema.validate(body, InputFormat.JSON).map { "${it.instanceLocation} [${it.keyword}] ${it.message}" }
    }

    private fun load(): Spec {
        val root =
            checkNotNull(javaClass.getResourceAsStream(SPEC_RESOURCE)) { "$SPEC_RESOURCE is not on the test classpath" }
                .use { YAMLMapper().readTree(it) } as ObjectNode
        val components = root.get("components") as ObjectNode
        val schemas = components.get("schemas") as ObjectNode
        val originals = schemas.deepCopy()

        // 1. Index every operation's responses, hoisting each declared body
        //    schema into components/schemas. A JSON pointer through
        //    `/responses/200/...` cannot be used: the validator reads an
        //    all-digit segment as an array index.
        val responses = HashMap<Pair<String, Int>, Map<String, String?>?>()
        val operations = HashSet<String>()
        var hoisted = 0
        for ((path, pathItem) in root.get("paths").properties()) {
            for ((method, operation) in pathItem.properties()) {
                if (method !in HTTP_METHODS) continue
                val operationId =
                    checkNotNull(operation.get("operationId")?.asString()) { "$method $path has no operationId" }
                check(operations.add(operationId)) { "duplicate operationId '$operationId'" }
                for ((code, declared) in operation.get("responses")?.properties().orEmpty()) {
                    val status = checkNotNull(code.toIntOrNull()) { "$operationId: unsupported response key '$code'" }
                    val response = resolveLocal(root, declared)
                    val content = response.get("content")
                    responses[operationId to status] =
                        content?.properties()?.associate { (media, mediaObject) ->
                            media to
                                mediaObject.get("schema")?.let { schema ->
                                    "$RESPONSE_PREFIX${hoisted++}".also { schemas.set(it, schema.deepCopy()) }
                                }
                        }
                }
            }
        }

        // 2. Close every schema reachable from a response body.
        val closer = Closer(schemas, originals)
        for (name in schemas.properties().map { it.key }.toList()) {
            if (!name.startsWith(OPEN_PREFIX)) closer.close(schemas.get(name), closeSelf = true)
        }

        val registry =
            SchemaRegistry.withDialect(Dialects.getOpenApi30()) { builder ->
                builder.schemas(mapOf(DOCUMENT_IRI to jsonMapper.writeValueAsString(root)))
            }
        return Spec(registry, responses, operations, originals.properties().map { it.key }.toSet())
    }

    /** Resolves a local `#/...` reference (a response object, or a schema) to its node. */
    private fun resolveLocal(
        root: JsonNode,
        node: JsonNode,
    ): JsonNode {
        var current = node
        repeat(16) {
            val ref = current.get("\$ref")?.asString() ?: return current
            check(ref.startsWith("#/")) { "non-local \$ref '$ref' is not supported" }
            current = root.at(ref.substring(1))
            check(!current.isMissingNode) { "dangling \$ref '$ref'" }
        }
        error("\$ref chain too deep at $node")
    }

    private class Closer(
        private val schemas: ObjectNode,
        private val originals: ObjectNode,
    ) {
        fun close(
            schema: JsonNode?,
            closeSelf: Boolean,
        ) {
            if (schema !is ObjectNode) return
            // OpenAPI 3.0: members beside a $ref are ignored, and the target is closed where it is defined.
            if (schema.has("\$ref")) return
            schema.get("properties")?.properties()?.forEach { (_, property) -> close(property, closeSelf = true) }
            close(schema.get("items"), closeSelf = true)
            close(schema.get("additionalProperties"), closeSelf = true)
            close(schema.get("not"), closeSelf = true)
            for (keyword in listOf("oneOf", "anyOf")) schema.get(keyword)?.forEach { close(it, closeSelf = true) }

            val allOf = schema.get("allOf") as ArrayNode?
            if (allOf != null && (allOf.size() > 1 || schema.has("properties"))) {
                closeComposite(schema, allOf, closeSelf)
                return
            }
            allOf?.forEach { close(it, closeSelf = true) }
            if (closeSelf && schema.has("properties") && !schema.has("additionalProperties")) {
                schema.put("additionalProperties", false)
            }
        }

        private var openCopies = 0

        /**
         * Closes an `allOf` once, at the composite. Each member is validated
         * open at its top level; a `$ref` member through its own open copy of
         * the referenced schema, so the shared component stays closed where
         * it is used on its own.
         *
         * A property declared by more than one member (`Column` redeclares
         * `ColumnDef.children` as `Column[]`) is checked against its LAST
         * declaration only, the composite's own `properties` counting as
         * last: under closed schemas the earlier one (`ColumnDef[]`, closed)
         * would reject every refined child. That is the one constraint the
         * rule drops, and it is the refinement the spec intends.
         */
        private fun closeComposite(
            schema: ObjectNode,
            allOf: ArrayNode,
            closeSelf: Boolean,
        ) {
            val own = schema.get("properties")?.properties()?.map { it.key }?.toSet().orEmpty()
            val declared = (0 until allOf.size()).map { declaredNames(allOf.get(it)) }
            val open = schema.has("additionalProperties") || declared.any { it == null }
            for (index in 0 until allOf.size()) {
                val member = allOf.get(index)
                val ref = member.get("\$ref")?.asString()
                val target = (if (ref != null) original(ref).deepCopy() else member) as ObjectNode
                val overridden = own + declared.drop(index + 1).filterNotNull().flatten()
                val properties = target.get("properties") as ObjectNode?
                val direct = properties?.properties()?.map { it.key }.orEmpty().toSet()
                val inherited = declaredNames(target).orEmpty() - direct
                check(overridden.none { it in inherited }) {
                    "an allOf member redeclares a property of a nested allOf, which the closing rule " +
                        "does not support: $target"
                }
                overridden.forEach { properties?.remove(it) }
                close(target, closeSelf = false)
                if (ref != null) {
                    val openName = "$OPEN_PREFIX${openCopies++}_${ref.removePrefix(SCHEMAS_POINTER)}"
                    schemas.set(openName, target)
                    allOf.set(index, jsonMapper.createObjectNode().put("\$ref", "$SCHEMAS_POINTER$openName"))
                }
            }
            if (closeSelf && !open) {
                val properties = (schema.get("properties") as ObjectNode?) ?: schema.putObject("properties")
                for (name in declared.filterNotNull().flatten()) if (!properties.has(name)) properties.putObject(name)
                schema.put("additionalProperties", false)
            }
        }

        /** The ORIGINAL (unclosed) schema a `#/components/schemas/` reference names. */
        private fun original(ref: String): JsonNode {
            check(ref.startsWith(SCHEMAS_POINTER)) { "allOf member \$ref '$ref' is not a component schema" }
            val name = ref.removePrefix(SCHEMAS_POINTER)
            return checkNotNull(originals.get(name)) { "dangling \$ref '$ref'" }
        }

        /**
         * The property names a composite member declares, or null when the
         * member admits undeclared keys (an explicit non-false
         * `additionalProperties`), which leaves the composite open.
         */
        private fun declaredNames(member: JsonNode): Set<String>? {
            val target = member.get("\$ref")?.asString()?.let { original(it) } ?: member
            check(!target.has("oneOf") && !target.has("anyOf")) {
                "allOf member with oneOf/anyOf is not supported by the closing rule: $target"
            }
            val additional = target.get("additionalProperties")
            if (additional != null && !(additional.isBoolean && !additional.booleanValue())) return null
            val names = LinkedHashSet<String>()
            target.get("properties")?.properties()?.forEach { names.add(it.key) }
            target.get("allOf")?.forEach { nested -> names.addAll(declaredNames(nested) ?: return null) }
            return names
        }
    }
}
