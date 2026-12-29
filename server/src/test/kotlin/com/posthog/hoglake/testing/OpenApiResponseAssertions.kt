package com.posthog.hoglake.testing

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper
import com.networknt.schema.ExecutionContext
import com.networknt.schema.Schema
import com.networknt.schema.SchemaContext
import com.networknt.schema.SchemaLocation
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.dialect.Dialect
import com.networknt.schema.dialect.Dialects
import com.networknt.schema.format.Format
import com.networknt.schema.format.Formats
import com.networknt.schema.keyword.AnnotationKeyword
import com.networknt.schema.keyword.KeywordType
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.contentType
import tools.jackson.core.JacksonException
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.json.JsonMapper
import java.math.BigInteger
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import tools.jackson.databind.JsonNode as ValidatedNode

/**
 * Validates response bodies against the packaged OpenAPI 3.0 contract
 * (`/openapi/hoglake.yaml` on the classpath, the file the server ships).
 *
 * Call [assertMatchesSpec] with the `operationId`, the HTTP status and the
 * raw body text a real route returned. See [OpenApiResponseValidator] for
 * what is checked, and what is deliberately left open.
 *
 * This is test-only. Nothing in the server reads it.
 */
object OpenApiResponseAssertions {
    const val JSON = "application/json"

    private val packaged: OpenApiResponseValidator by lazy {
        OpenApiResponseValidator.fromClasspath("/openapi/hoglake.yaml")
    }

    /**
     * Asserts [body] is a valid [mediaType] body of [operationId]'s [status]
     * response. Fails with every violation; throws [IllegalArgumentException]
     * when the spec declares no such body, and [IllegalStateException] when
     * the response's schemas use something this validator cannot check
     * exactly.
     */
    fun assertMatchesSpec(
        operationId: String,
        status: Int,
        body: String,
        mediaType: String = JSON,
    ) = packaged.assertMatches(operationId, status, body, mediaType)

    /** The violations [assertMatchesSpec] would report; empty when [body] conforms. */
    fun violations(
        operationId: String,
        status: Int,
        body: String,
        mediaType: String = JSON,
    ): List<String> = packaged.violations(operationId, status, body, mediaType)

    /**
     * [assertMatchesSpec] over a Ktor test-client response, by its status and
     * Content-Type (required); returns the body text for the caller's own
     * assertions.
     */
    suspend fun HttpResponse.bodyMatchingSpec(operationId: String): String {
        val body = bodyAsText()
        val mediaType =
            requireNotNull(contentType()) { "$operationId ${status.value}: response has no Content-Type" }
                .withoutParameters().toString()
        assertMatchesSpec(operationId, status.value, body, mediaType)
        return body
    }

    /** Violations of [body] against one component schema; for the self-tests. */
    internal fun componentViolations(
        schemaName: String,
        body: String,
    ): List<String> = packaged.componentViolations(schemaName, body)

    /** The open schema locations one response reaches; see [OpenApiResponseValidator.openLocations]. */
    internal fun openLocations(
        operationId: String,
        status: Int,
        mediaType: String = JSON,
    ): List<String> = packaged.openLocations(operationId, status, mediaType)
}

/**
 * Validates a response body against the schema one OpenAPI 3.0 document
 * declares for (operationId, status, media type).
 *
 * LIBRARY. The JSON Schema work is networknt json-schema-validator's OpenAPI
 * 3.0 dialect: `$ref`, `required`, `type`, `enum`, `nullable` (on the value or
 * on a composing ancestor), array and string bounds, and the formats it knows
 * (`uuid`, `date-time`, ...). It is on Jackson 3 and the server on Jackson 2:
 * the spec is read and prepared with Jackson 2 and handed to the library as
 * text, and only the body is parsed with Jackson 3.
 *
 * SCOPE. Each (operationId, status, media type) is prepared on first use and
 * cached: its response schema and the component schemas reachable from it are
 * copied into a document of their own, and only that copy is processed, so a
 * schema the requested response does not reach cannot fail it. A lookup that
 * names no declared body fails closed with [IllegalArgumentException]: an
 * unknown or duplicated operationId, an undeclared status (there is no
 * `default` or `4XX` fallback), a response with no `content`, an undeclared
 * media type, or a media type with no schema.
 *
 * FORMATS fail closed. Besides the library's formats, `int32` and `int64`
 * assert their integer range (a number above [Long.MAX_VALUE] is not an
 * int64), `float` and `double` assert a value finite at that width, and `byte`
 * asserts padded RFC 4648 base64. A `format` the validator does not
 * recognise, anywhere in a prepared document, is an [IllegalStateException]
 * unless [ALLOWLISTED_FORMATS] names it with a reason.
 *
 * KEYWORDS fail closed the same way: the library skips a keyword its dialect
 * does not define, with only a log line, so a schema keyword outside the
 * dialect (other than an `x-` extension) is an [IllegalStateException]. The
 * dialect adds JSON Schema's `propertyNames`, which `CustomProperties` uses.
 *
 * CLOSING. OpenAPI's default is that an object admits keys its schema does not
 * declare. This validator reverses that where the spec declares the keys: an
 * object schema with `properties` and no `additionalProperties` is validated as
 * `additionalProperties: false`, so an undeclared or renamed key fails. The
 * walk is schema-aware (`properties` values, `items`, `additionalProperties`,
 * `allOf`/`oneOf`/`anyOf`, `not`), so a property NAMED `properties`
 * (`Table.properties`) is a property, not a keyword.
 *
 * LEFT OPEN, deliberately, because the spec does not declare their keys and
 * closing them would invent a contract: an explicit `additionalProperties`
 * (`true`, or a value schema: a map), an object schema with no `properties`
 * (a bare `type: object`), an array schema with no `items`, and a schema
 * with no `type` and no composition (any JSON value). A `type` array counts
 * each of its names: `[object, "null"]` with no `properties` is a bare object.
 * [openLocations] lists every such place a response
 * reaches, and the self-tests pin that list for the operations they cover, so
 * a new open place reachable from them is a decision, not a silent pass.
 *
 * COMPOSITION. `oneOf`/`anyOf` branches are each closed on their own: each is
 * a complete description. An `allOf` with more than one member, or with
 * `properties` beside it (`Column` is `allOf: [ColumnDef, {field_id, ordinal,
 * children}]`), would be unsatisfiable if every member were closed, so:
 * - every member keeps every constraint it declares, and is validated open
 *   only at its own top level (a `$ref` member through a copy of the
 *   component made for this composite; the shared component stays closed);
 * - the composite is closed over the union of all members' property names;
 * - a property more than one member declares (`ColumnDef.children` is
 *   `ColumnDef[]`, `Column.children` is `Column[]`) is validated against
 *   EVERY declaration. The last one (the composite's own `properties` count
 *   as last) is validated closed. Each earlier one is validated as the spec
 *   wrote it, with every constraint it carries but no closing anywhere below
 *   it, because closed it would reject the keys the later declaration adds.
 *   That is exact only when the last declaration's names include the earlier
 *   one's at every level, which holds when the two have the same shape
 *   through `items` and end in the same component, or in a composite whose
 *   `allOf` includes the earlier component. Any other overlap is an
 *   [IllegalStateException] rather than a guess, as is `additionalProperties`
 *   on the composite or on any member (an open member has no exact closed
 *   union), an `allOf` member that is itself a `oneOf`/`anyOf`, or a
 *   redeclaration of a property a member declares through its own nested
 *   `allOf`.
 */
internal class OpenApiResponseValidator(
    private val document: JsonNode,
    private val source: String,
) {
    companion object {
        private val HTTP_METHODS = setOf("get", "put", "post", "delete", "patch", "head", "options", "trace")
        private const val SCHEMAS_POINTER = "#/components/schemas/"
        private const val DOCUMENT_IRI_PREFIX = "https://hoglake.test/openapi/prepared-"
        private const val ROOT = "__hoglake_test_root"
        private const val OPEN_PREFIX = "__hoglake_test_open_"
        private const val UNCLOSED_PREFIX = "__hoglake_test_unclosed_"

        /**
         * Formats accepted WITHOUT a check, each with its reason. Empty: every
         * format the spec uses today is checked.
         */
        private val ALLOWLISTED_FORMATS: Map<String, String> = emptyMap()

        private val CUSTOM_FORMATS: List<Format> =
            listOf(
                IntegerRangeFormat("int32", Int.MIN_VALUE.toBigInteger(), Int.MAX_VALUE.toBigInteger()),
                IntegerRangeFormat("int64", Long.MIN_VALUE.toBigInteger(), Long.MAX_VALUE.toBigInteger()),
                FiniteFormat("float") { it.floatValue().isFinite() },
                FiniteFormat("double") { it.doubleValue().isFinite() },
                Base64Format,
            )

        private val RECOGNISED_FORMATS: Set<String> =
            Formats.DEFAULT.map { it.name }.toSet() + CUSTOM_FORMATS.map { it.name }

        private val dialect: Dialect =
            Dialect.builder(Dialects.getOpenApi30())
                .also { b -> CUSTOM_FORMATS.forEach { b.format(it) } }
                // Where a prepared document keeps its schemas; not a keyword to validate with.
                .keyword(AnnotationKeyword("components"))
                // JSON Schema draft 6, not OpenAPI 3.0, but `CustomProperties` uses it
                // to state its key grammar; enforced here rather than ignored.
                .keyword(KeywordType.PROPERTY_NAMES)
                .build()

        /**
         * What a schema object may carry besides `x-` extensions: the dialect's
         * keywords, and OpenAPI 3.0's boolean `exclusiveMinimum`/`exclusiveMaximum`,
         * which are not keywords of their own because the library's `minimum` and
         * `maximum` validators read them from the same schema.
         */
        private val KNOWN_KEYWORDS: Set<String> = dialect.keywords.keys + setOf("exclusiveMinimum", "exclusiveMaximum")

        private val mapper = ObjectMapper()

        // Trailing tokens fail: a body followed by more JSON is not one JSON document.
        private val bodyMapper = JsonMapper.builder().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build()
        private val documents = AtomicInteger()

        fun fromClasspath(resource: String): OpenApiResponseValidator {
            val stream =
                checkNotNull(OpenApiResponseValidator::class.java.getResourceAsStream(resource)) {
                    "$resource is not on the test classpath"
                }
            return OpenApiResponseValidator(stream.use { YAMLMapper().readTree(it) }, resource)
        }

        fun fromYaml(yaml: String): OpenApiResponseValidator =
            OpenApiResponseValidator(
                YAMLMapper().readTree(yaml),
                "inline spec",
            )

        private fun componentName(ref: String): String {
            check(ref.startsWith(SCHEMAS_POINTER)) { "\$ref '$ref' is not a component schema; not supported" }
            return ref.removePrefix(SCHEMAS_POINTER)
        }

        private fun refTo(name: String): ObjectNode = mapper.createObjectNode().put("\$ref", "$SCHEMAS_POINTER$name")

        private fun propertiesOf(schema: JsonNode): Map<String, JsonNode> =
            schema.get("properties")?.properties()?.asSequence()?.associate { it.key to it.value }.orEmpty()

        /** Every schema position under [node] with its location, in document order. */
        private fun walk(
            node: JsonNode?,
            location: String,
            visit: (String, JsonNode) -> Unit,
        ) {
            if (node == null || !node.isObject) return
            visit(location, node)
            for ((name, property) in propertiesOf(node)) walk(property, "$location/properties/$name", visit)
            walk(node.get("items"), "$location/items", visit)
            walk(node.get("additionalProperties"), "$location/additionalProperties", visit)
            walk(node.get("not"), "$location/not", visit)
            walk(node.get("propertyNames"), "$location/propertyNames", visit)
            for (keyword in listOf("allOf", "oneOf", "anyOf")) {
                node.get(keyword)?.forEachIndexed { i, member -> walk(member, "$location/$keyword/$i", visit) }
            }
        }

        private val JSON_TYPES = setOf("string", "number", "integer", "boolean", "object", "array", "null")

        /**
         * The names in [node]'s `type`: one, or several in the array form
         * (`[string, "null"]`, JSON Schema's, which the spec uses beside 3.0's
         * `nullable`). The library validates the array form as a union.
         */
        private fun typesOf(node: JsonNode): Set<String> =
            node.get("type")?.let { type -> if (type.isArray) type.map { it.asText() } else listOf(type.asText()) }
                .orEmpty().toSet()

        /** Why [node] admits keys or values the spec does not spell out, or null when it does not. */
        private fun openKind(node: JsonNode): String? {
            if (node.has("\$ref")) return null
            val additional = node.get("additionalProperties")
            if (additional != null) return if (additional.isBoolean && !additional.booleanValue()) null else "map"
            if (listOf(
                    "allOf",
                    "oneOf",
                    "anyOf",
                    "not",
                    "enum",
                    "properties",
                    "items",
                ).any { node.has(it) }
            ) {
                return null
            }
            val types = typesOf(node)
            if (types.isEmpty()) return "any value"
            return listOfNotNull(
                "bare object".takeIf { "object" in types },
                "array of any value".takeIf { "array" in types },
            ).joinToString(" or ").ifEmpty { null }
        }
    }

    private data class Key(
        val operationId: String,
        val status: Int,
        val mediaType: String,
    )

    private class Prepared(
        val schema: Schema,
        /** The root and every component it reaches, as the spec wrote them. */
        val reached: Map<String, JsonNode>,
    )

    private val responses = ConcurrentHashMap<Key, Prepared>()
    private val components = ConcurrentHashMap<String, Prepared>()

    fun assertMatches(
        operationId: String,
        status: Int,
        body: String,
        mediaType: String,
    ) {
        val violations = violations(operationId, status, body, mediaType)
        if (violations.isNotEmpty()) {
            throw AssertionError(
                "response of $operationId $status ($mediaType) does not match $source:\n" +
                    violations.joinToString("\n") { "  - $it" } +
                    "\nbody: ${body.take(4_000)}",
            )
        }
    }

    fun violations(
        operationId: String,
        status: Int,
        body: String,
        mediaType: String,
    ): List<String> = validate(response(Key(operationId, status, mediaType)).schema, body)

    fun componentViolations(
        schemaName: String,
        body: String,
    ): List<String> {
        val prepared =
            components.computeIfAbsent(schemaName) {
                require(document.path("components").path("schemas").has(it)) { "$source has no component schema '$it'" }
                Preparation(refTo(it)).build()
            }
        return validate(prepared.schema, body)
    }

    /**
     * Every place the response's schemas leave open (see "LEFT OPEN" in the
     * class KDoc), as `<component>/<schema path>: <kind>` in document order:
     * `map` (an explicit `additionalProperties`), `bare object` (no
     * `properties`), `array of any value` (no `items`) or `any value` (no
     * `type`, no composition). The response schema itself is `<response>`.
     */
    fun openLocations(
        operationId: String,
        status: Int,
        mediaType: String,
    ): List<String> {
        val found = ArrayList<String>()
        for ((name, schema) in response(Key(operationId, status, mediaType)).reached) {
            walk(schema, if (name == ROOT) "<response>" else name) { location, node ->
                // A propertyNames schema constrains keys, which are strings whatever it says.
                if ("/propertyNames" in location) return@walk
                openKind(node)?.let { found.add("$location: $it") }
            }
        }
        return found
    }

    private fun validate(
        schema: Schema,
        body: String,
    ): List<String> {
        // Parsed once, strictly, and that tree is what is validated.
        val tree =
            try {
                bodyMapper.readTree(body)
            } catch (e: JacksonException) {
                return listOf("body is not JSON: ${e.originalMessage}")
            }
        if (tree == null || tree.isMissingNode) return listOf("body is not JSON: empty")
        return schema.validate(tree).map { "${it.instanceLocation} [${it.keyword}] ${it.message}" }
    }

    private fun response(key: Key): Prepared =
        responses.computeIfAbsent(
            key,
        ) { Preparation(responseSchema(it)).build() }

    private fun responseSchema(key: Key): JsonNode {
        val (operationId, status, mediaType) = key
        val operations =
            document.path("paths").properties().asSequence()
                .flatMap {
                        (_, item) ->
                    item.properties().asSequence().filter { it.key in HTTP_METHODS }.map { it.value }
                }
                .filter { it.path("operationId").asText() == operationId }
                .toList()
        require(operations.isNotEmpty()) { "$source has no operationId '$operationId'" }
        require(operations.size == 1) { "$source declares operationId '$operationId' ${operations.size} times" }
        val declared =
            requireNotNull(operations.single().path("responses").get(status.toString())) {
                "operation '$operationId' declares no $status response"
            }
        val content =
            requireNotNull(resolveResponse(declared).get("content")) {
                "operation '$operationId' $status response declares no body"
            }
        val media =
            requireNotNull(content.get(mediaType)) {
                "operation '$operationId' $status response declares no '$mediaType' body " +
                    "(declared: ${content.fieldNames().asSequence().toList()})"
            }
        return requireNotNull(media.get("schema")) {
            "operation '$operationId' $status '$mediaType' body declares no schema to validate against"
        }
    }

    private fun resolveResponse(node: JsonNode): JsonNode {
        var current = node
        repeat(16) {
            val ref = current.get("\$ref")?.asText() ?: return current
            check(ref.startsWith("#/components/responses/")) { "response \$ref '$ref' is not supported" }
            current = document.at(ref.substring(1))
            check(!current.isMissingNode) { "dangling \$ref '$ref'" }
        }
        error("response \$ref chain too deep at $node")
    }

    /** The component as the spec wrote it. Never mutated. */
    private fun original(name: String): JsonNode =
        checkNotNull(document.path("components").path("schemas").get(name)) {
            "dangling \$ref '$SCHEMAS_POINTER$name'"
        }

    /** One prepared document: [root], the components it reaches, and the copies closing needs. */
    private inner class Preparation(
        private val root: JsonNode,
    ) {
        private val schemas: ObjectNode = mapper.createObjectNode()
        private val reached = LinkedHashMap<String, JsonNode>()
        private var copies = 0

        fun build(): Prepared {
            reached[ROOT] = root
            val pending = ArrayDeque(listOf(root))
            while (pending.isNotEmpty()) {
                walk(pending.removeFirst(), "") { _, node ->
                    val name = node.get("\$ref")?.asText()?.let { componentName(it) } ?: return@walk
                    if (name !in reached) {
                        reached[name] = original(name)
                        pending.addLast(original(name))
                    }
                }
            }
            for ((name, schema) in reached) {
                walk(
                    schema,
                    if (name == ROOT) "<response>" else name,
                ) { location, node -> checkComposite(location, node) }
            }
            for ((name, schema) in reached) schemas.set<JsonNode>(name, schema.deepCopy())
            for (name in reached.keys) close(schemas.get(name), closeSelf = true)
            checkVocabulary()

            val prepared = mapper.createObjectNode().put("\$ref", "$SCHEMAS_POINTER$ROOT")
            prepared.putObject("components").set<JsonNode>("schemas", schemas)
            val iri = "$DOCUMENT_IRI_PREFIX${documents.incrementAndGet()}.json"
            val registry =
                SchemaRegistry.withDialect(dialect) { it.schemas(mapOf(iri to mapper.writeValueAsString(prepared))) }
            return Prepared(registry.getSchema(SchemaLocation.of(iri)), reached)
        }

        /**
         * An `allOf` the closing rule merges (see "COMPOSITION") must not carry
         * `additionalProperties` on itself or on any member, nested members
         * included: an open member has no exact closed union.
         */
        private fun checkComposite(
            location: String,
            node: JsonNode,
        ) {
            val allOf = node.get("allOf") ?: return
            if (allOf.size() < 2 && !node.has("properties")) return

            fun refuse(
                at: String,
                schema: JsonNode,
            ) {
                val ref = schema.get("\$ref")?.asText()
                val where = ref?.let { componentName(it) } ?: at
                val target = ref?.let { original(componentName(it)) } ?: schema
                check(!target.has("additionalProperties")) {
                    "$where sets additionalProperties inside the allOf at $location; " +
                        "the closing rule does not support it"
                }
                target.get("allOf")?.forEachIndexed { i, nested -> refuse("$where/allOf/$i", nested) }
            }
            refuse(location, node)
        }

        private fun checkVocabulary() {
            schemas.properties().forEach { (name, schema) ->
                walk(schema, name) { location, node ->
                    for ((keyword, _) in node.properties()) {
                        check(keyword in KNOWN_KEYWORDS || keyword.startsWith("x-")) {
                            "keyword '$keyword' at $location is not one this validator checks, so it would be " +
                                "ignored: register it in the dialect"
                        }
                    }
                    node.get("type")?.let { type ->
                        val names = if (type.isArray) type.toList() else listOf(type)
                        check(names.isNotEmpty() && names.all { it.isTextual && it.asText() in JSON_TYPES }) {
                            "type $type at $location is not a JSON type name or an array of them"
                        }
                    }
                    val format = node.get("format")?.takeIf { it.isTextual }?.asText() ?: return@walk
                    check(format in RECOGNISED_FORMATS || format in ALLOWLISTED_FORMATS) {
                        "format '$format' at $location is not checked by this validator: implement it, or " +
                            "allowlist it with a reason in ALLOWLISTED_FORMATS"
                    }
                }
            }
        }

        private fun close(
            schema: JsonNode?,
            closeSelf: Boolean,
        ) {
            if (schema !is ObjectNode) return
            // OpenAPI 3.0: members beside a $ref are ignored, and the target is closed where it is defined.
            if (schema.has("\$ref")) return
            for (property in propertiesOf(schema).values) close(property, closeSelf = true)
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

        /** See "COMPOSITION" in the class KDoc. */
        private fun closeComposite(
            schema: ObjectNode,
            allOf: ArrayNode,
            closeSelf: Boolean,
        ) {
            // Members as the spec wrote them: a $ref's target, or an inline
            // member before anything below closes it.
            val members = (0 until allOf.size()).map { allOf.get(it) }
            val written =
                members.map {
                        m ->
                    m.get("\$ref")?.asText()?.let { original(componentName(it)) } ?: m.deepCopy()
                }
            val declared = written.map { declaredProperties(it) }
            val own = propertiesOf(schema)
            for ((index, member) in written.withIndex()) {
                val later = own.keys + declared.drop(index + 1).flatMap { it.keys }
                val nested = nestedNames(member).filter { it in later }
                check(nested.isEmpty()) {
                    "an allOf member declares $nested through a nested allOf and a later member redeclares " +
                        "them; the closing rule does not support it"
                }
            }

            for ((index, member) in members.withIndex()) {
                val ref = member.get("\$ref")?.asText()
                val copy = (if (ref != null) written[index].deepCopy() else member) as ObjectNode
                close(copy, closeSelf = false)
                for ((name, earlier) in declared[index]) {
                    val governing =
                        own[name]
                            ?: declared.drop(index + 1).lastOrNull { it.containsKey(name) }?.get(name)
                            ?: continue
                    check(mergesExactly(earlier, governing)) {
                        "allOf members both declare '$name' and the closing rule cannot merge them exactly: " +
                            "$earlier, then $governing"
                    }
                    (copy.get("properties") as ObjectNode).set<JsonNode>(name, unclosed(earlier))
                }
                if (ref != null) {
                    val name = "$OPEN_PREFIX${copies++}_${componentName(ref)}"
                    schemas.set<JsonNode>(name, copy)
                    allOf.set(index, refTo(name))
                }
            }
            if (closeSelf) {
                val properties = (schema.get("properties") as ObjectNode?) ?: schema.putObject("properties")
                for (name in declared.flatMap { it.keys }) if (!properties.has(
                        name,
                    )
                ) {
                    properties.putObject(name)
                }
                schema.put("additionalProperties", false)
            }
        }

        /** A member's own `properties` plus those of its nested `allOf`. */
        private fun declaredProperties(member: JsonNode): Map<String, JsonNode> {
            check(!member.has("oneOf") && !member.has("anyOf")) {
                "an allOf member with oneOf/anyOf is not supported by the closing rule: $member"
            }
            val names = LinkedHashMap<String, JsonNode>()
            member.get("allOf")?.forEach { nested ->
                val target = nested.get("\$ref")?.asText()?.let { original(componentName(it)) } ?: nested
                names.putAll(declaredProperties(target))
            }
            names.putAll(propertiesOf(member))
            return names
        }

        /** The names [member] declares only through its own nested `allOf`. */
        private fun nestedNames(member: JsonNode): Set<String> =
            declaredProperties(member).keys - propertiesOf(member).keys

        /**
         * Whether validating [earlier] unclosed and [governing] closed is
         * exactly "both declarations hold, and no key beyond their union".
         */
        private fun mergesExactly(
            earlier: JsonNode,
            governing: JsonNode,
        ): Boolean {
            val earlierRef = earlier.get("\$ref")?.asText()
            if (earlierRef != null) {
                val governingRef = governing.get("\$ref")?.asText() ?: return false
                return governingRef == earlierRef || includes(componentName(governingRef), componentName(earlierRef))
            }
            val structural = listOf("properties", "allOf", "oneOf", "anyOf", "not", "additionalProperties")
            if (structural.any { earlier.has(it) }) return false
            // No items: the declaration closes nothing, so validating it unclosed loses nothing.
            val items = earlier.get("items") ?: return true
            return mergesExactly(items, governing.get("items") ?: return false)
        }

        /** Whether component [composite]'s `allOf` includes component [member], directly or transitively. */
        private fun includes(
            composite: String,
            member: String,
        ): Boolean =
            original(composite).get("allOf")?.any { m ->
                val name = m.get("\$ref")?.asText()?.let { componentName(it) }
                name != null && (name == member || includes(name, member))
            } == true

        /** [declaration] as the spec wrote it, its `$ref`s pointing at unclosed copies of their components. */
        private fun unclosed(declaration: JsonNode): JsonNode {
            val copy = declaration.deepCopy<JsonNode>()
            walk(copy, "") { _, node ->
                val target = node.get("\$ref")?.asText()?.let { componentName(it) } ?: return@walk
                (node as ObjectNode).put("\$ref", "$SCHEMAS_POINTER${unclosedComponent(target)}")
            }
            return copy
        }

        private fun unclosedComponent(name: String): String {
            val copyName = "$UNCLOSED_PREFIX$name"
            if (!schemas.has(copyName)) {
                schemas.putObject(copyName) // reserve the name, so a cycle back to this component terminates
                schemas.set<JsonNode>(copyName, unclosed(original(name)))
            }
            return copyName
        }
    }
}

/** `int32`/`int64`: an integer inside the format's range. A non-number is the `type` keyword's to refuse. */
private class IntegerRangeFormat(
    private val name: String,
    private val min: BigInteger,
    private val max: BigInteger,
) : Format {
    override fun getName(): String = name

    override fun matches(
        executionContext: ExecutionContext,
        schemaContext: SchemaContext,
        value: ValidatedNode,
    ): Boolean = !value.isNumber || (value.isIntegralNumber && value.bigIntegerValue() in min..max)
}

/** `float`/`double`: a number that is finite at that width. */
private class FiniteFormat(
    private val name: String,
    private val finite: (ValidatedNode) -> Boolean,
) : Format {
    override fun getName(): String = name

    override fun matches(
        executionContext: ExecutionContext,
        schemaContext: SchemaContext,
        value: ValidatedNode,
    ): Boolean = !value.isNumber || finite(value)
}

/** `byte`: padded RFC 4648 base64 and nothing else. */
private object Base64Format : Format {
    override fun getName(): String = "byte"

    override fun matches(
        executionContext: ExecutionContext,
        value: String,
    ): Boolean = value.length % 4 == 0 && runCatching { Base64.getDecoder().decode(value) }.isSuccess
}
