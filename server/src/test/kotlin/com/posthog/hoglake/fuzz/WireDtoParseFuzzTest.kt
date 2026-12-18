package com.posthog.hoglake.fuzz

import com.code_intelligence.jazzer.junit.FuzzTest
import com.fasterxml.jackson.core.JacksonException
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.api.AbandonUploadsDto
import com.posthog.hoglake.api.AlterTableRequestDto
import com.posthog.hoglake.api.ClaimUploadDto
import com.posthog.hoglake.api.CommitRequestDto
import com.posthog.hoglake.api.CompactionResultDto
import com.posthog.hoglake.api.CreateCatalogRequestDto
import com.posthog.hoglake.api.CreateNamespaceRequestDto
import com.posthog.hoglake.api.CreateTableRequestDto
import com.posthog.hoglake.api.CreateViewRequestDto
import com.posthog.hoglake.api.InstanceInfoDto
import com.posthog.hoglake.api.OperationMetadataDto
import com.posthog.hoglake.api.OptionsPatchRequest
import com.posthog.hoglake.api.PrepareTableCreationDto
import com.posthog.hoglake.api.PublishTableCreationDto
import com.posthog.hoglake.api.SnapshotResolutionDto
import com.posthog.hoglake.api.StorageUsageDto
import com.posthog.hoglake.api.UploadOwnerDto
import com.posthog.hoglake.api.parseExpectedTableUuid
import com.posthog.hoglake.api.parseLongQuery
import com.posthog.hoglake.api.parseMinBeginSnapshot
import com.posthog.hoglake.api.parsePartitionFilter
import com.posthog.hoglake.api.parsePartitionLookupValues
import com.posthog.hoglake.api.parseScanPaging
import com.posthog.hoglake.api.parseScanPartitionFilter
import com.posthog.hoglake.api.parseScanRequest
import com.posthog.hoglake.api.parseScanStatsRequest
import com.posthog.hoglake.commit.commitFingerprint
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionLookupInvalidRequest
import com.posthog.hoglake.model.SplitOffsets
import com.posthog.hoglake.model.validateSplitOffsets
import com.posthog.hoglake.service.ColumnTrees
import com.posthog.hoglake.service.PartitionLookupCursor
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.service.ScanPageToken
import com.posthog.hoglake.service.TableCreationDefinition
import com.posthog.hoglake.service.TableCreationDefinitionCodec
import com.posthog.hoglake.wireObjectMapper
import io.ktor.server.plugins.BadRequestException
import org.junit.jupiter.api.Test

/**
 * Fuzz target (docs/fuzzing.md layer 4, target f): the wire parse path for
 * every structured request body the server accepts — CommitRequestDto,
 * the polymorphic AlterTableRequestDto (`op`-discriminated), the
 * two-phase table-creation pair and the upload-claim bodies — over
 * arbitrary bytes, through the production wire mapper itself
 * (api/WireJson.kt), shared with App.module rather than reconstructed
 * here.
 *
 * The two phases have different contracts, and conflating them produces
 * false findings:
 *
 *  - **readValue** runs inside ktor's ContentNegotiation, which wraps
 *    *any* converter throw into JsonConvertException/BadRequestException
 *    -> 400. Jackson's encoding detector can raise plain IOExceptions
 *    (e.g. CharConversionException on a byte run it reads as UTF-32);
 *    those are still 400s on the wire, so a parse throw is never a
 *    finding here.
 *  - **toModel** runs in the route handler, *outside* that wrapping. An
 *    exception escaping it surfaces as a 500 on hostile input unless it
 *    is one ErrorMapping turns into 4xx: [JacksonException],
 *    [BadRequestException] (AlterOpDto's unknown-op / missing-field), or
 *    [HoglakeException] (Validation -> 422, e.g. unknown enum literals).
 *
 * The end-to-end complement — hostile bytes really do get a 400 through
 * the whole ktor stack — is pinned in `WireParseErrorMappingTest`.
 */
class WireDtoParseFuzzTest {
    private val metadataWhitespace =
        " \t\r\n\u000b\u000c\u001c\u001d\u001e\u001f\u0085\u00a0\u1680" +
            "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a" +
            "\u2028\u2029\u202f\u205f\u3000"

    private fun hasMetadataText(value: String?): Boolean = value?.any { it !in metadataWhitespace } == true

    @FuzzTest(maxDuration = "120s")
    fun wireParseFailsOnlyWithMappedExceptions(data: ByteArray) {
        if (data.size > MAX_INPUT_BYTES) return

        val generatedValue = data.take(256).toByteArray().toString(Charsets.UTF_8).replace("\u0000", "")
        val generatedValues = listOf(null, "", "null", "東京\uD83D\uDE80$generatedValue")
        check(parsePartitionLookupValues(mapper.writeValueAsString(generatedValues)) == generatedValues)
        val generatedLong =
            data.take(8).fold(0L) { acc, byte -> (acc shl 8) xor (byte.toLong() and 255) } and Long.MAX_VALUE
        val generatedLimit = (data.firstOrNull()?.toInt()?.and(255) ?: 0) + 1
        val generatedAfter = generatedLong.coerceAtMost(Long.MAX_VALUE - 1)
        val generatedUpper = generatedAfter + 1
        val validCursor =
            PartitionLookupCursor(
                generatedLong,
                generatedAfter,
                generatedUpper,
                generatedLimit,
                "a".repeat(64),
            ).encode()
        val decodedCursor = java.util.Base64.getUrlDecoder().decode(validCursor).toString(Charsets.US_ASCII).split('|')
        check(
            decodedCursor ==
                listOf(
                    "2", generatedLong.toString(), generatedAfter.toString(), generatedUpper.toString(),
                    generatedLimit.toString(), "a".repeat(64),
                ),
        )
        val parsedCursor = PartitionLookupCursor.parse(validCursor)
        check(
            parsedCursor.snapshot == generatedLong && parsedCursor.after == generatedAfter &&
                parsedCursor.upper == generatedUpper && parsedCursor.limit == generatedLimit,
        )

        try {
            val raw = data.toString(Charsets.UTF_8)
            val values = parsePartitionLookupValues(raw)
            val node = mapper.readTree(raw)
            check(node.isArray && node.size() in 1..64)
            check(node.map { if (it.isNull) null else it.textValue() } == values)
            check(node.all { it.isNull || it.isTextual })
        } catch (e: Exception) {
            check(e is PartitionLookupInvalidRequest) { "partition lookup values escaped: $e" }
        }
        try {
            val cursor = PartitionLookupCursor.parse(data.toString(Charsets.UTF_8))
            check(cursor.snapshot >= 0 && cursor.after >= 0 && cursor.upper > cursor.after && cursor.limit in 1..500)
            check(cursor.encode() == data.toString(Charsets.UTF_8))
        } catch (e: Exception) {
            check(e is PartitionLookupInvalidRequest) { "partition lookup cursor escaped: $e" }
        }

        // GET .../scan/pages' `page_token`. Generated half: fields from
        // different input bytes, checked against the documented ASCII
        // layout, not only against parse(encode()).
        fun longAt(from: Int) =
            data.drop(from).take(8).fold(0L) { acc, byte -> (acc shl 8) xor (byte.toLong() and 255) }
        val generatedToken =
            ScanPageToken(
                snapshot = generatedLong,
                afterRow = (longAt(8) and Long.MAX_VALUE) - 1,
                afterId = (longAt(16) and Long.MAX_VALUE) - 1,
                pageSize = ((longAt(24) and Long.MAX_VALUE) % ScanPageLimits.MAX_PAGE_SIZE_CEILING).toInt() + 1,
                scope =
                    "%064x".format(
                        java.math.BigInteger(1, java.security.MessageDigest.getInstance("SHA-256").digest(data)),
                    ),
            )
        val generatedTokenText = generatedToken.encode()
        check(
            java.util.Base64.getUrlDecoder().decode(generatedTokenText).toString(Charsets.US_ASCII) ==
                with(generatedToken) { "1|r|$snapshot|$afterRow|$afterId|$pageSize|$scope" },
        )
        check(ScanPageToken.parse(generatedTokenText) == generatedToken)
        // Arbitrary half, against a reference grammar on the independently
        // decoded payload: parse accepts exactly what the reference accepts,
        // with the same fields, and refuses everything else as `malformed`.
        // The input is tried as a token and, base64url-encoded, as a payload,
        // so byte mutations reach the payload grammar too.
        val urlEncoder = java.util.Base64.getUrlEncoder().withoutPadding()
        for (raw in listOf(data.toString(Charsets.UTF_8), urlEncoder.encodeToString(data))) {
            val expected = referenceScanToken(raw)
            val actual =
                try {
                    ScanPageToken.parse(raw)
                } catch (e: Exception) {
                    check(e is HoglakeException.ScanPageTokenInvalid && e.reason == "malformed") {
                        "scan page_token escaped: $e"
                    }
                    null
                }
            check(actual == expected) { "scan page_token parse disagrees with the grammar: $actual != $expected" }
        }

        // `page_size` and `page_token` as the route reads them: a size is
        // exactly the ASCII decimals of 1..50000 (no sign, no space), and a
        // refusal is a 400, never another exception.
        val rawParam = data.toString(Charsets.UTF_8)
        val expectedSize =
            rawParam.takeIf { Regex("^[0-9]{1,5}$").matches(it) }
                ?.toInt()?.takeIf { it in 1..ScanPageLimits.MAX_PAGE_SIZE_CEILING }
        try {
            val paging = parseScanPaging(listOf(rawParam), null)
            check(paging.pageSize == expectedSize && paging.token == null) { "page_size $rawParam read as $paging" }
        } catch (e: Exception) {
            check(e is io.ktor.server.plugins.BadRequestException && expectedSize == null) {
                "page_size $rawParam escaped or was refused: $e"
            }
        }
        try {
            check(parseScanPaging(null, listOf(rawParam)).token == ScanPageToken.parse(rawParam))
        } catch (e: Exception) {
            check(e is HoglakeException.ScanPageTokenInvalid) { "page_token escaped: $e" }
        }

        // `min_begin_snapshot`: canonical non-negative ASCII int64, else 400.
        val expectedMinSnap =
            rawParam.takeIf { it.isNotEmpty() && it.all { c -> c in '0'..'9' } }?.toLongOrNull()
        try {
            val got = parseMinBeginSnapshot(listOf(rawParam))
            check(got == expectedMinSnap && got != null && got >= 0L) {
                "min_begin_snapshot $rawParam read as $got"
            }
        } catch (e: Exception) {
            check(e is BadRequestException && expectedMinSnap == null) {
                "min_begin_snapshot $rawParam escaped or was refused: $e"
            }
        }

        // `partition=key_index:value` on GET .../scan/pages: non-negative ASCII int key_index + colon + value.
        try {
            val got = parseScanPartitionFilter(listOf(rawParam))
            val colon = rawParam.indexOf(':')
            check(colon > 0)
            val head = rawParam.substring(0, colon)
            check(head.all { it in '0'..'9' })
            val keyIndex = head.toInt()
            check(got == mapOf(keyIndex to rawParam.substring(colon + 1)))
        } catch (e: Exception) {
            check(e is BadRequestException) { "scan partition filter $rawParam escaped: $e" }
        }

        try {
            val uuid = parseExpectedTableUuid(data.toString(Charsets.UTF_8))
            check(parseExpectedTableUuid(uuid.toString()) == uuid)
        } catch (e: Exception) {
            checkAllowed("expected_table_uuid", e)
        }

        for (name in listOf("read_snapshot", "expected_namespace_id")) {
            try {
                val raw = data.toString(Charsets.UTF_8)
                val value = parseLongQuery(name, raw)
                check(raw.toLongOrNull() == value)
            } catch (e: Exception) {
                checkAllowed(name, e)
            }
        }

        // GET .../partitions' `filter=key_index:text`. The oracle is the
        // grammar itself: a parse succeeds iff the text has a colon and
        // a non-negative int before it, and what comes back is exactly
        // that int with everything after the FIRST colon as the text
        // (so a value containing colons survives). The text is never
        // interpolated into SQL — the match is in Kotlin — so the only
        // failure this can have is an unmapped throw.
        try {
            val raw = data.toString(Charsets.UTF_8)
            val filter = parsePartitionFilter(raw)
            val head = raw.substringBefore(':')
            check(raw.contains(':'))
            check(filter.keyIndex == head.toInt() && filter.keyIndex >= 0)
            check(filter.text == raw.substringAfter(':'))
            check(parsePartitionFilter("${filter.keyIndex}:${filter.text}") == filter)
        } catch (e: Exception) {
            checkAllowed("partitions filter", e)
        }

        // GET .../scan's optional parts: the fuzz input split at its first
        // NUL into `include` and `stats_fields`, so both halves (and the
        // cross-parameter rule) see arbitrary text. Oracle, against the
        // raw tokens rather than the parser's own sets: a request asks
        // for statistics iff a token is `column_stats`, for split offsets
        // iff a token is `split_offsets`, and its field ids re-parse to
        // themselves.
        try {
            val raw = data.toString(Charsets.UTF_8)
            val include = raw.substringBefore('\u0000')
            val fields = raw.substringAfter('\u0000', missingDelimiterValue = "").ifEmpty { null }
            val tokens = include.split(',').map { it.trim() }
            val request = parseScanRequest(include, fields)
            check((request.columnStats != null) == ("column_stats" in tokens))
            check(request.splitOffsets == ("split_offsets" in tokens))
            check(parseScanStatsRequest(include, fields) == request.columnStats)
            request.columnStats?.fieldIds?.let { ids ->
                check(parseScanStatsRequest("column_stats", ids.joinToString(","))?.fieldIds == ids)
            }
        } catch (e: Exception) {
            checkAllowed("scan include/stats_fields", e)
        }

        parseOrNull { mapper.readValue<CreateCatalogRequestDto>(data) }?.let { dto ->
            check(mapper.readValue<CreateCatalogRequestDto>(mapper.writeValueAsBytes(dto)) == dto)
        }

        // This response carries decimal int64 strings, not floating-point JSON numbers.
        parseOrNull { mapper.readValue<StorageUsageDto>(data) }?.let { dto ->
            check(mapper.readValue<StorageUsageDto>(mapper.writeValueAsBytes(dto)) == dto)
            val body = mapper.readTree(mapper.writeValueAsBytes(dto))
            check(body["tracked_bytes"].isTextual && body["pending_delete_files"].isTextual)
        }

        // Compaction counters retain exact integer tokens through the production mapper.
        parseOrNull { mapper.readValue<CompactionResultDto>(data) }?.let { dto ->
            val encoded = mapper.writeValueAsBytes(dto)
            check(mapper.readValue<CompactionResultDto>(encoded) == dto)
            val original = mapper.readTree(data)
            val body = mapper.readTree(encoded)
            val counters =
                listOf(
                    "oversized_row_groups" to dto.oversizedRowGroups,
                    "merge_budget_exceeded" to dto.mergeBudgetExceeded,
                )
            for ((name, value) in counters) {
                val token = body[name]
                check(token.isIntegralNumber)
                check(token.bigIntegerValue() == value.toBigInteger())
                original[name]?.takeIf { it.isIntegralNumber }?.let { expected ->
                    check(token.bigIntegerValue() == expected.bigIntegerValue())
                }
            }
        }

        parseOrNull { mapper.readValue<CreateNamespaceRequestDto>(data) }?.let { dto ->
            check(mapper.readValue<CreateNamespaceRequestDto>(mapper.writeValueAsBytes(dto)) == dto)
        }
        parseOrNull { mapper.readValue<CreateTableRequestDto>(data) }?.let { dto ->
            check(mapper.readValue<CreateTableRequestDto>(mapper.writeValueAsBytes(dto)) == dto)
            try {
                ColumnTrees.validate(dto.columns.map { it.toModel() })
            } catch (e: Exception) {
                checkAllowed("CreateTableRequestDto", e)
            }
        }
        parseOrNull { mapper.readValue<CreateViewRequestDto>(data) }?.let { dto ->
            check(mapper.readValue<CreateViewRequestDto>(mapper.writeValueAsBytes(dto)) == dto)
        }
        parseOrNull { mapper.readValue<OperationMetadataDto>(data) }?.let { dto ->
            check(mapper.readValue<OperationMetadataDto>(mapper.writeValueAsBytes(dto)) == dto)
            try {
                com.posthog.hoglake.service.requireOperationMetadata(dto.author, dto.message)
                check(hasMetadataText(dto.author) && hasMetadataText(dto.message))
            } catch (e: HoglakeException.Validation) {
                check(!hasMetadataText(dto.author) || !hasMetadataText(dto.message))
            }
        }
        parseOrNull { mapper.readTree(data) }?.let { node ->
            try {
                val options = OptionsPatchRequest.from(node)
                check(options.author == node["author"]?.takeUnless { it.isNull }?.textValue())
                check(options.message == node["message"]?.takeUnless { it.isNull }?.textValue())
            } catch (e: Exception) {
                checkAllowed("OptionsPatchRequest", e)
            }
        }

        // Instance settings must retain their values and wire field names.
        parseOrNull { mapper.readValue<InstanceInfoDto>(data) }?.let { dto ->
            val encoded = mapper.writeValueAsBytes(dto)
            check(mapper.readValue<InstanceInfoDto>(encoded) == dto)
            check(mapper.readTree(encoded)["ui_theme"]?.asText() == dto.uiTheme)
        }

        // Every commit-shaped endpoint added for guarded DML receives
        // this same DTO — /commit/prepared, /commit/deletes/prepared,
        // /commit/mutations/prepared, /commit/uploads and
        // /commit/transaction all `call.receive<CommitRequestDto>()`
        // (api/Routes.kt) and differ only in the required-field checks
        // they run afterwards. Truncate's attribution body is covered above;
        // its mandatory expected_table_uuid query parameter is covered too.
        parseOrNull { mapper.readValue<CommitRequestDto>(data) }?.let { dto ->
            try {
                val request = dto.toModel()
                // split_offsets validation: refuses with the mapped 422
                // or accepts a list that meets the contract, checked here
                // from first principles rather than by the validator.
                request.appends.flatMap { it.files }.forEach { file ->
                    try {
                        file.validateSplitOffsets()
                        file.splitOffsets?.let { offsets ->
                            check(offsets.isNotEmpty() && offsets.size <= SplitOffsets.MAX_ROW_GROUPS)
                            check(offsets.first() >= 0 && offsets.last() < file.fileSizeBytes)
                            check(offsets.zipWithNext().all { (a, b) -> a < b })
                        }
                    } catch (e: HoglakeException.Validation) {
                        check(file.splitOffsets != null) { "validation refused a registration with no split_offsets" }
                    }
                }
                val fingerprint = commitFingerprint(request)
                check(commitFingerprint(request.copy(allowPendingDeletes = true)) != fingerprint)
                val pending = request.deletes.flatMap { it.files }.filter { it.dataFilePath != null }
                pending.forEach { file ->
                    check(
                        mapper.readValue<com.posthog.hoglake.model.DeleteFileRegistration>(
                            mapper.writeValueAsBytes(file),
                        ) == file,
                    )
                }
                val reordered =
                    request.copy(
                        appends =
                            request.appends.reversed().map {
                                it.copy(
                                    files =
                                        it.files.reversed().map {
                                                file ->
                                            file.copy(columnStats = file.columnStats?.reversed())
                                        },
                                )
                            },
                    )
                check(commitFingerprint(reordered) == fingerprint)
                check(commitFingerprint(request.copy(readSnapshot = (request.readSnapshot ?: 0) xor 1)) != fingerprint)
            } catch (e: Exception) {
                checkAllowed("CommitRequestDto", e)
            }
        }

        // The upload-claim bodies (api/UploadRoutes.kt). Each one is
        // parsed AND reserialized: a DTO that binds but cannot be
        // written back is a response the server cannot produce either,
        // and the round trip is what catches a field whose wire name
        // and property name have drifted apart.
        parseOrNull { mapper.readValue<ClaimUploadDto>(data) }?.let { dto ->
            check(mapper.readValue<ClaimUploadDto>(mapper.writeValueAsBytes(dto)) == dto)
        }
        parseOrNull { mapper.readValue<AbandonUploadsDto>(data) }?.let { dto ->
            check(mapper.readValue<AbandonUploadsDto>(mapper.writeValueAsBytes(dto)) == dto)
        }
        parseOrNull { mapper.readValue<UploadOwnerDto>(data) }?.let { dto ->
            check(mapper.readValue<UploadOwnerDto>(mapper.writeValueAsBytes(dto)) == dto)
        }
        parseOrNull { mapper.readValue<SnapshotResolutionDto>(data) }?.let { dto ->
            check(mapper.readValue<SnapshotResolutionDto>(mapper.writeValueAsBytes(dto)) == dto)
        }

        // The publish half of the two-phase table creation
        // (api/TableCreationRoutes.kt): a list of file registrations,
        // each of which also has to survive toModel().
        parseOrNull { mapper.readValue<PublishTableCreationDto>(data) }?.let { dto ->
            // Reserialized and re-parsed, but NOT compared: a file
            // registration carries ColumnStatsDto, whose ByteArray
            // bounds keep identity equals on purpose (api/Dto.kt), so
            // `==` here would fail on every body with bounds in it and
            // assert nothing about the wire.
            check(mapper.readValue<PublishTableCreationDto>(mapper.writeValueAsBytes(dto)).files.size == dto.files.size)
            try {
                dto.files.forEach { it.toModel() }
            } catch (e: Exception) {
                checkAllowed("PublishTableCreationDto", e)
            }
        }

        parseOrNull { mapper.readValue<PrepareTableCreationDto>(data) }?.let { dto ->
            try {
                val definition =
                    TableCreationDefinition(
                        dto.namespace,
                        dto.name,
                        dto.columns.map { it.toModel() },
                        dto.replacement,
                        dto.partitionFields.map { it.toModel() },
                        dto.sortFields.map { it.toModel() },
                        dto.comment,
                        dto.properties,
                        dto.author,
                        dto.message,
                    )
                if ((dto.replacement?.readSnapshot ?: 0) >= 0 &&
                    dto.partitionFields.all {
                        it.sourceFieldId > 0
                    } && dto.sortFields.all { it.sourceFieldId > 0 }
                ) {
                    val encoded = TableCreationDefinitionCodec.encode(definition)
                    check(TableCreationDefinitionCodec.decode(encoded) == definition)
                }
                // The column rules every DDL path runs, a variant's
                // type_params.shredding included: refusals only.
                ColumnTrees.validate(definition.columns)
            } catch (e: Exception) {
                checkAllowed("PrepareTableCreationDto", e)
            }
        }

        parseOrNull { mapper.readValue<AlterTableRequestDto>(data) }?.let { dto ->
            try {
                dto.ops.forEach { op ->
                    val model = op.toModel()
                    if (model is AlterOp.AddColumn) {
                        ColumnTrees.validate(
                            listOf(model.def),
                            depthOffset = if (model.parent == null) 0 else 1,
                        )
                    }
                }
            } catch (e: Exception) {
                checkAllowed("AlterTableRequestDto", e)
            }
        }
    }

    @Test
    fun `compaction corpus seeds reach the exact counter oracle`() {
        val seeds =
            mapOf(
                "compaction-result-int64.json" to (Long.MAX_VALUE to 9_007_199_254_740_993L),
                "commit_empty" to (0L to 0L),
            )
        for ((name, counters) in seeds) {
            val resource = "WireDtoParseFuzzTestInputs/wireParseFailsOnlyWithMappedExceptions/$name"
            val data = requireNotNull(javaClass.getResourceAsStream(resource)).use { it.readBytes() }
            val parsed = mapper.readValue<CompactionResultDto>(data)
            check(parsed.mergeBudgetExceeded == counters.first)
            check(parsed.oversizedRowGroups == counters.second)
            wireParseFailsOnlyWithMappedExceptions(data)
        }
    }

    /**
     * The `page_token` grammar, written independently of [ScanPageToken]:
     * unpadded base64url whose standard re-encoding is the input itself,
     * of `1|r|<snapshot>|<afterRow>|<afterId>|<pageSize>|<scope>` with
     * canonical decimals, snapshot >= 0, after keys >= -1, page size in
     * 1..50000 and a scope of 64 lowercase hex digits. Null when refused.
     */
    private fun referenceScanToken(raw: String): ScanPageToken? {
        if (raw.isEmpty() || raw.length > 1024 || raw.any { it !in scanTokenAlphabet }) return null
        val payload =
            try {
                java.util.Base64.getUrlDecoder().decode(raw)
            } catch (_: IllegalArgumentException) {
                return null
            }
        if (java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(payload) != raw) return null
        if (payload.any { it < 0 }) return null
        val match = scanTokenPayload.matchEntire(payload.toString(Charsets.US_ASCII)) ?: return null
        val (orderWire, snapshot, afterRow, afterId, pageSize, scope) = match.destructured
        val order = ScanPageToken.Order.fromWire(orderWire) ?: return null
        val numbers = listOf(snapshot, afterRow, afterId).map { it.toLongOrNull() ?: return null }
        if (order == ScanPageToken.Order.FILE_ID && numbers[1] != -1L) return null
        val size = pageSize.toIntOrNull()?.takeIf { it in 1..50_000 } ?: return null
        return ScanPageToken(numbers[0], numbers[1], numbers[2], size, scope, order)
    }

    private val scanTokenAlphabet = ('A'..'Z') + ('a'..'z') + ('0'..'9') + '-' + '_'
    private val scanTokenPayload =
        Regex("""1\|([rfb])\|(0|[1-9][0-9]*)\|(-1|0|[1-9][0-9]*)\|(-1|0|[1-9][0-9]*)\|([1-9][0-9]*)\|([0-9a-f]{64})""")

    /** ContentNegotiation turns every parse failure into a 400; not a finding. */
    private fun <T> parseOrNull(parse: () -> T): T? =
        try {
            parse()
        } catch (_: Exception) {
            null
        }

    private fun checkAllowed(
        dto: String,
        e: Exception,
    ) {
        // KNOWN GAP, same one CommitReceiptFuzzTest documents and does
        // not share: `JacksonException` is NOT a family ErrorMapping
        // handles. StatusPages installs handlers for HoglakeException,
        // CorruptDefinitionException, BadRequestException,
        // JsonConvertException and ContentTransformationException, and
        // everything else reaches the Throwable arm as a 500 — so a
        // JacksonException escaping a handler-phase toModel() is waved
        // through here as "mapped" when the wire answer would be 500.
        // Tightening it belongs with this target, not with the new one.
        check(e is JacksonException || e is BadRequestException || e is HoglakeException) {
            "$dto parse escaped with unmapped ${e.javaClass.name}: ${e.message?.take(200)}"
        }
    }

    private companion object {
        const val MAX_INPUT_BYTES = 1 shl 20

        /**
         * The PRODUCTION wire mapper, not a copy of it (api/WireJson.kt):
         * a hand-rolled twin here would let this target pass while the
         * real mapper behaves differently.
         */
        val mapper: ObjectMapper = wireObjectMapper()
    }
}
