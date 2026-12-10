package com.posthog.hoglake.fuzz

import com.posthog.hoglake.MemoryOutputFile
import com.posthog.hoglake.compaction.InvalidDataException
import com.posthog.hoglake.compaction.ParquetRewriter
import com.posthog.hoglake.compaction.UnconvertibleSchemaException
import com.posthog.hoglake.compaction.roomySpill
import com.posthog.hoglake.hydrator.CatalogColumn
import com.posthog.hoglake.hydrator.FooterParse
import com.posthog.hoglake.hydrator.FooterStats
import com.posthog.hoglake.memoryInput
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.assignFieldIds
import com.posthog.hoglake.service.ColumnTrees
import com.posthog.hoglake.stats.IcebergSingleValue
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.schema.GroupType
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.Type
import java.util.Locale

/** One oracle violation. [kind] is the dedupe key. */
class Finding(
    val kind: String,
    val detail: String,
    val cause: Throwable? = null,
) {
    /** Root frame of the cause, for dedupe. */
    val frame: String
        get() =
            cause?.let { c ->
                val t = generateSequence(c) { it.cause }.last()
                "${t.javaClass.name}@" +
                    (
                        t.stackTrace.firstOrNull()
                            ?.let { "${it.className}.${it.methodName}:${it.lineNumber}" } ?: "?"
                    )
            } ?: ""

    override fun toString(): String = "[$kind] $detail${if (frame.isEmpty()) "" else " | $frame"}"
}

/**
 * Campaign 1: the reader/rewriter AGREEMENT fuzzer.
 *
 * One iteration builds a random VALID catalog column tree, derives a
 * parquet MessageType from it (canonical, or heavily mutated: any
 * repetition, any annotation, ids present/absent/wrong/duplicated,
 * synthetic layers renamed, arities broken, physical types swapped),
 * writes a small data file under that schema, and then runs BOTH
 * surfaces over it:
 *
 *  - [FooterStats.aggregate] (the hydrator's read side)
 *  - [ParquetRewriter.rewrite] (compaction's write side)
 *
 * Oracles: typed-refusal-only on both surfaces; bound sanity; no stats
 * for a field id the catalog does not own; per-leaf value conservation
 * for accepted rewrites; and agreement — a leaf the rewriter copied real
 * values for must have produced stats on the read side.
 */
object NestedAgreement {
    /**
     * The rewrite output codec this campaign asks for.
     *
     * UNCOMPRESSED, and deliberately not the production default: what
     * the oracles below judge is SCHEMA pairing and value conservation,
     * and a page codec changes neither. Compaction's real codec choice
     * (zstd) is a storage decision covered by its own tests; here it
     * bought nothing and cost 5 ms of zstd-jni setup per accepted
     * rewrite, measured, which is more than every other phase of an
     * iteration put together.
     */
    private val FUZZ_CODEC = ParquetRewriter.OutputCodec(CompressionCodecName.UNCOMPRESSED)

    fun runOne(
        e: Entropy,
        sink: (Finding) -> Unit,
    ) {
        val depth = e.int(1, NestedFuzz.maxDepth())
        val generated = NestedFuzz.genDefs(e, e.int(1, 4), depth)
        val defs = if (e.bool()) NestedFuzz.withLongerNames(generated) else generated

        // Oracle 0: a tree built to the documented rules must validate.
        try {
            ColumnTrees.validate(defs)
        } catch (t: Throwable) {
            sink(Finding("validate-refused-valid-tree", "defs=$defs", t))
            return
        }

        val assigned: List<Column> = assignFieldIds(defs, 1L)
        val live: List<Column> = if (e.int(0, 99) < 15) NestedFuzz.withCaseTwin(e, assigned) else assigned
        val catalog: List<CatalogColumn> = NestedFuzz.toCatalogColumns(live)

        val canonical = e.int(0, 9) < 3
        val derived = NestedFuzz.deriveSchema(e, live, if (canonical) 0 else e.int(5, 40))
        // The Trino import path's files: no field ids, names in the
        // source's case (docs/identifier-case.md §Ingestion and file
        // registration). Drawn after the schema, so it changes no shape
        // the draws before it make.
        val respelled = e.int(0, 99) < 20
        val schema = if (respelled) NestedFuzz.idlessRespelled(e, derived.schema) else derived.schema

        // The generated file lives in MEMORY, never in a temp directory.
        // Production never stages a parquet object to local disk — the
        // hydrator reads a byte range and compaction reads S3 in place —
        // so a temp file added a filesystem the subject does not have
        // and charged every iteration for open/create/stat/unlink.
        val rows = e.int(1, 6)
        val maxRep = if (e.int(0, 99) < 3) e.int(20, 120) else e.int(0, 4)
        val srcSink = MemoryOutputFile()
        try {
            NestedFuzz.writeFile(e, schema, srcSink, rows, maxRep)
        } catch (t: Throwable) {
            // Generator could not express data for this shape (e.g. INT96
            // in an odd slot). Not a finding: the subject never saw it.
            return
        }
        val src = memoryInput(srcSink.bytes())

        val footer: ParquetMetadata =
            try {
                FooterParse.parse(src)
            } catch (t: Throwable) {
                sink(Finding("own-output-unreadable", "schema=$schema", t))
                return
            }

        // ---- reader surface, whole-catalog -------------------------------
        val allAggs =
            try {
                FooterStats.missingFieldIds(schema)
                FooterStats.usesFieldIds(schema)
                FooterStats.aggregate(footer, catalog, SRC_LABEL)
            } catch (t: Throwable) {
                sink(Finding("reader-raw-throw", "schema=$schema catalog=$catalog", t))
                return
            }

        // ---- CORRECTNESS, not agreement ----------------------------------
        checkBindingGroundTruth(catalog, schema, emptyList(), sink)
        checkReaderReadTheBoundColumn(catalog, schema, footer, allAggs, sink)
        checkAmbiguityRefusesTheRewrite(live, catalog, schema, src, sink)

        val catalogLeafIds = leafIds(catalog)
        val catalogNodeIds = allNodeIds(catalog)
        for (agg in allAggs) {
            if (agg.fieldId !in catalogLeafIds) {
                sink(
                    Finding(
                        "stats-for-unowned-field",
                        "field ${agg.fieldId} not a catalog LEAF (nodes=$catalogNodeIds) schema=$schema",
                    ),
                )
            }
            checkBounds(agg, catalog, sink, schema)
        }

        // ---- per top-level column: rewrite + agreement --------------------
        // Read back ONCE, not once per column: the input never changes
        // inside the loop, and re-opening it per column was the single
        // most expensive line in the campaign.
        val inLeaves by lazy { NestedFuzz.leafStats(src).second }
        val inById by lazy {
            inLeaves
                .filter { it.fieldId != null }
                .groupBy { it.fieldId!! }
        }
        val duplicates = NestedFuzz.duplicateIds(schema)
        val duplicateNames = duplicateSiblingNames(schema)
        val partlyIdless = FooterStats.missingFieldIds(schema)
        for (col in live) {
            val out = MemoryOutputFile()
            val sortFields = maybeSort(e, col)
            // Which of the two typed refusals fired, if either. The
            // agreement oracles below are about SCHEMA agreement — do
            // the two surfaces accept the same shapes — so a refusal
            // over a VALUE (an empty blob under a decimal, a row past
            // the node budget) is outside what they can judge, and
            // reporting one as a shape disagreement would be noise.
            var dataRefused = false
            val result =
                try {
                    ParquetRewriter.rewrite(
                        listOf(ParquetRewriter.Input(src, SRC_LABEL, 0L, null, false)),
                        listOf(col),
                        sortFields,
                        out,
                        ParquetRewriter.DEFAULT_MAX_NODES_PER_ROW,
                        FUZZ_CODEC,
                        spill = if (sortFields.isEmpty()) null else roomySpill(),
                    )
                } catch (t: UnconvertibleSchemaException) {
                    null
                } catch (t: InvalidDataException) {
                    dataRefused = true
                    // The rewriter's SECOND typed refusal: a DURABLE
                    // writer fault (a bad value, or a file contradicting
                    // its own registration) rather than a schema pairing
                    // this plan could resolve. Typed is the contract;
                    // which of the two it is, is not.
                    null
                } catch (t: Throwable) {
                    sink(
                        Finding(
                            "rewriter-raw-throw",
                            "live=${col.def.type.wire} name=${col.def.name} sort=$sortFields schema=$schema",
                            t,
                        ),
                    )
                    continue
                }

            if (result == null) {
                // REVERSE DIRECTION: the rewriter refused the column, but
                // the reader bound and BOUNDED every leaf under it — it saw
                // nothing wrong at all. Sanctioned only when the reader's
                // rows carry no bounds (the counts-without-bounds
                // physical-mismatch case in the documented matrix).
                val perColRefused =
                    try {
                        FooterStats.aggregate(footer, listOf(catalogOf(catalog, col.fieldId)!!), SRC_LABEL)
                    } catch (t: Throwable) {
                        emptyList()
                    }
                val wanted = leafIdsUnder(catalogOf(catalog, col.fieldId)!!)
                val bounded = perColRefused.filter { it.lowerBound != null }.map { it.fieldId }.toSet()
                // Duplicate NAMES are the same class of sanctioned
                // asymmetry as duplicate IDS, and for a concrete reason:
                // the reader only READS, and reads by id, so a file with
                // two `z1` fields carrying distinct ids is unambiguous to
                // it. The rewriter has to BUILD a schema and then address
                // its fields, and parquet-java addresses a group's fields
                // by name — so the same file is a coin flip on the write
                // side. Refusing it there is the fix, not a disagreement.
                if (!dataRefused && duplicateNames.isEmpty() && !documentedDeferral(col, schema) &&
                    wanted.isNotEmpty() && bounded.containsAll(wanted)
                ) {
                    sink(
                        Finding(
                            "agreement-reader-bounded-writer-refused",
                            "rewriter refused '${col.def.name}' (${col.def.type.wire}) but the reader " +
                                "produced BOUNDS for every leaf under it ($wanted).\n    liveColumn=$col" +
                                "\n    inSchema=$schema",
                        ),
                    )
                }
                if (canonical && !respelled && !dataRefused && duplicates.isEmpty() && duplicateNames.isEmpty() &&
                    !documentedDeferral(col, schema)
                ) {
                    sink(
                        Finding(
                            "canonical-schema-refused",
                            "rewriter refused its OWN canonical shape for ${col.def.type.wire} " +
                                "'${col.def.name}' params=${col.def.typeParams} schema=$schema",
                        ),
                    )
                }
                continue
            }

            if (result.rowsWritten != rows.toLong()) {
                sink(
                    Finding(
                        "row-count-loss",
                        "rowsWritten=${result.rowsWritten} input rows=$rows schema=$schema",
                    ),
                )
            }

            val outFile = memoryInput(out.bytes())
            val (outSchema, outLeaves) =
                try {
                    NestedFuzz.leafStats(outFile)
                } catch (t: Throwable) {
                    sink(Finding("rewrite-output-unreadable", "outSchema-from=$col schema=$schema", t))
                    continue
                }

            // Round trip: the output must read back through the reader too.
            try {
                val outFooter = FooterParse.parse(outFile)
                FooterStats.aggregate(outFooter, listOf(catalogOf(catalog, col.fieldId)!!), OUT_LABEL)
            } catch (t: Throwable) {
                sink(Finding("roundtrip-reader-throw", "outSchema=$outSchema", t))
            }

            checkRewriteKeptTheBoundValues(col, schema, outLeaves, inLeaves, sink)

            val perCol =
                try {
                    FooterStats.aggregate(footer, listOf(catalogOf(catalog, col.fieldId)!!), SRC_LABEL)
                } catch (t: Throwable) {
                    sink(Finding("reader-raw-throw-percol", "col=$col schema=$schema", t))
                    continue
                }
            val readLeaves = perCol.associateBy { it.fieldId }

            for (leaf in outLeaves) {
                val fid = leaf.fieldId ?: continue
                if (fid == ParquetRewriter.ROW_ID_FIELD_ID) continue
                val nonNull = leaf.valueCount - (leaf.nullCount ?: 0L)
                if (nonNull <= 0L) continue

                // AGREEMENT: the rewriter copied real values into this
                // leaf, so the reader must have bound it too.
                if (fid.toLong() !in readLeaves.keys) {
                    sink(
                        Finding(
                            "agreement-writer-copied-reader-silent",
                            "field $fid copied ($nonNull values, outPath=${leaf.path}) by the rewriter " +
                                "but the reader produced no stats row.\n    liveColumn=$col\n    " +
                                "readerLeaves=${readLeaves.keys}\n    inSchema=$schema\n    outSchema=$outSchema",
                        ),
                    )
                }

                // CONSERVATION: bound by a unique id on the input side —
                // and ONLY when every binding node of the input carries
                // one. In a partly id-less file "the leaf with parquet id
                // N" and "the column the binding rule chose for catalog
                // field N" are different columns: an id-less field
                // matching by NAME is a legal binding, and the same
                // number may sit on some unrelated nested leaf. Comparing
                // those two is comparing different columns, not measuring
                // loss.
                val srcLeaf = inById[fid]?.singleOrNull()
                if (srcLeaf != null && duplicates.isEmpty() && !partlyIdless && srcLeaf.nullCount != null) {
                    val srcNonNull = srcLeaf.valueCount - srcLeaf.nullCount
                    if (srcNonNull != nonNull) {
                        sink(
                            Finding(
                                "conservation-loss",
                                "field $fid: input non-null=$srcNonNull output non-null=$nonNull " +
                                    "(srcPath=${srcLeaf.path} outPath=${leaf.path}) schema=$schema",
                            ),
                        )
                    }
                }
            }
        }
    }

    /**
     * The binding rule, restated from the SPEC and deliberately not
     * shared with the subject (docs/identifier-case.md §Ingestion and
     * file registration), for the column [fieldId]/[name] among its
     * [siblings] (field id, name), itself included.
     *
     * First phase, per column: the field carrying its id (when the file
     * uses ids), else the id-less field spelled exactly as it. Second
     * phase, for a column the first left unbound: the id-less fields no
     * column took in the first phase whose name equals the column's after
     * lowering ASCII letters. One such field binds, unless another column
     * still unbound lowers to the same name; two bind nothing
     * ([AMBIGUOUS]). Third, a column still unbound whose name truffle
     * matches (Unicode case mapping, [trinoEquals]) to an id-less field
     * nobody bound is [AMBIGUOUS] too: the server's fold is ASCII, and
     * binding nothing would null-fill what Trino reads.
     *
     * A second, independent statement of the rule is the whole point.
     * Every other oracle in this file asks whether the two surfaces
     * AGREE, and agreement stopped being a correctness signal the moment
     * they were unified behind one implementation: a bug in the shared
     * rule makes both of them wrong in the same way, and 1.07M
     * executions saw nothing while an id-less field that merely shared a
     * column's NAME outranked the field carrying its ID — the reader
     * bounding one column and compaction copying it into the slot of
     * another. Its own ASCII lowering, too, rather than
     * `Identifiers.fold`, and scans rather than the subject's maps.
     */
    private fun expectedBindIndex(
        fields: List<Type>,
        fieldId: Long,
        name: String,
        useFieldIds: Boolean,
        siblings: List<Pair<Long, String>>,
    ): Int = expectedBindings(fields, useFieldIds, siblings)[siblings.indexOf(fieldId to name)]

    private fun expectedBindings(
        fields: List<Type>,
        useFieldIds: Boolean,
        siblings: List<Pair<Long, String>>,
    ): IntArray {
        fun firstPhase(
            id: Long,
            n: String,
        ): Int {
            if (useFieldIds) {
                for ((i, f) in fields.withIndex()) {
                    if (f.id?.intValue()?.toLong() == id) return i
                }
            }
            for ((i, f) in fields.withIndex()) {
                if (f.id == null && f.name == n) return i
            }
            return -1
        }
        val first = IntArray(siblings.size) { s -> firstPhase(siblings[s].first, siblings[s].second) }
        val taken = first.filter { it >= 0 }.toSet()
        val second =
            IntArray(siblings.size) { s ->
                if (first[s] >= 0) {
                    first[s]
                } else {
                    val key = asciiLower(siblings[s].second)
                    val candidates =
                        fields.indices.filter { i ->
                            fields[i].id == null && i !in taken && asciiLower(fields[i].name) == key
                        }
                    val unboundTwins =
                        siblings.indices.count {
                                t ->
                            first[t] < 0 && asciiLower(siblings[t].second) == key
                        }
                    when {
                        candidates.isEmpty() -> -1
                        candidates.size > 1 || unboundTwins > 1 -> AMBIGUOUS
                        else -> candidates.single()
                    }
                }
            }
        // Third: a column still unbound whose name truffle would match to
        // an id-less field nobody bound is refused, not left absent.
        val bound = second.filter { it >= 0 }.toSet()
        return IntArray(siblings.size) { s ->
            if (second[s] != -1) {
                second[s]
            } else if (fields.indices.any { i ->
                    fields[i].id == null && i !in bound && trinoEquals(fields[i].name, siblings[s].second)
                }
            ) {
                AMBIGUOUS
            } else {
                -1
            }
        }
    }

    /**
     * Whether truffle's reader takes [a] and [b] for one name: it lowers
     * both with `Locale.ENGLISH` and compares with `equalsIgnoreCase`.
     * Stated with the JDK's own comparison, not the subject's key.
     */
    private fun trinoEquals(
        a: String,
        b: String,
    ): Boolean = a.lowercase(Locale.ENGLISH).equals(b.lowercase(Locale.ENGLISH), ignoreCase = true)

    private const val AMBIGUOUS = -2

    private fun asciiLower(s: String): String =
        String(CharArray(s.length) { i -> if (s[i] in 'A'..'Z') (s[i].code + 32).toChar() else s[i] })

    /**
     * The struct whose members [col]'s next level binds against, with the
     * file path down to it: [field] itself for a STRUCT; the element of a
     * 3-level LIST, or the value of a MAP's key/value group, when that
     * element or value is a catalog STRUCT. Null otherwise, and for any
     * container shape the encoding does not admit. Stated from the
     * parquet LIST/MAP encoding (one repeated group; the element, or the
     * key then the value, by POSITION, an id only verifying), not from the
     * subject, so the name rule is checked inside a list or a map's value
     * and not only along chains of structs.
     */
    private fun <C> structBelow(
        type: ColType,
        children: List<C>,
        childId: (C) -> Long,
        childType: (C) -> ColType,
        field: Type,
        useFieldIds: Boolean,
    ): Triple<C?, GroupType, List<String>>? {
        if (field.isPrimitive) return null
        val group = field.asGroupType()
        if (type == ColType.STRUCT) return Triple(null, group, listOf(field.name))
        if (type != ColType.LIST && type != ColType.MAP) return null
        val layer = group.fields.singleOrNull() ?: return null
        if (layer.isPrimitive || !layer.isRepetition(Type.Repetition.REPEATED)) return null
        val entry = layer.asGroupType()
        val slot = if (type == ColType.LIST) 0 else 1
        if (entry.fieldCount != slot + 1 || children.size != slot + 1) return null
        if (type == ColType.MAP && !entry.getType(0).isRepetition(Type.Repetition.REQUIRED)) return null
        for (i in 0..slot) {
            val id = entry.getType(i).id
            if (useFieldIds && id != null && id.intValue().toLong() != childId(children[i])) return null
        }
        val inner = entry.getType(slot)
        val child = children[slot]
        if (childType(child) != ColType.STRUCT || inner.isPrimitive) return null
        return Triple(child, inner.asGroupType(), listOf(field.name, layer.name, inner.name))
    }

    private fun structBelow(
        col: CatalogColumn,
        field: Type,
        useFieldIds: Boolean,
    ): Pair<List<CatalogColumn>, Pair<GroupType, List<String>>>? =
        structBelow(col.type, col.children, { it.fieldId }, { it.type }, field, useFieldIds)?.let { (c, g, p) ->
            (c?.children ?: col.children) to (g to p)
        }

    private fun structBelow(
        col: Column,
        field: Type,
        useFieldIds: Boolean,
    ): Pair<List<Column>, Pair<GroupType, List<String>>>? =
        structBelow(col.def.type, col.children, { it.fieldId }, { it.def.type }, field, useFieldIds)?.let { (c, g, p) ->
            (c?.children ?: col.children) to (g to p)
        }

    /**
     * Every sibling group of the catalog forest, checked against the
     * file's corresponding group: the subject's binding decision must
     * equal [expectedBindIndex]'s, at every level.
     */

    private fun checkBindingGroundTruth(
        columns: List<CatalogColumn>,
        group: GroupType,
        path: List<String>,
        sink: (Finding) -> Unit,
    ) {
        val useFieldIds = FooterStats.usesFieldIds(group as? MessageType ?: return)

        fun walk(
            cols: List<CatalogColumn>,
            fields: List<Type>,
            where: List<String>,
        ) {
            val names = cols.map { it.fieldId to it.name }
            for (col in cols) {
                val want = expectedBindIndex(fields, col.fieldId, col.name, useFieldIds, names)
                val got = FooterStats.bindIndex(fields, col.fieldId, col.name, useFieldIds, names)
                if (got != want) {
                    sink(
                        Finding(
                            "binding-ground-truth",
                            "column '${col.name}' (field ${col.fieldId}) at " +
                                "${if (where.isEmpty()) "<root>" else where.joinToString(".")} " +
                                "bound index $got, but the rule says $want " +
                                "(${fields.map { "${it.name}#${it.id?.intValue()}" }}) schema=$group",
                        ),
                    )
                    continue
                }
                if (want < 0 || col.children.isEmpty()) continue
                val (kids, below) = structBelow(col, fields[want], useFieldIds) ?: continue
                walk(kids, below.first.fields, where + col.name)
            }
        }
        walk(columns, group.fields, path)
    }

    /**
     * The end-to-end half: for a top-level SCALAR column, the stats row
     * the reader produced must describe the column the rule says it
     * bound to — not merely the one the rewriter also chose.
     *
     * Counts identify the physical column without touching bound
     * encodings: two different leaves almost never share a value/null
     * count under randomly generated data, and when they do the check is
     * simply not discriminating rather than wrong.
     */
    private fun checkReaderReadTheBoundColumn(
        catalog: List<CatalogColumn>,
        schema: MessageType,
        footer: ParquetMetadata,
        aggs: List<FooterStats.ColumnAgg>,
        sink: (Finding) -> Unit,
    ) {
        val useFieldIds = FooterStats.usesFieldIds(schema)
        val byId = aggs.associateBy { it.fieldId }

        // Every catalog LEAF, at any depth — not just the top-level
        // scalars. This is the genuinely method-independent half of the
        // pair: it reads the FOOTER's own per-chunk counts instead of
        // re-running a binding rule, so it cannot be satisfied by a
        // consistent pair of wrong rules. Restricting it to depth 1 threw
        // away most of that value on exactly the shapes this branch is
        // about.
        fun walk(
            cols: List<CatalogColumn>,
            fields: List<Type>,
            path: List<String>,
        ) {
            val names = cols.map { it.fieldId to it.name }
            for (col in cols) {
                val want = expectedBindIndex(fields, col.fieldId, col.name, useFieldIds, names)
                if (want < 0) {
                    // Nothing under an unbound column either: an ambiguous
                    // struct's leaves are as unbound as the struct.
                    val stray = leafIdsUnder(col).filter { byId.containsKey(it) }
                    if (stray.isNotEmpty()) {
                        sink(
                            Finding(
                                "stats-for-unbound-column",
                                "column '${col.name}' (field ${col.fieldId}) binds to nothing" +
                                    "${if (want == AMBIGUOUS) " (ambiguous)" else ""}, yet the reader " +
                                    "produced stats rows for $stray; schema=$schema",
                            ),
                        )
                    }
                    continue
                }
                val field = fields[want]
                val here = path + field.name
                if (!field.isPrimitive) {
                    // Into a struct, a list's struct element or a map's
                    // struct value; the path runs through the repetition
                    // layer the footer's chunk paths carry.
                    structBelow(col, field, useFieldIds)?.let { (kids, below) ->
                        walk(kids, below.first.fields, path + below.second)
                    }
                    continue
                }
                val agg = byId[col.fieldId] ?: continue
                val expectedValues =
                    footer.blocks.sumOf { b ->
                        b.columns.filter { it.path.toArray().contentEquals(here.toTypedArray()) }
                            .sumOf { it.valueCount }
                    }
                if (expectedValues != agg.valueCount) {
                    sink(
                        Finding(
                            "reader-read-the-wrong-column",
                            "column '${col.name}' (field ${col.fieldId}) should bind to " +
                                "'${here.joinToString(".")}#${field.id?.intValue()}' " +
                                "($expectedValues values) but its stats row counts " +
                                "${agg.valueCount}; schema=$schema",
                        ),
                    )
                }
            }
        }
        walk(catalog, schema.fields, emptyList())
    }

    /**
     * Ground truth for the rewriter's refusal: when the rule says some
     * column of the whole live forest binds ambiguously — at the top level
     * or inside a bound struct — a rewrite of the whole forest must refuse
     * the input. Accepting it means the column was null-filled or given a
     * guessed field's values, and the input that held the real ones would
     * then be end-snapshotted.
     *
     * Run only when the rule finds an ambiguity, so the extra rewrite
     * costs nothing on the iterations that have none.
     */
    private fun checkAmbiguityRefusesTheRewrite(
        live: List<Column>,
        catalog: List<CatalogColumn>,
        schema: MessageType,
        src: org.apache.parquet.io.InputFile,
        sink: (Finding) -> Unit,
    ) {
        val useFieldIds = FooterStats.usesFieldIds(schema)

        fun ambiguous(
            cols: List<CatalogColumn>,
            fields: List<Type>,
        ): CatalogColumn? {
            val names = cols.map { it.fieldId to it.name }
            for (col in cols) {
                val i = expectedBindIndex(fields, col.fieldId, col.name, useFieldIds, names)
                if (i == AMBIGUOUS) return col
                if (i < 0) continue
                val (kids, below) = structBelow(col, fields[i], useFieldIds) ?: continue
                ambiguous(kids, below.first.fields)?.let { return it }
            }
            return null
        }
        val culprit = ambiguous(catalog, schema.fields) ?: return
        val accepted =
            try {
                ParquetRewriter.rewrite(
                    listOf(ParquetRewriter.Input(src, SRC_LABEL, 0L, null, false)),
                    live,
                    emptyList(),
                    MemoryOutputFile(),
                    ParquetRewriter.DEFAULT_MAX_NODES_PER_ROW,
                    FUZZ_CODEC,
                )
                true
            } catch (_: UnconvertibleSchemaException) {
                false
            } catch (_: InvalidDataException) {
                false
            } catch (t: Throwable) {
                sink(Finding("rewriter-raw-throw", "whole-forest rewrite schema=$schema", t))
                return
            }
        if (accepted) {
            sink(
                Finding(
                    "ambiguous-binding-rewritten",
                    "column '${culprit.name}' (field ${culprit.fieldId}) binds ambiguously by name, yet " +
                        "the rewriter accepted the input instead of refusing it; schema=$schema",
                ),
            )
        }
    }

    /**
     * Ground truth for an accepted rewrite of [col]: every catalog leaf
     * the rule binds through structs, list elements and map values — by
     * id, exact name or fold — holds as many non-null values in the output as the FOOTER
     * says the field it binds to holds in the input.
     *
     * The counts come from the input's own chunk statistics at the path
     * the rule picked, not from the reader, so a wrong shared rule cannot
     * satisfy it; this is what saw compaction write a fold-bound column
     * as nulls. The siblings are [col] alone, as in the rewrite under
     * test.
     */
    private fun checkRewriteKeptTheBoundValues(
        col: Column,
        schema: MessageType,
        outLeaves: List<NestedFuzz.LeafStat>,
        inLeaves: List<NestedFuzz.LeafStat>,
        sink: (Finding) -> Unit,
    ) {
        val useFieldIds = FooterStats.usesFieldIds(schema)
        val wanted = HashMap<Long, List<String>>()

        fun walk(
            cols: List<Column>,
            fields: List<Type>,
            path: List<String>,
        ) {
            val names = cols.map { it.fieldId to it.def.name }
            for (c in cols) {
                val i = expectedBindIndex(fields, c.fieldId, c.def.name, useFieldIds, names)
                if (i < 0) continue
                val field = fields[i]
                if (!c.def.type.isNested && field.isPrimitive) {
                    wanted[c.fieldId] = path + field.name
                } else {
                    structBelow(c, field, useFieldIds)?.let { (kids, below) ->
                        walk(kids, below.first.fields, path + below.second)
                    }
                }
            }
        }
        walk(listOf(col), schema.fields, emptyList())
        if (wanted.isEmpty()) return
        val inByPath = inLeaves.associateBy { it.path }
        val outById = outLeaves.filter { it.fieldId != null }.associateBy { it.fieldId!!.toLong() }
        for ((fieldId, path) in wanted) {
            val input = inByPath[path] ?: continue
            val inNulls = input.nullCount ?: continue
            val output = outById[fieldId]
            val outNonNull = if (output == null) 0L else output.valueCount - (output.nullCount ?: continue)
            val inNonNull = input.valueCount - inNulls
            if (inNonNull != outNonNull) {
                sink(
                    Finding(
                        "rewrite-lost-bound-values",
                        "field $fieldId binds to '${path.joinToString(".")}' with $inNonNull non-null values, " +
                            "but the rewrite wrote $outNonNull; live=$col schema=$schema",
                    ),
                )
            }
        }
    }

    /** The parquet time/timestamp unit a catalog type's own files carry. */
    private fun nativeUnit(type: ColType): LogicalTypeAnnotation.TimeUnit? =
        when (type) {
            // Parquet has no seconds unit, so timestamp_s files are millis.
            ColType.TIMESTAMP_S, ColType.TIMESTAMP_MS -> LogicalTypeAnnotation.TimeUnit.MILLIS
            ColType.TIMESTAMP, ColType.TIMESTAMPTZ, ColType.TIME -> LogicalTypeAnnotation.TimeUnit.MICROS
            ColType.TIMESTAMP_NS -> LogicalTypeAnnotation.TimeUnit.NANOS
            else -> null
        }

    /**
     * Whether the rewriter's refusal of [col] is one of the DOCUMENTED
     * deferrals (AGENTS.md, docs/iceberg-federation.md §2.8) rather than a
     * disagreement with the reader.
     *
     * The two surfaces really do differ on these, and on purpose. A
     * bound is eight bytes of metadata, so the reader converts a millis
     * or nanos footer bound into the micros an Iceberg `timestamp` bound
     * is defined to be, and encodes a decimal bound from whatever
     * precision the file declares — both exact, and the only way a bound
     * can be correct at all. A REWRITE would have to convert every value
     * of every row, which is a data rewrite the compactor deliberately
     * does not do.
     *
     * PAIRED STRUCTURALLY, catalog node against the file leaf it
     * actually binds to. An earlier version collected the units the
     * catalog subtree wanted into a SET and asked whether each file leaf
     * was in it — which called a map with a `timestamp_s` key and a
     * `timestamp_ns` value satisfied by a file whose KEY was nanos,
     * because nanos was in the set. One hit in 1.1M executions, and the
     * set was the reason.
     */
    fun documentedDeferral(
        col: Column,
        schema: MessageType,
    ): Boolean {
        val useFieldIds = FooterStats.usesFieldIds(schema)
        // The rewrite this gates is of [col] alone, so it is its own only sibling.
        val index = FooterStats.bindIndex(schema.fields, col.fieldId, col.def.name, useFieldIds)
        if (index < 0) return false
        return deferred(col, schema.fields[index], useFieldIds)
    }

    /** [col] against the file field it bound to, recursively. */
    private fun deferred(
        col: Column,
        field: Type,
        useFieldIds: Boolean,
    ): Boolean {
        if (field.isPrimitive) {
            val p = field.asPrimitiveType()
            val unit =
                when (val a = p.logicalTypeAnnotation) {
                    is LogicalTypeAnnotation.TimestampLogicalTypeAnnotation -> a.unit
                    is LogicalTypeAnnotation.TimeLogicalTypeAnnotation -> a.unit
                    else -> null
                }
            val want = nativeUnit(col.def.type)
            if (unit != null && want != null && unit != want) return true
            val decimal = p.logicalTypeAnnotation as? LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
            if (decimal != null && col.def.type == ColType.DECIMAL) {
                val scale = (col.def.typeParams?.get("scale") as? Number)?.toInt() ?: 0
                val precision = (col.def.typeParams?.get("precision") as? Number)?.toInt() ?: 38
                if (decimal.scale != scale || decimal.precision > precision) return true
            }
            return false
        }
        val group = field.asGroupType()
        return when (col.def.type) {
            // Struct children bind by the ordinary rule, one level down.
            ColType.STRUCT -> {
                val names = col.children.map { it.fieldId to it.def.name }
                col.children.any { child ->
                    val i = FooterStats.bindIndex(group.fields, child.fieldId, child.def.name, useFieldIds, names)
                    i >= 0 && deferred(child, group.fields[i], useFieldIds)
                }
            }
            // List and map children bind POSITIONALLY, through
            // parquet's synthetic repetition layer — which is what the
            // rewriter's planSynthetic does, and what a name/id lookup
            // here would get wrong.
            ColType.LIST, ColType.MAP -> {
                val entry =
                    group.fields.singleOrNull()?.takeIf { !it.isPrimitive }?.asGroupType()
                        ?: return false
                col.children.withIndex().any { (i, child) ->
                    i < entry.fieldCount && deferred(child, entry.getType(i), useFieldIds)
                }
            }
            else -> false
        }
    }

    /**
     * Sibling names repeated at any level of [group] — the shape the
     * rewriter refuses (parquet addresses a group's fields by name, so
     * a duplicate makes every write-side lookup a guess) and the reader
     * tolerates (it binds by id).
     */
    private fun duplicateSiblingNames(group: GroupType): Set<String> {
        val out = HashSet<String>()

        fun walk(g: GroupType) {
            out += g.fields.groupingBy { it.name }.eachCount().filterValues { it > 1 }.keys
            for (f in g.fields) if (!f.isPrimitive) walk(f.asGroupType())
        }
        walk(group)
        return out
    }

    private fun maybeSort(
        e: Entropy,
        col: Column,
    ): List<SortFieldDef> {
        if (e.int(0, 9) >= 3) return emptyList()
        // Only sortable sources: a top-level scalar or a scalar struct leaf.
        val candidates = ArrayList<Long>()

        fun walk(
            c: Column,
            underRepeated: Boolean,
        ) {
            if (!c.def.type.isNested) {
                if (!underRepeated) candidates.add(c.fieldId)
                return
            }
            val rep = c.def.type == ColType.LIST || c.def.type == ColType.MAP
            for (k in c.children) walk(k, underRepeated || rep)
        }
        walk(col, false)
        if (candidates.isEmpty()) return emptyList()
        return listOf(
            SortFieldDef(
                candidates[e.int(0, candidates.size - 1)],
                if (e.bool()) SortDirection.ASC else SortDirection.DESC,
                if (e.bool()) NullOrder.NULLS_FIRST else NullOrder.NULLS_LAST,
            ),
        )
    }

    private fun checkBounds(
        agg: FooterStats.ColumnAgg,
        catalog: List<CatalogColumn>,
        sink: (Finding) -> Unit,
        schema: Any,
    ) {
        val lo = agg.lowerBound
        val hi = agg.upperBound
        if (lo == null && hi == null) return
        if (lo == null || hi == null) {
            sink(Finding("half-bound", "field ${agg.fieldId} lo=${lo?.size} hi=${hi?.size}"))
            return
        }
        val col = catalogOf(catalog, agg.fieldId) ?: return
        // string/json/uuid/binary bounds ARE their bytes; a pruner compares
        // them unsigned-lexicographically, so that is what the invariant
        // has to be checked on. (Decoding a string bound through a JVM
        // String is lossy for non-UTF-8 bytes and would invert spuriously.)
        if (col.type == ColType.STRING || col.type == ColType.JSON ||
            col.type == ColType.UUID_T || col.type == ColType.BINARY
        ) {
            if (java.util.Arrays.compareUnsigned(lo, hi) > 0) {
                sink(
                    Finding(
                        "bound-inverted",
                        "field ${agg.fieldId} type=${col.type.wire} lo=${lo.toHex()} > hi=${hi.toHex()} schema=$schema",
                    ),
                )
            }
            // A non-UTF-8 string bound is LEGAL — the encoding is bytes,
            // and a mislabelled file produces one. What must hold is that
            // it survives the codec: compaction's bounds merge is
            // decode -> compare -> encode, so a lossy decode rewrites a
            // file's bound during a rewrite. Check the property, not the
            // proxy: this oracle used to flag every non-UTF-8 bound on
            // the premise that decode mangled it, which it did until
            // decode started returning the raw bytes for exactly these.
            if (col.type == ColType.STRING || col.type == ColType.JSON) {
                for (bound in listOf(lo, hi)) {
                    val through =
                        IcebergSingleValue.encode(col.type, IcebergSingleValue.decode(col.type, bound))
                    if (!through.contentEquals(bound)) {
                        sink(
                            Finding(
                                "string-bound-not-round-trippable",
                                "field ${agg.fieldId} type=${col.type.wire} in=${bound.toHex()} " +
                                    "out=${through.toHex()}; the codec changed a bound's bytes",
                            ),
                        )
                    }
                }
            }
            if (col.type == ColType.UUID_T && (lo.size != 16 || hi.size != 16)) {
                sink(Finding("bound-width", "uuid field ${agg.fieldId} lo=${lo.size}B hi=${hi.size}B"))
            }
            return
        }
        val decoded =
            try {
                IcebergSingleValue.decode(col.type, lo) to IcebergSingleValue.decode(col.type, hi)
            } catch (t: Throwable) {
                sink(
                    Finding(
                        "bound-not-decodable",
                        "field ${agg.fieldId} type=${col.type.wire} lo=${lo.toHex()} hi=${hi.toHex()} schema=$schema",
                        t,
                    ),
                )
                return
            }
        val c =
            try {
                IcebergSingleValue.compareValues(col.type, decoded.first, decoded.second)
            } catch (t: Throwable) {
                sink(Finding("bound-not-comparable", "field ${agg.fieldId} type=${col.type.wire}", t))
                return
            }
        val nan =
            (decoded.first as? Double)?.isNaN() == true || (decoded.second as? Double)?.isNaN() == true ||
                (decoded.first as? Float)?.isNaN() == true || (decoded.second as? Float)?.isNaN() == true
        if (c > 0 && !nan) {
            sink(
                Finding(
                    "bound-inverted",
                    "field ${agg.fieldId} type=${col.type.wire} lower=${decoded.first} > upper=${decoded.second} " +
                        "(lo=${lo.toHex()} hi=${hi.toHex()}) schema=$schema",
                ),
            )
        }
        if (agg.valueCount < 0 || agg.nullCount < 0 || agg.nullCount > agg.valueCount) {
            sink(
                Finding(
                    "count-invariant",
                    "field ${agg.fieldId} valueCount=${agg.valueCount} nullCount=${agg.nullCount}",
                ),
            )
        }
    }

    private fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it) }

    private fun isUtf8(b: ByteArray): Boolean =
        try {
            java.nio.charset.StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                .decode(java.nio.ByteBuffer.wrap(b))
            true
        } catch (_: java.nio.charset.CharacterCodingException) {
            false
        }

    fun catalogOf(
        cols: List<CatalogColumn>,
        fieldId: Long,
    ): CatalogColumn? {
        for (c in cols) {
            if (c.fieldId == fieldId) return c
            catalogOf(c.children, fieldId)?.let { return it }
        }
        return null
    }

    private fun leafIdsUnder(col: CatalogColumn): Set<Long> = leafIds(listOf(col))

    private fun leafIds(cols: List<CatalogColumn>): Set<Long> =
        buildSet {
            fun walk(c: CatalogColumn) {
                if (c.children.isEmpty() && !c.type.isNested) add(c.fieldId) else c.children.forEach { walk(it) }
            }
            cols.forEach { walk(it) }
        }

    private fun allNodeIds(cols: List<CatalogColumn>): Set<Long> =
        buildSet {
            fun walk(c: CatalogColumn) {
                add(c.fieldId)
                c.children.forEach { walk(it) }
            }
            cols.forEach { walk(it) }
        }

    /**
     * Labels for the two in-memory files, for the messages the oracles
     * build. They used to be filesystem paths, which told a reader
     * nothing a finding's schema dump does not already say.
     */
    private const val SRC_LABEL = "memory://in.parquet"
    private const val OUT_LABEL = "memory://out.parquet"
}
