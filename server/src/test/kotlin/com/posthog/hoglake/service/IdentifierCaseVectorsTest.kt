package com.posthog.hoglake.service

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.posthog.hoglake.model.HoglakeException
import io.kotest.property.Arb
import io.kotest.property.arbitrary.stringPattern
import io.kotest.property.checkAll
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import java.util.Locale

/**
 * The shared identifier-case vectors
 * (`pyhoglake/tests/vectors/identifier_case_vectors.json`) against
 * [Identifiers.fold], [Identifiers.foldEquals] and [NameResolution].
 * pyhoglake holds `pyhoglake.identifiers` to the same file and pins the
 * same count (`test_identifier_case_vectors.py`), so the server and a
 * client cannot come to fold one name two ways.
 */
class IdentifierCaseVectorsTest {
    private val root: JsonNode = ObjectMapper().readTree(Files.readString(IdentifierCaseVectorFile.resolve()))

    @Test
    fun `the vector count is pinned`() {
        assertThat(root["format"].asText()).isEqualTo("hoglake-identifier-case-vectors")
        assertThat(root["version"].asInt()).isEqualTo(1)
        assertThat(IdentifierCaseVectorFile.count(root))
            .describedAs("vector count (see IdentifierCaseVectorFile.EXPECTED_COUNT)")
            .isEqualTo(IdentifierCaseVectorFile.EXPECTED_COUNT)
    }

    @Test
    fun `every fold case folds to its expected name`() {
        val failures =
            root["fold_cases"].withIndex().mapNotNull { (i, v) ->
                val name = v["name"].asText()
                val folded = Identifiers.fold(name)
                if (folded == v["folded"].asText()) null else "fold_cases[$i]: '$name' folded to '$folded'"
            }
        assertThat(failures).isEmpty()
    }

    @Test
    fun `every pair case gets its verdict in both orders`() {
        val failures = mutableListOf<String>()
        for ((i, v) in root["pair_cases"].withIndex()) {
            val a = v["a"].asText()
            val b = v["b"].asText()
            val expected = v["fold_equal"].asBoolean()
            val at = "pair_cases[$i] ('$a', '$b')"
            if (Identifiers.foldEquals(a, b) != expected) failures += "$at: foldEquals is not $expected"
            if (Identifiers.foldEquals(b, a) != expected) failures += "$at: foldEquals, reversed, is not $expected"
            if ((Identifiers.fold(a) == Identifiers.fold(b)) != expected) failures += "$at: the folds disagree"
        }
        assertThat(failures).isEmpty()
    }

    @Test
    fun `every resolution case gets its outcome`() {
        val failures = mutableListOf<String>()
        for ((i, v) in root["resolution_cases"].withIndex()) {
            val requested = v["requested"].asText()
            val visible = v["visible"].map { it.asText() }
            val outcome =
                try {
                    NameResolution.among("table", requested, visible) { it }?.let { "found:$it" } ?: "not_found"
                } catch (e: HoglakeException.AmbiguousName) {
                    "ambiguous"
                }
            val found = v["outcome"].asText() == "found"
            val expected = if (found) "found:${v["resolves"].asText()}" else v["outcome"].asText()
            if (outcome != expected) {
                failures += "resolution_cases[$i]: '$requested' among $visible was $outcome, expected $expected"
            }
        }
        assertThat(failures).isEmpty()
    }

    /**
     * The claim the design rests on: on every name the identifier pattern
     * admits, the ASCII fold is what Java's `toLowerCase(ENGLISH)` gives,
     * which is how Trino lowercases the names it sends. Off the pattern
     * the two differ, and the vectors above hold that half.
     */
    @Test
    fun `on a valid identifier the fold is Java's English lowercase`() {
        runBlocking {
            checkAll(2_000, Arb.stringPattern("[A-Za-z_][A-Za-z0-9_-]{0,127}")) { name ->
                assertThat(Regex(Identifiers.PATTERN).matches(name)).isTrue()
                assertThat(Identifiers.fold(name)).isEqualTo(name.lowercase(Locale.ENGLISH))
                assertThat(Identifiers.foldEquals(name, name.uppercase(Locale.ENGLISH))).isTrue()
                assertThat(Identifiers.fold(Identifiers.fold(name))).isEqualTo(Identifiers.fold(name))
            }
        }
    }

    @Test
    fun `a name with nothing to fold comes back as the same instance`() {
        val name = "already_lower-9"
        assertThat(Identifiers.fold(name)).isSameAs(name)
    }

    @Test
    fun `the fold is not Kotlin's lowercase`() {
        // The Kelvin sign and the long s are the two letters Kotlin's
        // lowercase() maps INTO ASCII: a lookup folded that way would
        // resolve a request for either to an ASCII name.
        assertThat("\u212A".lowercase()).isEqualTo("k")
        assertThat(Identifiers.fold("\u212A")).isEqualTo("\u212A")
        assertThat(Identifiers.foldEquals("\u212A", "k")).isFalse()
        assertThat(Identifiers.foldEquals("\u017F", "s")).isFalse()
    }
}

/**
 * Locates the shared identifier-case vector file as the other vector tests
 * locate theirs: relative to `server/` first, then walking up from
 * user.dir, and a missing file FAILS, naming every path tried.
 */
internal object IdentifierCaseVectorFile {
    /**
     * Pinned exactly, so a vector lost to a bad merge fails instead of
     * shrinking coverage in silence. Update DELIBERATELY, together with
     * EXPECTED_VECTOR_COUNT in pyhoglake/tests/test_identifier_case_vectors.py.
     */
    const val EXPECTED_COUNT = 87

    private const val REPO_RELATIVE = "pyhoglake/tests/vectors/identifier_case_vectors.json"

    /** Every case in the file, whichever section holds it. */
    fun count(root: JsonNode): Int =
        root["fold_cases"].size() + root["pair_cases"].size() + root["resolution_cases"].size()

    fun resolve(): Path {
        val fromCwd = Path.of("..").resolve(REPO_RELATIVE).normalize()
        if (Files.exists(fromCwd)) return fromCwd
        val tried = mutableListOf("cwd-relative: ${fromCwd.toAbsolutePath()}")
        var dir: Path? = Path.of(System.getProperty("user.dir")).toAbsolutePath()
        while (dir != null) {
            val candidate = dir.resolve(REPO_RELATIVE)
            if (Files.exists(candidate)) return candidate
            tried += "walk-up: $candidate"
            dir = dir.parent
        }
        throw AssertionError(
            "identifier-case vector file not found, so the fold parity gate cannot run. Tried:\n" +
                tried.joinToString("\n") { "  $it" },
        )
    }
}
