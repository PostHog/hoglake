package com.posthog.hoglake.compaction

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.util.HexFormat

/**
 * Cross-implementation binary conformance between [PuffinDeletionVector]
 * (JVM RoaringBitmap) and `pyhoglake.puffin` (pure-Python portable 64-bit
 * Roaring + Puffin v1 codec) over the shared vector file
 * `pyhoglake/tests/vectors/puffin_dv_vectors.json`.
 */
class PuffinDeletionVectorVectorsTest {
    private val root: JsonNode = ObjectMapper().readTree(Files.readString(PuffinDvVectorFile.resolve()))
    private val hex: HexFormat = HexFormat.of()

    @Test
    fun `the vector count is pinned`() {
        val count = root["valid_cases"].size() + root["invalid_cases"].size()
        assertThat(count)
            .describedAs("vector count (see PuffinDvVectorFile.EXPECTED_COUNT)")
            .isEqualTo(PuffinDvVectorFile.EXPECTED_COUNT)
    }

    @Test
    fun `every valid python-written puffin decodes identically in PuffinDeletionVector`() {
        for (case in root["valid_cases"]) {
            val id = case["id"].asText()
            val raw = hex.parseHex(case["puffin_hex"].asText())
            val expectedCard = case["cardinality"].asLong()

            val dv = PuffinDeletionVector.read(raw)
            assertThat(dv.cardinality)
                .describedAs("case=$id cardinality")
                .isEqualTo(expectedCard)

            for (pNode in case["positions"]) {
                val p = pNode.asLong()
                assertThat(dv.contains(p))
                    .describedAs("case=$id must contain position $p")
                    .isTrue()
            }
            for (rNode in case["ranges"]) {
                val start = rNode["start"].asLong()
                val stop = rNode["stop"].asLong()
                val step = rNode["step"].asLong()
                var p = start
                while (p < stop) {
                    assertThat(dv.contains(p))
                        .describedAs("case=$id must contain ranged position $p")
                        .isTrue()
                    p += step
                }
            }
            for (aNode in case["absent_samples"]) {
                val p = aNode.asLong()
                assertThat(dv.contains(p))
                    .describedAs("case=$id must NOT contain position $p")
                    .isFalse()
            }
        }
    }

    @Test
    fun `non-run python blobs match Java RoaringBitmap blobs byte-for-byte`() {
        val nonRunIds =
            setOf(
                "empty",
                "small_array",
                "high_buckets",
                "uint32_high_bit_and_max_int64",
                "array_boundary_4096",
                "bitmap_boundary_4097",
                "bitmap_no_run_opt",
            )
        val matched = mutableSetOf<String>()
        for (case in root["valid_cases"]) {
            val id = case["id"].asText()
            if (id !in nonRunIds) continue
            matched += id

            val positions = mutableListOf<Long>()
            for (pNode in case["positions"]) positions += pNode.asLong()
            for (rNode in case["ranges"]) {
                val start = rNode["start"].asLong()
                val stop = rNode["stop"].asLong()
                val step = rNode["step"].asLong()
                var p = start
                while (p < stop) {
                    positions += p
                    p += step
                }
            }

            val pyPuffin = hex.parseHex(case["puffin_hex"].asText())
            val javaPuffin = PuffinTestFiles.deletionVector(positions)
            assertThat(extractBlob(pyPuffin))
                .describedAs("case=$id raw deletion-vector-v1 blob must match Java RoaringBitmap byte-for-byte")
                .isEqualTo(extractBlob(javaPuffin))
        }
        assertThat(matched).isEqualTo(nonRunIds)
    }

    @Test
    fun `every invalid vector is refused loudly`() {
        for (case in root["invalid_cases"]) {
            val id = case["id"].asText()
            val raw = hex.parseHex(case["puffin_hex"].asText())
            assertThatThrownBy { PuffinDeletionVector.read(raw) }
                .describedAs("case=$id must be refused")
                .isInstanceOfAny(
                    IllegalArgumentException::class.java,
                    IllegalStateException::class.java,
                    IOException::class.java,
                )
        }
    }

    private fun extractBlob(puffin: ByteArray): ByteArray {
        val payloadSize = ByteBuffer.wrap(puffin, puffin.size - 12, 4).order(ByteOrder.LITTLE_ENDIAN).int
        val blobEnd = puffin.size - 12 - payloadSize - 4
        return puffin.copyOfRange(4, blobEnd)
    }
}

internal object PuffinDvVectorFile {
    /**
     * Pinned exactly so a vector lost to a bad merge fails instead of shrinking
     * coverage silently. Keep in step with EXPECTED_VECTOR_COUNT in
     * pyhoglake/tests/test_puffin.py.
     */
    const val EXPECTED_COUNT = 31

    private const val REPO_RELATIVE = "pyhoglake/tests/vectors/puffin_dv_vectors.json"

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
            "puffin DV vector file not found, so the binary conformance gate cannot run. Tried:\n" +
                tried.joinToString("\n") { "  $it" },
        )
    }
}
