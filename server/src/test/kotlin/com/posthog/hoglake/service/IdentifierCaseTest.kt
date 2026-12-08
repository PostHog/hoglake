package com.posthog.hoglake.service

import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException
import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.wireObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.UUID

/**
 * Letter case outside the name model, where a pure function decides: the
 * catalog-name pattern, vocabulary words, JSON field names and UUID keys.
 * Namespace, table, view and column names are folded and resolved as
 * docs/identifier-case.md describes, and pinned by that change's tests
 * (IdentifierCaseVectorsTest, CollidingNamesTest and the name-case
 * integration tests). Store-level catalog and consumer-id case is
 * HogliteUnfoldedNameParityIntegrationTest's.
 */
class IdentifierCaseTest {
    @Test
    fun `catalog names are lowercase only`() {
        val catalog = Regex(Identifiers.CATALOG_NAME_PATTERN)
        assertThat(catalog.matches("lake-1")).isTrue()
        for (name in listOf("Lake", "LAKE", "lAke", "lake-A")) {
            assertThat(catalog.matches(name)).describedAs(name).isFalse()
        }
    }

    @Test
    fun `vocabulary words are case-insensitive on input and lowercase on output`() {
        // ColType's input case is ScalarTypeParityTest's.
        assertThat(ColType.fromWire("Uuid").wire).isEqualTo("uuid")
        assertThat(Transform.fromWire("Bucket")).isEqualTo(Transform.BUCKET)
        assertThat(SortDirection.fromWire("DESC").wire).isEqualTo("desc")
        assertThat(NullOrder.fromWire("Nulls_First")).isEqualTo(NullOrder.NULLS_FIRST)
    }

    private data class Probe(val someName: String? = null)

    @Test
    fun `JSON field names are exact snake_case`() {
        assertThat(wireObjectMapper().readValue<Probe>("""{"some_name":"x"}""").someName).isEqualTo("x")
        for (field in listOf("Some_Name", "SOME_NAME", "someName")) {
            assertThatThrownBy { wireObjectMapper().readValue<Probe>("""{"$field":"x"}""") }
                .describedAs(field)
                .isInstanceOf(UnrecognizedPropertyException::class.java)
        }
    }

    @Test
    fun `an idempotency key is a UUID, so its hex case does not matter`() {
        val lower = "0f0e0d0c-0b0a-4908-8706-a5a4a3a2a1a0"
        assertThat(wireObjectMapper().readValue<UUID>("\"${lower.uppercase()}\""))
            .isEqualTo(UUID.fromString(lower))
        assertThat(UUID.fromString(lower.uppercase()).toString()).isEqualTo(lower)
    }
}
