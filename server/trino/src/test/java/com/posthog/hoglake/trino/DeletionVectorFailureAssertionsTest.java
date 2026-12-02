package com.posthog.hoglake.trino;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.SQLException;

import static com.posthog.hoglake.trino.DeletionVectorFailureAssertions.assertCardinalityMismatch;
import static com.posthog.hoglake.trino.DeletionVectorFailureAssertions.assertWrongDataFile;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeletionVectorFailureAssertionsTest
{
    private static final String BUCKET = "test-bucket";
    private static final String PREAMBLE = "Query failed (#20260101_000000_00000_test3): ";
    private static final int INVALID = 0x0512_0006;
    private static final String COUNTS = "Invalid vector part-0.dv: declared 4; decoded 3.";
    private static final String PAIRING = "Invalid vector part-0.dv: references never-registered.parquet instead of part-0.parquet.";

    @Test
    void acceptsRedactedEvidence()
    {
        assertCounts(invalid(COUNTS));
        assertCounts(invalid("part-0.dv: declared 4/25; decoded 3/25"));
        assertPairing(invalid(PAIRING));
    }

    @Test
    void rejectsWrongVendorCodeWithOtherwiseValidEvidence()
    {
        assertThatThrownBy(() -> assertCounts(new SQLException(PREAMBLE + COUNTS, null, INVALID - 1)))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("JDBC vendor code");
        assertThatThrownBy(() -> assertPairing(new SQLException(PREAMBLE + PAIRING, null, INVALID - 1)))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("JDBC vendor code");
    }

    @Test
    void rejectsMissingJdbcPreamble()
    {
        assertThatThrownBy(() -> assertCounts(new SQLException(COUNTS, null, INVALID)))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("JDBC preamble");
    }

    @Test
    void ignoresDigitsInTheJdbcPreamble()
    {
        assertThatThrownBy(() -> assertCounts(new SQLException(
                "Query failed (#3): part-0.dv: declared 4", null, INVALID)))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("3 standing alone");
    }

    @Test
    void rejectsEqualCountsEvenWhenTheMessageContainsThatCount()
    {
        assertThatThrownBy(() -> assertCardinalityMismatch(invalid("part-0.dv: declared 4"),
                BUCKET, "counts/part-0.dv", 4, 4))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("decoded count differs from declared count");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "part-0.dv: declared 4",
            "part-0.dv: decoded 3",
            "part-0.dv: declared 4; version-3",
            "part-0.dv: declared 4; decoded 30",
            "part-0.dv: declared 4; decoded 3.5",
            "part-0.dv: declared 4; decoded 3rd",
            "part-0.dv: declared 4; file part-3.parquet",
            "other-part-0.dv: declared 4; decoded 3",
            "part-0.dv.bak: declared 4; decoded 3",
            "part-0.dv: declared 4; decoded 3; s3://",
            "part-0.dv: declared 4; decoded 3; test-bucket",
            "part-0.dv: declared 4; decoded 3; counts/",
    })
    void rejectsMissingOrUnredactedCardinalityEvidence(String body)
    {
        assertThatThrownBy(() -> assertCounts(invalid(body))).isInstanceOf(AssertionError.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "Cannot read part-0.dv paired with part-0.parquet",
            "Cannot open never-registered.parquet while reading part-0.dv",
            "never-registered.parquet instead of part-0.parquet",
            "part-0.dv: references fake-never-registered.parquet instead of part-0.parquet",
            PAIRING + " s3://",
            PAIRING + " test-bucket",
            PAIRING + " pairing/",
            PAIRING + " nonexistent/",
    })
    void rejectsMissingOrUnredactedPairingEvidence(String body)
    {
        assertThatThrownBy(() -> assertPairing(invalid(body))).isInstanceOf(AssertionError.class);
    }

    private static SQLException invalid(String body)
    {
        return new SQLException(PREAMBLE + body, null, INVALID);
    }

    private static void assertCounts(SQLException failure)
    {
        assertCardinalityMismatch(failure, BUCKET, "counts/part-0.dv", 4, 3);
    }

    private static void assertPairing(SQLException failure)
    {
        assertWrongDataFile(failure, BUCKET, "pairing/part-0.dv", "pairing/part-0.parquet", "nonexistent/never-registered.parquet");
    }
}
