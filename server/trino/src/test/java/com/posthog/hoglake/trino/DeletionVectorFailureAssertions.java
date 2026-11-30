package com.posthog.hoglake.trino;

import java.sql.SQLException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

final class DeletionVectorFailureAssertions
{
    // Truffle's HOGLAKE_DELETION_VECTOR_INVALID. JDBC exposes it as the vendor code.
    private static final int INVALID_DELETION_VECTOR = 0x0512_0006;
    private static final Pattern JDBC_PREAMBLE = Pattern.compile("^Query failed \\(#[^)]*\\): ");
    private static final String PATH_TOKEN = "[0-9A-Za-z._/-]";

    private DeletionVectorFailureAssertions() {}

    static void assertCardinalityMismatch(SQLException failure, String bucket, String vectorKey, long declared, long decoded)
    {
        String body = failureBody(failure, bucket, vectorKey);
        // The catalog already knows the declared count. The distinct decoded count proves the connector read the bitmap.
        assertThat(decoded).as("decoded count differs from declared count").isNotEqualTo(declared);
        assertStandaloneNumber(body, declared);
        assertStandaloneNumber(body, decoded);
    }

    static void assertWrongDataFile(SQLException failure, String bucket, String vectorKey, String pairedKey, String referencedKey)
    {
        // Only the blob contains the referenced key. Require its basename as well as the paired file's basename.
        failureBody(failure, bucket, vectorKey, pairedKey, referencedKey);
    }

    private static String failureBody(SQLException failure, String bucket, String... keys)
    {
        assertThat(failure.getErrorCode()).as("HOGLAKE_DELETION_VECTOR_INVALID JDBC vendor code").isEqualTo(INVALID_DELETION_VECTOR);

        String raw = String.valueOf(failure.getMessage());
        Matcher preamble = JDBC_PREAMBLE.matcher(raw);
        // The query ID is not evidence about the vector.
        assertThat(preamble.find()).as("JDBC preamble in: %s", raw).isTrue();
        String body = raw.substring(preamble.end());
        assertThat(body).doesNotContain("://", bucket);
        for (String key : keys) {
            int basenameOffset = key.lastIndexOf('/') + 1;
            if (basenameOffset > 0) {
                assertThat(body).doesNotContain(key.substring(0, basenameOffset));
            }
            String basename = key.substring(basenameOffset);
            assertThat(body).as("basename %s in: %s", basename, body)
                    .containsPattern("(?<!" + PATH_TOKEN + ")" + Pattern.quote(basename)
                            + "(?![0-9A-Za-z_/-]|\\." + PATH_TOKEN + ")");
        }
        return body;
    }

    private static void assertStandaloneNumber(String body, long value)
    {
        // Reject digits inside paths, words or decimals. Accept a trailing full stop or slash.
        assertThat(body).as("%d standing alone in: %s", value, body)
                .containsPattern("(?<!" + PATH_TOKEN + ")" + value + "(?![0-9A-Za-z])(?!\\.[0-9])");
    }
}
