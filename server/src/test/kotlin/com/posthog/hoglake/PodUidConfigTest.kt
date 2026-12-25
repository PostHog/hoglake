package com.posthog.hoglake

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

/** `HOGLAKE_POD_UID` is half of a log join key, so a value that is the same on every pod must not boot. */
class PodUidConfigTest {
    @Test
    fun `a Kubernetes uid or no value at all boots`() {
        for (uid in listOf(null, "3b0f6a51-9d0e-4a52-8f4e-0d3c1f1f2a77", "0123456789abcdef0123456789abcdef")) {
            assertThat(Config(podUid = uid).podUid).isEqualTo(uid)
        }
    }

    @Test
    fun `a reference the deployment never expanded is refused, naming the variable`() {
        for (uid in listOf("\$(POD_UID)", "\${POD_UID}", "a b", "", "x".repeat(129))) {
            assertThatThrownBy { Config(podUid = uid) }
                .describedAs(uid)
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining("HOGLAKE_POD_UID")
        }
    }
}
