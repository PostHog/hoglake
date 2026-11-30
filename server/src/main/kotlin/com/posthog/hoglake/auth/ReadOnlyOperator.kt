package com.posthog.hoglake.auth

import com.fasterxml.jackson.databind.JsonNode
import com.posthog.hoglake.model.HoglakeException

/** A distinct token kind. A verifier that does not know this kind must not read it as an operator. */
internal object ReadOnlyOperator {
    const val KIND = "operator_read_only"
    const val REQUEST_HEADER = "X-Hoglake-Auth-Profile"
    const val MAX_TOKEN_LENGTH = 8_192

    private val claims = setOf("iss", "aud", "sub", "jti", "ten", "cli", "iat", "exp", "nbf")

    fun refusal(detail: String) = HoglakeException.InsufficientScope(detail)

    fun validate(payload: JsonNode) {
        if (payload.properties().any { it.key !in claims }) {
            throw JwtViolation(JwtViolation.MALFORMED, "a read-only operator token carries an unsupported claim")
        }
        if (!payload["aud"].isTextual) {
            throw JwtViolation(JwtViolation.MALFORMED, "a read-only operator token requires one audience as a string")
        }
    }
}
