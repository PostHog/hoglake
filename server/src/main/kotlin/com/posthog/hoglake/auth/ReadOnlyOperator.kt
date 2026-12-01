package com.posthog.hoglake.auth

import com.fasterxml.jackson.databind.JsonNode
import com.posthog.hoglake.model.HoglakeException

/** A distinct token kind. A verifier that does not know this kind must not read it as an operator. */
internal object ReadOnlyOperator {
    const val KIND = "operator_read_only"
    const val REQUEST_HEADER = "X-Hoglake-Auth-Profile"
    const val AUDIENCE_ENV = "HOGLAKE_AUTH_READ_ONLY_OPERATOR_AUDIENCE"
    const val MAX_TOKEN_LENGTH = 8_192

    private val claims = setOf("iss", "aud", "sub", "jti", "ten", "cli", "iat", "exp", "nbf")

    fun refusal(detail: String) = HoglakeException.InsufficientScope(detail)

    fun configuredAudience(
        value: String,
        machineAudience: String,
        brokerAudience: String = LocalIssuer.DEFAULT_AUDIENCE,
    ): String? {
        val audience = value.trim().ifEmpty { return null }
        require(
            audience != machineAudience.trim() && audience != brokerAudience.trim() &&
                audience != LocalIssuer.DEFAULT_AUDIENCE && audience != LocalIssuer.HOGLITE_AUDIENCE &&
                audience !in ReadSessionProfile.AUDIENCES,
        ) {
            "$AUDIENCE_ENV must differ from the machine, storage broker, and reserved audiences"
        }
        return audience
    }

    fun validate(payload: JsonNode) {
        if (payload.properties().any { it.key !in claims }) {
            throw JwtViolation(JwtViolation.MALFORMED, "a read-only operator token carries an unsupported claim")
        }
    }
}
