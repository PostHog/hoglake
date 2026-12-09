package com.posthog.hoglake.auth

import com.fasterxml.jackson.databind.JsonNode
import com.posthog.hoglake.model.HoglakeException

/** A distinct token kind. A verifier that does not know this kind must not read it as an operator. */
internal object ReadOnlyOperator {
    const val KIND = "operator_read_only"
    const val REQUEST_HEADER = "X-Hoglake-Auth-Profile"
    const val AUDIENCE_ENV = "HOGLAKE_AUTH_READ_ONLY_OPERATOR_AUDIENCE"
    const val MAX_TOKEN_LENGTH = 8_192

    internal val allowedClaims = setOf("iss", "aud", "sub", "jti", "ten", "cli", "iat", "exp", "nbf")

    fun refusal(detail: String) = HoglakeException.InsufficientScope(detail)

    fun configuredAudience(
        value: String,
        machineAudience: String,
        brokerAudience: String = LocalIssuer.DEFAULT_AUDIENCE,
        otherConsoleAudience: String? = null,
    ): String? =
        configuredConsoleAudience(
            AUDIENCE_ENV,
            value,
            machineAudience,
            brokerAudience,
            otherConsoleAudience,
        )

    fun validate(payload: JsonNode) {
        if (payload.properties().any { it.key !in allowedClaims }) {
            throw JwtViolation(JwtViolation.MALFORMED, "a read-only operator token carries an unsupported claim")
        }
    }
}

/** A distinct token kind for local PostgreSQL read-write operator access. */
internal object ReadWriteOperator {
    const val KIND = "operator_read_write"
    const val REQUEST_HEADER = ReadOnlyOperator.REQUEST_HEADER
    const val AUDIENCE_ENV = "HOGLAKE_AUTH_READ_WRITE_OPERATOR_AUDIENCE"
    const val MAX_TOKEN_LENGTH = ReadOnlyOperator.MAX_TOKEN_LENGTH

    fun refusal(detail: String) = HoglakeException.InsufficientScope(detail)

    fun configuredAudience(
        value: String,
        machineAudience: String,
        brokerAudience: String = LocalIssuer.DEFAULT_AUDIENCE,
        readOnlyAudience: String? = null,
    ): String? =
        configuredConsoleAudience(
            AUDIENCE_ENV,
            value,
            machineAudience,
            brokerAudience,
            readOnlyAudience,
        )

    fun validate(payload: JsonNode) {
        if (payload.properties().any { it.key !in ReadOnlyOperator.allowedClaims }) {
            throw JwtViolation(JwtViolation.MALFORMED, "a read-write operator token carries an unsupported claim")
        }
    }
}

private fun configuredConsoleAudience(
    envName: String,
    value: String,
    machineAudience: String,
    brokerAudience: String,
    otherConsoleAudience: String?,
): String? {
    val audience = value.trim().ifEmpty { return null }
    val other = otherConsoleAudience?.trim()?.ifEmpty { null }
    require(
        audience != machineAudience.trim() && audience != brokerAudience.trim() &&
            audience != LocalIssuer.DEFAULT_AUDIENCE && audience != LocalIssuer.HOGLITE_AUDIENCE &&
            audience !in ReadSessionProfile.AUDIENCES &&
            audience != other,
    ) {
        "$envName must differ from the machine, storage broker, reserved, and other console operator audiences"
    }
    return audience
}
