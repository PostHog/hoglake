package com.posthog.hoglake.auth

/**
 * `hoglake token keygen` and `hoglake token mint`: the local issuer's shell
 * surface (docs/auth.md, "Local issuer"). Reached through the server binary
 * (`bin/hoglake-server token …`, or `just server token …`), which runs this
 * and exits instead of listening.
 *
 * Offline by construction: it reads `HOGLAKE_AUTH_SIGNING_KEY` from the
 * environment, prints to stdout, and opens no socket. `keygen` prints one
 * `HOGLAKE_AUTH_SIGNING_KEY=…` line and nothing else, so `export $(…)` and
 * `>> .env` both work; `mint` prints the compact JWS and nothing else, so
 * `TOKEN=$(…)` works. Everything a human reads goes to stderr.
 *
 * [run] takes its environment and streams as parameters so a test drives it
 * in-process; [main] wires the real ones.
 */
object TokenCommand {
    const val DEFAULT_TTL = "24h"
    const val DEFAULT_APPEND_TTL = "15m"
    private const val USAGE_EXIT = 2
    private const val FAILURE_EXIT = 1

    private val usage =
        """
        usage: hoglake token keygen
               hoglake token mint --catalog <name>[=<scope>] [--catalog …] [--scope <scope>]
                                  [--table [<catalog>=]<uuid>] [--table …]
                                  [--org <id>] [--sub <name>] [--client <name>] [--ttl <duration>]
               hoglake token mint --operator [--catalog <name> --org <id>] [--sub <name>] [--client <name>] [--ttl <duration>]
               hoglake token mint --operator --scope read [--sub <name>] [--client <name>] [--ttl <duration>]
               hoglake token mint --operator --scope write [--sub <name>] [--client <name>] [--ttl <duration>]

        keygen  prints a fresh HOGLAKE_AUTH_SIGNING_KEY=<value> line: export it where the server
                (HOGLAKE_AUTH_MODE=local) and this command both read it.
        mint    prints a token signed with HOGLAKE_AUTH_SIGNING_KEY, for a client's fixed-token setting.
                --catalog   a catalog the token may use, repeatable; <name>=<scope> sets that catalog's scope
                --scope     the scope for catalogs given without one: read (default), append, write, maintenance, admin
                --table     a canonical lowercase table UUID for append tokens, repeatable (<catalog>=<uuid> with multiple catalogs)
                --operator  an operator token instead of a tenant one: fleet-wide, or bound to one --catalog
                --org       the org recorded in the audit log (default: local)
                --sub       the subject recorded in the audit log (default: local)
                --client    the client name recorded in the audit log (default: hoglake-token)
                --ttl       lifetime, e.g. 15m (default for --table), 24h (default), 7d, or seconds
                HOGLAKE_AUTH_ISSUER and HOGLAKE_AUTH_AUDIENCE are honoured when set (defaults: hoglake, hoglake).
                --operator --scope read requires HOGLAKE_AUTH_READ_ONLY_OPERATOR_AUDIENCE.
                --operator --scope write requires HOGLAKE_AUTH_READ_WRITE_OPERATOR_AUDIENCE.
        """.trimIndent()

    /** Run with [args] (after `token`), returning the process exit code. */
    fun run(
        args: List<String>,
        env: (String) -> String?,
        out: Appendable,
        err: Appendable,
        now: () -> Long = { System.currentTimeMillis() / 1000 },
    ): Int {
        if (args.isEmpty() || args[0] in setOf("-h", "--help", "help")) {
            err.appendLine(usage)
            return if (args.isEmpty()) USAGE_EXIT else 0
        }
        return when (args[0]) {
            "keygen" -> keygen(args.drop(1), out, err)
            "mint" -> mint(args.drop(1), env, out, err, now)
            else -> {
                err.appendLine("hoglake token: unknown subcommand '${args[0]}'")
                err.appendLine(usage)
                USAGE_EXIT
            }
        }
    }

    private fun keygen(
        args: List<String>,
        out: Appendable,
        err: Appendable,
    ): Int {
        if (args.isNotEmpty()) {
            err.appendLine("hoglake token keygen takes no arguments")
            return USAGE_EXIT
        }
        out.appendLine("${LocalSigningKey.ENV}=${LocalSigningKey.generate().encode()}")
        return 0
    }

    private class MintArgs(
        val catalogs: LinkedHashMap<String, Scope?> = LinkedHashMap(),
        val tables: MutableList<Pair<String?, String>> = mutableListOf(),
        var scope: Scope? = null,
        var operator: Boolean = false,
        var org: String? = null,
        var subject: String = "local",
        var client: String = "hoglake-token",
        var ttlSeconds: Long? = null,
    )

    private fun mint(
        args: List<String>,
        env: (String) -> String?,
        out: Appendable,
        err: Appendable,
        now: () -> Long,
    ): Int {
        val parsed =
            try {
                parseMintArgs(args)
            } catch (e: IllegalArgumentException) {
                err.appendLine("hoglake token mint: ${e.message}")
                err.appendLine(usage)
                return USAGE_EXIT
            }
        val key =
            try {
                LocalSigningKey.decode(env(LocalSigningKey.ENV) ?: "")
            } catch (e: IllegalArgumentException) {
                err.appendLine("hoglake token mint: ${e.message}")
                return FAILURE_EXIT
            }
        val issuer = env("HOGLAKE_AUTH_ISSUER")?.trim()?.takeIf { it.isNotEmpty() } ?: LocalIssuer.DEFAULT_LOCAL_ISSUER
        val audience = env("HOGLAKE_AUTH_AUDIENCE")?.trim()?.takeIf { it.isNotEmpty() } ?: LocalIssuer.DEFAULT_AUDIENCE
        val local = LocalIssuer(key, issuer, audience, clock = now)
        val isAppendMint =
            !parsed.operator &&
                (
                    parsed.tables.isNotEmpty() ||
                        parsed.scope == Scope.APPEND ||
                        parsed.catalogs.values.any { it == Scope.APPEND }
                )
        val maxAppendTtlSeconds =
            if (isAppendMint) {
                env("HOGLAKE_AUTH_SCOPED_MAX_LIFETIME_SECONDS")?.trim()?.takeIf { it.isNotEmpty() }?.let { raw ->
                    raw.toLongOrNull()?.takeIf { it > 0 }
                        ?: run {
                            err.appendLine(
                                "hoglake token mint: HOGLAKE_AUTH_SCOPED_MAX_LIFETIME_SECONDS must be positive: $raw",
                            )
                            return USAGE_EXIT
                        }
                } ?: JwtVerifier.DEFAULT_SCOPED_MAX_LIFETIME_SECONDS
            } else {
                null
            }
        val ttlSeconds =
            parsed.ttlSeconds ?: maxAppendTtlSeconds ?: parseDuration(DEFAULT_TTL)
        val token =
            try {
                if (parsed.operator) {
                    require(parsed.tables.isEmpty()) { "an operator token does not take --table" }
                    require(parsed.scope != Scope.APPEND && parsed.catalogs.values.none { it == Scope.APPEND }) {
                        "an operator token does not grant append scope"
                    }
                }
                if (maxAppendTtlSeconds != null) {
                    require(ttlSeconds <= maxAppendTtlSeconds) {
                        "--ttl (${ttlSeconds}s) exceeds the append token lifetime limit " +
                            "(${maxAppendTtlSeconds}s; HOGLAKE_AUTH_SCOPED_MAX_LIFETIME_SECONDS)"
                    }
                }
                if (parsed.operator && parsed.scope == Scope.READ) {
                    require(parsed.catalogs.isEmpty() && parsed.org == null) {
                        "a read-only operator token does not take --catalog or --org"
                    }
                    val dedicated =
                        requireNotNull(
                            ReadOnlyOperator.configuredAudience(
                                env(ReadOnlyOperator.AUDIENCE_ENV).orEmpty(),
                                audience,
                                env("HOGLAKE_STORAGE_BROKER_AUDIENCE") ?: LocalIssuer.DEFAULT_AUDIENCE,
                                env(ReadWriteOperator.AUDIENCE_ENV),
                            ),
                        ) { "${ReadOnlyOperator.AUDIENCE_ENV} is required for --operator --scope read" }
                    local.readOnlyOperator(parsed.subject, parsed.client, ttlSeconds, dedicated)
                } else if (parsed.operator && parsed.scope == Scope.WRITE) {
                    require(parsed.catalogs.isEmpty() && parsed.org == null) {
                        "a read-write operator token does not take --catalog or --org"
                    }
                    val dedicated =
                        requireNotNull(
                            ReadWriteOperator.configuredAudience(
                                env(ReadWriteOperator.AUDIENCE_ENV).orEmpty(),
                                audience,
                                env("HOGLAKE_STORAGE_BROKER_AUDIENCE") ?: LocalIssuer.DEFAULT_AUDIENCE,
                                env(ReadOnlyOperator.AUDIENCE_ENV),
                            ),
                        ) { "${ReadWriteOperator.AUDIENCE_ENV} is required for --operator --scope write" }
                    local.readWriteOperator(parsed.subject, parsed.client, ttlSeconds, dedicated)
                } else if (parsed.operator) {
                    require(parsed.scope == null || parsed.scope == Scope.ADMIN) {
                        "an operator token takes --scope read, --scope write, or --scope admin"
                    }
                    val catalog = parsed.catalogs.keys.singleOrNull()
                    require(parsed.catalogs.size <= 1) { "an operator token is bound to at most one --catalog" }
                    local.operator(
                        subject = parsed.subject,
                        clientName = parsed.client,
                        ttlSeconds = ttlSeconds,
                        org = if (catalog == null) null else parsed.org ?: "local",
                        catalog = catalog,
                    )
                } else {
                    require(parsed.catalogs.isNotEmpty()) { "--catalog is required for a tenant token" }
                    val defaultScope = if (parsed.tables.isNotEmpty()) Scope.APPEND else Scope.READ
                    val catalogs = parsed.catalogs.mapValues { (_, s) -> s ?: parsed.scope ?: defaultScope }
                    val tables = resolveTables(parsed.tables, catalogs)
                    if (catalogs.values.any { it == Scope.APPEND }) {
                        require(tables.isNotEmpty()) { "--table is required when granting append scope" }
                    }
                    local.tenant(
                        subject = parsed.subject,
                        org = parsed.org ?: "local",
                        catalogs = catalogs,
                        clientName = parsed.client,
                        ttlSeconds = ttlSeconds,
                        tables = tables,
                    )
                }
            } catch (e: IllegalArgumentException) {
                err.appendLine("hoglake token mint: ${e.message}")
                err.appendLine(usage)
                return USAGE_EXIT
            }
        out.appendLine(token)
        return 0
    }

    private fun parseMintArgs(args: List<String>): MintArgs {
        val m = MintArgs()
        var i = 0

        fun value(flag: String): String {
            require(i + 1 < args.size) { "$flag needs a value" }
            i += 1
            return args[i]
        }
        while (i < args.size) {
            when (val a = args[i]) {
                "--catalog" -> {
                    val v = value(a)
                    val name = v.substringBefore('=')
                    require(name.isNotBlank()) { "--catalog needs a name" }
                    val scope = if ('=' in v) parseScope(v.substringAfter('=')) else null
                    m.catalogs[name] = scope
                }
                "--scope" -> m.scope = parseScope(value(a))
                "--table" -> {
                    val v = value(a)
                    if ('=' in v) {
                        val catalog = v.substringBefore('=')
                        val uuid = v.substringAfter('=')
                        require(catalog.isNotBlank() && uuid.isNotBlank()) {
                            "--table must be <uuid> or <catalog>=<uuid>"
                        }
                        m.tables += catalog to uuid
                    } else {
                        require(v.isNotBlank()) { "--table needs a table UUID" }
                        m.tables += null to v
                    }
                }
                "--operator" -> m.operator = true
                "--org" -> m.org = value(a).also { require(it.isNotBlank()) { "--org needs a value" } }
                "--sub" -> m.subject = value(a).also { require(it.isNotBlank()) { "--sub needs a value" } }
                "--client" -> m.client = value(a).also { require(it.isNotBlank()) { "--client needs a value" } }
                "--ttl" -> m.ttlSeconds = parseDuration(value(a))
                else -> throw IllegalArgumentException("unknown argument '$a'")
            }
            i += 1
        }
        return m
    }

    private fun resolveTables(
        entries: List<Pair<String?, String>>,
        catalogs: Map<String, Scope>,
    ): Map<String, List<String>> {
        if (entries.isEmpty()) return emptyMap()
        val singleCatalog = catalogs.keys.singleOrNull()
        val result = LinkedHashMap<String, MutableList<String>>()
        for ((explicitCatalog, uuid) in entries) {
            val catalog =
                explicitCatalog ?: singleCatalog
                    ?: throw IllegalArgumentException(
                        "--table must specify <catalog>=<uuid> when multiple --catalog flags are set",
                    )
            require(catalog in catalogs) { "--table names unknown catalog '$catalog'" }
            result.getOrPut(catalog) { mutableListOf() }.add(uuid)
        }
        return result
    }

    private fun parseScope(raw: String): Scope =
        Scope.fromWire(raw.trim().lowercase())
            ?: throw IllegalArgumentException(
                "scope must be one of ${Scope.entries.joinToString(", ") { it.wire }}, got '$raw'",
            )

    /** `15m`, `24h`, `7d`, `90s`, or bare seconds. */
    fun parseDuration(raw: String): Long {
        val m =
            Regex("^(\\d+)([smhd]?)$").matchEntire(raw.trim())
                ?: throw IllegalArgumentException("duration must be <n>[s|m|h|d], got '$raw'")
        val n = m.groupValues[1].toLongOrNull() ?: throw IllegalArgumentException("duration out of range: '$raw'")
        val unit =
            when (m.groupValues[2]) {
                "", "s" -> 1L
                "m" -> 60L
                "h" -> 3_600L
                "d" -> 86_400L
                else -> throw IllegalArgumentException("duration must be <n>[s|m|h|d], got '$raw'")
            }
        require(n > 0) { "duration must be positive, got '$raw'" }
        return Math.multiplyExact(n, unit)
    }

    /** The real entry point: process environment, stdout, stderr. */
    fun main(args: List<String>): Int = run(args, System::getenv, System.out, System.err)
}
