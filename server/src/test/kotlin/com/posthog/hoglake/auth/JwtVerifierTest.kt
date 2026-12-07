package com.posthog.hoglake.auth

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.security.KeyPair

/**
 * The token verifier, driven with tokens this test signs itself.
 *
 * Every refusal here is a case someone has shipped a bug for somewhere: the
 * `alg: none` downgrade, HS256-with-the-public-key confusion, a float `exp`, a
 * duplicate JSON key, an off-curve JWK. They are grouped in one class because
 * they share a fixture and because a reader deciding whether the verifier is
 * safe should be able to see all of them in one place.
 */
class JwtVerifierTest {
    private val pair: KeyPair = TestTokens.keyPair()
    private val other: KeyPair = TestTokens.keyPair()
    private val now = 2_000_000_000L

    private fun verifier(
        keys: SigningKeys = StaticSigningKeys(TestTokens.KID, pair.public as java.security.interfaces.ECPublicKey),
        issuer: String = TestTokens.ISSUER,
        audience: String = TestTokens.AUDIENCE,
        skew: Long = 60,
    ) = JwtVerifier(issuer, audience, keys, skew) { now }

    private fun mint(
        claims: String = TestTokens.tenantClaims(),
        signWith: KeyPair = pair,
        header: String = """{"alg":"ES256","kid":"${TestTokens.KID}","typ":"JWT"}""",
    ) = TestTokens.mint(signWith, claims, header)

    // ---- the happy path -------------------------------------------------

    @Test
    fun `a tenant token becomes a caller scoped to its catalogs`() {
        val caller =
            verifier().verify(
                mint(
                    TestTokens.tenantClaims(
                        catalogs = mapOf("lake" to listOf("read", "write"), "pond" to listOf("read")),
                    ),
                ),
            )

        assertThat(caller.kind).isEqualTo(Caller.Kind.TENANT)
        assertThat(caller.orgId).isEqualTo("11111111-1111-1111-1111-111111111111")
        assertThat(caller.subject).isEqualTo("client:hedgerow-prod")
        assertThat(caller.actor).isEqualTo("client:hedgerow-prod")
        assertThat(caller.catalogScopes.keys).containsExactlyInAnyOrder("lake", "pond")
        assertThat(caller.visibleCatalogs()).containsExactlyInAnyOrder("lake", "pond")
        assertThat(caller.knowsCatalog("lake")).isTrue()
        assertThat(caller.knowsCatalog("someone-elses-lake")).isFalse()
    }

    @Test
    fun `delegation is off unless the token says so, and only a boolean says so`() {
        val plain = TestTokens.tenantClaims()
        assertThat(verifier().verify(mint(plain)).delegates).isFalse()
        val delegating = plain.replace("\"ten\":\"tenant\"", "\"ten\":\"tenant\",\"dlg\":true")
        assertThat(verifier().verify(mint(delegating)).delegates).isTrue()
        val stringly = plain.replace("\"ten\":\"tenant\"", "\"ten\":\"tenant\",\"dlg\":\"true\"")
        assertThatThrownBy { verifier().verify(mint(stringly)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    @Test
    fun `an operator token carries no catalog list but may see everything`() {
        val caller = verifier().verify(mint(TestTokens.operatorClaims()))
        assertThat(caller.kind).isEqualTo(Caller.Kind.OPERATOR)
        assertThat(caller.orgId).isNull()
        assertThat(caller.visibleCatalogs()).isNull()
        assertThat(caller.knowsCatalog("any-catalog-at-all")).isTrue()
        assertThat(caller.fleetWide).isTrue()
        assertThat(caller.actor).isEqualTo("operator:sa:bulk-loader")
    }

    @Test
    fun `an operator token carrying cat is bound to those catalogs and is not fleet-wide`() {
        val claims = TestTokens.operatorClaims().dropLast(1) + ""","org":"org-1","cat":{"lake":["admin"]}}"""
        val caller = verifier().verify(mint(claims))
        assertThat(caller.kind).isEqualTo(Caller.Kind.OPERATOR)
        assertThat(caller.fleetWide).isFalse()
        assertThat(caller.orgId).isEqualTo("org-1")
        assertThat(caller.catalogScopes).isEqualTo(mapOf("lake" to setOf(Scope.ADMIN)))
        assertThat(caller.visibleCatalogs()).containsExactly("lake")
        // Its own catalog: an operator there, every scope held.
        assertThat(caller.knowsCatalog("lake")).isTrue()
        assertThat(caller.holds("lake", Scope.ADMIN)).isTrue()
        // Any other: a catalog it does not know, as for a tenant.
        assertThat(caller.knowsCatalog("other")).isFalse()
        assertThat(caller.holds("other", Scope.READ)).isFalse()
        assertThat(caller.actor).isEqualTo("operator:sa:bulk-loader")
    }

    @Test
    fun `a bound operator must be granted admin on every catalog it names`() {
        // A bound operator holds every scope on its catalog whatever the words
        // say, so a binding spelled narrower than admin is refused rather than
        // read as full authority: hoglite refuses the same token. MUTATION:
        // drop the admin check and `read` verifies with holds(lake, ADMIN) true.
        for (cat in listOf(
            """{"lake":["read"]}""",
            """{"lake":["maintenance"]}""",
            """{"lake":["admin"],"pond":["write"]}""",
        )) {
            val claims = TestTokens.operatorClaims().dropLast(1) + ""","cat":$cat}"""
            assertThatThrownBy { verifier().verify(mint(claims)) }
                .describedAs(cat)
                .isInstanceOf(JwtViolation::class.java)
                .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
        }
        // admin among other words is admin, as hoglite reads it.
        val both = TestTokens.operatorClaims().dropLast(1) + ""","cat":{"lake":["read","admin"]}}"""
        val bound = verifier().verify(mint(both))
        assertThat(bound.fleetWide).isFalse()
        assertThat(bound.holds("lake", Scope.ADMIN)).isTrue()
        assertThat(bound.knowsCatalog("pond")).isFalse()
    }

    @Test
    fun `a bound operator's cat naming no catalog is refused`() {
        // MUTATION: read an empty binding as fleet-wide and these three verify
        // with knowsCatalog true for every catalog.
        for (cat in listOf("""{}""", """{"lake":[]}""", """{"lake":["bogus"]}""")) {
            val claims = TestTokens.operatorClaims().dropLast(1) + ""","cat":$cat}"""
            assertThatThrownBy { verifier().verify(mint(claims)) }
                .describedAs(cat)
                .isInstanceOf(JwtViolation::class.java)
                .extracting("reason").isEqualTo(JwtViolation.MISSING_CLAIM)
        }
        val notAnObject = TestTokens.operatorClaims().dropLast(1) + ""","cat":["lake"]}"""
        assertThatThrownBy { verifier().verify(mint(notAnObject)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    @Test
    fun `an operator token carrying org but no binding is refused, not read as fleet-wide`() {
        // hoglite accepts an unbound operator only when cat AND org are both
        // empty; an org with no grants is a binding the issuer forgot to finish,
        // and must not widen to the fleet with the org dropped. MUTATION: skip
        // the check and it verifies fleet-wide with orgId null.
        val claims = TestTokens.operatorClaims().dropLast(1) + ""","org":"org-1"}"""
        assertThatThrownBy { verifier().verify(mint(claims)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
        // The same org with a binding is the bound operator it reads as.
        val bound = TestTokens.operatorClaims().dropLast(1) + ""","org":"org-1","cat":{"lake":["admin"]}}"""
        assertThat(verifier().verify(mint(bound)).orgId).isEqualTo("org-1")
    }

    @Test
    fun `an operator token carrying scope is refused, whatever its value`() {
        // An operator token carries no scope: no issuer mints one and hoglite
        // refuses any token carrying it, whatever the value, as hoglake does.
        // MUTATION: drop the scope check and each of these verifies with
        // fleetWide true, and the one beside a `cat` verifies bound by it.
        for (scope in listOf(
            "\"\"",
            "\" \"",
            "\"openid profile\"",
            "\"openid\\thoglake:lake:admin\"",
            "\"openid,hoglake:lake:admin\"",
            "\"hoglake:lake:admin\"",
            "null",
            "[\"hoglake:lake:admin\"]",
        )) {
            val claims = TestTokens.operatorClaims().dropLast(1) + ""","scope":$scope}"""
            assertThatThrownBy { verifier().verify(mint(claims)) }
                .describedAs("scope $scope")
                .isInstanceOf(JwtViolation::class.java)
                .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
        }
        // Beside a `cat` that binds it, too: the binding is spelled `cat` alone.
        val withCat =
            TestTokens.operatorClaims().dropLast(1) + ""","cat":{"lake":["admin"]},"scope":"hoglake:lake:admin"}"""
        assertThatThrownBy { verifier().verify(mint(withCat)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    @Test
    fun `scope strength nests, and admin is the only one that reaches maintenance`() {
        val caller =
            verifier().verify(
                mint(TestTokens.tenantClaims(catalogs = mapOf("lake" to listOf("admin"), "pond" to listOf("write")))),
            )
        assertThat(caller.holds("lake", Scope.READ)).isTrue()
        assertThat(caller.holds("lake", Scope.MAINTENANCE)).isTrue()
        assertThat(caller.holds("lake", Scope.ADMIN)).isTrue()
        assertThat(caller.holds("pond", Scope.WRITE)).isTrue()
        assertThat(caller.holds("pond", Scope.READ)).isTrue()
        // The load-bearing direction: a writer may not compact.
        assertThat(caller.holds("pond", Scope.MAINTENANCE)).isFalse()
        assertThat(caller.holds("pond", Scope.ADMIN)).isFalse()
    }

    @Test
    fun `an audience array containing ours is accepted`() {
        val claims = TestTokens.tenantClaims().replace("\"aud\":\"hoglake\"", "\"aud\":[\"other\",\"hoglake\"]")
        assertThat(verifier().verify(mint(claims)).subject).isEqualTo("client:hedgerow-prod")
    }

    @Test
    fun `an unrecognised scope name is dropped, not fatal`() {
        // A newer issuer minting a scope this build has never heard of must not
        // take every caller down during a rolling upgrade.
        val claims = TestTokens.tenantClaims(catalogs = mapOf("lake" to listOf("read", "quantum")))
        val caller = verifier().verify(mint(claims))
        assertThat(caller.catalogScopes["lake"]).containsExactly(Scope.READ)
    }

    // ---- algorithm attacks ----------------------------------------------

    @Test
    fun `alg none is refused before any key is consulted`() {
        val token =
            TestTokens.mint(
                pair,
                TestTokens.tenantClaims(),
                header = """{"alg":"none","typ":"JWT"}""",
                sign = false,
            )
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.UNSUPPORTED_ALG)
    }

    @Test
    fun `HS256 is refused, so a public key cannot be smuggled in as an HMAC secret`() {
        val token =
            TestTokens.mint(pair, TestTokens.tenantClaims(), header = """{"alg":"HS256","kid":"${TestTokens.KID}"}""")
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.UNSUPPORTED_ALG)
    }

    @Test
    fun `a critical header extension is refused rather than ignored`() {
        val token =
            TestTokens.mint(
                pair,
                TestTokens.tenantClaims(),
                header = """{"alg":"ES256","kid":"${TestTokens.KID}","crit":["exp"]}""",
            )
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    // ---- signature ------------------------------------------------------

    @Test
    fun `a token signed by a key we do not hold is refused`() {
        assertThatThrownBy { verifier().verify(mint(signWith = other)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.BAD_SIGNATURE)
    }

    @Test
    fun `a tampered payload fails the signature, not the claim check`() {
        val good = mint()
        val parts = good.split('.')
        val forgedPayload =
            java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString(
                    TestTokens.tenantClaims(catalogs = mapOf("everyones-lake" to listOf("admin"))).toByteArray(),
                )
        val forged = "${parts[0]}.$forgedPayload.${parts[2]}"
        assertThatThrownBy { verifier().verify(forged) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.BAD_SIGNATURE)
    }

    @Test
    fun `an unknown kid asks for one background re-read and refuses the request`() {
        var refreshes = 0
        val keys =
            object : SigningKeys {
                override fun byKeyId(keyId: String?) = null

                override val keyCount = 0

                // The request path must never re-read synchronously: this used to be
                // one outbound fetch per unauthenticated request, on the event loop.
                override fun refresh() = error("refresh() is synchronous; a request called it")

                override fun refreshInBackground() {
                    refreshes += 1
                }
            }
        assertThatThrownBy { verifier(keys = keys).verify(mint()) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.UNKNOWN_KEY)
        assertThat(refreshes).isEqualTo(1)
    }

    @Test
    fun `a token with no kid is refused without touching the key source`() {
        // The cheapest token an attacker can send must be the cheapest to refuse.
        // It can name no key, so asking for a re-read could never help.
        var touches = 0
        val keys =
            object : SigningKeys {
                override fun byKeyId(keyId: String?) = null

                override val keyCount = 0

                override fun refresh() {
                    touches += 1
                }

                override fun refreshInBackground() {
                    touches += 1
                }
            }
        val headerless = mint(TestTokens.tenantClaims(), header = """{"alg":"ES256","typ":"JWT"}""")
        assertThatThrownBy { verifier(keys = keys).verify(headerless) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.UNKNOWN_KEY)
        assertThat(touches).isZero()
    }

    @Test
    fun `a background re-read is rate limited to one per interval`() {
        var fetches = 0
        var now = 1_000L
        val keys =
            JwksSigningKeys(
                fetch = {
                    fetches += 1
                    TestTokens.jwks(pair).toByteArray()
                },
                describe = "rate-limit-test",
                minRefreshIntervalMs = 30_000,
                clock = { now },
                runAsync = { it() },
            )
        // Unlike fromFile, the constructor does not fetch: boot asks explicitly.
        assertThat(fetches).isZero()

        repeat(50) { keys.refreshInBackground() }
        assertThat(fetches).isEqualTo(1)

        now += 30_000
        keys.refreshInBackground()
        assertThat(fetches).isEqualTo(2)

        now += 29_999
        repeat(50) { keys.refreshInBackground() }
        assertThat(fetches).isEqualTo(2)
    }

    @Test
    fun `a background re-read hands the work off instead of doing it`() {
        var fetches = 0
        val queued = mutableListOf<() -> Unit>()
        val keys =
            JwksSigningKeys(
                fetch = {
                    fetches += 1
                    TestTokens.jwks(pair).toByteArray()
                },
                describe = "handoff-test",
                minRefreshIntervalMs = 0,
                clock = { 1L },
                runAsync = { queued += it },
            )
        keys.refreshInBackground()
        // The caller returns without the fetch having happened, which is the point:
        // nothing on the request path waits on the JWKS endpoint.
        assertThat(fetches).isZero()
        assertThat(queued).hasSize(1)

        queued.single().invoke()
        assertThat(fetches).isEqualTo(1)
        assertThat(keys.byKeyId(TestTokens.KID)).isNotNull()
    }

    @Test
    fun `a rotation lands on the re-read after the miss, not on the miss`() {
        // The cost of refusing the triggering request, stated as a test. The
        // handoff is deferred here exactly as the real thread pool defers it, so
        // the two halves are observable: the miss refuses, and the next request
        // after the re-read succeeds.
        val rotated = TestTokens.keyPair()
        var served = TestTokens.jwks(pair)
        var nowMs = 1_000L
        val queued = mutableListOf<() -> Unit>()
        val keys =
            JwksSigningKeys(
                fetch = { served.toByteArray() },
                describe = "rotation-test",
                minRefreshIntervalMs = 30_000,
                clock = { nowMs },
                runAsync = { queued += it },
            )
        keys.refresh()
        assertThat(keys.byKeyId(TestTokens.KID)).isNotNull()
        val v = verifier(keys = keys)
        val newKid = """{"alg":"ES256","kid":"test-key-2","typ":"JWT"}"""

        served = TestTokens.jwks(rotated, kid = "test-key-2")
        assertThatThrownBy { v.verify(mint(TestTokens.tenantClaims(), rotated, newKid)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.UNKNOWN_KEY)

        // The re-read the refusal asked for, run off-thread.
        assertThat(queued).hasSize(1)
        queued.single().invoke()

        nowMs += 30_000
        assertThat(v.verify(mint(TestTokens.tenantClaims(), rotated, newKid)).subject)
            .isEqualTo("client:hedgerow-prod")
    }

    @Test
    fun `a re-read that completes before the retry lets the request through`() {
        // The other half of the same behaviour, and worth pinning: the verifier
        // looks once more after asking for a re-read, so a source fast enough to
        // answer inline (the file source on a local disk) serves the request
        // rather than refusing it. An implementation that refused unconditionally
        // would pass the test above and lose this.
        val rotated = TestTokens.keyPair()
        var served = TestTokens.jwks(pair)
        val keys =
            JwksSigningKeys(
                fetch = { served.toByteArray() },
                describe = "inline-refresh-test",
                minRefreshIntervalMs = 30_000,
                clock = { 1_000L },
                runAsync = { it() },
            )
        keys.refresh()
        val v = verifier(keys = keys)

        served = TestTokens.jwks(rotated, kid = "test-key-2")
        assertThat(
            v.verify(mint(TestTokens.tenantClaims(), rotated, """{"alg":"ES256","kid":"test-key-2","typ":"JWT"}"""))
                .subject,
        ).isEqualTo("client:hedgerow-prod")
    }

    // ---- claims ---------------------------------------------------------

    @Test
    fun `an expired token names its reason`() {
        val token = mint(TestTokens.tenantClaims(exp = now - 3600))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.EXPIRED)
    }

    @Test
    fun `the clock skew tolerates a slightly stale exp and no more`() {
        assertThat(verifier(skew = 60).verify(mint(TestTokens.tenantClaims(exp = now - 30))).subject)
            .isEqualTo("client:hedgerow-prod")
        assertThatThrownBy { verifier(skew = 60).verify(mint(TestTokens.tenantClaims(exp = now - 120))) }
            .isInstanceOf(JwtViolation::class.java)
    }

    @Test
    fun `a not-yet-valid token is refused`() {
        val token = mint(TestTokens.tenantClaims(nbf = now + 3600))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.NOT_YET_VALID)
    }

    @Test
    fun `a token issued in the future is refused, so iat cannot extend a TTL`() {
        val token = mint(TestTokens.tenantClaims(iat = now + 3600))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.NOT_YET_VALID)
    }

    @Test
    fun `the issuer must be exactly ours`() {
        val token = mint(TestTokens.tenantClaims(iss = "https://hoglake-other-region.test"))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.WRONG_ISSUER)
    }

    @Test
    fun `the audience must include ours`() {
        val token = mint(TestTokens.tenantClaims(aud = "somebody-else"))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.WRONG_AUDIENCE)
    }

    @Test
    fun `a tenant token with no catalogs is refused rather than treated as an operator`() {
        val token = mint(TestTokens.tenantClaims(catalogs = emptyMap()))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MISSING_CLAIM)
    }

    @Test
    fun `an unknown ten kind is refused`() {
        val token = mint(TestTokens.tenantClaims().replace("\"ten\":\"tenant\"", "\"ten\":\"root\""))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    @Test
    fun `an absent ten means tenant`() {
        val claims = TestTokens.tenantClaims().replace("\"ten\":\"tenant\",", "")
        assertThat(claims).doesNotContain("\"ten\"")
        val caller = verifier().verify(mint(claims))
        assertThat(caller.kind).isEqualTo(Caller.Kind.TENANT)
        assertThat(caller.catalogScopes.keys).containsExactly("lake")
    }

    @Test
    fun `a ten that is present but not a string is refused, not read as absent`() {
        for (value in listOf("null", "7", "true", "[\"tenant\"]")) {
            val token = mint(TestTokens.tenantClaims().replace("\"ten\":\"tenant\"", "\"ten\":$value"))
            assertThatThrownBy { verifier().verify(token) }
                .describedAs(value)
                .isInstanceOf(JwtViolation::class.java)
                .extracting("reason").isEqualTo(JwtViolation.MISSING_CLAIM)
        }
    }

    @Test
    fun `an operator token without ten is a tenant token without cat, and refused`() {
        val claims = TestTokens.operatorClaims().replace("\"ten\":\"operator\",", "")
        assertThat(claims).doesNotContain("\"ten\"")
        assertThatThrownBy { verifier().verify(mint(claims)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MISSING_CLAIM)
        // Even when it names an org: it still grants no catalog.
        val withOrg = claims.replace("\"iat\"", "\"org\":\"11111111-1111-1111-1111-111111111111\",\"iat\"")
        assertThatThrownBy { verifier().verify(mint(withOrg)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MISSING_CLAIM)
    }

    @Test
    fun `a non-integer exp is refused, so 1e400 cannot become infinity`() {
        val token = mint(TestTokens.tenantClaims().replace("\"exp\":4000000000", "\"exp\":1e400"))
        assertThatThrownBy { verifier().verify(token) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MISSING_CLAIM)
    }

    @Test
    fun `a duplicate claim key is a parse failure, not last-one-wins`() {
        val claims = TestTokens.tenantClaims().replace("\"exp\":4000000000", "\"exp\":1,\"exp\":4000000000")
        assertThatThrownBy { verifier().verify(mint(claims)) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    // ---- wire format ----------------------------------------------------

    @Test
    fun `a token without three segments is malformed`() {
        assertThatThrownBy { verifier().verify("only.two") }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    @Test
    fun `standard base64 characters are refused, because the wire form is url-safe`() {
        // Replace a character we KNOW is there: `replace('-', …)` on a token that
        // happens to contain no '-' is a no-op, and the assertion below would
        // then pass or fail on the luck of the base64 encoding.
        val token = mint()
        val at = token.indexOfFirst { it.isLetterOrDigit() }
        val forStandardBase64 = token.substring(0, at) + "+" + token.substring(at + 1)
        assertThatThrownBy { verifier().verify(forStandardBase64) }
            .isInstanceOf(JwtViolation::class.java)
            .extracting("reason").isEqualTo(JwtViolation.MALFORMED)
    }

    // ---- JWK ------------------------------------------------------------

    @Test
    fun `a jwk whose point is off the curve is refused`() {
        val jwks = TestTokens.jwks(pair).replace("\"y\":\"", "\"y\":\"A")
        assertThatThrownBy { JwksSigningKeys.parseJwks(jwks.toByteArray()) }
            .isInstanceOf(JwtViolation::class.java)
    }

    @Test
    fun `a jwk without a kid is refused, so rotation is unambiguous`() {
        val jwks = TestTokens.jwks(pair).replace("\"kid\":\"${TestTokens.KID}\",", "")
        assertThatThrownBy { JwksSigningKeys.parseJwks(jwks.toByteArray()) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `a jwks round-trips through the file key source`(
        @org.junit.jupiter.api.io.TempDir dir: java.nio.file.Path,
    ) {
        val file = dir.resolve("jwks.json")
        java.nio.file.Files.writeString(file, TestTokens.jwks(pair))
        val keys = JwksSigningKeys.fromFile(file)
        assertThat(keys.byKeyId(TestTokens.KID)).isNotNull()
        assertThat(keys.byKeyId("not-a-kid")).isNull()
        assertThat(JwtVerifier(TestTokens.ISSUER, TestTokens.AUDIENCE, keys) { now }.verify(mint()).subject)
            .isEqualTo("client:hedgerow-prod")
    }

    @Test
    fun `a failed refresh keeps the previous key set`(
        @org.junit.jupiter.api.io.TempDir dir: java.nio.file.Path,
    ) {
        val file = dir.resolve("jwks.json")
        java.nio.file.Files.writeString(file, TestTokens.jwks(pair))
        val keys = JwksSigningKeys.fromFile(file)
        // Half-written ConfigMap: the file is now garbage.
        java.nio.file.Files.writeString(file, "{")
        keys.refresh()
        // Keeping a retired key one extra window beats 401-ing the fleet.
        assertThat(keys.byKeyId(TestTokens.KID)).isNotNull()
    }

    // ---- boot is strict ---------------------------------------------------
    //
    // Every source that cannot yield a key fails boot. The first cut booted these
    // as healthy servers holding zero keys that refused every token, with one
    // `warn` line as the only evidence.

    @Test
    fun `a missing jwks file fails boot`(
        @org.junit.jupiter.api.io.TempDir dir: java.nio.file.Path,
    ) {
        assertThatThrownBy { JwksSigningKeys.fromFile(dir.resolve("absent.json")) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("absent.json")
    }

    @Test
    fun `an unparseable jwks file fails boot`(
        @org.junit.jupiter.api.io.TempDir dir: java.nio.file.Path,
    ) {
        val file = dir.resolve("jwks.json")
        java.nio.file.Files.writeString(file, "{")
        assertThatThrownBy { JwksSigningKeys.fromFile(file) }
            .isInstanceOf(IllegalStateException::class.java)
    }

    @Test
    fun `an empty jwks document fails boot`(
        @org.junit.jupiter.api.io.TempDir dir: java.nio.file.Path,
    ) {
        val file = dir.resolve("jwks.json")
        java.nio.file.Files.writeString(file, """{"keys":[]}""")
        assertThatThrownBy { JwksSigningKeys.fromFile(file) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("holds no keys")
    }

    @Test
    fun `an unreachable jwks url fails boot`() {
        // Port 1 on loopback: refused immediately, no network needed.
        assertThatThrownBy { JwksSigningKeys.fromUrl(java.net.URI.create("http://127.0.0.1:1/jwks.json")) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("127.0.0.1:1")
    }

    @Test
    fun `a rotation to an empty document keeps the previous key set`(
        @org.junit.jupiter.api.io.TempDir dir: java.nio.file.Path,
    ) {
        val file = dir.resolve("jwks.json")
        java.nio.file.Files.writeString(file, TestTokens.jwks(pair))
        val keys = JwksSigningKeys.fromFile(file)
        java.nio.file.Files.writeString(file, """{"keys":[]}""")
        keys.refresh()
        assertThat(keys.byKeyId(TestTokens.KID)).isNotNull()
        assertThat(keys.keyCount).isEqualTo(1)
    }

    // ---- scoped tokens ----------------------------------------------------

    private fun scopedVerifier(fields: Set<String> = setOf("team_id")) =
        JwtVerifier(
            TestTokens.ISSUER,
            TestTokens.AUDIENCE,
            StaticSigningKeys(TestTokens.KID, pair.public as java.security.interfaces.ECPublicKey),
            predicateFields = fields,
        ) { 1_700_000_100L }

    private fun scopedReason(
        claims: String,
        fields: Set<String> = setOf("team_id"),
    ): String =
        try {
            scopedVerifier(fields).verify(TestTokens.mint(pair, claims))
            "accepted"
        } catch (v: JwtViolation) {
            v.reason
        }

    @Test
    fun `a scoped token becomes a scoped caller holding its predicate`() {
        val caller = scopedVerifier().verify(TestTokens.mint(pair, TestTokens.scopedClaims()))
        assertThat(caller.kind).isEqualTo(Caller.Kind.SCOPED)
        assertThat(caller.catalogScopes).isEqualTo(mapOf("lake" to setOf(Scope.WRITE)))
        assertThat(caller.predicates).isEqualTo(
            mapOf("team_id" to PredicateGrant.Values(mapOf(42L to Scope.WRITE, 7L to Scope.READ))),
        )
        assertThat(caller.user).isEqualTo("user-1")
        assertThat(caller.delegates).isFalse()
        // Naming the catalog is not authority on its own.
        assertThat(caller.knowsCatalog("lake")).isTrue()
        assertThat(caller.holds("lake", Scope.READ)).isFalse()
    }

    @Test
    fun `a wildcard grants every value at one permission`() {
        val caller =
            scopedVerifier().verify(
                TestTokens.mint(pair, TestTokens.scopedClaims(prd = """{"team_id":{"*":"read"}}""")),
            )
        assertThat(caller.predicates).isEqualTo(mapOf("team_id" to PredicateGrant.All(Scope.READ)))
    }

    @Test
    fun `an instance that declares no predicate fields refuses every scoped token`() {
        assertThat(
            scopedReason(TestTokens.scopedClaims(), fields = emptySet()),
        ).isEqualTo(JwtViolation.INVALID_PREDICATE)
    }

    @Test
    fun `prd is parsed strictly`() {
        val tooMany = (1..201).joinToString(",") { "\"$it\":\"read\"" }
        val refused =
            mapOf(
                "no prd" to null,
                "prd not an object" to "[]",
                "an undeclared field" to """{"team_id":{"42":"read"},"table":{"1":"read"}}""",
                "a declared field missing" to """{}""",
                "an empty value map" to """{"team_id":{}}""",
                "201 values" to """{"team_id":{$tooMany}}""",
                "admin" to """{"team_id":{"42":"admin"}}""",
                "maintenance" to """{"team_id":{"42":"maintenance"}}""",
                "a non-string permission" to """{"team_id":{"42":true}}""",
                "extra structure" to """{"team_id":{"42":{"perm":"read"}}}""",
                "a wildcard mixed with values" to """{"team_id":{"*":"read","42":"write"}}""",
                "a leading zero" to """{"team_id":{"042":"read"}}""",
                "zero" to """{"team_id":{"0":"read"}}""",
                "a negative id" to """{"team_id":{"-1":"read"}}""",
                "past Long" to """{"team_id":{"9999999999999999999":"read"}}""",
                "not a number" to """{"team_id":{"abc":"read"}}""",
            )
        refused.forEach { (case, prd) ->
            assertThat(scopedReason(TestTokens.scopedClaims(prd = prd))).describedAs(case)
                .isEqualTo(JwtViolation.INVALID_PREDICATE)
        }
        val exactly200 = (1..200).joinToString(",") { "\"$it\":\"read\"" }
        assertThat(scopedReason(TestTokens.scopedClaims(prd = """{"team_id":{$exactly200}}"""))).isEqualTo("accepted")
    }

    @Test
    fun `a scoped token without ten is refused rather than widened to a tenant token`() {
        // Read as a tenant token it would drop prd and grant the whole catalog.
        val claims = TestTokens.scopedClaims().replace("\"ten\":\"scoped\",", "")
        assertThat(claims).doesNotContain("\"ten\"")
        assertThat(scopedReason(claims)).isEqualTo(JwtViolation.MALFORMED)
        // The same claims with ten stated verify, so prd is what refuses it.
        assertThat(scopedReason(TestTokens.scopedClaims())).isEqualTo("accepted")
    }

    @Test
    fun `the scoped lifetime cap defaults to 900s and is configurable`() {
        val keys = StaticSigningKeys(TestTokens.KID, pair.public as java.security.interfaces.ECPublicKey)

        fun reason(
            lifetime: Long,
            cap: Long? = null,
        ): String {
            val v =
                if (cap == null) {
                    JwtVerifier(TestTokens.ISSUER, TestTokens.AUDIENCE, keys, predicateFields = setOf("team_id")) {
                        1_700_000_100L
                    }
                } else {
                    JwtVerifier(
                        TestTokens.ISSUER,
                        TestTokens.AUDIENCE,
                        keys,
                        predicateFields = setOf("team_id"),
                        scopedMaxLifetimeSeconds = cap,
                    ) { 1_700_000_100L }
                }
            return try {
                v.verify(TestTokens.mint(pair, TestTokens.scopedClaims(exp = 1_700_000_000L + lifetime)))
                "accepted"
            } catch (e: JwtViolation) {
                e.reason
            }
        }
        assertThat(JwtVerifier.DEFAULT_SCOPED_MAX_LIFETIME_SECONDS).isEqualTo(900L)
        assertThat(reason(900)).isEqualTo("accepted")
        assertThat(reason(901)).isEqualTo(JwtViolation.MALFORMED)
        assertThat(reason(3600, cap = 3600)).isEqualTo("accepted")
        assertThat(reason(3601, cap = 3600)).isEqualTo(JwtViolation.MALFORMED)
        assertThat(reason(300, cap = 300)).isEqualTo("accepted")
        assertThat(reason(301, cap = 300)).isEqualTo(JwtViolation.MALFORMED)
        for (bad in listOf(0L, -1L)) {
            assertThatThrownBy {
                JwtVerifier(TestTokens.ISSUER, TestTokens.AUDIENCE, keys, scopedMaxLifetimeSeconds = bad)
            }.isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Test
    fun `a scoped token's other claims are strict too`() {
        val malformed =
            mapOf(
                "cat admin" to TestTokens.scopedClaims(catalogs = """{"lake":["admin"]}"""),
                "cat unknown scope" to TestTokens.scopedClaims(catalogs = """{"lake":["read","owner"]}"""),
                "cat empty array" to TestTokens.scopedClaims(catalogs = """{"lake":[]}"""),
                "lives 901s" to TestTokens.scopedClaims(exp = 1_700_000_901L),
                "usr a number" to TestTokens.scopedClaims().replace(""""usr":"user-1"""", """"usr":7"""),
                "dlg a string" to TestTokens.scopedClaims(extra = ""","dlg":"true""""),
            )
        malformed.forEach { (case, claims) ->
            assertThat(scopedReason(claims)).describedAs(case).isIn(JwtViolation.MALFORMED, JwtViolation.MISSING_CLAIM)
        }
        assertThat(scopedReason(TestTokens.scopedClaims(catalogs = "{}"))).isEqualTo(JwtViolation.MISSING_CLAIM)
        assertThat(scopedReason(TestTokens.scopedClaims().replace(""""iat":1700000000,""", "")))
            .isEqualTo(JwtViolation.MISSING_CLAIM)
    }

    @Test
    fun `append-only table token verifies with valid tab and strict pairing`() {
        val table1 = "0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c5d"
        val table2 = "0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c5e"
        val claims =
            """
            {
                "iss":"${TestTokens.ISSUER}",
                "aud":"${TestTokens.AUDIENCE}",
                "sub":"hlc_stream",
                "jti":"jti-append-1",
                "ten":"tenant",
                "org":"org-1",
                "cat":{"lake":["append"],"lake2":["append"]},
                "tab":{"lake":["$table1"],"lake2":["$table2"]},
                "cli":"stream-writer",
                "dlg":true,
                "iat":$now,
                "exp":${now + 900}
            }
            """.trimIndent()
        val caller = verifier().verify(mint(claims))
        assertThat(caller.kind).isEqualTo(Caller.Kind.TENANT)
        assertThat(caller.isAppendTableRestricted).isTrue()
        assertThat(caller.requiresEnforcement()).isTrue()
        assertThat(caller.delegates).isTrue()
        assertThat(caller.catalogScopes).isEqualTo(mapOf("lake" to setOf(Scope.APPEND), "lake2" to setOf(Scope.APPEND)))
        assertThat(caller.tables).isEqualTo(mapOf("lake" to setOf(table1), "lake2" to setOf(table2)))
        assertThat(caller.allowsTable("lake", java.util.UUID.fromString(table1))).isTrue()
        assertThat(caller.allowsTable("lake", java.util.UUID.fromString(table2))).isFalse()

        // 200 distinct entries are accepted.
        val twoHundred = (1..200).joinToString(",") { "\"0190c1d2-e3f4-7a5b-8c9d-%012x\"".format(it) }
        val maxClaims =
            """
            {
                "iss":"${TestTokens.ISSUER}",
                "aud":"${TestTokens.AUDIENCE}",
                "sub":"hlc_stream",
                "jti":"jti-append-200",
                "org":"org-1",
                "cat":{"lake":["append"]},
                "tab":{"lake":[$twoHundred]},
                "iat":$now,
                "exp":${now + 900}
            }
            """.trimIndent()
        val maxCaller = verifier().verify(mint(maxClaims))
        assertThat(maxCaller.tables["lake"]).hasSize(200)
    }

    @Test
    fun `append-only table token refuses every invalid tab and pairing shape`() {
        val uuid = "0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c5d"
        val uuid2 = "0190c1d2-e3f4-7a5b-8c9d-0e1f2a3b4c5e"
        val twoHundredOne = (1..201).joinToString(",") { "\"0190c1d2-e3f4-7a5b-8c9d-%012x\"".format(it) }

        fun appendClaims(
            cat: String = """{"lake":["append"]}""",
            tab: String? = """{"lake":["$uuid"]}""",
            ten: String? = "tenant",
            extra: String = "",
            iat: Long? = now,
            exp: Long = now + 900,
        ): String =
            buildString {
                append(
                    """{"iss":"${TestTokens.ISSUER}","aud":"${TestTokens.AUDIENCE}","sub":"hlc_stream","jti":"jti"""",
                )
                if (ten != null) append(""","ten":"$ten"""")
                append(""","org":"org-1","cat":$cat""")
                if (tab != null) append(""","tab":$tab""")
                if (iat != null) append(""","iat":$iat""")
                append(""","exp":$exp$extra}""")
            }

        val badTokens =
            mapOf(
                "tab beside write" to appendClaims(cat = """{"lake":["append","write"]}"""),
                "tab without append" to appendClaims(cat = """{"lake":["read"]}"""),
                "append without tab" to appendClaims(tab = null),
                "tab empty object" to appendClaims(tab = "{}"),
                "tab empty array" to appendClaims(tab = """{"lake":[]}"""),
                "tab key without append" to appendClaims(tab = """{"lake":["$uuid"],"other":["$uuid2"]}"""),
                "append beside read in another catalog" to
                    appendClaims(cat = """{"lake":["append"],"other":["read"]}"""),
                "tab on operator" to
                    """{"iss":"${TestTokens.ISSUER}","aud":"${TestTokens.AUDIENCE}","sub":"ops",""" +
                    """"jti":"jti","ten":"operator","tab":{"lake":["$uuid"]},""" +
                    """"iat":$now,"exp":${now + 900}}""",
                "tab on scoped" to
                    TestTokens.scopedClaims(iat = now, exp = now + 900, extra = ""","tab":{"lake":["$uuid"]}"""),
                "tab with rtg" to
                    appendClaims(
                        extra =
                            ""","rtg":{"b":"hoglite","be":"7c9e2a14-3f51-4b8d-9e60-2d5a1f8c44aa","t":"t_1"}""",
                    ),
                "tab with scope" to appendClaims(extra = ""","scope":"openid""""),
                "tab with prd" to appendClaims(extra = ""","prd":{"team_id":{"42":"read"}}"""),
                "malformed uuid" to appendClaims(tab = """{"lake":["not-a-uuid"]}"""),
                "uppercase uuid" to appendClaims(tab = """{"lake":["${uuid.uppercase()}"]}"""),
                "non-string entry" to appendClaims(tab = """{"lake":[123]}"""),
                "duplicate uuid" to appendClaims(tab = """{"lake":["$uuid","$uuid"]}"""),
                "201 entries" to appendClaims(tab = """{"lake":[$twoHundredOne]}"""),
                "201 total entries across two catalogs" to
                    appendClaims(
                        cat = """{"lake":["append"],"lake2":["append"]}""",
                        tab =
                            """{"lake":[${
                                (1..101).joinToString(",") { "\"0190c1d2-e3f4-7a5b-8c9d-%012x\"".format(it) }
                            }],"lake2":[${
                                (1..100).joinToString(",") { "\"0190c1d2-e3f4-7a5b-8c9d-%012x\"".format(it) }
                            }]}""",
                    ),
                "tab not an object" to appendClaims(tab = """["$uuid"]"""),
                "lifetime exceeds cap" to appendClaims(exp = now + 901),
                "signed long overflow iat" to appendClaims(iat = Long.MIN_VALUE, exp = now + 100),
                "out of range iat integer" to
                    """{"iss":"${TestTokens.ISSUER}","aud":"${TestTokens.AUDIENCE}","sub":"hlc_stream",""" +
                    """"jti":"jti","ten":"tenant","org":"org-1","cat":{"lake":["append"]},""" +
                    """"tab":{"lake":["$uuid"]},"iat":-99999999999999999999999,"exp":${now + 100}}""",
                "operator cat admin with append" to
                    """{"iss":"${TestTokens.ISSUER}","aud":"${TestTokens.AUDIENCE}","sub":"ops",""" +
                    """"jti":"jti","ten":"operator","org":"org-1","cat":{"lake":["admin","append"]},""" +
                    """"iat":$now,"exp":${now + 900}}""",
                "scope hoglake:lake:append" to
                    """{"iss":"${TestTokens.ISSUER}","aud":"${TestTokens.AUDIENCE}","sub":"hlc_stream",""" +
                    """"jti":"jti","ten":"tenant","org":"org-1","scope":"hoglake:lake:append",""" +
                    """"iat":$now,"exp":${now + 900}}""",
            )
        val v =
            JwtVerifier(
                TestTokens.ISSUER,
                TestTokens.AUDIENCE,
                StaticSigningKeys(TestTokens.KID, pair.public as java.security.interfaces.ECPublicKey),
                60,
                setOf("team_id"),
            ) { now }
        badTokens.forEach { (case, claims) ->
            assertThatThrownBy { v.verify(mint(claims)) }
                .describedAs(case)
                .isInstanceOfSatisfying(JwtViolation::class.java) {
                    assertThat(it.reason).describedAs(case).isEqualTo(JwtViolation.MALFORMED)
                }
        }
        // Missing iat on an append token returns missing_claim.
        assertThatThrownBy { v.verify(mint(appendClaims(iat = null))) }
            .isInstanceOfSatisfying(JwtViolation::class.java) {
                assertThat(it.reason).isEqualTo(JwtViolation.MISSING_CLAIM)
            }
    }
}
