# Authentication and authorization

This is the canonical description of how hoglake authenticates callers. It
replaces the design history in [auth-tenancy.md](auth-tenancy.md), which is kept
for the reasoning but no longer describes the intended shape.

## The model in one paragraph

hoglake-server is a **resource server**. A client obtains a signed JWT from an
issuer of the deployment's choosing, presents it as `Authorization: Bearer`, and
hoglake verifies the signature offline against that issuer's public keys, reads
the catalog scopes the token carries, and authorizes the request. hoglake never
issues tokens on the request path, never calls the issuer, and never calls any
other service to decide a request. Everything it needs is in the token and in
its own configuration.

```
client ──(its credential)──▶ issuer ──▶ JWT             issuer: whatever the deployment runs
client ──Bearer JWT──▶ hoglake-server                   verifies offline, authorizes per catalog
client ──its own storage credentials──▶ S3              hoglake is not in the data path
```

The issuer is a deployment choice, not a hoglake dependency:

| deployment | issuer | storage credentials |
| --- | --- | --- |
| single-tenant, internal | none (`HOGLAKE_AUTH_MODE=off`), or hoglake's own key (`local`): `hoglake token keygen` once, `hoglake token mint` per client, no issuer service | each client's own AWS identity; the server's own (`ambient`) for its jobs |
| your own identity provider | any issuer that emits the [token contract](#the-token-contract) and publishes a JWKS; it must not put `scope` on operator tokens, which hoglake refuses | the same; or whatever your issuer hands clients, and a `broker` in front of your own STS for the server's jobs |
| PostHog's managed warehouse | hogtower, PostHog's control plane, which mints tokens for PostHog's tenants and hands out scoped S3 sessions with them | vended by hogtower: to clients alongside the token, to the server's jobs through the `broker` provider |

hoglake's code carries no PostHog concepts. Catalog names, namespaces, the
`team_id` predicate and the fifteen-minute scoped-token cap are all
configuration or issuer policy. Where this document names hogtower, it is as
one issuer among possible issuers.

## Modes

`HOGLAKE_AUTH_MODE` selects how much the server trusts the network it is on.

| mode | behaviour | when |
| --- | --- | --- |
| `off` (default) | no verification; every request is accepted and the caller-supplied `author` is trusted | local development, CI, a single-tenant install on a trusted network |
| `warn` | verifies tokens and counts decisions. Enforces restrictions on verified scoped tokens and [read-only operator requests](#read-only-operators). Requires a verified operator token for [protected team namespace creation](auth-tenancy.md#62d-operator-only-team-namespaces). | measuring before a cutover: watch `hoglake_auth_requests_total{outcome="missing"}` reach zero per client class |
| `enforce` | deny by default; a route without a verified, sufficient token gets 401 or 403 | production |
| `local` | `enforce`, with the server's own signing key as the issuer; see [Local issuer](#local-issuer) | a standalone install that wants real authentication and no extra service |

Under `warn` a request with no token (or one that does not verify) is counted
once, as `missing` or `invalid`, and then served as under `off`: `GET
/v1/catalogs` lists every catalog of the default PostgreSQL backend, so the
web UI keeps working through the burn-in. It lists no hoglite catalogs (an
anonymous caller has no routing claim), and
on a deployment whose default backend is not PostgreSQL it answers 404, as it
did before. The per-catalog totals (`table_count`, `live_rows`,
`live_size_bytes`, `oldest_snapshot_time`) are omitted for the anonymous
caller, as `/v1/info` omits the instance totals. A verified token gets its own
catalogs as it would under `enforce`, with their totals unless it is scoped.

Some features refuse `off` because they rely on the token: the public listener
(`HOGLAKE_PUBLIC_PORT`), hoglite backends, remote schemas and served namespaces.

Listeners:

- the **API port** serves every route and honours the mode;
- the **public port** (`HOGLAKE_PUBLIC_PORT`) always enforces, accepts tenant
  and scoped tokens and refuses operator tokens, so it can face a network the
  API port does not;
- the **metrics port** (`HOGLAKE_METRICS_PORT`) serves `/metrics` with no
  authentication, for a scraper inside the trust boundary.

`/livez`, `/healthz`, `/openapi.yaml` and `/v1/info` need no token on any
listener; nor does `/.well-known/jwks.json`, which serves the public key
under `local` and 404s otherwise.

## Configuration

| variable | meaning |
| --- | --- |
| `HOGLAKE_AUTH_MODE` | `off`, `warn`, `enforce` |
| `HOGLAKE_AUTH_ISSUER` | the exact `iss` the server accepts; required unless the mode is `off` |
| `HOGLAKE_AUTH_JWKS_URL` or `HOGLAKE_AUTH_JWKS_FILE` | where the issuer's public keys come from; exactly one of the two. A key id the server has not seen triggers a rate-limited re-read, and a failed re-read keeps the old keys |
| `HOGLAKE_AUTH_AUDIENCE` | the `aud` the server accepts; default `hoglake` |
| `HOGLAKE_AUTH_CLOCK_SKEW_SECONDS` | tolerance on `exp`, `nbf` and `iat`; default 60, at most 600 |
| `HOGLAKE_AUTH_PREDICATE_FIELDS` | the fields a scoped token's `prd` may name; empty means scoped tokens are refused |
| `HOGLAKE_AUTH_SIGNING_KEY` | `local` only, and required there: the server's own ES256 key, a private P-256 JWK base64url-encoded, as `hoglake token keygen` prints it. Env-only — no key file, nothing persisted. Refused under any other mode. The issuer defaults to `hoglake` under `local` |
| `HOGLAKE_HOGLITE_MIN_TOKEN_LIFETIME_SECONDS` | the least lifetime a token must have left at a hoglite backend for a long-running route there; default 300, 0 disables. See [below](#backends-that-verify-the-token-themselves) |
| `HOGLAKE_AUTH_SCOPED_MAX_LIFETIME_SECONDS` | the longest a scoped token may live, `exp − iat`; default 900; must be positive |
| `HOGLAKE_AUTH_SESSION_PROFILE` | `off` (default) or `on`: whether tokens carrying the [session profile](#session-profile-with-embedded-storage-credentials) are accepted. Off, such a token is refused as `profile_not_enabled`, never read as a plain metadata token |
| `HOGLAKE_AUTH_CLIENT_CLASSES` | comma-separated User-Agent product tokens, each counted under its own `client` label on `hoglake_auth_requests_total` instead of `other`; at most 16, lowercase, never `none` or `other`. A deployment names its own clients here, so the server knows no issuer by name |

One issuer and one key set per server, by decision: every token's `iss` must
equal `HOGLAKE_AUTH_ISSUER`. Several signing services can share one server
only by sharing that issuer identity and publishing their keys in one JWKS
under distinct `kid`s; a deployment with genuinely distinct issuers runs one
hoglake per issuer. Multi-issuer verification is not planned: one issuer per
server is what keeps a token's authority traceable to one trust decision, and
nothing in [the deployments above](#the-model-in-one-paragraph) needs more.

## The token contract

hoglake owns this contract. The test vectors that pin it, signed tokens with
their expected verification results, live in
`server/src/test/resources/oauth/contract-vectors.json`, and every issuer
conforms to them, hogtower included; an issuer that wants a new claim changes
the contract here first. The file is generated from hoglake's verifier
(`ContractVectors.kt`, `just server contract-vectors`) under a neutral issuer,
`https://hoglake.contract.test`, and each vector carries an `expect` verdict.
An issuer's suite mints each vector's `client` or `operator` input and
compares header and claims; a vector marked `mutation` is verifier-only, a
change no conforming issuer makes, which an issuer's suite skips.

### Wire format

- A compact JWS in `Authorization: Bearer`.
- `alg` is `ES256` or `RS256`; `none`, HMAC and every other algorithm are
  refused before any key is looked up. The key the `kid` names must be of the
  type the `alg` needs (an EC P-256 key for ES256, an RSA key of at least 2048
  bits for RS256), so a header cannot steer a key into the wrong verifier.
- A `kid` header is required, and must name a key in the configured JWKS. The
  JWKS may hold EC and RSA keys together; an entry that declares another
  purpose (`use` other than `sig`, or an `alg` hoglake does not verify, as
  identity providers publish for encryption) is skipped and needs no `kid`.
- `iss` must equal `HOGLAKE_AUTH_ISSUER`; `aud` must be, or contain,
  `HOGLAKE_AUTH_AUDIENCE`. A token the server will forward to a backend that
  verifies it independently (a hoglite backend, [below](#backends-that-verify-the-token-themselves))
  carries that backend's audience as well, `["hoglake", "hoglite"]`; hoglake
  checks only that its own audience is present and applies no other audience
  policy.
- `exp` is required. `nbf` and `iat` are optional; an `iat` in the future is
  refused.

### Claims

The core, which every issuer must emit:

| claim | required | meaning |
| --- | --- | --- |
| `iss`, `aud`, `sub`, `exp` | yes | as above; `sub` becomes the audit actor |
| `jti` | yes, by decision | token id, for correlating a request with a token. Required because the access log names each request's token by it, and an audit line written while a request is handled reaches the token through its `server_request_id`; an identity provider that does not emit one is fronted by a small issuer that does (every provider named in this document emits it) |
| `ten` | no; absent means `tenant` | the token kind: `tenant`, `scoped`, `operator`, [`operator_read_only`](#read-only-operators), or [`operator_read_write`](#read-write-console-operators). A token without `ten` that carries `prd` is refused rather than read as a tenant token |
| `org` | tenant and scoped, today; optional on a catalog-bound operator; forbidden on an unbound one | the tenant the token belongs to, for the audit log. On a scoped token hoglake also compares it with a namespace's org mark and refuses a namespace marked for another org as if it did not exist ([auth-tenancy.md](auth-tenancy.md) §6.2b). Required by the verifier today on tenant and scoped tokens; making it optional is tracked. On an operator token it is the binding's: a catalog-bound operator may carry it or not, and an operator token carrying `org` with no `cat` is refused as malformed, never read as fleet-wide with its org dropped |
| `cat`, or `scope` | tenant and scoped, one or both; `cat` alone on an operator, where it binds it | `cat` is `{"<catalog>": ["read", "write", …]}`: the catalogs the token may use and the scopes on each. On a tenant token an unknown scope word is dropped, not refused; a scoped token is stricter, below. `scope` is the standard form, next paragraph. On an `operator` token `cat` is the binding: the token is an operator on the catalogs it names and nothing elsewhere (below). Every bound catalog must carry `admin`, or the token is refused as malformed; a binding that names no catalog is refused. An operator token carries no `scope`; hoglake refuses one, as hoglite does |

Authorization is per catalog. The scope vocabulary is ordered,
`read < write < maintenance < admin`: `write` includes `read`, `maintenance`
(expire, compact, rehydrate, cleanup, publications) includes `write`, and
`admin` (drop the catalog) includes everything. A catalog the token does not
name answers 404, not 403, so a token cannot enumerate catalogs it may not see.
One exception: dropping a catalog placed on a hoglite backend also needs an
`operator` token. hoglite deletes a tenant only for an operator
([below](#backends-that-verify-the-token-themselves)), so a `tenant` token
with `admin` gets 403 there, before the drop fences anything.

So that standard identity providers can express the same thing, the OAuth
`scope` claim is accepted as an alternative: a space-separated string whose
`hoglake:<catalog>:<scope>` values carry the same grants as `cat`. Values that
do not start with `hoglake:` belong to other audiences and are ignored; a
`hoglake:` value that is not exactly three parts with a valid catalog name
refuses the token. When both `cat` and `scope` are present they must describe
the same grants after each has applied its own rules, or the token is
refused. One limit: a routed (`rtg`) token still needs exactly one `cat`
entry. All of this is for tenant and scoped tokens: an `operator` token
carrying `scope`, even one with only foreign values, is refused (see
[Scoped tokens, exactly](#scoped-tokens-exactly)).

Profile extensions, optional and generic. An issuer uses them when its
deployment needs them; hoglake applies them without knowing what they mean:

| claim | meaning |
| --- | --- |
| `cli` | a human-readable client name, for logs |
| `dlg` | the caller may set `author` on a commit to a name other than its own `sub` |
| `prd` | on a `scoped` token: `{"<field>": {"<value>": "read" \| "write", …}}`, or `{"<field>": {"*": …}}`. The field must be one of `HOGLAKE_AUTH_PREDICATE_FIELDS`. hoglake filters metadata by `field ∈ values` and refuses commits whose files are attributed to a value the token may not write. This is how a multi-tenant issuer narrows one catalog to one tenant; PostHog's field is `team_id` |
| `usr` | on a `scoped` token: an opaque end-user name for access logs, never used for authorization |
| `rtg` | verified placement of the single catalog the token names on a configured backend (`b`, `be`, and `t` for hoglite); mismatches answer 401 `unknown_backend`. Exception: on a Host with served namespaces, a scoped token's `rtg` naming an unknown backend is ignored; such a token can read only served namespaces and gets 404 for everything else |

### Read-only operators

Use `ten: "operator_read_only"` for a client with approved read access to all local catalogs.
This is a separate token kind, not a `scope` value on an `operator` token.
Use the normal issuer, signature, subject, token ID, and expiry.
Set `HOGLAKE_AUTH_READ_ONLY_OPERATOR_AUDIENCE` only on the intended API target.
The default is unset. An unset value disables this token kind, even in `warn`.
Use a value unique to the intended target or replica pool.
Set the token's `aud` to that value as a single string.
The verifier rejects arrays, the machine audience, and every other audience for this kind.
No other token kind can use the configured read-only operator audience.
The setting must differ from `HOGLAKE_AUTH_AUDIENCE`, `HOGLAKE_STORAGE_BROKER_AUDIENCE`, and the reserved service audiences.
Do not change the normal machine audience to enable the console.
The only optional claims are `iat`, `nbf`, and `cli`.
The verifier rejects additional claims, including `org`, `cat`, `scope`, `rtg`, delegation, predicates, and storage grants.
Keep the compact JWT at or below 8,192 bytes.
Use a short lifetime for interactive clients.

The token permits local PostgreSQL catalog listings and catalog reads.
It permits `/metrics`, `/v1/database/health`, `/v1/maintenance/status`, and `/v1/maintenance/runs` reads.
It permits the read-only partition lookup `POST`.
It does not permit other `POST` operations, `PUT`, `PATCH`, or `DELETE`.
It does not permit the table creation status `GET`. That operation can expire a pending creation.
Write, maintenance, admin, and other privileged operations return 403 `insufficient_scope`.
The default permission of an `operator` token does not change.

Hoglite does not accept this token kind.
The catalog list omits Hoglite catalogs.
On an instance with PostgreSQL, a name not found in PostgreSQL returns 404.
On an instance without PostgreSQL, catalog detail requests return 403 `insufficient_scope`.
Hoglake does not forward the token or substitute an administrator credential.
Remote schemas and dedicated read-session routes keep their separate rules.

For a console proxy, set `X-Hoglake-Auth-Profile: operator_read_only` on each authenticated console API request.
Set the header in the proxy. Do not accept a browser value.
The header requires one valid token of this kind, even on public paths and in `warn`.
Missing, invalid, scoped, or full operator tokens on these requests return 401.
The public listener and `off` mode refuse this profile.
Without the header, a token that declares this kind still does not use a `warn` bypass.
The header is essential when a missing or unreadable token cannot declare its kind.
Unmarked requests from other clients keep their existing policy.

**Mixed versions:** Older enforcing verifiers reject the unfamiliar kind.
Older `warn` and `off` servers do not enforce the profile or recognize the header.
Do not send console traffic to a mixed-version pool.
Deploy the server change first. Configure the read-only audience only on the console's API targets.
Verify every eligible API endpoint before enabling the proxy route or token issuance.
For the compatibility check, send the profile header without a bearer to `GET /v1/info`.
A server that supports the header returns 401 `invalid_request`. An old server returns 200.
Also verify a valid token works on each endpoint.
Before any server rollback, disable issuance and the proxy route. Drain the console requests before old endpoints rejoin the pool.

For local tests, set `HOGLAKE_AUTH_READ_ONLY_OPERATOR_AUDIENCE` in both the server and mint command environments.
Use `hoglake token mint --operator --scope read --ttl 60s`.
Do not specify `--catalog` or `--org` for this token.

### Read-write console operators

Use `ten: "operator_read_write"` for an interactive console operator with approved read and write access to all local PostgreSQL catalogs.
This is a separate token kind from `operator` and `operator_read_only`.
Set `HOGLAKE_AUTH_READ_WRITE_OPERATOR_AUDIENCE` only on the intended API target.
The default is unset, which disables this token kind even in `warn`.
The configured audience must differ from `HOGLAKE_AUTH_AUDIENCE`, `HOGLAKE_STORAGE_BROKER_AUDIENCE`, `HOGLAKE_AUTH_READ_ONLY_OPERATOR_AUDIENCE`, and the reserved service audiences.
A read-only token never verifies against the read-write audience, and a read-write token never verifies against the read-only audience.
It applies the same strict claim allowlist (`iss`, `aud`, `sub`, `jti`, `ten`, `cli`, `iat`, `exp`, `nbf`), single textual `aud`, and 8,192-byte token length cap as `operator_read_only`.

The token permits local PostgreSQL catalog reads, writes, maintenance, and admin routes, as well as operator endpoints (`/metrics`, `/v1/database/health`, `/v1/maintenance/status`, `/v1/maintenance/runs`).
Like `operator_read_only`, it never supplies downstream authority, omits Hoglite catalogs from listings, and refuses catalog access with 403 `insufficient_scope` on an instance without PostgreSQL.
Set `X-Hoglake-Auth-Profile: operator_read_write` in the console proxy on requests carrying this token kind.
The header enforces strict verification in every server auth mode, including `warn`, and refuses missing, invalid, or mismatched-kind tokens with 401.
The public listener and `off` mode refuse this profile.

For local tests, set `HOGLAKE_AUTH_READ_WRITE_OPERATOR_AUDIENCE` in both the server and mint command environments.
Use `hoglake token mint --operator --scope write --ttl 60s`.
Do not specify `--catalog` or `--org` for this token.

### Hoglite backend authentication

Each hoglite backend entry in `HOGLAKE_BACKENDS_FILE` configures how hoglake authenticates to the engine via its `auth` field:

| `auth` | engine mode | behavior |
| --- | --- | --- |
| `none` (default) | `HL_AUTH_MODE=off` | hoglake enforces all caller JWT and catalog/namespace authorization itself and sends no `Authorization` header to hoglite. Rely on network policy to restrict hoglite access to hoglake pods. |
| `token` | `HL_AUTH_MODE=token` | hoglake enforces all caller authorization itself and authenticates to hoglite with a shared static bearer token loaded from `bearer_token_env` or `bearer_token_file`. |
| `caller_jwt` | `HL_AUTH_MODE=enforce` | transitional compatibility mode for existing deployments whose hoglite engines still enforce caller JWTs. hoglake forwards the current request's verified JWT unchanged on generic SQL routes. |

Under `none` and `token`, a `401` or `403` from hoglite indicates a backend credential misconfiguration rather than a caller token issue, so hoglake surfaces it as `503 backend_unavailable` and clients do not retry with fresh caller JWTs.

**Rolling upgrade from `HL_AUTH_MODE=enforce`:**

1. Set `"auth": "caller_jwt"` on the backend entry in `HOGLAKE_BACKENDS_FILE` and deploy hoglake. Existing JWT-enforcing hoglite engines continue to accept forwarded caller JWTs on `/query` and `/tx`.
2. Switch hoglite to `HL_AUTH_MODE=token` (with a shared secret) or `HL_AUTH_MODE=off`, and update the backend entry in `HOGLAKE_BACKENDS_FILE` to `"auth": "token"` (with `bearer_token_env` or `bearer_token_file`) or `"auth": "none"`.

### Backends that verify the token themselves

When a hoglite backend entry uses `"auth": "caller_jwt"`, hoglake forwards the
current request's verified JWT unchanged to that backend: no credential of
hoglake's own, and no caller credential shared across requests. The backend
verifies it offline against the same JWKS, requires its own audience to be
present, and binds the request to the backend and tenant the `rtg` claim names.
The raw SQL routes refuse `scoped` tokens and any `prd` constraint.
Raw SQL cannot preserve that authority.
Ordinary reads and writes never provision a tenant or bootstrap a schema
there; only a catalog-bound `operator` request provisions or deletes. An
issuer that starts adding the backend audience to tokens it already mints
should let the older single-audience tokens expire before the backend
enforces.

hoglite's rules are stricter than hoglake's. On the catalog and store
routes, a token hoglake accepts is refused by hoglite when any of these hold.
The last column names the vectors in the
[contract vectors](../server/src/test/resources/oauth/contract-vectors.json)
whose `backend_expect` pins the rule. The header, `kid` and clock rules have
none: the vectors share one header and key, and a vector cannot set
hoglite's clock.

| rule | hoglite answers | the caller sees | vectors |
| --- | --- | --- | --- |
| `aud` is not exactly two values, hoglake's audience and `hoglite` | 401 | 403 `backend_refused_authority` | `tenant_routed_third_audience` |
| `sub` or `jti` is the empty string | 401 | 403 `backend_refused_authority` | `operator_routed_empty_sub`, `tenant_routed_empty_jti` |
| `iat` or `nbf` is present but not an integer (hoglake ignores it) | 401 | 403 `backend_refused_authority` | `tenant_routed_string_iat`, `tenant_routed_string_nbf` |
| a routed token's `org` is absent or empty (hoglake requires `org` only on tenant and scoped tokens, and accepts an empty string) | 401 | 403 `backend_refused_authority` | `operator_routed_without_org`, `tenant_routed_empty_org` |
| the header carries `b64` | 401 | 403 `backend_refused_authority` | none |
| `kid` is over 256 characters; hoglite also refuses a JWKS that holds such a key | 401 | 403 `backend_refused_authority` | none |
| `kid` names a key hoglite has not fetched yet: it refetches the JWKS at most once a minute, and retries a failed fetch after 30 s | 401 | 403 `backend_refused_authority` | none |
| `iat` or `nbf` is more than 60 s ahead of hoglite's clock; only with `HOGLAKE_AUTH_CLOCK_SKEW_SECONDS` above 60, or with hoglite's clock behind hoglake's, as hoglite's skew is fixed at 60 s | 401 | 503 `backend_unavailable` with `Retry-After` | none |
| `exp` passed more than 60 s ago; only with `HOGLAKE_AUTH_CLOCK_SKEW_SECONDS` above 60, or with hoglite's clock ahead of hoglake's | 401 | 401 `token_expired` | none |
| `ten` is absent or `scoped` | 403 | 403 `forbidden` | `tenant_routed_without_ten`, `scoped_routed` |
| the token carries `scope`, `usr` or `prd` | 403 | 403 `forbidden` | `tenant_routed_with_scope`, `tenant_routed_with_usr`, `tenant_routed_with_prd` |
| a routed token has no scope hoglite knows on it | 403 | 403 `forbidden` | none: hoglake grants such a token nothing on the catalog, so it does not reach hoglite |

The rules both apply are not in the table: `rtg` with keys other than `b`,
`be` and `t` (`tenant_routed_extra_rtg_key`), an `rtg.t` that is not a
valid tenant id, a routed token with other than one `cat` entry, and a
routed `operator` whose binding lacks `admin` (`operator_routed_without_admin`)
are refused by hoglake first. hoglite's
32 KiB token limit is not reached: hoglake's listeners refuse a request whose
headers exceed 32 KiB, so a forwarded token is always smaller. A read session
token grows with the teams and grants it carries; the limit was 8 KiB, which
refused such a token for more than a few teams with a 400 before any handler
ran.

hoglite's 401 does not say which rule failed. This mapping holds until one
of the request's transactions applies; after that, a 401 is 503
`commit_outcome_unknown` (below). hoglake answers it as 401
`token_expired` (with the bearer challenge) only when the forwarded token's
`exp` has passed, which a new token fixes. hoglake reads hoglite's clock
from the refusal's `Date` header. That is the clock of the pod that
answered, which is not always the pod that verified: a hoglite pod that
relays the request to the tenant's owner stamps its own `Date` on the
owner's 401. So hoglake judges each rule on whichever of its own clock and
the `Date` reads it more strictly. `exp` has passed when it has by hoglake's
clock, or by more than hoglite's 60 s by the `Date`. When the token's
integer `iat` or `nbf` is more than hoglite's 60 s ahead of the earlier of
the two clocks, hoglake answers 503 `backend_unavailable` with no challenge
and a `Retry-After` of the seconds until the later of the two is within
those 60 s of that clock (at most 300): hoglite admits the same token once
its clock catches up, so a client retries that token after the wait and
does not re-mint. A retry that is still early, because a later answer came
from a hoglite pod whose clock trails the first's, is answered the same way
with the rest of the wait. A wait the earlier clock overstates is longer
than needed; when another rule refused the token, the wait runs out on the
retries and the answer is then 403. A token ahead by 60 s or less is inside
hoglite's leeway, so another rule refused it. Two cases of the clock rule
are answered as 403: a token exactly 60 s ahead by the `Date`, which is
written after the verify, refused in the second before; and a token refused
by an owner whose clock trails both hoglake's and the relaying pod's, when
the token leads neither of those by more than 60 s. Any other hoglite 401 is
403 `backend_refused_authority`, with no challenge. It is not a reason to
re-mint: a new token with the same claims is refused again.
Two rows of the table pass with time. A new signing key succeeds after
hoglite's next JWKS refresh, and the answer does not tell it from the
rest. A token issued ahead of hoglite's clock succeeds once that clock
catches up, and the 503 says when.
Both are deployment faults, fixed where they arise: an issuer publishes
a key in the JWKS at least a minute before signing with it, and
`HOGLAKE_AUTH_CLOCK_SKEW_SECONDS` stays at 60 or below in front of hoglite
backends, with hoglake's and hoglite's clocks in sync, so hoglake refuses
such a token itself. A client may retry the same token after a delay; it
must not re-mint in answer to `backend_refused_authority`.

The typed scoped reads below verify under their own rules, and hoglite answers
404 for authority they do not support. Their 401 maps the same way: 401
`token_expired` for a token past its `exp`, 503 `backend_unavailable` with
the wait in `Retry-After` for one issued more than 60 s ahead of hoglite's
clock, 403 `backend_refused_authority` otherwise, never the fixed 503 an
outage gets.

hoglite verifies the token on every call, where hoglake checks it once
when the request starts, and accepts it until 60 seconds past `exp`. A
request that makes many calls can outlive its token there and fail
partway, after some of its transactions applied (#680). Two rules cover
that:

- **Refused up front.** On a hoglite catalog, a long-running route
  answers 401 `token_expired`, with `WWW-Authenticate: Bearer
  error="token_expired"`, before any backend call, when `exp + 60 - now`
  is under `HOGLAKE_HOGLITE_MIN_TOKEN_LIFETIME_SECONDS` (default 300; 0
  disables it). `now` is when hoglake verified the token, on hoglake's
  clock. The routes selected for the floor are the ones whose
  transactions grow with the catalog's backlog: `POST
  .../maintenance/expire`, `.../cleanup`, `.../compact` and
  `.../rehydrate`, `DELETE /v1/catalogs/{catalog}` and `POST
  .../uploads/schedule-expired`. Other routes can run a fixed few
  transactions, and the next rule covers them. Nothing ran, so the 401
  is safe to answer with a fresh token, which pyhoglake's
  `ClientCredentials` and the DuckDB extension do on any 401. The
  refusal is counted on `hoglake_auth_requests_total` and audited like
  any other; under `warn` it is let through, except for a scoped caller.
- **Failed midway anyway.** A 401 from hoglite after one of the
  request's transactions applied, or may have, answers 503
  `commit_outcome_unknown` naming that transaction, never 401: a client
  must not re-mint and replay a request that partly ran. A maintenance
  run answers it too, rather than 200 with a failure count. Only an
  operation that takes an `idempotency_key` is exactly-once on a retry
  with the same key; the routes above take none, so re-read the
  catalog's state before running one again.

Tune the minimum with the issuer's token lifetime. A fresh token has its
lifetime plus 60 seconds left by this reckoning, less the time from mint
to verify and any amount hoglake's clock runs ahead of the issuer's. A
scheduler minting 5-minute tokens has 60 seconds of margin against the
default 300: a hoglake clock more than that ahead of the issuer refuses
every such call, and the re-minted retry too. Lower the minimum, or mint
longer-lived tokens for maintenance.

PostgreSQL catalogs are unaffected by both.

#### Typed scoped namespace read

This operation is disabled by default.
An operator can configure one exact local namespace binding.
The binding names the catalog, backend ID, routed tenant, and namespace.
It confirms tenant isolation and support at every eligible owner.
It requires enforced authentication with mounted public JWKS.
It cannot coexist with served namespace configuration.
The bound namespace cannot be a reserved or remote schema name.
A `read_session` binding has one exception, described in "Dedicated read verification".

The caller uses `GET /v1/catalogs/{catalog}/namespaces/{namespace}`.
The request has no body or query parameters.
The server sends the original verified bearer to the configured backend.
The backend operation is `GET /v1/t/{tenant}/metadata/v1/catalogs/{catalog}/namespaces/{namespace}`.
The backend verifies that bearer independently.
These routes do not accept embedded storage credentials by default.
The isolated fixture below is the only exception.

The existing owner reads the catalog identity and live namespace in one read view.
It requires catalog READ authority and permission for the stored containment field and value.
The namespace name grants no authority.
A successful JSON response contains `namespace_id`, `name`, and `containment`.
The `containment` object contains `field` and `value`.
An absent or unauthorized namespace returns `404` with `{"code":"not_found"}` on the backend route.

The backend request target and response each have a 4 KiB limit.
The compact JWT has a 64 KiB limit.
The server uses at most 5 seconds for the backend call and response validation.
A backend may forward once to a configured live owner.
An unsupported backend response does not trigger an SQL fallback.
This operation never acquires a tenant or initializes a schema.

### Session profile with embedded storage credentials

#### Dedicated read verification

A separate read verifier takes an explicit profile identifier from the receiver.
It does not accept `storage-session`.
It requires ES256 with mounted keys.
It requires exactly `trino-session`, `hoglake-session`, and `hoglite-session` in `aud`.
The ordinary verifier refuses these audiences.

Enable this verifier with `HOGLAKE_READ_SESSION_PROFILE` and `HOGLAKE_READ_SESSION_REMOTE_TARGETS`.
Set `HOGLAKE_READ_SESSION_PROFILE` to the profile identifier.
Set `HOGLAKE_READ_SESSION_REMOTE_TARGETS` to two distinct comma-separated target IDs.
Configure `HOGLAKE_AUTH_MODE=enforce`, file JWKS, and `team_id` as the only predicate field.
One server may keep `warn`: a Host with `HOGLAKE_PUBLIC_PORT`, no Hoglite backend and the relay `off`. Its API listener then never selects the read verifier; only its public listener does, which always enforces.
The server also needs a Hoglite backend, or served namespaces (a Host, see "Read sessions on a remote schema").

The API listener accepts dedicated read tokens on namespace GET, table GET, and pinned scan GET routes.
It routes any non-reserved catalog, any non-reserved local namespace, and any table from the signed JWT.
Reserved mounts and reserved namespaces keep the ordinary verifier on ordinary routes.
The one exception is a remote schema's four relayed routes, described in "Read sessions on a remote schema".
Ordinary tokens keep the ordinary verifier on all ordinary routes.

#### Local-only routes

A dedicated client accesses local objects through local-only routes under `/v1/local-only`:

- `GET /v1/local-only/catalogs/{catalog}/namespaces` (optional `?after=<name>`)
- `POST /v1/local-only/catalogs/{catalog}/namespaces` (writable session only)
- `GET /v1/local-only/catalogs/{catalog}/namespaces/{namespace}`
- `DELETE /v1/local-only/catalogs/{catalog}/namespaces/{namespace}` (writable session only)
- `GET /v1/local-only/catalogs/{catalog}/namespaces/{namespace}/tables` (optional `?after=<name>`)
- `POST /v1/local-only/catalogs/{catalog}/namespaces/{namespace}/tables` (writable session only)
- `GET /v1/local-only/catalogs/{catalog}/namespaces/{namespace}/tables/{table}`
- `DELETE /v1/local-only/catalogs/{catalog}/namespaces/{namespace}/tables/{table}` (writable session only)
- `GET /v1/local-only/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/scan`
- `POST /v1/local-only/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/commit` (writable session only; every committed data file and deletion vector URI is verified against the session's primary-catalog write grant before forwarding)

List routes return paginated objects (`{"namespaces": [...], "next_after": "..."}` and `{"namespace_id": ..., "namespace": ..., "tables": [...], "next_after": "..."}`), with reserved namespaces filtered out before responding.
Drop routes accept optional identity-fencing queries (`?namespace_id=` on namespace drop and `?table_uuid=` on table drop).
A request on these routes always uses the dedicated verifier and executes inside hoglake over the routed Hoglite backend's generic SQL API (`/query` and `/tx`), using the backend's configured database credential (`auth: "token"` or `auth: "none"`; `auth: "caller_jwt"` is rejected at startup when `HOGLAKE_READ_SESSION_PROFILE` is set).
It never forwards the caller JWT to Hoglite, and never reaches a remote schema relay, a mount, or a legacy store.
The server never redirects or rewrites it to an ordinary route.

The routes answer as follows:

- A listener without `HOGLAKE_READ_SESSION_PROFILE` answers `501`. So does the public listener, with or without the profile, and `HOGLAKE_AUTH_MODE=off`.
- Another path under `/v1/local-only` answers `422`.
- A disallowed method on a valid route answers `405` with the route's `Allow` header.
- A missing or refused token answers `401`.
- A backend database credential failure (`401`/`403` from Hoglite under `auth: "token"` or `auth: "none"`) maps to `503` `backend_unavailable` rather than leaking backend auth state to the caller.
- A verified session that names an unentitled catalog, a reserved mount, or a reserved namespace (including a remote schema) answers `404`. The server does not query Hoglite.
- An eligible local namespace, table, view, or scan is authorized against persisted namespace containment in the same read snapshot or atomic write transaction. An absent or unauthorized object is `404`.

The `501`, `422`, and `405` answers do not carry a marker.
Every other answer carries the response header `X-Hoglake-Local-Only: true`.
A server that predates these routes treats them as unknown paths.
It cannot match them to an ordinary route, so it cannot relay them.
Its answer does not carry the marker.
A client reads a `404` as absence only when the marker is present.
It must refuse every other answer without the marker.

Hoglake enforces all caller-session authorization, containment, writable-session admission, and primary-catalog storage prefix checks itself before issuing generic SQL to Hoglite.
It does not fall back to another backend after a refusal.
The public listener never selects the dedicated verifier, except on the four routes of a served namespace ("Read sessions on a remote schema").
PostgreSQL catalogs do not support this path.

Table GET allows omitted `totals` or `totals=false`, sets `Cache-Control: no-store`, and omits totals.
Scan GET requires canonical `snapshot` and `table_uuid` query parameters.
Hoglake checks every returned data file and deletion vector path against verified primary-catalog storage grants.
It refuses any out-of-grant or malformed path with a redacted `403`.

The read scope covers one primary catalog with a Hoglite placement.
It requires between 1 and 200 explicit positive-integer teams in `prd.team_id` with a uniform scope (`"read"` for read-only sessions, `"write"` for writable sessions; wildcards and empty maps are refused).
The token carries generation `1`, a session identifier, and a finite session deadline.
Require `nbf <= iat < exp <= aws.expires_at <= session_deadline`.
Clock skew does not extend AWS expiry.

Each storage grant binds the catalog, target, bucket, region, and its allowed S3 actions.
It carries either a literal `object_key` or a slash-terminated `prefix`.
The verifier rejects overlaps and repeated grants.
The manifest grant names one literal object for the routed tenant and allows only `s3:GetObject`.
Its key ends with `/<shard>/t/<routed-tenant>/manifest`, without an extension.
The shard is the two-digit lowercase hexadecimal result of FNV-1a 32-bit modulo 256 on the full routed tenant.
Two configured remote targets bind the read-only `team` family and allow only `s3:GetObject`.
The verifier does not retain or log the AWS credentials.

#### Writable local sessions

A dedicated session (`purpose: "user-session"`) is either **read-only** or **writable**.
The verifier enforces strict coupling across `cat`, `prd`, and primary-catalog storage grants so half-writable tokens are always refused (`invalid_token`):

- **Read-only session:** `cat.<primary_catalog>` is `["read"]`, every entry in `prd.team_id` is `"read"`, and every primary-catalog storage grant allows only `["s3:GetObject"]`.
- **Writable session:** `cat.<primary_catalog>` is `["read", "write"]` (sorted), every entry in `prd.team_id` is `"write"`, and every primary-catalog storage grant is a slash-terminated `prefix` whose `actions` are exactly `["s3:AbortMultipartUpload", "s3:GetObject", "s3:ListMultipartUploadParts", "s3:PutObject"]` (sorted; never `s3:DeleteObject`, `s3:ListBucket`, or a literal `object_key`).
  The issuer must derive the primary-catalog write prefixes from trusted catalog placement so both the signed write grants and the effective S3 session policy stay strictly within the data prefixes authorized for the session.
  The effective S3 session policy must also enforce conditional create-only writes (`s3:if-none-match: "*"` for both `PutObject` and `CompleteMultipartUpload`, while allowing `CreateMultipartUpload` and `UploadPart`) so embedded credentials cannot overwrite existing snapshot objects.
  Because writable sessions reuse the existing profile version and audiences, an issuer must enable writable-session minting only after all downstream verifiers (the Client, its backend owner, and any remote Host) accept the writable form.
- **Always read-only:** `remote_schemas` stays `{"team": ["read"]}`, the manifest grant stays a literal `object_key` with `["s3:GetObject"]`, and all remote target grants (one or more per configured remote target, sorted and non-overlapping) stay `["s3:GetObject"]`.

Both read-only and writable sessions are admitted on the local-only read routes and on the four relayed or served remote `GET` routes.
On a remote `GET` route, a writable session's `prd.team_id.<team_id>: "write"` satisfies read-only authority for `team_<team_id>` and grants no write permission.
Note: because the relay forwards the caller's original `Authorization` header unchanged, the Host must be in the same trust boundary as the Client for the session's embedded credentials.
Local-only write routes (`POST` and `DELETE`) require a writable session and refuse a read-only session with `403`.

The [signed read session vectors](../server/src/test/resources/oauth/read-session-vectors.json)
give the expected verdict for each verifier.
Their keys and credentials are fictional.
Run `just server contract-vectors` to regenerate the file.

#### Read sessions on a remote schema

**Status: the Client side and the Host side are built. The reader's check is PROPOSED.**
A Client with `HOGLAKE_READ_SESSION_PROFILE` and `HOGLAKE_READ_SESSION_RELAY=on` relays a dedicated read session as described below.
`HOGLAKE_READ_SESSION_RELAY` is `off` by default; `on` needs the profile and a remote schema in `HOGLAKE_MOUNT_HOSTS_FILE`, or the server does not start.
A Host with `HOGLAKE_READ_SESSION_PROFILE` and served namespaces accepts one as described below. A Host without the profile refuses it with its ordinary verifier.
The `relay` list in the read session vectors pins the caller rule.

A read session already names the read-only `team` family in `remote_schemas` and one team in `prd`.
This section lets it read that team schema through the relay, with the same bytes.
It adds no claim and changes no claim.

**On the Client** ([auth-tenancy.md §6.5c](auth-tenancy.md#65c-remote-schemas-on-the-client)):

- The API listener selects the dedicated read verifier for a token with the dedicated audiences on the four relayed `GET` routes of a namespace that a remote schema entry covers, in a catalog this server holds. The four routes are the namespace, its table list, a table, and a scan.
- The caller rule is the one of §6.5c, unchanged. The caller is `scoped`. Its `cat` allows `read` on the catalog in the request path, so a session for one catalog never relays a request that names another. It holds the schema through the `team` family entry and its `prd`.
- The catalog is checked first, as on every route: a session whose `cat` does not name the catalog in the path gets that check's `404` for the catalog, and the namespace is never looked at. Every later failure is the `404` of a missing namespace. In both cases nothing is sent to the Host.
- A verified read session resolves such a namespace to the remote schema only. It never resolves it to a local store, a served namespace, or a mount.
- The server forwards the original `Authorization` header, as it does for every relayed request. It does not mint, exchange, or retry with another token.
- Every other route keeps its verifier. The ordinary verifier still refuses the dedicated audiences. The local-only routes still never relay.
- A request with more than one `Authorization` header is refused before it is verified, as on the local read routes.
- A Client with the relay `off` is unchanged: the ordinary verifier refuses the token on these routes.

**On the Host** ([auth-tenancy.md §6.5d](auth-tenancy.md#65d-served-namespaces-on-the-host)):

- A server with served namespaces may enable the dedicated read verifier. This lifts the boot refusal that keeps the two apart.
- A server that only serves namespaces enables it without a Hoglite backend. It ignores `rtg` on a served route, as it does for a `storage-session` token.
- Both listeners of such a server select the verifier this way: the API listener and the public listener. On the public listener nothing else selects it: no local read, no relay and no local-only route.
- A served family's names, in any letter case and with any leading zeros, are never a local read on such a server.
- The listener that receives relayed requests selects the dedicated read verifier for a token with the dedicated audiences on the same four routes of a served namespace, and on no other route. Where that is the public listener, this is the one exception to "the public listener never selects the dedicated verifier".
- The caller rule is the one of §6.5d, unchanged, in the same order: the catalog, the schema, the namespace's mark with the caller's `org`, then the caller's `prd`.
- The verifier requires both configured remote targets among the grants, as it does on the Client.
- Scan `GET` requires canonical `snapshot` and `table_uuid` query parameters for a read session, as the local scan does. The Host checks both against the table it resolves for the scan and answers `404` when either differs. A table that starts to shadow another of the same name between the table lookup and the scan is therefore refused, not read.
- The Host checks every data file and deletion vector path of a scan answer against the grants of the two remote targets before evaluating the `column_stats` entry cap or reading column statistics. It refuses an out-of-grant or malformed path with a redacted `403`, as the local scan does for the primary-catalog grants.
- Beside canonical `snapshot` and `table_uuid` (each once), a served read-session scan optionally accepts `include` (`column_stats`, `split_offsets`) and `stats_fields` (canonical positive field ids, only when `include` names `column_stats`), unioning repeated occurrences and comma-separated lists as ordinary `planScan` does (with literal commas and no whitespace or percent-encoding). Unknown `include` values and `stats_fields` without `include=column_stats` answer `422`; any other parameter key or malformed/non-canonical value answers `400`. The Client validates the original raw query on the dedicated read-session relay path before forwarding, so the relay never normalizes `%2C` or drops route-named query keys. Local-only scans still accept only `snapshot` and `table_uuid`.
- Namespace `GET` and the table list take no query for a read session. `snapshot`, `at_timestamp` and every other parameter is refused with `400`, before anything is read: a read session lists the current state only.
- Table `GET` and the table list omit row totals for a read session, and table `GET` allows only an omitted `totals` or `totals=false`, as the local table route does. Totals are computed before any grant check, so they are not given to a caller whose files are checked.
- A table list entry for a read session carries `name`, `table_uuid`, and `comment` and `earliest_snapshot_id` when set. It has none of the count and size fields.
- The four answers carry `Cache-Control: no-store`. A Client sets the header again on the answer it relays to a read session.
- The Host never uses the embedded credentials.

**The reader** opens files with the embedded credentials, so it applies the same path check itself.
It checks every data file and deletion vector of a scan against the grants of the two remote targets before a split contributes rows or counts.
A count answered from metadata is included: the check does not wait for a file to be opened.
The reader derives a count only from the files of a grant-checked scan, never from a table's totals.

Open points, to settle in review of this section:

- Whether the Host path check above is required, or whether the reader's check and the storage policy are enough. This section requires it.
- A Host that serves published tables beside a source catalog needs one remote target for each storage root. The verifier takes exactly two targets today.

The `relay` list of the [signed read session vectors](../server/src/test/resources/oauth/read-session-vectors.json) gives one verified session, a requested catalog and namespace, and the answer of the caller rule: `relay` or `not_found`.
It covers the held team, another team, another catalog with the same organization and team, non-canonical spellings, and names outside the family.

#### Experimental profile

**Status: PROPOSED, experimental, off by default.** A query engine that runs
one user's work across many processes (a coordinator, its workers, hoglake, a
backend that verifies the token itself) wants ONE token to carry both the
metadata grants and the storage credentials the user's work needs, so that
every process verifies the same bytes offline and none of them holds a
standing cloud identity. This profile is how such a token is spelled; hoglake
owns it the way it owns the rest of the contract, so an issuer that mints it
conforms to this section and to `server/src/test/resources/oauth/session-profile-vectors.json`
(generated here, like the contract vectors; verified with the profile on).
The verifier's half is built, and so is the Client side of remote schemas
([auth-tenancy.md §6.5c](auth-tenancy.md#65c-remote-schemas-on-the-client)),
which serves a schema the token names only to a `scoped` token.

What the server does with such a token is deliberately small. It verifies the
profile's shape, records the read-only remote schemas the token authorizes,
and forwards the exact bytes to any backend that verifies the token itself
(above). **It never uses the embedded credentials**: it does not read them
into the caller, log them, or echo them in a refusal — every refusal names a
claim, never a value. The server's own jobs keep getting storage through the
[storage credential provider](#storage-credentials).

A token carries the profile when it carries any of `profile`, `aws`,
`primary_catalog` or `remote_schemas`. Then, with `HOGLAKE_AUTH_SESSION_PROFILE=on`,
it must carry all of the following, or it is refused (`invalid_token`):

| claim | meaning |
| --- | --- |
| `profile` | the marker that selects this parser: exactly `storage-session`. A credential object without it is a token nobody declared the meaning of |
| `version` | exactly `1`; an unknown version is refused, never parsed as the one the server knows |
| `purpose` | exactly `user-session`; this profile is for a caller's own work, so an `operator` token may not carry it |
| `primary_catalog` | the one catalog the session is about; it must be the single key of the `cat` object as written — a second `cat` entry refuses the token even when a plain tenant token would have dropped its unknown scope words, and the `scope` spelling alone does not carry the profile. A routed token (`rtg`) routes only this catalog |
| `remote_schemas` | optional: `{"<schema>": ["read"], …}`, at most 16, names valid identifiers. The read-only schemas of the primary catalog this session may use, served from another hoglake deployment that verifies the same token. Read-only by construction and parsed strictly: any other word, a non-string entry, a non-array value or an empty list refuses the token; nothing is dropped. The key `team` is the **team family entry**, not a schema named `team`: `{"team": ["read"]}` grants every schema `team_<id>` (`team_` and the decimal id, no leading zeros) whose id the token's `prd.team_id` holds, at any scope, or every team with `*`. The family grants read only, counts toward the 16, and may sit beside per-name entries. Team schemas are meant to be granted by this entry; a per-name `team_<id>` entry still works and names that one schema without a `prd` check on the Client; a deployment that shows a schema under another name maps that name to the published one before it checks the claim (a team schema has no alias) |
| `aws` | the credential bundle: non-empty strings `access_key_id`, `secret_access_key`, `session_token`, `region`, and integer `expires_at`. The token may not outlive its credentials: `exp ≤ aws.expires_at` |
| `sid`, `generation`, `session_deadline`, `grants` | optional, for the engine that refreshes the session: a non-empty string, a positive integer, integer seconds with `aws.expires_at ≤ session_deadline`, and an array. The server checks their types and the ordering, nothing more |

Everything else about the token is the ordinary contract: `ten`, `org`,
`cat`/`scope`, `prd` (with its lifetime cap), `rtg` and the audiences all
apply unchanged, and the profile is checked after them. A deployment that
wants a distinct audience for session tokens sets `HOGLAKE_AUTH_AUDIENCE`
accordingly; the verifier does not special-case one.

With the profile `off`, a token carrying any of its claims is refused as
`profile_not_enabled`, and that check runs before every other claim rule so
the reason is never shadowed — never accepted as a plain metadata token, because an
older or unconfigured hoglake granting on a token whose other half it does
not understand is the same widening the strict `prd` rule exists to prevent.
`hoglake_auth_session_profile_total{outcome}` counts `accepted`,
`refused_disabled` and `refused_invalid`.

### Scoped tokens, exactly

A `scoped` token is a tenant token narrowed to some values of a field, and the
verifier is strict about it. An issuer that wants its scoped tokens accepted
must emit all of the following:

- an integer `iat`, and `exp − iat` at most `HOGLAKE_AUTH_SCOPED_MAX_LIFETIME_SECONDS`
  (default 900; an issuer that mints longer-lived scoped tokens must raise it);
- a non-empty `cat` (or `scope`) whose scopes are only `read` or `write`; any
  other scope word refuses the token rather than being dropped;
- a `prd` object naming **exactly** the server's `HOGLAKE_AUTH_PREDICATE_FIELDS`,
  no more and no fewer. A server with no predicate fields refuses every scoped
  token;
- for each field, a non-empty object of at most 200 entries whose keys are
  canonical decimal ids that fit a signed 64-bit integer, each mapped to `read`
  or `write`; or the single key `*`. `*` may not be mixed with values.

A refusal names its reason in `WWW-Authenticate` (`missing_claim`,
`invalid_predicate`, …).

An `operator` token without `cat` is fleet-wide: it bypasses
per-catalog checks and may create catalogs, manage containment, and read
operator-only routes. An `operator` token with `cat` (and so every
routed one, since `rtg` needs exactly one `cat` entry) is **bound** to the
catalogs it names: on them it is an operator, holding every scope, containment
included; every other catalog answers 404 as it does for a tenant; `POST
/v1/catalogs` creates only a catalog it names (another name is the same 404,
checked before the name itself, so a reserved name it does not hold is a 404
too, never the reserved name's 422), and its refusal for a `data_path` that
overlaps another catalog's names that catalog and its `data_path` only when
the token names that catalog too; the catalog listing shows its own; and the
fleet routes (`/metrics`,
`/v1/database/health`, `/v1/maintenance/status` and `/runs`, the debug
surface) answer 403. Because a bound operator holds every scope on its
catalog whatever the words say, the binding must grant `admin` on every
catalog it names: `{"lake": ["read"]}` on an operator token is refused as
`invalid_token` (malformed), never read as a reader and never as an operator.
An operator token carries no `scope`; hoglake refuses one, as hoglite does:
any `scope`, whatever its value (empty, foreign values only, or `hoglake:`
grants), refuses an operator token as `invalid_token` (malformed), with or
without `cat`. An unbound
operator token must not carry `org` either: `org` names the tenant a binding
acts for, so an operator token with `org` but no `cat` is refused as
`invalid_token` rather than read as fleet-wide with its org dropped. This is
the binding hoglite enforces (an unbound operator is one with neither `cat`
nor `org`; a routed operator's `cat` must say `admin`), enforced in hoglake
too. Operator tokens are therefore only as safe as the keys in
the JWKS: whoever can sign with them is an operator.

### Append-only table tokens

**Status: Implemented** (PostgreSQL catalogs; `rtg` is refused beside `tab`).
An append-only table token is for a stream writer that appends to named tables
and should hold nothing else: without it, the narrowest grant that commits is
`write` on the whole catalog, which also drops, truncates and alters every table
in it, and a `scoped` token narrows only to contained namespaces
([auth-tenancy.md](auth-tenancy.md) §6.2a), not to a table.

**A boundary only under `enforce`.** The rules below bind a token that
verifies. A missing or refused credential leaves no caller
(`AuthPlugin.kt:425`); under `warn` the request is then served anonymously,
with the body's `author` taken as given, and under `off` no caller is
resolved at all. So under `warn` or `off` there is no boundary whatever the
token says: a writer that sends a refused token, or none, can drop the table.
`enforce` (or `local`) on every listener and replica serving the catalog is
the prerequisite. Keying `warn` on the caller (a `tab` present, as
`requiresEnforcement` does for `SCOPED`, `Caller.kt:107`) buys only that a
*verified* `tab` caller is refused in `warn` as in `enforce`.

**Claims.** A `tenant` token (`ten` absent or `tenant`) may carry:

```jsonc
"cat": { "lake": ["append"] },
"tab": { "lake": ["<table_uuid>", "…"] }
```

- `append` is a scope word ordered `read < append < write`: it satisfies
  `read`, and `write`, `maintenance` and `admin` satisfy it.
- `tab` is `{"<catalog>": [<table_uuid>, …]}`: the claim
  [auth-tenancy.md](auth-tenancy.md) §6.2 reserved, but keyed by uuid
  (decision below). Parsed strictly: an object; each value 1 to 200 distinct canonical
  lowercase UUIDs, with at most 200 total entries across all catalogs in one token
  (~11 KiB on-wire JWT header after base64url encoding, claims, and signature). A 201st entry refuses the token; a grant is never
  truncated. 200 is a stream writer's handful, not §6.2's table ACL of
  thousands: a writer that needs more holds `write`.
- The pairing is checked on the grants as `grants` reconciles them
  (`JwtVerifier.kt:809`), not on `cat` alone: a token with `tab` or `append`
  anywhere must hold `append`, alone, in **every** catalog it grants, and a
  `tab` entry for exactly those catalogs. So `tab: {}`, `append` without a
  `tab` entry, a `tab` key for a catalog without `append`, and `append` in one
  catalog beside `read` in another all refuse the token (`invalid_token`), as
  does `tab` on a `scoped`, `operator` or console-operator token, or beside
  `scope`, `rtg`, `prd` or the session profile. `dlg`, `cli` and `org` apply
  unchanged.
- An integer `iat`, and `exp − iat` at most `HOGLAKE_AUTH_SCOPED_MAX_LIFETIME_SECONDS`.
- Not via the OAuth `scope` claim. `scopeClaim` reads a tenant's words with
  `Scope.fromWire` (`JwtVerifier.kt:793`), so adding `Scope.APPEND` alone
  would make `hoglake:lake:append` a catalog-wide grant. It refuses `append`
  as malformed instead, and the pairing rule runs on the reconciled grants.
  So an issuer that can emit only a `scope` string (most hosted identity
  providers) cannot mint these tokens; accepting `tab` beside a `scope` grant
  would not help it, as it cannot emit `tab` either. If one must, the
  extension is a four-part `hoglake:<catalog>:append:<table_uuid>`, which
  today's verifier refuses as malformed (`JwtVerifier.kt:779`).

**Name or uuid.** `tab` is keyed on canonical lowercase `table_uuid`, as §10.3
specifies, so a grant never survives a drop and recreate. A name-keyed grant
would follow the name after a recreate or `rename_table`, and ASCII case folding
with legacy fold-equal pairs (`NameResolution.kt:65`) would let a folded
membership test grant one table and serve another. A uuid grant checks the
resolved identity and survives a rename. The issuer resolves names to uuids at
mint time (a table `GET` returns `table_uuid`) and re-mints after a recreate.

**Authorization is on the resolved table.** A read resolves the requested name
as it does today, at its pinned snapshot or timestamp or at head, and is
allowed only when the resolved `table_uuid` is in `tab`, else 404 worded as a
missing table; so a pinned read of an older incarnation, or of a fold-equal
sibling, is refused. A commit is checked in step 3 below.

**Routes.** A `tab` caller is decided by an allowlist like
`AuthPolicy.SCOPED_ROUTES` (`AuthPolicy.kt:566`), run before the scope check,
which `append` passes on every `read` route and an `AUTHENTICATED` one
(`AuthPolicy.kt:481`). An unlisted route, one added later included, answers
403 `forbidden` (`InsufficientScope` maps to `HoglakeException.Forbidden`,
`ErrorMapping.kt:217`; `insufficient_scope` is the read-only operator's).

| route | answer |
| --- | --- |
| `GET /v1/catalogs`, `GET /v1/catalogs/{c}` | allowed (filtered by `cat`; `CatalogDto` names no tables) |
| `GET …/namespaces/{ns}/tables/{t}` and its `scan`, `files`, `files/{id}/stats`, `partitions`, `partitions/values`, `changes` | allowed on a resolved table in `tab`; otherwise 404 |
| `POST …/tables/{t}/partitions/lookup` | the same; a read-only `POST` (`AuthPolicy.kt:245`) |
| `POST …/commit`, `POST …/commit/prepared` | allowed after the commit check below |
| every other route (listings, snapshots, export, DDL, views, options, table creations, uploads, other commit routes, receipts, consumers, publications, maintenance) | 403 `forbidden` |

The two commit routes' requirement drops from `write` to `append`
(`AuthPolicy.kt:285-286`); otherwise the plugin, and then the store
entitlement (`forCatalog` → `storeRefusal`, `StoreEntitlement.kt:125`),
refuse every append commit with 403 before the body is read. `write` and
above satisfy `append`, so no other caller changes.

**The commit check.** Both routes parse `CommitRequestDto` (`Dto.kt:547`)
strictly (`WireJson.kt:84`): `appends`, `deletes`, `read_snapshot`, `author`,
`message`, `idempotency_key`, and `expected_table_uuid` per entry; no schema,
spec, `file_ends` (`Routes.kt:712`) or compaction marker. For a `tab` caller,
in order:

1. **Body, before any read** (`receiveCommit`, beside
   `requireScopedNamespaces`, `Routes.kt:1286`): `deletes` empty, else 403
   `forbidden`; every `appends[]` entry carries an `expected_table_uuid` in
   `tab`, else 404. A token cannot replay a receipt for a body it could not send.
2. **Receipt** (`CommitService.kt:650`, under the lock): a matching receipt
   replays as today. Its first call recorded every path in the payload, so a
   path check before this would refuse a legitimate retry.
3. **A new commit only**, after resolution at head under the lock: the
   resolved table must be the entry's uuid, else today's 409
   `table_recreated` (the caller held that uuid, so its loss discloses
   nothing); then the path checks below, before anything is written.

**What a commit can register.** Verified: a plain append may register any
path under `data_path` (`CommitService.kt:1534`), one another table's row
names included ("duplicate paths … stay legal", `CommitService.kt:1035`);
only a replacement refuses a recorded path (`CommitService.kt:1008`). A
recorded-path refusal (422, as replacements answer) stops an append token
publishing another table's files into its own, but a row lookup does not
prove an object is this table's: one no row names (another writer's
uncommitted upload, an orphan) can still be registered, and is queued for
deletion when this table's row ends. So **positive ownership is a
prerequisite**, one of:

- a writer-owned prefix per table, enforced by the object store's own
  permissions, the commit refusing a `tab` caller's path outside it; or
- a table-bound upload claim: an active `hog_upload` claim made for this
  table by this subject, settled by the commit, which also gives the path the
  serializer against a removal-queue insert a claimless path lacks
  (`CommitService.kt:197`).

The recorded-path refusal stays beside either, in step 3.

**Older verifiers, verified.** Today `Scope.parseAll` drops an unknown word
(`Scope.kt:67`), `tenantCat` drops a catalog left with none
(`JwtVerifier.kt:691`), a tenant token left with no catalog is refused
`missing_claim` (`JwtVerifier.kt:825`), and `tab` is ignored. Because every
catalog on a `tab` token is `append` and `scope` is forbidden beside it, an
older replica refuses the token. A mixed token (`append` on `lake`, `read`
on `other`) would verify there as an `other` reader that skips the allowlist
even under `enforce`, so it is refused here and never minted. The rules:

1. A claim that narrows authority must never be readable by an older
   verifier as the authority it narrows: `tab` rides only on `append`, in
   every catalog of its token, and a verifier that knows `tab` refuses one it
   cannot fully parse. §6.2's "without a version bump" holds only so.
2. No token shape makes an older replica a boundary, `crit` included
   (refused, `Jwt.kt:204`, and served anonymously under `warn`). Every replica
   serving the catalog runs the new verifier, in `enforce`, before the first
   append token is minted, and a rollback waits until the latest issued `exp`
   plus the largest configured skew (`exp + skewSeconds`, `JwtVerifier.kt:488`,
   up to 600 s), not the lifetime cap alone.
3. A hoglite backend verifies tokens itself; whether it drops `append` is
   to verify, which is why `rtg` is refused beside `tab` here.

**Schema evolution.** The token cannot alter (403); stats naming an unknown
field id are a 422 (`CommitService.kt:2181`); extra footer columns in a
deferred-stats file are to verify. A `write` credential adds columns first;
the writer holds the batch meanwhile.

**Errors and audit.** No new reasons. The `auth_refused` line
(`countRefusal`, `AuthPlugin.kt:821`) records the exception's message, route
and listener, which name no table today; the new refusals' messages name the
requested `namespace.table` or uuid (and `deletes`, when that is why) and pass
an `at=` (`append_body`, `append_table`, `append_path`) as `StoreEntitlement`
does. A verifier refusal stays `token refused`.

**Vectors** in `contract-vectors.json`, generated by `ContractVectors.kt`
(`just server contract-vectors`): `tenant_append_table` (accept); refused
`invalid_token`: `tab` beside `write`, `tab` without `append`, `append`
without `tab`, `tab: {}`, a `tab` key without `append`, `append` beside
`read` in another catalog, `tab` on a `scoped` token, `tab` with `rtg` or
`scope`, a malformed or 201-entry `tab`, `hoglake:lake:append` in `scope`.

Implementation checklist:

- [x] `Scope.APPEND`; `Caller.tables`; strict `tab` and the pairing rules on
  the reconciled grants in `JwtVerifier`; `scopeClaim` refuses `append`.
- [x] Commit routes' requirement `write` → `append`; the `tab` allowlist in
  `AuthPolicy` ahead of the scope check (lookup as `POST`) with a totality
  test like `SCOPED_ROUTES`'; `warn` keyed on the caller.
- [x] Resolved-identity checks on reads (at their snapshot) and commits;
  `expected_table_uuid` mandatory; body before the receipt, recorded-path and
  per-table prefix ownership (`<data_path>/data/<namespace>/<table>/`) checks
  after it.
- [x] Refusal messages naming the table; the `at=` tags.
- [x] `hoglake token mint` (`TokenCommand.kt`): a `--table` flag and its
  rules; `--catalog <name>=append` without `--table` is refused.
- [x] `openapi/hoglake.yaml` (`TokenScope`, the nesting prose); the vectors,
  through `ContractVectors.kt`; verifier unit tests for every token above.
- [x] HTTP tests per mode (`enforce` and `warn`).
- [ ] Hoglite: refuse, or implement, before `rtg` is allowed with `tab`.

Settled decisions:

- **`tab` keys:** Canonical lowercase `table_uuid` strings, 1 to 200 distinct
  entries per catalog and at most 200 total entries across all catalogs (~11 KiB
  on-wire JWT header after base64url encoding, claims, and signature), never truncated.
- **Positive path ownership:** Every appended path must stay under
  `<namespaceRoot>/<storedTable>/` (where `<namespaceRoot>` is
  `${dataPath}/data/<storedNamespace>/` or, for an org-marked contained
  namespace, `${dataPath}/org_id=<org>/<field>=<value>/`, exact stored spelling
  resolved under the commit lock), in addition to the recorded-path refusal
  against both `hog_data_file` and `hog_delete_file`.
- **Commit routes:** `POST /v1/catalogs/{c}/commit` and
  `POST /v1/catalogs/{c}/commit/prepared` only.

Open questions (deferred):

- `/commit/uploads` and `/commit/transaction` with appends only, for `tab`
  callers.
- Catalog-wide `append` without `tab`.

### Errors

- `401` with `WWW-Authenticate: Bearer error=<reason>` for a missing, malformed,
  expired, mis-issued or mis-signed token, or one carrying the session profile
  where it is off (`profile_not_enabled`). The reason strings are part of the
  contract; clients branch on them.
- `403` for a scope shortfall on a catalog the token can see.
- `403` `backend_refused_authority` (no `WWW-Authenticate`) when a backend that
  verifies the token itself refuses a token hoglake accepted; see
  [Backends that verify the token themselves](#backends-that-verify-the-token-themselves).
  Do not re-mint.
- `503` `backend_unavailable` with `Retry-After` (no `WWW-Authenticate`) when
  such a backend refuses a token hoglake accepted whose `iat` or `nbf` is more
  than 60 s ahead of the backend's clock. Retry the same token after
  `Retry-After`; do not re-mint.
- `404` for a catalog the token cannot see.

## What hoglake does not do

- **Issue tokens on the request path.** There is no `/oauth/token` here. The
  planned local issuer is an offline command, not an endpoint.
- **Call anything to authorize.** No introspection, no callback to the issuer,
  no policy service. A compromised hoglake can serve the catalogs it was already
  allowed to serve and nothing more.
- **Hold users or passwords.** Authorization is carried by the token.
- **Vend storage credentials.** See the next section: it may *fetch* them for
  its own jobs, through a configured provider, but never hands any out.

## Storage credentials

hoglake authorizes *metadata*. Reading and writing the parquet is between the
client and the object store, and the client brings its own credentials for it:
static keys, an instance or pod identity, or short-lived credentials its issuer
handed it.

The server's own jobs, the hydrator, compaction, snapshot expiry, quarantine and
cleanup, get their storage credentials from a **storage credential provider**,
chosen per deployment:

| provider | how the server's jobs get S3 credentials |
| --- | --- |
| `ambient` (default) | the SDK's default chain: a pod identity in Kubernetes, an instance profile, or the environment |
| `static` | `HOGLAKE_S3_ACCESS_KEY` and `HOGLAKE_S3_SECRET_KEY`: MinIO, local development, CI, the compose quickstart |
| `broker` | an HTTP call to `HOGLAKE_STORAGE_BROKER_URL`, authenticated with hoglake's own client credential (`HOGLAKE_STORAGE_BROKER_CLIENT_ID` / `_CLIENT_SECRET`) exchanged at `HOGLAKE_STORAGE_BROKER_TOKEN_URL`: `POST <url>` with `{"catalog", "prefix", "access": "read" \| "write" \| "delete"}`, answered with `{"access_key_id", "secret_access_key", "session_token", "expiration"}`, STS's shape (`session_token` may be absent for a broker that vends expiring keys instead). One session per catalog and access, held in memory and refreshed `HOGLAKE_STORAGE_BROKER_REFRESH_MARGIN_SECONDS` (default 300) before it expires; never written to the metadata store. `HOGLAKE_STORAGE_BROKER_ALLOW_HTTP=true` accepts `http` URLs to any host |

`HOGLAKE_STORAGE_PROVIDER` selects one. Unset, it is `static` when both keys
are set and `ambient` otherwise — what hoglake did before the knob existed, so
an existing install changes nothing. The combination is checked at boot: an
explicit `static` without both keys, an explicit `ambient` or `broker` beside
keys, or a `broker` missing a setting refuses to start.

`access` has three values, each including the one before: `read` (the
hydrator's footer fetches), `write` (compaction: its inputs' reads plus the
put and multipart upload of its output — and no delete, so a leaked or buggy
compaction session cannot remove a tenant's referenced files), and `delete`
(cleanup's drain of the removal queue, the one job that deletes). A broker
grants `s3:DeleteObject` only for `delete`. The `prefix` is a request, not
an authority: a broker must bound the session by the catalog's placement as
its own records hold it, and refuse a `prefix` outside it. hoglake sends the
catalog's `data_path`, and a Hoglite tenant can rewrite its own (#668), so a
broker that scoped its session to whatever `prefix` it was sent would give
that tenant a read session on another catalog's objects. hogtower's broker
refuses one with `prefix_outside_catalog`. The token request is the
clients' client-credentials form, `grant_type=client_credentials` with
`audience` = `HOGLAKE_STORAGE_BROKER_AUDIENCE` (default `hoglake`). Both
URLs must be `https` — the client secret and every vended key cross that
hop — with `http` accepted only for `localhost`, `127.0.0.1` or `[::1]`,
the dev stack's and the test suite's in-process brokers; anything else
refuses to start, naming the one way around it:
`HOGLAKE_STORAGE_BROKER_ALLOW_HTTP=true`, which accepts `http` to any host
and is the operator's statement that the hop to the broker runs inside a
network they already trust — a broker's in-cluster listener reached by its
Service name, for instance. It is a knob, not a hostname pattern, so that
statement lives in the values file. The refresh lead is the margin or half the credential's
lifetime, whichever is shorter, for the session and for the bearer token
alike, so a 300-second session is still cached for 150 seconds rather than
re-vended on every request. A refresh that fails is not retried by the
next request: while the held session is valid the provider waits 5 seconds
before trying again, doubling to a minute, and resets on success.
`broker` is how a deployment puts the server's own S3 access behind the same
authority as its clients' access: the server then holds no cloud identity of
its own, and every session it uses is one the broker chose to grant and can
audit. PostHog runs it, pointed at hogtower; anyone can implement the shape in
front of their own STS wrapper or a secrets engine. Under `ambient` the
server's role reaches every catalog it serves, which is the normal trade for a
single-org install. A Hoglite tenant can rewrite its own `meta.data_path` row
(#668), so a Hoglite rehydrate reads footers only under the catalog's trusted
`data_path` (the tenant manifest's), bounded by `HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE`
(which the trusted path must equal) or the catalog's `broker` session, and under `ambient` or `static` with no
template it only requeues and records a failed `hydrator` run saying why
(server/README).

Whatever the provider, it serves only the server's own work: the background
jobs, and the same work when a caller with `maintenance` scope triggers it
through `POST /v1/catalogs/{catalog}/maintenance/compact` or
`…/maintenance/cleanup`, which run compaction or cleanup inline and read and
rewrite S3 with the server's credentials. Every one of those paths takes its
S3 client for ONE catalog: a compaction run and a cleanup drain are per
catalog by construction, and the hydrator's sweep, which claims files from
every catalog at once, holds one read session per catalog it touches. Under
`broker` a session is cached for the life of the process and refreshed in
place; a refresh that fails keeps the session already held for as long as it
is valid, and only a job with nothing valid to use fails. A client built
without a catalog refuses to do IO under `broker` rather than reaching for a
credential it has no grant for. Ordinary metadata requests never call the
provider and never read S3, and nothing fetches credentials for a client.

A deployment that wants storage access gated by the same authority as the
tokens does it on the issuer side: the issuer returns scoped, short-lived
storage credentials alongside the token, in the same response, and the client
uses them. That is how PostHog's deployment works. Storage credentials are never
placed inside the JWT: the JWT travels on every request and is forwarded to
the hosts of remote schemas, and a storage secret should not.

## Clients

Every hoglake client supports the same two shapes:

- **Client credentials.** A token URL, a client id and a client secret. The
  client performs an OAuth 2.0 client-credentials grant (`POST <token_url>`,
  HTTP Basic `client_id:client_secret`, form
  `grant_type=client_credentials&audience=hoglake`), reads `access_token` and
  `expires_in`, caches the token for the process, refreshes it sixty seconds
  before expiry, and on a 401 mints once more and retries once. The scope is
  whatever the issuer grants that client; the request carries no scope.
- **A fixed token.** A bearer token the operator minted elsewhere; the client
  sends it unchanged and a 401 is final.

| client | client credentials | fixed token |
| --- | --- | --- |
| pyhoglake | `pyhoglake.auth.ClientCredentials(token_url, client_id, client_secret)` | `pyhoglake.auth.BearerToken(token)` |
| DuckDB extension | `ATTACH … (TOKEN_URL, CLIENT_ID, CLIENT_SECRET)` | `ATTACH … (TOKEN '…')` |
| hedgerow | `auth: {token_url, client_id, client_secret}` per side | through pyhoglake |
| Trino connector (PostHog/trino) | `hoglake.auth.token-uri`, `hoglake.auth.client-id`, `hoglake.auth.client-secret` | planned (tracked) |
| millrace | `HOGLAKE_AUTH_TOKEN_URL`, `HOGLAKE_AUTH_CLIENT_ID`, `HOGLAKE_AUTH_CLIENT_SECRET` (+ `HOGLAKE_AUTH_AUDIENCE`), through pyhoglake | `HOGLAKE_AUTH_TOKEN` or `HOGLAKE_AUTH_TOKEN_FILE` |
| webui | — | sign in with a pasted token (in review) |

pyhoglake accepts any `httpx.Auth`, and the Trino connector's token source is an
interface. A deployment with a different grant, a device flow, a cloud
identity provider's SDK, or an exchange of some other credential, implements
one of those and nothing else changes. hogtower appears in the clients only as
the example token URL in their READMEs.

## Local issuer

For an install that wants real authentication and no extra service, the
server is its own issuer — holding one key and no clients, verify-only at
runtime. This is deliberately not an OAuth server inside hoglake; the earlier
design that put one there was retired for the reasons in
[auth-tenancy.md §17.2](auth-tenancy.md).

- `HOGLAKE_AUTH_MODE=local` is `enforce` with the public half of
  `HOGLAKE_AUTH_SIGNING_KEY` as the only trusted key. The key is env-only: a
  private EC P-256 JWK, base64url-encoded, that `hoglake token keygen` prints
  and the server never writes anywhere. A JWKS file or URL beside it is a
  boot error, as is the mode without the key. `HOGLAKE_AUTH_ISSUER` defaults
  to `hoglake` (an explicit value wins), `HOGLAKE_AUTH_AUDIENCE` to `hoglake`.
- The public half is served at `/.well-known/jwks.json`, so a hoglite backend
  or a sibling that verifies the same tokens fetches it the way it would any
  issuer's. The `kid` is the RFC 7638 thumbprint of the key, first eight
  bytes in hex — the same rule the contract vectors use.
- `hoglake token mint` signs a token offline with that key. It is an issuer
  like any other: its claims are checked against the contract vectors in the
  test suite, so a token it mints is exactly what the verifier next door
  accepts.
- Nothing listens for token requests, and the signing key is never loaded by
  the server for anything but its public half.

### Standalone, end to end

```bash
# 1. One key for the install. Keep the line somewhere the server and your
#    shell both read it (an env file, a secret manager).
hoglake token keygen            # prints HOGLAKE_AUTH_SIGNING_KEY=<value>
export HOGLAKE_AUTH_SIGNING_KEY=<value>

# 2. Start the server as its own issuer.
HOGLAKE_AUTH_MODE=local hoglake-server

# 3. Mint a token per client, offline, from the same environment.
hoglake token mint --catalog demo --scope write --sub analytics-job --ttl 7d
hoglake token mint --operator                                  # fleet-wide admin
hoglake token mint --operator --catalog demo --org local       # bound to one catalog
```

`hoglake` here is the server binary (`bin/hoglake-server token …` from the
distribution, `just server token …` from a checkout). The token goes into the
client's fixed-token setting — `BearerToken` in pyhoglake, `TOKEN` in the
DuckDB extension, `hoglake.auth.token` in the Trino connector — and the
client brings its own storage credentials, as it does under every issuer.
`--catalog` repeats, `name=scope` sets a catalog's scope, and `--ttl` takes
`90s`, `15m`, `24h` (the default) or `7d`. Scoped tokens (`prd`) are not
minted here: a standalone install has no second authority to narrow a token
by.

## Status

The cross-repository checklist of what is left is
[auth-roadmap.md](auth-roadmap.md).

Built: `off`, `warn`, `enforce`; ES256 and RS256 verification against a JWKS
file or URL; the four scopes and the route table; the `scope` claim; scoped
tokens with `prd` and a configurable lifetime cap; `ten` defaulting to
`tenant`; `rtg`; the public and metrics listeners; contract vectors generated
here; the `ambient`, `static` and `broker` storage providers behind the
server's own jobs; the local issuer (`local`, `hoglake token keygen` and
`mint`); client credentials and fixed tokens in pyhoglake, the DuckDB
extension, hedgerow, the Trino connector and millrace; the session profile's
verifier gate and vectors (`HOGLAKE_AUTH_SESSION_PROFILE`, proposed, off by
default).

Tracked in [#574](https://github.com/PostHog/hoglake/issues/574): a fixed-token
option in the Trino connector; a token for the web UI
([#560](https://github.com/PostHog/hoglake/pull/560)).

Decided, not tracked: `jti` stays required, and the server verifies one issuer
(both above).
