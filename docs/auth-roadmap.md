# Auth roadmap

The one list of what is left to do on hoglake authentication, across every
repository involved, in the order it is being done. Tick a box in the PR that
completes it. The design is [auth.md](auth.md); the decisions behind it were
taken on 2026-11-10 and 2026-11-11.

**The rule:** hoglake is a resource server. It verifies tokens from whichever
issuer a deployment configures, owns the token contract and its vectors, and
never calls the issuer on the request path. Clients fetch a token and present
it. The server's own jobs get storage through a pluggable provider. In
PostHog's deployment the issuer and the storage broker are hogtower; outside
it, any JWKS issuer, or auth off, with `ambient` or `static` storage.

Each item is tagged with its repository: **hoglake**, **hogtower** (PostHog's
issuer), **trino** (the hoglake connector in PostHog/trino), **millpond**,
**charts** (PostHog's deployment). Status is as of 2026-11-15; "approved"
means the PR has review approval and is waiting on CI or a merge.

## Phase 0 — write the design down

- [x] **hoglake** `docs/auth.md`, the canonical description, and the stale
      texts brought in line (README, AGENTS.md, OpenAPI, pyhoglake, client
      READMEs, `auth-tenancy.md` banner) — [#575](https://github.com/PostHog/hoglake/pull/575)
- [x] **hoglake** The storage credential provider for the server's own jobs
      (`ambient` | `static` | `broker`) — [#579](https://github.com/PostHog/hoglake/pull/579)
- [x] **trino** Connector docs: the `hoglake.auth.*` client-credentials
      properties and an Authentication section — [PostHog/trino#195](https://github.com/PostHog/trino/pull/195)
- [x] **millpond** README: millpond sends no token; hoglake authenticates
      when its mode is on — [PostHog/millpond#166](https://github.com/PostHog/millpond/pull/166)
- [x] **hoglake**, **hogtower** The hoglake server never calls the issuer on
      the request path: [#565](https://github.com/PostHog/hoglake/pull/565)
      and [PostHog/hogtower#181](https://github.com/PostHog/hogtower/pull/181)
      closed; a mount host receives the caller's own token
- [x] **hogtower** The PostHog profile doc, and the design docs amended
      (broker kept, status refreshed, stale "no authentication" claims
      corrected) — [PostHog/hogtower#185](https://github.com/PostHog/hogtower/pull/185)
- [x] Tracking: [#574](https://github.com/PostHog/hoglake/issues/574),
      [PostHog/millpond#165](https://github.com/PostHog/millpond/issues/165),
      and this file

## Phase 1, wave 1 — hoglake owns the contract; standard issuers; storage with the token

- [x] **hoglake** Contract vectors generated here from the verifier, with a
      neutral issuer and per-vector `expect` verdicts, verifier-only vectors
      marked with `mutation`; `ten` optional (a `ten`-less token carrying
      `prd` is refused); `HOGLAKE_AUTH_SCOPED_MAX_LIFETIME_SECONDS` replaces
      the hard-coded 900s; no issuer name in server code or tests, with
      `HOGLAKE_AUTH_CLIENT_CLASSES` for the `client` metric label —
      [#577](https://github.com/PostHog/hoglake/pull/577)
- [x] **hoglake** RS256 accepted beside ES256, RSA keys in the JWKS, key type
      matched to the token's `alg`, other-purpose entries skipped; the
      `scope` claim (`hoglake:<catalog>:<scope>`) accepted as equivalent to
      `cat` and refused when the two disagree —
      [#576](https://github.com/PostHog/hoglake/pull/576)
- [x] **hogtower** `storage` returned alongside the token in the
      `/oauth/token` response with `include_storage=true`, behind a flag;
      `exp` never later than the session; bounded wait so the public listener
      always answers — [PostHog/hogtower#186](https://github.com/PostHog/hogtower/pull/186)
- [x] **hoglake** `docs/auth.md` refreshed once the two hoglake PRs land:
      RS256, `scope`, `ten`-optional, the configurable cap and
      hoglake-generated vectors from "planned" to "built"; `cat` and `scope`
      must agree; a routed (`rtg`) token still needs exactly one `cat` entry;
      JWKS entries with `use` ≠ `sig` or a foreign `alg` are skipped; the two
      new variables in the environment table
- [x] **hogtower** Conform to hoglake's contract vectors instead of
      generating them: the copied file plus a test that it matches, with
      hoglake's issuer, kid, foreign audience, operator subject and `expect`
      fields — [PostHog/hogtower#197](https://github.com/PostHog/hogtower/pull/197)
- [x] **charts** `HOGLAKE_AUTH_CLIENT_CLASSES=hogtower` on every hoglake
      deployment, so the `client="hogtower"` metric series survives the
      issuer-neutral User-Agent map — [PostHog/charts#20181](https://github.com/PostHog/charts/pull/20181)

## Phase 1, wave 2 — standalone hoglake, and storage through the broker

- [x] **hoglake** `HOGLAKE_AUTH_MODE=local`: the server trusts its own
      signing key (`HOGLAKE_AUTH_SIGNING_KEY`) and serves its public half at
      `/.well-known/jwks.json`
- [x] **hoglake** `hoglake token keygen` and `hoglake token mint --catalog …
      --scope … --ttl … [--operator]`, offline, no HTTP endpoint
- [x] **hoglake** The standalone path documented end to end: `local`, a
      minted fixed token in each client, the client's own storage credentials
- [x] **hoglake** The storage provider interface behind the hydrator,
      compaction, snapshot expiry, quarantine and cleanup, and the manual
      maintenance routes: `HOGLAKE_STORAGE_PROVIDER=ambient|static|broker`
      (expiry and storage usage touch no S3; quarantine is the hydrator's)
- [x] **hoglake** `broker`: `POST <url>` with `{catalog, prefix, access}` under
      OAuth client credentials, answered with an STS-shaped session; one
      session per job, one catalog, in memory, refreshed before expiry
- [x] **hogtower** The broker's server side: a service credential per hoglake
      deployment bound to its id; the vend refuses a catalog that does not
      live on the calling hoglake and never returns more than one catalog — [PostHog/hogtower#198](https://github.com/PostHog/hogtower/pull/198); `delete` as its own access level, cleanup only — [#597](https://github.com/PostHog/hoglake/pull/597)
- [x] **hoglake** Decided: `jti` stays required (the audit and access logs
      name tokens by it); one issuer per server, several signers behind one
      `iss` and one JWKS, no multi-issuer verification — `docs/auth.md`

## Phase 2 — every client authenticates

- [x] **trino** A fixed-token option (`hoglake.auth.token` / `token-file`)
      beside client credentials; exactly one auth source per catalog —
      [PostHog/trino#198](https://github.com/PostHog/trino/pull/198)
- [x] **millpond** `HOGLAKE_AUTH_*` settings for client credentials or a fixed
      token (through pyhoglake, plus a re-reading token file) —
      [PostHog/millpond#168](https://github.com/PostHog/millpond/pull/168)
- [x] **hoglake** millrace: client credentials or a fixed token through
      pyhoglake (`HOGLAKE_AUTH_*`)
- [x] **hoglake** webui: a pasted token, held in sessionStorage and sent as a
      bearer on every call; SSO/redirect sign-in is a later item —
      [#560](https://github.com/PostHog/hoglake/pull/560)
- [x] **hoglake** pyhoglake, the DuckDB extension and hedgerow: issuer-neutral
      docs and the extension point described —
      [#575](https://github.com/PostHog/hoglake/pull/575)

## Phase 3 — Trino users, and PostHog's rollout

Reconciled 2026-11-15 with PostHog's architecture specs
(PostHog/hogtower `docs/remote_schema.md`,
`docs/truffle-hoglake-catalog-routing.md`,
`docs/jwt-aws-session-design.md`; indexed in that repo's `AGENTS.md`). Those
specs carry the burndown for the PostHog-specific pieces — a single stateless
`hoglake` catalog per Trino pool resolved from the session's token, a session
token that carries the caller's storage session, and Remote Schemas replacing
mounts — so this list keeps only what hoglake owns and what has no other home.

- [x] **hoglake** Session profile with embedded storage credentials: the
      contract section, the verifier gate (`off` refuses any token carrying a
      storage session) and the vectors, so an issuer that mints such tokens
      conforms to hoglake's contract rather than defining it — the design is
      PostHog/hogtower `docs/jwt-aws-session-design.md` — [#622](https://github.com/PostHog/hoglake/pull/622)
- [ ] **hoglake** Remote Schemas: a read-only namespace in one catalog served
      by forwarding the caller's verified token to another hoglake deployment
      (`docs/remote_schema.md` D3/D4; this is what the mount feature becomes).
      The Client side (the server that holds the catalog) is built,
      [auth-tenancy.md §6.5c](auth-tenancy.md#65c-remote-schemas-on-the-client);
      the Host side is not
- [ ] **hoglake** Dedicated read sessions on a remote schema: the relay on
      the Client, and the read verifier beside served namespaces on the Host.
      The contract is PROPOSED in
      [auth.md](auth.md#read-sessions-on-a-remote-schema), with the caller
      rule pinned by the `relay` vectors. The Client side and the Host side are
      built; a reader's own path check is not
- [ ] **hogtower** Signing-key rotation (`rotate-key`)
- [ ] **charts** `HOGLAKE_STORAGE_PROVIDER=broker` and its settings on
      PostHog's hoglake deployments — hogtower side live in dev
      ([PostHog/hogtower#201](https://github.com/PostHog/hogtower/pull/201),
      [PostHog/hogtower#202](https://github.com/PostHog/hogtower/pull/202)); the hoglake values
      and the backend credential remain
- [ ] **charts**, **hogtower** Rollout: the shared hoglake from `warn` to
      `enforce` in dev; the Trino token URL everywhere; the customer hoglake
      service in prod; prod from `off` to `warn` to `enforce` now that
      millpond, millrace and the webui authenticate (Phase 2)

Superseded here, tracked in PostHog/hogtower's specs instead: per-login tokens
for the org catalog and per-session storage in the Trino connector (the
`posthog`-schema exchange and `<org>-events` mount tokens are a deprecated
pattern there); mount tokens on the hogtower side (replaced by Remote Schemas).
