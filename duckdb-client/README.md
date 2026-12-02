# duckdb-client — the hoglake DuckDB extension

DuckDB back as a *client* of the catalog, never as the engine the
catalog lives inside: an out-of-tree DuckDB extension that speaks
hoglake's REST contract
(`server/src/main/resources/openapi/hoglake.yaml`) where the DuckLake
extension speaks SQL against a metadata database it owns.

```sql
INSTALL httpfs; LOAD httpfs;             -- s3 reads/writes
CREATE SECRET (TYPE s3, ...);
ATTACH 'hoglake:my_catalog' AS lake (ENDPOINT 'http://localhost:8080');

SELECT * FROM lake.ns1.points WHERE team = 7;   -- partition-pruned
INSERT INTO lake.ns1.points VALUES (1, 'a');    -- footer-shipping commit
DELETE FROM lake.ns1.points WHERE id = 1;       -- deletion vector
SELECT * FROM lake.ns1.points AT (VERSION => 12);
SELECT * FROM hoglake_snapshots('lake');
```

The catalog is still a service: the extension never sees Postgres. It
writes parquet to object storage itself (field ids stamped, footer
stats collected) and registers it through the commit API, exactly like
pyhoglake — the same contract, a different language.

Authentication, for a server running `HOGLAKE_AUTH_MODE=warn|enforce`:

```sql
-- client credentials, minted and refreshed by the extension
ATTACH 'hoglake:my_catalog' AS lake (ENDPOINT 'http://hoglake:8080',
    TOKEN_URL 'https://issuer.example/oauth/token', CLIENT_ID '…', CLIENT_SECRET '…');
-- or a token you already hold (not refreshed; a 401 is final)
ATTACH 'hoglake:my_catalog' AS lake (ENDPOINT 'http://hoglake:8080', TOKEN '…');
```

`AUDIENCE` defaults to `hoglake`. A 401 under client credentials mints a fresh
token and retries once. Both URLs must be `http://`: the vendored HTTP client is
built without TLS. Every request sends `User-Agent: duckdb-hoglake/1`.
A 401 or 403 surfaces as a `Permission Error` naming the ATTACH option at
fault. `TOKEN` and `CLIENT_SECRET` are replaced by `<redacted>` in the options
`duckdb_databases()` reports.

Without a credential, DDL snapshots use `duckdb-client` as their author and an
operation description such as `DROP TABLE ns1.points` as their message. With
one, the extension sends no author and the server records the token's
principal: a tenant token claiming any other author is refused.

## Status

Read, write, DML, DDL, time travel, metadata functions and maintenance
passthroughs are implemented and verified against a live dev stack; the
capabilities still blocked on wire gaps — nullability and default
AlterOps (hoglake#38) and global column statistics (hoglake#39) — are
listed as such rather than faked.

| Doc | What |
|---|---|
| [DESIGN.md](DESIGN.md) | architecture, module map, wire-client decision, transaction/pinning model, read/write paths, test strategy, and the numbered **findings for the server** |
| [PARITY.md](PARITY.md) | every DuckLake SQL-surface capability with DONE / PARTIAL / WIRE GAP / N-A / TODO |

The milestone log and the seven rounds of adversarial-review findings
(each finding, its verifier, its fix disposition) are working documents
and stay local-only, per the repo convention — the PR body carries the
summary.

Divergences from DuckLake are deliberate and documented (in DESIGN.md
and PARITY.md), never silent: DDL is eager (own server snapshot, so
`ROLLBACK` does not undo it), UPDATE assigns new row ids (the
`FileRegistration` wire has no `explicit_row_ids`; hoglake#30), uncommitted INSERTs
are invisible to their own transaction's scans (own DELETEs are not —
those merge), and written partitions are identity-transform only.

## Build

```bash
scripts/fetch-deps.sh                       # DuckDB v2.0.1 + extension-ci-tools (gitignored)
VCPKG_OVERLAY_TRIPLETS=$PWD/vcpkg-triplets \
VCPKG_TOOLCHAIN_PATH=~/.vcpkg/scripts/buildsystems/vcpkg.cmake \
BUILD_EXTENSION_TEST_DEPS=full make release GEN=ninja
```

The extension is stamped with DuckDB `v2.0.1` (`DUCKDB_TAG` in
`fetch-deps.sh`, passed as `OVERRIDE_GIT_DESCRIBE`), so a released
DuckDB v2.0.1 loads `build/release/extension/hoglake/hoglake.duckdb_extension`
with `allow_unsigned_extensions`. Without the stamp DuckDB's build uses
the commit hash, and a release refuses the file.

`BUILD_EXTENSION_TEST_DEPS=full` builds httpfs (the s3 filesystem the
integration tests need) and sets `USE_MERGED_VCPKG_MANIFEST=1`. Build
without it and vcpkg reconciles `build/release/vcpkg_installed`
against the root manifest and **deletes curl/openssl/zlib** — the
symptom is a link or HTTP failure on the next full run. The overlay
triplet pins `HAVE_PIPE2=0` (the macOS SDK declares `pipe2` as
macOS-27, which breaks curl's detection).

The `duckdb` and `extension-ci-tools` trees are pinned clones rather
than submodules only because this branch does not touch the repo root;
they become ordinary submodules when the extension is extracted to its
own community-extension repo.

## Test

```bash
./test/run-live-tests.sh        # fixtures -> sqllogictests -> cross-client wire check
```

The sqllogictests run one file at a time. DuckDB 2.0's parallel runner
(`duckdb/scripts/ci/run_tests.py`) races test files that share a
catalog, so `run-live-tests.sh` sets `TEST_RUNNER_SCRIPT=/nonexistent`
unless you set it, and the extension Makefile then runs the `unittest`
binary directly. Pass the same variable to a direct `make test`:

```bash
TEST_RUNNER_SCRIPT=/nonexistent make test
```

It fails — loudly, non-zero — if a fixture gate the suite needs was not
exported, if the runner skipped any file, if fewer test files ran than
exist, or if the assertion count fell below its floor. `require-env` is
a WHOLE-FILE skip in sqllogictest, so an ungated-looking green run
could otherwise be a run that silently dropped a file (R7-1); each
conditional fixture gate accordingly owns its own `.test` file.

Needs the dev stack (`just server compose-up && just server run`) plus
a pyhoglake checkout (`PYHOGLAKE_DIR`, default `~/src/hoglake/pyhoglake`)
for the fixtures. Configure the test server with
`HOGLAKE_COMPACTION_MIN_INPUT_FILES=2` so the two-file points fixture
can compact. `run-live-tests.sh` runs the sqllogictests through a proxy
that supplies malformed metadata for the wire-hardening cases. Direct
`make test` against the valid server fixtures cannot pass those cases,
and **skips cleanly without `HOGLAKE_URL`**.

For sqllogictests, the proxy waits up to 15 seconds for live files to
hydrate before forwarding ALTER. These tests require verified parquet
field IDs; a missing hydrator fails the run. The append guard race tests
run without that wait.

The suite creates disposable `duckext-*` catalogs in a `duckext-itest`
bucket, and its files are idempotent: repeat runs without re-running
the fixture assert the same counts. Three things it deliberately proves
rather than assumes: row
ids survive a real server compaction (the fixture force-compacts and
the test reads the `_hog_row_id` carrier), extension-written and
pyhoglake-written partition values land in byte-identical partition
strings, and both directions of the reserved-field-id contract refuse
typed instead of killing the instance.

The bearer-auth cases are a separate script, because they need the server in
`HOGLAKE_AUTH_MODE=enforce` (or `warn`) trusting the contract vectors' key
(`HOGLAKE_AUTH_ISSUER=https://hoglake.contract.test`, `HOGLAKE_AUTH_JWKS_FILE`
holding the `jwks` object of `server/src/test/resources/oauth/contract-vectors.json`):

```bash
cd "$PYHOGLAKE_DIR" && DUCKEXT_AUTH_MODE=enforce HOGLAKE_URL=... DUCKEXT_S3_ENDPOINT=... \
    uv run --with cryptography python <duckdb-client>/test/fixtures/verify_auth.py
```

`DUCKEXT_AUTH_MODE` names the server's mode and gates the script; it mints
ES256 tokens from the contract file's published test key and runs its own
client-credentials token endpoint.

The remote-schema cases (DESIGN.md "Remote schemas") need no server and
no S3: a stdlib stub plays the catalog's server and records every request
line. `run-live-tests.sh` runs them last; on their own:

```bash
python3 test/fixtures/verify_remote_pin.py
```

The harness also runs append guard regressions through an HTTP proxy.
They cover DDL between file preparation and commit, table recreation,
eager DDL, multi-table atomicity, and retries that preserve the request.
Run against a server with `HOGLAKE_REFUSE_BLIND_PARTITIONED_APPENDS=true`
to verify that partitioned INSERTs satisfy the strict server setting.
