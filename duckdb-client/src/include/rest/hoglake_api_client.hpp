//===----------------------------------------------------------------------===//
// The hoglake REST client: typed calls over the OpenAPI wire contract.
// Transport is duckdb's vendored cpp-httplib; codec is duckdb's yyjson.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "common/hoglake_wire.hpp"

#include <chrono>
#include <mutex>

namespace duckdb {

//! Time-travel selector: at most one of snapshot / at_timestamp.
struct HoglakeTravel {
	optional_idx snapshot;
	string at_timestamp;

	static HoglakeTravel AtSnapshot(idx_t snapshot_id) {
		HoglakeTravel t;
		t.snapshot = snapshot_id;
		return t;
	}
	static HoglakeTravel Head() {
		return HoglakeTravel();
	}
	bool IsHead() const {
		return !snapshot.IsValid() && at_timestamp.empty();
	}
	//! stable cache key ("" = head)
	string CacheKey() const {
		if (snapshot.IsValid()) {
			return "v" + std::to_string(snapshot.GetIndex());
		}
		if (!at_timestamp.empty()) {
			return "t" + at_timestamp;
		}
		return string();
	}
};

//! How the client authenticates to hoglake. Empty = no credential, which a
//! server in HOGLAKE_AUTH_MODE=enforce refuses.
struct HoglakeAuthOptions {
	//! a fixed bearer token (ATTACH ... (TOKEN '...')); never refreshed
	string token;
	//! RFC 6749 client credentials (TOKEN_URL, CLIENT_ID, CLIENT_SECRET)
	string token_url;
	string client_id;
	string client_secret;
	string audience = "hoglake";

	bool UsesClientCredentials() const {
		return !token_url.empty();
	}
	bool Configured() const {
		return !token.empty() || UsesClientCredentials();
	}
};

//! One client per attached catalog. Every method throws a duckdb
//! exception mapped from the hoglake error taxonomy on failure:
//!   400/422 -> InvalidInputException     (never retryable)
//!   401/403 -> PermissionException       (credential missing, refused or under-scoped)
//!   404     -> CatalogException          (or nullptr on Try* methods)
//!   422 ambiguous_name -> CatalogException (a name lookup, never a travel refusal)
//!   409     -> TransactionException      (commit conflicts; retryable upstream)
//!   410     -> InvalidInputException     (below the expiry floor)
//!   503     -> IOException               (commit_queue_timeout backpressure)
class HoglakeApiClient {
public:
	HoglakeApiClient(string endpoint_url, string catalog_name, HoglakeAuthOptions auth = HoglakeAuthOptions());

	//! Sent on every request; hoglake counts auth outcomes per client class
	//! read from this header, so the prefix must stay recognisable.
	static constexpr const char *USER_AGENT = "duckdb-hoglake/1";

	const string &GetEndpoint() const {
		return endpoint;
	}
	const string &GetCatalogName() const {
		return catalog_name;
	}
	//! A credential is configured, so the server attributes writes to it.
	bool Authenticated() const {
		return auth.Configured();
	}

public:
	// -- catalogs ----------------------------------------------------------
	HoglakeCatalogInfo GetCatalog();
	//! nullptr when the catalog does not exist
	unique_ptr<HoglakeCatalogInfo> TryGetCatalog();
	HoglakeCatalogInfo CreateCatalog(const string &data_path);

	// -- namespaces --------------------------------------------------------
	vector<HoglakeNamespaceInfo> ListNamespaces();
	//! GET /namespaces/{ns} with no travel; nullptr on 404
	unique_ptr<HoglakeNamespaceInfo> TryGetNamespace(const string &ns);
	void CreateNamespace(const string &name);

	// -- tables ------------------------------------------------------------
	vector<HoglakeTableSummary> ListTables(const string &ns);
	//! nullptr on 404. The server resolves `table` by its rule (exact
	//! spelling, else the one fold-equal name; docs/identifier-case.md) when
	//! it advertises case-insensitive-names-v1, and the answer's `name` is
	//! the stored spelling. Its 422 `ambiguous_name` is a CatalogException,
	//! or, given `ambiguous`, sets it and returns nullptr.
	unique_ptr<HoglakeTableInfo> TryGetTable(const string &ns, const string &table, const HoglakeTravel &travel,
	                                         bool *ambiguous = nullptr);
	//! The stored name GET .../tables/{table} answers at `travel`, empty on
	//! 404. Reads only the answer's `name`, so a table whose metadata this
	//! client cannot represent still holds its name. 422 `ambiguous_name`
	//! sets `ambiguous` and returns empty.
	string TryResolveTableName(const string &ns, const string &table, const HoglakeTravel &travel,
	                           bool &ambiguous);
	HoglakeTableInfo CreateTable(const string &ns, const string &name, const vector<HoglakeColumnDef> &columns);
	//! `expected_table_uuid` (when not empty) guards the incarnation: a table
	//! of another uuid under the name is 409 `table_recreated`
	HoglakeCommitResult DropTable(const string &ns, const string &table, const string &expected_table_uuid);
	//! One atomic DDL commit applying ops in order; returns the table
	//! after evolution.
	HoglakeTableInfo AlterTable(const string &ns, const string &table, const vector<HoglakeAlterOp> &ops,
	                            const string &expected_table_uuid);

	// -- views -------------------------------------------------------------
	vector<HoglakeViewInfo> ListViews(const string &ns);
	HoglakeViewInfo CreateView(const string &ns, const string &name, const string &sql, const string &dialect);
	HoglakeCommitResult DropView(const string &ns, const string &view);

	// -- read planning -----------------------------------------------------
	vector<HoglakeScanFile> PlanScan(const string &ns, const string &table, const HoglakeTravel &travel);

	// -- snapshots ---------------------------------------------------------
	HoglakeSnapshotResolution ResolveSnapshot(const string &at_timestamp);
	struct SnapshotPage {
		vector<HoglakeSnapshotInfo> snapshots;
		bool has_more = false;
	};
	SnapshotPage ListSnapshots(idx_t after, idx_t limit);

	// -- maintenance -------------------------------------------------------
	//! POST /maintenance/{verb}?batch=; returns the raw JSON body (the
	//! result shapes differ per verb; surfaced as-is)
	string RunMaintenance(const string &verb, optional_idx batch);

	// -- commits -----------------------------------------------------------
	//! One commit attempt; never throws for commit-taxonomy failures
	//! (409/422/503) — the caller's retry loop classifies the outcome.
	//! A request that got no answer (connection refused or reset, read
	//! timeout) is an outcome too, status 0: the server may have
	//! published it, so the caller retries under the same
	//! idempotency_key instead of surfacing an IOException.
	//! read_timeout_ms bounds the wait for the answer; it must exceed the
	//! server's commit-lock wait (HOGLAKE_COMMIT_LOCK_TIMEOUT_MS, 30 s by
	//! default) or a clean 503 commit_queue_timeout under contention
	//! arrives after the client gave up and reads as a lost answer.
	HoglakeCommitOutcome TryCommit(const HoglakeCommitRequest &request,
	                               idx_t read_timeout_ms = DEFAULT_COMMIT_TIMEOUT_MS);

	//! Read timeout for every request but /commit
	static constexpr idx_t DEFAULT_READ_TIMEOUT_MS = 30000;
	//! Default for the hoglake_commit_timeout_ms setting: four times the
	//! server's default commit-lock wait, so a queued commit's 503 is
	//! heard rather than timed out
	static constexpr idx_t DEFAULT_COMMIT_TIMEOUT_MS = 120000;

public:
	//! Percent-encode one URL path segment (identifiers are user data).
	static string EncodeSegment(const string &segment);

private:
	struct Response {
		//! 0 = no answer: the transport failed before a status arrived
		//! (transport_error names the failure)
		int status = 0;
		string body;
		//! Retry-After header in seconds (0 when absent)
		idx_t retry_after_seconds = 0;
		string transport_error;
	};

	//! Sends the request; a transport failure throws IOException.
	Response Request(const string &method, const string &path, const string &json_body);
	//! Request, except a transport failure comes back as status 0 for
	//! callers that must decide for themselves whether the request may
	//! have been applied (the commit loop).
	Response TryRequest(const string &method, const string &path, const string &json_body,
	                    idx_t read_timeout_ms = DEFAULT_READ_TIMEOUT_MS);
	//! Throws the mapped duckdb exception for a non-2xx response.
	//! travel_scoped: this request carried a snapshot/at_timestamp
	//! selector, so a refusal of that selector applies to EVERY object
	//! of the catalog (request-scoped) and must propagate past the
	//! per-table containment boundaries. Classified from OUR OWN
	//! request shape, never from the server's prose.
	[[noreturn]] void ThrowFor(const Response &response, const string &what, bool travel_scoped = false);
	string CatalogPath(const string &suffix) const;
	static string TravelQuery(const HoglakeTravel &travel);

private:
	Response SendOnce(const string &method, const string &path, const string &json_body, const string &token,
	                  idx_t read_timeout_ms);
	//! The bearer token to send, minting one if none is cached or it is
	//! near expiry. Empty when no credential is configured.
	string CurrentToken(idx_t budget_ms = DEFAULT_READ_TIMEOUT_MS);
	void InvalidateToken(const string &token);
	void MintToken(idx_t budget_ms);

	//! scheme://host[:port] (no trailing slash); /v1 is appended per call
	string endpoint;
	string catalog_name;
	HoglakeAuthOptions auth;
	std::mutex token_lock;
	string cached_token;
	std::chrono::steady_clock::time_point refresh_at;
};

} // namespace duckdb
