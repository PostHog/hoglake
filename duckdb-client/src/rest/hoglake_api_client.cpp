#include "rest/hoglake_api_client.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/catalog_exception.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/to_string.hpp"

// duckdb-vendored header-only HTTP client (namespace duckdb_httplib;
// duckdb's copy pins its own namespace, distinct from httpfs' OpenSSL
// instantiation duckdb_httplib_openssl).
#include "httplib.hpp"

// duckdb-vendored yyjson (compiled into duckdb core).
#include "yyjson.hpp"

namespace duckdb {

using namespace duckdb_yyjson; // NOLINT

//===--------------------------------------------------------------------===//
// JSON helpers
//===--------------------------------------------------------------------===//

namespace {

struct JsonDoc {
	explicit JsonDoc(const string &body) : doc(yyjson_read(body.c_str(), body.size(), 0)) {
	}
	~JsonDoc() {
		if (doc) {
			yyjson_doc_free(doc);
		}
	}
	yyjson_val *Root() const {
		return doc ? yyjson_doc_get_root(doc) : nullptr;
	}
	yyjson_doc *doc;
};

struct JsonMutDoc {
	JsonMutDoc() : doc(yyjson_mut_doc_new(nullptr)) {
	}
	~JsonMutDoc() {
		if (doc) {
			yyjson_mut_doc_free(doc);
		}
	}
	string Write() const {
		auto data = yyjson_mut_write(doc, 0, nullptr);
		if (!data) {
			throw InternalException("hoglake: failed to serialize JSON request body");
		}
		string result(data);
		free(data); // NOLINT: yyjson allocates with malloc
		return result;
	}
	yyjson_mut_doc *doc;
};

//! With a credential, the server takes the author from the token and refuses
//! a tenant request claiming a different one, so `author` is only sent when
//! unauthenticated — where it is still the only attribution there is.
void AddDDLMetadata(JsonMutDoc &body, yyjson_mut_val *root, const string &message, bool claim_author) {
	if (claim_author) {
		yyjson_mut_obj_add_strcpy(body.doc, root, "author", "duckdb-client");
	}
	yyjson_mut_obj_add_strcpy(body.doc, root, "message", message.c_str());
}

//! The incarnation guard of a DDL request on an existing table: the server
//! resolves the name again at head (by fold), so without it a DROP or ALTER
//! of the table this transaction bound could reach another one that holds
//! the name by then; with it, that is a 409 `table_recreated`
string ExpectedTableQuery(const string &expected_table_uuid, const char *separator) {
	if (expected_table_uuid.empty()) {
		return string();
	}
	return separator + string("expected_table_uuid=") + HoglakeApiClient::EncodeSegment(expected_table_uuid);
}

string DDLMetadataQuery(const string &message, bool claim_author) {
	return string(claim_author ? "?author=duckdb-client&" : "?") +
	       "message=" + HoglakeApiClient::EncodeSegment(message);
}

string GetString(yyjson_val *obj, const char *key, const string &default_value = string()) {
	auto val = yyjson_obj_get(obj, key);
	if (!val || yyjson_is_null(val)) {
		return default_value;
	}
	if (!yyjson_is_str(val)) {
		throw InvalidInputException("hoglake: expected string for field \"%s\" in server response", key);
	}
	return string(yyjson_get_str(val), yyjson_get_len(val));
}

//! The server's 422 for a name that matches two fold-equal names and
//! neither exactly (docs/identifier-case.md "Resolution")
bool IsAmbiguousName(int status, const string &body) {
	if (status != 422) {
		return false;
	}
	JsonDoc doc(body);
	auto root = doc.Root();
	auto error = root && yyjson_is_obj(root) ? yyjson_obj_get(root, "error") : nullptr;
	return error && yyjson_is_str(error) && string(yyjson_get_str(error)) == "ambiguous_name";
}

//! A server that resolves case answers the STORED spelling, and the caller
//! builds paths and commit names from it (DESIGN.md "Identifier case").
//! Adopt it only when it is the name asked for after folding ASCII case
//! (CIEquals is exactly that fold); anything else is some other table,
//! never something to read or write
void RequireFoldEqualAnswer(const string &ns, const string &table, const string &answered) {
	if (!StringUtil::CIEquals(answered, table)) {
		throw IOException("hoglake: GET table \"%s.%s\" answered table \"%s\", which is not the requested name "
		                  "ignoring case; refusing to use it",
		                  ns, table, answered);
	}
}

//! EXCEPTION TAXONOMY for wire input (load-bearing for the catalog
//! containment boundaries in hoglake_schema_entry / metadata
//! functions, which catch CatalogException + InvalidInputException):
//!   - IOException            = transport/protocol failure (network,
//!     non-JSON body, wrong top-level shape). PROPAGATES: a down or
//!     broken server must fail the statement, never fake an empty or
//!     partial catalog.
//!   - InvalidInputException  = malformed wire DATA in an otherwise
//!     well-formed response (out-of-range or wrong-typed field
//!     values). CONTAINABLE: one bad object must not take down
//!     listings.
//!   - CatalogException       = wire-data error scoped to a named
//!     catalog object (preferred where the object is known, e.g.
//!     decimal params naming the table). CONTAINABLE.
//! Wire integers that feed NumericCast / narrow struct fields MUST be
//! range-checked at parse time: an out-of-range value would otherwise
//! throw InternalException downstream, which DuckDB escalates to
//! whole-instance invalidation.
int64_t GetBoundedInt(yyjson_val *obj, const char *key, int64_t min_value, int64_t max_value,
                      int64_t default_value = 0) {
	auto val = yyjson_obj_get(obj, key);
	if (!val || yyjson_is_null(val)) {
		return default_value;
	}
	if (!yyjson_is_int(val) && !yyjson_is_uint(val)) {
		throw InvalidInputException("hoglake: expected integer for field \"%s\" in server response", key);
	}
	auto result = yyjson_get_sint(val);
	if (result < min_value || result > max_value) {
		throw InvalidInputException("hoglake: field \"%s\" in server response is out of range (%lld)", key,
		                            result);
	}
	return result;
}

int64_t GetInt(yyjson_val *obj, const char *key, int64_t default_value = 0) {
	auto val = yyjson_obj_get(obj, key);
	if (!val || yyjson_is_null(val)) {
		return default_value;
	}
	if (!yyjson_is_int(val) && !yyjson_is_uint(val)) {
		throw InvalidInputException("hoglake: expected integer for field \"%s\" in server response", key);
	}
	return yyjson_get_sint(val);
}

bool GetBool(yyjson_val *obj, const char *key, bool default_value = false) {
	auto val = yyjson_obj_get(obj, key);
	if (!val || yyjson_is_null(val)) {
		return default_value;
	}
	return yyjson_get_bool(val);
}

HoglakeCatalogInfo ParseCatalogInfo(yyjson_val *obj) {
	HoglakeCatalogInfo info;
	info.name = GetString(obj, "name");
	info.data_path = GetString(obj, "data_path");
	info.head_snapshot_id = GetBoundedInt(obj, "head_snapshot_id", 0, 9223372036854775807LL);
	info.schema_version = GetBoundedInt(obj, "schema_version", 0, 9223372036854775807LL);
	info.earliest_snapshot_time = GetString(obj, "earliest_snapshot_time");
	auto capabilities = yyjson_obj_get(obj, "capabilities");
	if (capabilities && yyjson_is_arr(capabilities)) {
		size_t idx, max;
		yyjson_val *capability;
		yyjson_arr_foreach(capabilities, idx, max, capability) {
			if (yyjson_is_str(capability)) {
				info.capabilities.emplace_back(yyjson_get_str(capability));
			}
		}
	}
	return info;
}

HoglakeColumn ParseColumn(yyjson_val *obj) {
	HoglakeColumn col;
	col.name = GetString(obj, "name");
	col.type = GetString(obj, "type");
	col.nullable = GetBool(obj, "nullable", true);
	// field ids are parquet field ids: [0, 2^31) (2147483646 is the
	// reserved _hog_row_id id)
	col.field_id = GetBoundedInt(obj, "field_id", 0, 2147483647);
	col.ordinal = NumericCast<int32_t>(GetBoundedInt(obj, "ordinal", 0, 2147483647));
	auto params = yyjson_obj_get(obj, "type_params");
	if (params && yyjson_is_obj(params)) {
		col.precision = NumericCast<int32_t>(GetBoundedInt(params, "precision", 0, 2147483647));
		col.scale = NumericCast<int32_t>(GetBoundedInt(params, "scale", 0, 2147483647));
	}
	return col;
}

HoglakePartitionSpec ParsePartitionSpec(yyjson_val *obj) {
	HoglakePartitionSpec spec;
	spec.spec_id = GetInt(obj, "spec_id");
	auto fields = yyjson_obj_get(obj, "fields");
	size_t idx, max;
	yyjson_val *field;
	yyjson_arr_foreach(fields, idx, max, field) {
		HoglakePartitionField pf;
		pf.source_field_id = GetInt(field, "source_field_id");
		pf.transform = GetString(field, "transform");
		pf.transform_param = NumericCast<int32_t>(GetBoundedInt(field, "transform_param", 0, 2147483647));
		spec.fields.push_back(std::move(pf));
	}
	return spec;
}

HoglakeSortSpec ParseSortSpec(yyjson_val *obj) {
	HoglakeSortSpec spec;
	spec.sort_id = GetInt(obj, "sort_id");
	auto fields = yyjson_obj_get(obj, "fields");
	size_t idx, max;
	yyjson_val *field;
	yyjson_arr_foreach(fields, idx, max, field) {
		HoglakeSortField sf;
		sf.source_field_id = GetInt(field, "source_field_id");
		sf.direction = GetString(field, "direction");
		sf.null_order = GetString(field, "null_order");
		spec.fields.push_back(std::move(sf));
	}
	return spec;
}

HoglakeTableInfo ParseTableInfo(yyjson_val *obj) {
	HoglakeTableInfo info;
	info.name = GetString(obj, "name");
	info.namespace_name = GetString(obj, "namespace");
	info.table_uuid = GetString(obj, "table_uuid");
	// Table-schema numerics were the one struct the R3 sweep missed:
	// record_count feeds NumericCast in GetStorageInfo.
	//
	// OPTIONAL SINCE hoglake #232, and the default is the bug this
	// guard exists for: the server omits all three when a head read's
	// maintenance sample does not cover the table, and
	// GetBoundedInt's default_value turned that absence into a
	// confident 0 — a table with rows reported as empty, both to the
	// optimizer (GetStorageInfo's cardinality) and to a user reading
	// hoglake_table_info(). The three travel together on the wire, so
	// record_count's presence decides for all of them.
	auto rows = yyjson_obj_get(obj, "record_count");
	if (rows && !yyjson_is_null(rows)) {
		info.has_totals = true;
		info.record_count = GetBoundedInt(obj, "record_count", 0, 9223372036854775807LL);
		info.file_count = GetBoundedInt(obj, "file_count", 0, 9223372036854775807LL);
		info.file_size_bytes = GetBoundedInt(obj, "file_size_bytes", 0, 9223372036854775807LL);
	}
	auto columns = yyjson_obj_get(obj, "columns");
	size_t idx, max;
	yyjson_val *col;
	yyjson_arr_foreach(columns, idx, max, col) {
		auto parsed = ParseColumn(col);
		// belt-and-braces (the type mapper validates again): reject
		// out-of-range decimal params HERE with a message naming the
		// table — a bad value from the wire must be a targeted,
		// catchable error, never an instance-invalidating
		// InternalException from LogicalType::DECIMAL
		if (parsed.type == "decimal" &&
		    (parsed.precision < 1 || parsed.precision > 38 || parsed.scale < 0 ||
		     parsed.scale > parsed.precision)) {
			throw CatalogException(
			    "hoglake: table \"%s\" column \"%s\" has decimal type_params outside DuckDB's range "
			    "(precision %d, scale %d; DuckDB requires 1 <= precision <= 38, 0 <= scale <= precision). "
			    "Repair the table via another client",
			    info.name, parsed.name, parsed.precision, parsed.scale);
		}
		info.columns.push_back(std::move(parsed));
	}
	auto spec = yyjson_obj_get(obj, "partition_spec");
	if (spec && yyjson_is_obj(spec)) {
		info.has_partition_spec = true;
		info.partition_spec = ParsePartitionSpec(spec);
	}
	auto sort = yyjson_obj_get(obj, "sort_spec");
	if (sort && yyjson_is_obj(sort)) {
		info.has_sort_spec = true;
		info.sort_spec = ParseSortSpec(sort);
	}
	// Present only on create/alter (a DDL commit's own snapshot); absent
	// on a read, so a missing key means has_snapshot_id stays false. A
	// PRESENT but non-integer key must throw like every sibling field
	// (GetBoundedInt) — silently treating it as absent would degrade the
	// post-DDL pin back to the racy head read this field exists to remove.
	auto snap = yyjson_obj_get(obj, "snapshot_id");
	if (snap && !yyjson_is_null(snap)) {
		info.has_snapshot_id = true;
		info.snapshot_id = GetBoundedInt(obj, "snapshot_id", 0, 9223372036854775807LL);
	}
	auto read_snap = yyjson_obj_get(obj, "read_snapshot_id");
	if (read_snap && !yyjson_is_null(read_snap)) {
		info.has_read_snapshot_id = true;
		info.read_snapshot_id = GetBoundedInt(obj, "read_snapshot_id", 0, 9223372036854775807LL);
	}
	info.remote = GetBool(obj, "remote");
	return info;
}

HoglakeNamespaceInfo ParseNamespaceInfo(yyjson_val *obj) {
	HoglakeNamespaceInfo info;
	info.name = GetString(obj, "name");
	info.remote = GetBool(obj, "remote");
	return info;
}

HoglakeViewInfo ParseViewInfo(yyjson_val *obj) {
	HoglakeViewInfo info;
	info.name = GetString(obj, "name");
	info.namespace_name = GetString(obj, "namespace");
	info.view_uuid = GetString(obj, "view_uuid");
	info.dialect = GetString(obj, "dialect");
	info.sql = GetString(obj, "sql");
	return info;
}

HoglakeCommitResult ParseCommitResult(yyjson_val *obj) {
	HoglakeCommitResult result;
	result.snapshot_id = GetBoundedInt(obj, "snapshot_id", 0, 9223372036854775807LL);
	result.schema_version = GetBoundedInt(obj, "schema_version", 0, 9223372036854775807LL);
	return result;
}

HoglakeDataFile ParseDataFile(yyjson_val *obj) {
	HoglakeDataFile file;
	static constexpr int64_t MAX_I64 = 9223372036854775807LL;
	file.data_file_id = GetBoundedInt(obj, "data_file_id", 0, MAX_I64);
	file.path = GetString(obj, "path");
	file.file_format = GetString(obj, "file_format");
	file.record_count = GetBoundedInt(obj, "record_count", 0, MAX_I64);
	file.file_size_bytes = GetBoundedInt(obj, "file_size_bytes", 0, MAX_I64);
	file.footer_size = GetBoundedInt(obj, "footer_size", 0, MAX_I64);
	file.row_id_start = GetBoundedInt(obj, "row_id_start", 0, MAX_I64);
	file.stats_state = GetString(obj, "stats_state");
	file.begin_snapshot = GetBoundedInt(obj, "begin_snapshot", 0, MAX_I64);
	auto spec_id = yyjson_obj_get(obj, "spec_id");
	if (spec_id && !yyjson_is_null(spec_id)) {
		auto raw_spec = yyjson_get_sint(spec_id);
		if (!yyjson_is_int(spec_id) && !yyjson_is_uint(spec_id)) {
			throw InvalidInputException("hoglake: malformed spec_id in server response");
		}
		if (raw_spec < 0) {
			throw InvalidInputException("hoglake: negative spec_id in server response");
		}
		file.spec_id = NumericCast<idx_t>(raw_spec);
	}
	auto values = yyjson_obj_get(obj, "partition_values");
	if (values && yyjson_is_arr(values)) {
		size_t idx, max;
		yyjson_val *val;
		yyjson_arr_foreach(values, idx, max, val) {
			if (yyjson_is_null(val)) {
				file.partition_values.push_back(Value(LogicalType::VARCHAR));
			} else if (yyjson_is_str(val)) {
				file.partition_values.push_back(Value(string(yyjson_get_str(val), yyjson_get_len(val))));
			} else {
				// never construct string(nullptr, n) from a non-string
				// element: wire DATA error, containable per the taxonomy
				throw InvalidInputException(
				    "hoglake: malformed partition_values in server response (non-string element)");
			}
		}
	}
	file.explicit_row_ids = GetBool(obj, "explicit_row_ids", false);
	return file;
}

HoglakeDeleteFile ParseDeleteFile(yyjson_val *obj) {
	HoglakeDeleteFile file;
	static constexpr int64_t MAX_I64 = 9223372036854775807LL;
	file.delete_file_id = GetBoundedInt(obj, "delete_file_id", 0, MAX_I64);
	file.data_file_id = GetBoundedInt(obj, "data_file_id", 0, MAX_I64);
	file.path = GetString(obj, "path");
	file.file_format = GetString(obj, "file_format");
	file.delete_count = GetBoundedInt(obj, "delete_count", 0, MAX_I64);
	file.file_size_bytes = GetBoundedInt(obj, "file_size_bytes", 0, MAX_I64);
	file.begin_snapshot = GetBoundedInt(obj, "begin_snapshot", 0, MAX_I64);
	return file;
}

yyjson_val *ParseObjectResponse(JsonDoc &doc, const string &what) {
	auto root = doc.Root();
	if (!root || !yyjson_is_obj(root)) {
		throw IOException("hoglake: malformed JSON object response for %s", what);
	}
	return root;
}

yyjson_val *ParseArrayResponse(JsonDoc &doc, const string &what) {
	auto root = doc.Root();
	if (!root || !yyjson_is_arr(root)) {
		throw IOException("hoglake: malformed JSON array response for %s", what);
	}
	return root;
}

} // namespace

//===--------------------------------------------------------------------===//
// Transport
//===--------------------------------------------------------------------===//

HoglakeApiClient::HoglakeApiClient(string endpoint_url, string catalog_name_p, HoglakeAuthOptions auth_p)
    : endpoint(std::move(endpoint_url)), catalog_name(std::move(catalog_name_p)), auth(std::move(auth_p)) {
	if (!auth.token.empty() && auth.UsesClientCredentials()) {
		throw InvalidInputException("hoglake: set either TOKEN or TOKEN_URL/CLIENT_ID/CLIENT_SECRET, not both");
	}
	if (auth.UsesClientCredentials() && (auth.client_id.empty() || auth.client_secret.empty())) {
		throw InvalidInputException("hoglake: TOKEN_URL requires CLIENT_ID and CLIENT_SECRET");
	}
	if (auth.UsesClientCredentials() && !StringUtil::StartsWith(auth.token_url, "http://")) {
		throw InvalidInputException("hoglake: TOKEN_URL must be an http:// URL (the vendored HTTP client is built "
		                            "without TLS), got \"%s\"",
		                            auth.token_url);
	}
	while (!endpoint.empty() && endpoint.back() == '/') {
		endpoint.pop_back();
	}
	if (StringUtil::StartsWith(endpoint, "https://")) {
		throw NotImplementedException("hoglake: https endpoints are not supported yet (the vendored HTTP client is "
		                              "built without TLS); use a plaintext in-cluster endpoint");
	}
	if (!StringUtil::StartsWith(endpoint, "http://")) {
		throw InvalidInputException("hoglake: endpoint must be an http:// URL, got \"%s\"", endpoint);
	}
}

string HoglakeApiClient::EncodeSegment(const string &segment) {
	static const char *hex = "0123456789ABCDEF";
	string result;
	for (auto c : segment) {
		auto uc = static_cast<unsigned char>(c);
		bool unreserved = (uc >= 'A' && uc <= 'Z') || (uc >= 'a' && uc <= 'z') || (uc >= '0' && uc <= '9') ||
		                  uc == '-' || uc == '_' || uc == '.' || uc == '~';
		if (unreserved) {
			result += static_cast<char>(c);
		} else {
			result += '%';
			result += hex[uc >> 4];
			result += hex[uc & 0xF];
		}
	}
	return result;
}

string HoglakeApiClient::CatalogPath(const string &suffix) const {
	return "/v1/catalogs/" + EncodeSegment(catalog_name) + suffix;
}

string HoglakeApiClient::TravelQuery(const HoglakeTravel &travel) {
	if (travel.snapshot.IsValid()) {
		return "?snapshot=" + to_string(travel.snapshot.GetIndex());
	}
	if (!travel.at_timestamp.empty()) {
		return "?at_timestamp=" + EncodeSegment(travel.at_timestamp);
	}
	return string();
}

//! A 401 is retried ONCE with a freshly minted token, which is safe for
//! writes too: hoglake answers 401 only before any catalog work starts, so a
//! 401 means the request did nothing. A fixed TOKEN cannot be refreshed, so
//! its 401 is final.
HoglakeApiClient::Response HoglakeApiClient::TryRequest(const string &method, const string &path,
                                                        const string &json_body, idx_t read_timeout_ms) {
	auto token = CurrentToken(read_timeout_ms);
	auto response = SendOnce(method, path, json_body, token, read_timeout_ms);
	if (response.status != 401 || !auth.UsesClientCredentials()) {
		return response;
	}
	InvalidateToken(token);
	return SendOnce(method, path, json_body, CurrentToken(read_timeout_ms), read_timeout_ms);
}

HoglakeApiClient::Response HoglakeApiClient::Request(const string &method, const string &path,
                                                     const string &json_body) {
	auto response = TryRequest(method, path, json_body);
	if (response.status == 0) {
		throw IOException("hoglake: %s %s%s failed: %s", method, endpoint, path, response.transport_error);
	}
	return response;
}

string HoglakeApiClient::CurrentToken(idx_t budget_ms) {
	if (!auth.UsesClientCredentials()) {
		return auth.token;
	}
	// one lock: threads that all find the token stale mint once
	std::lock_guard<std::mutex> guard(token_lock);
	if (cached_token.empty() || std::chrono::steady_clock::now() >= refresh_at) {
		MintToken(budget_ms);
	}
	return cached_token;
}

void HoglakeApiClient::InvalidateToken(const string &token) {
	std::lock_guard<std::mutex> guard(token_lock);
	if (cached_token == token) {
		cached_token.clear();
	}
}

void HoglakeApiClient::MintToken(idx_t budget_ms) {
	// split http://host[:port]/path into the client base and the request path
	auto scheme_end = auth.token_url.find("://");
	auto path_start = auth.token_url.find('/', scheme_end + 3);
	auto base = path_start == string::npos ? auth.token_url : auth.token_url.substr(0, path_start);
	auto token_path = path_start == string::npos ? string("/") : auth.token_url.substr(path_start);

	duckdb_httplib::Client client(base);
	// no wait outlasts the caller's budget (a commit attempt's time left)
	auto wait_ms = MinValue<idx_t>(budget_ms, 10000);
	client.set_connection_timeout(NumericCast<time_t>(wait_ms / 1000), NumericCast<time_t>((wait_ms % 1000) * 1000));
	client.set_read_timeout(NumericCast<time_t>(wait_ms / 1000), NumericCast<time_t>((wait_ms % 1000) * 1000));
	client.set_basic_auth(auth.client_id, auth.client_secret);
	duckdb_httplib::Headers headers {{"User-Agent", USER_AGENT}, {"Accept", "application/json"}};
	auto body = "grant_type=client_credentials&audience=" + EncodeSegment(auth.audience);
	auto result = client.Post(token_path, headers, body, "application/x-www-form-urlencoded");
	if (!result) {
		throw IOException("hoglake: could not reach the token endpoint %s: %s", auth.token_url,
		                  duckdb_httplib::to_string(result.error()));
	}
	if (result->status != 200) {
		// an RFC 6749 §5.2 error object; carries no secrets
		throw IOException("hoglake: token endpoint %s answered HTTP %d: %s", auth.token_url, result->status,
		                  result->body);
	}
	JsonDoc doc(result->body);
	auto root = doc.Root();
	if (!root || !yyjson_is_obj(root)) {
		throw IOException("hoglake: token endpoint %s returned a non-JSON body", auth.token_url);
	}
	auto access_token = GetString(root, "access_token");
	auto expires_in = GetBoundedInt(root, "expires_in", 0, 86400 * 365);
	if (access_token.empty() || expires_in <= 0) {
		throw IOException("hoglake: token endpoint %s returned no usable token", auth.token_url);
	}
	// refresh a minute early, or a fifth of the lifetime if that is shorter
	auto margin = MinValue<int64_t>(60, expires_in / 5);
	cached_token = access_token;
	refresh_at = std::chrono::steady_clock::now() + std::chrono::seconds(expires_in - margin);
}

HoglakeApiClient::Response HoglakeApiClient::SendOnce(const string &method, const string &path, const string &json_body,
                                                      const string &token, idx_t read_timeout_ms) {
	duckdb_httplib::Client client(endpoint);
	// connect and write keep their own limits, but never outlast the read
	// budget: for a commit attempt that is the time left before the deadline
	auto connect_ms = MinValue<idx_t>(read_timeout_ms, 10000);
	auto write_ms = MinValue<idx_t>(read_timeout_ms, 30000);
	client.set_connection_timeout(NumericCast<time_t>(connect_ms / 1000),
	                              NumericCast<time_t>((connect_ms % 1000) * 1000));
	client.set_read_timeout(NumericCast<time_t>(read_timeout_ms / 1000),
	                        NumericCast<time_t>((read_timeout_ms % 1000) * 1000));
	client.set_write_timeout(NumericCast<time_t>(write_ms / 1000), NumericCast<time_t>((write_ms % 1000) * 1000));
	duckdb_httplib::Headers headers {{"User-Agent", USER_AGENT}};
	if (!token.empty()) {
		headers.emplace("Authorization", "Bearer " + token);
	}

	duckdb_httplib::Result result;
	if (method == "GET") {
		result = client.Get(path, headers);
	} else if (method == "POST") {
		result = client.Post(path, headers, json_body, "application/json");
	} else if (method == "PUT") {
		result = client.Put(path, headers, json_body, "application/json");
	} else if (method == "PATCH") {
		result = client.Patch(path, headers, json_body, "application/json");
	} else if (method == "DELETE") {
		result = client.Delete(path, headers);
	} else {
		throw InternalException("hoglake: unknown HTTP method %s", method);
	}
	Response response;
	if (!result) {
		// no status arrived: refused/reset connection, or the read
		// timeout. Request() throws for this; TryRequest() hands it on
		response.transport_error = duckdb_httplib::to_string(result.error());
		return response;
	}
	response.status = result->status;
	response.body = result->body;
	if (result->has_header("Retry-After")) {
		auto retry_after = result->get_header_value("Retry-After");
		char *end = nullptr;
		auto parsed = std::strtoull(retry_after.c_str(), &end, 10);
		if (end == retry_after.c_str() + retry_after.size()) {
			response.retry_after_seconds = parsed;
		}
	}
	return response;
}

void HoglakeApiClient::ThrowFor(const Response &response, const string &what, bool travel_scoped) {
	string error = StringUtil::Format("HTTP %d", response.status);
	string detail;
	{
		JsonDoc doc(response.body);
		auto root = doc.Root();
		if (root && yyjson_is_obj(root)) {
			auto err = GetString(root, "error");
			if (!err.empty()) {
				error = err;
			}
			detail = GetString(root, "detail");
		}
	}
	auto message = StringUtil::Format("hoglake: %s failed: %s%s%s", what, error, detail.empty() ? "" : " — ", detail);
	if (response.status == 422 && error == "ambiguous_name") {
		// a lookup by name found two names that differ only by case and
		// neither spelled as asked (docs/identifier-case.md "Resolution").
		// Scoped to that one name, so it is a CatalogException even on a
		// request that carried a snapshot: never the travel refusal below
		throw CatalogException("%s (names that differ only by case, none spelled as typed: type one exactly as "
		                       "stored)",
		                       message);
	}
	// REQUEST-SCOPED refusals apply to every object of the catalog and
	// must propagate past the per-table containment boundaries (a
	// contained one makes a listing report an EMPTY schema — the
	// taxonomy's cardinal rule at the top of this file).
	//
	// Classification is by OUR OWN request shape: `travel_scoped` is
	// true iff this request carried a snapshot/at_timestamp selector,
	// which is knowable without reading the server's prose. A 422 on
	// such a request is unserviceable for every table, whatever the
	// responder worded (or whether it sent a JSON body at all), so a
	// proxy 422 or a future rewording cannot silently fall back to the
	// contained branch. The substring match survives only as a
	// secondary net for a NON-travel request whose body still names the
	// selector.
	auto lower_error = StringUtil::Lower(error + " " + detail);
	if (response.status == 422 &&
	    (travel_scoped || StringUtil::Contains(lower_error, "snapshot") ||
	     StringUtil::Contains(lower_error, "at_timestamp"))) {
		throw TransactionException("%s (the requested snapshot/timestamp cannot be served)", message);
	}
	switch (response.status) {
	case 400:
	case 422:
		throw InvalidInputException("%s", message);
	case 401:
		// the server's code (invalid_request, invalid_signature, expired, ...)
		// does not say which ATTACH option is at fault; this does
		if (!auth.Configured()) {
			throw PermissionException("%s (HTTP 401: the server requires a credential; ATTACH with TOKEN '...' or "
			                          "TOKEN_URL, CLIENT_ID and CLIENT_SECRET)",
			                          message);
		}
		if (!auth.UsesClientCredentials()) {
			throw PermissionException("%s (HTTP 401: the server refused TOKEN; a fixed token is never refreshed)",
			                          message);
		}
		throw PermissionException("%s (HTTP 401: the server refused the token minted from %s, also after minting "
		                          "a fresh one)",
		                          message, auth.token_url);
	case 403:
		throw PermissionException("%s (HTTP 403: the credential lacks the scope this needs on catalog \"%s\")",
		                          message, catalog_name);
	case 404:
		throw CatalogException("%s", message);
	case 409:
		throw TransactionException("%s", message);
	case 410:
		// REQUEST-SCOPED by construction: the requested snapshot/
		// timestamp is below the expiry floor, so it applies to every
		// object of the catalog. TransactionException is outside the
		// catalog containment set on purpose — containing it would make
		// a listing report an EMPTY schema instead of failing (the
		// taxonomy's cardinal rule at the top of this file).
		throw TransactionException("%s (this history is below the catalog's expiry floor; the transaction's pinned "
		                           "snapshot can no longer be read — start a new transaction)",
		                           message);
	case 503:
		// The server says whether a 503 invites a retry: Retry-After
		// rides the definite ones and the unknown outcomes whose replay
		// converges, and is withheld from a commit_outcome_unknown whose
		// blind replay would apply twice, undo a later write or be refused
		// as already applied (a DDL, an options patch, a containment
		// change, an offset commit). Every ThrowFor caller is outside the
		// commit loop (hoglake_transaction.cpp decides for itself), so that
		// one gets the same exception with a message that does not call it
		// retryable.
		if (error == "commit_outcome_unknown" && response.retry_after_seconds == 0) {
			throw IOException("%s (the operation may have been applied; read the object before retrying)", message);
		}
		throw IOException("%s (retryable commit backpressure)", message);
	default:
		throw IOException("%s", message);
	}
}

//===--------------------------------------------------------------------===//
// Catalogs
//===--------------------------------------------------------------------===//

HoglakeCatalogInfo HoglakeApiClient::GetCatalog() {
	auto catalog = TryGetCatalog();
	if (!catalog) {
		throw CatalogException("hoglake: catalog \"%s\" does not exist at %s", catalog_name, endpoint);
	}
	return *catalog;
}

unique_ptr<HoglakeCatalogInfo> HoglakeApiClient::TryGetCatalog() {
	auto response = Request("GET", CatalogPath(""), string());
	if (response.status == 404) {
		return nullptr;
	}
	if (response.status != 200) {
		ThrowFor(response, "GET catalog");
	}
	JsonDoc doc(response.body);
	return make_uniq<HoglakeCatalogInfo>(ParseCatalogInfo(ParseObjectResponse(doc, "GET catalog")));
}

HoglakeCatalogInfo HoglakeApiClient::CreateCatalog(const string &data_path) {
	JsonMutDoc body;
	auto root = yyjson_mut_obj(body.doc);
	yyjson_mut_doc_set_root(body.doc, root);
	yyjson_mut_obj_add_strcpy(body.doc, root, "name", catalog_name.c_str());
	yyjson_mut_obj_add_strcpy(body.doc, root, "data_path", data_path.c_str());
	AddDDLMetadata(body, root, "CREATE CATALOG " + catalog_name, !Authenticated());
	auto response = Request("POST", "/v1/catalogs", body.Write());
	if (response.status != 201) {
		ThrowFor(response, "create catalog");
	}
	JsonDoc doc(response.body);
	return ParseCatalogInfo(ParseObjectResponse(doc, "create catalog"));
}

//===--------------------------------------------------------------------===//
// Namespaces
//===--------------------------------------------------------------------===//

vector<HoglakeNamespaceInfo> HoglakeApiClient::ListNamespaces() {
	auto response = Request("GET", CatalogPath("/namespaces"), string());
	if (response.status != 200) {
		ThrowFor(response, "list namespaces");
	}
	JsonDoc doc(response.body);
	auto root = ParseArrayResponse(doc, "list namespaces");
	vector<HoglakeNamespaceInfo> result;
	size_t idx, max;
	yyjson_val *ns;
	yyjson_arr_foreach(root, idx, max, ns) {
		result.push_back(ParseNamespaceInfo(ns));
	}
	return result;
}

unique_ptr<HoglakeNamespaceInfo> HoglakeApiClient::TryGetNamespace(const string &ns) {
	auto response = Request("GET", CatalogPath("/namespaces/" + EncodeSegment(ns)), string());
	if (response.status == 404) {
		return nullptr;
	}
	if (response.status != 200) {
		ThrowFor(response, "GET namespace \"" + ns + "\"");
	}
	JsonDoc doc(response.body);
	auto info = make_uniq<HoglakeNamespaceInfo>(ParseNamespaceInfo(ParseObjectResponse(doc, "GET namespace")));
	// a server that resolves case answers the STORED spelling, and the
	// caller builds paths and commit names from it (DESIGN.md "Identifier
	// case"). Adopt it only when it is the name we asked for after
	// folding ASCII case (CIEquals is exactly that fold); anything else
	// is some other namespace, never something to write into
	if (!StringUtil::CIEquals(info->name, ns)) {
		throw IOException("hoglake: GET namespace \"%s\" answered namespace \"%s\", which is not the requested name "
		                  "ignoring case; refusing to use it",
		                  ns, info->name);
	}
	return info;
}

void HoglakeApiClient::CreateNamespace(const string &name) {
	JsonMutDoc body;
	auto root = yyjson_mut_obj(body.doc);
	yyjson_mut_doc_set_root(body.doc, root);
	yyjson_mut_obj_add_strcpy(body.doc, root, "name", name.c_str());
	AddDDLMetadata(body, root, "CREATE SCHEMA " + name, !Authenticated());
	auto response = Request("POST", CatalogPath("/namespaces"), body.Write());
	if (response.status != 201) {
		ThrowFor(response, "create namespace \"" + name + "\"");
	}
}

//===--------------------------------------------------------------------===//
// Tables
//===--------------------------------------------------------------------===//

vector<HoglakeTableSummary> HoglakeApiClient::ListTables(const string &ns) {
	auto response = Request("GET", CatalogPath("/namespaces/" + EncodeSegment(ns) + "/tables"), string());
	if (response.status != 200) {
		ThrowFor(response, "list tables in \"" + ns + "\"");
	}
	JsonDoc doc(response.body);
	auto root = ParseArrayResponse(doc, "list tables");
	vector<HoglakeTableSummary> result;
	size_t idx, max;
	yyjson_val *table;
	yyjson_arr_foreach(root, idx, max, table) {
		HoglakeTableSummary summary;
		summary.name = GetString(table, "name");
		summary.table_uuid = GetString(table, "table_uuid");
		result.push_back(std::move(summary));
	}
	return result;
}

unique_ptr<HoglakeTableInfo> HoglakeApiClient::TryGetTable(const string &ns, const string &table,
                                                           const HoglakeTravel &travel, bool *ambiguous) {
	auto path = CatalogPath("/namespaces/" + EncodeSegment(ns) + "/tables/" + EncodeSegment(table)) +
	            TravelQuery(travel);
	auto response = Request("GET", path, string());
	if (response.status == 404) {
		return nullptr;
	}
	if (ambiguous && IsAmbiguousName(response.status, response.body)) {
		*ambiguous = true;
		return nullptr;
	}
	if (response.status != 200) {
		ThrowFor(response, "GET table \"" + ns + "." + table + "\"", !travel.IsHead());
	}
	JsonDoc doc(response.body);
	auto info = make_uniq<HoglakeTableInfo>(ParseTableInfo(ParseObjectResponse(doc, "GET table")));
	RequireFoldEqualAnswer(ns, table, info->name);
	return info;
}

string HoglakeApiClient::TryResolveTableName(const string &ns, const string &table, const HoglakeTravel &travel,
                                             bool &ambiguous) {
	ambiguous = false;
	// totals=false: the identity read, which reads no file metadata
	auto query = TravelQuery(travel);
	auto path = CatalogPath("/namespaces/" + EncodeSegment(ns) + "/tables/" + EncodeSegment(table)) + query +
	            (query.empty() ? "?" : "&") + "totals=false";
	auto response = Request("GET", path, string());
	if (response.status == 404) {
		return string();
	}
	if (IsAmbiguousName(response.status, response.body)) {
		ambiguous = true;
		return string();
	}
	if (response.status != 200) {
		ThrowFor(response, "GET table \"" + ns + "." + table + "\"", !travel.IsHead());
	}
	JsonDoc doc(response.body);
	auto name = GetString(ParseObjectResponse(doc, "GET table"), "name");
	RequireFoldEqualAnswer(ns, table, name);
	return name;
}

HoglakeTableInfo HoglakeApiClient::CreateTable(const string &ns, const string &name,
                                               const vector<HoglakeColumnDef> &columns) {
	JsonMutDoc body;
	auto root = yyjson_mut_obj(body.doc);
	yyjson_mut_doc_set_root(body.doc, root);
	yyjson_mut_obj_add_strcpy(body.doc, root, "name", name.c_str());
	AddDDLMetadata(body, root, "CREATE TABLE " + ns + "." + name, !Authenticated());
	auto cols = yyjson_mut_obj_add_arr(body.doc, root, "columns");
	for (auto &col : columns) {
		auto col_obj = yyjson_mut_arr_add_obj(body.doc, cols);
		yyjson_mut_obj_add_strcpy(body.doc, col_obj, "name", col.name.c_str());
		yyjson_mut_obj_add_strcpy(body.doc, col_obj, "type", col.type.c_str());
		yyjson_mut_obj_add_bool(body.doc, col_obj, "nullable", col.nullable);
		if (col.type == "decimal") {
			auto params = yyjson_mut_obj_add_obj(body.doc, col_obj, "type_params");
			yyjson_mut_obj_add_int(body.doc, params, "precision", col.precision);
			yyjson_mut_obj_add_int(body.doc, params, "scale", col.scale);
		}
	}
	auto response = Request("POST", CatalogPath("/namespaces/" + EncodeSegment(ns) + "/tables"), body.Write());
	if (response.status != 201) {
		ThrowFor(response, "create table \"" + ns + "." + name + "\"");
	}
	JsonDoc doc(response.body);
	return ParseTableInfo(ParseObjectResponse(doc, "create table"));
}

HoglakeCommitResult HoglakeApiClient::DropTable(const string &ns, const string &table,
                                                const string &expected_table_uuid) {
	auto response = Request("DELETE",
	                        CatalogPath("/namespaces/" + EncodeSegment(ns) + "/tables/" + EncodeSegment(table)) +
	                            DDLMetadataQuery("DROP TABLE " + ns + "." + table, !Authenticated()) +
	                            ExpectedTableQuery(expected_table_uuid, "&"),
	                        string());
	if (response.status != 200) {
		ThrowFor(response, "drop table \"" + ns + "." + table + "\"");
	}
	JsonDoc doc(response.body);
	return ParseCommitResult(ParseObjectResponse(doc, "drop table"));
}

//===--------------------------------------------------------------------===//
// Views
//===--------------------------------------------------------------------===//

vector<HoglakeViewInfo> HoglakeApiClient::ListViews(const string &ns) {
	auto response = Request("GET", CatalogPath("/namespaces/" + EncodeSegment(ns) + "/views"), string());
	if (response.status != 200) {
		ThrowFor(response, "list views in \"" + ns + "\"");
	}
	JsonDoc doc(response.body);
	auto root = ParseArrayResponse(doc, "list views");
	vector<HoglakeViewInfo> result;
	size_t idx, max;
	yyjson_val *view;
	yyjson_arr_foreach(root, idx, max, view) {
		result.push_back(ParseViewInfo(view));
	}
	return result;
}

HoglakeViewInfo HoglakeApiClient::CreateView(const string &ns, const string &name, const string &sql,
                                             const string &dialect) {
	JsonMutDoc body;
	auto root = yyjson_mut_obj(body.doc);
	yyjson_mut_doc_set_root(body.doc, root);
	yyjson_mut_obj_add_strcpy(body.doc, root, "name", name.c_str());
	yyjson_mut_obj_add_strcpy(body.doc, root, "sql", sql.c_str());
	yyjson_mut_obj_add_strcpy(body.doc, root, "dialect", dialect.c_str());
	AddDDLMetadata(body, root, "CREATE VIEW " + ns + "." + name, !Authenticated());
	auto response = Request("POST", CatalogPath("/namespaces/" + EncodeSegment(ns) + "/views"), body.Write());
	if (response.status != 201) {
		ThrowFor(response, "create view \"" + ns + "." + name + "\"");
	}
	JsonDoc doc(response.body);
	return ParseViewInfo(ParseObjectResponse(doc, "create view"));
}

HoglakeCommitResult HoglakeApiClient::DropView(const string &ns, const string &view) {
	auto response = Request("DELETE",
	                        CatalogPath("/namespaces/" + EncodeSegment(ns) + "/views/" + EncodeSegment(view)) +
	                            DDLMetadataQuery("DROP VIEW " + ns + "." + view, !Authenticated()),
	                        string());
	if (response.status != 200) {
		ThrowFor(response, "drop view \"" + ns + "." + view + "\"");
	}
	JsonDoc doc(response.body);
	return ParseCommitResult(ParseObjectResponse(doc, "drop view"));
}

//===--------------------------------------------------------------------===//
// Read planning
//===--------------------------------------------------------------------===//

vector<HoglakeScanFile> HoglakeApiClient::PlanScan(const string &ns, const string &table,
                                                   const HoglakeTravel &travel) {
	auto path = CatalogPath("/namespaces/" + EncodeSegment(ns) + "/tables/" + EncodeSegment(table) + "/scan") +
	            TravelQuery(travel);
	auto response = Request("GET", path, string());
	if (response.status != 200) {
		ThrowFor(response, "plan scan of \"" + ns + "." + table + "\"", !travel.IsHead());
	}
	JsonDoc doc(response.body);
	auto root = ParseArrayResponse(doc, "plan scan");
	vector<HoglakeScanFile> result;
	size_t idx, max;
	yyjson_val *entry;
	yyjson_arr_foreach(root, idx, max, entry) {
		HoglakeScanFile scan_file;
		auto data_file = yyjson_obj_get(entry, "data_file");
		if (!data_file || !yyjson_is_obj(data_file)) {
			throw IOException("hoglake: scan plan entry without data_file");
		}
		scan_file.data_file = ParseDataFile(data_file);
		auto delete_file = yyjson_obj_get(entry, "delete_file");
		if (delete_file && yyjson_is_obj(delete_file)) {
			scan_file.has_delete_file = true;
			scan_file.delete_file = ParseDeleteFile(delete_file);
		}
		result.push_back(std::move(scan_file));
	}
	return result;
}


//===--------------------------------------------------------------------===//
// Commits
//===--------------------------------------------------------------------===//

HoglakeCommitOutcome HoglakeApiClient::TryCommit(const HoglakeCommitRequest &request, idx_t read_timeout_ms) {
	JsonMutDoc body;
	auto root = yyjson_mut_obj(body.doc);
	yyjson_mut_doc_set_root(body.doc, root);
	if (!request.idempotency_key.empty()) {
		yyjson_mut_obj_add_strcpy(body.doc, root, "idempotency_key", request.idempotency_key.c_str());
	}
	if (request.read_snapshot.IsValid()) {
		yyjson_mut_obj_add_int(body.doc, root, "read_snapshot",
		                       NumericCast<int64_t>(request.read_snapshot.GetIndex()));
	}
	auto appends = yyjson_mut_obj_add_arr(body.doc, root, "appends");
	for (auto &append : request.appends) {
		auto append_obj = yyjson_mut_arr_add_obj(body.doc, appends);
		yyjson_mut_obj_add_strcpy(body.doc, append_obj, "namespace", append.namespace_name.c_str());
		yyjson_mut_obj_add_strcpy(body.doc, append_obj, "table", append.table_name.c_str());
		if (!append.expected_table_uuid.empty()) {
			yyjson_mut_obj_add_strcpy(body.doc, append_obj, "expected_table_uuid",
			                          append.expected_table_uuid.c_str());
		}
		auto files = yyjson_mut_obj_add_arr(body.doc, append_obj, "files");
		for (auto &file : append.files) {
			auto file_obj = yyjson_mut_arr_add_obj(body.doc, files);
			yyjson_mut_obj_add_strcpy(body.doc, file_obj, "path", file.path.c_str());
			yyjson_mut_obj_add_int(body.doc, file_obj, "record_count", file.record_count);
			yyjson_mut_obj_add_int(body.doc, file_obj, "file_size_bytes", file.file_size_bytes);
			if (file.footer_size.IsValid()) {
				yyjson_mut_obj_add_int(body.doc, file_obj, "footer_size",
				                       NumericCast<int64_t>(file.footer_size.GetIndex()));
			}
			if (file.has_partition_values) {
				auto values = yyjson_mut_obj_add_arr(body.doc, file_obj, "partition_values");
				for (auto &value : file.partition_values) {
					if (value.IsNull()) {
						yyjson_mut_arr_add_null(body.doc, values);
					} else {
						yyjson_mut_arr_add_strcpy(body.doc, values, StringValue::Get(value).c_str());
					}
				}
			}
		}
	}
	if (!request.deletes.empty()) {
		auto deletes = yyjson_mut_obj_add_arr(body.doc, root, "deletes");
		for (auto &table_deletes : request.deletes) {
			auto deletes_obj = yyjson_mut_arr_add_obj(body.doc, deletes);
			yyjson_mut_obj_add_strcpy(body.doc, deletes_obj, "namespace", table_deletes.namespace_name.c_str());
			yyjson_mut_obj_add_strcpy(body.doc, deletes_obj, "table", table_deletes.table_name.c_str());
			if (!table_deletes.expected_table_uuid.empty()) {
				yyjson_mut_obj_add_strcpy(body.doc, deletes_obj, "expected_table_uuid",
				                          table_deletes.expected_table_uuid.c_str());
			}
			auto files = yyjson_mut_obj_add_arr(body.doc, deletes_obj, "files");
			for (auto &file : table_deletes.files) {
				auto file_obj = yyjson_mut_arr_add_obj(body.doc, files);
				yyjson_mut_obj_add_int(body.doc, file_obj, "data_file_id", file.data_file_id);
				yyjson_mut_obj_add_strcpy(body.doc, file_obj, "path", file.path.c_str());
				yyjson_mut_obj_add_int(body.doc, file_obj, "delete_count", file.delete_count);
				yyjson_mut_obj_add_int(body.doc, file_obj, "file_size_bytes", file.file_size_bytes);
			}
		}
	}
	if (!request.author.empty()) {
		yyjson_mut_obj_add_strcpy(body.doc, root, "author", request.author.c_str());
	}
	if (!request.message.empty()) {
		yyjson_mut_obj_add_strcpy(body.doc, root, "message", request.message.c_str());
	}

	auto path = CatalogPath("/commit");
	auto response = TryRequest("POST", path, body.Write(), read_timeout_ms);
	HoglakeCommitOutcome outcome;
	outcome.status = response.status;
	outcome.retry_after_seconds = response.retry_after_seconds;
	if (response.status == 0) {
		// the request may have reached the server (a lost
		// acknowledgement in transport); the caller decides
		outcome.error = "no_response";
		outcome.detail = StringUtil::Format("POST %s%s: %s", endpoint, path, response.transport_error);
		return outcome;
	}
	if (response.status == 200) {
		outcome.success = true;
		JsonDoc doc(response.body);
		outcome.result = ParseCommitResult(ParseObjectResponse(doc, "commit"));
		return outcome;
	}
	JsonDoc doc(response.body);
	auto error_root = doc.Root();
	if (error_root && yyjson_is_obj(error_root)) {
		outcome.error = GetString(error_root, "error");
		outcome.detail = GetString(error_root, "detail");
	}
	if (outcome.error.empty()) {
		outcome.error = StringUtil::Format("HTTP %d", response.status);
	}
	return outcome;
}


HoglakeTableInfo HoglakeApiClient::AlterTable(const string &ns, const string &table,
                                              const vector<HoglakeAlterOp> &ops, const string &expected_table_uuid) {
	JsonMutDoc body;
	auto root = yyjson_mut_obj(body.doc);
	yyjson_mut_doc_set_root(body.doc, root);
	AddDDLMetadata(body, root, "ALTER TABLE " + ns + "." + table, !Authenticated());
	auto ops_arr = yyjson_mut_obj_add_arr(body.doc, root, "ops");
	for (auto &op : ops) {
		auto op_obj = yyjson_mut_arr_add_obj(body.doc, ops_arr);
		yyjson_mut_obj_add_strcpy(body.doc, op_obj, "op", op.op.c_str());
		if (op.op == "add_column") {
			auto col_obj = yyjson_mut_obj_add_obj(body.doc, op_obj, "column");
			yyjson_mut_obj_add_strcpy(body.doc, col_obj, "name", op.column.name.c_str());
			yyjson_mut_obj_add_strcpy(body.doc, col_obj, "type", op.column.type.c_str());
			yyjson_mut_obj_add_bool(body.doc, col_obj, "nullable", op.column.nullable);
			if (op.column.type == "decimal") {
				auto params = yyjson_mut_obj_add_obj(body.doc, col_obj, "type_params");
				yyjson_mut_obj_add_int(body.doc, params, "precision", op.column.precision);
				yyjson_mut_obj_add_int(body.doc, params, "scale", op.column.scale);
			}
		} else if (op.op == "drop_column" || op.op == "promote_column") {
			yyjson_mut_obj_add_strcpy(body.doc, op_obj, "name", op.name.c_str());
			if (op.op == "promote_column") {
				yyjson_mut_obj_add_strcpy(body.doc, op_obj, "to", op.to.c_str());
			}
		} else if (op.op == "rename_column") {
			yyjson_mut_obj_add_strcpy(body.doc, op_obj, "from", op.from.c_str());
			yyjson_mut_obj_add_strcpy(body.doc, op_obj, "to", op.to.c_str());
		} else if (op.op == "rename_table") {
			yyjson_mut_obj_add_strcpy(body.doc, op_obj, "new_name", op.new_name.c_str());
		} else if (op.op == "set_partition_spec") {
			auto fields = yyjson_mut_obj_add_arr(body.doc, op_obj, "fields");
			for (auto &field : op.fields) {
				auto field_obj = yyjson_mut_arr_add_obj(body.doc, fields);
				yyjson_mut_obj_add_int(body.doc, field_obj, "source_field_id", field.source_field_id);
				yyjson_mut_obj_add_strcpy(body.doc, field_obj, "transform", field.transform.c_str());
				if (field.transform == "bucket") {
					yyjson_mut_obj_add_int(body.doc, field_obj, "transform_param", field.transform_param);
				}
			}
		} else if (op.op == "set_sort_order") {
			auto fields = yyjson_mut_obj_add_arr(body.doc, op_obj, "sort_fields");
			for (auto &field : op.sort_fields) {
				auto field_obj = yyjson_mut_arr_add_obj(body.doc, fields);
				yyjson_mut_obj_add_int(body.doc, field_obj, "source_field_id", field.source_field_id);
				yyjson_mut_obj_add_strcpy(body.doc, field_obj, "direction", field.direction.c_str());
				yyjson_mut_obj_add_strcpy(body.doc, field_obj, "null_order", field.null_order.c_str());
			}
		} else {
			throw InternalException("hoglake: unknown alter op %s", op.op);
		}
	}
	auto response = Request(
	    "POST",
	    CatalogPath("/namespaces/" + EncodeSegment(ns) + "/tables/" + EncodeSegment(table) + "/alter") +
	        ExpectedTableQuery(expected_table_uuid, "?"),
	    body.Write());
	if (response.status != 200) {
		ThrowFor(response, "alter table \"" + ns + "." + table + "\"");
	}
	JsonDoc doc(response.body);
	return ParseTableInfo(ParseObjectResponse(doc, "alter table"));
}


//===--------------------------------------------------------------------===//
// Snapshots / maintenance
//===--------------------------------------------------------------------===//

HoglakeSnapshotResolution HoglakeApiClient::ResolveSnapshot(const string &at_timestamp) {
	auto path = CatalogPath("/snapshots/resolve") + "?at_timestamp=" + EncodeSegment(at_timestamp);
	auto response = Request("GET", path, string());
	if (response.status != 200) {
		ThrowFor(response, "resolve snapshot", true);
	}
	JsonDoc doc(response.body);
	auto root = ParseObjectResponse(doc, "resolve snapshot");
	auto id = yyjson_obj_get(root, "snapshot_id");
	auto time = yyjson_obj_get(root, "snapshot_time");
	if (!id || yyjson_is_null(id) || !time || yyjson_is_null(time)) {
		throw IOException("hoglake: snapshot resolution requires snapshot_id and snapshot_time");
	}
	try {
		HoglakeSnapshotResolution result;
		result.snapshot_id = GetBoundedInt(root, "snapshot_id", 0, 9223372036854775807LL);
		result.snapshot_time = GetString(root, "snapshot_time");
		if (result.snapshot_time.empty()) {
			throw IOException("hoglake: snapshot resolution requires snapshot_time");
		}
		return result;
	} catch (const InvalidInputException &error) {
		throw IOException("hoglake: invalid snapshot resolution: %s", error.what());
	}
}

HoglakeApiClient::SnapshotPage HoglakeApiClient::ListSnapshots(idx_t after, idx_t limit) {
	auto path = CatalogPath("/snapshots") + "?after=" + to_string(after) + "&limit=" + to_string(limit);
	auto response = Request("GET", path, string());
	if (response.status != 200) {
		ThrowFor(response, "list snapshots");
	}
	JsonDoc doc(response.body);
	auto root = ParseObjectResponse(doc, "list snapshots");
	SnapshotPage page;
	page.has_more = GetBool(root, "has_more", false);
	auto snapshots = yyjson_obj_get(root, "snapshots");
	size_t idx, max;
	yyjson_val *snap;
	yyjson_arr_foreach(snapshots, idx, max, snap) {
		HoglakeSnapshotInfo info;
		info.snapshot_id = GetBoundedInt(snap, "snapshot_id", 0, 9223372036854775807LL);
		info.snapshot_time = GetString(snap, "snapshot_time");
		info.schema_version = GetInt(snap, "schema_version");
		info.author = GetString(snap, "author");
		info.message = GetString(snap, "message");
		auto changes = yyjson_obj_get(snap, "changes");
		if (changes && yyjson_is_arr(changes)) {
			size_t c_idx, c_max;
			yyjson_val *change;
			yyjson_arr_foreach(changes, c_idx, c_max, change) {
				HoglakeSnapshotChange parsed;
				parsed.kind = GetString(change, "kind");
				parsed.object_id = GetInt(change, "object_id");
				info.changes.push_back(std::move(parsed));
			}
		}
		page.snapshots.push_back(std::move(info));
	}
	return page;
}

string HoglakeApiClient::RunMaintenance(const string &verb, optional_idx batch) {
	auto path = CatalogPath("/maintenance/" + verb);
	if (batch.IsValid()) {
		path += "?batch=" + to_string(batch.GetIndex());
	}
	auto response = Request("POST", path, string());
	if (response.status != 200) {
		ThrowFor(response, "maintenance " + verb);
	}
	return response.body;
}

} // namespace duckdb
