//===----------------------------------------------------------------------===//
// HoglakeSchemaEntry: one hoglake namespace.
//
// Identifier policy (DESIGN.md "Identifier case"): DuckDB identifiers
// are case-insensitive and case-preserving, and hoglake resolves a name
// the same way: the exact spelling, else the one name equal to it after
// folding ASCII case; two such names and none spelled as typed are
// ambiguous (docs/identifier-case.md "Resolution"). A server that
// advertises case-insensitive-names-v1 applies that rule itself, so a
// typed table name is resolved by one GET for it at the transaction's
// pin; against an older server, and in a remote schema (whose host may
// still match exactly), the namespace's listing is resolved by the same
// rule. Every wire call and path then uses the STORED name the server
// returned. Creates send the typed case; a fold-equal existing name is a
// duplicate, DuckDB-style.
//
// Locking: `entry_lock` (recursive) guards every cache below. Lock
// order: entry_lock may be taken before the transaction lock (methods
// call transaction.Travel()); never the reverse. Entries are retired,
// never destroyed, while the transaction lives.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "rest/hoglake_api_client.hpp"

#include <mutex>

namespace duckdb {
class HoglakeCatalog;
class HoglakeTransaction;

class HoglakeSchemaEntry : public SchemaCatalogEntry {
public:
	HoglakeSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, HoglakeTransaction &transaction,
	                   bool remote = false);

	//! the server said "remote": true (listing or get-namespace): every
	//! table pins its own snapshot and the schema is read-only
	//! (DESIGN.md "Remote schemas")
	bool IsRemote() const {
		return remote;
	}
	//! Throw before any request when `what` would write a remote schema.
	void RequireLocal(const char *what) const;

public:
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override;
	optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info) override;
	optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
	                                       TableCatalogEntry &table) override;
	optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) override;
	optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction,
	                                               CreateTableFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction,
	                                              CreateCopyFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction,
	                                                CreatePragmaFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) override;
	optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info) override;
	void Alter(CatalogTransaction transaction, AlterInfo &info) override;
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void DropEntry(ClientContext &context, DropInfo &info) override;
	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;

private:
	HoglakeTransaction &Transaction(CatalogTransaction &transaction);
	//! The server resolves table names here (it advertises
	//! case-insensitive-names-v1 and the schema is local): lookups ask it
	//! for the typed name instead of resolving against the listing.
	bool ServerResolvesNames();
	// -- all *Internal methods require entry_lock held ---------------------
	//! load the case-insensitive index of the listing (head)
	void EnsureTableNamesInternal(HoglakeTransaction &transaction);
	//! The listed table a typed name resolves to, empty when none; throws
	//! when it is ambiguous
	string ResolveListedNameInternal(HoglakeTransaction &transaction, const string &typed_name);
	//! The table this transaction's own DDL made here (a create or a rename
	//! target) that a typed name resolves to, empty when none; throws when
	//! it is ambiguous
	string ResolveOwnNameInternal(const string &typed_name);
	//! The stored name that holds `typed_name` at head, for DDL conflict
	//! checks; empty when none. `ambiguous`: two fold-equal tables hold it
	//! and neither is spelled as typed.
	string HeadTableNameInternal(HoglakeTransaction &transaction, const string &typed_name, bool &ambiguous);
	//! This transaction's DDL made / removed `exact` here
	void RecordOwnNameInternal(const string &exact);
	void ForgetNameInternal(const string &exact);
	//! This transaction dropped or renamed away a table here whose name
	//! equals `typed_name` after folding ASCII case
	bool DroppedFoldEqualInternal(const string &typed_name);
	//! The cached entry for a stored name; rethrows a table's targeted
	//! error when it could not be represented
	optional_ptr<CatalogEntry> CachedTableInternal(const string &exact);
	optional_ptr<CatalogEntry> LookupTableInternal(HoglakeTransaction &transaction, const string &typed_name);
	optional_ptr<CatalogEntry> LookupTableAtInternal(HoglakeTransaction &transaction, const string &typed_name,
	                                                 const HoglakeTravel &travel);
	void LoadAllTablesInternal(HoglakeTransaction &transaction);
	//! Wrap a wire table into a HoglakeTableEntry and cache it (keyed by
	//! the server's exact name). An existing entry under that key is
	//! retired, never destroyed.
	CatalogEntry &CacheTableInternal(HoglakeTransaction &transaction, struct HoglakeTableInfo table_info,
	                                 const HoglakeTravel &read_travel, bool writes_refused);

private:
	bool remote;
	//! guards every member below (recursive: DDL paths re-enter lookup)
	std::recursive_mutex entry_lock;
	//! loaded table entries, by STORED name compared exactly: two tables
	//! whose names differ only by case are two entries
	unordered_map<string, unique_ptr<CatalogEntry>> tables;
	bool all_tables_loaded = false;
	//! the listing's case-insensitive index: a name -> the listed names
	//! fold-equal to it, kept in step with this transaction's DDL. Loaded
	//! for a listing (Scan), and for lookups where the server does not
	//! resolve names
	case_insensitive_map_t<vector<string>> table_names;
	bool table_names_loaded = false;
	//! where the server resolves names: typed spelling (exact) -> the
	//! stored name it answered at the pin, "" for none. Cleared by this
	//! transaction's DDL here
	unordered_map<string, string> table_lookups;
	//! tables this transaction's DDL made here (creates, rename targets),
	//! indexed like table_names: the pin predates them, so they resolve
	//! before the server is asked
	case_insensitive_map_t<vector<string>> own_tables;
	//! tables a listing (or lookup) could not represent in DuckDB
	//! (case-colliding columns, out-of-range wire metadata): exact server
	//! name -> the targeted error, rethrown on direct lookup so existence
	//! is never misreported as "does not exist"
	unordered_map<string, string> unrepresentable_tables;
	//! tables this transaction dropped or renamed away (eager server DDL):
	//! the pin predates the DDL, so server reads would resurrect them —
	//! filtered out of every lookup/listing (exact server names)
	unordered_set<string> dropped_tables;
	//! superseded entries (ALTER/DROP replace them); kept alive because
	//! the statement may still hold references
	vector<unique_ptr<CatalogEntry>> retired;
	//! AT (VERSION/TIMESTAMP) entries, keyed "<name>@<travel key>"
	unordered_map<string, unique_ptr<CatalogEntry>> travel_tables;
};

} // namespace duckdb
