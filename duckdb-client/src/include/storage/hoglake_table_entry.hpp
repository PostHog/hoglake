//===----------------------------------------------------------------------===//
// HoglakeTableEntry: a hoglake table bound at the transaction's pinned
// snapshot. Carries the wire identity (table_uuid, field ids, specs)
// the scan/write paths need.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "common/hoglake_wire.hpp"
#include "rest/hoglake_api_client.hpp"

namespace duckdb {
class HoglakeCatalog;

class HoglakeTableEntry : public TableCatalogEntry {
public:
	HoglakeTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info,
	                  HoglakeTableInfo table_info, HoglakeTravel read_travel, bool writes_refused);

	const HoglakeTableInfo &GetWireInfo() const {
		return table_info;
	}
	const string &GetTableUUID() const {
		return table_info.table_uuid;
	}
	//! Every entry reads at a fixed travel: the transaction pin for
	//! ordinary entries, the DDL commit's snapshot for tables
	//! created/altered inside the transaction, the AT clause for
	//! travel-pinned entries.
	const HoglakeTravel &GetReadTravel() const {
		return read_travel;
	}
	//! true for AT (VERSION/TIMESTAMP) entries: writes are refused
	bool IsTravelPinned() const {
		return writes_refused;
	}
	//! a table of a remote schema: read at its own pin, never written
	//! (DESIGN.md "Remote schemas")
	bool IsRemote() const {
		return remote;
	}
	//! Throw before any upload when `what` would write a remote table.
	void RequireLocal(const char *what) const;

public:
	const ColumnList &GetColumns() const override;
	unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;
	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;
	TableStorageInfo GetStorageInfo(ClientContext &context) override;
	virtual_column_map_t GetVirtualColumns() const override;
	vector<column_t> GetRowIdColumns() const override;
	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

private:
	//! DuckDB 2.0 moved the column list out of TableCatalogEntry
	ColumnList columns;
	HoglakeTableInfo table_info;
	HoglakeTravel read_travel;
	bool writes_refused = false;
	bool remote = false;
};

} // namespace duckdb
