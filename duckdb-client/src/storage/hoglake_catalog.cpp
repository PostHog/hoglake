#include "storage/hoglake_catalog.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "storage/hoglake_delete.hpp"
#include "storage/hoglake_insert.hpp"
#include "storage/hoglake_table_entry.hpp"
#include "storage/hoglake_update.hpp"
#include "storage/hoglake_schema_entry.hpp"
#include "storage/hoglake_transaction.hpp"

namespace duckdb {

HoglakeCatalog::HoglakeCatalog(AttachedDatabase &db_p, HoglakeOptions options_p)
    : Catalog(db_p), options(std::move(options_p)) {
	api_client = make_uniq<HoglakeApiClient>(options.endpoint, options.catalog_name, options.auth);
}

HoglakeCatalog::~HoglakeCatalog() {
}

void HoglakeCatalog::Initialize(bool load_builtin) {
	// resolve the catalog on the server; optionally create it
	auto info = api_client->TryGetCatalog();
	if (!info) {
		if (!options.create_if_not_exists) {
			throw CatalogException("hoglake: catalog \"%s\" does not exist at %s (pass CREATE_IF_NOT_EXISTS true "
			                       "with a DATA_PATH to create it)",
			                       options.catalog_name, options.endpoint);
		}
		if (options.data_path.empty()) {
			throw InvalidInputException(
			    "hoglake: CREATE_IF_NOT_EXISTS requires DATA_PATH (an s3:// URI the catalog owns)");
		}
		if (GetAttached().IsReadOnly()) {
			// defense in depth (the attach option combination is already
			// refused): a read-only attach must never POST /catalogs
			throw InvalidInputException(
			    "hoglake: refusing to create catalog \"%s\" from a read-only attach", options.catalog_name);
		}
		auto created = api_client->CreateCatalog(options.data_path);
		data_path = created.data_path;
		capabilities.insert(created.capabilities.begin(), created.capabilities.end());
		return;
	}
	data_path = info->data_path;
	capabilities.insert(info->capabilities.begin(), info->capabilities.end());
}

optional_ptr<CatalogEntry> HoglakeCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	auto &hoglake_transaction = transaction.transaction->Cast<HoglakeTransaction>();
	auto schema_name = info.SchemaName().GetIdentifierName();
	if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ||
	    info.on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
		// a server that resolves case answers `team_5` for `TEAM_5`, and
		// creating `TEAM_5` beside it would make a twin (that the next
		// statement of an IF NOT EXISTS writes into). Such a server is
		// asked for the typed name before either form creates one: its own
		// refusal can be off (HOGLAKE_REFUSE_COLLIDING_NAMES=false). Against
		// an older server a plain CREATE SCHEMA checks the listing only and
		// keeps its request lines
		auto existing = hoglake_transaction.GetSchema(
		    schema_name, info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT || ResolvesNameCase());
		if (existing) {
			if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
				return existing.get();
			}
			throw CatalogException("hoglake: namespace \"%s\" already exists", schema_name);
		}
	} else if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException("CREATE OR REPLACE SCHEMA is not supported for hoglake (no namespace drop on "
		                              "the wire contract)");
	}
	// eager DDL: the server commit happens NOW and survives a rollback
	// of the surrounding transaction (documented divergence, DESIGN.md)
	api_client->CreateNamespace(schema_name);
	auto entry = make_uniq<HoglakeSchemaEntry>(*this, info, hoglake_transaction);
	return &hoglake_transaction.AddSchema(std::move(entry));
}

void HoglakeCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	throw NotImplementedException(
	    "DROP SCHEMA is not supported for hoglake: the wire contract has no namespace-drop operation");
}

void HoglakeCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	auto &transaction = HoglakeTransaction::Get(context, *this);
	transaction.ScanSchemas([&](HoglakeSchemaEntry &entry) { callback(entry); });
}

optional_ptr<SchemaCatalogEntry> HoglakeCatalog::LookupSchema(CatalogTransaction transaction,
                                                              const EntryLookupInfo &schema_lookup,
                                                              OnEntryNotFound if_not_found) {
	auto &schema_name = schema_lookup.GetEntryName();
	// namespace listing is head-only on the wire; the AT clause applies
	// at the TABLE lookup (HoglakeSchemaEntry::LookupEntry)
	auto &hoglake_transaction = transaction.transaction->Cast<HoglakeTransaction>();
	auto entry = hoglake_transaction.GetSchema(schema_name);
	if (!entry) {
		if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			throw CatalogException("hoglake: namespace \"%s\" not found in catalog \"%s\"", schema_name,
			                       options.catalog_name);
		}
		return nullptr;
	}
	return entry.get();
}

PhysicalOperator &HoglakeCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                    LogicalCreateTable &op, PhysicalOperator &plan) {
	// eager DDL: the table is created NOW (its own server snapshot, not
	// undone by rollback; the inserted rows still commit atomically at
	// COMMIT). Caveat: re-executing a cached plan (prepared statement)
	// re-runs the create and errors on the duplicate.
	auto &schema = op.schema.Cast<HoglakeSchemaEntry>();
	auto transaction = GetCatalogTransaction(context);
	auto entry = schema.CreateTable(transaction, *op.info);
	if (!entry) {
		throw CatalogException("hoglake: CREATE TABLE AS failed to create the table");
	}
	auto &table = entry->Cast<HoglakeTableEntry>();

	// the created table's types are the WIRE types, which can be wider
	// than the SELECT's (TINYINT/SMALLINT both map to wire "int" ->
	// INTEGER). The child plan must be cast to the wire types before it
	// reaches the parquet copy, or its narrower vectors are consumed at
	// the declared width (silent corruption)
	auto expected_types = table.GetTypes();
	if (expected_types.size() != plan.types.size()) {
		throw InternalException("hoglake: CTAS column count mismatch");
	}
	optional_ptr<PhysicalOperator> child = &plan;
	bool needs_cast = false;
	for (idx_t i = 0; i < expected_types.size(); i++) {
		if (expected_types[i] != plan.types[i]) {
			needs_cast = true;
			break;
		}
	}
	if (needs_cast) {
		vector<unique_ptr<Expression>> cast_exprs;
		for (idx_t i = 0; i < expected_types.size(); i++) {
			unique_ptr<Expression> expr = make_uniq<BoundReferenceExpression>(plan.types[i], i);
			if (expected_types[i] != plan.types[i]) {
				expr = BoundCastExpression::AddCastToType(context, std::move(expr), expected_types[i]);
			}
			cast_exprs.push_back(std::move(expr));
		}
		auto &proj =
		    planner.Make<PhysicalProjection>(expected_types, std::move(cast_exprs), plan.estimated_cardinality);
		proj.children.push_back(plan);
		child = &proj;
	}
	return HoglakeInsert::PlanInsert(context, planner, table, child);
}

PhysicalOperator &HoglakeCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                             optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into hoglake tables");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("ON CONFLICT clause not supported for insertion into hoglake tables");
	}
	if (!op.column_index_map.empty()) {
		plan = planner.ResolveDefaultsProjection(op, *plan);
	}
	auto &table = op.table.Cast<HoglakeTableEntry>();
	return HoglakeInsert::PlanInsert(context, planner, table, plan);
}

PhysicalOperator &HoglakeCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                             PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for deletion from hoglake tables");
	}
	// op.expressions = [rowid, filename, file_index, file_row_number]
	// (GetRowIdColumns order); the delete sink needs rowid + filename +
	// file_row_number (the rowid base attributes positions to the right
	// logical registration of a duplicate-registered path)
	vector<idx_t> row_id_indexes;
	for (auto expr_idx : {0, 1, 3}) {
		auto &bound_ref = op.expressions[expr_idx]->Cast<BoundReferenceExpression>();
		row_id_indexes.push_back(bound_ref.Index());
	}
	return HoglakeDelete::PlanDelete(context, planner, op.table.Cast<HoglakeTableEntry>(), plan,
	                                 std::move(row_id_indexes), true);
}

PhysicalOperator &HoglakeCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                             PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for updates of hoglake tables");
	}
	for (auto &expr : op.expressions) {
		if (expr->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			throw BinderException("SET DEFAULT is not supported for updates of hoglake tables");
		}
	}
	auto &table = op.table.Cast<HoglakeTableEntry>();
	table.RequireLocal("UPDATE");

	// embedded delete sink over the delete chunk the update operator
	// builds: [rowid, filename, file_index, file_row_number]
	vector<idx_t> row_id_indexes {0, 1, 3};
	auto &delete_op = HoglakeDelete::PlanDelete(context, planner, table, plan, std::move(row_id_indexes), false);

	// update expressions ordered by physical column index
	vector<unique_ptr<Expression>> expressions;
	unordered_map<idx_t, idx_t> expression_map;
	for (idx_t i = 0; i < op.columns.size(); i++) {
		expression_map[op.columns[i].index] = i;
	}
	for (idx_t i = 0; i < op.columns.size(); i++) {
		expressions.push_back(op.expressions[expression_map[i]]->Copy());
	}

	auto &update_op =
	    planner.Make<HoglakeUpdate>(table, op.columns, plan, delete_op, expressions).Cast<HoglakeUpdate>();
	vector<LogicalType> update_output_types;
	for (auto &expr : update_op.expressions) {
		update_output_types.push_back(expr->GetReturnType());
	}
	update_op.types = std::move(update_output_types);

	// updated rows flow into the ordinary insert path (copy + register)
	return HoglakeInsert::PlanInsert(context, planner, table, &update_op);
}

DatabaseSize HoglakeCatalog::GetDatabaseSize(ClientContext &context) {
	DatabaseSize size;
	size.free_blocks = 0;
	size.total_blocks = 0;
	size.used_blocks = 0;
	size.wal_size = 0;
	size.block_size = 0;
	size.bytes = 0;
	return size;
}

bool HoglakeCatalog::InMemory() {
	return false;
}

string HoglakeCatalog::GetDBPath() {
	return options.endpoint + "/" + options.catalog_name;
}

} // namespace duckdb
