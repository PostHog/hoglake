#include "storage/hoglake_multi_file_reader.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "common/hoglake_types.hpp"
#include "storage/hoglake_delete_filter.hpp"
#include "parquet_reader.hpp"
#include "storage/hoglake_multi_file_list.hpp"
#include "storage/hoglake_table_entry.hpp"
#include "storage/hoglake_transaction.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"

namespace duckdb {

HoglakeMultiFileReader::HoglakeMultiFileReader(HoglakeFunctionInfo &read_info_p) : read_info(read_info_p) {
	row_id_column = make_uniq<MultiFileColumnDefinition>("_hog_row_id", LogicalType::BIGINT);
	row_id_column->identifier = Value::INTEGER(HOG_ROW_ID_FIELD_ID);
}

HoglakeMultiFileReader::~HoglakeMultiFileReader() {
}

unique_ptr<MultiFileReader> HoglakeMultiFileReader::Copy() const {
	return make_uniq<HoglakeMultiFileReader>(read_info);
}

unique_ptr<MultiFileReader> HoglakeMultiFileReader::CreateInstance(const BoundTableFunction &table_function) {
	auto &function_info = table_function.function_info->Cast<HoglakeFunctionInfo>();
	return make_uniq<HoglakeMultiFileReader>(function_info);
}

shared_ptr<MultiFileList> HoglakeMultiFileReader::CreateFileList(ClientContext &context, const vector<string> &paths,
                                                                 const FileGlobInput &options) {
	return make_shared_ptr<HoglakeMultiFileList>(read_info);
}

bool HoglakeMultiFileReader::Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
                                  vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	// global columns: the table's live (flat) columns with parquet field
	// ids as identifiers - schema evolution binds by field id
	auto &wire = read_info.table.GetWireInfo();
	auto columns = wire.columns;
	std::sort(columns.begin(), columns.end(),
	          [](const HoglakeColumn &a, const HoglakeColumn &b) { return a.ordinal < b.ordinal; });
	for (auto &col : columns) {
		MultiFileColumnDefinition column(col.name, HoglakeTypes::ToDuckDBType(col));
		// columns added after a file was written read as NULL from it
		column.default_expression = ConstantExpression::FromValue(Value(column.type));
		column.identifier = Value::INTEGER(NumericCast<int32_t>(col.field_id));
		bind_data.schema.push_back(std::move(column));
	}
	bind_data.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
	names = StringsToIdentifiers(read_info.column_names);
	return_types = read_info.column_types;
	return true;
}

void HoglakeMultiFileReader::BindOptions(MultiFileOptions &options, MultiFileList &files,
                                         vector<LogicalType> &return_types, vector<Identifier> &names,
                                         MultiFileReaderBindData &bind_data) {
}

ReaderInitializeType HoglakeMultiFileReader::InitializeReader(MultiFileReaderData &reader_data,
                                                              const MultiFileBindData &bind_data,
                                                              const vector<MultiFileColumnDefinition> &global_columns,
                                                              const vector<ColumnIndex> &global_column_ids,
                                                              optional_ptr<TableFilterSet> table_filters,
                                                              ClientContext &context, MultiFileGlobalState &gstate) {
	auto &file_list = gstate.file_list.Cast<HoglakeMultiFileList>();
	auto &reader = *reader_data.reader;
	auto file_idx = reader.file_list_idx.GetIndex();
	auto &file_entry = file_list.GetFileEntry(file_idx);

	// read-your-own-DELETES: merge the positions this transaction has
	// already buffered for the file (earlier DELETE/UPDATE statements)
	// into the scan's delete mask — without this, a later DML statement
	// re-reads rows the transaction deleted and COMMITS resurrected /
	// doubled data. AT-clause (travel-pinned) entries stay historical:
	// uncommitted deletes never apply to them.
	set<idx_t> buffered;
	if (!read_info.table.IsTravelPinned()) {
		auto transaction = read_info.GetTransaction();
		auto ns = read_info.table.ParentSchema().name.GetIdentifierName();
		buffered =
		    transaction->GetBufferedDeletePositions(ns, read_info.table_name, file_entry.data_file.data_file_id);
	}
	if (file_entry.has_delete_file || !buffered.empty()) {
		auto delete_filter = make_uniq<HoglakeDeleteFilter>();
		if (file_entry.has_delete_file) {
			delete_filter->Initialize(context, file_entry.delete_file);
		}
		if (!buffered.empty()) {
			delete_filter->MergePositions(buffered);
		}
		reader.deletion_filter = std::move(delete_filter);
	}
	return MultiFileReader::InitializeReader(reader_data, bind_data, global_columns, global_column_ids, table_filters,
	                                         context, gstate);
}

//! The footer's own spelling of each top-level field, in the order of the
//! reader's columns. The parquet reader renames a field whose name equals an
//! earlier sibling's ignoring case (`USERID` beside `UserId` reads as
//! `USERID_1`), and that pair is exactly what the fold below has to see, so
//! the names come from the reader's parsed footer (data members only: no
//! parquet-extension symbol is linked). `fixed16` says the field is a
//! FIXED_LEN_BYTE_ARRAY of 16 bytes, which DuckDB reads as BLOB unless it
//! carries the UUID annotation.
struct FooterField {
	string name;
	bool fixed16;
};

static vector<FooterField> FooterFields(const string &file, BaseFileReader &reader) {
	if (reader.GetReaderType() != "Parquet") {
		throw IOException("hoglake: data file \"%s\" is read by a %s reader, not parquet", file,
		                  reader.GetReaderType());
	}
	// the field tree, flattened depth first under one root
	auto &schema = static_cast<ParquetReader &>(reader).metadata->metadata->schema;
	vector<FooterField> names;
	idx_t next = 1;
	while (next < schema.size() && names.size() < NumericCast<idx_t>(schema[0].num_children)) {
		auto &top = schema[next];
		names.push_back({top.name, !top.__isset.num_children && top.__isset.type &&
		                               top.type == duckdb_parquet::Type::FIXED_LEN_BYTE_ARRAY &&
		                               top.__isset.type_length && top.type_length == 16});
		idx_t pending = 1;
		while (pending > 0 && next < schema.size()) {
			auto &element = schema[next++];
			pending--;
			if (element.__isset.num_children) {
				pending += NumericCast<idx_t>(element.num_children);
			}
		}
	}
	if (names.size() != reader.columns.size()) {
		throw IOException("hoglake: data file \"%s\": its footer has %llu top-level fields but the reader has %llu "
		                  "columns, so its fields cannot be matched to the table's columns by name",
		                  file, names.size(), reader.columns.size());
	}
	return names;
}

//! Whether a field read as `field` may serve a column of type `column`
//! without changing a value: the same type, or a conversion the server's
//! compaction also accepts (ParquetRewriter.copyMode: int32 into long, a
//! float into double, a decimal of the same scale and no more precision;
//! a parquet int8/int16/uint8/uint16 is an int32 there). The mapper casts
//! whatever it is given, so a double under a long would read 1.5 as 2.
//! Two forms whose DuckDB type differs from the column's are kept because
//! the cast keeps every value: a JSON-annotated field under `string` (DuckDB's
//! JSON is VARCHAR under an alias, the bytes are the same), and an
//! unannotated FIXED_LEN_BYTE_ARRAY(16) under `uuid` (read as BLOB; the cast
//! takes the 16 bytes big-endian, as the UUID annotation does, and pyarrow
//! before 20 writes a uuid column this way). An unannotated variable-length
//! BYTE_ARRAY is NOT kept under either: BLOB::VARCHAR escapes every byte
//! outside printable ASCII (`é` reads as `\xC3\xA9`).
static bool IdlessFieldFits(const LogicalType &field, bool fixed16, const LogicalType &column) {
	if (field == column) {
		return true;
	}
	auto small_int = [&]() {
		switch (field.id()) {
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
			return true;
		default:
			return false;
		}
	};
	switch (column.id()) {
	case LogicalTypeId::INTEGER:
		return small_int();
	case LogicalTypeId::BIGINT:
		return small_int() || field.id() == LogicalTypeId::INTEGER || field.id() == LogicalTypeId::UINTEGER;
	case LogicalTypeId::DOUBLE:
		return field.id() == LogicalTypeId::FLOAT;
	case LogicalTypeId::VARCHAR:
		return field.id() == LogicalTypeId::VARCHAR;
	case LogicalTypeId::UUID:
		return field.id() == LogicalTypeId::BLOB && fixed16;
	case LogicalTypeId::DECIMAL:
		return field.id() == LogicalTypeId::DECIMAL && DecimalType::GetScale(field) == DecimalType::GetScale(column) &&
		       DecimalType::GetWidth(field) <= DecimalType::GetWidth(column);
	default:
		return false;
	}
}

//! Binds the fields of a file that carry no field id (a registered external
//! file, hog_data_file.missing_field_ids) by the rule of
//! docs/identifier-case.md "Ingestion and file registration": a field with
//! an id binds by id; an id-less field binds to the column spelled exactly
//! like it, else to the column it equals after folding ASCII case, when it
//! is that column's only such field; two candidates, both exact or both
//! only after folding, are an error, never the first. A bound field whose
//! type does not fit the column (IdlessFieldFits) is an error too. A column
//! some field already carries by id takes no id-less field.
//! Binding means giving the field the column's id, so the ordinary field-id
//! mapping does the rest. Every other id-less field gets an id no column
//! has, because FieldIdMapper stops at the first field without one. The ids
//! stay on this reader, which serves this one scan.
//! (Two columns fold-equal to one field cannot occur here: a table with
//! fold-equal columns is refused when it is bound, CacheTableInternal.)
static void BindIdlessFields(const string &file, vector<MultiFileColumnDefinition> &local_columns,
                             const vector<FooterField> &fields,
                             const vector<MultiFileColumnDefinition> &global_columns) {
	unordered_set<int32_t> carried;
	vector<idx_t> idless;
	for (idx_t i = 0; i < local_columns.size(); i++) {
		if (local_columns[i].identifier.IsNull()) {
			idless.push_back(i);
		} else {
			carried.insert(local_columns[i].GetIdentifierFieldId());
		}
	}
	vector<Value> assigned(local_columns.size());
	for (auto &column : global_columns) {
		auto field_id = column.GetIdentifierFieldId();
		if (carried.count(field_id)) {
			continue;
		}
		auto &column_name = column.name.GetIdentifierName();
		vector<idx_t> exact, folded;
		for (auto i : idless) {
			if (fields[i].name == column_name) {
				exact.push_back(i);
			} else if (StringUtil::CIEquals(fields[i].name, column_name)) {
				// CIEquals folds ASCII A-Z only, which is the fold
				folded.push_back(i);
			}
		}
		if (exact.size() > 1) {
			throw InvalidInputException(
			    "hoglake: data file \"%s\" has %llu fields spelled exactly \"%s\" and no field ids; which of them "
			    "holds column \"%s\" is ambiguous, so the file cannot be read. Rewrite the file with field ids or "
			    "with one field for the column",
			    file, exact.size(), column_name, column_name);
		}
		auto &candidates = exact.empty() ? folded : exact;
		if (candidates.size() > 1) {
			vector<string> names;
			for (auto i : candidates) {
				names.push_back("\"" + fields[i].name + "\"");
			}
			throw InvalidInputException(
			    "hoglake: data file \"%s\" has no field ids for its fields %s, which all match column \"%s\" when "
			    "ASCII case is ignored; which of them holds the column is ambiguous, so the file cannot be read. "
			    "Rewrite the file with field ids or with one field for the column",
			    file, StringUtil::Join(names, ", "), column_name);
		}
		if (!candidates.empty()) {
			auto &field = local_columns[candidates[0]];
			if (!IdlessFieldFits(field.type, fields[candidates[0]].fixed16, column.type)) {
				throw InvalidInputException(
				    "hoglake: data file \"%s\" has no field id for its field \"%s\" (%s), which matches column \"%s\" "
				    "(%s) by name; reading it would convert its values, so the file cannot be read. Rewrite the file "
				    "with the column's type or with field ids",
				    file, fields[candidates[0]].name, field.type.ToString(), column_name, column.type.ToString());
			}
			assigned[candidates[0]] = Value::INTEGER(field_id);
		}
	}
	// field ids are non-negative, so these match no column
	int32_t unbound = NumericLimits<int32_t>::Minimum();
	for (auto i : idless) {
		local_columns[i].identifier = assigned[i].IsNull() ? Value::INTEGER(unbound++) : assigned[i];
	}
}

ReaderInitializeType HoglakeMultiFileReader::CreateMapping(
    ClientContext &context, MultiFileReaderData &reader_data, const vector<MultiFileColumnDefinition> &global_columns,
    const vector<ColumnIndex> &global_column_ids, optional_ptr<TableFilterSet> filters, MultiFileList &multi_file_list,
    const MultiFileReaderBindData &bind_data, const virtual_column_map_t &virtual_columns) {
	auto &reader = *reader_data.reader;
	bool idless = std::any_of(reader.columns.begin(), reader.columns.end(),
	                          [](const MultiFileColumnDefinition &column) { return column.identifier.IsNull(); });
	if (idless) {
		auto &file = reader_data.file_to_be_opened.path;
		BindIdlessFields(file, reader.columns, FooterFields(file, reader), global_columns);
	}
	return MultiFileReader::CreateMapping(context, reader_data, global_columns, global_column_ids, filters,
	                                      multi_file_list, bind_data, virtual_columns);
}

static bool TryFindColumnByFieldId(const vector<MultiFileColumnDefinition> &local_columns, int32_t field_id) {
	for (auto &col : local_columns) {
		if (col.identifier.IsNull()) {
			continue;
		}
		if (col.identifier.type().id() != LogicalTypeId::INTEGER) {
			continue;
		}
		if (col.identifier.GetValue<int32_t>() == field_id) {
			return true;
		}
	}
	return false;
}

MultiFileReaderVirtualColumnBinding HoglakeMultiFileReader::GetVirtualColumnExpression(
    ClientContext &context, MultiFileReaderData &reader_data, const vector<MultiFileColumnDefinition> &local_columns,
    const idx_t column_id, const LogicalType &type, MultiFileLocalIndex local_idx) {
	if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
		// stable hoglake row id. THE CATALOG decides the source, never
		// the file's own field ids: explicit_row_ids files (compaction
		// outputs) carry the physical _hog_row_id column; positional
		// files are row_id_start + file_row_number. Reading the
		// physical column off a positional file would silently report
		// file contents as row ids.
		if (!reader_data.file_to_be_opened.extended_info) {
			throw InternalException("hoglake: extended file info missing for row id column");
		}
		auto &options = reader_data.file_to_be_opened.extended_info->options;
		auto explicit_entry = options.find("explicit_row_ids");
		bool explicit_row_ids =
		    explicit_entry != options.end() && BooleanValue::Get(explicit_entry->second);
		bool has_reserved_column = TryFindColumnByFieldId(local_columns, HOG_ROW_ID_FIELD_ID);
		if (explicit_row_ids) {
			if (!has_reserved_column) {
				// EXPLICIT refusal, never a fall-through: `row_id_column`
				// carries no default_expression, so handing it to the
				// mapper for a file without field id 2147483646 reaches
				// FieldIdMapper::GetDefault -> InternalException ->
				// whole-instance invalidation. A file without field ids
				// lands here too: BindIdlessFields never assigns the
				// reserved id.
				throw InvalidInputException(
				    "hoglake: data file \"%s\" is registered WITH explicit row ids but its parquet has no column "
				    "carrying the reserved field id %d (_hog_row_id) - the file does not match its registration and "
				    "its row ids cannot be read. Repair the file or its registration via another client",
				    reader_data.file_to_be_opened.path, HOG_ROW_ID_FIELD_ID);
			}
			return MultiFileReaderVirtualColumnBinding(*row_id_column);
		}
		if (has_reserved_column) {
			// the reserved parquet field id is never allocatable to a
			// real column (AGENT.md invariant 2). The server cannot
			// detect this (it never opens registered parquet, and the
			// removed /verify excluded the field-id contract), so the client is
			// the enforcement point: refuse the file, typed.
			throw InvalidInputException(
			    "hoglake: data file \"%s\" carries the reserved parquet field id %d (_hog_row_id) but the catalog "
			    "registered it WITHOUT explicit row ids - the file violates the reserved-field-id invariant and its "
			    "row ids cannot be trusted. Repair the registration via another client",
			    reader_data.file_to_be_opened.path, HOG_ROW_ID_FIELD_ID);
		}
		auto entry = options.find("row_id_start");
		if (entry == options.end()) {
			throw InvalidInputException("hoglake: file \"%s\" has no row_id_start and no _hog_row_id column - "
			                            "row id cannot be read",
			                            reader_data.file_to_be_opened.path);
		}
		auto row_id_expr = make_uniq<BoundConstantExpression>(entry->second.DefaultCastAs(LogicalType::BIGINT));
		auto file_row_number = make_uniq<BoundReferenceExpression>(type, local_idx.GetIndex());
		vector<unique_ptr<Expression>> children;
		children.push_back(std::move(row_id_expr));
		children.push_back(std::move(file_row_number));
		FunctionBinder binder(context);
		ErrorData error;
		auto function_expr =
		    binder.BindScalarFunction(Identifier::DefaultSchema(), "+", std::move(children), error, true, nullptr);
		if (error.HasError()) {
			error.Throw();
		}
		vector<column_t> column_ids;
		column_ids.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
		return MultiFileReaderVirtualColumnBinding(std::move(function_expr), std::move(column_ids));
	}
	if (column_id == COLUMN_IDENTIFIER_SNAPSHOT_ID) {
		if (!reader_data.file_to_be_opened.extended_info) {
			throw InternalException("hoglake: extended file info missing for snapshot id column");
		}
		auto &options = reader_data.file_to_be_opened.extended_info->options;
		auto entry = options.find("snapshot_id");
		if (entry == options.end()) {
			throw InternalException("hoglake: snapshot_id not found for reading snapshot_id column");
		}
		return MultiFileReaderVirtualColumnBinding(entry->second);
	}
	return MultiFileReader::GetVirtualColumnExpression(context, reader_data, local_columns, column_id, type,
	                                                   local_idx);
}

} // namespace duckdb
