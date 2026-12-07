//===----------------------------------------------------------------------===//
// The top-level fields of a parquet file as its footer spells them, read
// with core DuckDB file APIs and a minimal Thrift compact-protocol decoder.
// The parquet reader's own parsed footer is not reachable from here: on
// DuckDB 2.0 the reader a scan hands over wraps the parquet scan, and
// parquet-extension symbols cannot be linked from a loadable extension.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/open_file_info.hpp"

namespace duckdb {
class ClientContext;

//! A top-level field of a parquet file's schema
struct HoglakeFooterField {
	//! the footer's own spelling, never DuckDB's renamed one
	string name;
	//! a FIXED_LEN_BYTE_ARRAY of 16 bytes, which DuckDB reads as BLOB
	//! unless it carries the UUID annotation
	bool fixed16 = false;
};

struct HoglakeParquetFooter {
	//! Reads the footer of `file` and returns its top-level fields in schema
	//! order. Throws IOException on a file that is not plaintext-footer
	//! parquet or whose footer does not decode.
	static vector<HoglakeFooterField> ReadTopLevelFields(ClientContext &context, const OpenFileInfo &file);
	//! Decodes the top-level fields from a serialized FileMetaData (the
	//! `size` bytes before the footer length and magic). `file` names the
	//! file in errors.
	static vector<HoglakeFooterField> ParseTopLevelFields(const string &file, const_data_ptr_t footer, idx_t size);
};

} // namespace duckdb
