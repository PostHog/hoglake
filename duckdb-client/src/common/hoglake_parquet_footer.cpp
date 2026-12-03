#include "common/hoglake_parquet_footer.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"

namespace duckdb {

namespace {

//! The Thrift compact-protocol types (thrift's TCompactProtocol.tcc)
enum CompactType : uint8_t {
	STOP = 0,
	BOOLEAN_TRUE = 1,
	BOOLEAN_FALSE = 2,
	BYTE = 3,
	I16 = 4,
	I32 = 5,
	I64 = 6,
	DOUBLE = 7,
	BINARY = 8,
	LIST = 9,
	SET = 10,
	MAP = 11,
	STRUCT = 12,
	UUID = 13
};

//! Nesting a footer may use before it is taken for corrupt (parquet's own
//! FileMetaData nests five deep)
static constexpr idx_t MAX_DEPTH = 64;

//! parquet.thrift: Type.FIXED_LEN_BYTE_ARRAY
static constexpr int32_t FIXED_LEN_BYTE_ARRAY = 7;

//! Thrown by a reader over a PREFIX of the footer that ran out of bytes:
//! read more of the footer and decode again
struct FooterPrefixTooShort {};

//! A bounds-checked reader of the compact protocol. It decodes only what a
//! schema needs and skips every other field, so later additions to
//! parquet.thrift decode as unknown fields do. `prefix`: the bytes are the
//! start of the footer, not all of it, so running out asks for more rather
//! than calling the footer corrupt.
class CompactReader {
public:
	CompactReader(const string &file_p, const_data_ptr_t data_p, idx_t size_p, bool prefix_p)
	    : file(file_p), data(data_p), size(size_p), prefix(prefix_p) {
	}

	uint8_t Byte() {
		Need(1);
		return data[pos++];
	}
	uint64_t Varint() {
		uint64_t result = 0;
		for (idx_t shift = 0; shift < 64; shift += 7) {
			auto byte = Byte();
			result |= uint64_t(byte & 0x7F) << shift;
			if (!(byte & 0x80)) {
				return result;
			}
		}
		throw Corrupt("a varint is longer than 10 bytes");
	}
	int64_t Zigzag() {
		auto value = Varint();
		return int64_t(value >> 1) ^ -int64_t(value & 1);
	}
	int32_t I32Value() {
		auto value = Zigzag();
		if (value < NumericLimits<int32_t>::Minimum() || value > NumericLimits<int32_t>::Maximum()) {
			throw Corrupt("an i32 is out of range");
		}
		return int32_t(value);
	}
	string Binary() {
		auto length = Varint();
		Need(length);
		string result(const_char_ptr_cast(data + pos), length);
		pos += length;
		return result;
	}
	//! Reads a field header; false at the struct's STOP
	bool Field(int16_t &last_id, int16_t &id, uint8_t &type) {
		auto header = Byte();
		if (header == STOP) {
			return false;
		}
		type = header & 0x0F;
		auto delta = header >> 4;
		if (delta == 0) {
			auto full = Zigzag();
			if (full < NumericLimits<int16_t>::Minimum() || full > NumericLimits<int16_t>::Maximum()) {
				throw Corrupt("a field id is out of range");
			}
			id = int16_t(full);
		} else {
			id = int16_t(last_id + delta);
		}
		last_id = id;
		return true;
	}
	//! Reads a list or set header
	idx_t List(uint8_t &element_type) {
		auto header = Byte();
		element_type = header & 0x0F;
		idx_t count = header >> 4;
		if (count == 15) {
			count = Varint();
		}
		// every element takes at least one byte
		Need(count);
		return count;
	}
	//! Skips a value. A boolean is the field header's type itself, except
	//! inside a container, where it takes a byte.
	void Skip(uint8_t type, idx_t depth, bool in_container) {
		if (depth > MAX_DEPTH) {
			throw Corrupt("it nests too deeply");
		}
		switch (type) {
		case BOOLEAN_TRUE:
		case BOOLEAN_FALSE:
			if (in_container) {
				Advance(1);
			}
			return;
		case BYTE:
			Advance(1);
			return;
		case I16:
		case I32:
		case I64:
			Varint();
			return;
		case DOUBLE:
			Advance(8);
			return;
		case UUID:
			Advance(16);
			return;
		case BINARY:
			Advance(Varint());
			return;
		case LIST:
		case SET: {
			uint8_t element_type;
			auto count = List(element_type);
			for (idx_t i = 0; i < count; i++) {
				Skip(element_type, depth + 1, true);
			}
			return;
		}
		case MAP: {
			auto count = Varint();
			if (count == 0) {
				return;
			}
			auto types = Byte();
			Need(count);
			for (idx_t i = 0; i < count; i++) {
				Skip(types >> 4, depth + 1, true);
				Skip(types & 0x0F, depth + 1, true);
			}
			return;
		}
		case STRUCT: {
			int16_t last_id = 0, id;
			uint8_t field_type;
			while (Field(last_id, id, field_type)) {
				Skip(field_type, depth + 1, false);
			}
			return;
		}
		default:
			throw Corrupt(StringUtil::Format("it has a value of unknown type %d", int(type)));
		}
	}

	IOException Corrupt(const string &reason) const {
		return IOException("hoglake: the parquet footer of data file \"%s\" does not decode: %s", file, reason);
	}

private:
	void Need(idx_t count) const {
		if (count > size - pos) {
			if (prefix) {
				throw FooterPrefixTooShort();
			}
			throw Corrupt("it ends early");
		}
	}
	void Advance(idx_t count) {
		Need(count);
		pos += count;
	}

	const string &file;
	const_data_ptr_t data;
	idx_t size;
	bool prefix;
	idx_t pos = 0;
};

//! The parts of a parquet.thrift SchemaElement the binding reads
struct SchemaElement {
	string name;
	bool has_name = false;
	optional<int32_t> type;
	optional<int32_t> type_length;
	optional<int32_t> num_children;
};

SchemaElement ReadSchemaElement(CompactReader &reader) {
	SchemaElement element;
	int16_t last_id = 0, id;
	uint8_t type;
	while (reader.Field(last_id, id, type)) {
		if (id == 1 && type == I32) {
			element.type = reader.I32Value();
		} else if (id == 2 && type == I32) {
			element.type_length = reader.I32Value();
		} else if (id == 4 && type == BINARY) {
			element.name = reader.Binary();
			element.has_name = true;
		} else if (id == 5 && type == I32) {
			element.num_children = reader.I32Value();
		} else {
			reader.Skip(type, 1, false);
		}
	}
	if (!element.has_name) {
		throw reader.Corrupt("a schema element has no name");
	}
	if (element.num_children && *element.num_children < 0) {
		throw reader.Corrupt("a schema element has a negative number of children");
	}
	return element;
}

} // namespace

//! The top-level fields of a FileMetaData (`size` bytes of it). With
//! `prefix`, the bytes are only its start: running out throws
//! FooterPrefixTooShort rather than calling the footer corrupt.
static vector<HoglakeFooterField> DecodeTopLevelFields(const string &file, const_data_ptr_t footer, idx_t size,
                                                       bool prefix) {
	CompactReader reader(file, footer, size, prefix);
	// FileMetaData: 1 version, 2 schema (the field tree, flattened depth
	// first under one root), then fields this does not need
	vector<SchemaElement> schema;
	bool has_schema = false;
	int16_t last_id = 0, id;
	uint8_t type;
	while (!has_schema && reader.Field(last_id, id, type)) {
		if (id != 2 || type != LIST) {
			reader.Skip(type, 0, false);
			continue;
		}
		uint8_t element_type;
		auto count = reader.List(element_type);
		if (element_type != STRUCT) {
			throw reader.Corrupt("its schema is not a list of structs");
		}
		for (idx_t i = 0; i < count; i++) {
			schema.push_back(ReadSchemaElement(reader));
		}
		has_schema = true;
	}
	if (schema.empty()) {
		throw reader.Corrupt("it has no schema");
	}
	vector<HoglakeFooterField> fields;
	idx_t top_level = schema[0].num_children ? NumericCast<idx_t>(*schema[0].num_children) : 0;
	idx_t next = 1;
	while (next < schema.size() && fields.size() < top_level) {
		auto &top = schema[next];
		fields.push_back({top.name, !top.num_children && top.type && *top.type == FIXED_LEN_BYTE_ARRAY &&
		                                top.type_length && *top.type_length == 16});
		// step over the field and everything nested under it
		idx_t pending = 1;
		while (pending > 0 && next < schema.size()) {
			auto &element = schema[next++];
			pending--;
			if (element.num_children) {
				pending += NumericCast<idx_t>(*element.num_children);
			}
		}
	}
	if (fields.size() != top_level) {
		throw reader.Corrupt(
		    StringUtil::Format("its root declares %llu fields but the schema holds %llu", top_level, fields.size()));
	}
	return fields;
}

//! DecodeTopLevelFields over the start of the footer. The schema is its
//! second field, ahead of the row groups that make up most of a large
//! footer, so a prefix usually holds it; false says it did not.
static bool TryDecodeTopLevelFields(const string &file, const_data_ptr_t footer, idx_t size, bool prefix,
                                    vector<HoglakeFooterField> &fields) {
	try {
		fields = DecodeTopLevelFields(file, footer, size, prefix);
		return true;
	} catch (FooterPrefixTooShort &) {
		return false;
	}
}

vector<HoglakeFooterField> HoglakeParquetFooter::ParseTopLevelFields(const string &file, const_data_ptr_t footer,
                                                                     idx_t size) {
	return DecodeTopLevelFields(file, footer, size, false);
}

vector<HoglakeFooterField> HoglakeParquetFooter::ReadTopLevelFields(ClientContext &context, const OpenFileInfo &file) {
	// through the external file cache, which usually still holds the bytes
	// the parquet reader read for the same footer
	auto fs = CachingFileSystem::Get(context);
	// sized by the reader, as the parquet reader's own handle is: a cache
	// sized read would round each small read up to a whole cache block
	FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
	flags.SetRequestSizing(RequestSizing::BY_READER);
	auto handle = fs.OpenFile(QueryContext(context), file, flags);
	auto file_size = handle->GetFileSize();
	static constexpr idx_t TAIL_SIZE = 8;
	if (file_size < 12) {
		throw IOException("hoglake: data file \"%s\" is too small to be a parquet file", file.path);
	}
	data_t tail[TAIL_SIZE];
	handle->Read(TAIL_SIZE, file_size - TAIL_SIZE).CopyTo(tail, TAIL_SIZE);
	if (memcmp(tail + 4, "PARE", 4) == 0) {
		throw IOException("hoglake: data file \"%s\" has an encrypted parquet footer and no field ids, so its fields "
		                  "cannot be matched to the table's columns by name",
		                  file.path);
	}
	if (memcmp(tail + 4, "PAR1", 4) != 0) {
		throw IOException("hoglake: data file \"%s\" does not end in the parquet magic bytes", file.path);
	}
	idx_t footer_size = Load<uint32_t>(tail);
	if (footer_size == 0 || file_size < 12 + footer_size) {
		throw IOException("hoglake: data file \"%s\" declares a parquet footer of %llu bytes, which its %llu bytes "
		                  "cannot hold",
		                  file.path, footer_size, file_size);
	}
	// decode from the start of the footer, reading more only when the schema
	// does not fit: the row groups after it are most of a large footer
	static constexpr idx_t FIRST_READ = 64 * 1024;
	auto footer_start = file_size - TAIL_SIZE - footer_size;
	for (idx_t length = MinValue<idx_t>(footer_size, FIRST_READ);; length = MinValue<idx_t>(footer_size, length * 8)) {
		auto bytes = make_unsafe_uniq_array<data_t>(length);
		handle->Read(length, footer_start).CopyTo(bytes.get(), length);
		vector<HoglakeFooterField> fields;
		if (TryDecodeTopLevelFields(file.path, bytes.get(), length, length < footer_size, fields)) {
			return fields;
		}
	}
}

} // namespace duckdb
