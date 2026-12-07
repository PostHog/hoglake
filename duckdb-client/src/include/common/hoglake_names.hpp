//===----------------------------------------------------------------------===//
// The server's name resolution rule (docs/identifier-case.md "Resolution"),
// applied by the client to names it holds: a listing against a server that
// matches names exactly, or the names its own DDL made in this transaction.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

struct HoglakeNames {
	//! `fold_equal` holds the names equal to `typed` after folding ASCII case
	//! (a case-insensitive index's entry). Returns the one spelled exactly as
	//! typed, else the only one, else empty. Two or more with none spelled
	//! as typed set `ambiguous` and return empty.
	static string Resolve(const vector<string> &fold_equal, const string &typed, bool &ambiguous) {
		ambiguous = false;
		for (auto &name : fold_equal) {
			if (name == typed) {
				return name;
			}
		}
		if (fold_equal.size() == 1) {
			return fold_equal[0];
		}
		ambiguous = fold_equal.size() > 1;
		return string();
	}
};

} // namespace duckdb
