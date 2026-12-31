// search.h
//
// Internal fuzzy symbol search engine. SearchEngine is owned by Symbols and is
// not installed as a public header; the public surface is Symbols::search()
// declared in zstfs/market.h.

#ifndef ZSTFS_SEARCH_H
#define ZSTFS_SEARCH_H

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "zstfs/market.h"

namespace zstfs {

// SearchEngine: fuzzy-search machinery for Symbols
// collection: query validation/decoding, the Char -> ids inverted index,
// candidate intersection, DP scoring, ranking and result truncation.
class SearchEngine
{
public:
	explicit SearchEngine(std::vector<std::string> fields);

	// Rebuild the index from loaded symbols at enable/startup. Retired symbols
	// are indexed as well; callers filter by SearchResult.state when needed.
	void Build(const std::map<SymbolId, Symbol> &symbols);

	// Apply one symbol change to the index. old_symbol == NULL means the id was
	// newly inserted; otherwise the caller passes the pre-change record.
	void UpdateData(const Symbol *old_symbol, const Symbol &new_symbol);

	// Search for query
	// `symbols` is owned by caller and must have been synced with SearchEngine by UpdateData()
	Status Search(const std::string &query, const std::map<SymbolId, Symbol> &symbols,
		std::vector<SearchResult> *out, size_t limit) const;

	// Maps a configured profile name to ordered field names
	// (code, name). Returns false for an unknown profile.
	static bool FieldsForProfile(const std::string &profile, std::vector<std::string> *fields);

private:
	// Inverted index, Char => SymbolIds.
	using InvIndex = std::map<uint32_t, std::vector<SymbolId>>;

	// Search in InvIndex by intersecting query_chars.
	std::vector<SymbolId> InvIndexSearch(const std::vector<uint32_t> &query_chars) const;

	// Match score for one symbol; -1 for mis-match
	int Score(const std::vector<uint32_t> &query_chars, const Symbol &symbol) const;

	std::vector<std::string> fields_;
	InvIndex inv_;
};

}  // namespace zstfs

#endif  // ZSTFS_SEARCH_H
