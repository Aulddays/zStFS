// search.cpp
//
// Fuzzy symbol search pipeline: UTF-8 decode -> field segmentation with
// HanZi/pinyin synonyms -> Char -> SymbolId inverted index -> candidate
// intersection -> DP prefix scoring. Only inv_ and the field names persist;
// segmentation, synonym expansion and DP state are all transient.

#include "search.h"

#include "pinyin.h"
#include <zstfs/pe_log.h>

#include <algorithm>
#include <set>
#include <utility>

namespace zstfs
{

namespace
{

using CharSeq = std::vector<uint32_t>;
using Synonym = CharSeq;
using Segment = std::vector<Synonym>;
using FieldSegments = std::vector<Segment>;

// Search data hierarchy:
// field:   a searchable part of a symbol, currently code or name.
// segment: a piece cut from a field: consecutive letters form one segment,
//          consecutive digits form one segment, and each HanZi is one segment.
//          Matching enters a segment at its first char and then follows its prefix.
// synonym: alternative spellings stored in one HanZi segment: synonym 0 is the
//          HanZi itself, synonym 1 is its first pinyin, and ids >= 2 are extra
//          polyphonic readings. Non-HanZi segments have only their original text.

// Decode UTF-8 into code points (strict for queries, lenient for stored
// fields). Full-width ASCII is folded to half-width and A-Z are lowercased
// before callers build segments.
bool DecodeUtf8(const std::string &text, bool strict, std::vector<uint32_t> *out)
{
	out->clear();
	const unsigned char *bytes = reinterpret_cast<const unsigned char *>(text.data());
	size_t i = 0;
	while (i < text.size())
	{
		unsigned char first = bytes[i];
		uint32_t code = 0;
		int need = 0;
		if (first < 0x80)
		{
			code = first;
			need = 1;
		}
		else if ((first & 0xE0) == 0xC0)
		{
			code = first & 0x1F;
			need = 2;
		}
		else if ((first & 0xF0) == 0xE0)
		{
			code = first & 0x0F;
			need = 3;
		}
		else if ((first & 0xF8) == 0xF0)
		{
			code = first & 0x07;
			need = 4;
		}
		else
		{
			// Lenient mode: emit the bad byte as its own Char and continue,
			// so one corrupt field never blocks indexing.
			if (strict)
				return false;
			out->push_back(first);
			++i;
			continue;
		}

		if (i + static_cast<size_t>(need) > text.size())
		{
			if (strict)
				return false;  // truncated sequence
			out->push_back(first);
			++i;
			continue;
		}

		bool continuation_ok = true;
		for (int k = 1; k < need; ++k)
		{
			unsigned char next = bytes[i + static_cast<size_t>(k)];
			if ((next & 0xC0) != 0x80)
			{
				continuation_ok = false;
				break;
			}
			code = (code << 6) | (next & 0x3F);
		}
		if (!continuation_ok)
		{
			if (strict)
				return false;
			out->push_back(first);
			++i;
			continue;
		}

		// Reject overlong encodings, UTF-16 surrogates and out-of-range codes.
		bool valid = true;
		if (need == 2 && code < 0x80)
			valid = false;
		if (need == 3 && code < 0x800)
			valid = false;
		if (need == 4 && code < 0x10000)
			valid = false;
		if (code > 0x10FFFF || (code >= 0xD800 && code <= 0xDFFF))
			valid = false;
		if (!valid)
		{
			if (strict)
				return false;
			out->push_back(first);
			++i;
			continue;
		}

		if (code == 0x3000)
			code = ' ';
		else if (code >= 0xFF01 && code <= 0xFF5E)
			code -= 0xFEE0;

		if (code >= 'A' && code <= 'Z')
			code += 0x20;
		out->push_back(code);
		i += static_cast<size_t>(need);
	}
	return true;
}

bool IsWhitespaceChar(uint32_t ch)
{
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' ||
		ch == '\f' || ch == '\v';
}

enum CharCategory
{
	CatOther = 1,
	CatLetter = 2,
	CatDigit = 3,
	CatWhitespace = 4,
	CatHanZi = 5,
};

int CategoryOf(uint32_t ch)
{
	if (ch >= 'a' && ch <= 'z')
		return CatLetter;
	if (ch >= '0' && ch <= '9')
		return CatDigit;
	if (IsWhitespaceChar(ch))
		return CatWhitespace;
	if ((ch >= 0x4E00 && ch <= 0x9FFF) ||
	(ch >= 0x3400 && ch <= 0x4DBF))
		return CatHanZi;
	return CatOther;
}

void AppendUniqueSynonym(Segment *segment, const Synonym &synonym)
{
	for (size_t i = 0; i < segment->size(); ++i)
	{
		if ((*segment)[i] == synonym)
			return;
	}
	segment->push_back(synonym);
}

// One HanZi segment: the HanZi itself plus its toneless pinyin readings.
Segment BuildHanZiSegment(uint32_t hanzi)
{
	Segment segment;
	Synonym self(1, hanzi);
	segment.push_back(self);

	const char *readings = pinyin_lookup(static_cast<wchar_t>(hanzi));
	if (readings == NULL)
		PELOG_ERROR_RETURN((PLV_WARNING, "No pinyin for U+%04X\n", hanzi), segment);
	// pinyin_lookup returns a NUL-separated list ended by an extra NUL.
	const char *cursor = readings;
	while (*cursor != '\0')
	{
		Synonym synonym;
		const char *end = cursor;
		while (*end != '\0')
		{
			uint32_t ch = static_cast<uint32_t>(
				static_cast<unsigned char>(*end));
			if (ch >= 'A' && ch <= 'Z')
				ch += 0x20;
			synonym.push_back(ch);
			++end;
		}
		AppendUniqueSynonym(&segment, synonym);
		cursor = end + 1;
	}
	return segment;
}

// Segment one stored field string.
FieldSegments BuildFieldSegments(const std::string &field)
{
	std::vector<uint32_t> chars;
	DecodeUtf8(field, false, &chars);

	FieldSegments segments;
	int current_category = 0;
	CharSeq current;

	for (size_t i = 0; i <= chars.size(); ++i)
	{
		if (i == chars.size())
		{
			if (!current.empty())
			{
				Segment segment;
				segment.push_back(current);
				segments.push_back(segment);
			}
			break;
		}

		uint32_t ch = chars[i];
		int category = CategoryOf(ch);
		if (category == CatWhitespace)
		{
			// Whitespace is dropped and splits runs.
			if (!current.empty())
			{
				Segment segment;
				segment.push_back(current);
				segments.push_back(segment);
				current.clear();
			}
			current_category = 0;
			continue;
		}
		if (category == CatHanZi)
		{
			// Each HanZi becomes its own pinyin-expanded segment.
			if (!current.empty())
			{
				Segment segment;
				segment.push_back(current);
				segments.push_back(segment);
				current.clear();
			}
			current_category = 0;
			segments.push_back(BuildHanZiSegment(ch));
			continue;
		}
		if (category != current_category)
		{
			// Letters, digits and other runs split on category change.
			if (!current.empty())
			{
				Segment segment;
				segment.push_back(current);
				segments.push_back(segment);
				current.clear();
			}
			current_category = category;
		}
		current.push_back(ch);
	}
	return segments;
}

// Build the ordered per-field segment lists of one symbol.
void BuildSymbolFields(const Symbol &symbol,
		const std::vector<std::string> &field_names,
		std::vector<FieldSegments> *out)
{
	out->clear();
	for (size_t i = 0; i < field_names.size(); ++i)
	{
		const std::string *value = NULL;
		if (field_names[i] == "code")
			value = &symbol.code;
		else if (field_names[i] == "name")
			value = &symbol.name;
		else
			// Profile validation rejects unknown names before construction;
			// keep the field as an empty defensive slot to preserve order.
			PELOG_LOG((PLV_WARNING,
				"search: unknown field '%s' in profile\n",
				field_names[i].c_str()));

		if (value == NULL)
		{
			out->push_back(FieldSegments());
			continue;
		}
		out->push_back(BuildFieldSegments(*value));
	}
}

// Collect the unique Char set one symbol contributes to inv_.
void CollectIndexChars(const std::vector<FieldSegments> &fields, std::set<uint32_t> *chars)
{
	for (size_t f = 0; f < fields.size(); ++f)
	{
		const FieldSegments &segments = fields[f];
		for (size_t s = 0; s < segments.size(); ++s)
		{
			const Segment &segment = segments[s];
			for (size_t y = 0; y < segment.size(); ++y)
			{
				const Synonym &synonym = segment[y];
				for (size_t p = 0; p < synonym.size(); ++p)
					chars->insert(synonym[p]);
			}
		}
	}
}

// One DP path: current Hit coordinate, path history and the current run of
// continuous transitions. used[] is embedded because query length is at most 64.
struct ScoreState
{
	uint32_t coord;
	uint8_t used_count;
	uint8_t continuous_streak;
	uint8_t has_continuous;
	uint16_t used[64];

	bool operator<(const ScoreState &other) const
	{
		if (coord != other.coord)
			return coord < other.coord;
		if (used_count != other.used_count)
			return used_count < other.used_count;
		if (continuous_streak != other.continuous_streak)
			return continuous_streak < other.continuous_streak;
		if (has_continuous != other.has_continuous)
			return has_continuous < other.has_continuous;
		for (int i = 0; i < used_count; ++i)
		{
			if (used[i] != other.used[i])
				return used[i] < other.used[i];
		}
		return false;
	}
};

// Strict query decode with whitespace dropped; false on invalid UTF-8.
bool DecodeQuery(const std::string &query, std::vector<uint32_t> *chars)
{
	std::vector<uint32_t> decoded;
	if (!DecodeUtf8(query, true, &decoded))
		return false;
	chars->clear();
	for (size_t i = 0; i < decoded.size(); ++i)
	{
		if (!IsWhitespaceChar(decoded[i]))
			chars->push_back(decoded[i]);
	}
	return true;
}

}  // namespace

SearchEngine::SearchEngine(std::vector<std::string> fields)
	: fields_(std::move(fields))
{
}

bool SearchEngine::FieldsForProfile(const std::string &profile, std::vector<std::string> *fields)
{
	if (profile != "CNA")
		return false;
	fields->clear();
	fields->push_back("name");
	fields->push_back("code");
	return true;
}

void SearchEngine::Build(const std::map<SymbolId, Symbol> &symbols)
{
	inv_.clear();
	for (std::map<SymbolId, Symbol>::const_iterator it = symbols.begin();
	it != symbols.end(); ++it)
	{
		std::vector<FieldSegments> fields;
		BuildSymbolFields(it->second, fields_, &fields);
		std::set<uint32_t> chars;
		CollectIndexChars(fields, &chars);
		for (std::set<uint32_t>::const_iterator ch = chars.begin();
		ch != chars.end(); ++ch)
		{
			inv_[*ch].push_back(it->first);
		}
	}

	// Guarantee each inv list stays sorted and unique.
	for (InvIndex::iterator it = inv_.begin(); it != inv_.end();)
	{
		std::vector<SymbolId> &ids = it->second;
		std::sort(ids.begin(), ids.end());
		ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
		if (ids.empty())
			it = inv_.erase(it);
		else
			++it;
	}
	PELOG_LOG((PLV_INFO, "search index built: %zu symbols, %zu chars\n",
		symbols.size(), inv_.size()));
}

void SearchEngine::UpdateData(const Symbol *old_symbol, const Symbol &new_symbol)
{
	std::set<uint32_t> old_chars;
	std::set<uint32_t> new_chars;
	if (old_symbol != NULL)
	{
		std::vector<FieldSegments> old_fields;
		BuildSymbolFields(*old_symbol, fields_, &old_fields);
		CollectIndexChars(old_fields, &old_chars);
	}
	std::vector<FieldSegments> new_fields;
	BuildSymbolFields(new_symbol, fields_, &new_fields);
	CollectIndexChars(new_fields, &new_chars);

	// Insert newly contributed Chars into their sorted inv lists.
	for (std::set<uint32_t>::const_iterator ch = new_chars.begin();
	ch != new_chars.end(); ++ch)
	{
		if (old_symbol != NULL && old_chars.find(*ch) != old_chars.end())
			continue;
		std::vector<SymbolId> &ids = inv_[*ch];
		std::vector<SymbolId>::iterator position =
			std::lower_bound(ids.begin(), ids.end(), new_symbol.id);
		if (position == ids.end() || *position != new_symbol.id)
			ids.insert(position, new_symbol.id);
	}

	// Drop Chars only the old record contributed; erase empty inv keys.
	for (std::set<uint32_t>::const_iterator ch = old_chars.begin();
	ch != old_chars.end(); ++ch)
	{
		if (new_chars.find(*ch) != new_chars.end())
			continue;
		InvIndex::iterator found = inv_.find(*ch);
		if (found == inv_.end())
			continue;
		std::vector<SymbolId> &ids = found->second;
		std::vector<SymbolId>::iterator position =
			std::lower_bound(ids.begin(), ids.end(), new_symbol.id);
		if (position != ids.end() && *position == new_symbol.id)
			ids.erase(position);
		if (ids.empty())
			inv_.erase(found);
	}
}

std::vector<SymbolId> SearchEngine::InvIndexSearch(const std::vector<uint32_t> &query_chars) const
{
	std::vector<uint32_t> unique_chars = query_chars;
	std::sort(unique_chars.begin(), unique_chars.end());
	unique_chars.erase(std::unique(unique_chars.begin(), unique_chars.end()), unique_chars.end());
	if (unique_chars.empty())
		return std::vector<SymbolId>();

	// Intersect via the shortest list as probe base; candidate counts are small.
	const std::vector<SymbolId> *base = NULL;
	for (size_t i = 0; i < unique_chars.size(); ++i)
	{
		InvIndex::const_iterator found = inv_.find(unique_chars[i]);
		if (found == inv_.end())
			return std::vector<SymbolId>();
		if (base == NULL || found->second.size() < base->size())
			base = &found->second;
	}

	std::vector<SymbolId> result;
	for (size_t i = 0; i < base->size(); ++i)
	{
		SymbolId id = (*base)[i];
		bool in_all = true;
		for (size_t j = 0; j < unique_chars.size(); ++j)
		{
			InvIndex::const_iterator found = inv_.find(unique_chars[j]);
			if (!std::binary_search(found->second.begin(), found->second.end(), id))
			{
				in_all = false;
				break;
			}
		}
		if (in_all)
			result.push_back(id);
	}
	return result;
}

int SearchEngine::Score(const std::vector<uint32_t> &query_chars, const Symbol &symbol) const
{
	if (query_chars.empty() || fields_.empty())
		return -1;

	// Pack every source char position into one uint32 coordinate:
	// field(4) | segment(12) | synonym(4) | pos(12).
	// This keeps DP state small and ordered: A is coord + 1, while coord >> 16
	// is the field+segment key used by the no-reentry history.
	const uint32_t kPosBits = 12;
	const uint32_t kSynBits = 4;
	const uint32_t kSegBits = 12;
	const uint32_t kPosMask = (1u << kPosBits) - 1;
	const uint32_t kSynMask = (1u << kSynBits) - 1;
	const uint32_t kSegMask = (1u << kSegBits) - 1;

	// A source char position matching a query char; traversal keeps coords sorted.
	struct Hit
	{
		uint32_t coord;
		bool last;  // this position is the synonym's last char
	};

	std::set<uint32_t> query_set(query_chars.begin(), query_chars.end());
	std::vector<FieldSegments> fields;
	BuildSymbolFields(symbol, fields_, &fields);
	const int field_count = static_cast<int>(fields.size());

	std::map<uint32_t, std::vector<Hit> > hits_by_char;
	for (int f = 0; f < field_count && f < 16; ++f)  // skip: field is 4 bits
	{
		const FieldSegments &segments = fields[f];
		for (size_t s = 0; s < segments.size() && s <= kSegMask; ++s)  // 12-bit segment
		{
			const Segment &segment = segments[s];
			for (size_t y = 0; y < segment.size() && y <= kSynMask; ++y)  // 4-bit synonym
			{
				const Synonym &synonym = segment[y];
				for (size_t p = 0; p < synonym.size() && p <= kPosMask; ++p)  // 12-bit pos
				{
					if (query_set.find(synonym[p]) == query_set.end())
						continue;
					uint32_t coord =
						(static_cast<uint32_t>(f) << (kSegBits + kSynBits + kPosBits)) |
						(static_cast<uint32_t>(s) << (kSynBits + kPosBits)) |
						(static_cast<uint32_t>(y) << kPosBits) |
						static_cast<uint32_t>(p);
					Hit hit = {coord, p + 1 == synonym.size()};
					hits_by_char[synonym[p]].push_back(hit);
				}
			}
		}
	}

	// Init query[0] on synonym heads; record the entered segment in used[].
	// Segment 0 scores +4, otherwise +1; one-char synonym +1; earlier field +bonus.
	std::map<ScoreState, int> dp;
	std::map<uint32_t, std::vector<Hit> >::const_iterator first_hits =
		hits_by_char.find(query_chars[0]);
	if (first_hits != hits_by_char.end())
	{
		const std::vector<Hit> &heads = first_hits->second;
		for (size_t i = 0; i < heads.size(); ++i)
		{
			const Hit &hit = heads[i];
			if ((hit.coord & kPosMask) != 0)
				continue;
			const uint32_t f = hit.coord >> (kSegBits + kSynBits + kPosBits);
			const uint32_t s = (hit.coord >> (kSynBits + kPosBits)) & kSegMask;
			const uint32_t y = (hit.coord >> kPosBits) & kSynMask;
			int score = (s == 0) ? 4 : 1;
			if (s == 0 && y >= 2)
				--score;  // extra polyphonic reading: +4 becomes +3
			if (hit.last)
				score += 1;
			score += field_count - 1 - static_cast<int>(f);
			ScoreState state = {};
			state.coord = hit.coord;
			state.used_count = 1;
			state.used[0] = static_cast<uint16_t>(hit.coord >> (kSynBits + kPosBits));
			dp[state] = score;
		}
	}

	// For each later query char, A continues in the same synonym and B enters
	// an unused synonym head. Paths with no transition die; equal states keep max score.
	for (size_t qi = 1; qi < query_chars.size(); ++qi)
	{
		std::map<uint32_t, std::vector<Hit> >::const_iterator char_hits =
			hits_by_char.find(query_chars[qi]);
		if (char_hits == hits_by_char.end())
			return -1;
		const std::vector<Hit> &hits = char_hits->second;

		std::map<ScoreState, int> next_dp;
		for (std::map<ScoreState, int>::const_iterator it = dp.begin();
		it != dp.end(); ++it)
		{
			const ScoreState &prev = it->first;
			const int prev_score = it->second;

			// A: next position in this synonym is coord + 1.
			if ((prev.coord & kPosMask) != kPosMask)
			{
				const uint32_t expected = prev.coord + 1;
				std::vector<Hit>::const_iterator ait = std::lower_bound(
					hits.begin(), hits.end(), expected,
					[](const Hit &hit, uint32_t coord) { return hit.coord < coord; });
				if (ait != hits.end() && ait->coord == expected)
				{
					ScoreState state = prev;
					state.coord = expected;
					state.continuous_streak =
						static_cast<uint8_t>(prev.continuous_streak + 1);
					state.has_continuous = 1;
					// The second consecutive A/+3 transition gets +1, the third +2...
					int streak_bonus = state.continuous_streak >= 2 ?
						state.continuous_streak - 1 : 0;
					int value = prev_score + 2 + (ait->last ? 1 : 0) + streak_bonus;
					std::map<ScoreState, int>::iterator found = next_dp.find(state);
					if (found == next_dp.end() || value > found->second)
						next_dp[state] = value;
				}
			}

			// B: reject a head whose field+segment is already in this path.
			const uint32_t prev_field =
				prev.coord >> (kSegBits + kSynBits + kPosBits);
			const uint32_t prev_seg =
				(prev.coord >> (kSynBits + kPosBits)) & kSegMask;
			for (size_t hi = 0; hi < hits.size(); ++hi)
			{
				const Hit &hit = hits[hi];
				if ((hit.coord & kPosMask) != 0)
					continue;
				const uint16_t seg_key =
					static_cast<uint16_t>(hit.coord >> (kSynBits + kPosBits));
				const uint32_t field =
					hit.coord >> (kSegBits + kSynBits + kPosBits);
				const uint32_t seg =
					(hit.coord >> (kSynBits + kPosBits)) & kSegMask;
				const uint32_t syn = (hit.coord >> kPosBits) & kSynMask;
				bool already_used = false;
				// A later segment-0 restart in the first field scores +2;
				// after a field switch it uses the ordinary +1 restart score.
				bool entered_other_field = false;
				for (int ui = 0; ui < prev.used_count; ++ui)
				{
					if (prev.used[ui] == seg_key)
						already_used = true;
					if ((prev.used[ui] >> kSegBits) != field)
						entered_other_field = true;
				}
				if (already_used)
					continue;

				bool adjacent_segment =
					field == prev_field && seg == prev_seg + 1;
				uint8_t next_streak = adjacent_segment ?
					static_cast<uint8_t>(prev.continuous_streak + 1) : 0;
				int added;
				if (adjacent_segment)
				{
					added = 3;
					if (syn >= 2)
						--added;  // extra polyphonic reading: +3 becomes +2
					if (next_streak >= 2)
						added += next_streak - 1;  // consecutive chain bonus
				}
				else if (seg == 0 && !entered_other_field)
				{
					// Query[0] gets +4 in initialization. A later query char
					// restarting at segment 0 is a backward/non-adjacent jump.
					added = 2;
					if (syn >= 2)
						--added;  // extra polyphonic reading: +2 becomes +1
				}
				else
					added = 1;  // includes entering a segment in a later field
				if (hit.last)
					added += 1;

				ScoreState state = prev;
				state.coord = hit.coord;
				state.continuous_streak = next_streak;
				if (adjacent_segment)
					state.has_continuous = 1;
				int insert_at = 0;
				while (insert_at < state.used_count &&
				state.used[insert_at] < seg_key)
					++insert_at;
				for (int mv = state.used_count; mv > insert_at; --mv)
					state.used[mv] = state.used[mv - 1];
				state.used[insert_at] = seg_key;
				++state.used_count;

				int value = prev_score + added;
				std::map<ScoreState, int>::iterator found = next_dp.find(state);
				if (found == next_dp.end() || value > found->second)
					next_dp[state] = value;
			}
		}

		dp.swap(next_dp);
		if (dp.empty())
			return -1;
	}

	int best = -1;
	for (std::map<ScoreState, int>::const_iterator it = dp.begin();
	it != dp.end(); ++it)
	{
		// A multi-char query must contain at least one continuous consumption:
		// consecutive chars in one synonym, or a B move to an adjacent segment.
		if (query_chars.size() > 1 && !it->first.has_continuous)
			continue;
		if (it->second > best)
			best = it->second;
	}
	return best;
}

// Perform search for query: do InvIndex intersection , then score & rank.
Status SearchEngine::Search(const std::string &query,
	const std::map<SymbolId, Symbol> &symbols, std::vector<SearchResult> *out, size_t limit) const
{
	std::vector<uint32_t> query_chars;
	if (!DecodeQuery(query, &query_chars))
	{
		PELOG_ERROR_RETURN((PLV_WARNING, "search: query '%s' is not valid UTF-8\n", query.c_str()),
			Status::Error(ErrorCode::InvalidArgument, "query is not valid UTF-8"));
	}
	out->clear();
	if (query_chars.empty())
		return Status::Ok();
	if (query_chars.size() > 64)
	{
		PELOG_ERROR_RETURN((PLV_WARNING, "search: query '%s' is too long\n", query.c_str()),
			Status::Error(ErrorCode::InvalidArgument, "query is too long"));
	}

	if (limit == 0)
		limit = 20;
	else if (limit > 100)
		limit = 100;

	// InvIndex intersection is necessary-condition only; Score() re-checks
	// the full prefix/DP match against live fields.
	std::vector<SymbolId> ids = InvIndexSearch(query_chars);
	std::vector<SearchResult> results;
	for (size_t i = 0; i < ids.size(); ++i)
	{
		std::map<SymbolId, Symbol>::const_iterator found =
			symbols.find(ids[i]);
		if (found == symbols.end())
			continue;  // defensive: every inv id must exist in symbols
		int score = Score(query_chars, found->second);
		if (score < 0)
			continue;
		SearchResult result;
		result.symbol_id = found->second.id;
		result.code = found->second.code;
		result.state = found->second.state;
		result.score = score;
		results.push_back(result);
	}

	// SearchResult::operator< carries score/code/id ranking.
	std::sort(results.begin(), results.end());
	if (results.size() > limit)
		results.resize(limit);
	out->swap(results);
	return Status::Ok();
}

}  // namespace zstfs
