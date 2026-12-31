#pragma once

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "zstfs/data.h"
#include "zstfs/status.h"
#include "zstfs/igniter.h"

namespace zstfs {

class Calendar;
class Symbols;
class Actions;
class History;
class ActiveStore;
class StagingStore;
class VaultStore;
class Markets;
class SearchEngine;

// DataFields determines which bar fields are meaningful on input and how they
// are stored.
//   OHLCV - full OHLCV data (default)
//   CV    - close+volume only; open/high/low are set equal to close on write
enum class DataFields {
	OHLCV = 0,
	CV = 1,
};

// VaultCompactionStats reports the stable operational totals produced by one
// offline compaction. Elapsed time is observational; the byte and block counts
// are derived from deterministic ordered input and output records.
struct VaultCompactionStats {
	uint64_t input_blocks;
	uint64_t output_blocks;
	uint64_t temporary_bytes;
	uint64_t io_bytes;
	uint64_t elapsed_milliseconds;
};

// SetCacheSizes configures the global unified page cache capacity. Both
// compressed and decoded cache tiers share an LRU eviction policy across all
// stores. Call this before constructing any Markets object for the limits to
// take effect. Passing 0 for either size disables that cache tier.
void SetCacheSizes(size_t compressed_cache_bytes, size_t decoded_cache_bytes);

// Returns the current compressed cache capacity in bytes.
size_t CompressedCacheBytes();

// Returns the current decoded cache capacity in bytes.
size_t DecodedCacheBytes();

// returns a JSON string describing the current state and
// estimated memory footprint of all unified cache tiers.
std::string CacheStatsJson();

// CompactVault rebuilds one configured market's immutable Vault from existing
// Vault and Staging records strictly before cutoff_time. The caller runs
// it while all writers are stopped because publication replaces store files.
// config_path is the path to the unified zStFS config file.
Status CompactVault(const std::string& config_path,
                    const std::string& market_name,
                    Frequency frequency,
                    const std::string& cutoff_time,
                    VaultCompactionStats* stats);

// Market owns all data domains for one configured market. It provides access
// to symbols, corporate actions, and independent daily/hourly histories.
class Market {
public:
	~Market();

	const std::string& name() const;
	const std::string& path() const;
	const std::string& schedule() const;
	// status reports whether the on-disk market generation was accepted during
	// construction. A non-OK status means no history or action mutation may use
	// the market state.
	Status status() const;

	Symbols& symbols();
	const Symbols& symbols() const;
	Actions& actions();
	const Actions& actions() const;
	History& history(Frequency frequency);
	const History& history(Frequency frequency) const;

	Markets *markets() { return markets_; }
	const Markets *markets() const { return markets_; }

private:
	friend class Markets;

	Market(const std::string &name, const std::string &path,
		const std::string &schedule, DataFields fields, Markets *markets,
		const std::string &search_profile);

	std::string name_;
	std::string path_;
	std::string schedule_;
	DataFields fields_;
	Markets *markets_;
	std::unique_ptr<Calendar> calendar_;
	std::unique_ptr<Symbols> symbols_;
	std::unique_ptr<Actions> actions_;
	std::unique_ptr<History> daily_history_;
	std::unique_ptr<History> hourly_history_;
	Status status_;

	Status initialize_storage();
};

// SearchResult is one ranked symbol hit returned by Symbols::search.
struct SearchResult
{
	SymbolId symbol_id;
	std::string code;
	SymbolState state;
	int score;

	// Ranking order: higher score first; ties break by code then id ascending.
	bool operator<(const SearchResult &other) const
	{
		if (score != other.score)
			return score > other.score;
		if (code != other.code)
			return code < other.code;
		return symbol_id < other.symbol_id;
	}
};

// Symbols owns all Symbol records for one Market, including the stable ID map
// and the external code lookup index.
//
// Mutation modes:
// - Immediate (default): each upsert/add/update/remove persists synchronously.
// - Batched: begin_batch() defers persistence until commit_batch(). During a
//   batch, mutations stay in memory; commit_batch writes the full snapshot once
//   and publishes one manifest generation. If no record actually changed during
//   the batch, commit_batch is a no-op and nothing is written.
//
// upsert(code-based) is the preferred single-entry mutation: it creates a new
// symbol when the code is unknown, updates it when any field differs from the
// stored record, and does nothing when every field already matches.
class Symbols {
public:
	Symbols();
	~Symbols();

	// upsert inserts or updates one symbol keyed by symbol.code. Returns the
	// resolved SymbolId via out_id when provided. Returns Ok but sets
	// *updated = false when the stored record already matches exactly.
	Status upsert(const Symbol& symbol, SymbolId* out_id, bool* updated);
	// add inserts a new symbol. Prefer upsert for idempotent ingestion.
	Status add(const Symbol& symbol, SymbolId* out_id);
	Status get(SymbolId id, Symbol *out) const;
	// Exact lookup by current/primary code, and by code/alias active on date.
	Status get(const std::string &code, Symbol *out) const;
	Status get(const std::string &code, const std::string &date,
		Symbol *out) const;

	// Fuzzy prefix search over this market's configured search fields.
	// query is UTF-8 text and ASCII matching is case-insensitive; callers do
	// not need to normalize case. An empty/whitespace-only query returns Ok
	// with an empty vector. limit==0 selects the default (20); values above
	// 100 are clamped to 100. Returns NotImplemented when search is disabled.
	Status search(const std::string &query,
		std::vector<SearchResult> *out,
		size_t limit = 20) const;
	// update replaces an existing symbol by id. Prefer upsert for idempotent
	// ingestion; update is useful when the caller already holds a SymbolId.
	Status update(SymbolId id, const Symbol& symbol);
	Status remove(SymbolId id);
	Status list(std::vector<Symbol>* out) const;

	// begin_batch enters deferred-persistence mode. Nested batches are not
	// supported; calling begin_batch while a batch is active returns Conflict.
	Status begin_batch();
	// commit_batch flushes one snapshot if anything changed during the batch and
	// ends the batch. Returns Ok with *changed = false when nothing changed.
	Status commit_batch(bool* changed);
	// abort_batch discards all in-batch mutations and restores the last
	// persisted state. Safe to call when no batch is active (no-op).
	Status abort_batch();

private:
	friend class Market;

	// Builds the search engine and its inverted index once persistence has
	// loaded the stored symbols. Called only by Market construction.
	Status enable_search(const std::string &profile);

	Status configure_persistence(const std::string& file_path,
	                             bool* created);
	Status load();
	Status save(const std::map<SymbolId, Symbol>& symbols,
	            const std::map<std::string, SymbolId>& codes,
	            SymbolId next_id) const;
	Status persist(const std::map<SymbolId, Symbol>& symbols,
	               const std::map<std::string, SymbolId>& codes,
	               SymbolId next_id);
	// apply_upsert performs the in-memory insert-or-update comparison. Returns
	// true when the stored state actually changed; false when the record already
	// matched field-by-field. Does not touch disk.
	bool apply_upsert(const Symbol& symbol, SymbolId* out_id);
	// flush_if_dirty persists candidate state outside of a batch. Inside a
	// batch, it records that a change has been observed and returns immediately.
	Status flush_if_dirty(const std::map<SymbolId, Symbol>& symbols,
	                      const std::map<std::string, SymbolId>& codes,
	                      SymbolId next_id);

	std::map<SymbolId, Symbol> by_id_;
	std::map<std::string, SymbolId> by_code_;
	SymbolId next_id_;
	std::string path_;
	Status status_;

	bool in_batch_;
	bool batch_dirty_;
	// Pre-batch snapshot used by abort_batch to roll back in-memory state.
	std::map<SymbolId, Symbol> saved_by_id_;
	std::map<std::string, SymbolId> saved_by_code_;
	SymbolId saved_next_id_;

	// NULL when the market did not configure a search profile.
	std::unique_ptr<SearchEngine> search_;
	// Changed ids accumulated inside one batch; the index is updated once at
	// successful commit using saved_by_id_ as the pre-batch old state.
	std::vector<SymbolId> batch_search_dirty_;
};

// Actions owns the dated corporate-action records for one Market. Its records
// are separate from Symbol metadata because each symbol has many events.
class Actions {
public:
	Actions(const std::string &file_path, Igniter *igniter = NULL,
		uint32_t flush_interval_seconds = 60);
	~Actions();

	// upsert accepts a source event keyed by Action::external_event_key. A retry
	// is a no-op; a changed representation with the same key replaces one action.
	Status upsert(const Action& action);
	Status get(SymbolId symbol_id,
	           const std::string& begin,
	           const std::string& end,
	           std::vector<Action>* out) const;
	// remove retracts a source event by its symbol and external key. Removing an
	// already absent key succeeds so source reconciliation can be retried safely.
	Status remove(SymbolId symbol_id, const std::string& external_event_key);
	// adjust_range adjusts an array of bars (one symbol, time-sorted ascending)
	Status adjust_range(SymbolId symbol_id, AdjustMode mode,
			std::vector<Bar>::iterator begin, std::vector<Bar>::iterator end) const;
	Status status() const;
	// flush writes dirty actions to disk. No-op when nothing has changed.
	Status flush();

private:
	friend class Market;
	Status load();
	Status save() const;
	// SymbolId -> Action vec sorted by date
	std::map<SymbolId, std::vector<Action>> actions_;
	// ActionId -> SymbolId and idx in actions_ vector
	std::map<ActionId, std::pair<SymbolId, size_t>> by_id_;
	std::map<std::pair<SymbolId, std::string>, ActionId> by_external_event_key_;
	ActionId next_id_;
	std::string path_;
	Status status_;
	bool dirty_ = false;
	Igniter *igniter_ = NULL;
	Igniter::Handle flush_handle_ = 0;
};

// History manages one frequency of market data. Market owns one daily and one
// hourly instance; its storage layers remain private implementation details.
class History {
public:
	~History();

	Frequency frequency() const;
	Status status() const;
	Status put(const Bar& bar);
	Status put(const std::vector<Bar>& bars);
	Status get(SymbolId symbol_id, const std::string& time, Bar* out) const;
	Status get(SymbolId symbol_id,
	           const std::string& begin,
	           const std::string& end,
	           AdjustMode adjust_mode,
	           std::vector<Bar>* out) const;
	Status get(const std::vector<SymbolId>& symbol_ids,
	           const std::string& begin,
	           const std::string& end,
	           AdjustMode adjust_mode,
	           std::vector<Bar>* out) const;
	Status flush();
	Status seal_before(const std::string& time);

private:
	friend class Market;
	History(Frequency frequency,
	        const Calendar& calendar,
	        const std::string& market_path,
	        const Actions& actions,
	        const Status& initial_status,
			DataFields fields, Market *market);

	Frequency frequency_;
	const Calendar& calendar_;
	const Actions& actions_;
	DataFields fields_;
	Market *market_;
	Status status_;
	std::string frequency_path_;
	std::unique_ptr<ActiveStore> active_;
	std::unique_ptr<StagingStore> staging_;
	std::unique_ptr<VaultStore> vault_;
};

// MarketDef describes one market to be created: its short name, its schedule
// string (e.g. "CNA") that selects the calendar and trading hours, and which
// bar fields are populated on input (defaults to OHLCV).
struct MarketDef {
	std::string name;
	std::string schedule;
	DataFields fields;
	// search is the optional fuzzy-search profile ("CNA"); empty disables it.
	std::string search;

	MarketDef() : fields(DataFields::OHLCV) {}
	MarketDef(const std::string &n, const std::string &s,
		DataFields f = DataFields::OHLCV,
		const std::string &search_profile = "")
		: name(n), schedule(s), fields(f), search(search_profile) {}
};

// LoadMarketsConfig parses the "markets" group from a libconfig-format config
// file. The caller passes the full config file path; this function reads only
// the markets list and leaves other fields to higher-level parsers.
Status LoadMarketsConfig(const std::string& config_path,
                         std::vector<MarketDef>* out_markets);

// Markets is the root-level zStFS entry point. It owns every configured Market
// and its library-managed storage directory under root_path/markets/.
class Markets {
public:
	// Constructs Markets from an explicit list of market definitions. The
	// markets directory is created under root_path when it does not yet exist.
	Markets(const std::string& root_path, const std::vector<MarketDef>& markets);

	const std::string& root_path() const;
	Status status() const;
	Status get(const std::string& name, Market** out);
	Status get(const std::string& name, const Market** out) const;
	// seal_all_before computes (today - trading_days_back) using each market's
	// own calendar, then calls seal_before on that market's daily and hourly
	// histories. Results are collected per market+frequency so a failure in
	// one does not stop the rest; the overall status is the first error seen.
	Status seal_all_before(const std::string& today_local, int trading_days_back);

	Igniter *igniter() { return &igniter_; }
	const Igniter *igniter() const { return &igniter_; }

private:
	// initialize validates the root path, ensures the markets/ directory
	// exists, and constructs each Market in the provided list.
	Status initialize(const std::vector<MarketDef>& markets);

	std::string root_path_;

	// IMPORTANT: igniter_ MUST be declared BEFORE by_name_,
	// because the destructor of Market will reference igniter_
	Igniter igniter_;
	std::map<std::string, std::unique_ptr<Market> > by_name_;

	Status status_;
};

}  // namespace zstfs

