// zstfs/data.h
//
// Declares the stable value types exposed by the public Market API. Public
// callers use market-local time strings; the private Calendar owns all compact
// time coordinates used by the history pipeline.

#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace zstfs {

typedef uint32_t SymbolId;
typedef uint32_t ActionId;

const SymbolId kInvalidSymbolId = 0;
const ActionId kInvalidActionId = 0;

enum class Frequency {
	Daily,
	Hourly
};

enum class BarState {
	Normal,
	NotListed,
	Delisted,
	Suspended,
	MarketClosed,
	Missing
};

enum class SymbolState {
	Active,
	Retired
};

enum class ActionType {
	Split,
	ReverseSplit,
	StockDividend,
	CashDividend,
	RightsIssue
};

enum class AdjustMode {
	Raw,
	QFQ,		// 前复权 / Forward adjusted (proportional)
	HFQ,		// 后复权 / Backward adjusted (proportional)
	QFQAffine,	// 前复权-等额 / Forward adjusted (affine model)
	HFQAffine,	// 后复权-等额 / Backward adjusted (affine model)
};

enum class FieldId {
	State,
	Open,
	High,
	Low,
	Close,
	Volume
};

// Bar is one complete daily or hourly OHLCV sample. time uses YYYYMMDD for
// daily data and YYYYMMDD-HHMM for hourly data (market-local time).
struct Bar {
	SymbolId symbol_id;
	Frequency frequency;
	std::string time;
	BarState state;
	float open;
	float high;
	float low;
	float close;
	float volume;
};

// PrecisionProfile controls lossy numeric quantization without exposing the
// internal frame or codec format. Price precision is relative to the value's
// magnitude; no fixed decimal scale is imposed on high-priced instruments.
struct PrecisionProfile {
	double price_relative_epsilon;
	double volume_relative_epsilon;
};

struct SymbolAlias {
	std::string code;
	std::string begin_date;
	std::string end_date;
};

struct Symbol {
	SymbolId id;
	std::string code;
	std::string name;
	std::string security_type;	// index/stock/etf...
	std::string exchange;	// SH/SZ/BJ...
	std::string board;	// Main/STAR/ChiNext...
	std::string industry;
	std::string list_date;
	std::string delist_date;
	uint64_t share_capital;
	uint64_t tradable_share;
	SymbolState state;
	std::string trade_state;	// purchase/redeem status
	std::vector<SymbolAlias> aliases;
};

struct Action {
	ActionId id;
	// external_event_key identifies one source event across retries and
	// corrections. It is unique within its Symbol and remains stable while the
	// event representation changes; id is the library-owned physical key.
	std::string external_event_key;
	SymbolId symbol_id;
	std::string effective_date;
	ActionType type;
	double factor;
	double cash_value;

	bool operator<(const Action &other) const
	{
		if (effective_date != other.effective_date)
			return effective_date < other.effective_date;
		// cash dividend sorts before all factor-based actions on the same day
		// so that ex-dividend + ex-rights produce the correct combined price:
		// P_ex = (P - cash) / factor
		const bool this_cash = (type == ActionType::CashDividend);
		const bool other_cash = (other.type == ActionType::CashDividend);
		if (this_cash != other_cash)
			return this_cash;
		return id < other.id;
	}
};

}  // namespace zstfs

