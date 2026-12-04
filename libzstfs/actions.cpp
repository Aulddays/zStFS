// actions.cpp
//
// Owns raw corporate actions and their durable ZAC8 representation. Stable
// source event keys make retries, corrections, and withdrawals idempotent;
// the library maps those keys to private Action IDs. Actions are written as one
// complete replacement file, then the Market publishes a manifest describing
// that accepted file. Adjustment anchors are derived only in memory so
// persisted data remains auditable and lossless.

#include "zstfs/market.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <utility>
#include <vector>

#include <unistd.h>

#include "serialization.h"
#include <zstfs/pe_log.h>

namespace zstfs {

// =============================================================================
// Lifecycle and Persistence Configuration
// Market supplies persistence before actions accept mutations.

Actions::Actions(const std::string &file_path,
	Igniter *igniter, uint32_t flush_interval_seconds)
	: next_id_(kInvalidActionId + 1), status_(Status::Ok())
{
	path_ = file_path;
	status_ = load();
	if (!status_.ok())
		return;
	igniter_ = igniter;
	if (igniter_)
		flush_handle_ = igniter_->register_task(flush_interval_seconds, [this]() { flush(); });
}

Actions::~Actions()
{
	if (igniter_ && flush_handle_ != 0)
		igniter_->unregister(flush_handle_);
	if (status_.ok())
		flush();
}

Status Actions::status() const {
	return status_;
}

// =============================================================================
// ZAC8 Persistence
// ZAC8 retains raw events only; adjustment anchors remain in memory.

static const uint16_t kActionsVersion = 2;
static const std::string::size_type kMaxExternalEventKeyLength = 65535;
typedef std::pair<SymbolId, std::string> ExternalActionKey;

static ExternalActionKey ActionKey(const Action& action) {
	return ExternalActionKey(action.symbol_id, action.external_event_key);
}

static bool ValidActionType(ActionType type) {
	const int value = static_cast<int>(type);
	return value >= static_cast<int>(ActionType::Split) &&
		value <= static_cast<int>(ActionType::RightsIssue);
}

static bool ValidAction(const Action &action)
{
	if (action.external_event_key.empty() ||
		action.external_event_key.size() > kMaxExternalEventKeyLength ||
		action.symbol_id == kInvalidSymbolId || action.effective_date.empty() ||
		!ValidActionType(action.type) || !std::isfinite(action.factor) ||
		!std::isfinite(action.cash_value)) {
		return false;
	}
	if ((action.type == ActionType::Split || action.type == ActionType::StockDividend ||
			action.type == ActionType::RightsIssue) && action.factor <= 1.0)
	{
		return false;
	}
	if (action.type == ActionType::ReverseSplit && action.factor >= 1.0)
	{
		return false;
	}
	if ((action.type == ActionType::CashDividend || action.type == ActionType::RightsIssue) &&
		action.cash_value < 0.0)
	{
		return false;
	}
	return true;
}

static void PutAction(std::vector<uint8_t>* bytes, const Action& action) {
	PutU32(bytes, action.id);
	PutU32(bytes, action.symbol_id);
	PutU8(bytes, static_cast<uint8_t>(action.type));
	PutU8(bytes, 0);
	PutU16(bytes, 0);
	PutDouble(bytes, action.factor);
	PutDouble(bytes, action.cash_value);
	PutString(bytes, action.effective_date);
	PutString(bytes, action.external_event_key);
}

static bool GetAction(const std::vector<uint8_t>& bytes, size_t* offset, Action* action) {
	uint32_t id = 0;
	uint32_t symbol_id = 0;
	uint8_t type = 0;
	uint8_t reserved8 = 0;
	uint16_t reserved16 = 0;
	if (!GetU32(bytes, offset, &id) || !GetU32(bytes, offset, &symbol_id) ||
		!GetU8(bytes, offset, &type) || !GetU8(bytes, offset, &reserved8) ||
		!GetU16(bytes, offset, &reserved16) || reserved8 != 0 || reserved16 != 0 ||
		!GetDouble(bytes, offset, &action->factor) ||
		!GetDouble(bytes, offset, &action->cash_value) ||
		!GetString(bytes, offset, &action->effective_date) ||
		!GetString(bytes, offset, &action->external_event_key)) {
		return false;
	}
	action->id = id;
	action->symbol_id = symbol_id;
	action->type = static_cast<ActionType>(type);
	return ValidAction(*action) && action->id != kInvalidActionId;
}

Status Actions::load()
{
	actions_.clear();
	by_id_.clear();
	by_external_event_key_.clear();
	next_id_ = kInvalidActionId + 1;
	std::ifstream input(path_.c_str(), std::ios::binary);
	if (!input)
	{
		if (access(path_.c_str(), F_OK) == 0)
		{
			PELOG_LOG((PLV_ERROR, "actions load: cannot open %s (errno=%d)\n", path_.c_str(), errno));
			status_ = Status::Error(ErrorCode::IoError, "cannot open actions.bin");
			return status_;
		}
		status_ = save();
		return status_;
	}
	std::vector<uint8_t> bytes((std::istreambuf_iterator<char>(input)),
		std::istreambuf_iterator<char>());
	size_t offset = 0;
	uint16_t version = 0;
	uint16_t reserved = 0;
	uint32_t count = 0;
	uint32_t persisted_next_id = 0;
	if (bytes.size() < 16 || bytes[0] != 'Z' || bytes[1] != 'A' ||
		bytes[2] != 'C' || bytes[3] != '8')
	{
		PELOG_LOG((PLV_ERROR, "actions load: bad magic in %s\n", path_.c_str()));
		status_ = Status::Error(ErrorCode::CorruptData, "invalid actions.bin magic");
		return status_;
	}
	offset = 4;
	if (!GetU16(bytes, &offset, &version) || !GetU16(bytes, &offset, &reserved) ||
		!GetU32(bytes, &offset, &count) || !GetU32(bytes, &offset, &persisted_next_id) ||
		reserved != 0 || persisted_next_id == 0 || count > bytes.size()) {
		status_ = Status::Error(ErrorCode::CorruptData, "invalid actions.bin header");
		return status_;
	}
	if (version != kActionsVersion) {
		status_ = Status::Error(ErrorCode::CorruptData,
			"unsupported actions.bin version; reimport corporate actions");
		return status_;
	}
	ActionId max_id = kInvalidActionId;
	for (uint32_t i = 0; i < count; ++i) {
		Action action = {};
		if (!GetAction(bytes, &offset, &action) ||
			by_id_.find(action.id) != by_id_.end() ||
			by_external_event_key_.find(ActionKey(action)) != by_external_event_key_.end()) {
			status_ = Status::Error(ErrorCode::CorruptData, "invalid actions.bin record");
			return status_;
		}
		std::vector<Action> &vec = actions_[action.symbol_id];
		vec.push_back(action);
		by_id_[action.id] = std::make_pair(action.symbol_id, vec.size() - 1);
		by_external_event_key_[ActionKey(action)] = action.id;
		max_id = std::max(max_id, action.id);
	}
	if (offset != bytes.size() || persisted_next_id <= max_id) {
		status_ = Status::Error(ErrorCode::CorruptData, "invalid actions.bin tail");
		return status_;
	}
	next_id_ = persisted_next_id;
	// sort each symbol's vector and rebuild by_id_ indices
	for (std::map<SymbolId, std::vector<Action> >::iterator sit = actions_.begin();
		 sit != actions_.end(); ++sit) {
		std::sort(sit->second.begin(), sit->second.end());
		for (size_t i = 0; i < sit->second.size(); ++i)
			by_id_[sit->second[i].id] = std::make_pair(sit->first, i);
	}
	status_ = Status::Ok();
	return status_;
}

Status Actions::save() const
{
	std::vector<uint8_t> bytes;
	bytes.push_back('Z');
	bytes.push_back('A');
	bytes.push_back('C');
	bytes.push_back('8');
	PutU16(&bytes, kActionsVersion);
	PutU16(&bytes, 0);
	PutU32(&bytes, static_cast<uint32_t>(by_id_.size()));
	PutU32(&bytes, next_id_);

	// write in ActionId order for stable file layout
	for (std::map<ActionId, std::pair<SymbolId, size_t> >::const_iterator it = by_id_.begin();
		 it != by_id_.end(); ++it)
	{
		const Action &action = actions_.at(it->second.first)[it->second.second];
		PutAction(&bytes, action);
	}

	const std::string temporary = path_ + ".tmp-actions";
	std::ofstream output(temporary.c_str(), std::ios::binary | std::ios::trunc);
	if (!output)
	{
		PELOG_LOG((PLV_ERROR, "actions save: cannot create temp file %s\n", temporary.c_str()));
		return Status::Error(ErrorCode::IoError, "cannot create actions temporary file");
	}
	output.write(reinterpret_cast<const char*>(&bytes[0]), bytes.size());
	output.close();
	if (!output || rename(temporary.c_str(), path_.c_str()) != 0)
	{
		unlink(temporary.c_str());
		PELOG_LOG((PLV_ERROR, "actions save: cannot publish %s (errno=%d)\n", path_.c_str(), errno));
		return Status::Error(ErrorCode::IoError, "cannot publish actions.bin");
	}
	return Status::Ok();
}

Status Actions::flush()
{
	if (!status_.ok())
		return status_;
	if (!dirty_)
		return Status::Ok();
	Status status = save();
	if (!status.ok())
	{
		status_ = status;
		return status;
	}
	dirty_ = false;
	return Status::Ok();
}

// =============================================================================
// Raw Action Mutation and Query
// Raw queries and mutations use stable effective-date then ActionId ordering.

static bool SameAction(const Action& left, const Action& right) {
	return left.id == right.id &&
		left.external_event_key == right.external_event_key &&
		left.symbol_id == right.symbol_id &&
		left.effective_date == right.effective_date &&
		left.type == right.type && left.factor == right.factor &&
		left.cash_value == right.cash_value;
}

Status Actions::upsert(const Action &action)
{
	if (!status_.ok())
		return status_;
	if (!ValidAction(action))
		return Status::Error(ErrorCode::InvalidArgument, "invalid action");
	std::map<ExternalActionKey, ActionId>::const_iterator existing =
		by_external_event_key_.find(ActionKey(action));
	if (existing == by_external_event_key_.end())
	{
		if (next_id_ == kInvalidActionId)
			return Status::Error(ErrorCode::Conflict, "action identifier space is exhausted");
		Action stored = action;
		stored.id = next_id_;

		std::vector<Action> &vec = actions_[stored.symbol_id];
		// find insertion point to keep sorted order
		size_t pos = 0;
		while (pos < vec.size() && vec[pos] < stored)
			++pos;
		vec.insert(vec.begin() + pos, stored);
		// update by_id_ indices for elements at and after pos
		for (size_t i = pos; i < vec.size(); ++i)
			by_id_[vec[i].id] = std::make_pair(stored.symbol_id, i);

		by_external_event_key_[ActionKey(stored)] = stored.id;
		++next_id_;
		dirty_ = true;
		return Status::Ok();
	}

	Action stored = action;
	stored.id = existing->second;
	std::map<ActionId, std::pair<SymbolId, size_t> >::const_iterator id_it = by_id_.find(stored.id);
	if (id_it == by_id_.end())
		return Status::Error(ErrorCode::CorruptData, "action key index is invalid");

	SymbolId symbol_id = id_it->second.first;
	size_t idx = id_it->second.second;
	std::vector<Action> &vec = actions_[symbol_id];
	if (SameAction(vec[idx], stored))
		return Status::Ok();

	// remove old entry
	vec.erase(vec.begin() + idx);
	for (size_t i = idx; i < vec.size(); ++i)
		by_id_[vec[i].id] = std::make_pair(symbol_id, i);

	// insert at new position (may be same symbol or different symbol)
	std::vector<Action> &new_vec = actions_[stored.symbol_id];
	size_t pos = 0;
	while (pos < new_vec.size() && new_vec[pos] < stored)
		++pos;
	new_vec.insert(new_vec.begin() + pos, stored);
	for (size_t i = pos; i < new_vec.size(); ++i)
		by_id_[new_vec[i].id] = std::make_pair(stored.symbol_id, i);

	dirty_ = true;
	return Status::Ok();
}

Status Actions::get(SymbolId symbol_id, const std::string &begin,
	const std::string &end, std::vector<Action> *out) const
{
	if (out == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "out is required");
	}
	if (!status_.ok()) {
		return status_;
	}
	if (!begin.empty() && !end.empty() && begin > end)
		return Status::Error(ErrorCode::InvalidArgument, "begin must not exceed end");
	out->clear();
	std::map<SymbolId, std::vector<Action> >::const_iterator sit = actions_.find(symbol_id);
	if (sit == actions_.end())
		return Status::Ok();
	const std::vector<Action> &vec = sit->second;
	for (size_t i = 0; i < vec.size(); ++i)
	{
		const Action &action = vec[i];
		if (!begin.empty() && action.effective_date < begin)
			continue;
		if (!end.empty() && action.effective_date > end)
			continue;
		out->push_back(action);
	}
	return Status::Ok();
}

Status Actions::remove(SymbolId symbol_id, const std::string &external_event_key)
{
	if (!status_.ok()) {
		return status_;
	}
	if (symbol_id == kInvalidSymbolId || external_event_key.empty() ||
		external_event_key.size() > kMaxExternalEventKeyLength) {
		return Status::Error(ErrorCode::InvalidArgument, "invalid external action key");
	}
	std::map<ExternalActionKey, ActionId>::const_iterator found =
		by_external_event_key_.find(ExternalActionKey(symbol_id, external_event_key));
	if (found == by_external_event_key_.end()) {
		return Status::Ok();
	}
	std::vector<Action> &vec = actions_[symbol_id];
	size_t idx = by_id_[found->second].second;
	vec.erase(vec.begin() + idx);
	// update by_id_ indices for elements after the erased position
	for (size_t i = idx; i < vec.size(); ++i)
		by_id_[vec[i].id] = std::make_pair(symbol_id, i);
	if (vec.empty())
		actions_.erase(symbol_id);

	by_id_.erase(found->second);
	by_external_event_key_.erase(found);
	dirty_ = true;
	return Status::Ok();
}

// =============================================================================
// Bar Adjustment
// Actions are kept sorted by effective_date then ActionId so QFQ/HFQ
// adjustment can walk one symbol's vector in date order.

static void ApplyAction(const Action &action, bool hfq, Bar *bar)
{
	if (action.type == ActionType::CashDividend)
	{
		if (hfq)
		{
			bar->open += action.cash_value;
			bar->high += action.cash_value;
			bar->low += action.cash_value;
			bar->close += action.cash_value;
		}
		else
		{
			bar->open -= action.cash_value;
			bar->high -= action.cash_value;
			bar->low -= action.cash_value;
			bar->close -= action.cash_value;
		}
		return;
	}

	// Split / StockDividend / ReverseSplit: factor = new_shares / old_shares.
	// Split and StockDividend have factor > 1 (more shares, lower price).
	// ReverseSplit has factor < 1 (fewer shares, higher price).
	const bool split_like = action.type == ActionType::Split ||
		action.type == ActionType::StockDividend ||
		action.type == ActionType::ReverseSplit;
	const double factor = action.factor;
	if (split_like)
	{
		if (hfq)
		{
			bar->open *= factor;
			bar->high *= factor;
			bar->low *= factor;
			bar->close *= factor;
			bar->volume /= factor;
		}
		else
		{
			bar->open /= factor;
			bar->high /= factor;
			bar->low /= factor;
			bar->close /= factor;
			bar->volume *= factor;
		}
		return;
	}

	// Rights issue: factor = 1 + ratio, cash_value = subscription price per share.
	// Ex-rights: P_ex = (P + P_rights * (factor - 1)) / factor
	const double ratio = factor - 1.0;
	const double cash_contrib = action.cash_value * ratio;
	if (hfq)
	{
		bar->open = bar->open * factor - cash_contrib;
		bar->high = bar->high * factor - cash_contrib;
		bar->low = bar->low * factor - cash_contrib;
		bar->close = bar->close * factor - cash_contrib;
		bar->volume /= factor;
	}
	else
	{
		bar->open = (bar->open + cash_contrib) / factor;
		bar->high = (bar->high + cash_contrib) / factor;
		bar->low = (bar->low + cash_contrib) / factor;
		bar->close = (bar->close + cash_contrib) / factor;
		bar->volume *= factor;
	}
}

Status Actions::adjust(SymbolId symbol_id, const std::string &time, AdjustMode mode, Bar *bar) const
{
	if (bar == NULL || bar->symbol_id != symbol_id) {
		return Status::Error(ErrorCode::InvalidArgument, "invalid adjustment bar");
	}
	if (mode == AdjustMode::Raw || bar->state != BarState::Normal) {
		return Status::Ok();
	}
	std::map<SymbolId, std::vector<Action> >::const_iterator found = actions_.find(symbol_id);
	if (found == actions_.end())
		return Status::Ok();
	const std::vector<Action> &actions = found->second;
	// QFQ (前复权): align historical prices to the latest (ex-dividend) basis.
	// Apply actions with effective_date > bar time (dividends that happened
	// after the bar, pulling the historical price down to current basis).
	// On the ex-date itself, the market price is already adjusted, so the
	// same-day action is NOT applied (boundary: >, not >=).
	//
	// HFQ (后复权): align all prices to the original (pre-dividend) basis.
	// Apply actions with effective_date <= bar time (dividends that happened
	// on or before the bar, pushing the price back to original basis).
	// On the ex-date itself, the market price is already adjusted, so the
	// same-day action IS applied to restore the original price (boundary: <=).
	if (mode == AdjustMode::QFQ)
	{
		for (std::vector<Action>::const_iterator it = actions.begin(); it != actions.end(); ++it)
		{
			if (it->effective_date > time)
				ApplyAction(*it, false, bar);
		}
	}
	else if (mode == AdjustMode::HFQ)
	{
		for (std::vector<Action>::const_reverse_iterator it = actions.rbegin(); it != actions.rend(); ++it)
		{
			if (it->effective_date <= time)
				ApplyAction(*it, true, bar);
		}
	}
	else
		return Status::Error(ErrorCode::InvalidArgument, "unknown adjustment mode");
	return Status::Ok();
}

}  // namespace zstfs
