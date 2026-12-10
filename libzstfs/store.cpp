// store.cpp
//
// Implements the mutable ActiveStore and immutable StagingStore/VaultStore
// layers. These stores own their persistence formats; History coordinates them.
//
#include "store.h"

#include "codec.h"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <dirent.h>
#include <fstream>
#include <iterator>
#include <limits>
#include <queue>
#include <set>
#include <sys/stat.h>
#include <unistd.h>
#include <unordered_map>
#include <utility>

#include "common.h"
#include "serialization.h"
#include "zstfs/market.h"
#include <zstfs/pe_log.h>

namespace zstfs {

// =============================================================================
// Active-Store Validation
//
// Validates the complete bar records accepted by History before they enter the
// mutable active store or its recovery log.
// =============================================================================


bool ValidState(BarState state) {
	return state >= BarState::Normal && state <= BarState::Missing;
}

bool ValidBar(const BlockBar& bar) {
	return bar.state != BarState::Normal ||
		(std::isfinite(bar.open) && bar.open > 0.0 &&
		 std::isfinite(bar.high) && bar.high >= 0.0 &&
		 std::isfinite(bar.low) && bar.low >= 0.0 &&
		 std::isfinite(bar.close) && bar.close > 0.0 &&
		 std::isfinite(bar.volume) && bar.volume >= 0.0 &&
		 bar.high >= std::max(bar.open, bar.close) &&
		 bar.low <= std::min(bar.open, bar.close));
}


// =============================================================================
// Active Store, Recovery Log, and Public History API
//
// Active owns the only mutable copy of a bar. Data is grouped by time block so
// a completed block can be handed to Staging without reshaping it. The append
// log records individual accepted positions because random writes are the
// Active workload; M4 keeps sealed records in the log until persistent Staging exists.
// =============================================================================

BlockBar MissingBlockBar() {
	BlockBar bar = {};
	bar.state = BarState::Missing;
	return bar;
}

bool SerializeActiveRecord(const ActiveRecord& record,
				  std::vector<uint8_t>* bytes) {
	if (bytes == NULL || !ValidState(record.bar.state) ||
		record.symbol_id == kInvalidSymbolId || !ValidBar(record.bar)) {
		return false;
	}
	bytes->clear();
	PutU32(bytes, kActiveRecordMagic);
	PutU8(bytes, kActiveRecordVersion);
	PutU8(bytes, static_cast<uint8_t>(record.frequency));
	PutU8(bytes, static_cast<uint8_t>(record.bar.state));
	PutU8(bytes, 0);
	PutU32(bytes, record.symbol_id);
	PutU32(bytes, record.time_id);
	PutFloat(bytes, record.bar.open);
	PutFloat(bytes, record.bar.high);
	PutFloat(bytes, record.bar.low);
	PutFloat(bytes, record.bar.close);
	PutFloat(bytes, record.bar.volume);
	return bytes->size() == kActiveRecordBytes;
}

Status ParseActiveRecord(const std::vector<uint8_t>& bytes,
				size_t offset,
				ActiveRecord* record) {
	if (record == NULL || offset > bytes.size() ||
		bytes.size() - offset < kActiveRecordBytes) {
		return Status::Error(ErrorCode::CorruptData, "truncated active record");
	}
	std::vector<uint8_t> data(bytes.begin() + offset,
					  bytes.begin() + offset + kActiveRecordBytes);
	size_t cursor = 0;
	uint32_t magic = 0;
	uint8_t version = 0;
	uint8_t frequency = 0;
	uint8_t state = 0;
	uint8_t reserved = 0;
	if (!GetU32(data, &cursor, &magic) || !GetU8(data, &cursor, &version) ||
		!GetU8(data, &cursor, &frequency) || !GetU8(data, &cursor, &state) ||
		!GetU8(data, &cursor, &reserved) ||
		!GetU32(data, &cursor, &record->symbol_id) ||
		!GetU32(data, &cursor, &record->time_id) ||
		!GetFloat(data, &cursor, &record->bar.open) ||
		!GetFloat(data, &cursor, &record->bar.high) ||
		!GetFloat(data, &cursor, &record->bar.low) ||
		!GetFloat(data, &cursor, &record->bar.close) ||
		!GetFloat(data, &cursor, &record->bar.volume) ||
		cursor != data.size() || magic != kActiveRecordMagic ||
		version != kActiveRecordVersion || reserved != 0 || frequency > 1 ||
		record->symbol_id == kInvalidSymbolId) {
		return Status::Error(ErrorCode::CorruptData, "invalid active record header");
	}
	record->frequency = static_cast<Frequency>(frequency);
	record->bar.state = static_cast<BarState>(state);
	if (!ValidState(record->bar.state) || !ValidBar(record->bar)) {
		return Status::Error(ErrorCode::CorruptData, "invalid active record values");
	}
	return Status::Ok();
}

Status ResolveTime(const Calendar& calendar,
			  Frequency frequency,
			  const std::string& local_time,
			  TimeId* time_id,
			  TimeId* block_id,
			  BlockOff* block_offset) {
	if (time_id == NULL || block_id == NULL || block_offset == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "time outputs are required");
	}
	TimeId day_time_id = 0;
	Status status = Status::Ok();
	if (frequency == Frequency::Daily) {
		status = calendar.time_id(local_time, &day_time_id);
		if (!status.ok()) {
			return status;
		}
		*time_id = day_time_id;
	} else {
		HourSlot slot = 0;
		status = calendar.time_id(local_time.substr(0, 8), &day_time_id);
		if (!status.ok()) {
			return status;
		}
		if (local_time.size() > 8)	// else: no hourly part, just use slot 0
		{
			status = calendar.hour_slot(local_time, &slot);
			if (!status.ok())
				return status;
		}
		*time_id = hourly_bar_id(time_day(day_time_id), slot);
	}
	return calendar.block_offset(frequency, local_time, block_id, block_offset);
}

Status LocalTime(const Calendar& calendar,
			    Frequency frequency,
			    TimeId time_id,
			    std::string* out) {
	if (out == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "local time output is required");
	}
	const TimeId day_time_id = daily_bar_id(time_day(time_id));
	if (frequency == Frequency::Daily) {
		if (time_slot(time_id) != 0) {
			return Status::Error(ErrorCode::CorruptData, "daily active record has an hourly slot");
		}
		return calendar.date(day_time_id, out);
	}
	return calendar.local_time(day_time_id, time_slot(time_id), out);
}

bool ActiveBarOrder(const ActiveBar& left, const ActiveBar& right) {
	return left.time_id != right.time_id ? left.time_id < right.time_id :
		left.symbol_id < right.symbol_id;
}

ActiveStore::ActiveStore(Frequency frequency,
			const Calendar &calendar,
			const std::string &market_path,
			Igniter *igniter,
			size_t flush_bytes,
			uint32_t flush_interval_seconds)
		: frequency_(frequency),
			calendar_(calendar),
			path_(market_path + "/active.data"),
			replay_status_(Status::Ok()),
			flush_bytes_(flush_bytes == 0 ? 1 : flush_bytes),
			dirty_bytes_(0),
			igniter_(igniter),
			flush_handle_(0)
{
	FILE *fp = fopen(path_.c_str(), "rb");
	if (fp == NULL)
	{
		if (igniter_)
			flush_handle_ = igniter_->register_task(flush_interval_seconds,
				[this]() { flush(); });
		return;
	}
	fseek(fp, 0, SEEK_END);
	long file_size = ftell(fp);
	rewind(fp);
	if (file_size < 0)
	{
		fclose(fp);
		replay_status_ = Status::Error(ErrorCode::IoError, "cannot read active log size");
		return;
	}
	const size_t complete_bytes =
		static_cast<size_t>(file_size) - static_cast<size_t>(file_size) % kActiveRecordBytes;

	// If a partial record is present at the tail, truncate it away before
	// replaying. A half-written record has no valid semantics and would cause
	// the next flush to append after corrupt bytes.
	if (complete_bytes != static_cast<size_t>(file_size))
	{
		std::vector<uint8_t> prefix(complete_bytes);
		if (complete_bytes > 0 &&
			fread(prefix.data(), 1, complete_bytes, fp) != complete_bytes)
		{
			fclose(fp);
			replay_status_ = Status::Error(ErrorCode::IoError, "cannot read active log prefix");
			return;
		}
		fclose(fp);
		fp = fopen(path_.c_str(), "wb");
		if (fp == NULL)
		{
			replay_status_ = Status::Error(ErrorCode::IoError,
				"cannot repair truncated active log");
			return;
		}
		if (complete_bytes > 0 &&
			fwrite(prefix.data(), 1, complete_bytes, fp) != complete_bytes)
		{
			fclose(fp);
			replay_status_ = Status::Error(ErrorCode::IoError,
				"cannot finish active log repair");
			return;
		}
		fflush(fp);
		fclose(fp);
		// Reopen for streaming replay below.
		fp = fopen(path_.c_str(), "rb");
		if (fp == NULL)
		{
			replay_status_ = Status::Error(ErrorCode::IoError,
				"cannot reopen active log after repair");
			return;
		}
	}
	// Stream records in chunks. Avoids loading the entire log into a single
	// buffer, which cuts peak RSS roughly by the file size (600+ MB for a
	// full daily market).
	const size_t kBufRecords = 4096;
	std::vector<uint8_t> buf(kBufRecords * kActiveRecordBytes);
	size_t remaining = complete_bytes;
	while (remaining > 0)
	{
		size_t to_read = remaining < buf.size() ? remaining : buf.size();
		size_t got = fread(buf.data(), 1, to_read, fp);
		if (got != to_read)
		{
			fclose(fp);
			replay_status_ = Status::Error(ErrorCode::IoError, "short read of active log");
			return;
		}
		size_t count = got / kActiveRecordBytes;
		for (size_t i = 0; i < count; ++i)
		{
			ActiveRecord record;
			replay_status_ = ParseActiveRecord(buf, i * kActiveRecordBytes, &record);
			if (!replay_status_.ok())
			{
				fclose(fp);
				return;
			}
			if (record.frequency != frequency_)
			{
				continue;
			}
			TimeId block_id = 0;
			BlockOff block_offset = 0;
			replay_status_ = calendar_.block_offset(frequency_, record.time_id,
													&block_id, &block_offset);
			if (!replay_status_.ok())
			{
				fclose(fp);
				return;
			}
			replay_status_ = put(record.symbol_id, record.time_id, record.bar, true);
			if (!replay_status_.ok())
			{
				fclose(fp);
				return;
			}
		}
		remaining -= got;
	}
	fclose(fp);
	if (igniter_)
		flush_handle_ = igniter_->register_task(flush_interval_seconds,
			[this]() { flush(); });
}

ActiveStore::~ActiveStore() {
	if (igniter_ && flush_handle_ != 0)
		igniter_->unregister(flush_handle_);
	flush();
}

Status ActiveStore::put(SymbolId symbol_id, TimeId time_id, const BlockBar &bar, bool replay)
{
	// This write must be synchronized with reads, sealing, and timer flushes.
	std::lock_guard<std::mutex> lock(mutex_);
	if (!replay_status_.ok()) {
		return replay_status_;
	}
	if (symbol_id == kInvalidSymbolId || !ValidState(bar.state) || !ValidBar(bar)) {
		return Status::Error(ErrorCode::InvalidArgument, "invalid active bar");
	}
	TimeId block_id = 0;
	BlockOff block_offset = 0;
	Status status = calendar_.block_offset(frequency_, time_id, &block_id, &block_offset);
	if (!status.ok())
		return status;
	BlockOff block_length = 0;
	status = calendar_.block_length(frequency_, block_id, &block_length);
	if (!status.ok()) {
		return status;
	}
	if (block_offset >= block_length) {
		return Status::Error(ErrorCode::InvalidArgument, "active bar offset is outside its block");
	}
	std::map<TimeId, ActiveTimeBlock>::iterator block_it = blocks_.find(block_id);
	if (block_it == blocks_.end()) {
		ActiveTimeBlock block = {};
		block.position_count = block_length;
		block_it = blocks_.insert(std::make_pair(block_id, block)).first;
	} else if (block_it->second.position_count != block_length) {
		return Status::Error(ErrorCode::CorruptData, "active block length changed during use");
	}
	std::map<SymbolId, ActiveStockBlock>::iterator stock_it =
		block_it->second.stocks.find(symbol_id);
	if (stock_it == block_it->second.stocks.end()) {
		ActiveStockBlock stock;
		stock.positions.assign(block_length, MissingBlockBar());
		stock.time_ids.assign(block_length, 0);
		stock.present.assign(block_length, false);
		stock.dirty.assign(block_length, false);
		stock_it = block_it->second.stocks.insert(std::make_pair(symbol_id, stock)).first;
	}
	ActiveStockBlock& stock = stock_it->second;
	if (stock.present[block_offset] && !replay) {
		return Status::Error(ErrorCode::AlreadyPresent, "active bar is already present");
	}
	stock.positions[block_offset] = bar;
	stock.time_ids[block_offset] = time_id;
	stock.present[block_offset] = true;
	stock.dirty[block_offset] = !replay;
	if (!replay) {
		dirty_bytes_ += kActiveRecordBytes;
	}
	return Status::Ok();
}

bool ActiveStore::contains(SymbolId symbol_id, TimeId time_id) const {
	// This duplicate check must be synchronized with writes and timer flushes.
	std::lock_guard<std::mutex> lock(mutex_);
	for (std::map<TimeId, ActiveTimeBlock>::const_iterator block = blocks_.begin();
		 block != blocks_.end(); ++block) {
		std::map<SymbolId, ActiveStockBlock>::const_iterator stock =
			block->second.stocks.find(symbol_id);
		if (stock == block->second.stocks.end()) {
			continue;
		}
		for (size_t i = 0; i < stock->second.present.size(); ++i) {
			if (stock->second.present[i] && stock->second.time_ids[i] == time_id) {
				return true;
			}
		}
	}
	return false;
}

Status ActiveStore::get(SymbolId symbol_id, TimeId time_id, BlockBar *out) const
{
	// This read must be synchronized with writes, sealing, and timer flushes.
	std::lock_guard<std::mutex> lock(mutex_);
	if (out == NULL || symbol_id == kInvalidSymbolId) {
		return Status::Error(ErrorCode::InvalidArgument, "active read output and symbol are required");
	}
	if (!replay_status_.ok()) {
		return replay_status_;
	}
	TimeId block_id = 0;
	BlockOff block_offset = 0;
	Status status = calendar_.block_offset(frequency_, time_id, &block_id, &block_offset);
	if (!status.ok())
		return status;
	std::map<TimeId, ActiveTimeBlock>::const_iterator block = blocks_.find(block_id);
	if (block == blocks_.end() || block_offset >= block->second.position_count) {
		return Status::Error(ErrorCode::NotFound, "active bar was not found");
	}
	std::map<SymbolId, ActiveStockBlock>::const_iterator stock =
		block->second.stocks.find(symbol_id);
	if (stock == block->second.stocks.end() || !stock->second.present[block_offset]) {
		return Status::Error(ErrorCode::NotFound, "active bar was not found");
	}
	*out = stock->second.positions[block_offset];
	return Status::Ok();
}

Status ActiveStore::range(const std::vector<SymbolId>& symbol_ids,
				  TimeId begin,
				  TimeId end,
				  std::vector<ActiveBar>* out) const {
	// This range read must be synchronized with writes, sealing, and timer flushes.
	std::lock_guard<std::mutex> lock(mutex_);
	if (out == NULL || begin > end) {
		return Status::Error(ErrorCode::InvalidArgument, "invalid active range");
	}
	if (!replay_status_.ok()) {
		return replay_status_;
	}
	out->clear();
	// Per-block stocks are indexed by symbol_id in ActiveStore, so we iterate blocks
	// and look up each requested symbol directly
	// Block keys are block-aligned TimeIds; snap begin down to its block start.
	const TimeId begin_block_day = time_day(begin) - (time_day(begin) % kTimeBlockDayLength);
	const TimeId begin_block_id = daily_bar_id(begin_block_day);
	auto block_end = blocks_.upper_bound(end);
	for (auto block = blocks_.lower_bound(begin_block_id); block != block_end; ++block)
	{
		const std::map<SymbolId, ActiveStockBlock> &stocks = block->second.stocks;
		for (size_t s = 0; s < symbol_ids.size(); ++s)
		{
			auto stock = stocks.find(symbol_ids[s]);
			if (stock == stocks.end())
				continue;
			for (size_t i = 0; i < stock->second.present.size(); ++i)
			{
				if (!stock->second.present[i] || stock->second.time_ids[i] < begin || stock->second.time_ids[i] > end)
					continue;
				ActiveBar value = {symbol_ids[s], stock->second.time_ids[i], stock->second.positions[i]};
				out->push_back(value);
			}
		}
	}
	std::sort(out->begin(), out->end(), ActiveBarOrder);
	return Status::Ok();
}

Status ActiveStore::latest_time(SymbolId symbol_id, TimeId *out, TimeId limit) const
{
	// Walk blocks in reverse order and find the last position at which the
	// symbol has data. The in-memory block map and per-stock presence vector
	// make this O(blocks * stock_positions) in the worst case, but ActiveStore
	// holds only a small number of unsealed blocks so this is effectively constant.
	std::lock_guard<std::mutex> lock(mutex_);
	if (!replay_status_.ok())
	{
		return replay_status_;
	}
	if (symbol_id == kInvalidSymbolId || out == NULL)
	{
		return Status::Error(ErrorCode::InvalidArgument, "invalid latest_time arguments");
	}
	for (auto block = blocks_.crbegin(); block != blocks_.crend(); ++block)
	{
		// If this block's start time is already <= limit, no newer data exists.
		if (limit > 0 && block->first <= limit)
			break;
		std::map<SymbolId, ActiveStockBlock>::const_iterator stock =
			block->second.stocks.find(symbol_id);
		if (stock == block->second.stocks.end()) continue;
		// Find the last present position within this stock's block.
		for (int i = static_cast<int>(stock->second.present.size()) - 1; i >= 0; --i)
		{
			if (stock->second.present[i])
			{
				TimeId t = stock->second.time_ids[i];
				if (limit > 0 && t <= limit)
					continue;
				*out = t;
				return Status::Ok();
			}
		}
	}
	return Status::Error(ErrorCode::NotFound, "no active history for symbol");
}

// The byte trigger is evaluated after History has completed its current
// accepted batch. The timer uses the same locked writer path, so a threshold
// flush and a periodic flush cannot append overlapping record batches.
Status ActiveStore::flush_if_needed() {
	// This threshold check and flush must be synchronized with writes and the timer.
	std::lock_guard<std::mutex> lock(mutex_);
	if (dirty_bytes_ < flush_bytes_)
		return Status::Ok();
	return flush_locked();
}

Status ActiveStore::flush() {
	// This explicit flush must be synchronized with Active mutations and the timer.
	std::lock_guard<std::mutex> lock(mutex_);
	return flush_locked();
}

Status ActiveStore::flush_locked() {
	if (!replay_status_.ok()) {
		return replay_status_;
	}
	bool has_dirty = false;
	for (std::map<TimeId, ActiveTimeBlock>::const_iterator block = blocks_.begin();
		 block != blocks_.end() && !has_dirty; ++block) {
		for (std::map<SymbolId, ActiveStockBlock>::const_iterator stock =
			 block->second.stocks.begin(); stock != block->second.stocks.end() && !has_dirty;
			 ++stock) {
			for (size_t i = 0; i < stock->second.dirty.size(); ++i) {
				if (stock->second.dirty[i]) {
					has_dirty = true;
					break;
				}
			}
		}
	}
	if (!has_dirty) {
		return Status::Ok();
	}
	std::ofstream output(path_.c_str(), std::ios::binary | std::ios::app);
	if (!output)
	{
		PELOG_LOG((PLV_ERROR, "active store: cannot append %s (errno=%d)\n", path_.c_str(), errno));
		return Status::Error(ErrorCode::IoError, "cannot append active log");
	}
	for (std::map<TimeId, ActiveTimeBlock>::iterator block = blocks_.begin();
		 block != blocks_.end(); ++block) {
		for (std::map<SymbolId, ActiveStockBlock>::iterator stock =
			 block->second.stocks.begin(); stock != block->second.stocks.end(); ++stock) {
			for (size_t i = 0; i < stock->second.dirty.size(); ++i) {
				if (!stock->second.dirty[i]) {
					continue;
				}
				ActiveRecord record = {frequency_, stock->first, stock->second.time_ids[i],
					stock->second.positions[i]};
				std::vector<uint8_t> bytes;
				if (!SerializeActiveRecord(record, &bytes)) {
					return Status::Error(ErrorCode::CorruptData, "invalid dirty active bar");
				}
				output.write(reinterpret_cast<const char*>(&bytes[0]), bytes.size());
				if (!output)
				{
					PELOG_LOG((PLV_ERROR, "active store: write failed %s\n", path_.c_str()));
					return Status::Error(ErrorCode::IoError, "cannot write active log");
				}
			}
		}
	}
	output.flush();
	if (!output)
	{
		PELOG_LOG((PLV_ERROR, "active store: flush failed %s\n", path_.c_str()));
		return Status::Error(ErrorCode::IoError, "cannot flush active log");
	}
	for (std::map<TimeId, ActiveTimeBlock>::iterator block = blocks_.begin();
		 block != blocks_.end(); ++block) {
		for (std::map<SymbolId, ActiveStockBlock>::iterator stock =
			 block->second.stocks.begin(); stock != block->second.stocks.end(); ++stock) {
			std::fill(stock->second.dirty.begin(), stock->second.dirty.end(), false);
		}
	}
	dirty_bytes_ = 0;
	return Status::Ok();
}

Status ActiveStore::collect_before(TimeId time_id,
					       std::vector<StockTimeBlock>* sealed,
					       std::vector<ActiveBar>* sealed_bars) {
	// This snapshot must be synchronized with writes, reads, and timer flushes.
	std::lock_guard<std::mutex> lock(mutex_);
	if (sealed == NULL || sealed_bars == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "sealed outputs are required");
	}
	if (!replay_status_.ok()) {
		return replay_status_;
	}
	Status status = flush_locked();
	if (!status.ok()) {
		return status;
	}
	sealed->clear();
	sealed_bars->clear();
	const TimeId cutoff_day = time_day(time_id);
	const TimeId block_days = kTimeBlockDayLength;
	for (std::map<TimeId, ActiveTimeBlock>::iterator block = blocks_.begin();
		 block != blocks_.end();) {
		if (time_day(block->first) + block_days > cutoff_day) {
			++block;
			continue;
		}
		for (std::map<SymbolId, ActiveStockBlock>::const_iterator stock =
			 block->second.stocks.begin(); stock != block->second.stocks.end(); ++stock) {
			StockTimeBlock completed = {};
			completed.key.symbol_id = stock->first;
			completed.key.time_block_id = block->first;
			completed.positions = stock->second.positions;
			for (size_t i = 0; i < stock->second.present.size(); ++i) {
				if (!stock->second.present[i]) {
					continue;
				}
				const TimeId day = time_day(stock->second.time_ids[i]);
				const TimeId day_offset = day - time_day(block->first);
				if (day_offset < 64) {
					completed.day_presence |= static_cast<uint64_t>(1) << day_offset;
				}
				ActiveBar active_bar = {stock->first, stock->second.time_ids[i],
					stock->second.positions[i]};
				sealed_bars->push_back(active_bar);
			}
			sealed->push_back(completed);
		}
		++block;
	}
	return Status::Ok();
}

Status ActiveStore::seal_foreach(TimeId time_id,
				 const std::function<Status(const StockTimeBlock&)> &callback)
{
	std::lock_guard<std::mutex> lock(mutex_);
	if (!replay_status_.ok())
		return replay_status_;
	Status status = flush_locked();
	if (!status.ok())
		return status;
	const TimeId cutoff_day = time_day(time_id);
	const TimeId block_days = kTimeBlockDayLength;
	bool any = false;
	for (std::map<TimeId, ActiveTimeBlock>::const_iterator block = blocks_.begin();
	     block != blocks_.end(); ++block)
	{
		if (time_day(block->first) + block_days > cutoff_day)
			continue;
		for (std::map<SymbolId, ActiveStockBlock>::const_iterator stock =
		     block->second.stocks.begin(); stock != block->second.stocks.end(); ++stock)
		{
			StockTimeBlock completed = {};
			completed.key.symbol_id = stock->first;
			completed.key.time_block_id = block->first;
			completed.positions = stock->second.positions;
			for (size_t i = 0; i < stock->second.present.size(); ++i)
			{
				if (!stock->second.present[i])
					continue;
				const TimeId day = time_day(stock->second.time_ids[i]);
				const TimeId day_offset = day - time_day(block->first);
				if (day_offset < 64)
					completed.day_presence |= static_cast<uint64_t>(1) << day_offset;
			}
			status = callback(completed);
			if (!status.ok())
				return status;
			any = true;
		}
	}
	(void)any;
	return Status::Ok();
}

bool ActiveStore::has_sealable_blocks(TimeId time_id) const
{
	std::lock_guard<std::mutex> lock(mutex_);
	if (!replay_status_.ok())
		return false;
	const TimeId cutoff_day = time_day(time_id);
	const TimeId block_days = kTimeBlockDayLength;
	for (std::map<TimeId, ActiveTimeBlock>::const_iterator block = blocks_.begin();
	     block != blocks_.end(); ++block)
	{
		if (time_day(block->first) + block_days <= cutoff_day && !block->second.stocks.empty())
			return true;
	}
	return false;
}

Status ActiveStore::remove_before(TimeId time_id) {
	// This ownership commit must be synchronized with writes and timer flushes.
	std::lock_guard<std::mutex> lock(mutex_);
	if (!replay_status_.ok()) {
		return replay_status_;
	}
	const TimeId cutoff_day = time_day(time_id);
	const TimeId block_days = kTimeBlockDayLength;
	const std::string temporary_path = path_ + ".tmp";
	std::ofstream output(temporary_path.c_str(), std::ios::binary | std::ios::trunc);
	if (!output)
	{
		PELOG_LOG((PLV_ERROR, "active store: cannot create rewrite temp %s\n", temporary_path.c_str()));
		return Status::Error(ErrorCode::IoError, "cannot rewrite active log");
	}
	for (std::map<TimeId, ActiveTimeBlock>::const_iterator block = blocks_.begin();
		 block != blocks_.end(); ++block) {
		if (time_day(block->first) + block_days <= cutoff_day) {
			continue;
		}
		for (std::map<SymbolId, ActiveStockBlock>::const_iterator stock =
			 block->second.stocks.begin(); stock != block->second.stocks.end(); ++stock) {
			for (size_t offset = 0; offset < stock->second.present.size(); ++offset) {
				if (!stock->second.present[offset]) {
					continue;
				}
				ActiveRecord record = {frequency_, stock->first, stock->second.time_ids[offset],
					stock->second.positions[offset]};
				std::vector<uint8_t> bytes;
				if (!SerializeActiveRecord(record, &bytes)) {
					return Status::Error(ErrorCode::CorruptData, "invalid active bar during rewrite");
				}
				output.write(reinterpret_cast<const char*>(&bytes[0]), bytes.size());
				if (!output)
				{
					PELOG_LOG((PLV_ERROR, "active store: rewrite write failed %s\n", path_.c_str()));
					return Status::Error(ErrorCode::IoError, "cannot rewrite active log");
				}
			}
		}
	}
	output.flush();
	output.close();
	if (!output || std::rename(temporary_path.c_str(), path_.c_str()) != 0)
	{
		std::remove(temporary_path.c_str());
		PELOG_LOG((PLV_ERROR, "active store: cannot publish rewrite %s (errno=%d)\n", path_.c_str(), errno));
		return Status::Error(ErrorCode::IoError, "cannot publish rewritten active log");
	}
	for (std::map<TimeId, ActiveTimeBlock>::iterator block = blocks_.begin();
		 block != blocks_.end();) {
		if (time_day(block->first) + block_days <= cutoff_day) {
			blocks_.erase(block++);
		} else {
			++block;
		}
	}
	return Status::Ok();
}

Status ActiveStore::replay_status() const {
	// This recovery-status read must be synchronized with Active state access.
	std::lock_guard<std::mutex> lock(mutex_);
	return replay_status_;
}

// =============================================================================
// Staging page types and shared cache forward declarations
//
// ParsedStagingRecord and PendingStagingRecord are defined here so the shared
// cache function declarations (below) can reference them. The full cache
// implementation lives in the vault section further down.
// =============================================================================

static const size_t kStagingPageTargetBytes = 64 * 1024;
static const uint64_t kStagingSegmentTargetBytes = 64ULL * 1024 * 1024;
static const uint8_t kStagingVersion = 2;
static const size_t kStagingPageHeaderBytes = 28;

struct PendingStagingRecord {
	StockTimeBlock block;
	std::vector<uint8_t> present;
	std::vector<std::vector<uint8_t> > frame_bytes;
};

struct ParsedStagingRecord {
	StockTimeBlock block;
	std::vector<ActiveBar> bars;
	std::vector<uint8_t> frame_bytes;
};

enum class CacheStoreType : uint8_t {
	Vault = 0,
	Staging = 1
};
static void InsertCompressedCache(CacheStoreType store_type, uint64_t runtime_market_id,
	Frequency frequency, uint32_t segment_id, uint64_t offset, const std::vector<uint8_t>& bytes);
static bool GetCompressedCache(CacheStoreType store_type, uint64_t runtime_market_id,
	Frequency frequency, uint32_t segment_id, uint64_t offset, std::vector<uint8_t>* bytes);
static void InsertStagingDecodedCache(uint64_t runtime_market_id, Frequency frequency,
	uint32_t segment_id, uint64_t page_offset, SymbolId symbol_id, TimeId time_block_id,
	const ParsedStagingRecord &record);
static bool GetStagingDecodedCache(uint64_t runtime_market_id, Frequency frequency,
	uint32_t segment_id, uint64_t page_offset, SymbolId symbol_id, TimeId time_block_id,
	ParsedStagingRecord *record);

// =============================================================================
// Staging Pages and Index
//
// Staging pages are variable-length sequential file records. The 64 KiB target
// controls aggregation only: a page closes after appending the first complete
// block that reaches the target, so no padding or special oversized-page format
// is needed. A separate index maps immutable block keys to page locators.
// =============================================================================

static bool PendingStagingOrder(const PendingStagingRecord& left,
					const PendingStagingRecord& right) {
	return left.block.key.time_block_id != right.block.key.time_block_id ?
		left.block.key.time_block_id < right.block.key.time_block_id :
		left.block.key.symbol_id < right.block.key.symbol_id;
}

bool SameBlockBar(const BlockBar& left, const BlockBar& right) {
	return left.state == right.state && left.open == right.open && left.high == right.high &&
		left.low == right.low && left.close == right.close && left.volume == right.volume;
}

static PrecisionProfile StagingPrecisionProfile() {
	PrecisionProfile profile = {};
	profile.price_relative_epsilon = 1e-4;
	profile.volume_relative_epsilon = 0.01;
	return profile;
}

static std::string StagingSegmentPath(const std::string& path, uint32_t segment_id) {
	char name[64];
	std::snprintf(name, sizeof(name), "staging-pages-%04u.seg", segment_id);
	return path + "/" + name;
}

static bool ReadFile(const std::string& path, std::vector<uint8_t>* bytes) {
	std::ifstream input(path.c_str(), std::ios::binary);
	if (!input) {
		return false;
	}
	bytes->assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
	return input.good() || input.eof();
}

Status StagingTimeIds(const Calendar& calendar,
				     Frequency frequency,
				     TimeId block_id,
				     BlockOff position_count,
				     std::vector<TimeId>* time_ids) {
	if (time_ids == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "staging time-id output is required");
	}
	time_ids->clear();
	time_ids->reserve(position_count);
	const TimeId first_day = time_day(block_id);
	if (frequency == Frequency::Daily) {
		for (BlockOff offset = 0; offset < position_count; ++offset) {
			time_ids->push_back(daily_bar_id(first_day + offset));
		}
		return Status::Ok();
	}
	for (TimeId day_offset = 0; day_offset < kTimeBlockDayLength; ++day_offset)
	{
		const TimeId day_id = daily_bar_id(first_day + day_offset);
		std::string date;
		Status status = calendar.date(day_id, &date);
		if (!status.ok()) {
			return status;
		}
		std::vector<HourSlot> slots;
		status = calendar.slots(date, &slots);
		if (!status.ok()) {
			return status;
		}
		for (size_t slot = 0; slot < slots.size(); ++slot) {
			if (time_ids->size() == position_count) {
				return Status::Error(ErrorCode::CorruptData, "hourly staging block is too short");
			}
			time_ids->push_back(day_id | slots[slot]);
		}
	}
	if (time_ids->size() != position_count) {
		return Status::Error(ErrorCode::CorruptData, "hourly staging block length changed");
	}
	return Status::Ok();
}

// Build a pending staging record from a complete StockTimeBlock.
// The present bitmap is derived from positions[i].state:
// If frame_bytes is provided, it is used as-is, without encoding.
// Otherwise the frame is encoded from positions.
static Status MakePendingStagingRecord(const Calendar& calendar,
					       Frequency frequency,
					       const StockTimeBlock& block,
					       const std::vector<uint8_t>* frame_bytes,
					       PendingStagingRecord* output) {
	if (output == NULL || block.key.symbol_id == kInvalidSymbolId ||
		block.positions.empty() || block.positions.size() > std::numeric_limits<BlockOff>::max())
	{
		return Status::Error(ErrorCode::InvalidArgument, "invalid staging block");
	}
	BlockOff expected_position_count = 0;
	Status status = calendar.block_length(frequency, block.key.time_block_id,
		&expected_position_count);
	if (!status.ok() || block.positions.size() != expected_position_count)
{
		return !status.ok() ? status : Status::Error(ErrorCode::InvalidArgument,
			"staging block does not cover its complete calendar range");
	}
	PendingStagingRecord pending = {};
	pending.block = block;
	pending.present.assign((block.positions.size() + 7) / 8, 0);
	for (size_t offset = 0; offset < block.positions.size(); ++offset)
	{
		if (block.positions[offset].state != BarState::Missing)
		{
			pending.present[offset / 8] |= static_cast<uint8_t>(1U << (offset % 8));
		}
	}
	if (frame_bytes != NULL)
	{
		// When a pre-encoded frame is provided, decode it once to derive the
		// present bitmap (needed for the page directory). The frame bytes
		// themselves are used as-is for the payload, avoiding a re-encode.
		BarBlockFrame frame = {*frame_bytes};
		std::vector<BlockBar> decoded;
		status = DecodeBarBlockFrame(frame, &decoded);
		if (!status.ok() || decoded.size() != block.positions.size())
			return Status::Error(ErrorCode::CorruptData, "invalid source staging bar block frame");
		// Rebuild present from the decoded frame data.
		pending.present.assign((decoded.size() + 7) / 8, 0);
		for (size_t i = 0; i < decoded.size(); ++i)
		{
			if (decoded[i].state != BarState::Missing)
				pending.present[i / 8] |= static_cast<uint8_t>(1U << (i % 8));
		}
		pending.frame_bytes.push_back(*frame_bytes);
	}
	else
	{
		BarBlockFrame frame;
		status = EncodeBarBlockFrame(block.positions, &frame);
		if (!status.ok())
			return status;
		pending.frame_bytes.push_back(frame.bytes);
	}
	*output = pending;
	return Status::Ok();
}

static Status SerializeStagingPage(uint32_t page_id,
					  Frequency frequency,
					  const std::vector<PendingStagingRecord>& records,
					  std::vector<uint8_t>* bytes) {
	if (bytes == NULL || records.empty() || records.size() > std::numeric_limits<uint32_t>::max()) {
		return Status::Error(ErrorCode::InvalidArgument, "invalid staging page");
	}
	std::vector<uint8_t> directory;
	std::vector<uint8_t> payload;
	for (size_t i = 0; i < records.size(); ++i) {
		const PendingStagingRecord& record = records[i];
		if (record.present.size() != (record.block.positions.size() + 7) / 8 ||
			record.frame_bytes.size() > std::numeric_limits<uint16_t>::max()) {
			return Status::Error(ErrorCode::InvalidArgument, "invalid staging page record");
		}
		PutU32(&directory, record.block.key.symbol_id);
		PutU32(&directory, record.block.key.time_block_id);
		PutU16(&directory, static_cast<uint16_t>(record.block.positions.size()));
		PutU64(&directory, record.block.day_presence);
		PutU16(&directory, static_cast<uint16_t>(record.present.size()));
		directory.insert(directory.end(), record.present.begin(), record.present.end());
		PutU16(&directory, static_cast<uint16_t>(record.frame_bytes.size()));
		for (size_t frame = 0; frame < record.frame_bytes.size(); ++frame) {
			if (payload.size() > std::numeric_limits<uint32_t>::max() ||
				record.frame_bytes[frame].size() > std::numeric_limits<uint32_t>::max()) {
				return Status::Error(ErrorCode::InvalidArgument, "staging payload is too large");
			}
			PutU32(&directory, static_cast<uint32_t>(payload.size()));
			PutU32(&directory, static_cast<uint32_t>(record.frame_bytes[frame].size()));
			payload.insert(payload.end(), record.frame_bytes[frame].begin(),
				record.frame_bytes[frame].end());
		}
	}
	if (directory.size() > std::numeric_limits<uint32_t>::max() ||
		payload.size() > std::numeric_limits<uint32_t>::max()) {
		return Status::Error(ErrorCode::InvalidArgument, "staging page is too large");
	}
	bytes->clear();
	bytes->reserve(kStagingPageHeaderBytes + directory.size() + payload.size());
	PutU8(bytes, 'Z');
	PutU8(bytes, 'S');
	PutU8(bytes, 'P');
	PutU8(bytes, '5');
	PutU8(bytes, kStagingVersion);
	PutU8(bytes, static_cast<uint8_t>(frequency));
	PutU16(bytes, 0);
	PutU64(bytes, page_id);
	PutU32(bytes, static_cast<uint32_t>(records.size()));
	PutU32(bytes, static_cast<uint32_t>(directory.size()));
	PutU32(bytes, static_cast<uint32_t>(payload.size()));
	bytes->insert(bytes->end(), directory.begin(), directory.end());
	bytes->insert(bytes->end(), payload.begin(), payload.end());
	return Status::Ok();
}

// Parse a staging page: decode records matching symbol_filter (empty = all).
Status StagingStore::ParseStagingPage(const std::vector<uint8_t> &bytes,
	const std::set<SymbolId> &symbol_filter, bool use_decoded_cache,
	uint32_t segment_id, uint64_t page_offset,
	std::vector<ParsedStagingRecord> *records, uint32_t *page_id) const
{
	if (records == NULL || page_id == NULL || bytes.size() < kStagingPageHeaderBytes)
		return Status::Error(ErrorCode::CorruptData, "truncated staging page");
	size_t cursor = 0;
	uint8_t magic[4] = {};
	uint8_t version = 0;
	uint8_t stored_frequency = 0;
	uint16_t reserved = 0;
	uint64_t stored_page_id = 0;
	uint32_t count = 0;
	uint32_t directory_size = 0;
	uint32_t payload_size = 0;
	if (!GetU8(bytes, &cursor, &magic[0]) || !GetU8(bytes, &cursor, &magic[1]) ||
		!GetU8(bytes, &cursor, &magic[2]) || !GetU8(bytes, &cursor, &magic[3]) ||
		magic[0] != 'Z' || magic[1] != 'S' || magic[2] != 'P' || magic[3] != '5' ||
		!GetU8(bytes, &cursor, &version) || !GetU8(bytes, &cursor, &stored_frequency) ||
		!GetU16(bytes, &cursor, &reserved) || !GetU64(bytes, &cursor, &stored_page_id) ||
		!GetU32(bytes, &cursor, &count) ||
		!GetU32(bytes, &cursor, &directory_size) || !GetU32(bytes, &cursor, &payload_size) ||
		version != kStagingVersion || stored_frequency != static_cast<uint8_t>(frequency_) ||
		reserved != 0 || stored_page_id == 0 ||
		stored_page_id > std::numeric_limits<uint32_t>::max() || count == 0 ||
		kStagingPageHeaderBytes + static_cast<size_t>(directory_size) + payload_size != bytes.size())
	{
		return Status::Error(ErrorCode::CorruptData, "invalid staging page header");
	}
	*page_id = static_cast<uint32_t>(stored_page_id);
	const size_t directory_end = cursor + directory_size;
	const size_t payload_start = directory_end;
	records->clear();
	records->reserve(symbol_filter.empty() ? count : symbol_filter.size());
	for (uint32_t record_index = 0; record_index < count; ++record_index)
	{
		uint32_t symbol_id = 0;
		uint32_t block_id = 0;
		uint16_t position_count = 0;
		uint64_t day_presence = 0;
		uint16_t present_size = 0;
		if (!GetU32(bytes, &cursor, &symbol_id) || !GetU32(bytes, &cursor, &block_id) ||
			!GetU16(bytes, &cursor, &position_count) || !GetU64(bytes, &cursor, &day_presence) ||
			!GetU16(bytes, &cursor, &present_size) || symbol_id == kInvalidSymbolId ||
			position_count == 0 || present_size != (position_count + 7) / 8 ||
			cursor + present_size > directory_end)
		{
			return Status::Error(ErrorCode::CorruptData, "invalid staging record directory");
		}
		std::vector<uint8_t> present(bytes.begin() + cursor, bytes.begin() + cursor + present_size);
		cursor += present_size;
		uint16_t frame_count = 0;
		if (!GetU16(bytes, &cursor, &frame_count) || frame_count == 0)
			return Status::Error(ErrorCode::CorruptData, "staging record has no frames");
		if (frame_count != 1)
			return Status::Error(ErrorCode::CorruptData, "staging record must contain one bar block frame");
		uint32_t frame_offset = 0;
		uint32_t frame_length = 0;
		if (!GetU32(bytes, &cursor, &frame_offset) || !GetU32(bytes, &cursor, &frame_length) ||
			frame_offset > payload_size || frame_length > payload_size - frame_offset)
		{
			return Status::Error(ErrorCode::CorruptData, "invalid staging frame locator");
		}
		// Skip symbols not in filter (fast path for range queries).
		if (!symbol_filter.empty() && symbol_filter.find(symbol_id) == symbol_filter.end())
			continue;
		ParsedStagingRecord rec;
		bool cached = false;
		if (use_decoded_cache &&
			GetStagingDecodedCache(runtime_market_id_, frequency_, segment_id, page_offset, symbol_id, block_id, &rec))
		{
			cached = true;
		}
		if (!cached)
		{
			BarBlockFrame frame;
			frame.bytes.assign(bytes.begin() + payload_start + frame_offset,
				bytes.begin() + payload_start + frame_offset + frame_length);
			std::vector<BlockBar> positions;
			Status status = DecodeBarBlockFrame(frame, &positions);
			if (!status.ok())
				return status;
			if (positions.size() != position_count)
				return Status::Error(ErrorCode::CorruptData, "staging bar block position count mismatch");
			std::vector<TimeId> time_ids;
			status = StagingTimeIds(calendar_, frequency_, block_id, position_count, &time_ids);
			if (!status.ok())
				return status;
			rec.block.key.symbol_id = symbol_id;
			rec.block.key.time_block_id = block_id;
			rec.block.day_presence = day_presence;
			rec.block.positions = positions;
			rec.frame_bytes = frame.bytes;
			for (size_t i = 0; i < positions.size(); ++i)
			{
				if ((present[i / 8] & static_cast<uint8_t>(1U << (i % 8))) != 0)
				{
					ActiveBar bar = {symbol_id, time_ids[i], positions[i]};
					rec.bars.push_back(bar);
				}
			}
			if (use_decoded_cache)
			{
				InsertStagingDecodedCache(runtime_market_id_, frequency_, segment_id,
					page_offset, symbol_id, block_id, rec);
			}
		}
		records->push_back(rec);
	}
	if (cursor != directory_end)
		return Status::Error(ErrorCode::CorruptData, "trailing staging directory bytes");
	return Status::Ok();
}

StagingStore::StagingStore(Frequency frequency,
				   const Calendar& calendar,
				   const std::string& frequency_path,
				   uint64_t runtime_market_id)
	: frequency_(frequency),
	  calendar_(calendar),
	  path_(frequency_path),
	  runtime_market_id_(runtime_market_id),
	  status_(Status::Ok()),
	  next_page_id_(1),
	  current_segment_id_(1),
	  accept_stream_(NULL)
{
	status_ = load();
}

Status StagingStore::load_page_bytes(uint32_t segment_id, uint64_t page_offset, uint32_t page_length,
							  std::vector<uint8_t>* page_bytes) const
{
	if (GetCompressedCache(CacheStoreType::Staging, runtime_market_id_, frequency_,
			segment_id, page_offset, page_bytes))
	{
		return Status::Ok();
	}
	std::ifstream input(StagingSegmentPath(path_, segment_id).c_str(), std::ios::binary);
	if (!input)
	{
		return Status::Error(ErrorCode::IoError, "cannot read staging segment");
	}
	input.seekg(static_cast<std::streamoff>(page_offset));
	page_bytes->assign(page_length, 0);
	input.read(reinterpret_cast<char*>(&(*page_bytes)[0]), page_length);
	if (input.gcount() != static_cast<std::streamsize>(page_length))
	{
		return Status::Error(ErrorCode::CorruptData, "truncated staging page");
	}
	InsertCompressedCache(CacheStoreType::Staging, runtime_market_id_, frequency_,
		segment_id, page_offset, *page_bytes);
	return Status::Ok();
}

// Load page through caches; decode only symbols in filter (hot query path).
Status StagingStore::load_page(uint32_t segment_id, uint64_t page_offset, uint32_t page_length,
	const std::set<SymbolId> &symbol_filter, std::vector<ParsedStagingRecord> *records) const
{
	std::vector<uint8_t> page_bytes;
	Status status = load_page_bytes(segment_id, page_offset, page_length, &page_bytes);
	if (!status.ok())
		return status;
	uint32_t page_id = 0;
	return ParseStagingPage(page_bytes, symbol_filter, !symbol_filter.empty(),
		segment_id, page_offset, records, &page_id);
}

Status StagingStore::load() {
	index_.clear();
	next_page_id_ = 1;
	current_segment_id_ = 1;

	// Load index first; if valid we skip full segment scan and verify lazily.
	bool persisted_index_valid = false;
	std::vector<uint8_t> index_bytes;
	if (ReadFile(path_ + "/staging-index", &index_bytes)) {
		size_t cursor = 0;
		uint8_t magic[4] = {};
		uint8_t version = 0;
		uint8_t stored_frequency = 0;
		uint16_t reserved = 0;
		uint32_t count = 0;
		if (GetU8(index_bytes, &cursor, &magic[0]) && GetU8(index_bytes, &cursor, &magic[1]) &&
			GetU8(index_bytes, &cursor, &magic[2]) && GetU8(index_bytes, &cursor, &magic[3]) &&
			magic[0] == 'Z' && magic[1] == 'S' && magic[2] == 'I' && magic[3] == '5' &&
			GetU8(index_bytes, &cursor, &version) && GetU8(index_bytes, &cursor, &stored_frequency) &&
			GetU16(index_bytes, &cursor, &reserved) && GetU32(index_bytes, &cursor, &count) &&
			version == kStagingVersion && stored_frequency == static_cast<uint8_t>(frequency_) &&
			reserved == 0 && index_bytes.size() == 12 + static_cast<size_t>(count) * 28) {
			persisted_index_valid = true;
			uint32_t max_segment = 0;
			index_.reserve(count);
			for (uint32_t i = 0; i < count; ++i) {
				uint32_t block_id = 0;
				uint32_t symbol_id = 0;
				Locator locator = {};
				if (!GetU32(index_bytes, &cursor, &block_id) ||
					!GetU32(index_bytes, &cursor, &symbol_id) ||
					!GetU32(index_bytes, &cursor, &locator.segment_id) ||
					!GetU64(index_bytes, &cursor, &locator.page_offset) ||
					!GetU32(index_bytes, &cursor, &locator.page_length) ||
					!GetU32(index_bytes, &cursor, &locator.record_index) ||
					symbol_id == kInvalidSymbolId)
				{
					PELOG_LOG((PLV_ERROR, "Staging index read failed: %s\n", path_.c_str()));
					persisted_index_valid = false;
					break;
				}
				// Index file must be sorted by (block_id, symbol_id). Verify
				// ordering as we read — duplicates fail the same check.
				if (!index_.empty() &&
					(index_.back().time_block_id > block_id ||
					(index_.back().time_block_id == block_id &&
					index_.back().symbol_id >= symbol_id)))
				{
					PELOG_LOG((PLV_ERROR, "Staging index not sorted: %s\n", path_.c_str()));
					persisted_index_valid = false;
					break;
				}
				index_.emplace_back(IndexEntry{block_id, symbol_id, locator});
				max_segment = std::max(max_segment, locator.segment_id);
				// We don't know page_id from index alone; set a safe lower bound.
			}
			if (persisted_index_valid)
			{
				current_segment_id_ = max_segment == 0 ? 1 : max_segment;
				// next_page_id_ is only used by accept() to assign new ids; we
				// recover it on the first full rebuild path below.
				next_page_id_ = 1;
				// Build the secondary symbol index from the primary index.
				// build `symbol_blocks_ index` based on `index_`
				std::map<SymbolId, std::vector<TimeId>> temp_symbol_blocks;
				for (size_t i = 0; i < index_.size(); ++i)
				{
					temp_symbol_blocks[index_[i].symbol_id].push_back(
						index_[i].time_block_id);
				}
				symbol_blocks_.reserve(temp_symbol_blocks.size());
				for (auto it = temp_symbol_blocks.cbegin(); it != temp_symbol_blocks.cend(); ++it)
				{
					SymbolBlockEntry entry = {};
					entry.symbol_id = it->first;
					entry.block_ids = it->second;
					symbol_blocks_.emplace_back(entry);
				}
				return Status::Ok();
			}	// if (persisted_index_valid)
			index_.clear();	// if !persisted_index_valid
		}
	}
	// Fallback: rebuild index by scanning segment files.
	for (uint32_t segment_id = 1;; ++segment_id) {
		const std::string segment_path = StagingSegmentPath(path_, segment_id);
		struct stat information;
		if (stat(segment_path.c_str(), &information) != 0) {
			if (errno == ENOENT) {
				break;
			}
			return Status::Error(ErrorCode::IoError, "cannot inspect staging segment");
		}
		std::vector<uint8_t> segment;
		if (!ReadFile(segment_path, &segment)) {
			return Status::Error(ErrorCode::IoError, "cannot read staging segment");
		}
		size_t offset = 0;
		while (offset < segment.size()) {
			if (segment.size() - offset < kStagingPageHeaderBytes) {
				if (truncate(segment_path.c_str(), static_cast<off_t>(offset)) != 0) {
					return Status::Error(ErrorCode::IoError, "cannot repair staging segment tail");
				}
				break;
			}
			size_t header_cursor = offset + 20;
			uint32_t directory_size = 0;
			uint32_t payload_size = 0;
			if (!GetU32(segment, &header_cursor, &directory_size) ||
				!GetU32(segment, &header_cursor, &payload_size) ||
				directory_size > segment.size() || payload_size > segment.size() - directory_size ||
				kStagingPageHeaderBytes + static_cast<size_t>(directory_size) + payload_size >
					segment.size() - offset) {
				if (truncate(segment_path.c_str(), static_cast<off_t>(offset)) != 0) {
					return Status::Error(ErrorCode::IoError, "cannot repair staging segment tail");
				}
				break;
			}
			const size_t page_length = kStagingPageHeaderBytes + directory_size + payload_size;
			std::vector<uint8_t> page(segment.begin() + offset, segment.begin() + offset + page_length);
			std::vector<ParsedStagingRecord> parsed;
			uint32_t page_id = 0;
			Status status = ParseStagingPage(page, {}, false, segment_id,
				static_cast<uint64_t>(offset), &parsed, &page_id);
			if (!status.ok()) {
				return status;
			}
			for (size_t record = 0; record < parsed.size(); ++record) {
				Locator locator = {segment_id, static_cast<uint64_t>(offset),
					static_cast<uint32_t>(page_length), static_cast<uint32_t>(record)};
				IndexEntry entry = {parsed[record].block.key.time_block_id,
					parsed[record].block.key.symbol_id, locator};
				index_.emplace_back(entry);
			}
			next_page_id_ = std::max(next_page_id_, page_id + 1);
			offset += page_length;
		}
		current_segment_id_ = segment_id;
	}
	// Sort rebuilt index and check for duplicates.
	std::sort(index_.begin(), index_.end());
	for (size_t i = 1; i < index_.size(); ++i)
	{
		if (index_[i - 1].time_block_id == index_[i].time_block_id &&
			index_[i - 1].symbol_id == index_[i].symbol_id)
		{
			PELOG_LOG((PLV_ERROR, "Duplicate staged block %s\n", path_.c_str()));
			return Status::Error(ErrorCode::CorruptData, "duplicate staged block");
		}
	}
	// Build secondary symbol index (same approach as the fast path).
	std::map<SymbolId, std::vector<TimeId>> temp_symbol_blocks;
	for (size_t i = 0; i < index_.size(); ++i)
	{
		temp_symbol_blocks[index_[i].symbol_id].push_back(index_[i].time_block_id);
	}
	symbol_blocks_.reserve(temp_symbol_blocks.size());
	for (std::map<SymbolId, std::vector<TimeId>>::const_iterator it =
		 temp_symbol_blocks.begin(); it != temp_symbol_blocks.end(); ++it)
	{
		SymbolBlockEntry entry = {};
		entry.symbol_id = it->first;
		entry.block_ids = it->second;
		symbol_blocks_.emplace_back(entry);
	}
	return write_index();
}

Status StagingStore::write_index() const {
	const std::string temporary_path = path_ + "/staging-index.tmp";
	const std::string index_path = path_ + "/staging-index";
	FILE *fp = fopen(temporary_path.c_str(), "wb");
	if (fp == NULL)
	{
		PELOG_LOG((PLV_ERROR, "Cannot open %s to write\n", temporary_path.c_str()));
		return Status::Error(ErrorCode::IoError, "cannot write staging index");
	}

	std::vector<uint8_t> bytes;
	bytes.reserve(32);

	// Write header
	PutU8(&bytes, 'Z');
	PutU8(&bytes, 'S');
	PutU8(&bytes, 'I');
	PutU8(&bytes, '5');
	PutU8(&bytes, kStagingVersion);
	PutU8(&bytes, static_cast<uint8_t>(frequency_));
	PutU16(&bytes, 0);
	PutU32(&bytes, static_cast<uint32_t>(index_.size()));
	if (fwrite(bytes.data(), 1, bytes.size(), fp) != bytes.size())
	{
		PELOG_LOG((PLV_ERROR, "Write header failed %s\n", temporary_path.c_str()));
		fclose(fp);
		std::remove(temporary_path.c_str());
		return Status::Error(ErrorCode::IoError, "cannot write staging index header");
	}

	for (const auto &entry: index_)
	{
		bytes.clear();
		PutU32(&bytes, entry.time_block_id);
		PutU32(&bytes, entry.symbol_id);
		PutU32(&bytes, entry.locator.segment_id);
		PutU64(&bytes, entry.locator.page_offset);
		PutU32(&bytes, entry.locator.page_length);
		PutU32(&bytes, entry.locator.record_index);
		if (fwrite(bytes.data(), 1, bytes.size(), fp) != bytes.size())
		{
			PELOG_LOG((PLV_ERROR, "Write item failed %s\n", temporary_path.c_str()));
			fclose(fp);
			std::remove(temporary_path.c_str());
			return Status::Error(ErrorCode::IoError, "cannot write staging index entry");
		}
	}

	fclose(fp);
	if (std::rename(temporary_path.c_str(), index_path.c_str()) != 0)
	{
		PELOG_LOG((PLV_ERROR, "Publish staging index failed %s\n", index_path.c_str()));
		std::remove(temporary_path.c_str());
		return Status::Error(ErrorCode::IoError, "cannot publish staging index");
	}
	return Status::Ok();
}

Status StagingStore::accept(const std::vector<StockTimeBlock>& blocks,
				    const std::vector<std::vector<uint8_t> >* frame_bytes) {
	if (!status_.ok()) {
		return status_;
	}
	if (frame_bytes != NULL && frame_bytes->size() != blocks.size()) {
		return Status::Error(ErrorCode::InvalidArgument, "staging frame bytes do not match blocks");
	}
	std::set<std::pair<TimeId, SymbolId> > batch_keys;
	std::vector<PendingStagingRecord> pending;
	for (size_t i = 0; i < blocks.size(); ++i) {
		const std::pair<TimeId, SymbolId> key(blocks[i].key.time_block_id,
			blocks[i].key.symbol_id);
		if (!batch_keys.insert(key).second) {
			return Status::Error(ErrorCode::Conflict, "duplicate block in staging batch");
		}
		if (find_entry(blocks[i].key.time_block_id, blocks[i].key.symbol_id) != NULL)
			continue;
		PendingStagingRecord record;
		const std::vector<uint8_t>* source_frame = frame_bytes == NULL || (*frame_bytes)[i].empty() ?
			NULL : &(*frame_bytes)[i];
		Status status = MakePendingStagingRecord(calendar_, frequency_, blocks[i], source_frame, &record);
		if (!status.ok()) {
			return status;
		}
		pending.push_back(record);
	}
	if (pending.empty()) {
		return Status::Ok();
	}
	std::sort(pending.begin(), pending.end(), PendingStagingOrder);
	std::vector<std::vector<PendingStagingRecord> > pages;
	std::vector<PendingStagingRecord> page_records;
	for (size_t i = 0; i < pending.size(); ++i) {
		page_records.push_back(pending[i]);
		std::vector<uint8_t> page_bytes;
		Status status = SerializeStagingPage(next_page_id_, frequency_, page_records, &page_bytes);
		if (!status.ok()) {
			return status;
		}
		if (page_bytes.size() >= kStagingPageTargetBytes) {
			pages.push_back(page_records);
			page_records.clear();
		}
	}
	if (!page_records.empty()) {
		pages.push_back(page_records);
	}
	for (size_t page = 0; page < pages.size(); ++page) {
		const std::string segment_path = StagingSegmentPath(path_, current_segment_id_);
		struct stat information;
		uint64_t offset = 0;
		if (stat(segment_path.c_str(), &information) == 0) {
			offset = static_cast<uint64_t>(information.st_size);
			if (offset >= kStagingSegmentTargetBytes) {
				++current_segment_id_;
				offset = 0;
			}
		} else if (errno != ENOENT) {
			return Status::Error(ErrorCode::IoError, "cannot inspect staging segment");
		}
		const std::string output_path = StagingSegmentPath(path_, current_segment_id_);
		std::vector<uint8_t> page_bytes;
		Status status = SerializeStagingPage(next_page_id_, frequency_, pages[page], &page_bytes);
		if (!status.ok()) {
			return status;
		}
		std::ofstream output(output_path.c_str(), std::ios::binary | std::ios::app);
		if (!output) {
			return Status::Error(ErrorCode::IoError, "cannot append staging page");
		}
		output.write(reinterpret_cast<const char*>(&page_bytes[0]), page_bytes.size());
		output.flush();
		if (!output) {
			return Status::Error(ErrorCode::IoError, "cannot write staging page");
		}
		std::vector<ParsedStagingRecord> parsed;
		uint32_t parsed_page_id = 0;
		status = ParseStagingPage(page_bytes, {}, false, current_segment_id_, offset, &parsed, &parsed_page_id);
		if (!status.ok() || parsed.size() != pages[page].size()) {
			return !status.ok() ? status : Status::Error(ErrorCode::CorruptData,
				"staging page record count changed");
		}
		for (size_t record = 0; record < pages[page].size(); ++record) {
			IndexEntry entry = {};
			entry.time_block_id = pages[page][record].block.key.time_block_id;
			entry.symbol_id = pages[page][record].block.key.symbol_id;
			entry.locator.segment_id = current_segment_id_;
			entry.locator.page_offset = offset;
			entry.locator.page_length = static_cast<uint32_t>(page_bytes.size());
			entry.locator.record_index = static_cast<uint32_t>(record);
			index_.push_back(entry);
		}
		++next_page_id_;
	}
	// Rebuild index and secondary index after bulk insert
	std::sort(index_.begin(), index_.end());
	// Rebuild symbol_blocks_ - the secondary index.
	symbol_blocks_.clear();
	std::map<SymbolId, std::vector<TimeId>> temp_symbol_blocks;
	for (size_t i = 0; i < index_.size(); ++i)
		temp_symbol_blocks[index_[i].symbol_id].push_back(index_[i].time_block_id);
	symbol_blocks_.reserve(temp_symbol_blocks.size());
	for (std::map<SymbolId, std::vector<TimeId>>::const_iterator it =
		 temp_symbol_blocks.begin(); it != temp_symbol_blocks.end(); ++it)
	{
		SymbolBlockEntry sb_entry = {};
		sb_entry.symbol_id = it->first;
		sb_entry.block_ids = std::move(it->second);
		symbol_blocks_.emplace_back(std::move(sb_entry));
	}
	return write_index();
}

// Streaming accept state. Holds the current in-progress page of pending
// records and the locators of already-flushed pages. Index updates are
// deferred to accept_commit() so a mid-stream failure leaves the in-memory
// index untouched.
struct StagingStore::AcceptStream
{
	std::vector<PendingStagingRecord> page_records;
	std::set<std::pair<TimeId, SymbolId>> seen_keys;
	bool has_data;
	// Locators for pages already written to disk.
	// Sorted by (time_block_id, symbol_id) — flushed pages are already
	// in PendingStagingOrder so entries append in sorted order.
	std::vector<IndexEntry> pending_locators;
};

Status StagingStore::accept_begin()
{
	if (!status_.ok())
		return status_;
	if (accept_stream_ != NULL)
		return Status::Error(ErrorCode::InvalidArgument, "staging accept already in progress");
	accept_stream_ = new AcceptStream();
	accept_stream_->has_data = false;
	return Status::Ok();
}

Status StagingStore::accept_add_block(const StockTimeBlock &block)
{
	if (!status_.ok())
		return status_;
	if (accept_stream_ == NULL)
		return Status::Error(ErrorCode::InvalidArgument, "staging accept not in progress");

	const std::pair<TimeId, SymbolId> key(block.key.time_block_id, block.key.symbol_id);
	if (!accept_stream_->seen_keys.insert(key).second)
		return Status::Error(ErrorCode::Conflict, "duplicate block in staging batch");
	if (find_entry(block.key.time_block_id, block.key.symbol_id) != NULL)
		return Status::Ok();

	PendingStagingRecord record;
	Status status = MakePendingStagingRecord(calendar_, frequency_, block, NULL, &record);
	if (!status.ok())
		return status;
	accept_stream_->page_records.push_back(record);
	accept_stream_->has_data = true;

	// Flush when the in-progress page reaches the target size.
	std::vector<uint8_t> page_bytes;
	status = SerializeStagingPage(next_page_id_, frequency_,
		accept_stream_->page_records, &page_bytes);
	if (!status.ok())
		return status;
	if (page_bytes.size() >= kStagingPageTargetBytes)
	{
		status = flush_pending_page();
		if (!status.ok())
			return status;
		accept_stream_->page_records.clear();
	}
	return Status::Ok();
}

Status StagingStore::accept_commit()
{
	if (!status_.ok())
		return status_;
	if (accept_stream_ == NULL)
		return Status::Error(ErrorCode::InvalidArgument, "staging accept not in progress");

	Status status = Status::Ok();
	if (!accept_stream_->page_records.empty())
	{
		status = flush_pending_page();
		if (!status.ok())
		{
			// Pages already flushed to disk are orphaned (not in the
			// persistent index). This is a space leak, not a correctness
			// issue — but we abort here because the caller should know.
			PELOG_LOG((PLV_ERROR, "staging accept_commit: flush failed: %s\n",
				status.message().c_str()));
			delete accept_stream_;
			accept_stream_ = NULL;
			std::abort();
		}
	}
	bool had_data = accept_stream_->has_data;
	if (had_data)
	{
		// Append pending entries and re-sort the primary index.
		index_.insert(index_.end(),
			accept_stream_->pending_locators.begin(),
			accept_stream_->pending_locators.end());
		std::sort(index_.begin(), index_.end());
		// Rebuild secondary index from the sorted primary index.
		symbol_blocks_.clear();
		std::map<SymbolId, std::vector<TimeId>> temp_symbol_blocks;
		for (size_t i = 0; i < index_.size(); ++i)
		{
			temp_symbol_blocks[index_[i].symbol_id].push_back(
				index_[i].time_block_id);
		}
		symbol_blocks_.reserve(temp_symbol_blocks.size());
		for (std::map<SymbolId, std::vector<TimeId>>::const_iterator it =
			 temp_symbol_blocks.begin(); it != temp_symbol_blocks.end(); ++it)
		{
			SymbolBlockEntry sb_entry = {};
			sb_entry.symbol_id = it->first;
			sb_entry.block_ids = std::move(it->second);
			symbol_blocks_.emplace_back(std::move(sb_entry));
		}
	}
	delete accept_stream_;
	accept_stream_ = NULL;
	if (had_data)
		return write_index();
	return Status::Ok();
}

// Flush the current in-progress page from accept_stream_ to disk and
// register its locators in the in-memory index. The page records are
// sorted before serialization to match the on-disk (time_block_id,
// symbol_id) ordering that ParseStagingPage expects.
Status StagingStore::flush_pending_page()
{
	if (accept_stream_ == NULL || accept_stream_->page_records.empty())
		return Status::Ok();

	std::vector<PendingStagingRecord> &page_records = accept_stream_->page_records;
	// Ensure records are in (time_block_id, symbol_id) order so the page
	// directory matches the on-disk layout used by ParseStagingPage.
	std::sort(page_records.begin(), page_records.end(), PendingStagingOrder);

	std::vector<uint8_t> page_bytes;
	Status status = SerializeStagingPage(next_page_id_, frequency_, page_records, &page_bytes);
	if (!status.ok())
		return status;

	const std::string segment_path = StagingSegmentPath(path_, current_segment_id_);
	struct stat information;
	uint64_t offset = 0;
	if (stat(segment_path.c_str(), &information) == 0)
	{
		offset = static_cast<uint64_t>(information.st_size);
		if (offset >= kStagingSegmentTargetBytes)
		{
			++current_segment_id_;
			offset = 0;
		}
	}
	else if (errno != ENOENT)
		return Status::Error(ErrorCode::IoError, "cannot inspect staging segment");
	const std::string output_path = StagingSegmentPath(path_, current_segment_id_);
	FILE *fp = std::fopen(output_path.c_str(), "ab");
	if (fp == NULL)
		return Status::Error(ErrorCode::IoError, "cannot append staging page");
	size_t written = std::fwrite(page_bytes.data(), 1, page_bytes.size(), fp);
	std::fclose(fp);
	if (written != page_bytes.size())
		return Status::Error(ErrorCode::IoError, "cannot write staging page");

	// Verify by parsing back the page we just wrote.
	std::vector<ParsedStagingRecord> parsed;
	uint32_t parsed_page_id = 0;
	status = ParseStagingPage(page_bytes, {}, false, current_segment_id_, offset, &parsed, &parsed_page_id);
	if (!status.ok() || parsed.size() != page_records.size())
	{
		return !status.ok() ? status : Status::Error(ErrorCode::CorruptData,
			"staging page record count changed");
	}
	for (size_t record = 0; record < page_records.size(); ++record)
	{
		IndexEntry entry = {};
		entry.time_block_id = page_records[record].block.key.time_block_id;
		entry.symbol_id = page_records[record].block.key.symbol_id;
		entry.locator.segment_id = current_segment_id_;
		entry.locator.page_offset = offset;
		entry.locator.page_length = static_cast<uint32_t>(page_bytes.size());
		entry.locator.record_index = static_cast<uint32_t>(record);
		accept_stream_->pending_locators.push_back(entry);
	}
	++next_page_id_;
	return Status::Ok();
}

const StagingStore::IndexEntry *StagingStore::find_entry(
	TimeId time_block_id, SymbolId symbol_id) const
{
	IndexEntry key = {};
	key.time_block_id = time_block_id;
	key.symbol_id = symbol_id;
	auto it = std::lower_bound(index_.begin(), index_.end(), key);
	if (it != index_.end() &&
		it->time_block_id == time_block_id &&
		it->symbol_id == symbol_id)
	{
		return &(*it);
	}
	return NULL;
}

// Check whether the *block* that would contain the data exists
bool StagingStore::contains(SymbolId symbol_id, TimeId time_id) const {
	if (!status_.ok()) {
		return false;
	}
	// Compute which 64-day block the time_id falls into, then look up
	// the (block_id, symbol_id) key directly in O(log n).
	const TimeId block_days = kTimeBlockDayLength;
	const TimeId block_day = time_day(time_id) - (time_day(time_id) % block_days);
	const TimeId block_id = daily_bar_id(block_day);
	return find_entry(block_id, symbol_id) != NULL;
}

Status StagingStore::get(SymbolId symbol_id, TimeId time_id, BlockBar* out) const {
	if (out == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "staging read output is required");
	}
	if (!status_.ok()) {
		return status_;
	}
	// Compute the 64-day block containing time_id and locate the record by
	// (block_id, symbol_id) in O(log n).
	const TimeId block_days = kTimeBlockDayLength;
	const TimeId block_day = time_day(time_id) - (time_day(time_id) % block_days);
	const TimeId block_id = daily_bar_id(block_day);
	const IndexEntry *entry = find_entry(block_id, symbol_id);
	if (entry == NULL)
		return Status::Error(ErrorCode::NotFound, "staged bar was not found");
	std::set<SymbolId> filter;
	filter.insert(symbol_id);
	std::vector<ParsedStagingRecord> records;
	Status status = load_page(entry->locator.segment_id, entry->locator.page_offset,
		entry->locator.page_length, filter, &records);
	if (!status.ok())
		return status;
	for (size_t r = 0; r < records.size(); ++r)
	{
		if (records[r].block.key.symbol_id != symbol_id)
			continue;
		for (size_t i = 0; i < records[r].bars.size(); ++i)
		{
			if (records[r].bars[i].time_id == time_id)
			{
				*out = records[r].bars[i].bar;
				return Status::Ok();
			}
		}
	}
	return Status::Error(ErrorCode::NotFound, "staged bar was not found");
}

Status StagingStore::range(const std::vector<SymbolId>& symbol_ids,
				   TimeId begin,
				   TimeId end,
				   std::vector<ActiveBar>* out) const {
	if (out == NULL || begin > end) {
		return Status::Error(ErrorCode::InvalidArgument, "invalid staging range");
	}
	if (!status_.ok()) {
		return status_;
	}
	std::set<SymbolId> requested(symbol_ids.begin(), symbol_ids.end());
	out->clear();
	// For each requested symbol, use the secondary symbol index to binary-search
	// the first block that could overlap [begin, end], then walk forward until
	// the block start passes end. This avoids scanning unrelated symbols.
	const TimeId block_days = kTimeBlockDayLength;
	const TimeId begin_block_day = time_day(begin) - (time_day(begin) % block_days);
	const TimeId begin_block_id = daily_bar_id(begin_block_day);
	const TimeId end_day = time_day(end);
	std::set<std::pair<uint32_t, uint64_t>> visited_pages;
	for (auto s = requested.cbegin(); s != requested.cend(); ++s)
	{
		// Binary search for symbol in symbol_blocks_.
		SymbolBlockEntry sym_key = {};
		sym_key.symbol_id = *s;
		auto sym_it = std::lower_bound(symbol_blocks_.begin(), symbol_blocks_.end(), sym_key);
		if (sym_it == symbol_blocks_.end() || sym_it->symbol_id != *s)
		{
			PELOG_LOG((PLV_ERROR, "Invalid symbol id %u", (unsigned int)*s));
			continue;
		}
		const std::vector<TimeId> &blocks = sym_it->block_ids;
		// Binary search for the first block >= begin_block_id.
		auto blk_it = std::lower_bound(blocks.begin(), blocks.end(), begin_block_id);
		for (auto bi = blk_it; bi != blocks.end(); ++bi)
		{
			if (time_day(*bi) > end_day)
				break;
			const IndexEntry *entry = find_entry(*bi, *s);
			if (entry == NULL)
				continue;
			const std::pair<uint32_t, uint64_t> page_key(
				entry->locator.segment_id, entry->locator.page_offset);
			if (!visited_pages.insert(page_key).second) {
				continue;
			}
			std::vector<ParsedStagingRecord> records;
			Status status = load_page(entry->locator.segment_id,
				entry->locator.page_offset, entry->locator.page_length, requested, &records);
			if (!status.ok()) {
				return status;
			}
			for (size_t r = 0; r < records.size(); ++r) {
				for (size_t i = 0; i < records[r].bars.size(); ++i) {
					const ActiveBar& bar = records[r].bars[i];
					if (requested.count(bar.symbol_id) &&
						bar.time_id >= begin && bar.time_id <= end) {
						out->push_back(bar);
					}
				}
			}
		}
	}
	std::sort(out->begin(), out->end(), ActiveBarOrder);
	return Status::Ok();
}

Status StagingStore::latest_time(SymbolId symbol_id, TimeId *out, TimeId limit) const
{
	// Use the symbol secondary index to find the latest block in O(log n),
	// then load that single page and scan for the maximum time_id.
	// If limit > 0 and the last block's time_block_id <= limit, skip page load.
	if (!status_.ok())
	{
		return status_;
	}
	if (symbol_id == kInvalidSymbolId || out == NULL)
	{
		return Status::Error(ErrorCode::InvalidArgument, "invalid latest_time arguments");
	}
	// Binary search for symbol in symbol_blocks_.
	SymbolBlockEntry sym_key = {};
	sym_key.symbol_id = symbol_id;
	auto sym_it = std::lower_bound(symbol_blocks_.begin(), symbol_blocks_.end(), sym_key);
	if (sym_it == symbol_blocks_.end() || sym_it->symbol_id != symbol_id ||
		sym_it->block_ids.empty())
	{
		return Status::Error(ErrorCode::NotFound, "no staging history for symbol");
	}
	const std::vector<TimeId>& blocks = sym_it->block_ids;
	const TimeId block_span = kTimeBlockDayLength * kTimeIdDayStep;
	// Fast path: if the newest block's full range ends <= limit, skip page load.
	// Max possible time in a block = block_start + block_span - 1.
	if (limit > 0 && blocks.back() + block_span - 1 <= limit)
		return Status::Error(ErrorCode::NotFound, "no staging history for symbol");
	// Walk blocks from newest to oldest until we find one with bar data.
	// The newest block normally has data, so only one page load is needed.
	for (auto bi = blocks.rbegin(); bi != blocks.rend(); ++bi)
	{
		if (limit > 0 && *bi + block_span - 1 <= limit)
			break;
		const IndexEntry *entry = find_entry(*bi, symbol_id);
		if (entry == NULL)
			continue;
		std::set<SymbolId> filter;
		filter.insert(symbol_id);
		std::vector<ParsedStagingRecord> records;
		Status status = load_page(entry->locator.segment_id, entry->locator.page_offset,
			entry->locator.page_length, filter, &records);
		if (!status.ok())
		{
			return status;
		}
		TimeId max_time = 0;
		bool found = false;
		for (size_t r = 0; r < records.size(); ++r)
		{
			for (size_t i = 0; i < records[r].bars.size(); ++i)
			{
				if (records[r].bars[i].symbol_id == symbol_id &&
					records[r].bars[i].time_id > max_time)
				{
					max_time = records[r].bars[i].time_id;
					found = true;
				}
			}
		}
		if (found && max_time > limit)
		{
			*out = max_time;
			return Status::Ok();
		}
	}
	return Status::Error(ErrorCode::NotFound, "no staging history for symbol");
}

Status StagingStore::snapshot(std::vector<StockTimeBlock>* blocks,
								 std::vector<ActiveBar>* bars,
								 std::vector<std::vector<uint8_t> >* frame_bytes) const {
	if (blocks == NULL || bars == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "staging snapshot outputs are required");
	}
	if (!status_.ok()) {
		return status_;
	}
	blocks->clear();
	bars->clear();
	if (frame_bytes != NULL) {
		frame_bytes->clear();
	}
	// Walk index in order; load each page once and extract records in index order.
	std::set<std::pair<uint32_t, uint64_t> > visited_pages;
	std::map<std::pair<TimeId, SymbolId>, ParsedStagingRecord> by_key;
	for (size_t i = 0; i < index_.size(); ++i)
	{
		const Locator &loc = index_[i].locator;
		const std::pair<uint32_t, uint64_t> page_key(loc.segment_id, loc.page_offset);
		if (visited_pages.insert(page_key).second) {
			std::vector<ParsedStagingRecord> records;
			std::set<SymbolId> empty_filter;
			Status status = load_page(loc.segment_id, loc.page_offset,
				loc.page_length, empty_filter, &records);
			if (!status.ok()) {
				return status;
			}
			for (size_t r = 0; r < records.size(); ++r) {
				const std::pair<TimeId, SymbolId> key(
					records[r].block.key.time_block_id, records[r].block.key.symbol_id);
				by_key.insert(std::make_pair(key, records[r]));
			}
		}
	}
	// Emit in index order so snapshot matches index ordering.
	for (size_t i = 0; i < index_.size(); ++i)
	{
		const std::pair<TimeId, SymbolId> key(index_[i].time_block_id, index_[i].symbol_id);
		std::map<std::pair<TimeId, SymbolId>, ParsedStagingRecord>::iterator found =
			by_key.find(key);
		if (found == by_key.end()) {
			return Status::Error(ErrorCode::CorruptData, "staging snapshot missing record");
		}
		blocks->push_back(found->second.block);
		if (frame_bytes != NULL) {
			frame_bytes->push_back(found->second.frame_bytes);
		}
		bars->insert(bars->end(), found->second.bars.begin(), found->second.bars.end());
	}
	std::sort(bars->begin(), bars->end(), ActiveBarOrder);
	return Status::Ok();
}

struct RawStagingRecord
{
	BlockKey key;
	uint64_t day_presence;
	BlockOff position_count;
	std::vector<uint8_t> frame_bytes;
};

static Status ParseStagingPageRaw(const std::vector<uint8_t> &bytes,
							  Frequency frequency,
							  std::vector<RawStagingRecord> *records,
							  uint32_t *page_id)
{
	if (records == NULL || page_id == NULL || bytes.size() < kStagingPageHeaderBytes)
		return Status::Error(ErrorCode::CorruptData, "truncated staging page");
	size_t cursor = 0;
	uint8_t magic[4] = {};
	uint8_t version = 0;
	uint8_t stored_frequency = 0;
	uint16_t reserved = 0;
	uint64_t stored_page_id = 0;
	uint32_t count = 0;
	uint32_t directory_size = 0;
	uint32_t payload_size = 0;
	if (!GetU8(bytes, &cursor, &magic[0]) || !GetU8(bytes, &cursor, &magic[1]) ||
		!GetU8(bytes, &cursor, &magic[2]) || !GetU8(bytes, &cursor, &magic[3]) ||
		magic[0] != 'Z' || magic[1] != 'S' || magic[2] != 'P' || magic[3] != '5' ||
		!GetU8(bytes, &cursor, &version) || !GetU8(bytes, &cursor, &stored_frequency) ||
		!GetU16(bytes, &cursor, &reserved) || !GetU64(bytes, &cursor, &stored_page_id) ||
		!GetU32(bytes, &cursor, &count) ||
		!GetU32(bytes, &cursor, &directory_size) || !GetU32(bytes, &cursor, &payload_size) ||
		version != kStagingVersion || stored_frequency != static_cast<uint8_t>(frequency) ||
		reserved != 0 || stored_page_id == 0 ||
		stored_page_id > std::numeric_limits<uint32_t>::max() || count == 0 ||
		kStagingPageHeaderBytes + static_cast<size_t>(directory_size) + payload_size != bytes.size())
	{
		return Status::Error(ErrorCode::CorruptData, "invalid staging page header");
	}
	*page_id = static_cast<uint32_t>(stored_page_id);
	const size_t directory_end = cursor + directory_size;
	const size_t payload_start = directory_end;
	records->clear();
	records->reserve(count);
	for (uint32_t record_index = 0; record_index < count; ++record_index)
	{
		uint32_t symbol_id = 0;
		uint32_t block_id = 0;
		uint16_t position_count = 0;
		uint64_t record_day_presence = 0;
		uint16_t present_size = 0;
		uint16_t frame_count = 0;
		if (!GetU32(bytes, &cursor, &symbol_id) || !GetU32(bytes, &cursor, &block_id) ||
			!GetU16(bytes, &cursor, &position_count) ||
			!GetU64(bytes, &cursor, &record_day_presence) ||
			!GetU16(bytes, &cursor, &present_size) || symbol_id == kInvalidSymbolId ||
			position_count == 0 || present_size != (position_count + 7) / 8 ||
			cursor + present_size > directory_end)
		{
			return Status::Error(ErrorCode::CorruptData, "invalid staging record directory");
		}
		cursor += present_size;
		if (!GetU16(bytes, &cursor, &frame_count) || frame_count == 0)
			return Status::Error(ErrorCode::CorruptData, "staging record has no frames");
		if (frame_count != 1)
			return Status::Error(ErrorCode::CorruptData,
				"staging record must contain one bar block frame");
		uint32_t frame_offset = 0;
		uint32_t frame_length = 0;
		if (!GetU32(bytes, &cursor, &frame_offset) || !GetU32(bytes, &cursor, &frame_length) ||
			frame_offset > payload_size || frame_length > payload_size - frame_offset)
			return Status::Error(ErrorCode::CorruptData, "invalid staging frame locator");
		RawStagingRecord record = {};
		record.key.symbol_id = symbol_id;
		record.key.time_block_id = block_id;
		record.day_presence = record_day_presence;
		record.position_count = position_count;
		record.frame_bytes.assign(bytes.begin() + payload_start + frame_offset,
			bytes.begin() + payload_start + frame_offset + frame_length);
		records->push_back(record);
	}
	if (cursor != directory_end)
		return Status::Error(ErrorCode::CorruptData, "trailing staging directory bytes");
	return Status::Ok();
}

Status StagingStore::snapshot(std::vector<BlockKey> *keys,
						 std::vector<uint64_t> *day_presence,
						 std::vector<BlockOff> *position_counts,
						 std::vector<std::vector<uint8_t> > *frame_bytes) const
{
	if (keys == NULL || day_presence == NULL || position_counts == NULL || frame_bytes == NULL)
		return Status::Error(ErrorCode::InvalidArgument, "staging raw snapshot outputs are required");
	if (!status_.ok())
		return status_;
	keys->clear();
	day_presence->clear();
	position_counts->clear();
	frame_bytes->clear();
	// Walk the index, loading each page once. Records are keyed so we can emit
	// them in index order below.
	std::set<std::pair<uint32_t, uint64_t> > visited_pages;
	std::map<std::pair<TimeId, SymbolId>, RawStagingRecord> by_key;
	for (size_t i = 0; i < index_.size(); ++i)
	{
		const Locator &loc = index_[i].locator;
		const std::pair<uint32_t, uint64_t> page_key(loc.segment_id, loc.page_offset);
		if (visited_pages.insert(page_key).second)
		{
			std::vector<uint8_t> page_bytes;
			Status status = load_page_bytes(loc.segment_id, loc.page_offset,
				loc.page_length, &page_bytes);
			if (!status.ok())
				return status;
			std::vector<RawStagingRecord> records;
			uint32_t page_id = 0;
			status = ParseStagingPageRaw(page_bytes, frequency_, &records, &page_id);
			if (!status.ok())
				return status;
			for (size_t r = 0; r < records.size(); ++r)
			{
				const std::pair<TimeId, SymbolId> key(
					records[r].key.time_block_id, records[r].key.symbol_id);
				by_key.insert(std::make_pair(key, records[r]));
			}
		}
	}
	// Emit in index order.
	for (size_t i = 0; i < index_.size(); ++i)
	{
		const std::pair<TimeId, SymbolId> key(
			index_[i].time_block_id, index_[i].symbol_id);
		std::map<std::pair<TimeId, SymbolId>, RawStagingRecord>::iterator found =
			by_key.find(key);
		if (found == by_key.end())
			return Status::Error(ErrorCode::CorruptData, "staging raw snapshot missing record");
		keys->push_back(found->second.key);
		day_presence->push_back(found->second.day_presence);
		position_counts->push_back(found->second.position_count);
		frame_bytes->push_back(found->second.frame_bytes);
	}
	return Status::Ok();
}

// =============================================================================
// Vault Blobs, Index, and Shared Read Caches
//
// Vault stores one or more chronologically ordered blobs for each symbol. A
// blob has a compact block directory, a sparse frame locator array, and raw
// ZMF3 frame bytes. The frame codec remains independently owned by codec.cpp;
// ZVB6 only supplies durable framing and selective disk locations.
// =============================================================================

static const uint8_t kVaultVersion = 3;
static const size_t kVaultBlobMaxBytes = 256 * 1024;
static const uint64_t kVaultSegmentTargetBytes = 256ULL * 1024 * 1024;
// Unified page cache shared by Vault and Staging stores. Both stores use the
// same two-level cache design: compressed raw bytes (blob/page) and decoded
// in-memory records. A single LRU counter and shared capacity budget keep the
// replacement policy consistent across layers. Sizes are configurable via
// the public SetCacheSizes() API (declared in zstfs/market.h).
static const size_t kDefaultCompressedCacheBytes = 128 * 1024 * 1024;
static const size_t kDefaultDecodedCacheBytes = 32 * 1024 * 1024;

// ---- Cache key types ------------------------------------------------------
//
// Each cache has its own key struct + hash.  Values are plain types:
//   compressed  -> std::vector<uint8_t>    (raw blob / page bytes)
//   vault dec.  -> VaultDecodedValue       (bars + tick for cross-cache LRU)
//   staging dec.-> StagingDecodedValue     (record + tick)
// Ticks exist only so the two decoded caches (which share one byte budget)
// can compare their LRU heads to pick the globally oldest victim.

struct CompressedCacheKey
{
	CacheStoreType store_type;
	uint64_t runtime_market_id;
	Frequency frequency;
	uint32_t segment_id;
	uint64_t offset;

	bool operator==(const CompressedCacheKey &o) const
	{
		return store_type == o.store_type && runtime_market_id == o.runtime_market_id &&
			frequency == o.frequency && segment_id == o.segment_id && offset == o.offset;
	}
};

struct CompressedCacheKeyHash
{
	size_t operator()(const CompressedCacheKey &k) const
	{
		size_t h = static_cast<size_t>(k.runtime_market_id);
		h ^= static_cast<size_t>(k.frequency) * 0x9e3779b97f4a7c15ULL + 0x9e3779b9;
		h ^= static_cast<size_t>(k.segment_id) * 0xbf58476d1ce4e5b9ULL;
		h ^= k.offset * 0x94d049bb133111ebULL;
		h ^= static_cast<size_t>(k.store_type) * 0x517cc1b727220a94ULL;
		return h;
	}
};

struct VaultDecodedCacheKey
{
	uint64_t runtime_market_id;
	Frequency frequency;
	uint32_t segment_id;
	uint64_t blob_offset;
	TimeId time_block_id;

	bool operator==(const VaultDecodedCacheKey &o) const
	{
		return runtime_market_id == o.runtime_market_id && frequency == o.frequency &&
			segment_id == o.segment_id && blob_offset == o.blob_offset &&
			time_block_id == o.time_block_id;
	}
};

struct VaultDecodedCacheKeyHash
{
	size_t operator()(const VaultDecodedCacheKey &k) const
	{
		size_t h = k.runtime_market_id;
		h ^= static_cast<size_t>(k.frequency) * 0x9e3779b97f4a7c15ULL + 0x9e3779b9;
		h ^= static_cast<size_t>(k.segment_id) * 0xbf58476d1ce4e5b9ULL;
		h ^= k.blob_offset * 0x94d049bb133111ebULL;
		h ^= static_cast<size_t>(k.time_block_id) * 0x517cc1b727220a94ULL;
		return h;
	}
};

struct VaultDecodedValue
{
	std::vector<ActiveBar> bars;
	uint64_t tick;
};

struct StagingDecodedCacheKey
{
	uint64_t runtime_market_id;
	Frequency frequency;
	uint32_t segment_id;
	uint64_t page_offset;
	SymbolId symbol_id;
	TimeId time_block_id;

	bool operator==(const StagingDecodedCacheKey &o) const
	{
		return runtime_market_id == o.runtime_market_id && frequency == o.frequency &&
			segment_id == o.segment_id && page_offset == o.page_offset &&
			symbol_id == o.symbol_id && time_block_id == o.time_block_id;
	}
};

struct StagingDecodedCacheKeyHash
{
	size_t operator()(const StagingDecodedCacheKey &k) const
	{
		size_t h = k.runtime_market_id;
		h ^= static_cast<size_t>(k.frequency) * 0x9e3779b97f4a7c15ULL + 0x9e3779b9;
		h ^= static_cast<size_t>(k.segment_id) * 0xbf58476d1ce4e5b9ULL;
		h ^= k.page_offset * 0x94d049bb133111ebULL;
		h ^= static_cast<size_t>(k.symbol_id) * 0x517cc1b727220a94ULL;
		h ^= static_cast<size_t>(k.time_block_id) * 0x2241557733623761ULL;
		return h;
	}
};

struct StagingDecodedValue
{
	ParsedStagingRecord record;
	uint64_t tick;
};

// ---- Per-cache globals ----------------------------------------------------

static std::mutex g_cache_mutex;
static size_t g_decoded_cache_limit = kDefaultDecodedCacheBytes;
static uint64_t g_decoded_tick = 0;

static LruCache<CompressedCacheKey, std::vector<uint8_t>, CompressedCacheKeyHash>
	g_compressed_cache(kDefaultCompressedCacheBytes);

// The two decoded caches share one byte budget.  Each LruCache is capacity-
// unaware (set to SIZE_MAX); we do cross-cache eviction manually in
// EvictOldestDecodedLocked() by comparing front() ticks.
static LruCache<VaultDecodedCacheKey, VaultDecodedValue, VaultDecodedCacheKeyHash>
	g_vault_decoded_cache(SIZE_MAX);
static LruCache<StagingDecodedCacheKey, StagingDecodedValue, StagingDecodedCacheKeyHash>
	g_staging_decoded_cache(SIZE_MAX);

// ---- Helpers --------------------------------------------------------------

struct VaultPendingBlock {
	StockTimeBlock block;
	std::vector<uint8_t> present;
	std::vector<uint8_t> frame_bytes;
};

struct VaultBlockDirectory {
	TimeId time_block_id;
	uint64_t day_presence;
	BlockOff position_count;
	uint32_t present_offset;
	uint16_t present_length;
};

struct VaultFrameDirectory {
	FieldId field;
	TimeId time_block_id;
	BlockOff first_offset;
	BlockOff sample_count;
	uint32_t frame_offset;
	uint32_t frame_length;
};

static std::string VaultSegmentPath(const std::string& path, uint32_t segment_id) {
	char name[64];
	std::snprintf(name, sizeof(name), "vault-%04u.seg", segment_id);
	return path + "/" + name;
}

static bool VaultBlockContainsTime(TimeId first_block_id,
						   TimeId last_block_id,
						   TimeId time_id) {
	const TimeId day = time_day(time_id);
	// Locator endpoints name block starts. The final block therefore covers its
	// full 64-day calendar address range rather than only its first day.
	return day >= time_day(first_block_id) &&
		day < time_day(last_block_id) + kTimeBlockDayLength;
}

static size_t VaultBarsBytes(const std::vector<ActiveBar>& bars) {
	return bars.size() * sizeof(ActiveBar);
}

static size_t StagingRecordDecodedBytes(const ParsedStagingRecord &rec)
{
	return rec.bars.size() * sizeof(ActiveBar) +
		rec.block.positions.size() * sizeof(BlockBar) +
		rec.frame_bytes.size();
}

// ---- Compressed cache (vault blobs + staging pages) -----------------------

static void InsertCompressedCache(CacheStoreType store_type,
						  uint64_t runtime_market_id,
						  Frequency frequency,
						  uint32_t segment_id,
						  uint64_t offset,
						  const std::vector<uint8_t>& bytes)
{
	CompressedCacheKey key = {};
	key.store_type = store_type;
	key.runtime_market_id = runtime_market_id;
	key.frequency = frequency;
	key.segment_id = segment_id;
	key.offset = offset;
	std::lock_guard<std::mutex> lock(g_cache_mutex);
	g_compressed_cache.put(key, bytes, bytes.size());
}

static bool GetCompressedCache(CacheStoreType store_type,
						uint64_t runtime_market_id,
						Frequency frequency,
						uint32_t segment_id,
						uint64_t offset,
						std::vector<uint8_t>* bytes)
{
	CompressedCacheKey key = {};
	key.store_type = store_type;
	key.runtime_market_id = runtime_market_id;
	key.frequency = frequency;
	key.segment_id = segment_id;
	key.offset = offset;
	std::lock_guard<std::mutex> lock(g_cache_mutex);
	std::vector<uint8_t> *v = g_compressed_cache.get(key);
	if (v == NULL)
		return false;
	*bytes = *v;
	return true;
}

// ---- Shared decoded-cache eviction ----------------------------------------
//
// Evict the globally least-recently-used entry across both decoded caches.
// O(1): compare the two front entries by tick and drop the older one.
static void EvictOldestDecodedLocked()
{
	bool vault_empty = g_vault_decoded_cache.empty();
	bool staging_empty = g_staging_decoded_cache.empty();
	if (vault_empty && staging_empty)
		return;
	bool evict_vault;
	if (vault_empty)
		evict_vault = false;
	else if (staging_empty)
		evict_vault = true;
	else
		evict_vault = g_vault_decoded_cache.front_value().tick <
			g_staging_decoded_cache.front_value().tick;
	if (evict_vault)
		g_vault_decoded_cache.evict_front();
	else
		g_staging_decoded_cache.evict_front();
}

static size_t DecodedCacheUsedBytes()
{
	return g_vault_decoded_cache.current_bytes() + g_staging_decoded_cache.current_bytes();
}

// ---- Vault decoded cache --------------------------------------------------

static void InsertVaultDecodedCache(uint64_t runtime_market_id,
						  Frequency frequency,
						  uint32_t segment_id,
						  uint64_t blob_offset,
						  TimeId time_block_id,
						  const std::vector<ActiveBar>& bars)
{
	const size_t bytes = VaultBarsBytes(bars);
	VaultDecodedCacheKey key = {};
	key.runtime_market_id = runtime_market_id;
	key.frequency = frequency;
	key.segment_id = segment_id;
	key.blob_offset = blob_offset;
	key.time_block_id = time_block_id;
	std::lock_guard<std::mutex> lock(g_cache_mutex);
	// Refresh existing entry.
	VaultDecodedValue *existing = g_vault_decoded_cache.get(key);
	if (existing != NULL)
	{
		existing->tick = ++g_decoded_tick;
		return;
	}
	// Cross-cache eviction until we fit.
	while (DecodedCacheUsedBytes() + bytes > g_decoded_cache_limit &&
		(!g_vault_decoded_cache.empty() || !g_staging_decoded_cache.empty()))
	{
		EvictOldestDecodedLocked();
	}
	if (DecodedCacheUsedBytes() + bytes > g_decoded_cache_limit)
		return;
	VaultDecodedValue val = {};
	val.bars = bars;
	val.tick = ++g_decoded_tick;
	g_vault_decoded_cache.put(key, val, bytes);
}

static bool GetVaultDecodedCache(uint64_t runtime_market_id,
						 Frequency frequency,
						 uint32_t segment_id,
						 uint64_t blob_offset,
						 TimeId time_block_id,
						 std::vector<ActiveBar>* bars)
{
	VaultDecodedCacheKey key = {};
	key.runtime_market_id = runtime_market_id;
	key.frequency = frequency;
	key.segment_id = segment_id;
	key.blob_offset = blob_offset;
	key.time_block_id = time_block_id;
	std::lock_guard<std::mutex> lock(g_cache_mutex);
	VaultDecodedValue *v = g_vault_decoded_cache.get(key);
	if (v == NULL)
		return false;
	v->tick = ++g_decoded_tick;
	*bars = v->bars;
	return true;
}

// ---- Staging decoded cache ------------------------------------------------

static void InsertStagingDecodedCache(uint64_t runtime_market_id,
		Frequency frequency, uint32_t segment_id, uint64_t page_offset, SymbolId symbol_id,
		TimeId time_block_id, const ParsedStagingRecord &record)
{
	const size_t bytes = StagingRecordDecodedBytes(record);
	StagingDecodedCacheKey key = {};
	key.runtime_market_id = runtime_market_id;
	key.frequency = frequency;
	key.segment_id = segment_id;
	key.page_offset = page_offset;
	key.symbol_id = symbol_id;
	key.time_block_id = time_block_id;
	std::lock_guard<std::mutex> lock(g_cache_mutex);
	StagingDecodedValue *existing = g_staging_decoded_cache.get(key);
	if (existing != NULL)
	{
		existing->tick = ++g_decoded_tick;
		return;
	}
	while (DecodedCacheUsedBytes() + bytes > g_decoded_cache_limit &&
		(!g_vault_decoded_cache.empty() || !g_staging_decoded_cache.empty()))
	{
		EvictOldestDecodedLocked();
	}
	if (DecodedCacheUsedBytes() + bytes > g_decoded_cache_limit)
		return;
	StagingDecodedValue val = {};
	val.record = record;
	val.tick = ++g_decoded_tick;
	g_staging_decoded_cache.put(key, val, bytes);
}

static bool GetStagingDecodedCache(uint64_t runtime_market_id, Frequency frequency,
		uint32_t segment_id, uint64_t page_offset, SymbolId symbol_id,
		TimeId time_block_id, ParsedStagingRecord *record)
{
	StagingDecodedCacheKey key = {};
	key.runtime_market_id = runtime_market_id;
	key.frequency = frequency;
	key.segment_id = segment_id;
	key.page_offset = page_offset;
	key.symbol_id = symbol_id;
	key.time_block_id = time_block_id;
	std::lock_guard<std::mutex> lock(g_cache_mutex);
	StagingDecodedValue *v = g_staging_decoded_cache.get(key);
	if (v == NULL)
		return false;
	v->tick = ++g_decoded_tick;
	*record = v->record;
	return true;
}

// ---- Public cache size API ------------------------------------------------

void SetCacheSizes(size_t compressed_cache_bytes, size_t decoded_cache_bytes)
{
	std::lock_guard<std::mutex> lock(g_cache_mutex);
	g_compressed_cache.set_capacity(compressed_cache_bytes);
	g_decoded_cache_limit = decoded_cache_bytes;
	// Shrink decoded caches to the new shared budget if needed.
	while (DecodedCacheUsedBytes() > decoded_cache_bytes &&
		(!g_vault_decoded_cache.empty() || !g_staging_decoded_cache.empty()))
	{
		EvictOldestDecodedLocked();
	}
}

size_t CompressedCacheBytes()
{
	return g_compressed_cache.capacity();
}

size_t DecodedCacheBytes()
{
	return g_decoded_cache_limit;
}

// ---- Cache memory stats
// Estimate the actual memory footprint of all cache tiers.

static size_t CompressedValueBytes(const std::vector<uint8_t> &v)
{
	return v.capacity() * sizeof(uint8_t);
}
static size_t VaultDecodedValueBytes(const VaultDecodedValue &v)
{
	return v.bars.capacity() * sizeof(ActiveBar);
}
static size_t StagingDecodedValueBytes(const StagingDecodedValue &v)
{
	return v.record.bars.capacity() * sizeof(ActiveBar) +
		v.record.block.positions.capacity() * sizeof(BlockBar) +
		v.record.frame_bytes.capacity();
}
std::string CacheStatsJson()
{
	std::lock_guard<std::mutex> lock(g_cache_mutex);

	size_t compressed_bytes = g_compressed_cache.total_bytes_estimate(CompressedValueBytes);
	size_t vault_bytes = g_vault_decoded_cache.total_bytes_estimate(VaultDecodedValueBytes);
	size_t staging_bytes = g_staging_decoded_cache.total_bytes_estimate(StagingDecodedValueBytes);
	size_t total = compressed_bytes + vault_bytes + staging_bytes;

	size_t compressed_size = g_compressed_cache.size();
	size_t compressed_slots = g_compressed_cache.slot_count();
	size_t compressed_cap = g_compressed_cache.capacity();
	size_t compressed_used = g_compressed_cache.current_bytes();

	size_t vault_size = g_vault_decoded_cache.size();
	size_t vault_slots = g_vault_decoded_cache.slot_count();
	size_t vault_used = g_vault_decoded_cache.current_bytes();

	size_t staging_size = g_staging_decoded_cache.size();
	size_t staging_slots = g_staging_decoded_cache.slot_count();
	size_t staging_used = g_staging_decoded_cache.current_bytes();

	size_t decoded_cap = g_decoded_cache_limit;
	size_t decoded_used = vault_used + staging_used;

	char buf[1024];
	std::snprintf(buf, sizeof(buf),
		"{\"total_bytes\":%zu,"
		"\"compressed\":{\"entries\":%zu,\"slots\":%zu,\"capacity_bytes\":%zu,\"used_bytes\":%zu,\"total_bytes\":%zu},"
		"\"vault_decoded\":{\"entries\":%zu,\"slots\":%zu,\"used_bytes\":%zu,\"total_bytes\":%zu},"
		"\"staging_decoded\":{\"entries\":%zu,\"slots\":%zu,\"used_bytes\":%zu,\"total_bytes\":%zu},"
		"\"decoded_total\":{\"capacity_bytes\":%zu,\"used_bytes\":%zu}}",
		total,
		compressed_size, compressed_slots, compressed_cap, compressed_used, compressed_bytes,
		vault_size, vault_slots, vault_used, vault_bytes,
		staging_size, staging_slots, staging_used, staging_bytes,
		decoded_cap, decoded_used);
	return std::string(buf);
}

// Build a pending vault block from StockTimeBlock.
// Similar to MakePendingStagingRecord
static Status MakeVaultPendingBlock(const Calendar& calendar,
							Frequency frequency,
							const StockTimeBlock& block,
							const std::vector<uint8_t>* frame_bytes,
							VaultPendingBlock *output)
{
	if (output == NULL || block.key.symbol_id == kInvalidSymbolId || block.positions.empty())
		return Status::Error(ErrorCode::InvalidArgument, "invalid vault block");
	BlockOff expected_length = 0;
	Status status = calendar.block_length(frequency, block.key.time_block_id, &expected_length);
	if (!status.ok() || block.positions.size() != expected_length)
		return Status::Error(ErrorCode::InvalidArgument, "vault block length does not match calendar");
	output->block = block;
	if (frame_bytes != NULL)
	{
		// When a pre-encoded frame is provided, decode it once to derive the
		// present bitmap. The frame bytes are used as-is for the payload.
		BarBlockFrame frame = {*frame_bytes};
		std::vector<BlockBar> decoded;
		status = DecodeBarBlockFrame(frame, &decoded);
		if (!status.ok() || decoded.size() != block.positions.size())
			return Status::Error(ErrorCode::CorruptData, "invalid source bar block frame");
		output->present.assign((decoded.size() + 7) / 8, 0);
		for (size_t i = 0; i < decoded.size(); ++i)
		{
			if (decoded[i].state != BarState::Missing)
				output->present[i / 8] |= static_cast<uint8_t>(1U << (i % 8));
		}
		output->frame_bytes = *frame_bytes;
		return Status::Ok();
	}
	// No pre-encoded frame: build present from block positions and encode.
	output->present.assign((block.positions.size() + 7) / 8, 0);
	for (size_t offset = 0; offset < block.positions.size(); ++offset)
	{
		if (block.positions[offset].state != BarState::Missing)
			output->present[offset / 8] |= static_cast<uint8_t>(1U << (offset % 8));
	}
	BarBlockFrame frame;
	status = EncodeBarBlockFrame(block.positions, &frame);
	if (status.ok())
		output->frame_bytes.swap(frame.bytes);
	return status;
}

static Status BuildVaultBlob(Frequency frequency,
						 const std::vector<VaultPendingBlock>& blocks,
						 std::vector<uint8_t>* bytes) {
	if (blocks.empty() || bytes == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "vault blob requires blocks");
	}
	const SymbolId symbol_id = blocks[0].block.key.symbol_id;
	std::vector<VaultBlockDirectory> block_directory;
	std::vector<VaultFrameDirectory> frame_directory;
	std::vector<std::vector<uint8_t> > frame_bytes;
	for (size_t i = 0; i < blocks.size(); ++i) {
		if (blocks[i].block.key.symbol_id != symbol_id) {
			return Status::Error(ErrorCode::InvalidArgument, "vault blob mixes symbols");
		}
		VaultBlockDirectory block_entry = {};
		block_entry.time_block_id = blocks[i].block.key.time_block_id;
		block_entry.day_presence = blocks[i].block.day_presence;
		block_entry.position_count = static_cast<BlockOff>(blocks[i].block.positions.size());
		block_entry.present_length = static_cast<uint16_t>(blocks[i].present.size());
		block_directory.push_back(block_entry);
		if (blocks[i].frame_bytes.empty() ||
			blocks[i].frame_bytes.size() > std::numeric_limits<uint32_t>::max()) {
			return Status::Error(ErrorCode::InvalidArgument, "invalid vault bar block frame");
		}
		VaultFrameDirectory frame_entry = {};
		frame_entry.field = FieldId::State;
		frame_entry.time_block_id = blocks[i].block.key.time_block_id;
		frame_entry.first_offset = 0;
		frame_entry.sample_count = block_entry.position_count;
		frame_entry.frame_length = static_cast<uint32_t>(blocks[i].frame_bytes.size());
		frame_directory.push_back(frame_entry);
		frame_bytes.push_back(blocks[i].frame_bytes);
	}
	const size_t header_bytes = 32 + block_directory.size() * 20 + frame_directory.size() * 17;
	if (header_bytes > std::numeric_limits<uint32_t>::max()) {
		return Status::Error(ErrorCode::InvalidArgument, "vault header is too large");
	}
	size_t payload_offset = header_bytes;
	for (size_t i = 0; i < block_directory.size(); ++i) {
		block_directory[i].present_offset = static_cast<uint32_t>(payload_offset);
		payload_offset += blocks[i].present.size();
	}
	for (size_t i = 0; i < frame_directory.size(); ++i) {
		frame_directory[i].frame_offset = static_cast<uint32_t>(payload_offset);
		payload_offset += frame_bytes[i].size();
	}
	if (payload_offset > kVaultBlobMaxBytes || payload_offset > std::numeric_limits<uint32_t>::max()) {
		return Status::Error(ErrorCode::InvalidArgument, "vault blob exceeds 16 MiB");
	}
	bytes->clear();
	bytes->reserve(payload_offset);
	PutU8(bytes, 'Z'); PutU8(bytes, 'V'); PutU8(bytes, 'B'); PutU8(bytes, '6');
	PutU8(bytes, kVaultVersion); PutU8(bytes, static_cast<uint8_t>(frequency)); PutU16(bytes, 0);
	PutU32(bytes, symbol_id);
	PutU32(bytes, block_directory.front().time_block_id);
	PutU32(bytes, block_directory.back().time_block_id);
	PutU32(bytes, static_cast<uint32_t>(block_directory.size()));
	PutU32(bytes, static_cast<uint32_t>(frame_directory.size()));
	PutU32(bytes, static_cast<uint32_t>(header_bytes));
	for (size_t i = 0; i < block_directory.size(); ++i) {
		PutU32(bytes, block_directory[i].time_block_id);
		PutU64(bytes, block_directory[i].day_presence);
		PutU16(bytes, block_directory[i].position_count);
		PutU16(bytes, block_directory[i].present_length);
		PutU32(bytes, block_directory[i].present_offset);
	}
	for (size_t i = 0; i < frame_directory.size(); ++i) {
		PutU8(bytes, static_cast<uint8_t>(frame_directory[i].field));
		PutU32(bytes, frame_directory[i].time_block_id);
		PutU16(bytes, frame_directory[i].first_offset);
		PutU16(bytes, frame_directory[i].sample_count);
		PutU32(bytes, frame_directory[i].frame_offset);
		PutU32(bytes, frame_directory[i].frame_length);
	}
	for (size_t i = 0; i < blocks.size(); ++i) {
		bytes->insert(bytes->end(), blocks[i].present.begin(), blocks[i].present.end());
	}
	for (size_t i = 0; i < frame_bytes.size(); ++i) {
		bytes->insert(bytes->end(), frame_bytes[i].begin(), frame_bytes[i].end());
	}
	return bytes->size() == payload_offset ? Status::Ok() :
		Status::Error(ErrorCode::CorruptData, "vault blob layout mismatch");
}

VaultStore::VaultStore(Frequency frequency,
					   const Calendar& calendar,
					   const std::string& frequency_path,
					   uint64_t runtime_market_id)
	: frequency_(frequency),
	  calendar_(calendar),
	  path_(frequency_path),
	  runtime_market_id_(runtime_market_id),
	  status_(Status::Ok()),
	  current_segment_id_(1) {
	status_ = load();
}

void VaultStore::rebuild_block_offsets()
{
	block_offsets_.resize(index_.size() + 1);
	uint32_t total = 0;
	for (size_t i = 0; i < index_.size(); ++i)
	{
		block_offsets_[i] = total;
		total += index_[i].block_count;
	}
	block_offsets_[index_.size()] = total;
}

Status VaultStore::load() {
	index_.clear();
	block_meta_.clear();
	block_offsets_.clear();
	current_segment_id_ = 1;
	const std::string index_path = path_ + "/vault-index";
	if (access(index_path.c_str(), F_OK) != 0)
	{
		rebuild_block_offsets();
		return Status::Ok();
	}
	std::vector<uint8_t> bytes;
	if (!ReadFile(index_path, &bytes)) {
		return Status::Error(ErrorCode::IoError, "cannot read vault index");
	}
	size_t offset = 0;
	uint8_t magic[4] = {};
	uint8_t version = 0;
	uint8_t stored_frequency = 0;
	uint16_t reserved = 0;
	uint32_t blob_count = 0;
	uint32_t total_block_count = 0;
	if (!GetU8(bytes, &offset, &magic[0]) || !GetU8(bytes, &offset, &magic[1]) ||
		!GetU8(bytes, &offset, &magic[2]) || !GetU8(bytes, &offset, &magic[3]) ||
		!GetU8(bytes, &offset, &version) || !GetU8(bytes, &offset, &stored_frequency) ||
		!GetU16(bytes, &offset, &reserved) || !GetU32(bytes, &offset, &blob_count) ||
		!GetU32(bytes, &offset, &total_block_count) ||
		magic[0] != 'Z' || magic[1] != 'V' || magic[2] != 'I' || magic[3] != '6' ||
		version != kVaultVersion || stored_frequency != static_cast<uint8_t>(frequency_))
	{
		return Status::Error(ErrorCode::CorruptData, "invalid vault index");
	}
	index_.reserve(blob_count);
	for (uint32_t i = 0; i < blob_count; ++i)
	{
		Locator locator = {};
		uint16_t locator_reserved = 0;
		if (!GetU32(bytes, &offset, &locator.symbol_id) || !GetU32(bytes, &offset, &locator.first_time_block_id) ||
			!GetU32(bytes, &offset, &locator.last_time_block_id) || !GetU32(bytes, &offset, &locator.segment_id) ||
			!GetU64(bytes, &offset, &locator.blob_offset) || !GetU32(bytes, &offset, &locator.blob_length) ||
			!GetU16(bytes, &offset, &locator.block_count) || !GetU16(bytes, &offset, &locator_reserved) ||
			locator.symbol_id == kInvalidSymbolId || locator.blob_length == 0 ||
			locator.blob_length > kVaultBlobMaxBytes)
		{
			return Status::Error(ErrorCode::CorruptData, "invalid vault locator");
		}
		index_.push_back(locator);
		current_segment_id_ = std::max(current_segment_id_, locator.segment_id);
	}
	// Read packed block metadata: 4 bytes per block
	//   high 16 bits: block_index (day_number / kTimeBlockDayLength)
	//   low  16 bits: position_count
	block_meta_.resize(total_block_count);
	for (uint32_t i = 0; i < total_block_count; ++i)
	{
		uint16_t block_idx = 0;
		uint16_t pos_count = 0;
		if (!GetU16(bytes, &offset, &block_idx) || !GetU16(bytes, &offset, &pos_count))
		{
			PELOG_LOG((PLV_ERROR, "VaultStore::load invalid vault block index\n"));
			return Status::Error(ErrorCode::CorruptData, "invalid vault block index");
		}
		block_meta_[i] = (static_cast<uint32_t>(block_idx) << 16) | static_cast<uint32_t>(pos_count);
	}
	if (offset != bytes.size())
	{
		PELOG_LOG((PLV_ERROR, "VaultStore::load invalid vault index bytes\n"));
		return Status::Error(ErrorCode::CorruptData, "trailing vault index bytes");
	}
	for (size_t i = 1; i < index_.size(); ++i) {
		if (index_[i - 1].symbol_id > index_[i].symbol_id ||
			(index_[i - 1].symbol_id == index_[i].symbol_id &&
			index_[i - 1].first_time_block_id > index_[i].first_time_block_id)) {
			return Status::Error(ErrorCode::CorruptData, "vault index is not sorted");
		}
	}
	rebuild_block_offsets();
	return Status::Ok();
}

Status VaultStore::write_index() const {
	std::vector<uint8_t> bytes;
	PutU8(&bytes, 'Z'); PutU8(&bytes, 'V'); PutU8(&bytes, 'I'); PutU8(&bytes, '6');
	PutU8(&bytes, kVaultVersion); PutU8(&bytes, static_cast<uint8_t>(frequency_)); PutU16(&bytes, 0);
	PutU32(&bytes, static_cast<uint32_t>(index_.size()));
	PutU32(&bytes, static_cast<uint32_t>(block_meta_.size()));
	for (size_t i = 0; i < index_.size(); ++i)
	{
		PutU32(&bytes, index_[i].symbol_id);
		PutU32(&bytes, index_[i].first_time_block_id);
		PutU32(&bytes, index_[i].last_time_block_id);
		PutU32(&bytes, index_[i].segment_id);
		PutU64(&bytes, index_[i].blob_offset);
		PutU32(&bytes, index_[i].blob_length);
		PutU16(&bytes, index_[i].block_count);
		PutU16(&bytes, 0);
	}
	// Write packed block metadata (4 bytes per block).
	for (size_t i = 0; i < block_meta_.size(); ++i)
	{
		uint16_t block_idx = static_cast<uint16_t>(block_meta_[i] >> 16);
		uint16_t pos_count = static_cast<uint16_t>(block_meta_[i] & 0xFFFF);
		PutU16(&bytes, block_idx);
		PutU16(&bytes, pos_count);
	}
	const std::string temporary_path = path_ + "/vault-index.tmp";
	std::ofstream output(temporary_path.c_str(), std::ios::binary | std::ios::trunc);
	if (!output) {
		return Status::Error(ErrorCode::IoError, "cannot create vault index");
	}
	output.write(reinterpret_cast<const char*>(&bytes[0]), bytes.size());
	output.flush();
	output.close();
	if (!output || std::rename(temporary_path.c_str(), (path_ + "/vault-index").c_str()) != 0) {
		std::remove(temporary_path.c_str());
		return Status::Error(ErrorCode::IoError, "cannot publish vault index");
	}
	return Status::Ok();
}

Status VaultStore::ingest(const std::vector<StockTimeBlock>& blocks,
					  const std::vector<std::vector<uint8_t> >* frame_bytes) {
	if (!status_.ok()) {
		return status_;
	}
	if (frame_bytes != NULL && frame_bytes->size() != blocks.size()) {
		return Status::Error(ErrorCode::InvalidArgument, "vault frame bytes do not match blocks");
	}

	std::map<SymbolId, std::vector<VaultPendingBlock> > by_symbol;
	for (size_t i = 0; i < blocks.size(); ++i) {
		VaultPendingBlock pending;
		const std::vector<uint8_t>* source_frame = frame_bytes == NULL || (*frame_bytes)[i].empty() ?
			NULL : &(*frame_bytes)[i];
		Status status = MakeVaultPendingBlock(calendar_, frequency_, blocks[i], source_frame, &pending);
		if (!status.ok()) {
			return status;
		}
		by_symbol[blocks[i].key.symbol_id].push_back(pending);
	}
	std::vector<Locator> added;
	std::vector<uint32_t> added_block_meta;  // packed block_meta entries for added blobs
	const auto append_blob = [&](const std::vector<VaultPendingBlock>& group,
								const std::vector<uint8_t>& blob) -> Status {
		const std::string segment_path = VaultSegmentPath(path_, current_segment_id_);
		std::ifstream existing(segment_path.c_str(), std::ios::binary | std::ios::ate);
		uint64_t segment_size = existing ? static_cast<uint64_t>(existing.tellg()) : 0;
		if (segment_size != 0 && segment_size + blob.size() > kVaultSegmentTargetBytes) {
			++current_segment_id_;
			segment_size = 0;
		}
		const std::string write_path = VaultSegmentPath(path_, current_segment_id_);
		std::ofstream output(write_path.c_str(), std::ios::binary | std::ios::app);
		if (!output) {
			return Status::Error(ErrorCode::IoError, "cannot append vault segment");
		}
		output.write(reinterpret_cast<const char*>(&blob[0]), blob.size());
		output.flush();
		if (!output) {
			return Status::Error(ErrorCode::IoError, "cannot write vault blob");
		}
		Locator locator = {};
		locator.symbol_id = group.front().block.key.symbol_id;
		locator.first_time_block_id = group.front().block.key.time_block_id;
		locator.last_time_block_id = group.back().block.key.time_block_id;
		locator.segment_id = current_segment_id_;
		locator.blob_offset = segment_size;
		locator.blob_length = static_cast<uint32_t>(blob.size());
		locator.block_count = static_cast<uint16_t>(group.size());
		added.push_back(locator);
		for (size_t b = 0; b < group.size(); ++b)
		{
			TimeId bid = group[b].block.key.time_block_id;
			uint16_t block_idx = static_cast<uint16_t>(time_day(bid) / kTimeBlockDayLength);
			uint16_t pos_count = static_cast<uint16_t>(group[b].block.positions.size());
			added_block_meta.push_back(
				(static_cast<uint32_t>(block_idx) << 16) | static_cast<uint32_t>(pos_count));
		}
		return Status::Ok();
	};
	for (std::map<SymbolId, std::vector<VaultPendingBlock> >::iterator symbol = by_symbol.begin();
		 symbol != by_symbol.end(); ++symbol) {
		std::sort(symbol->second.begin(), symbol->second.end(),
			[](const VaultPendingBlock& left, const VaultPendingBlock& right) {
				return left.block.key.time_block_id < right.block.key.time_block_id;
			});
		std::vector<VaultPendingBlock> group(symbol->second);
		std::vector<uint8_t> blob;
		Status status = BuildVaultBlob(frequency_, group, &blob);
		if (status.ok()) {
			status = append_blob(group, blob);
			if (!status.ok()) {
				return status;
			}
			continue;
		}

		// Oversized symbols retain the existing 16 MiB blob partitioning rule.
		group.clear();
		for (size_t i = 0; i < symbol->second.size(); ++i) {
			group.push_back(symbol->second[i]);
			blob.clear();
			status = BuildVaultBlob(frequency_, group, &blob);
			if (!status.ok()) {
				if (group.size() == 1) {
					return status;
				}
				group.pop_back();
				status = BuildVaultBlob(frequency_, group, &blob);
				if (!status.ok()) {
					return status;
				}
				i--;
			} else if (i + 1 != symbol->second.size()) {
				continue;
			}
			status = append_blob(group, blob);
			if (!status.ok()) {
				return status;
			}
			group.clear();
		}
	}
	// Merge sorted index_ + sorted added (and corresponding block_meta_ + added_block_meta).
	// Both are sorted by (symbol_id, first_time_block_id).
	std::vector<Locator> new_index;
	std::vector<uint32_t> new_block_meta;
	new_index.reserve(index_.size() + added.size());
	new_block_meta.reserve(block_meta_.size() + added_block_meta.size());
	size_t i = 0, j = 0;
	// i_block: current position in block_meta_ (matches blob index i)
	// j_block: current position in added_block_meta (matches blob index j)
	uint32_t i_block = 0, j_block = 0;
	while (i < index_.size() && j < added.size())
	{
		bool left_less = index_[i].symbol_id < added[j].symbol_id ||
			(index_[i].symbol_id == added[j].symbol_id &&
			index_[i].first_time_block_id < added[j].first_time_block_id);
		if (left_less)
		{
			new_index.push_back(index_[i]);
			uint32_t next_i_block = block_offsets_[i + 1];
			for (uint32_t k = i_block; k < next_i_block; ++k)
				new_block_meta.push_back(block_meta_[k]);
			i_block = next_i_block;
			++i;
		}
		else
		{
			new_index.push_back(added[j]);
			uint16_t count = added[j].block_count;
			for (uint16_t k = 0; k < count; ++k)
				new_block_meta.push_back(added_block_meta[j_block + k]);
			j_block += count;
			++j;
		}
	}
	// Append remaining old blobs
	while (i < index_.size())
	{
		new_index.push_back(index_[i]);
		uint32_t next_i_block = block_offsets_[i + 1];
		for (uint32_t k = i_block; k < next_i_block; ++k)
			new_block_meta.push_back(block_meta_[k]);
		i_block = next_i_block;
		++i;
	}
	// Append remaining new blobs
	while (j < added.size())
	{
		new_index.push_back(added[j]);
		uint16_t count = added[j].block_count;
		for (uint16_t k = 0; k < count; ++k)
			new_block_meta.push_back(added_block_meta[j_block + k]);
		j_block += count;
		++j;
	}
	index_.swap(new_index);
	block_meta_.swap(new_block_meta);
	rebuild_block_offsets();
	return write_index();
}

static Status ReadVaultBlob(const std::string& path,
						uint64_t runtime_market_id,
						Frequency frequency,
						uint32_t segment_id,
						uint64_t blob_offset,
						uint32_t blob_length,
						std::vector<uint8_t>* bytes) {
	if (GetCompressedCache(CacheStoreType::Vault, runtime_market_id, frequency,
			segment_id, blob_offset, bytes)) {
		return Status::Ok();
	}
	std::ifstream input(VaultSegmentPath(path, segment_id).c_str(), std::ios::binary);
	if (!input) {
		return Status::Error(ErrorCode::IoError, "cannot read vault segment");
	}
	input.seekg(static_cast<std::streamoff>(blob_offset));
	bytes->assign(blob_length, 0);
	input.read(reinterpret_cast<char*>(&(*bytes)[0]), blob_length);
	if (input.gcount() != static_cast<std::streamsize>(blob_length)) {
		return Status::Error(ErrorCode::CorruptData, "truncated vault blob");
	}
	InsertCompressedCache(CacheStoreType::Vault, runtime_market_id, frequency,
		segment_id, blob_offset, *bytes);
	return Status::Ok();
}

static Status DecodeVaultBlock(const Calendar& calendar,
						   Frequency frequency,
						   uint64_t runtime_market_id,
						   uint32_t segment_id,
						   uint64_t blob_offset,
						   const std::vector<uint8_t>& bytes,
						   SymbolId symbol_id,
						   TimeId wanted_block_id,
						   std::vector<ActiveBar>* output,
						   std::vector<uint8_t>* frame_bytes) {
	if (frame_bytes == NULL &&
		GetVaultDecodedCache(runtime_market_id, frequency, segment_id, blob_offset, wanted_block_id, output)) {
		return Status::Ok();
	}
	size_t offset = 0;
	uint8_t magic[4] = {};
	uint8_t version = 0;
	uint8_t stored_frequency = 0;
	uint16_t reserved = 0;
	uint32_t stored_symbol = 0;
	uint32_t first_block = 0;
	uint32_t last_block = 0;
	uint32_t block_count = 0;
	uint32_t frame_count = 0;
	uint32_t header_bytes = 0;
	if (!GetU8(bytes, &offset, &magic[0]) || !GetU8(bytes, &offset, &magic[1]) ||
		!GetU8(bytes, &offset, &magic[2]) || !GetU8(bytes, &offset, &magic[3]) ||
		!GetU8(bytes, &offset, &version) || !GetU8(bytes, &offset, &stored_frequency) ||
		!GetU16(bytes, &offset, &reserved) || !GetU32(bytes, &offset, &stored_symbol) ||
		!GetU32(bytes, &offset, &first_block) || !GetU32(bytes, &offset, &last_block) ||
		!GetU32(bytes, &offset, &block_count) || !GetU32(bytes, &offset, &frame_count) ||
		!GetU32(bytes, &offset, &header_bytes) || magic[0] != 'Z' || magic[1] != 'V' ||
		magic[2] != 'B' || magic[3] != '6' || version != kVaultVersion ||
		stored_frequency != static_cast<uint8_t>(frequency) || stored_symbol != symbol_id ||
		header_bytes > bytes.size()) {
		return Status::Error(ErrorCode::CorruptData, "invalid vault blob header");
	}
	std::vector<VaultBlockDirectory> blocks;
	for (uint32_t i = 0; i < block_count; ++i) {
		VaultBlockDirectory entry = {};
		if (!GetU32(bytes, &offset, &entry.time_block_id) || !GetU64(bytes, &offset, &entry.day_presence) ||
			!GetU16(bytes, &offset, &entry.position_count) || !GetU16(bytes, &offset, &entry.present_length) ||
			!GetU32(bytes, &offset, &entry.present_offset) || entry.position_count == 0 ||
			entry.present_length != (entry.position_count + 7) / 8 ||
			entry.present_offset > bytes.size() || entry.present_length > bytes.size() - entry.present_offset) {
			return Status::Error(ErrorCode::CorruptData, "invalid vault block directory");
		}
		blocks.push_back(entry);
	}
	std::vector<VaultFrameDirectory> frames;
	for (uint32_t i = 0; i < frame_count; ++i) {
		VaultFrameDirectory entry = {};
		uint8_t field = 0;
		if (!GetU8(bytes, &offset, &field) || !GetU32(bytes, &offset, &entry.time_block_id) ||
			!GetU16(bytes, &offset, &entry.first_offset) || !GetU16(bytes, &offset, &entry.sample_count) ||
			!GetU32(bytes, &offset, &entry.frame_offset) || !GetU32(bytes, &offset, &entry.frame_length) ||
			field > static_cast<uint8_t>(FieldId::Volume) || entry.frame_length == 0 ||
			entry.frame_offset > bytes.size() || entry.frame_length > bytes.size() - entry.frame_offset) {
			return Status::Error(ErrorCode::CorruptData, "invalid vault frame locator");
		}
		entry.field = static_cast<FieldId>(field);
		frames.push_back(entry);
	}
	if (offset != header_bytes || wanted_block_id < first_block || wanted_block_id > last_block) {
		return Status::Error(ErrorCode::CorruptData, "invalid vault blob directory size");
	}
	const VaultBlockDirectory* block = NULL;
	for (size_t i = 0; i < blocks.size(); ++i) {
		if (blocks[i].time_block_id == wanted_block_id) {
			block = &blocks[i];
			break;
		}
	}
	if (block == NULL) {
		return Status::Error(ErrorCode::NotFound, "vault block was not found");
	}
	const VaultFrameDirectory* frame_directory = NULL;
	for (size_t i = 0; i < frames.size(); ++i) {
		if (frames[i].time_block_id != wanted_block_id) {
			continue;
		}
		if (frame_directory != NULL || frames[i].field != FieldId::State ||
			frames[i].first_offset != 0 || frames[i].sample_count != block->position_count) {
			return Status::Error(ErrorCode::CorruptData, "invalid vault bar block locator");
		}
		frame_directory = &frames[i];
	}
	if (frame_directory == NULL) {
		return Status::Error(ErrorCode::CorruptData, "vault block has no bar block frame");
	}
	BarBlockFrame frame;
	frame.bytes.assign(bytes.begin() + frame_directory->frame_offset,
		bytes.begin() + frame_directory->frame_offset + frame_directory->frame_length);
	std::vector<BlockBar> positions;
	Status status = DecodeBarBlockFrame(frame, &positions);
	if (!status.ok() || positions.size() != block->position_count) {
		return Status::Error(ErrorCode::CorruptData, "cannot decode vault block");
	}
	if (frame_bytes != NULL) {
		*frame_bytes = frame.bytes;
	}
	std::vector<TimeId> time_ids;
	status = StagingTimeIds(calendar, frequency, wanted_block_id, block->position_count, &time_ids);
	if (!status.ok()) {
		return Status::Error(ErrorCode::CorruptData, "cannot map vault block times");
	}
	output->clear();
	for (size_t i = 0; i < positions.size(); ++i) {
		if ((bytes[block->present_offset + i / 8] & static_cast<uint8_t>(1U << (i % 8))) == 0) {
			continue;
		}
		ActiveBar bar = {};
		bar.symbol_id = symbol_id;
		bar.time_id = time_ids[i];
		bar.bar = positions[i];
		output->push_back(bar);
	}
	InsertVaultDecodedCache(runtime_market_id, frequency, segment_id, blob_offset,
		wanted_block_id, *output);
	return Status::Ok();
}

bool VaultStore::contains(SymbolId symbol_id, TimeId time_id) const
{
	if (symbol_id == kInvalidSymbolId || !status_.ok())
		return false;
	const TimeId target_day = time_day(time_id);
	const uint16_t target_block_idx =
		static_cast<uint16_t>(target_day / kTimeBlockDayLength);
	// Binary search index_ for the first blob of this symbol.
	// index_ is sorted by (symbol_id, first_time_block_id).
	const size_t first = std::lower_bound(index_.begin(), index_.end(), symbol_id,
		[](const Locator &loc, SymbolId sid) { return loc.symbol_id < sid; }) - index_.begin();
	// Walk all blobs for this symbol, binary-searching each one's block_meta.
	for (size_t i = first; i < index_.size() && index_[i].symbol_id == symbol_id; ++i)
	{
		const Locator &loc = index_[i];
		// Quick range check against blob bounds first (avoid binary search if out of range).
		const TimeId first_day = time_day(loc.first_time_block_id);
		const TimeId last_day = time_day(loc.last_time_block_id) + kTimeBlockDayLength - 1;
		if (target_day < first_day || target_day > last_day)
			continue;
		const uint32_t *begin = &block_meta_[block_offsets_[i]];
		const uint32_t *end = &block_meta_[block_offsets_[i + 1]];
		const uint32_t *found = std::lower_bound(begin, end,
			static_cast<uint32_t>(target_block_idx) << 16,
			[](uint32_t meta, uint32_t target) {
				return (meta >> 16) < (target >> 16);
			});
		if (found != end && static_cast<uint16_t>((*found) >> 16) == target_block_idx)
			return true;
	}
	return false;
}

Status VaultStore::get(SymbolId symbol_id, TimeId time_id, BlockBar *out) const
{
	if (out == NULL || symbol_id == kInvalidSymbolId)
	{
		return Status::Error(ErrorCode::InvalidArgument, "vault read output and symbol are required");
	}
	if (!status_.ok())
	{
		return status_;
	}
	const TimeId block_day = time_day(time_id) -
		(time_day(time_id) % kTimeBlockDayLength);
	const TimeId block_id = daily_bar_id(block_day);
	const uint16_t target_block_idx =
		static_cast<uint16_t>(block_day / kTimeBlockDayLength);
	const uint32_t target_meta = static_cast<uint32_t>(target_block_idx) << 16;
	// Binary search index_ for the first blob of this symbol.
	const size_t first = std::lower_bound(index_.begin(), index_.end(), symbol_id,
		[](const Locator &loc, SymbolId sid) { return loc.symbol_id < sid; }) - index_.begin();
	// Walk all blobs for this symbol, check block existence in memory before reading disk.
	for (size_t i = first; i < index_.size() && index_[i].symbol_id == symbol_id; ++i)
	{
		const Locator &locator = index_[i];
		if (!VaultBlockContainsTime(locator.first_time_block_id,
			locator.last_time_block_id, time_id))
		{
			continue;
		}
		// In-memory binary search: confirm this block actually exists in the blob.
		const uint32_t *begin = &block_meta_[block_offsets_[i]];
		const uint32_t *end = &block_meta_[block_offsets_[i + 1]];
		const uint32_t *found = std::lower_bound(begin, end, target_meta,
			[](uint32_t meta, uint32_t target) {
				return (meta >> 16) < (target >> 16);
			});
		if (found == end || static_cast<uint16_t>((*found) >> 16) != target_block_idx)
			continue;  // Block not present in this blob, skip disk read
		std::vector<uint8_t> bytes;
		Status status = ReadVaultBlob(path_, runtime_market_id_, frequency_, locator.segment_id,
			locator.blob_offset, locator.blob_length, &bytes);
		if (!status.ok())
		{
			return status.code() == ErrorCode::IoError ? status :
				Status::Error(ErrorCode::CorruptData, status.message());
		}
		std::vector<ActiveBar> bars;
		status = DecodeVaultBlock(calendar_, frequency_, runtime_market_id_, locator.segment_id,
			locator.blob_offset, bytes, symbol_id, block_id, &bars, NULL);
		if (!status.ok())
		{
			if (status.code() == ErrorCode::NotFound)
				continue;
			return Status::Error(ErrorCode::CorruptData, status.message());
		}
		for (size_t j = 0; j < bars.size(); ++j)
		{
			if (bars[j].time_id == time_id)
			{
				*out = bars[j].bar;
				return Status::Ok();
			}
		}
	}
	return Status::Error(ErrorCode::NotFound, "vault bar was not found");
}

Status VaultStore::range(const std::vector<SymbolId>& symbol_ids,
					 TimeId begin,
					 TimeId end,
					 std::vector<ActiveBar>* out) const
{
	if (out == NULL || begin > end)
	{
		return Status::Error(ErrorCode::InvalidArgument, "invalid vault range");
	}
	out->clear();
	if (!status_.ok())
		return status_;
	const TimeId begin_day = time_day(begin);
	const TimeId end_day = time_day(end);
	const uint16_t begin_block_idx =
		static_cast<uint16_t>(begin_day / kTimeBlockDayLength);
	const uint16_t end_block_idx =
		static_cast<uint16_t>(end_day / kTimeBlockDayLength);
	bool corrupt = false;
	const uint32_t begin_meta = static_cast<uint32_t>(begin_block_idx) << 16;
	// For each requested symbol, binary-search its blob range in index_,
	// then iterate only existing blocks via the in-memory block_meta index.
	for (size_t s = 0; s < symbol_ids.size(); ++s)
	{
		SymbolId symbol_id = symbol_ids[s];
		if (symbol_id == kInvalidSymbolId)
			continue;
		// Binary search for the first blob of this symbol.
		const size_t first = std::lower_bound(index_.begin(), index_.end(), symbol_id,
			[](const Locator &loc, SymbolId sid) { return loc.symbol_id < sid; }) - index_.begin();
		// Walk all blobs for this symbol that overlap [begin, end].
		for (size_t i = first; i < index_.size() && index_[i].symbol_id == symbol_id; ++i)
		{
			const Locator &locator = index_[i];
			if (time_day(locator.last_time_block_id) + kTimeBlockDayLength <= begin_day ||
				time_day(locator.first_time_block_id) > end_day)
			{
				continue;
			}
			std::vector<uint8_t> bytes;
			Status status = ReadVaultBlob(path_, runtime_market_id_, frequency_,
				locator.segment_id, locator.blob_offset, locator.blob_length, &bytes);
			if (!status.ok())
			{
				corrupt = true;
				continue;
			}
			// Binary search block_meta for the first block >= begin_block_idx.
			const uint32_t *blk_begin = &block_meta_[block_offsets_[i]];
			const uint32_t *blk_end = &block_meta_[block_offsets_[i + 1]];
			const uint32_t *blk = std::lower_bound(blk_begin, blk_end, begin_meta,
				[](uint32_t meta, uint32_t target) {
					return (meta >> 16) < (target >> 16);
				});
			// Iterate only existing blocks up to end_block_idx.
			for (; blk < blk_end; ++blk)
			{
				uint16_t block_idx = static_cast<uint16_t>((*blk) >> 16);
				if (block_idx > end_block_idx)
					break;
				TimeId block_id = static_cast<TimeId>(block_idx) *
					kTimeBlockDayLength * kTimeIdDayStep;
				std::vector<ActiveBar> bars;
				status = DecodeVaultBlock(calendar_, frequency_, runtime_market_id_,
					locator.segment_id, locator.blob_offset, bytes,
					locator.symbol_id, block_id, &bars, NULL);
				if (!status.ok())
				{
					if (status.code() != ErrorCode::NotFound)
						corrupt = true;
					continue;
				}
				for (size_t j = 0; j < bars.size(); ++j)
				{
					if (bars[j].time_id >= begin && bars[j].time_id <= end)
						out->push_back(bars[j]);
				}
			}
		}
	}
	std::sort(out->begin(), out->end(), ActiveBarOrder);
	return corrupt ? Status::Error(ErrorCode::CorruptData, "one or more vault blocks are corrupt") : Status::Ok();
}

Status VaultStore::latest_time(SymbolId symbol_id, TimeId *out, TimeId limit) const
{
	// Find the last blob for this symbol using the in-memory block index,
	// then decode only the last block of that blob.
	// If limit > 0 and even the last block's full range cannot exceed it,
	// return NotFound directly without any disk read.
	if (!status_.ok())
	{
		return status_;
	}
	if (symbol_id == kInvalidSymbolId || out == NULL)
	{
		return Status::Error(ErrorCode::InvalidArgument, "invalid latest_time arguments");
	}
	// Binary search for the first and last blob of this symbol.
	const size_t first = std::lower_bound(index_.begin(), index_.end(), symbol_id,
		[](const Locator &loc, SymbolId sid) { return loc.symbol_id < sid; }) - index_.begin();
	if (first >= index_.size() || index_[first].symbol_id != symbol_id)
	{
		return Status::Error(ErrorCode::NotFound, "no vault history for symbol");
	}
	const size_t last = std::upper_bound(index_.begin() + first, index_.end(), symbol_id,
		[](SymbolId sid, const Locator &loc) { return sid < loc.symbol_id; }) - index_.begin() - 1;
	const Locator &best = index_[last];
	// The last block's block_index is the last entry in the blob's block_meta range.
	uint32_t blk_start = block_offsets_[last];
	uint32_t blk_end = block_offsets_[last + 1];
	if (blk_start == blk_end)
	{
		return Status::Error(ErrorCode::NotFound, "no vault history for symbol");
	}
	const TimeId block_span = kTimeBlockDayLength * kTimeIdDayStep;
	uint16_t last_block_idx = static_cast<uint16_t>(block_meta_[blk_end - 1] >> 16);
	TimeId last_block_id = static_cast<TimeId>(last_block_idx) * block_span;
	// Fast path: if the last block's full range cannot exceed limit, skip disk read.
	if (limit > 0 && last_block_id + block_span - 1 <= limit)
		return Status::Error(ErrorCode::NotFound, "no vault history for symbol");
	// Decode only the last block.
	std::vector<uint8_t> bytes;
	Status status = ReadVaultBlob(path_, runtime_market_id_, frequency_, best.segment_id,
		best.blob_offset, best.blob_length, &bytes);
	if (!status.ok())
	{
		return status.code() == ErrorCode::IoError ? status :
			Status::Error(ErrorCode::CorruptData, status.message());
	}
	std::vector<ActiveBar> bars;
	Status decode_status = DecodeVaultBlock(calendar_, frequency_, runtime_market_id_,
		best.segment_id, best.blob_offset, bytes, symbol_id, last_block_id, &bars, NULL);
	if (!decode_status.ok())
	{
		if (decode_status.code() == ErrorCode::NotFound)
			return Status::Error(ErrorCode::NotFound, "no vault history for symbol");
		return Status::Error(ErrorCode::CorruptData, decode_status.message());
	}
	TimeId max_time = 0;
	for (size_t j = 0; j < bars.size(); ++j)
	{
		if (bars[j].time_id > limit && bars[j].time_id > max_time)
			max_time = bars[j].time_id;
	}
	if (max_time == 0)
	{
		return Status::Error(ErrorCode::NotFound, "no vault history for symbol");
	}
	*out = max_time;
	return Status::Ok();
}

// Reconstruct logical blocks from explicit bars when copying an immutable
// store. The persistent codecs already retain complete positions, but this
// helper keeps compaction independent from their private blob/page directories.
TimeId CompactionBlockId(Frequency frequency, TimeId time_id)
{
	const TimeId length = kTimeBlockDayLength;
	return daily_bar_id((time_day(time_id) / length) * length);
}

static Status BlocksFromBars(const Calendar& calendar,
					 Frequency frequency,
					 const std::vector<ActiveBar>& bars,
					 std::vector<StockTimeBlock>* blocks) {
	if (blocks == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "block reconstruction output is required");
	}
	std::map<std::pair<SymbolId, TimeId>, std::vector<ActiveBar> > grouped;
	for (size_t i = 0; i < bars.size(); ++i) {
		const TimeId block_id = CompactionBlockId(frequency, bars[i].time_id);
		grouped[std::make_pair(bars[i].symbol_id, block_id)].push_back(bars[i]);
	}
	blocks->clear();
	for (std::map<std::pair<SymbolId, TimeId>, std::vector<ActiveBar> >::const_iterator group =
		 grouped.begin(); group != grouped.end(); ++group) {
		BlockOff position_count = 0;
		Status status = calendar.block_length(frequency, group->first.second, &position_count);
		if (!status.ok()) {
			return status;
		}
		std::vector<TimeId> time_ids;
		status = StagingTimeIds(calendar, frequency, group->first.second, position_count, &time_ids);
		if (!status.ok()) {
			return status;
		}
		StockTimeBlock block = {};
		block.key.symbol_id = group->first.first;
		block.key.time_block_id = group->first.second;
		block.positions.assign(position_count, MissingBlockBar());
		std::vector<bool> occupied(position_count, false);
		for (size_t i = 0; i < group->second.size(); ++i) {
			std::vector<TimeId>::const_iterator position = std::lower_bound(time_ids.begin(),
				time_ids.end(), group->second[i].time_id);
			if (position == time_ids.end() || *position != group->second[i].time_id) {
				return Status::Error(ErrorCode::CorruptData, "stored bar does not fit its block");
			}
			const size_t offset = static_cast<size_t>(position - time_ids.begin());
			if (occupied[offset]) {
				return Status::Error(ErrorCode::Conflict, "duplicate bar in immutable block");
			}
			occupied[offset] = true;
			block.positions[offset] = group->second[i].bar;
			const TimeId day_offset = time_day(group->second[i].time_id) -
				time_day(block.key.time_block_id);
			block.day_presence |= static_cast<uint64_t>(1) << day_offset;
		}
		blocks->push_back(block);
	}
	return Status::Ok();
}

Status VaultStore::snapshot(std::vector<StockTimeBlock>* blocks,
							  std::vector<ActiveBar>* bars,
							  std::vector<std::vector<uint8_t> >* frame_bytes) const {
	if (blocks == NULL || bars == NULL) {
		return Status::Error(ErrorCode::InvalidArgument, "vault snapshot outputs are required");
	}
	if (!status_.ok()) {
		return status_;
	}
	std::vector<SymbolId> symbols;
	for (size_t i = 0; i < index_.size(); ++i) {
		if (symbols.empty() || symbols.back() != index_[i].symbol_id) {
			symbols.push_back(index_[i].symbol_id);
		}
	}
	Status status = range(symbols, 0, std::numeric_limits<TimeId>::max(), bars);
	if (!status.ok()) {
		return status;
	}
	status = BlocksFromBars(calendar_, frequency_, *bars, blocks);
	if (!status.ok() || frame_bytes == NULL) {
		return status;
	}

	frame_bytes->clear();
	std::map<std::pair<TimeId, SymbolId>, std::vector<uint8_t> > frames_by_block;
	for (size_t i = 0; i < index_.size(); ++i) {
		const Locator& locator = index_[i];
		std::vector<uint8_t> bytes;
		status = ReadVaultBlob(path_, runtime_market_id_, frequency_, locator.segment_id,
			locator.blob_offset, locator.blob_length, &bytes);
		if (!status.ok()) {
			return status;
		}
		for (TimeId block_id = locator.first_time_block_id;
			 block_id <= locator.last_time_block_id;
			 block_id = daily_bar_id(time_day(block_id) + kTimeBlockDayLength)) {
			std::vector<ActiveBar> decoded;
			std::vector<uint8_t> frame;
			status = DecodeVaultBlock(calendar_, frequency_, runtime_market_id_, locator.segment_id,
				locator.blob_offset, bytes, locator.symbol_id, block_id, &decoded, &frame);
			if (!status.ok()) {
				if (status.code() == ErrorCode::NotFound) {
					continue;
				}
				return status;
			}
			const std::pair<TimeId, SymbolId> key(block_id, locator.symbol_id);
			if (!frames_by_block.insert(std::make_pair(key, frame)).second) {
				return Status::Error(ErrorCode::CorruptData, "duplicate vault block frame");
			}
		}
	}
	for (size_t i = 0; i < blocks->size(); ++i) {
		const std::pair<TimeId, SymbolId> key((*blocks)[i].key.time_block_id,
			(*blocks)[i].key.symbol_id);
		std::map<std::pair<TimeId, SymbolId>, std::vector<uint8_t> >::const_iterator found =
			frames_by_block.find(key);
		if (found == frames_by_block.end()) {
			return Status::Error(ErrorCode::CorruptData, "vault block frame is missing");
		}
		frame_bytes->push_back(found->second);
	}
	return Status::Ok();
}

Status VaultStore::snapshot(std::vector<BlockKey> *keys,
						std::vector<uint64_t> *day_presence,
						std::vector<BlockOff> *position_counts,
						std::vector<std::vector<uint8_t>> *frame_bytes) const
{
	if (keys == NULL || day_presence == NULL || position_counts == NULL || frame_bytes == NULL)
		return Status::Error(ErrorCode::InvalidArgument, "vault raw snapshot outputs are required");
	if (!status_.ok())
		return status_;
	const size_t total_blocks = block_meta_.size();
	keys->clear();
	day_presence->clear();
	position_counts->clear();
	frame_bytes->clear();
	keys->reserve(total_blocks);
	day_presence->reserve(total_blocks);
	position_counts->reserve(total_blocks);
	frame_bytes->reserve(total_blocks);
	// Walk the index in order, reading each blob once.
	// Keys and position_counts use the in-memory block index for exact pre-allocation
	// and verification; day_presence and frame bytes still come from blob data.
	for (size_t i = 0; i < index_.size(); ++i)
	{
		const Locator &locator = index_[i];
		std::vector<uint8_t> blob;
		Status status = ReadVaultBlob(path_, runtime_market_id_, frequency_,
			locator.segment_id, locator.blob_offset, locator.blob_length, &blob);
		if (!status.ok())
			return status;
		// Parse blob header + directories only; do not decode frame content.
		if (blob.size() < 32)
			return Status::Error(ErrorCode::CorruptData, "truncated vault blob header");
		size_t cursor = 0;
		uint8_t magic[4] = {};
		uint8_t version = 0;
		uint8_t stored_frequency = 0;
		uint16_t reserved = 0;
		uint32_t symbol_id = 0;
		uint32_t first_block = 0;
		uint32_t last_block = 0;
		uint32_t block_count = 0;
		uint32_t frame_count = 0;
		uint32_t header_bytes = 0;
		if (!GetU8(blob, &cursor, &magic[0]) || !GetU8(blob, &cursor, &magic[1]) ||
			!GetU8(blob, &cursor, &magic[2]) || !GetU8(blob, &cursor, &magic[3]) ||
			magic[0] != 'Z' || magic[1] != 'V' || magic[2] != 'B' || magic[3] != '6' ||
			!GetU8(blob, &cursor, &version) || !GetU8(blob, &cursor, &stored_frequency) ||
			!GetU16(blob, &cursor, &reserved) || !GetU32(blob, &cursor, &symbol_id) ||
			!GetU32(blob, &cursor, &first_block) || !GetU32(blob, &cursor, &last_block) ||
			!GetU32(blob, &cursor, &block_count) || !GetU32(blob, &cursor, &frame_count) ||
			!GetU32(blob, &cursor, &header_bytes) || version != kVaultVersion ||
			stored_frequency != static_cast<uint8_t>(frequency_) || reserved != 0 ||
			symbol_id == kInvalidSymbolId || block_count == 0 || frame_count != block_count ||
			header_bytes < 32 + block_count * 20 + frame_count * 17 ||
			header_bytes > blob.size())
		{
			return Status::Error(ErrorCode::CorruptData, "invalid vault blob header");
		}
		// Read block directory (20 bytes each).
		size_t block_dir_cursor = 32;
		for (uint32_t b = 0; b < block_count; ++b)
		{
			uint32_t time_block_id = 0;
			uint64_t block_day_presence = 0;
			uint16_t position_count = 0;
			uint16_t present_length = 0;
			uint32_t present_offset = 0;
			if (!GetU32(blob, &block_dir_cursor, &time_block_id) ||
				!GetU64(blob, &block_dir_cursor, &block_day_presence) ||
				!GetU16(blob, &block_dir_cursor, &position_count) ||
				!GetU16(blob, &block_dir_cursor, &present_length) ||
				!GetU32(blob, &block_dir_cursor, &present_offset) ||
				position_count == 0 || present_length != (position_count + 7) / 8 ||
				present_offset >= blob.size() || present_offset + present_length > blob.size())
			{
				return Status::Error(ErrorCode::CorruptData, "invalid vault block directory");
			}
			BlockKey key = {};
			key.symbol_id = symbol_id;
			key.time_block_id = time_block_id;
			keys->push_back(key);
			day_presence->push_back(block_day_presence);
			position_counts->push_back(position_count);
		}
		// Read frame directory (17 bytes each) and extract frame bytes.
		size_t frame_dir_cursor = 32 + block_count * 20;
		for (uint32_t f = 0; f < frame_count; ++f)
		{
			uint8_t field = 0;
			uint32_t frame_block_id = 0;
			uint16_t first_offset = 0;
			uint16_t sample_count = 0;
			uint32_t frame_offset = 0;
			uint32_t frame_length = 0;
			if (!GetU8(blob, &frame_dir_cursor, &field) ||
				!GetU32(blob, &frame_dir_cursor, &frame_block_id) ||
				!GetU16(blob, &frame_dir_cursor, &first_offset) ||
				!GetU16(blob, &frame_dir_cursor, &sample_count) ||
				!GetU32(blob, &frame_dir_cursor, &frame_offset) ||
				!GetU32(blob, &frame_dir_cursor, &frame_length) ||
				field != static_cast<uint8_t>(FieldId::State) || first_offset != 0 ||
				frame_offset >= blob.size() || frame_length > blob.size() - frame_offset)
			{
				return Status::Error(ErrorCode::CorruptData, "invalid vault frame directory");
			}
			frame_bytes->push_back(std::vector<uint8_t>(
				blob.begin() + frame_offset, blob.begin() + frame_offset + frame_length));
		}
	}
	return Status::Ok();
}

}  // namespace zstfs
