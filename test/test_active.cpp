// test_active.cpp
//
// Exercises the mutable current-window store and its append-only recovery log.

#include <assert.h>

#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <dirent.h>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <sys/stat.h>
#include <unistd.h>

#include "zstfs/market.h"
#include "../libzstfs/history.h"
#include "zstfs/igniter.h"

namespace {

void ExpectOk(const zstfs::Status& status) {
	if (!status.ok()) {
		fprintf(stderr, "unexpected status %d: %s\n", static_cast<int>(status.code()),
			status.message().c_str());
	}
	assert(status.ok());
}

bool CloseEnough(double actual, double expected) {
	return std::abs(actual - expected) <= std::abs(expected) * 1e-4 + 1e-12;
}

zstfs::Bar BarFor(zstfs::SymbolId symbol_id,
			  zstfs::Frequency frequency,
			  const std::string& time,
			  double close) {
	zstfs::Bar bar = {};
	bar.symbol_id = symbol_id;
	bar.frequency = frequency;
	bar.time = time;
	bar.state = zstfs::BarState::Normal;
	bar.open = close - 0.5;
	bar.high = close + 1.0;
	bar.low = close - 1.0;
	bar.close = close;
	bar.volume = 100.0;
	return bar;
}

zstfs::Bar MissingBar(zstfs::SymbolId symbol_id,
			      zstfs::Frequency frequency,
			      const std::string& time) {
	zstfs::Bar bar = {};
	bar.symbol_id = symbol_id;
	bar.frequency = frequency;
	bar.time = time;
	bar.state = zstfs::BarState::Missing;
	return bar;
}

std::string MakeTestDirectory() {
	char path[] = "/tmp/zstfs-active-XXXXXX";
	assert(mkdtemp(path) != NULL);
	return path;
}

// Writes a minimal zStFS config file into the test directory and returns its
// path. Used by tests that call CompactVault, which reads the unified config.
std::string WriteTestConfig(const std::string& root_path,
                            const std::string& market_name,
                            const std::string& market_type) {
	const std::string config_path = root_path + "/zstfsd.conf";
	std::ofstream out(config_path.c_str());
	assert(out);
	out << "root_path = \"" << root_path << "\"\n";
	out << "markets:\n";
	out << "{\n";
	out << "  " << market_name << ": { schedule = \"" << market_type << "\" }\n";
	out << "}\n";
	out.close();
	return config_path;
}

void RemoveTree(const std::string& path) {
	DIR* directory = opendir(path.c_str());
	if (directory == NULL) {
		std::remove(path.c_str());
		return;
	}
	for (dirent* entry = readdir(directory); entry != NULL; entry = readdir(directory)) {
		const std::string name(entry->d_name);
		if (name == "." || name == "..") {
			continue;
		}
		const std::string child = path + "/" + name;
		struct stat metadata = {};
		if (stat(child.c_str(), &metadata) == 0 && S_ISDIR(metadata.st_mode)) {
			RemoveTree(child);
		} else {
			std::remove(child.c_str());
		}
	}
	closedir(directory);
	assert(rmdir(path.c_str()) == 0 || errno == ENOENT);
}

void RemoveTestDirectory(const std::string& path) {
	RemoveTree(path);
}

// MarketFixture constructs Markets from a single MarketDef for tests that
// only need one market. The fixture keeps the Markets object alive so the
// returned Market reference is valid for the test's enclosing scope.
class MarketFixture {
public:
	MarketFixture(const std::string& root_path, const std::string& name,
		const std::string& type)
		: name_(name), markets_(), market_(NULL) {
		std::vector<zstfs::MarketDef> defs;
		zstfs::MarketDef def(name, type);
		defs.push_back(def);
		markets_.reset(new zstfs::Markets(root_path, defs));
		ExpectOk(markets_->status());
		ExpectOk(markets_->get(name_, &market_));
	}

	zstfs::Market& market() {
		assert(market_ != NULL);
		return *market_;
	}

private:
	std::string name_;
	std::unique_ptr<zstfs::Markets> markets_;
	zstfs::Market* market_;
};

std::string MarketPath(const std::string& root_path, const std::string& name) {
	return root_path + "/markets/" + name;
}

// Builds one complete daily block with a single explicitly present bar. The
// remaining positions are intentionally Missing so the Vault test exercises
// its persisted presence bitmap as well as sparse numeric frame locators.
void IngestVaultBar(zstfs::VaultStore* vault,
					const zstfs::Calendar& calendar,
					zstfs::SymbolId symbol_id,
					const std::string& time,
					double close) {
	zstfs::TimeId time_id = 0;
	zstfs::TimeId block_id = 0;
	zstfs::BlockOff block_offset = 0;
	ExpectOk(calendar.time_id(time, &time_id));
	ExpectOk(calendar.block_offset(zstfs::Frequency::Daily, time,
		&block_id, &block_offset));
	zstfs::BlockOff block_length = 0;
	ExpectOk(calendar.block_length(zstfs::Frequency::Daily, block_id, &block_length));
	zstfs::BlockBar missing = {zstfs::BarState::Missing, 0.0, 0.0, 0.0, 0.0, 0.0};
	zstfs::StockTimeBlock block = {};
	block.key.symbol_id = symbol_id;
	block.key.time_block_id = block_id;
	block.day_presence = 1;
	block.positions.assign(block_length, missing);
	const zstfs::Bar bar = BarFor(symbol_id, zstfs::Frequency::Daily, time, close);
	block.positions[block_offset] = {bar.state, bar.open, bar.high, bar.low, bar.close, bar.volume};
	std::vector<zstfs::StockTimeBlock> blocks(1, block);
	ExpectOk(vault->ingest(blocks));
}

void TestDailyWriteReadAndRecovery() {
	const std::string path = MakeTestDirectory();
	const zstfs::SymbolId symbol_id = 7;
	{
		MarketFixture fixture(path, "active-test", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::History& history = market.history(zstfs::Frequency::Daily);
		zstfs::History& hourly = market.history(zstfs::Frequency::Hourly);
		ExpectOk(hourly.put(BarFor(symbol_id, zstfs::Frequency::Hourly,
			"20260803-0930", 10.0)));
		ExpectOk(hourly.flush());
		ExpectOk(history.put(BarFor(symbol_id, zstfs::Frequency::Daily,
			"20260804", 12.0)));
		ExpectOk(history.put(BarFor(symbol_id, zstfs::Frequency::Daily,
			"20260803", 11.0)));
		assert(history.put(BarFor(symbol_id, zstfs::Frequency::Daily,
			"20260803", 11.0)).code() == zstfs::ErrorCode::AlreadyPresent);

		std::vector<zstfs::Bar> batch;
		batch.push_back(BarFor(symbol_id, zstfs::Frequency::Daily, "20260805", 13.0));
		batch.push_back(BarFor(symbol_id, zstfs::Frequency::Daily, "20260806", 14.0));
		ExpectOk(history.put(batch));
		batch.clear();
		batch.push_back(BarFor(symbol_id, zstfs::Frequency::Daily, "20260807", 15.0));
		batch.push_back(BarFor(symbol_id, zstfs::Frequency::Daily, "20260806", 14.0));
		assert(history.put(batch).code() == zstfs::ErrorCode::AlreadyPresent);

		zstfs::Bar bar = {};
		assert(history.get(symbol_id, "20260807", &bar).code() == zstfs::ErrorCode::NotFound);
		ExpectOk(history.get(symbol_id, "20260803", &bar));
		assert(CloseEnough(bar.close, 11.0));
		ExpectOk(history.put(MissingBar(symbol_id, zstfs::Frequency::Daily, "20260807")));
		ExpectOk(history.get(symbol_id, "20260807", &bar));
		assert(bar.state == zstfs::BarState::Missing);

		std::vector<zstfs::Bar> values;
		ExpectOk(history.get(symbol_id, "20260803", "20260807",
			zstfs::AdjustMode::Raw, &values));
		assert(values.size() == 5);
		assert(values[0].time == "20260803");
		assert(values[4].state == zstfs::BarState::Missing);
		ExpectOk(history.flush());
	}
	std::ofstream tail((MarketPath(path, "active-test") + "/daily/active.data").c_str(),
		std::ios::binary | std::ios::app);
	tail.write("tail", 4);
	tail.close();
	{
		MarketFixture fixture(path, "active-test", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::History& history = market.history(zstfs::Frequency::Daily);
		zstfs::Bar bar = {};
		ExpectOk(history.get(symbol_id, "20260804", &bar));
		assert(CloseEnough(bar.close, 12.0));
		ExpectOk(history.get(symbol_id, "20260807", &bar));
		assert(bar.state == zstfs::BarState::Missing);
		ExpectOk(history.put(BarFor(symbol_id, zstfs::Frequency::Daily,
			"20260810", 16.0)));
		ExpectOk(history.seal_before("20270101"));
		// After sealing, explicit Missing bars are indistinguishable from
		// unfilled positions in the staging layer, so 20260807 returns NotFound.
		assert(history.get(symbol_id, "20260807", &bar).code() == zstfs::ErrorCode::NotFound);
		assert(history.put(BarFor(symbol_id, zstfs::Frequency::Daily,
			"20260803", 99.0)).code() == zstfs::ErrorCode::AlreadyPresent);
		std::vector<zstfs::Bar> late_batch;
		late_batch.push_back(BarFor(symbol_id, zstfs::Frequency::Daily,
			"20260811", 17.0));
		late_batch.push_back(BarFor(symbol_id, zstfs::Frequency::Daily,
			"20260803", 99.0));
		assert(history.put(late_batch).code() == zstfs::ErrorCode::AlreadyPresent);
		assert(history.get(symbol_id, "20260811", &bar).code() == zstfs::ErrorCode::NotFound);
		ExpectOk(history.get(symbol_id, "20260803", &bar));
		assert(CloseEnough(bar.close, 11.0));
		zstfs::History& hourly = market.history(zstfs::Frequency::Hourly);
		ExpectOk(hourly.get(symbol_id, "20260803-0930", &bar));
		assert(CloseEnough(bar.close, 10.0));
	}
	{
		MarketFixture fixture(path, "active-test", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::Bar bar = {};
		ExpectOk(market.history(zstfs::Frequency::Daily).get(
			symbol_id, "20260803", &bar));
		assert(CloseEnough(bar.close, 11.0));
		ExpectOk(market.history(zstfs::Frequency::Daily).get(
			symbol_id, "20260810", &bar));
		assert(CloseEnough(bar.close, 16.0));
		ExpectOk(market.history(zstfs::Frequency::Hourly).get(
			symbol_id, "20260803-0930", &bar));
		assert(CloseEnough(bar.close, 10.0));
	}
	RemoveTestDirectory(path);
}

size_t FileSize(const std::string& path) {
	std::ifstream input(path.c_str(), std::ios::binary | std::ios::ate);
	assert(input);
	return static_cast<size_t>(input.tellg());
}

void TestAutomaticFlush() {
	zstfs::Calendar calendar("CNA");
	zstfs::TimeId time_id = 0;
	zstfs::TimeId block_id = 0;
	zstfs::BlockOff block_offset = 0;
	ExpectOk(calendar.time_id("20260803", &time_id));
	ExpectOk(calendar.block_offset(zstfs::Frequency::Daily, "20260803",
		&block_id, &block_offset));
	zstfs::BlockBar bar = {zstfs::BarState::Normal, 10.0, 11.0, 9.0, 10.5, 100.0};

	const std::string threshold_path = MakeTestDirectory();
	{
		zstfs::ActiveStore active(zstfs::Frequency::Daily, calendar, threshold_path,
			nullptr, 1);
		ExpectOk(active.put(9, time_id, bar, false));
		ExpectOk(active.flush_if_needed());
		assert(FileSize(threshold_path + "/active.data") == 36);
	}
	RemoveTestDirectory(threshold_path);

	const std::string timer_path = MakeTestDirectory();
	{
		// flush_bytes is 1MB so put() does not trigger threshold flush;
		// the Igniter timer (1s interval) will eventually flush dirty data.
		zstfs::Igniter igniter;
		zstfs::ActiveStore active(zstfs::Frequency::Daily, calendar, timer_path,
			&igniter, 1024 * 1024, 1);
		ExpectOk(active.put(9, time_id, bar, false));
		std::this_thread::sleep_for(std::chrono::seconds(2));
		assert(FileSize(timer_path + "/active.data") == 36);
	}
	RemoveTestDirectory(timer_path);
}

void TestStagingBatchAndIndexRecovery() {
	const std::string path = MakeTestDirectory();
	const std::string frequency_path = path + "/daily";
	assert(mkdir(frequency_path.c_str(), 0755) == 0);
	zstfs::Calendar calendar("CNA");
	zstfs::TimeId time_id = 0;
	zstfs::TimeId block_id = 0;
	zstfs::BlockOff block_offset = 0;
	ExpectOk(calendar.time_id("20260803", &time_id));
	ExpectOk(calendar.block_offset(zstfs::Frequency::Daily, "20260803", &block_id,
		&block_offset));
	zstfs::BlockOff block_length = 0;
	ExpectOk(calendar.block_length(zstfs::Frequency::Daily, block_id, &block_length));

	zstfs::BlockBar missing = {zstfs::BarState::Missing, 0.0, 0.0, 0.0, 0.0, 0.0};
	zstfs::BlockBar first = {zstfs::BarState::Normal, 9.5, 11.0, 9.0, 10.0, 100.0};
	zstfs::BlockBar second = {zstfs::BarState::Normal, 19.5, 21.0, 19.0, 20.0, 200.0};
	zstfs::StockTimeBlock first_block = {};
	first_block.key.symbol_id = 31;
	first_block.key.time_block_id = block_id;
	first_block.positions.assign(block_length, missing);
	first_block.positions[block_offset] = first;
	first_block.day_presence = static_cast<uint64_t>(1) <<
		(zstfs::time_day(time_id) - zstfs::time_day(block_id));
	zstfs::StockTimeBlock second_block = first_block;
	second_block.key.symbol_id = 32;
	second_block.positions[block_offset] = second;
	zstfs::ActiveBar first_bar = {31, time_id, first};
	zstfs::ActiveBar second_bar = {32, time_id, second};

	{
		zstfs::StagingStore staging(zstfs::Frequency::Daily, calendar, frequency_path, 10001);
		std::vector<zstfs::StockTimeBlock> first_batch(1, first_block);
		std::vector<zstfs::ActiveBar> first_bars(1, first_bar);
		ExpectOk(staging.accept(first_batch));
		std::vector<zstfs::StockTimeBlock> mixed_batch;
		mixed_batch.push_back(first_block);
		mixed_batch.push_back(second_block);
		std::vector<zstfs::ActiveBar> mixed_bars;
		mixed_bars.push_back(first_bar);
		mixed_bars.push_back(second_bar);
		ExpectOk(staging.accept(mixed_batch));
		zstfs::BlockBar value = {};
		ExpectOk(staging.get(32, time_id, &value));
		assert(value.close > 19.9 && value.close < 20.1);
	}
	assert(FileSize(frequency_path + "/staging-pages-0001.seg") > 0);
	std::ofstream corrupt_index((frequency_path + "/staging-index").c_str(),
		std::ios::binary | std::ios::trunc);
	corrupt_index.write("invalid", 7);
	corrupt_index.close();
	{
		zstfs::StagingStore staging(zstfs::Frequency::Daily, calendar, frequency_path, 10002);
		zstfs::BlockBar value = {};
		ExpectOk(staging.get(31, time_id, &value));
		assert(value.close > 9.9f && value.close < 10.1f);
		ExpectOk(staging.get(32, time_id, &value));
		assert(value.close > 19.9f && value.close < 20.1f);
	}
	std::fstream corrupt_page((frequency_path + "/staging-pages-0001.seg").c_str(),
		std::ios::binary | std::ios::in | std::ios::out);
	corrupt_page.seekp(0);
	corrupt_page.write("X", 1);
	corrupt_page.close();
	{
		zstfs::StagingStore staging(zstfs::Frequency::Daily, calendar, frequency_path, 10003);
		zstfs::BlockBar value = {};
		assert(staging.get(31, time_id, &value).code() == zstfs::ErrorCode::CorruptData);
	}
	RemoveTestDirectory(path);
}

void TestHourlyOrderingAndCanonicalSlots() {
	const std::string path = MakeTestDirectory();
	const zstfs::SymbolId symbol_id = 8;
	{
		MarketFixture fixture(path, "active-hourly", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::History& history = market.history(zstfs::Frequency::Hourly);
		ExpectOk(history.put(BarFor(symbol_id, zstfs::Frequency::Hourly,
			"20260803-1400", 20.0)));
		ExpectOk(history.put(BarFor(symbol_id, zstfs::Frequency::Hourly,
			"20260803-0939", 19.0)));
		zstfs::Bar bar = {};
		ExpectOk(history.get(symbol_id, "20260803-0930", &bar));
		assert(bar.time == "20260803-0930");
		assert(CloseEnough(bar.close, 19.0));
		std::vector<zstfs::Bar> values;
		ExpectOk(history.get(symbol_id, "20260803-0930", "20260803-1400",
			zstfs::AdjustMode::Raw, &values));
		assert(values.size() == 2);
		assert(values[0].time == "20260803-0930");
		assert(values[1].time == "20260803-1400");
		ExpectOk(history.flush());
	}
	RemoveTestDirectory(path);
}

void TestVaultPersistenceMergeAndCorruption() {
	const std::string path = MakeTestDirectory();
	const zstfs::SymbolId corrupt_symbol = 41;
	const zstfs::SymbolId intact_symbol = 42;
	zstfs::Calendar calendar("CNA");
	{
		// This fixture uses VaultStore directly to exercise its persistent format.
		// Market::sync publishes the completed internal write as a valid generation
		// before the next Market open verifies and consumes it.
		MarketFixture fixture(path, "vault-test", "CNA");
		zstfs::Market& bootstrap = fixture.market();
		{
			zstfs::VaultStore vault(zstfs::Frequency::Daily, calendar,
				MarketPath(path, "vault-test") + "/daily", 1001);
			IngestVaultBar(&vault, calendar, corrupt_symbol, "20260805", 12.0);
			IngestVaultBar(&vault, calendar, corrupt_symbol, "20260803", 10.0);
			IngestVaultBar(&vault, calendar, corrupt_symbol, "20260804", 11.0);
			IngestVaultBar(&vault, calendar, intact_symbol, "20260803", 20.0);
			zstfs::TimeId time_id = 0;
			ExpectOk(calendar.time_id("20260803", &time_id));
			zstfs::BlockBar bar = {};
			ExpectOk(vault.get(corrupt_symbol, time_id, &bar));
			assert(CloseEnough(bar.close, 10.0));
		}
	}
	{
		MarketFixture fixture(path, "vault-test", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::History& history = market.history(zstfs::Frequency::Daily);
		zstfs::Bar bar = {};
		ExpectOk(history.get(corrupt_symbol, "20260803", &bar));
		assert(CloseEnough(bar.close, 10.0));

		// Active data is newer than Vault data for the same logical key.
		// History returns the newest layer's value without checking lower layers.
		ExpectOk(history.put(BarFor(corrupt_symbol, zstfs::Frequency::Daily,
			"20260803", 30.0)));
		bar = BarFor(corrupt_symbol, zstfs::Frequency::Daily, "20260803", 999.0);
		ExpectOk(history.get(corrupt_symbol, "20260803", &bar));
		assert(CloseEnough(bar.close, 30.0));

		// Once sealed, Staging remains newer than the underlying Vault value.
		ExpectOk(history.put(BarFor(corrupt_symbol, zstfs::Frequency::Daily,
			"20260804", 40.0)));
		ExpectOk(history.seal_before("20260805"));
		bar = BarFor(corrupt_symbol, zstfs::Frequency::Daily, "20260804", 999.0);
		ExpectOk(history.get(corrupt_symbol, "20260804", &bar));
		assert(CloseEnough(bar.close, 40.0));
		std::vector<zstfs::Bar> values;
		std::vector<zstfs::SymbolId> symbols;
		symbols.push_back(intact_symbol);
		symbols.push_back(corrupt_symbol);
		assert(history.get(symbols, "20260803", "20260804",
			zstfs::AdjustMode::Raw, &values).code() == zstfs::ErrorCode::CorruptData);
		assert(values.size() == 3);
		assert(values[0].symbol_id == corrupt_symbol && CloseEnough(values[0].close, 30.0));
		assert(values[1].symbol_id == intact_symbol && CloseEnough(values[1].close, 20.0));
		assert(values[2].symbol_id == corrupt_symbol && CloseEnough(values[2].close, 40.0));
	}

	// Keep only the immutable layer for the corruption phase, so a newer Active
	// or Staging value cannot legitimately mask the damaged Vault target. Publish
	// the intentionally reduced fixture before corrupting a Vault payload in place.
	{
		MarketFixture fixture(path, "vault-test", "CNA");
		zstfs::Market& cleanup = fixture.market();
		std::remove((MarketPath(path, "vault-test") + "/daily/active.data").c_str());
		std::remove((MarketPath(path, "vault-test") + "/daily/staging-index").c_str());
		std::remove((MarketPath(path, "vault-test") + "/daily/staging-pages-0001.seg").c_str());
	}

	// A fresh runtime namespace cannot reuse the prior compressed cache. Corrupt
	// one blob and verify a target get exposes no result while range retains the
	// independently readable symbol in sorted partial output.
	std::fstream corrupt((MarketPath(path, "vault-test") + "/daily/vault-0001.seg").c_str(),
		std::ios::binary | std::ios::in | std::ios::out);
	assert(corrupt);
	corrupt.seekp(0);
	corrupt.write("X", 1);
	corrupt.close();
	{
		MarketFixture fixture(path, "vault-test", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::History& history = market.history(zstfs::Frequency::Daily);
		zstfs::Bar bar = BarFor(corrupt_symbol, zstfs::Frequency::Daily, "20260805", 999.0);
		assert(history.get(corrupt_symbol, "20260805", &bar).code() == zstfs::ErrorCode::CorruptData);
		assert(CloseEnough(bar.close, 999.0));
		std::vector<zstfs::Bar> values;
		std::vector<zstfs::SymbolId> symbols;
		symbols.push_back(corrupt_symbol);
		symbols.push_back(intact_symbol);
		assert(history.get(symbols, "20260803", "20260805",
			zstfs::AdjustMode::Raw, &values).code() == zstfs::ErrorCode::CorruptData);
		assert(values.size() == 3);
		assert(values[0].symbol_id == corrupt_symbol && CloseEnough(values[0].close, 10.0));
		assert(values[1].symbol_id == intact_symbol && CloseEnough(values[1].close, 20.0));
		assert(values[2].symbol_id == corrupt_symbol && CloseEnough(values[2].close, 11.0));
	}
	RemoveTestDirectory(path);
}

void TestManifestAndActions() {
	const zstfs::SymbolId symbol_id = 73;
	const std::string path = MakeTestDirectory();
	{
		MarketFixture fixture(path, "manifest-actions", "CNA");
		zstfs::Market& market = fixture.market();
		ExpectOk(market.status());
		zstfs::History& history = market.history(zstfs::Frequency::Daily);
		ExpectOk(history.put(BarFor(symbol_id, zstfs::Frequency::Daily, "20260803", 100.0)));
		ExpectOk(history.put(BarFor(symbol_id, zstfs::Frequency::Daily, "20260804", 60.0)));
		ExpectOk(history.put(MissingBar(symbol_id, zstfs::Frequency::Daily, "20260805")));

		zstfs::Action split = {};
		split.external_event_key = "provider-a:split:20260804:73";
		split.symbol_id = symbol_id;
		split.effective_date = "20260804";
		split.type = zstfs::ActionType::Split;
		split.factor = 2.0;
		ExpectOk(market.actions().upsert(split));

		zstfs::Action dividend = {};
		dividend.external_event_key = "provider-a:cash-dividend:20260805:73";
		dividend.symbol_id = symbol_id;
		dividend.effective_date = "20260805";
		dividend.type = zstfs::ActionType::CashDividend;
		dividend.cash_value = 5.0;
		ExpectOk(market.actions().upsert(dividend));

		std::ofstream temporary((MarketPath(path, "manifest-actions") + "/daily/orphan.tmp-page").c_str());
		temporary << "unpublished";
	}
	{
		MarketFixture fixture(path, "manifest-actions", "CNA");
		zstfs::Market& market = fixture.market();
		ExpectOk(market.status());
		std::vector<zstfs::Action> actions;
		ExpectOk(market.actions().get(symbol_id, "20260803", "20260805", &actions));
		assert(actions.size() == 2);
		assert(actions[0].id < actions[1].id);

		zstfs::History& history = market.history(zstfs::Frequency::Daily);
		std::vector<zstfs::Bar> values;
		ExpectOk(history.get(symbol_id, "20260803", "20260803",
			zstfs::AdjustMode::Raw, &values));
		assert(values.size() == 1 && CloseEnough(values[0].close, 100.0));

		// ---- QFQ (前复权): apply actions with effective_date > bar time ----
		// 20260803 (pre-split): split + dividend both after, both apply
		//   split ratio: 1/2 = 0.5
		//   dividend ratio (ref=100): (100-5)/100 = 0.95
		//   combined: 0.5 * 0.95 = 0.475
		//   close: 100 * 0.475 = 47.5
		//   volume: 100 * 2 = 200
		ExpectOk(history.get(symbol_id, "20260803", "20260803",
			zstfs::AdjustMode::QFQ, &values));
		assert(values.size() == 1 && CloseEnough(values[0].close, 47.5) && values[0].volume == 200.0);
		// 20260804 (ex-date): only dividend after; split same-day, not applied
		//   dividend ratio (ref=60): (60-5)/60 = 55/60
		//   close: 60 * 55/60 = 55
		//   volume: 100 (unchanged)
		ExpectOk(history.get(symbol_id, "20260804", "20260804",
			zstfs::AdjustMode::QFQ, &values));
		assert(values.size() == 1 && CloseEnough(values[0].close, 55.0) && values[0].volume == 100.0);

		zstfs::Action corrected_split = actions[0];
		corrected_split.factor = 4.0;
		ExpectOk(market.actions().upsert(corrected_split));

		// ---- QFQ after split factor correction (factor=4) ----
		// 20260803: split ratio 1/4, dividend ratio 0.95
		//   close: 100 * 0.25 * 0.95 = 23.75
		//   volume: 100 * 4 = 400
		ExpectOk(history.get(symbol_id, "20260803", "20260803",
			zstfs::AdjustMode::QFQ, &values));
		assert(values.size() == 1 && CloseEnough(values[0].close, 23.75) && values[0].volume == 400.0);

		// ---- HFQ (后复权): apply actions with effective_date <= bar time ----
		// 20260803 (pre-split): no action before or on the day
		//   close: 100, volume: 100
		ExpectOk(history.get(symbol_id, "20260803", "20260803",
			zstfs::AdjustMode::HFQ, &values));
		assert(values.size() == 1 && values[0].close == 100.0 && values[0].volume == 100.0);
		// 20260804 (split ex-date)
		//   close: 60 * 4 = 240
		//   volume: 100 / 4 = 25
		ExpectOk(history.get(symbol_id, "20260804", "20260804",
			zstfs::AdjustMode::HFQ, &values));
		assert(values.size() == 1 && values[0].close == 240.0 && values[0].volume == 25.0);

		// missing bar: state is preserved regardless of adjust mode
		ExpectOk(history.get(symbol_id, "20260805", "20260805",
			zstfs::AdjustMode::QFQ, &values));
		assert(values.size() == 1 && values[0].state == zstfs::BarState::Missing &&
			values[0].close == 0.0);
	}
	RemoveTestDirectory(path);
}

// Verify QFQ / HFQ batch adjustment with multiple actions across many days.
// Tests the O(n_bars + n_actions) fast path (adjust_range) end-to-end.
void TestActionsBatchAdjust()
{
	const zstfs::SymbolId sid = 80;
	const std::string path = MakeTestDirectory();
	{
		MarketFixture fixture(path, "batch-adjust", "CNA");
		zstfs::Market &market = fixture.market();
		ExpectOk(market.status());
		zstfs::History &history = market.history(zstfs::Frequency::Daily);

		// 10 trading days, all at close=100 for easy verification:
		//   day 0: 0803 (Mon) — before any action
		//   day 1: 0804 (Tue)
		//   day 2: 0805 (Wed) — stock_dividend ex-date (10送5, factor=1.5)
		//   day 3: 0806 (Thu)
		//   day 4: 0807 (Fri)
		//   day 5: 0810 (Mon) — cash_dividend ex-date (cash=1.0)
		//   day 6: 0811 (Tue)
		//   day 7: 0812 (Wed) — split ex-date (1拆2, factor=2.0)
		//   day 8: 0813 (Thu)
		//   day 9: 0814 (Fri)
		const char *days[] = {
			"20260803", "20260804", "20260805", "20260806", "20260807",
			"20260810", "20260811", "20260812", "20260813", "20260814"
		};
		for (int i = 0; i < 10; ++i)
			ExpectOk(history.put(BarFor(sid, zstfs::Frequency::Daily, days[i], 100.0)));

		zstfs::Action a1 = {};
		a1.external_event_key = "test:sd:0805";
		a1.symbol_id = sid;
		a1.effective_date = "20260805";
		a1.type = zstfs::ActionType::StockDividend;
		a1.factor = 1.5;
		ExpectOk(market.actions().upsert(a1));

		zstfs::Action a2 = {};
		a2.external_event_key = "test:cd:0810";
		a2.symbol_id = sid;
		a2.effective_date = "20260810";
		a2.type = zstfs::ActionType::CashDividend;
		a2.cash_value = 1.0;
		ExpectOk(market.actions().upsert(a2));

		zstfs::Action a3 = {};
		a3.external_event_key = "test:sp:0812";
		a3.symbol_id = sid;
		a3.effective_date = "20260812";
		a3.type = zstfs::ActionType::Split;
		a3.factor = 2.0;
		ExpectOk(market.actions().upsert(a3));

		std::vector<zstfs::Bar> values;

		// ---- Raw ----
		ExpectOk(history.get(sid, "20260803", "20260814",
			zstfs::AdjustMode::Raw, &values));
		assert(values.size() == 10);
		for (size_t i = 0; i < values.size(); ++i)
			assert(CloseEnough(values[i].close, 100.0));

		// QFQ
		ExpectOk(history.get(sid, "20260803", "20260814",
			zstfs::AdjustMode::QFQ, &values));
		assert(values.size() == 10);
		// days 0-1: all three actions applied
		assert(CloseEnough(values[0].close, 100.0 / 2.0 * 99.0 / 100.0 / 1.5));
		assert(CloseEnough(values[1].close, 100.0 / 2.0 * 99.0 / 100.0 / 1.5));
		assert(CloseEnough(values[0].volume, 100.0 * 1.5 * 2.0));
		// days 2-4: cash_div + split (stock_div on same day, not applied)
		assert(CloseEnough(values[2].close, 100.0 / 2.0 * 99.0 / 100.0));
		assert(CloseEnough(values[3].close, 100.0 / 2.0 * 99.0 / 100.0));
		assert(CloseEnough(values[4].close, 100.0 / 2.0 * 99.0 / 100.0));
		assert(CloseEnough(values[2].volume, 100.0 * 2.0));
		// days 5-6: split only (cash_div on same day, not applied)
		assert(CloseEnough(values[5].close, 100.0 / 2.0));
		assert(CloseEnough(values[6].close, 100.0 / 2.0));
		assert(CloseEnough(values[5].volume, 100.0 * 2.0));
		// days 7-9: no actions after
		assert(CloseEnough(values[7].close, 100.0));
		assert(CloseEnough(values[8].close, 100.0));
		assert(CloseEnough(values[9].close, 100.0));
		assert(CloseEnough(values[7].volume, 100.0));

		// HFQ
		ExpectOk(history.get(sid, "20260803", "20260814",
			zstfs::AdjustMode::HFQ, &values));
		assert(values.size() == 10);
		// days 0-1
		assert(CloseEnough(values[0].close, 100.0));
		assert(CloseEnough(values[1].close, 100.0));
		assert(CloseEnough(values[0].volume, 100.0));
		// days 2-4: stock_div applied
		assert(CloseEnough(values[2].close, 100.0 * 1.5));
		assert(CloseEnough(values[3].close, 100.0 * 1.5));
		assert(CloseEnough(values[4].close, 100.0 * 1.5));
		assert(CloseEnough(values[2].volume, 100.0 / 1.5));
		// days 5-6: + cash_div
		assert(CloseEnough(values[5].close, 100.0 * 1.5 * 100.0 / 99.0));
		assert(CloseEnough(values[6].close, 100.0 * 1.5 * 100.0 / 99.0));
		assert(CloseEnough(values[5].volume, 100.0 / 1.5));
		// days 7-9: + split
		assert(CloseEnough(values[7].close, 100.0 * 1.5 * 100.0 / 99.0 * 2.0));
		assert(CloseEnough(values[8].close, 100.0 * 1.5 * 100.0 / 99.0 * 2.0));
		assert(CloseEnough(values[9].close, 100.0 * 1.5 * 100.0 / 99.0 * 2.0));
		assert(CloseEnough(values[7].volume, 100.0 / 1.5 / 2.0));
	}
	RemoveTestDirectory(path);
}

// Creates one block that crosses the cutoff and an unrelated newer Vault block.
// The fixture verifies that the compactor retains the cutoff block intact rather
// than treating individual bar times as a coarse retention boundary.
void PopulateCompactionFixture(const std::string& path) {
	const zstfs::SymbolId symbol_id = 61;
	MarketFixture fixture(path, "compaction-test", "CNA");
	zstfs::Market& bootstrap = fixture.market();
	ExpectOk(bootstrap.status());
	zstfs::Calendar calendar("CNA");
	zstfs::TimeId block_id = 0;
	zstfs::BlockOff first_offset = 0;
	ExpectOk(calendar.block_offset(zstfs::Frequency::Daily, "20260803", &block_id, &first_offset));
	zstfs::BlockOff position_count = 0;
	ExpectOk(calendar.block_length(zstfs::Frequency::Daily, block_id, &position_count));
	zstfs::StockTimeBlock staged = {};
	staged.key = {symbol_id, block_id};
	staged.day_presence = 0;
	staged.positions.assign(position_count, zstfs::BlockBar{zstfs::BarState::Missing, 0, 0, 0, 0, 0});
	std::vector<zstfs::ActiveBar> staged_bars;
	const zstfs::Bar bars[] = {
		BarFor(symbol_id, zstfs::Frequency::Daily, "20260803", 10.0),
		MissingBar(symbol_id, zstfs::Frequency::Daily, "20260804"),
		BarFor(symbol_id, zstfs::Frequency::Daily, "20260806", 20.0)
	};
	for (size_t i = 0; i < sizeof(bars) / sizeof(bars[0]); ++i) {
		zstfs::TimeId time_id = 0;
		zstfs::BlockOff offset = 0;
		ExpectOk(calendar.block_offset(zstfs::Frequency::Daily, bars[i].time,
			&block_id, &offset));
		ExpectOk(calendar.time_id(bars[i].time, &time_id));
		staged.positions[offset] = {bars[i].state, bars[i].open, bars[i].high, bars[i].low,
			bars[i].close, bars[i].volume};
		staged.day_presence |= static_cast<uint64_t>(1) << (zstfs::time_day(time_id) -
			zstfs::time_day(staged.key.time_block_id));
		staged_bars.push_back({symbol_id, time_id, staged.positions[offset]});
	}
	{
		zstfs::StagingStore staging(zstfs::Frequency::Daily, calendar,
			MarketPath(path, "compaction-test") + "/daily", 20004);
		ExpectOk(staging.accept(std::vector<zstfs::StockTimeBlock>(1, staged)));
		zstfs::VaultStore vault(zstfs::Frequency::Daily, calendar,
			MarketPath(path, "compaction-test") + "/daily", 991);
		IngestVaultBar(&vault, calendar, symbol_id, "20270105", 50.0f);
	}
}

bool HasBackupDirectory(const std::string& path, const std::string& prefix) {
	DIR* directory = opendir(path.c_str());
	assert(directory != NULL);
	bool found = false;
	for (dirent* entry = readdir(directory); entry != NULL; entry = readdir(directory)) {
		const std::string name(entry->d_name);
		if (name.compare(0, prefix.size(), prefix) == 0) {
			struct stat metadata = {};
			const std::string candidate = path + "/" + name;
			found = stat(candidate.c_str(), &metadata) == 0 && S_ISDIR(metadata.st_mode);
			if (found) {
				break;
			}
		}
	}
	closedir(directory);
	return found;
}

void TestOfflineVaultCompaction() {
	const std::string path = MakeTestDirectory();
	const std::string duplicate_path = MakeTestDirectory();
	const zstfs::SymbolId symbol_id = 61;
	PopulateCompactionFixture(path);
	PopulateCompactionFixture(duplicate_path);
	zstfs::Calendar calendar("CNA");
	const std::string frequency_path = MarketPath(path, "compaction-test") + "/daily";
	std::map<std::pair<zstfs::SymbolId, zstfs::TimeId>, std::vector<uint8_t> > original_frames;
	{
		zstfs::StagingStore staging(zstfs::Frequency::Daily, calendar, frequency_path, 20005);
		zstfs::VaultStore vault(zstfs::Frequency::Daily, calendar, frequency_path, 992);
		std::vector<zstfs::StockTimeBlock> blocks;
		std::vector<zstfs::ActiveBar> bars;
		std::vector<std::vector<uint8_t> > frames;
		ExpectOk(staging.snapshot(&blocks, &bars, &frames));
		assert(blocks.size() == frames.size());
		for (size_t i = 0; i < blocks.size(); ++i) {
			assert(original_frames.insert(std::make_pair(
				std::make_pair(blocks[i].key.symbol_id, blocks[i].key.time_block_id), frames[i])).second);
		}
		ExpectOk(vault.snapshot(&blocks, &bars, &frames));
		assert(blocks.size() == frames.size());
		for (size_t i = 0; i < blocks.size(); ++i) {
			assert(original_frames.insert(std::make_pair(
				std::make_pair(blocks[i].key.symbol_id, blocks[i].key.time_block_id), frames[i])).second);
		}
	}
	zstfs::VaultCompactionStats stats = {};
	zstfs::VaultCompactionStats duplicate_stats = {};
	const std::string config_file = WriteTestConfig(path, "compaction-test", "CNA");
	const std::string dup_config_file = WriteTestConfig(duplicate_path, "compaction-test", "CNA");
	ExpectOk(zstfs::CompactVault(config_file, "compaction-test", zstfs::Frequency::Daily, "20260805", &stats));
	ExpectOk(zstfs::CompactVault(dup_config_file, "compaction-test", zstfs::Frequency::Daily, "20260805",
		&duplicate_stats));
	assert(stats.input_blocks >= 2);
	// Compaction preserves complete BarBlockFrame ownership and never splits
	// the cutoff block, so it cannot create an extra partial output block.
	assert(stats.output_blocks >= 2);
	assert(stats.temporary_bytes > 0 && stats.io_bytes > stats.temporary_bytes);
	assert(stats.input_blocks == duplicate_stats.input_blocks);
	assert(stats.output_blocks == duplicate_stats.output_blocks);
	assert(stats.temporary_bytes == duplicate_stats.temporary_bytes);
	assert(stats.io_bytes == duplicate_stats.io_bytes);
	assert(HasBackupDirectory(MarketPath(path, "compaction-test") + "/daily", "vault."));
	assert(HasBackupDirectory(MarketPath(path, "compaction-test") + "/daily", "staging."));
	{
		zstfs::VaultStore vault(zstfs::Frequency::Daily, calendar, frequency_path, 993);
		std::vector<zstfs::StockTimeBlock> blocks;
		std::vector<zstfs::ActiveBar> bars;
		std::vector<std::vector<uint8_t> > frames;
		ExpectOk(vault.snapshot(&blocks, &bars, &frames));
		assert(blocks.size() == frames.size());
		for (size_t i = 0; i < blocks.size(); ++i) {
			const std::pair<zstfs::SymbolId, zstfs::TimeId> key(
				blocks[i].key.symbol_id, blocks[i].key.time_block_id);
			std::map<std::pair<zstfs::SymbolId, zstfs::TimeId>, std::vector<uint8_t> >::const_iterator original =
				original_frames.find(key);
			assert(original != original_frames.end());
			assert(frames[i] == original->second);
		}
	}
	{
		MarketFixture fixture(path, "compaction-test", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::History& history = market.history(zstfs::Frequency::Daily);
		zstfs::Bar bar = {};
		ExpectOk(history.get(symbol_id, "20260803", &bar));
		assert(CloseEnough(bar.close, 10.0));
		// After compaction, explicit Missing bars are treated as unfilled
		// positions (same as staging layer semantics).
		assert(history.get(symbol_id, "20260804", &bar).code() == zstfs::ErrorCode::NotFound);
		ExpectOk(history.get(symbol_id, "20260806", &bar));
		assert(CloseEnough(bar.close, 20.0));
		ExpectOk(history.get(symbol_id, "20270105", &bar));
		assert(CloseEnough(bar.close, 50.0));
	}
	zstfs::VaultCompactionStats second_stats = {};
	ExpectOk(zstfs::CompactVault(config_file, "compaction-test", zstfs::Frequency::Daily, "20270105", &second_stats));
	{
		zstfs::VaultStore vault(zstfs::Frequency::Daily, calendar, frequency_path, 994);
		std::vector<zstfs::StockTimeBlock> blocks;
		std::vector<zstfs::ActiveBar> bars;
		std::vector<std::vector<uint8_t> > frames;
		ExpectOk(vault.snapshot(&blocks, &bars, &frames));
		assert(blocks.size() == original_frames.size());
		assert(blocks.size() == frames.size());
		for (size_t i = 0; i < blocks.size(); ++i) {
			const std::pair<zstfs::SymbolId, zstfs::TimeId> key(
				blocks[i].key.symbol_id, blocks[i].key.time_block_id);
			std::map<std::pair<zstfs::SymbolId, zstfs::TimeId>, std::vector<uint8_t> >::const_iterator original =
				original_frames.find(key);
			assert(original != original_frames.end());
			assert(frames[i] == original->second);
		}
	}
	RemoveTestDirectory(path);
	RemoveTestDirectory(duplicate_path);
}

void TestSymbolUpsertAndBatch() {
	const std::string path = MakeTestDirectory();
	{
		MarketFixture fixture(path, "sym-test", "CNA");
		zstfs::Market& market = fixture.market();
		zstfs::Symbols& syms = market.symbols();

		// --- Upsert insert path ---
		zstfs::Symbol s1 = {};
		s1.code = "000001";
		s1.name = "Ping An Bank";
		s1.security_type = "stock";
		s1.industry = "finance";
		s1.list_date = "19910403";
		s1.state = zstfs::SymbolState::Active;
		zstfs::SymbolId id1 = 0;
		bool updated = false;
		ExpectOk(syms.upsert(s1, &id1, &updated));
		assert(updated);
		assert(id1 != zstfs::kInvalidSymbolId);

		// --- Upsert no-op when identical ---
		zstfs::Symbol s1b = s1;
		bool updated2 = true;
		zstfs::SymbolId id1b = 0;
		ExpectOk(syms.upsert(s1b, &id1b, &updated2));
		assert(!updated2);
		assert(id1b == id1);

		// --- Upsert update path (field change) ---
		zstfs::Symbol s1c = s1;
		s1c.name = "Ping An Bank Co., Ltd.";
		bool updated3 = false;
		ExpectOk(syms.upsert(s1c, NULL, &updated3));
		assert(updated3);
		zstfs::Symbol fetched = {};
		ExpectOk(syms.get(id1, &fetched));
		assert(fetched.name == "Ping An Bank Co., Ltd.");

		// --- Add second symbol for batch tests ---
		zstfs::Symbol s2 = {};
		s2.code = "000002";
		s2.name = "Vanke";
		s2.security_type = "stock";
		s2.industry = "realestate";
		s2.state = zstfs::SymbolState::Active;
		zstfs::SymbolId id2 = 0;
		ExpectOk(syms.add(s2, &id2));
		assert(id2 != id1);

		// --- Batch: no changes means no write ---
		ExpectOk(syms.begin_batch());
		bool batch_changed = true;
		ExpectOk(syms.commit_batch(&batch_changed));
		assert(!batch_changed);

		// --- Batch: multiple upserts, only one commit ---
		ExpectOk(syms.begin_batch());
		zstfs::Symbol s3 = {};
		s3.code = "000003";
		s3.name = "New Stock";
		s3.state = zstfs::SymbolState::Active;
		bool b_up1 = false;
		ExpectOk(syms.upsert(s3, NULL, &b_up1));
		assert(b_up1);

		// Update s1 name again (second change in same batch)
		zstfs::Symbol s1d = s1c;
		s1d.name = "PAB";
		bool b_up2 = false;
		ExpectOk(syms.upsert(s1d, NULL, &b_up2));
		assert(b_up2);

		// Upsert with no actual change
		zstfs::Symbol s2dup = s2;
		bool b_up3 = true;
		ExpectOk(syms.upsert(s2dup, NULL, &b_up3));
		assert(!b_up3);

		bool batch_changed2 = false;
		ExpectOk(syms.commit_batch(&batch_changed2));
		assert(batch_changed2);

		// Verify both changes are visible
		zstfs::Symbol f3 = {};
		ExpectOk(syms.find("000003", &f3));
		assert(f3.name == "New Stock");
		zstfs::Symbol f1 = {};
		ExpectOk(syms.find("000001", &f1));
		assert(f1.name == "PAB");

		// --- Batch abort rolls back in-memory state ---
		size_t count_before = 0;
		std::vector<zstfs::Symbol> list_before;
		ExpectOk(syms.list(&list_before));
		count_before = list_before.size();

		ExpectOk(syms.begin_batch());
		zstfs::Symbol s4 = {};
		s4.code = "000004";
		s4.name = "To Be Aborted";
		s4.state = zstfs::SymbolState::Active;
		ExpectOk(syms.upsert(s4, NULL, NULL));
		// Visible inside the batch
		zstfs::Symbol f4 = {};
		ExpectOk(syms.find("000004", &f4));
		assert(f4.name == "To Be Aborted");

		ExpectOk(syms.abort_batch());
		// No longer visible after abort
		assert(syms.find("000004", &f4).code() == zstfs::ErrorCode::NotFound);
		std::vector<zstfs::Symbol> list_after;
		ExpectOk(syms.list(&list_after));
		assert(list_after.size() == count_before);

		// --- Nested batch rejected ---
		ExpectOk(syms.begin_batch());
		assert(syms.begin_batch().code() == zstfs::ErrorCode::Conflict);
		ExpectOk(syms.abort_batch());

		// --- Remove: idempotent (second remove is no-op) ---
		ExpectOk(syms.remove(id2));
		zstfs::Symbol f2 = {};
		ExpectOk(syms.get(id2, &f2));
		assert(f2.state == zstfs::SymbolState::Retired);
		ExpectOk(syms.remove(id2));  // no-op, already retired
	}
	// Restart and verify persistence
	{
		MarketFixture fixture(path, "sym-test", "CNA");
		zstfs::Symbols& syms = fixture.market().symbols();
		zstfs::Symbol f1 = {};
		ExpectOk(syms.find("000001", &f1));
		assert(f1.name == "PAB");
		zstfs::Symbol f3 = {};
		ExpectOk(syms.find("000003", &f3));
		assert(f3.name == "New Stock");
		zstfs::Symbol f2 = {};
		ExpectOk(syms.find("000002", &f2));
		assert(f2.state == zstfs::SymbolState::Retired);
		// Aborted symbol was never persisted
		assert(syms.find("000004", &f2).code() == zstfs::ErrorCode::NotFound);
	}
	RemoveTestDirectory(path);
}

void TestActionsIgniterFlush() {
	const std::string path = MakeTestDirectory();
	{
		zstfs::Igniter igniter;
		zstfs::Actions actions(path + "/actions.bin", &igniter, 1);
		ExpectOk(actions.status());

		zstfs::Action action = {};
		action.external_event_key = "test:event:1";
		action.symbol_id = 1;
		action.effective_date = "20260101";
		action.type = zstfs::ActionType::CashDividend;
		action.factor = 1.0;
		action.cash_value = 0.5;
		ExpectOk(actions.upsert(action));

		std::this_thread::sleep_for(std::chrono::seconds(2));

		// after Igniter fires, data should have been flushed; reload to verify
		zstfs::Actions reloaded(path + "/actions.bin");
		ExpectOk(reloaded.status());
		std::vector<zstfs::Action> out;
		ExpectOk(reloaded.get(1, "20260101", "20260101", &out));
		assert(out.size() == 1);
		assert(out[0].cash_value == 0.5);
	}
	RemoveTestDirectory(path);
}

}  // namespace

int main() {
	TestDailyWriteReadAndRecovery();
	TestAutomaticFlush();
	TestStagingBatchAndIndexRecovery();
	TestHourlyOrderingAndCanonicalSlots();
	TestVaultPersistenceMergeAndCorruption();
	TestManifestAndActions();
	TestActionsBatchAdjust();
	TestOfflineVaultCompaction();
	TestSymbolUpsertAndBatch();
	TestActionsIgniterFlush();
	return 0;
}
