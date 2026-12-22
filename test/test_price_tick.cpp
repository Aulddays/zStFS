// test_price_tick.cpp
//
// Tests price_tick config parsing: scalar/group forms, tick -> decimal
// precision reduction, and rejection of unsupported tick values.

#include <assert.h>
#include <stdio.h>

#include <fstream>
#include <map>
#include <string>

#include "../daemon/config.h"

using zstfsd::DaemonConfig;
using zstfsd::LoadDaemonConfig;

static const char *kConfigPath = "/tmp/zstfs-test-daemon.conf";

// Writes a minimal config with one CNA market and the given price_tick body
// (appended inside the market group; empty means no price_tick setting).
static void WriteConfig(const std::string& tick_body)
{
	std::ofstream file(kConfigPath, std::ios::trunc);
	assert(file.good());
	file << "root_path = \"/tmp/zstfs-test-daemon-root\"\n";
	file << "markets: { cna: { schedule = \"CNA\"";
	if (!tick_body.empty())
		file << "; " << tick_body;
	file << " } }\n";
	assert(file.good());
}

static void TestPriceTickConfig()
{
	// No price_tick: no per-market rule is stored; the server default is 3.
	WriteConfig("");
	DaemonConfig absent;
	assert(LoadDaemonConfig(kConfigPath, &absent).ok());
	assert(absent.price_ticks.empty());

	// Scalar form is stored under the "*" fallback key.
	WriteConfig("price_tick = 0.01");
	DaemonConfig scalar;
	assert(LoadDaemonConfig(kConfigPath, &scalar).ok());
	assert(scalar.price_ticks.size() == 1);
	assert(scalar.price_ticks["cna"].size() == 1);
	assert(scalar.price_ticks["cna"]["*"] == 2);

	// Group form: "*" is the fallback, keys select security_type.
	WriteConfig("price_tick: { * = 0.01; etf = 0.001; stock = 0.01 }");
	DaemonConfig group;
	assert(LoadDaemonConfig(kConfigPath, &group).ok());
	const std::map<std::string, int>& group_map = group.price_ticks["cna"];
	assert(group_map.size() == 3);
	assert(group_map.at("*") == 2);
	assert(group_map.at("etf") == 3);
	assert(group_map.at("stock") == 2);

	// Only 0.01/0.001 are accepted, in both scalar and group entries.
	WriteConfig("price_tick = 0.05");
	DaemonConfig bad_scalar;
	assert(!LoadDaemonConfig(kConfigPath, &bad_scalar).ok());

	WriteConfig("price_tick: { etf = 0.001; * = 0.1 }");
	DaemonConfig bad_group;
	assert(!LoadDaemonConfig(kConfigPath, &bad_group).ok());
}

int main()
{
	TestPriceTickConfig();
	std::remove(kConfigPath);
	return 0;
}
