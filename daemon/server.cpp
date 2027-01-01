// daemon/server.cpp
//
// Implements the daemon's small HTTP transport and its serial request worker.
// The wire protocol uses ordinary HTTP and the repository's nlohmann-json
// header; all storage access remains in libzstfs.

#define ASIO_STANDALONE

#include "server.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <map>
#include <malloc.h>
#include <sstream>
#include <stdexcept>
#include <utility>

#include <signal.h>
#include <sys/time.h>

#include "asio.hpp"
#include "json_out.h"
#include "nlohmann-json/json.hpp"
#include "../libzstfs/common.h"
#include <zstfs/pe_log.h>

namespace zstfsd {
namespace {

using nlohmann::json;

// Total requests processed since start.
static std::atomic<uint64_t> g_request_count{0};

// Idle mem-trim parameters. Trigger mem-trim every kTrimRequestThreshold
// request and when no new request came for kTrimIntervalSeconds.
static const int kTrimIntervalSeconds = 5;
static const uint64_t kTrimRequestThreshold = 5000;

HttpResponse OkJson(const std::string& body) {
	HttpResponse response = {200, "application/json", body};
	return response;
}

HttpResponse ErrorResponse(int code, const std::string& message) {
	JsonOut out(64 + message.size());
	out.put("{\"error\":");
	out.put_str(message);
	out.put_char('}');
	HttpResponse response = {code, "application/json", out.str()};
	return response;
}

// Helper that logs an error-level message and returns the corresponding HTTP error response.
// Used so every 4xx/5xx we return is also visible in the daemon's error log.
HttpResponse LoggedError(int code, const std::string &message)
{
	PELOG_LOG((PLV_ERROR, "HTTP %d: %s\n", code, message.c_str()));
	return ErrorResponse(code, message);
}

int StatusCode(const zstfs::Status& status) {
	if (status.ok()) return 200;
	switch (status.code()) {
	case zstfs::ErrorCode::InvalidArgument: return 400;
	case zstfs::ErrorCode::NotFound: return 404;
	case zstfs::ErrorCode::AlreadyPresent:
	case zstfs::ErrorCode::Conflict: return 409;
	case zstfs::ErrorCode::CorruptData:
	case zstfs::ErrorCode::IoError: return 500;
	case zstfs::ErrorCode::NotImplemented: return 501;
	case zstfs::ErrorCode::Ok: return 200;
	}
	return 500;
}

// Converts a library Status to an HTTP error response and logs it.
// 4xx errors log at WARNING level (client error), 5xx at ERROR level (server fault).
HttpResponse StatusError(const zstfs::Status& status)
{
	int code = StatusCode(status);
	if (code >= 500)
		PELOG_LOG((PLV_ERROR, "library error: %s\n", status.message().c_str()));
	else
		PELOG_LOG((PLV_WARNING, "client error %d: %s\n", code, status.message().c_str()));
	return ErrorResponse(code, status.message());
}

std::string UrlDecode(const std::string& value) {
	std::string result;
	for (size_t i = 0; i < value.size(); ++i) {
		if (value[i] == '%' && i + 2 < value.size()) {
			char* end = NULL;
			const std::string hex = value.substr(i + 1, 2);
			long number = std::strtol(hex.c_str(), &end, 16);
			if (*end == '\0') {
				result += static_cast<char>(number);
				i += 2;
				continue;
			}
		}
		result += value[i] == '+' ? ' ' : value[i];
	}
	return result;
}

std::map<std::string, std::string> Query(const std::string& target) {
	std::map<std::string, std::string> result;
	const size_t question = target.find('?');
	if (question == std::string::npos) return result;
	std::string query = target.substr(question + 1);
	while (!query.empty()) {
		size_t ampersand = query.find('&');
		std::string item = query.substr(0, ampersand);
		size_t equal = item.find('=');
		if (equal == std::string::npos) {
			result[UrlDecode(item)] = "";
		} else {
			result[UrlDecode(item.substr(0, equal))] =
				UrlDecode(item.substr(equal + 1));
		}
		if (ampersand == std::string::npos) break;
		query.erase(0, ampersand + 1);
	}
	return result;
}

std::vector<std::string> PathParts(const std::string& target) {
	const size_t question = target.find('?');
	const std::string path = target.substr(0, question);
	std::vector<std::string> parts;
	size_t begin = 0;
	while (begin < path.size()) {
		while (begin < path.size() && path[begin] == '/') ++begin;
		if (begin == path.size()) break;
		size_t end = path.find('/', begin);
		if (end == std::string::npos) end = path.size();
		parts.push_back(UrlDecode(path.substr(begin, end - begin)));
		begin = end;
	}
	return parts;
}

bool Number(const std::string& value, double* output) {
	char* end = NULL;
	errno = 0;
	const double parsed = std::strtod(value.c_str(), &end);
	if (end == value.c_str() || *end != '\0' || errno == ERANGE) return false;
	*output = parsed;
	return true;
}

bool Integer(const std::string& value, uint32_t* output) {
	char* end = NULL;
	errno = 0;
	unsigned long parsed = std::strtoul(value.c_str(), &end, 10);
	if (end == value.c_str() || *end != '\0' || errno == ERANGE || parsed > 0xffffffffUL) {
		return false;
	}
	*output = static_cast<uint32_t>(parsed);
	return true;
}

bool JsonString(const std::string& object, const std::string& key, std::string* output) {
	const std::string needle = "\"" + key + "\"";
	size_t position = object.find(needle);
	if (position == std::string::npos) return false;
	position = object.find(':', position + needle.size());
	if (position == std::string::npos) return false;
	++position;
	while (position < object.size() && (object[position] == ' ' || object[position] == '\t')) ++position;
	if (position == object.size() || object[position] != '"') return false;
	++position;
	std::string value;
	bool escaped = false;
	for (; position < object.size(); ++position) {
		const char c = object[position];
		if (escaped) {
			switch (c) {
			case 'n': value += '\n'; break;
			case 'r': value += '\r'; break;
			case 't': value += '\t'; break;
			default: value += c; break;
			}
			escaped = false;
		} else if (c == '\\') {
			escaped = true;
		} else if (c == '"') {
			*output = value;
			return true;
		} else {
			value += c;
		}
	}
	return false;
}

bool JsonToken(const std::string& object, const std::string& key, std::string* output) {
	const std::string needle = "\"" + key + "\"";
	size_t position = object.find(needle);
	if (position == std::string::npos) return false;
	position = object.find(':', position + needle.size());
	if (position == std::string::npos) return false;
	++position;
	while (position < object.size() && (object[position] == ' ' || object[position] == '\t')) ++position;
	size_t end = position;
	while (end < object.size() && object[end] != ',' && object[end] != '}') ++end;
	*output = object.substr(position, end - position);
	while (!output->empty() && ((*output)[output->size() - 1] == ' ' || (*output)[output->size() - 1] == '\t')) {
		output->erase(output->size() - 1);
	}
	return !output->empty();
}

std::vector<std::string> JsonObjects(const std::string& body) {
	std::vector<std::string> result;
	int depth = 0;
	size_t begin = std::string::npos;
	bool quoted = false;
	bool escaped = false;
	for (size_t i = 0; i < body.size(); ++i) {
		const char c = body[i];
		if (quoted) {
			if (escaped) escaped = false;
			else if (c == '\\') escaped = true;
			else if (c == '"') quoted = false;
			continue;
		}
		if (c == '"') quoted = true;
		else if (c == '{') {
			if (depth == 0) begin = i;
			++depth;
		} else if (c == '}' && depth > 0) {
			--depth;
			if (depth == 0 && begin != std::string::npos) {
				result.push_back(body.substr(begin, i - begin + 1));
				begin = std::string::npos;
			}
		}
	}
	return result;
}

bool ParseFrequency(const std::string& value, zstfs::Frequency* output) {
	if (value == "daily") *output = zstfs::Frequency::Daily;
	else if (value == "hourly") *output = zstfs::Frequency::Hourly;
	else return false;
	return true;
}

bool ParseAdjust(const std::string& value, zstfs::AdjustMode* output) {
	if (value.empty() || value == "raw") *output = zstfs::AdjustMode::Raw;
	else if (value == "qfq" || value == "forward") *output = zstfs::AdjustMode::QFQ;
	else if (value == "hfq" || value == "backward") *output = zstfs::AdjustMode::HFQ;
	else if (value == "qfq-affine" || value == "qfqa") *output = zstfs::AdjustMode::QFQAffine;
	else if (value == "hfq-affine" || value == "hfqa") *output = zstfs::AdjustMode::HFQAffine;
	else return false;
	return true;
}

bool ParseState(const std::string& value, zstfs::BarState* output) {
	if (value == "normal") *output = zstfs::BarState::Normal;
	else if (value == "not_listed") *output = zstfs::BarState::NotListed;
	else if (value == "delisted") *output = zstfs::BarState::Delisted;
	else if (value == "suspended") *output = zstfs::BarState::Suspended;
	else if (value == "market_closed") *output = zstfs::BarState::MarketClosed;
	else if (value == "missing") *output = zstfs::BarState::Missing;
	else return false;
	return true;
}

// Resolves a symbol reference to its integer id. Accepts either a numeric
// symbol_id or a string code. Returns Ok with *out set on success; the
// caller's error message is set on failure so each endpoint can return a
// consistent description.
zstfs::Status ResolveSymbolId(zstfs::Market *market,
	const std::string &symbol_id_str,
	const std::string &code,
	zstfs::SymbolId *out,
	std::string *error)
{
	if (!symbol_id_str.empty())
	{
		uint32_t parsed = 0;
		if (!Integer(symbol_id_str, &parsed) || parsed == 0)
		{
			*error = "symbol_id is invalid";
			return zstfs::Status::Error(zstfs::ErrorCode::InvalidArgument, *error);
		}
		zstfs::Symbol symbol = {};
		zstfs::Status s = market->symbols().get(parsed, &symbol);
		if (!s.ok()) return s;
		*out = parsed;
		return zstfs::Status::Ok();
	}
	if (!code.empty())
	{
		zstfs::Symbol symbol = {};
		zstfs::Status s = market->symbols().get(code, &symbol);
		if (!s.ok()) return s;
		*out = symbol.id;
		return zstfs::Status::Ok();
	}
	*error = "symbol_id or code is required";
	return zstfs::Status::Error(zstfs::ErrorCode::InvalidArgument, *error);
}

bool ParseBar(const json& object, zstfs::Bar* bar, std::string* error) {
	if (!object.is_object()) {
		*error = "each bar must be a JSON object";
		return false;
	}
	// symbol_id is optional in the parser; callers resolve it together with the
	// "code" field using the market's symbol table. When neither is present,
	// bar->symbol_id stays 0 and the caller reports the error.
	bar->symbol_id = 0;
	if (object.contains("symbol_id"))
	{
		if (!object["symbol_id"].is_number_unsigned())
		{
			*error = "symbol_id must be an unsigned integer";
			PELOG_ERROR_RETURN((PLV_WARNING,
				 "Invalid bar symbol_id: %s\n", object.dump().c_str()), false);
		}
		const uint64_t symbol_id = object["symbol_id"].get<uint64_t>();
		if (symbol_id == 0 || symbol_id > 0xffffffffULL)
		{
			*error = "symbol_id is out of range";
			return false;
		}
		bar->symbol_id = static_cast<zstfs::SymbolId>(symbol_id);
	}
	if (!object.contains("frequency") || !object["frequency"].is_string() ||
			!ParseFrequency(object["frequency"].get<std::string>(), &bar->frequency))
	{
		*error = "frequency must be daily or hourly";
		PELOG_ERROR_RETURN((PLV_WARNING,
				"Invalid bar frequency: %s\n", object.dump().c_str()), false);
	}
	if (!object.contains("time") || !object["time"].is_string() ||
			object["time"].get<std::string>().empty())
	{
		*error = "time is required";
		PELOG_ERROR_RETURN((PLV_WARNING,
				"Invalid bar time missing: %s\n", object.dump().c_str()), false);
	}
	bar->time = object["time"].get<std::string>();
	if (!object.contains("state") || !object["state"].is_string() ||
			!ParseState(object["state"].get<std::string>(), &bar->state))
	{
		*error = "state is invalid";
		PELOG_ERROR_RETURN((PLV_WARNING,
				"Invalid bar states: %s\n", object.dump().c_str()), false);
	}
	if (bar->state != zstfs::BarState::Normal) {
		bar->open = bar->high = bar->low = bar->close = bar->volume = 0.0;
		return true;
	}
	const char* names[] = {"open", "high", "low", "close", "volume"};
	float* values[] = {&bar->open, &bar->high, &bar->low, &bar->close, &bar->volume};
	for (size_t i = 0; i < 5; ++i) {
		if (!object.contains(names[i]) || !object[names[i]].is_number())
		{
			*error = std::string(names[i]) + " must be a number";
			PELOG_ERROR_RETURN((PLV_WARNING,
				 "Invalid bar %s: %s\n", names[i], object.dump().c_str()), false);
		}
		*values[i] = object[names[i]].get<float>();
	}
	return true;
}

bool ParseSymbol(const json& object, zstfs::Symbol* symbol, std::string* error) {
	if (!object.is_object() || !object.contains("code") || !object["code"].is_string() || object["code"].get<std::string>().empty()) {
		*error = "code is required";
		return false;
	}
	// null_value returns the fallback when the key is absent or null, otherwise
	// returns the value. This gives null == absent == default semantics, which
	// matches the full-replace behavior of upsert.
	auto null_value = [&object](const char* key, const std::string& def) -> std::string {
		if (!object.contains(key) || object[key].is_null()) return def;
		return object.value(key, def);
	};
	auto null_num = [&object](const char* key, uint64_t def) -> uint64_t {
		if (!object.contains(key) || object[key].is_null()) return def;
		return object.value(key, def);
	};
	symbol->id = 0;
	symbol->code = object["code"].get<std::string>();
	symbol->name = null_value("name", std::string());
	symbol->security_type = null_value("security_type", std::string());
	symbol->exchange = null_value("exchange", std::string());
	symbol->board = null_value("board", std::string());
	symbol->industry = null_value("industry", std::string());
	symbol->list_date = null_value("list_date", std::string());
	symbol->delist_date = null_value("delist_date", std::string());
	symbol->trade_state = null_value("trade_state", std::string());
	symbol->share_capital = null_num("share_capital", static_cast<uint64_t>(0));
	symbol->tradable_share = null_num("tradable_share", static_cast<uint64_t>(0));
	symbol->state = zstfs::SymbolState::Active;
	if (object.contains("state") && !object["state"].is_null()) {
		if (!object["state"].is_string() || object["state"].get<std::string>() != "active" && object["state"].get<std::string>() != "retired") {
			*error = "state must be active or retired";
			return false;
		}
		if (object["state"].get<std::string>() == "retired") symbol->state = zstfs::SymbolState::Retired;
	}
	return true;
}

bool ParseAction(const json& object, zstfs::Action* action, std::string* error) {
	if (!object.is_object() || !object.contains("external_event_key") || !object["external_event_key"].is_string() || object["external_event_key"].get<std::string>().empty()) {
		*error = "external_event_key is required";
		return false;
	}
	if (!object.contains("effective_date") || !object["effective_date"].is_string()) {
		*error = "effective_date is required";
		return false;
	}
	// symbol_id is optional in the parser; callers resolve it together with the
	// "code" field using the market's symbol table. When neither is present,
	// action->symbol_id stays 0 and the caller reports the error.
	action->symbol_id = 0;
	if (object.contains("symbol_id"))
	{
		if (!object["symbol_id"].is_number_unsigned())
		{
			*error = "symbol_id must be an unsigned integer";
			return false;
		}
		const uint64_t symbol_id = object["symbol_id"].get<uint64_t>();
		if (symbol_id == 0 || symbol_id > 0xffffffffULL)
		{
			*error = "symbol_id is out of range";
			return false;
		}
		action->symbol_id = static_cast<zstfs::SymbolId>(symbol_id);
	}
	action->id = 0;
	action->external_event_key = object["external_event_key"].get<std::string>();
	action->effective_date = object["effective_date"].get<std::string>();
	const std::string type = object.value("type", std::string());
	if (type == "split") action->type = zstfs::ActionType::Split;
	else if (type == "reverse_split") action->type = zstfs::ActionType::ReverseSplit;
	else if (type == "stock_dividend") action->type = zstfs::ActionType::StockDividend;
	else if (type == "cash_dividend") action->type = zstfs::ActionType::CashDividend;
	else if (type == "rights_issue") action->type = zstfs::ActionType::RightsIssue;
	else {
		*error = "type is invalid";
		return false;
	}
	if (!object.contains("factor") || !object["factor"].is_number() || !object.contains("cash_value") || !object["cash_value"].is_number()) {
		*error = "factor and cash_value are required numbers";
		return false;
	}
	action->factor = object["factor"].get<double>();
	action->cash_value = object["cash_value"].get<double>();
	return true;
}

std::string ActionTypeName(zstfs::ActionType type) {
	switch (type) {
	case zstfs::ActionType::Split: return "split";
	case zstfs::ActionType::ReverseSplit: return "reverse_split";
	case zstfs::ActionType::StockDividend: return "stock_dividend";
	case zstfs::ActionType::CashDividend: return "cash_dividend";
	case zstfs::ActionType::RightsIssue: return "rights_issue";
	}
	return "unknown";
}

static void AppendActionJson(JsonOut &out, const zstfs::Action &action)
{
	out.put("{\"external_event_key\":");
	out.put_str(action.external_event_key);
	out.printf(",\"symbol_id\":%u,\"effective_date\":", action.symbol_id);
	out.put_str(action.effective_date);
	out.put(",\"type\":");
	out.put_str(ActionTypeName(action.type));
	out.put(",\"factor\":");
	out.put_float(action.factor);
	out.put(",\"cash_value\":");
	out.put_float(action.cash_value);
	out.put_char('}');
}

std::string FrequencyName(zstfs::Frequency frequency) {
	return frequency == zstfs::Frequency::Daily ? "daily" : "hourly";
}

std::string StateName(zstfs::BarState state) {
	switch (state) {
	case zstfs::BarState::Normal: return "normal";
	case zstfs::BarState::NotListed: return "not_listed";
	case zstfs::BarState::Delisted: return "delisted";
	case zstfs::BarState::Suspended: return "suspended";
	case zstfs::BarState::MarketClosed: return "market_closed";
	case zstfs::BarState::Missing: return "missing";
	}
	return "unknown";
}

static void AppendSymbolJson(JsonOut &out, const zstfs::Symbol &symbol)
{
	out.printf("{\"id\":%u,\"code\":", symbol.id);
	out.put_str(symbol.code);
	out.put(",\"name\":");
	out.put_str(symbol.name);
	out.put(",\"security_type\":");
	out.put_str(symbol.security_type);
	out.put(",\"exchange\":");
	out.put_str(symbol.exchange);
	out.put(",\"board\":");
	out.put_str(symbol.board);
	out.put(",\"industry\":");
	out.put_str(symbol.industry);
	out.put(",\"list_date\":");
	out.put_str(symbol.list_date);
	out.put(",\"delist_date\":");
	out.put_str(symbol.delist_date);
	out.put(",\"trade_state\":");
	out.put_str(symbol.trade_state);
	out.printf(",\"share_capital\":%llu,\"tradable_share\":%llu,\"state\":",
		static_cast<unsigned long long>(symbol.share_capital),
		static_cast<unsigned long long>(symbol.tradable_share));
	out.put_str(symbol.state == zstfs::SymbolState::Active ? "active" : "retired");
	out.put(",\"aliases\":[");
	for (size_t i = 0; i < symbol.aliases.size(); ++i)
	{
		if (i > 0)
			out.put_char(',');
		out.put("{\"code\":");
		out.put_str(symbol.aliases[i].code);
		out.put(",\"begin_date\":");
		out.put_str(symbol.aliases[i].begin_date);
		out.put(",\"end_date\":");
		out.put_str(symbol.aliases[i].end_date);
		out.put_char('}');
	}
	out.put("]}");
}

// Append search hits as a JSON symbol array in ranking order. The wire shape is
// identical to GET .../symbols; SearchResult only supplies the ordered ids.
static void AppendSearchSymbols(JsonOut &out, zstfs::Market *market,
	const std::vector<zstfs::SearchResult> &hits)
{
	out.put_char('[');
	bool first = true;
	for (size_t i = 0; i < hits.size(); ++i)
	{
		zstfs::Symbol symbol = {};
		if (!market->symbols().get(hits[i].symbol_id, &symbol).ok())
			continue;
		if (!first)
			out.put_char(',');
		first = false;
		AppendSymbolJson(out, symbol);
	}
	out.put_char(']');
}

static void AppendBarJson(JsonOut &out, const zstfs::Bar &bar, int price_precision)
{
	out.printf("{\"symbol_id\":%u,\"frequency\":", bar.symbol_id);
	out.put_str(FrequencyName(bar.frequency));
	out.put(",\"time\":");
	out.put_str(bar.time);
	out.put(",\"state\":");
	out.put_str(StateName(bar.state));
	if (bar.state == zstfs::BarState::Normal)
	{
		out.printf(",\"open\":%.*f,\"high\":%.*f,\"low\":%.*f,\"close\":%.*f",
			price_precision, bar.open, price_precision, bar.high,
			price_precision, bar.low, price_precision, bar.close);
		out.put(",\"volume\":");
		out.put_float(bar.volume);
	}
	out.put_char('}');
}

HttpResponse HandleRequest(zstfs::Markets *markets, const DaemonConfig &config,
	HttpRequest &request)
{
	// json_time times json dump by calling timer.mark() on return
	struct JsonTime
	{
		HttpRequest &req;
		explicit JsonTime(HttpRequest &r) : req(r) {}
		~JsonTime() { req.timer.mark("json"); }
	} json_time(request);

	// GET /v1/health
	const std::vector<std::string> parts = PathParts(request.target);
	if (parts.size() == 2 && parts[0] == "v1" && parts[1] == "health" && request.method == "GET")
	{
		request.timer.mark("proc");
		std::string cache_stats = zstfs::CacheStatsJson();
		uint64_t reqs = g_request_count.load(std::memory_order_relaxed);
		JsonOut out(128 + cache_stats.size());
		out.put("{\"status\":\"ok\",\"requests\":");
		out.printf("%llu", (unsigned long long)reqs);
		out.put(",\"cache\":");
		out.put(cache_stats);
		out.put_char('}');
		return OkJson(out.str());
	}

	// /v1/stage
	// global seal: all markets/frequency, 10 trading days before
	static const int kStageTradingDaysBack = 10;
	if (parts.size() == 2 && parts[0] == "v1" && parts[1] == "stage")
	{
		std::time_t now = std::time(NULL);
		std::tm* local = std::localtime(&now);
		char today[16];
		std::snprintf(today, sizeof(today), "%04d%02d%02d",
			local->tm_year + 1900, local->tm_mon + 1, local->tm_mday);
		zstfs::Status status = markets->seal_all_before(today, kStageTradingDaysBack);
		request.timer.mark("proc");
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		JsonOut out(32);
		out.printf("{\"trading_days_back\":%d}", kStageTradingDaysBack);
		return OkJson(out.str());
	}

	// GET /v1/search?query=...
	// Fan out to every market configured with a search profile; the response is
	// a market-name -> symbol-array dict, each array shaped like .../symbols.
	if (parts.size() == 2 && parts[0] == "v1" && parts[1] == "search")
	{
		if (request.method != "GET")
			return LoggedError(405, "method not allowed");
		const std::map<std::string, std::string> query = Query(request.target);
		std::string query_text;
		std::map<std::string, std::string>::const_iterator query_it = query.find("query");
		if (query_it != query.end())
			query_text = query_it->second;
		JsonOut out(128);
		out.put_char('{');
		bool first_market = true;
		for (size_t i = 0; i < config.markets.size(); ++i)
		{
			const zstfs::MarketDef &def = config.markets[i];
			if (def.search.empty())
				continue;
			zstfs::Market *search_market = NULL;
			if (!markets->get(def.name, &search_market).ok())
				continue;
			std::vector<zstfs::SearchResult> hits;
			zstfs::Status search_status = search_market->symbols().search(query_text, &hits);
			if (!search_status.ok())
			{
				request.timer.mark("proc");
				return StatusError(search_status);
			}
			if (!first_market)
				out.put_char(',');
			first_market = false;
			out.put_str(def.name);
			out.put_char(':');
			AppendSearchSymbols(out, search_market, hits);
		}
		out.put_char('}');
		request.timer.mark("proc");
		return OkJson(out.str());
	}

	if (parts.size() < 3 || parts[0] != "v1" || parts[1] != "markets") {
		return LoggedError(404, "endpoint not found");
	}
	zstfs::Market* market = NULL;
	zstfs::Status status = markets->get(parts[2], &market);
	if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());

	// GET /v1/markets/<market>/search?query=...
	// Same body shape as GET .../symbols; hits are serialized in search order.
	if (parts.size() == 4 && parts[3] == "search")
	{
		if (request.method != "GET")
			return LoggedError(405, "method not allowed");
		const std::map<std::string, std::string> query = Query(request.target);
		std::string query_text;
		std::map<std::string, std::string>::const_iterator query_it = query.find("query");
		if (query_it != query.end())
			query_text = query_it->second;
		std::vector<zstfs::SearchResult> hits;
		status = market->symbols().search(query_text, &hits);
		request.timer.mark("proc");
		if (!status.ok())
			return StatusError(status);
		JsonOut out(hits.size() * 300 + 16);
		out.put("{\"symbols\":");
		AppendSearchSymbols(out, market, hits);
		out.put_char('}');
		return OkJson(out.str());
	}

	// GET /v1/markets/<market>/symbols
	if (parts.size() == 4 && parts[3] == "symbols" && request.method == "GET") {
		std::vector<zstfs::Symbol> symbols;
		status = market->symbols().list(&symbols);
		request.timer.mark("proc");
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		JsonOut out(symbols.size() * 300 + 16);
		out.put("{\"symbols\":[");
		for (size_t i = 0; i < symbols.size(); ++i)
		{
			if (i > 0)
				out.put_char(',');
			AppendSymbolJson(out, symbols[i]);
		}
		out.put("]}");
		return OkJson(out.str());
	}

	// GET /v1/markets/<market>/symbols/<code>
	if (parts.size() == 5 && parts[3] == "symbols" && request.method == "GET") {
		const std::string& code = parts[4];
		zstfs::Symbol symbol = {};
		status = market->symbols().get(code, &symbol);
		request.timer.mark("proc");
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		JsonOut out(512);
		out.put("{\"symbol\":");
		AppendSymbolJson(out, symbol);
		out.put_char('}');
		return OkJson(out.str());
	}

	// POST /v1/markets/<market>/symbols
	if (parts.size() == 4 && parts[3] == "symbols" && request.method == "POST") {
		// Symbols upsert accepts a single object or an array. Both paths go
		// through the batch mechanism so a single-record write still behaves
		// atomically; the difference is only whether changed/unchanged counts
		// are returned alongside the id.
		json payload;
		try { payload = json::parse(request.body); }
		catch (const std::exception& error) { return LoggedError(400, std::string("invalid JSON: ") + error.what()); }
		json items;
		bool single = false;
		if (payload.is_array()) {
			items = payload;
		} else if (payload.is_object() && payload.contains("symbols") && payload["symbols"].is_array()) {
			items = payload["symbols"];
		} else if (payload.is_object()) {
			items = json::array({payload});
			single = true;
		} else {
			return LoggedError(400, "request body must contain a symbol object or array");
		}
		if (items.empty()) return LoggedError(400, "request body must contain at least one symbol");
		status = market->symbols().begin_batch();
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		uint32_t changed_count = 0;
		uint32_t unchanged_count = 0;
		zstfs::SymbolId first_id = 0;
		bool first_changed = false;
		bool batch_ok = true;
		std::string batch_error;
		zstfs::Status batch_lib_status = zstfs::Status::Ok();
		bool batch_is_lib_error = false;
		for (size_t i = 0; i < items.size(); ++i) {
			zstfs::Symbol symbol = {};
			std::string perror;
			if (!ParseSymbol(items[i], &symbol, &perror))
			{
				batch_error = "symbol[" + std::to_string(i) + "]: " + perror;
				batch_ok = false;
				break;
			}
			bool changed = false;
			zstfs::SymbolId out_id = 0;
			zstfs::Status s = market->symbols().upsert(symbol, &out_id, &changed);
			if (!s.ok())
			{
				batch_lib_status = s;
				batch_is_lib_error = true;
				batch_ok = false;
				break;
			}
			if (i == 0) {
				first_id = out_id;
				first_changed = changed;
			}
			if (changed) ++changed_count;
			else ++unchanged_count;
		}
		if (!batch_ok) {
			market->symbols().abort_batch();
			if (batch_is_lib_error) {
				return ErrorResponse(StatusCode(batch_lib_status), batch_lib_status.message());
			}
			return LoggedError(400, batch_error);
		}
		bool batch_changed = false;
		status = market->symbols().commit_batch(&batch_changed);
		request.timer.mark("proc");
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		PELOG_LOG((PLV_INFO, "symbols upsert: market=%s accepted=%zu changed=%u unchanged=%u batch_changed=%d\n",
			parts[2].c_str(), items.size(), changed_count, unchanged_count, batch_changed ? 1 : 0));
		if (single)
		{
			JsonOut out(48);
			out.printf("{\"id\":%u,\"updated\":%s}", first_id, first_changed ? "true" : "false");
			return OkJson(out.str());
		}
		JsonOut out(96);
		out.printf("{\"accepted\":%zu,\"changed\":%u,\"unchanged\":%u}",
			items.size(), changed_count, unchanged_count);
		return OkJson(out.str());
	}

	// DELETE /v1/markets/<market>/symbols/<code>
	if (parts.size() == 5 && parts[3] == "symbols" && request.method == "DELETE") {
		const std::string& code = parts[4];
		zstfs::Symbol symbol = {};
		status = market->symbols().get(code, &symbol);
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		status = market->symbols().remove(symbol.id);
		request.timer.mark("proc");
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		PELOG_LOG((PLV_INFO, "symbol removed: market=%s code=%s id=%u\n",
			parts[2].c_str(), code.c_str(), symbol.id));
		return OkJson("{\"removed\":true}");
	}

	// DELETE /v1/markets/<market>/actions?symbol_id=<id>|code=<code>&external_event_key=<key>
	// POST   /v1/markets/<market>/actions
	// GET    /v1/markets/<market>/actions?symbol_id=<id>|code=<code>&begin=<date>&end=<date>
	if (parts.size() == 4 && parts[3] == "actions") {
		if (request.method == "DELETE")
		{
			const std::map<std::string, std::string> query = Query(request.target);
			std::string symbol_id_str;
			std::string code_str;
			std::map<std::string, std::string>::const_iterator it = query.find("symbol_id");
			if (it != query.end()) symbol_id_str = it->second;
			it = query.find("code");
			if (it != query.end()) code_str = it->second;
			std::map<std::string, std::string>::const_iterator key_it = query.find("external_event_key");
			if (key_it == query.end() || key_it->second.empty())
			{
				return LoggedError(400, "external_event_key is required");
			}
			zstfs::SymbolId symbol_id = 0;
			std::string resolve_error;
			status = ResolveSymbolId(market, symbol_id_str, code_str, &symbol_id, &resolve_error);
			if (!status.ok())
			{
				if (status.code() == zstfs::ErrorCode::InvalidArgument)
				{
					return LoggedError(400, resolve_error);
				}
				return ErrorResponse(StatusCode(status), status.message());
			}
			status = market->actions().remove(symbol_id, key_it->second);
			request.timer.mark("proc");
			if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
			return OkJson("{\"removed\":true}");
		}
		if (request.method == "POST") {
			json payload;
			try { payload = json::parse(request.body); }
			catch (const std::exception& error) { return LoggedError(400, std::string("invalid JSON: ") + error.what()); }
			zstfs::Action action = {};
			std::string error;
			if (!ParseAction(payload, &action, &error)) return LoggedError(400, error);
			// Resolve symbol reference: numeric symbol_id takes priority, then code string.
			if (action.symbol_id == 0)
			{
				std::string code_str;
				if (payload.contains("code") && payload["code"].is_string())
				{
					code_str = payload["code"].get<std::string>();
				}
				zstfs::SymbolId resolved_id = 0;
				status = ResolveSymbolId(market, "", code_str, &resolved_id, &error);
				if (!status.ok())
				{
					if (status.code() == zstfs::ErrorCode::InvalidArgument)
					{
						return LoggedError(400, error);
					}
					return ErrorResponse(StatusCode(status), status.message());
				}
				action.symbol_id = resolved_id;
			}
			status = market->actions().upsert(action);
			request.timer.mark("proc");
			if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
			PELOG_LOG((PLV_INFO, "action upsert: market=%s symbol_id=%u type=%s date=%s\n",
				parts[2].c_str(), action.symbol_id, ActionTypeName(action.type).c_str(),
				action.effective_date.c_str()));
			return OkJson("{\"accepted\":1}");
		}
		if (request.method == "GET")
		{
			const std::map<std::string, std::string> query = Query(request.target);
			std::string symbol_id_str;
			std::string code_str;
			std::map<std::string, std::string>::const_iterator it = query.find("symbol_id");
			if (it != query.end()) symbol_id_str = it->second;
			it = query.find("code");
			if (it != query.end()) code_str = it->second;
			std::map<std::string, std::string>::const_iterator begin_it = query.find("begin");
			std::map<std::string, std::string>::const_iterator end_it = query.find("end");
			std::string begin_str = (begin_it != query.end()) ? begin_it->second : "";
			std::string end_str = (end_it != query.end()) ? end_it->second : "";
			zstfs::SymbolId symbol_id = 0;
			std::string resolve_error;
			status = ResolveSymbolId(market, symbol_id_str, code_str, &symbol_id, &resolve_error);
			if (!status.ok())
			{
				if (status.code() == zstfs::ErrorCode::InvalidArgument)
				{
					return LoggedError(400, resolve_error);
				}
				return ErrorResponse(StatusCode(status), status.message());
			}
			std::vector<zstfs::Action> actions;
			status = market->actions().get(symbol_id, begin_str, end_str, &actions);
			request.timer.mark("proc");
			if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
			JsonOut out(actions.size() * 160 + 16);
			out.put("{\"actions\":[");
			for (size_t i = 0; i < actions.size(); ++i)
			{
				if (i > 0)
					out.put_char(',');
				AppendActionJson(out, actions[i]);
			}
			out.put("]}");
			return OkJson(out.str());
		}
		return LoggedError(405, "method not allowed");
	}

	// POST /v1/markets/<market>/bars
	// Range-based get:
	// GET  /v1/markets/<market>/bars?symbol_id=<id>|code=<code>&frequency=<daily|hourly>[&begin=<time>][&end=<time>][&adjust=raw|qfq|hfq]
	// Get single bar:
	// GET  /v1/markets/<market>/bar?symbol_id=<id>|code=<code>&frequency=<daily|hourly>[&time=<time>]
	if (parts.size() != 4 || (parts[3] != "bars" && parts[3] != "bar"))
		return LoggedError(404, "endpoint not found");
	const bool is_single_bar = (parts[3] == "bar");

	if (request.method == "POST") {
		if (is_single_bar)
			return LoggedError(405, "method not allowed");
		json payload;
		try {
			payload = json::parse(request.body);
		} catch (const std::exception& error) {
			return LoggedError(400, std::string("invalid JSON: ") + error.what());
		}
		json items;
		if (payload.is_array()) items = payload;
		else if (payload.is_object() && payload.contains("bars") && payload["bars"].is_array()) items = payload["bars"];
		else if (payload.is_object()) items = json::array({payload});
		else return LoggedError(400, "request body must contain a bar object or array");
		if (items.empty()) return LoggedError(400, "request body must contain at least one bar");
		std::vector<zstfs::Bar> bars;
		for (json::const_iterator item = items.begin(); item != items.end(); ++item)
		{
			zstfs::Bar bar = {};
			std::string error;
			if (!ParseBar(*item, &bar, &error)) return LoggedError(400, error);
			// Resolve symbol reference: numeric symbol_id takes priority, then code string.
			if (bar.symbol_id == 0)
			{
				std::string code_str;
				if ((*item).contains("code") && (*item)["code"].is_string())
				{
					code_str = (*item)["code"].get<std::string>();
				}
				zstfs::SymbolId resolved_id = 0;
				status = ResolveSymbolId(market, "", code_str, &resolved_id, &error);
				if (!status.ok())
				{
					if (status.code() == zstfs::ErrorCode::InvalidArgument)
					{
						return LoggedError(400, error);
					}
					return ErrorResponse(StatusCode(status), status.message());
				}
				bar.symbol_id = resolved_id;
			}
			bars.push_back(bar);
		}
		zstfs::Frequency frequency = bars[0].frequency;
		for (size_t i = 1; i < bars.size(); ++i) {
			if (bars[i].frequency != frequency) return LoggedError(400, "a batch must use one frequency");
		}
		status = market->history(frequency).put(bars);
		request.timer.mark("proc");
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		PELOG_LOG((PLV_INFO, "bars put: market=%s frequency=%s count=%zu\n",
			parts[2].c_str(), FrequencyName(frequency).c_str(), bars.size()));
		JsonOut out(32);
		out.printf("{\"accepted\":%zu}", bars.size());
		return OkJson(out.str());
	}
	if (request.method != "GET") return LoggedError(405, "method not allowed");

	const std::map<std::string, std::string> query = Query(request.target);
	std::string symbol_id_str;
	std::string code_str;
	std::map<std::string, std::string>::const_iterator it = query.find("symbol_id");
	if (it != query.end()) symbol_id_str = it->second;
	it = query.find("code");
	if (it != query.end()) code_str = it->second;
	zstfs::SymbolId symbol_id = 0;
	std::string resolve_error;
	status = ResolveSymbolId(market, symbol_id_str, code_str, &symbol_id, &resolve_error);
	if (!status.ok())
	{
		if (status.code() == zstfs::ErrorCode::InvalidArgument)
		{
			return LoggedError(400, resolve_error);
		}
		return ErrorResponse(StatusCode(status), status.message());
	}
	it = query.find("frequency");
	zstfs::Frequency frequency = zstfs::Frequency::Daily;
	if (it == query.end() || !ParseFrequency(it->second, &frequency))
		return LoggedError(400, "frequency is required");

	// Determine precision by security_type, falling back to the "*" key
	int price_precision = 3;	// defaults to 3
	const auto tick_market = config.price_ticks.find(parts[2]);
	if (tick_market != config.price_ticks.end())
	{
		const std::map<std::string, int> &tick_map = tick_market->second;
		std::map<std::string, int>::const_iterator tick_it = tick_map.end();
		zstfs::Symbol tick_symbol = {};
		if (market->symbols().get(symbol_id, &tick_symbol).ok())
			tick_it = tick_map.find(tick_symbol.security_type);
		if (tick_it == tick_map.end())
			tick_it = tick_map.find("*");
		if (tick_it != tick_map.end())
			price_precision = tick_it->second;
	}

	if (is_single_bar)
	{
		std::string time_str;
		it = query.find("time");
		if (it != query.end()) time_str = it->second;
		zstfs::Bar bar = {};
		status = market->history(frequency).get(symbol_id, time_str, &bar);
		request.timer.mark("proc");
		if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
		JsonOut out(256);
		out.put("{\"bar\":");
		AppendBarJson(out, bar, price_precision);
		out.put_char('}');
		return OkJson(out.str());
	}

	// Range query: begin and end are both optional (empty = unbounded)
	it = query.find("adjust");
	zstfs::AdjustMode adjust = zstfs::AdjustMode::Raw;
	if (it != query.end() && !ParseAdjust(it->second, &adjust))
		return LoggedError(400, "adjust is invalid");
	const std::string begin = query.count("begin") ? query.find("begin")->second : "";
	const std::string end = query.count("end") ? query.find("end")->second : "";

	std::vector<zstfs::Bar> bars;
	status = market->history(frequency).get(symbol_id, begin, end, adjust, &bars);
	request.timer.mark("proc");
	if (!status.ok()) return ErrorResponse(StatusCode(status), status.message());
	JsonOut out(bars.size() * 128 + 16);
	out.put("{\"bars\":[");
	for (size_t i = 0; i < bars.size(); ++i)
	{
		if (i > 0)
			out.put_char(',');
		AppendBarJson(out, bars[i], price_precision);
	}
	out.put("]}");
	return OkJson(out.str());
}

std::string Reason(int status) {
	switch (status) {
	case 200: return "OK";
	case 400: return "Bad Request";
	case 404: return "Not Found";
	case 405: return "Method Not Allowed";
	case 409: return "Conflict";
	case 500: return "Internal Server Error";
	case 501: return "Not Implemented";
	default: return "Error";
	}
}

class Session : public std::enable_shared_from_this<Session> {
public:
	Session(asio::ip::tcp::socket socket,
	        asio::io_context* io,
	        RequestWorker* worker)
		: socket_(std::move(socket)), io_(io), worker_(worker) {}

	void start()
	{
		// Record start time at the moment we begin reading the request.
		gettimeofday(&start_time_, NULL);
		const std::shared_ptr<Session> self = shared_from_this();
		asio::async_read_until(socket_, buffer_, "\r\n\r\n",
			[self](const asio::error_code& error, std::size_t) {
				self->read_headers_done(error);
			});
	}

private:
	void read_headers_done(const asio::error_code &error)
	{
		if (error)
			return;
		std::istream input(&buffer_);
		std::string line;
		if (!std::getline(input, line) || line.size() < 2)
			PELOG_ERROR_RETURN((PLV_ERROR, "Invalid request line\n"), fail(400, "invalid request line"));
		if (line[line.size() - 1] == '\r')
			line.erase(line.size() - 1);
		std::istringstream first(line);
		std::string version;
		if (!(first >> request_method_ >> request_target_ >> version) || version.compare(0, 4, "HTTP") != 0)
			PELOG_ERROR_RETURN((PLV_ERROR, "Invalid HTTP version %s\n", version.c_str()), fail(400, "invalid HTTP version"));
		size_t content_length = 0;
		while (std::getline(input, line) && line != "\r")
		{
			if (!line.empty() && line[line.size() - 1] == '\r')
				line.erase(line.size() - 1);
			const size_t colon = line.find(':');
			if (colon == std::string::npos)
				PELOG_ERROR_RETURN((PLV_ERROR, "Invalid header\n"), fail(400, "invalid header"));
			std::string name = line.substr(0, colon);
			std::string value = line.substr(colon + 1);
			std::transform(name.begin(), name.end(), name.begin(), ::tolower);
			while (!value.empty() && (value[0] == ' ' || value[0] == '\t'))
				value.erase(0, 1);
			if (name == "content-length")
			{
				char *end = NULL;
				unsigned long length = std::strtoul(value.c_str(), &end, 10);
				if (end == value.c_str() || *end != '\0' || length > 16 * 1024 * 1024UL)
					PELOG_ERROR_RETURN((PLV_ERROR, "Invalid content-length %s\n", value.c_str()), fail(413, "request body too large"));
				content_length = static_cast<size_t>(length);
			}
		}
		request_body_.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
		if (request_body_.size() > content_length)
			request_body_.resize(content_length);
		if (request_body_.size() == content_length)
			return submit();
		const std::shared_ptr<Session> self = shared_from_this();
		asio::async_read(socket_, buffer_, asio::transfer_exactly(content_length - request_body_.size()),
			[self](const asio::error_code& read_error, std::size_t) {
				self->read_body_done(read_error);
			});
	}

	void read_body_done(const asio::error_code& error) {
		if (error) return;
		std::istream input(&buffer_);
		request_body_.append(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
		submit();
	}

	void submit()
	{
		g_request_count.fetch_add(1, std::memory_order_relaxed);
		HttpRequest request;
		request.method = request_method_;
		request.target = request_target_;
		request.body = request_body_;
		const std::shared_ptr<Session> self = shared_from_this();
		request.complete = [self](const std::string &body, int code, const std::string &type, const zstfs::PerfTimer &timer)
		{
			asio::post(*self->io_, [self, body, code, type, timer]() { self->write(body, code, type, timer); });
		};
		worker_->submit(request);
	}

	void fail(int code, const std::string& message) {
		JsonOut out(64 + message.size());
		out.put("{\"error\":");
		out.put_str(message);
		out.put_char('}');
		write(out.str(), code, "application/json", zstfs::PerfTimer());
	}

	void write(const std::string &body, int code, const std::string &type, zstfs::PerfTimer timer)
	{
		std::ostringstream output;
		output << "HTTP/1.1 " << code << ' ' << Reason(code) << "\r\n"
			<< "Content-Type: " << type << "\r\n"
			<< "Content-Length: " << body.size() << "\r\n"
			<< "Connection: close\r\n\r\n" << body;
		response_ = output.str();
		const std::shared_ptr<Session> self = shared_from_this();
		std::string method = request_method_;
		std::string target = request_target_;
		asio::async_write(socket_, asio::buffer(response_),
			[self, code, method, target, timer, len=body.size()](const asio::error_code &, std::size_t) mutable
			{
				timer.mark("post");
				if (code >= 200 && code < 300)
				{
					PELOG_LOG((PLV_INFO, "RSP %s %s -> %d(%u) tm=%.1f (%s)\n",
						method.c_str(), target.c_str(), code, (unsigned int)len, timer.total_ms(), timer.segments_str().c_str()));
				}
				else
				{
					PELOG_LOG((PLV_WARNING, "RSP %s %s -> %d(%u) tm=%.1f (%s)\n",
						method.c_str(), target.c_str(), code, (unsigned int)len, timer.total_ms(), timer.segments_str().c_str()));
				}
				asio::error_code ignored;
				self->socket_.shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
				self->socket_.close(ignored);
			});
	}

	asio::ip::tcp::socket socket_;
	asio::io_context* io_;
	RequestWorker* worker_;
	asio::streambuf buffer_;
	std::string request_method_;
	std::string request_target_;
	std::string request_body_;
	std::string response_;
	struct timeval start_time_;
};

}  // namespace

RequestWorker::RequestWorker(const DaemonConfig& config)
	: config_(config), ready_status_(zstfs::Status::Error(zstfs::ErrorCode::NotImplemented, "")),
	  ready_(false), stopping_(false) {}

RequestWorker::~RequestWorker() { stop(); }

void RequestWorker::start() {
	thread_ = std::thread(&RequestWorker::run, this);
}

void RequestWorker::stop() {
	{
		std::lock_guard<std::mutex> lock(mutex_);
		if (stopping_) return;
		stopping_ = true;
	}
	condition_.notify_all();
	if (thread_.joinable()) thread_.join();
}

zstfs::Status RequestWorker::wait_ready()
{
	std::unique_lock<std::mutex> lock(mutex_);
	condition_.wait(lock, [this]() { return ready_ || stopping_; });
	return ready_status_;
}

void RequestWorker::submit(const HttpRequest& request) {
	{
		std::lock_guard<std::mutex> lock(mutex_);
		if (stopping_) return;
		requests_.push(request);
	}
	condition_.notify_one();
}

void RequestWorker::run() {
	// Apply cache size configuration before constructing any stores.
	// When both values are 0 (unset in config), library defaults are used.
	if (config_.compressed_cache_bytes > 0 || config_.decoded_cache_bytes > 0) {
		zstfs::SetCacheSizes(
			config_.compressed_cache_bytes > 0 ? config_.compressed_cache_bytes : zstfs::CompressedCacheBytes(),
			config_.decoded_cache_bytes > 0 ? config_.decoded_cache_bytes : zstfs::DecodedCacheBytes());
	}
	PELOG_LOG((PLV_INFO, "loading markets data...\n"));
	time_t t0 = time(NULL);
	markets_.reset(new zstfs::Markets(config_.root_path, config_.markets));
	time_t t1 = time(NULL);
	zstfs::Status status = markets_->status();
	PELOG_LOG((PLV_INFO, "markets data loaded in %ld s, status=%s\n",
		(long)(t1 - t0), status.ok() ? "ok" : status.message().c_str()));
	{
		std::lock_guard<std::mutex> lock(mutex_);
		ready_status_ = status;
		ready_ = true;
	}
	condition_.notify_all();
	for (;;) {
		HttpRequest request;
		{
			std::unique_lock<std::mutex> lock(mutex_);
			condition_.wait(lock, [this]() { return stopping_ || !requests_.empty(); });
			if (requests_.empty() && stopping_)
				break;
			request = requests_.front();
			requests_.pop();
		}
		PELOG_LOG((PLV_INFO, "REQ %s %s\n", request.method.c_str(), request.target.c_str()));
		request.timer.mark("pre");
		const HttpResponse response = handle(request);
		if (request.complete)
			request.complete(response.body, response.status_code, response.content_type, request.timer);
	}
	markets_.reset();
}

HttpResponse RequestWorker::handle(HttpRequest &request)
{
	if (!markets_ || !markets_->status().ok())
	{
		return ErrorResponse(500, markets_ ? markets_->status().message() : "market initialization failed");
	}
	return HandleRequest(markets_.get(), config_, request);
}

class HttpServer::Impl {
public:
	explicit Impl(const DaemonConfig& config)
		: config_(config), worker_(config), stopped_(false) {}

	int run() {
		// Start the worker thread and wait for data loading to finish before
		// opening the listening socket.
		worker_.start();
		zstfs::Status ready_status = worker_.wait_ready();
		if (!ready_status.ok())
		{
			PELOG_LOG((PLV_ERROR, "markets failed to load: %s\n", ready_status.message().c_str()));
			worker_.stop();
			return 1;
		}
		// Construct the acceptor now — this opens and binds the listening socket.
		acceptor_.reset(new asio::ip::tcp::acceptor(io_, asio::ip::tcp::endpoint(
			asio::ip::make_address(config_.listen_addr), config_.listen_port)));
		PELOG_LOG((PLV_INFO, "zstfsd listening on %s:%d\n",
			config_.listen_addr.c_str(), (int)config_.listen_port));
		accept();
		start_trim_timer();
		signals_ = std::unique_ptr<asio::signal_set>(new asio::signal_set(io_, SIGINT, SIGTERM));
		signals_->async_wait([this](const asio::error_code&, int) { stop(); });
		io_.run();
		worker_.stop();
		return 0;
	}

	void stop() {
		if (stopped_) return;
		stopped_ = true;
		asio::error_code ignored;
		if (acceptor_) acceptor_->close(ignored);
		worker_.stop();
		io_.stop();
	}

private:
	void accept() {
		acceptor_->async_accept([this](const asio::error_code& error, asio::ip::tcp::socket socket) {
			if (!error) std::make_shared<Session>(std::move(socket), &io_, &worker_)->start();
			if (!stopped_) accept();
		});
	}

	// Idle-trim timer: every kTrimIntervalSeconds, check if the server is
	// idle and enough requests have accumulated, then call malloc_trim.
	void start_trim_timer()
	{
		trim_timer_.expires_after(std::chrono::seconds(kTrimIntervalSeconds));
		trim_timer_.async_wait([this](const asio::error_code &ec)
		{
			if (ec || stopped_)
				return;
			uint64_t current = g_request_count.load(std::memory_order_relaxed);
			// Idle = no new requests in the last interval
			if (current == last_seen_requests_ &&
				current - requests_at_last_trim_ >= kTrimRequestThreshold)
			{
				malloc_trim(128 * 1024);
				requests_at_last_trim_ = current;
				PELOG_LOG((PLV_INFO, "Mem trimmed\n"));
			}
			last_seen_requests_ = current;
			start_trim_timer();
		});
	}

	DaemonConfig config_;
	asio::io_context io_;
	std::unique_ptr<asio::ip::tcp::acceptor> acceptor_;
	std::unique_ptr<asio::signal_set> signals_;
	asio::steady_timer trim_timer_{io_};
	uint64_t last_seen_requests_{0};
	uint64_t requests_at_last_trim_{0};
	RequestWorker worker_;
	bool stopped_;
};

HttpServer::HttpServer(const DaemonConfig& config)
	: impl_(new Impl(config)) {}

HttpServer::~HttpServer() { stop(); }

int HttpServer::run() { return impl_->run(); }

void HttpServer::stop() { impl_->stop(); }

}  // namespace zstfsd
