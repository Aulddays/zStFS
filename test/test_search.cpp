// test_search.cpp
//
// Unit tests for Symbols::search driven entirely through the public API:
// UTF-8/case handling, the TODO hit examples, DP score values and ordering,
// result limits, incremental and batch index consistency, restart rebuild,
// and market search-profile configuration/error handling.

#include <assert.h>
#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

#include <memory>
#include <string>
#include <vector>

#include "zstfs/market.h"

static void RemoveTree(const std::string &path)
{
	DIR *directory = opendir(path.c_str());
	if (directory == NULL)
	{
		assert(errno == ENOENT);
		return;
	}
	for (dirent *entry = readdir(directory); entry != NULL;
	entry = readdir(directory))
	{
		const std::string name(entry->d_name);
		if (name == "." || name == "..")
			continue;
		const std::string child = path + "/" + name;
		struct stat metadata = {};
		assert(stat(child.c_str(), &metadata) == 0);
		if (S_ISDIR(metadata.st_mode))
			RemoveTree(child);
		else
			assert(unlink(child.c_str()) == 0);
	}
	closedir(directory);
	assert(rmdir(path.c_str()) == 0);
}

class ScopedTreeRemoval
{
public:
	explicit ScopedTreeRemoval(const std::string &path) : path_(path)
	{
	}

	~ScopedTreeRemoval()
	{
		RemoveTree(path_);
	}

private:
	std::string path_;
};

static zstfs::Symbol MakeSymbol(const std::string &code,
				const std::string &name)
{
	zstfs::Symbol symbol = {};
	symbol.code = code;
	symbol.name = name;
	symbol.state = zstfs::SymbolState::Active;
	return symbol;
}

static void Put(zstfs::Market *market, const std::string &code,
		const std::string &name)
{
	zstfs::SymbolId id = zstfs::kInvalidSymbolId;
	bool updated = false;
	zstfs::Status status =
		market->symbols().upsert(MakeSymbol(code, name), &id, &updated);
	assert(status.ok());
	assert(id != zstfs::kInvalidSymbolId);
}

static std::vector<zstfs::SearchResult> Search(
	zstfs::Market *market, const std::string &query, size_t limit = 20)
{
	std::vector<zstfs::SearchResult> results;
	zstfs::Status status = market->symbols().search(query, &results, limit);
	assert(status.ok());
	return results;
}

static const zstfs::SearchResult *FindCode(
	const std::vector<zstfs::SearchResult> &results, const std::string &code)
{
	for (size_t i = 0; i < results.size(); ++i)
	{
		if (results[i].code == code)
			return &results[i];
	}
	return NULL;
}

static bool ContainsCode(const std::vector<zstfs::SearchResult> &results,
			const std::string &code)
{
	return FindCode(results, code) != NULL;
}

int main()
{
	const std::string root = "/tmp/zstfs-test-search";
	RemoveTree(root);
	assert(mkdir(root.c_str(), 0755) == 0);
	ScopedTreeRemoval cleanup(root);

	std::vector<zstfs::MarketDef> defs;
	defs.push_back(zstfs::MarketDef("cn", "CNA",
		zstfs::DataFields::OHLCV, "CNA"));
	defs.push_back(zstfs::MarketDef("off", "CNA",
		zstfs::DataFields::OHLCV, ""));
	defs.push_back(zstfs::MarketDef("inc", "CNA",
		zstfs::DataFields::OHLCV, "CNA"));
	defs.push_back(zstfs::MarketDef("lim", "CNA",
		zstfs::DataFields::OHLCV, "CNA"));

	std::unique_ptr<zstfs::Markets> markets(
		new zstfs::Markets(root, defs));
	assert(markets->status().ok());

	zstfs::Market *cn = NULL;
	zstfs::Market *off = NULL;
	zstfs::Market *inc = NULL;
	zstfs::Market *lim = NULL;
	assert(markets->get("cn", &cn).ok());
	assert(markets->get("off", &off).ok());
	assert(markets->get("inc", &inc).ok());
	assert(markets->get("lim", &lim).ok());

	// ------------------------------------------------------------------
	// Configuration and input validation.
	// ------------------------------------------------------------------
	std::vector<zstfs::SearchResult> results;
	assert(off->symbols().search("a", &results).code() ==
	zstfs::ErrorCode::NotImplemented);
	assert(cn->symbols().search("a", NULL).code() ==
	zstfs::ErrorCode::InvalidArgument);
	assert(cn->symbols().search("", &results).ok() && results.empty());
	assert(cn->symbols().search("   \t\n\r", &results).ok() &&
	results.empty());

	std::string query_65(65, 'a');
	assert(cn->symbols().search(query_65, &results).code() ==
	zstfs::ErrorCode::InvalidArgument);
	std::string query_64(64, 'a');
	assert(cn->symbols().search(query_64, &results).ok());
	assert(cn->symbols().search("abc\xff", &results).code() ==
	zstfs::ErrorCode::InvalidArgument);

	// ------------------------------------------------------------------
	// Fixed dataset covering the TODO examples.
	// ------------------------------------------------------------------
	Put(cn, "600000", "浦发银行");
	Put(cn, "600001", "邯郸钢铁");
	Put(cn, "000001", "平安银行");
	Put(cn, "T001", "快乐");
	Put(cn, "T002", "音乐乐章");
	Put(cn, "T003", "万一");
	Put(cn, "AA00", "aa00 快乐-x");
	Put(cn, "EABC1", "abcd efg");
	Put(cn, "EABC2", "aef bcd");
	Put(cn, "EABC3", "bef cg ah");
	Put(cn, "EABC4", "cabc");
	// Score-controlled symbols: code field only, name kept neutral.
	Put(cn, "ab", "zz");       // SC01
	Put(cn, "ab cd", "zz");    // SC02
	Put(cn, "ab cd ef", "zz"); // SC03
	Put(cn, "aa", "zz");       // SC10
	Put(cn, "qq", "aa");       // SC11: same "aa" content in name field
	Put(cn, "ax by aa", "zz"); // SC12

	// Lenient decoding of an invalid UTF-8 symbol field must not block
	// indexing or searching.
	std::string bad_name = "X";
	bad_name.push_back(static_cast<char>(0xff));
	bad_name += "YZ";
	Put(cn, "BAD1", bad_name);
	assert(ContainsCode(Search(cn, "x"), "BAD1"));

	// ------------------------------------------------------------------
	// TODO hit / miss examples.
	// ------------------------------------------------------------------
	results = Search(cn, "abc");
	assert(ContainsCode(results, "EABC1"));
	assert(ContainsCode(results, "EABC2"));
	assert(ContainsCode(results, "EABC3"));
	assert(!ContainsCode(results, "EABC4"));

	const char *happy_queries[] = {
		"k", "l", "y", "ku", "kl", "ky", "kuaile", "kul", "kuay",
		"lekuai", "快乐", "yu快"
	};
	for (size_t i = 0; i < sizeof(happy_queries) / sizeof(happy_queries[0]);
	++i)
	{
		assert(ContainsCode(Search(cn, happy_queries[i]), "T001"));
	}
	assert(!ContainsCode(Search(cn, "uaile"), "T001"));
	// These start at 乐 (segment 1), then jump backward to 快 (segment 0);
	// with no A or forward-adjacent +3 transition the whole match is rejected.
	assert(!ContainsCode(Search(cn, "lk"), "T001"));
	assert(!ContainsCode(Search(cn, "乐快"), "T001"));

	assert(ContainsCode(Search(cn, "a"), "EABC1"));
	assert(ContainsCode(Search(cn, "ab"), "EABC1"));
	assert(!ContainsCode(Search(cn, "cd"), "EABC1"));

	// Query HanZi are not converted to pinyin: the homophone 块 must not
	// match 快/快乐 data.
	assert(ContainsCode(Search(cn, "快"), "T001"));
	assert(!ContainsCode(Search(cn, "块"), "T001"));

	// ASCII case and letter/digit segmentation.
	assert(ContainsCode(Search(cn, "ABC"), "EABC1"));
	assert(ContainsCode(Search(cn, "aa00"), "AA00"));
	assert(ContainsCode(Search(cn, "AA00"), "AA00"));
	assert(ContainsCode(Search(cn, "a0"), "AA00"));
	assert(ContainsCode(Search(cn, "ac"), "ab cd"));

	// Full-width ASCII is folded before segmentation on both query and fields.
	Put(cn, "FW01", "ＡＢＣ");
	assert(ContainsCode(Search(cn, "abc"), "FW01"));
	assert(ContainsCode(Search(cn, u8"ＡＢＣ"), "FW01"));
	assert(ContainsCode(Search(cn, u8"ａｂｃ"), "FW01"));

	// ------------------------------------------------------------------
	// Exact DP scores for each scoring rule.
	// ------------------------------------------------------------------
	// Profile field order is name (bonus +1) then code (bonus 0). Thus code
	// heads score 4, while code "qq" with name "aa" scores 5.
	results = Search(cn, "a", 100);
	assert(FindCode(results, "ab")->score == 4);  // code field, bonus 0
	assert(FindCode(results, "aa")->score == 4);
	assert(FindCode(results, "qq")->score == 5);  // name field, bonus +1

	results = Search(cn, "ab");
	assert(FindCode(results, "ab")->score == 7);  // 4 init, +2, +1 complete

	Put(cn, "abc", "zz");
	results = Search(cn, "abc", 100);
	assert(FindCode(results, "abc")->score == 10);  // A chain: +2, then +2+1+1

	results = Search(cn, "ac");
	assert(FindCode(results, "ab cd")->score == 7); // +4 then +3 adjacent

	// A then adjacent B form a two-transition continuous chain; the second
	// continuous transition gets one chain bonus point.
	results = Search(cn, "abc", 100);
	assert(FindCode(results, "ab cd")->score == 11);

	// "ae" alone is rejected: a -> e is a non-adjacent jump with no continuous
	// pair. "abe" first uses A inside "ab", then exercises the +1 segment jump.
	assert(!ContainsCode(Search(cn, "ae"), "ab cd ef"));
	results = Search(cn, "abe");
	assert(FindCode(results, "ab cd ef")->score == 8); // 4+3 A, then +1 jump

	results = Search(cn, "ab");
	assert(FindCode(results, "ax by aa")->score == 7); // max of two paths

	results = Search(cn, "快乐");
	assert(FindCode(results, "T001")->score == 10);

	// One field+segment can be entered through a head only once per path.
	// Repeated query chars therefore cannot restart the same "a" head, while
	// a real code/name run "aa" still consumes the second char via A.
	Put(cn, "REP1", "abc");
	results = Search(cn, "aa", 100);
	assert(!ContainsCode(results, "REP1"));
	assert(FindCode(results, "aa")->score == 7);

	// Different pinyin readings of one HanZi are synonyms in one segment and
	// cannot be combined in one path. Numeric codes keep the code field out
	// of this regression.
	Put(cn, "900001", "广发优选配置FOF");
	Put(cn, "900002", "新安股份");
	results = Search(cn, "xagf", 100);
	assert(!ContainsCode(results, "900001"));
	// Three adjacent-segment transitions add chain bonuses 0, +1 and +2.
	assert(FindCode(results, "900002")->score == 17);

	// 广's synonym ids are 0=广, 1=guang, 2=an. The extra polyphonic reading
	// loses one point on a first-segment head and on an adjacent-segment head.
	Put(cn, "900003", "广");
	Put(cn, "900004", "新广");
	results = Search(cn, "a", 100);
	assert(FindCode(results, "900003")->score == 4);  // name bonus +1, +4 -> +3
	results = Search(cn, "xa", 100);
	assert(FindCode(results, "900004")->score == 7);  // bonus +1, +4 then +3 -> +2

	// A cross-field restart alone has no continuous pair, so it is rejected.
	Put(cn, "AX1", "广");
	results = Search(cn, "aa", 100);
	assert(!ContainsCode(results, "AX1"));

	// After an A pair in code, crossing into name's segment-0 head is an
	// ordinary +1 restart; the polyphonic -1 does not apply to that +1.
	Put(cn, "AB1", "广");
	results = Search(cn, "aba", 100);
	assert(FindCode(results, "AB1")->score == 8);  // code 7, cross-field +1

	// A later query char jumping back to the first segment gets +2, not the
	// query-initial +4. Thus the forward "lof" run beats "long" + backward f.
	Put(cn, "RANK1", "福龙马");
	Put(cn, "RANK2", "房地产LOF");
	results = Search(cn, "lof", 100);
	assert(FindCode(results, "RANK1")->score == 6);
	assert(FindCode(results, "RANK2")->score == 8);

	// Result ordering: score desc, then code asc.
	results = Search(cn, "a", 100);
	for (size_t i = 1; i < results.size(); ++i)
	{
		if (results[i - 1].score == results[i].score)
			assert(results[i - 1].code <= results[i].code);
		assert(results[i - 1].score >= results[i].score);
	}

	// ------------------------------------------------------------------
	// Limit normalization on a market with 105 homogeneous symbols.
	// ------------------------------------------------------------------
	for (int i = 0; i < 105; ++i)
	{
		char code[16];
		snprintf(code, sizeof(code), "LM%03d", i);
		Put(lim, code, "limitname");
	}
	assert(Search(lim, "lm").size() == 20);
	assert(Search(lim, "lm", 5).size() == 5);
	assert(Search(lim, "lm", 0).size() == 20);
	assert(Search(lim, "lm", 1000).size() == 100);
	assert(Search(lim, "lm", 5)[0].code == "LM000");

	// ------------------------------------------------------------------
	// Incremental index updates (non-batch upsert/update, retired).
	// ------------------------------------------------------------------
	Put(cn, "INC1", "麒麟");
	assert(ContainsCode(Search(cn, "麒"), "INC1"));

	zstfs::Symbol inc1;
	assert(cn->symbols().get("INC1", &inc1).ok());
	inc1.name = "凤凰";
	zstfs::SymbolId inc1_id = zstfs::kInvalidSymbolId;
	bool updated = false;
	assert(cn->symbols().upsert(inc1, &inc1_id, &updated).ok());
	assert(updated);
	assert(!ContainsCode(Search(cn, "麒"), "INC1"));
	assert(ContainsCode(Search(cn, "凤"), "INC1"));

	// Identical upsert is a no-op diff and leaves search behavior unchanged.
	assert(cn->symbols().upsert(inc1, &inc1_id, &updated).ok());
	assert(!updated);
	assert(ContainsCode(Search(cn, "凤"), "INC1"));

	// Retire only changes state; the id stays in the index with state marked.
	assert(cn->symbols().remove(inc1_id).ok());
	results = Search(cn, "凤");
	const zstfs::SearchResult *retired_hit = FindCode(results, "INC1");
	assert(retired_hit != NULL);
	assert(retired_hit->state == zstfs::SymbolState::Retired);

	// Explicit update(SymbolId) path also updates the index diff.
	Put(cn, "INC2", "旧鳄");
	assert(ContainsCode(Search(cn, "鳄"), "INC2"));
	zstfs::Symbol inc2;
	assert(cn->symbols().get("INC2", &inc2).ok());
	inc2.name = "新鹏";
	assert(cn->symbols().update(inc2.id, inc2).ok());
	assert(!ContainsCode(Search(cn, "鳄"), "INC2"));
	assert(ContainsCode(Search(cn, "鹏"), "INC2"));

	// ------------------------------------------------------------------
	// Batch: index updates are deferred until successful commit.
	// ------------------------------------------------------------------
	assert(inc->symbols().begin_batch().ok());
	Put(inc, "B1", "批量一");
	Put(inc, "B2", "批量二");
	assert(Search(inc, "批").empty());
	bool batch_changed = false;
	assert(inc->symbols().commit_batch(&batch_changed).ok());
	assert(batch_changed);
	results = Search(inc, "批");
	assert(ContainsCode(results, "B1"));
	assert(ContainsCode(results, "B2"));

	// Repeated writes to the same id inside one batch index only the final
	// field state.
	assert(inc->symbols().begin_batch().ok());
	Put(inc, "B3", "旧鳄");
	Put(inc, "B3", "新麒");
	assert(inc->symbols().commit_batch(&batch_changed).ok());
	assert(!ContainsCode(Search(inc, "鳄"), "B3"));
	assert(ContainsCode(Search(inc, "麒"), "B3"));

	// Abort discards the batch and the index was never touched.
	assert(inc->symbols().begin_batch().ok());
	Put(inc, "B4", "中止猬");
	assert(Search(inc, "猬").empty());
	assert(inc->symbols().abort_batch().ok());
	assert(!ContainsCode(Search(inc, "猬"), "B4"));

	// ------------------------------------------------------------------
	// Restart: startup Build reconstructs the same search behavior.
	// ------------------------------------------------------------------
	markets.reset(new zstfs::Markets(root, defs));
	assert(markets->status().ok());
	assert(markets->get("cn", &cn).ok());
	assert(markets->get("inc", &inc).ok());
	assert(markets->get("lim", &lim).ok());

	assert(ContainsCode(Search(cn, "kuaile"), "T001"));
	assert(FindCode(Search(cn, "凤"), "INC1")->state ==
	zstfs::SymbolState::Retired);
	results = Search(inc, "批");
	assert(ContainsCode(results, "B1"));
	assert(ContainsCode(results, "B2"));
	assert(!ContainsCode(results, "B3"));
	assert(Search(lim, "lm").size() == 20);

	// ------------------------------------------------------------------
	// LoadMarketsConfig: optional search key validation.
	// ------------------------------------------------------------------
	const std::string conf_dir = root + "/conf";
	assert(mkdir(conf_dir.c_str(), 0755) == 0);

	const std::string good_conf = conf_dir + "/good.conf";
	FILE *file = fopen(good_conf.c_str(), "w");
	assert(file != NULL);
	fputs("markets = { ok = { schedule = \"CNA\"; search = \"CNA\"; }; };\n",
	file);
	fclose(file);
	std::vector<zstfs::MarketDef> loaded;
	assert(zstfs::LoadMarketsConfig(good_conf, &loaded).ok());
	assert(loaded.size() == 1);
	assert(loaded[0].search == "CNA");

	const std::string no_search_conf = conf_dir + "/nosearch.conf";
	file = fopen(no_search_conf.c_str(), "w");
	assert(file != NULL);
	fputs("markets = { plain = { schedule = \"CNA\"; }; };\n", file);
	fclose(file);
	loaded.clear();
	assert(zstfs::LoadMarketsConfig(no_search_conf, &loaded).ok());
	assert(loaded.size() == 1);
	assert(loaded[0].search.empty());

	const std::string bad_conf = conf_dir + "/bad.conf";
	file = fopen(bad_conf.c_str(), "w");
	assert(file != NULL);
	fputs("markets = { bad = { schedule = \"CNA\"; search = \"foo\"; }; };\n",
	file);
	fclose(file);
	assert(zstfs::LoadMarketsConfig(bad_conf, &loaded).code() ==
	zstfs::ErrorCode::InvalidArgument);

	printf("test_search: all assertions passed\n");
	return 0;
}
