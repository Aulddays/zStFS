# cna_actions.py
#
# Fetch corporate actions (dividend, bonus, rights issue, split, etc.)
# for CNA stocks and ETFs via akshare, return dicts matching zstfsd action format
# that can be POSTed to /v1/markets/<market>/actions directly.
#
# Each action dict contains:
#   external_event_key  opaque unique key for idempotent upsert / correction / removal
#   code                security code with market prefix, e.g. sz000088 / sh512890
#   effective_date      ex-date as YYYYMMDD
#   type                one of: cash_dividend / stock_dividend / split / reverse_split / rights_issue
#   factor              numeric factor (used by split, stock_dividend, rights_issue)
#   cash_value          per-share cash value (dividend amount; rights issue = subscription price)
#
# Data sources:
#   - Stock dividend / bonus / transfer: stock_fhps_detail_em (eastmoney, per-symbol)
#   - Stock rights issue: stock_history_dividend_detail (sina, per-symbol, indicator="配股")
#   - ETF split / conversion: fund_cf_em (tiantian, per-year full market)
#   - ETF dividend: fund_fh_em (tiantian, per-year full market)

import sys
import datetime
import logging
import json
import akshare
import common
import zstfs
import math
from collections import defaultdict

def main(argv):
    common.setup()
    symbols = zstfs.list_symbols("cna")
    
    # stocks
    logging.info("Running Stocks")
    for symbol in symbols["symbols"]:
        if symbol["security_type"] != "stock":
            continue
        code = symbol["code"]
        actions = stock_actions(code)
        put_actions(code, symbol["name"], actions)
    
    # etfs
    ETF_START = datetime.date.today().year - 1 # None
    logging.info("Running ETFs")
    names = {x["code"]: x["name"] for x in symbols["symbols"] if x["security_type"] == "etf" }
    etf_res = etf_actions(ETF_START)
    all_actions = defaultdict(list)
    for action in etf_res:
        all_actions[action["code"]].append(action)
        assert(action["code"]) in names
    for code, actions in all_actions.items():
        put_actions(code, names[code], actions)

    logging.info("Done %d", len(etf_res))

    return 0

def put_actions(symbol, name, actions):
    if len(actions) == 0:
        logging.verbose("%s %s: No actions", symbol, name)
        return
    # print(actions)
    stored = zstfs.get_actions("cna", symbol)   # get those already in zstfs
    # print(stored)
    seen = {item["external_event_key"]: item for item in stored["actions"]}
    newactions = []
    for item in actions:
        key = item["external_event_key"]
        if (key not in seen or
                not math.isclose(seen[key]["factor"], item["factor"], abs_tol=1e-3) or
                not math.isclose(seen[key]["cash_value"], item["cash_value"], abs_tol=1e-3)):
            newactions.append(item)
    if len(newactions) == 0:
        logging.info("%s %s: Already up to date", symbol, name)
        return
    for item in newactions:
        zstfs.put_action("cna", item)
    logging.info("%s %s: Put %d %s", symbol, name, len(newactions),
                 sorted(x["external_event_key"] for x in newactions))
        

# =============================================================================
# Stock — all historical actions for one symbol
def stock_actions(symbol):
    """
    Return all historical corporate actions for one A-share stock.

    :param symbol: stock code, e.g. sz000088 / sh600000
    :return: list[dict] of actions, sorted by effective_date ascending
    """
    assert(len(symbol) == 8)
    code = symbol
    ncode = code[2:]

    actions = []

    # ---- cash dividend + stock dividend (bonus + transfer) ----
    # stock_history_dividend_detail (sina) returns one row per ex-date with
    # 派息/送股/转增 (all per-10-share). Split each row into up to two actions.
    df = common.safe_call(akshare.stock_history_dividend_detail, symbol=ncode, indicator="分红")
    if df is None:
        logging.warning("Stock dividend detail failed", symbol)
        return None

    if df is not None and len(df) > 0:
        for _, row in df.iterrows():
            ex_date = _fmt_date(row.get("除权除息日"))
            if not _is_valid_date(ex_date):
                continue

            # skip proposals that haven't been implemented
            progress = str(row.get("进度", ""))
            if progress and "实施" not in progress:
                continue

            # cash dividend: api returns per-10-share amount, convert to per-share
            cash = row.get("派息", 0) or 0
            try:
                cash = float(cash)
            except (ValueError, TypeError):
                cash = 0.0
            if cash > 0:
                cash_per_share = cash / 10.0
                actions.append({
                    "external_event_key": f"{code}:{ex_date}:CDiv",
                    "code": code,
                    "effective_date": ex_date,
                    "type": "cash_dividend",
                    "factor": 1.0,
                    "cash_value": round(cash_per_share, 6),
                })

            # bonus shares + capital reserve transfer: both are economically
            # equivalent to a stock split (more shares, lower price, no value change).
            # zStFS uses StockDividend for this; transform is identical to Split.
            bonus = row.get("送股", 0) or 0
            transfer = row.get("转增", 0) or 0
            try:
                bonus = float(bonus)
            except (ValueError, TypeError):
                bonus = 0.0
            try:
                transfer = float(transfer)
            except (ValueError, TypeError):
                transfer = 0.0
            total_ratio = bonus + transfer
            if total_ratio > 0:
                factor = 1.0 + total_ratio / 10.0
                actions.append({
                    "external_event_key": f"{code}:{ex_date}:SDiv",
                    "code": code,
                    "effective_date": ex_date,
                    "type": "stock_dividend",
                    "factor": round(factor, 6),
                    "cash_value": 0.0,
                })

    # ---- rights issue ----
    # Ex-rights formula: P_ex = (P_close + P_rights * R) / (1 + R)
    #   R = per-share rights ratio, P_rights = subscription price per share
    # factor = 1 + R; cash_value = P_rights (subscription price, positive)
    df_r = common.safe_call(akshare.stock_history_dividend_detail, symbol=code, indicator="配股")

    if df_r is not None and len(df_r) > 0:
        for _, row in df_r.iterrows():
            ex_date = _fmt_date(row.get("除权日"))
            if not _is_valid_date(ex_date):
                continue

            ratio_str = row.get("配股方案", "")
            price_str = row.get("配股价格", "")
            if not ratio_str or not price_str:
                continue
            try:
                ratio_10 = float(ratio_str)   # per 10 shares
                rights_price = float(price_str)
            except (ValueError, TypeError):
                continue
            if ratio_10 <= 0 or rights_price <= 0:
                continue

            R = ratio_10 / 10.0
            factor = 1.0 + R
            cash_value = rights_price

            actions.append({
                "external_event_key": f"{code}:{ex_date}:RI",
                "code": code,
                "effective_date": ex_date,
                "type": "rights_issue",
                "factor": round(factor, 6),
                "cash_value": round(cash_value, 6),
            })

    actions.sort(key=lambda a: (a["effective_date"], a["external_event_key"]))
    return actions


# =============================================================================
# ETF — full market, all history
#
# Data source: tiantian fund (eastmoney) fund_cf_em / fund_fh_em.
# These interfaces return all funds (OTC + exchange-traded). We filter results
# against the on-exchange ETF whitelist from fund_etf_category_sina (sina)
# so that only on-exchange ETF actions are kept.
#
# Code correspondence has been verified: funds with the same code in both
# sources are always the same fund; there is no OTC/exchange code collision.

_ETF_CF_START_YEAR = 2005
_ETF_FH_START_YEAR = 2003


def etf_actions(start=None):
    """
    Return all historical corporate actions for all on-exchange ETFs (full market).

    Iterates year-by-year from start_year to current year, fetching both
    split/conversion and dividend data from tiantian fund. Results are
    filtered through the on-exchange ETF whitelist to exclude OTC funds.

    :param start: optional start filter. Accepts:
                  - "YYYY" (str or int): only fetch years >= start
                  - "YYYYMMDD" (str):   only return actions with effective_date >= start
                  - None:               all available history
    :return: list[dict] of actions, sorted by effective_date ascending
    """
    etf_codes = _get_etf_code_set()
    if not etf_codes:
        return []

    end_year = (datetime.date.today() + datetime.timedelta(days=100)).year
    # parse start parameter
    start_year = None
    start_date = None
    if start is not None:
        s = str(start).strip()
        if len(s) == 4 and s.isdigit():
            start_year = int(s)
        elif len(s) == 8 and s.isdigit():
            start_year = int(s[:4])
            start_date = s
        else:
            raise ValueError(f"start must be YYYY or YYYYMMDD, got: {start}")
    cf_start = max(_ETF_CF_START_YEAR, start_year) if start_year else _ETF_CF_START_YEAR
    fh_start = max(_ETF_FH_START_YEAR, start_year) if start_year else _ETF_FH_START_YEAR

    actions = []
    seen_keys = set()

    # ---- split / conversion ----
    # empty type = all fund types; ETF whitelist filters out non-ETFs
    for year in range(cf_start, end_year + 1):
        year_str = str(year)
        logging.verbose("fund_cf_em %s", year_str)
        df = common.safe_call(akshare.fund_cf_em, year=year_str, typ="")
        if df is None:
            logging.warning("Failed: fund_cf_em %s", year_str)
            return []
        for _, row in df.iterrows():
            code = str(row.get("基金代码", "")).strip()
            if not code:
                continue
            # only keep on-exchange ETFs
            if code not in etf_codes:
                continue

            code, __, __ = common.cna_code(code)
            ex_date = _fmt_date(row.get("拆分折算日"))
            if not _is_valid_date(ex_date):
                continue
            if start_date and ex_date < start_date:
                continue

            try:
                ratio = float(row.get("拆分折算", 0))
            except (ValueError, TypeError):
                continue
            if ratio <= 0:
                continue

            # ratio = new_shares / old_shares.
            # ratio > 1: split (more shares) -> Split, factor = ratio
            # ratio < 1: reverse split (fewer shares) -> ReverseSplit, factor = ratio
            if ratio > 1.0:
                action_type = "split"
                key_type = "Sp"
            else:
                action_type = "reverse_split"
                key_type = "RSp"
            factor = ratio

            event_key = f"{code}:{ex_date}:{key_type}"
            if event_key in seen_keys:
                continue
            seen_keys.add(event_key)

            actions.append({
                "external_event_key": event_key,
                "code": code,
                "effective_date": ex_date,
                "type": action_type,
                "factor": round(factor, 6),
                "cash_value": 0.0,
            })

    # ---- cash dividend ----
    for year in range(fh_start, end_year + 1):
        year_str = str(year)
        logging.verbose("fund_fh_em %s", year_str)
        df = common.safe_call(akshare.fund_fh_em, year=year_str, typ="")
        if df is None:
            logging.warning("Failed: fund_fh_em %s", year_str)
            continue

        for _, row in df.iterrows():
            code = str(row.get("基金代码", "")).strip()
            if not code:
                continue
            # only keep on-exchange ETFs
            if code not in etf_codes:
                continue

            code, __, __ = common.cna_code(code)
            ex_date = _fmt_date(row.get("除息日期"))
            if not _is_valid_date(ex_date):
                continue
            if start_date and ex_date < start_date:
                continue

            cash_str = row.get("分红", "")
            try:
                cash_per_share = float(cash_str)  # yuan per share
            except (ValueError, TypeError):
                continue
            if cash_per_share <= 0:
                continue

            event_key = f"{code}:{ex_date}:CDiv"
            if event_key in seen_keys:
                continue
            seen_keys.add(event_key)

            actions.append({
                "external_event_key": event_key,
                "code": code,
                "effective_date": ex_date,
                "type": "cash_dividend",
                "factor": 1.0,
                "cash_value": round(cash_per_share, 6),
            })

    actions.sort(key=lambda a: (a["effective_date"], a["external_event_key"]))
    return actions


# =============================================================================
# Helpers
# =============================================================================

_etf_code_set_cache = None
def _get_etf_code_set():
    """
    Return set of 6-digit codes of all on-exchange ETFs (sina).
    Cached after first call.
    """
    global _etf_code_set_cache
    if _etf_code_set_cache is not None:
        return _etf_code_set_cache

    df = common.safe_call(akshare.fund_etf_category_sina, symbol="ETF基金")
    if df is None or len(df) == 0:
        logging.error("Failed to fetch ETF category list")
        _etf_code_set_cache = set()
        return _etf_code_set_cache

    codes = set()
    for _, row in df.iterrows():
        code = str(row.get("代码", "")).strip().lower()
        # strip sz/sh prefix
        if code.startswith("sh") or code.startswith("sz"):
            code = code[2:]
        if code:
            codes.add(code)

    _etf_code_set_cache = codes
    logging.info(f"ETF whitelist: {len(codes)} funds")
    return codes


def _normalize_code(code):
    """Strip sh/sz prefix if present; return (bare_code, prefix_or_empty)."""
    code = code.strip().lower()
    if code.startswith("sh") or code.startswith("sz"):
        return code[2:], code[:2]
    return code, ""


def _fmt_date(val):
    """Convert YYYY-MM-DD / datetime / NaT to YYYYMMDD string; empty if invalid."""
    if val is None:
        return ""
    s = str(val).strip()
    if not s or s == "NaT" or s.lower() == "nan":
        return ""
    s = s.replace("-", "").replace("/", "")
    return s[:8] if len(s) >= 8 else ""


def _is_valid_date(s):
    d = _fmt_date(s)
    return len(d) == 8 and d.isdigit()


# =============================================================================
# CLI entry point
# =============================================================================

if __name__ == "__main__":
    sys.exit(main(sys.argv))
