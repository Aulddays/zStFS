"""
zta.py - streaming technical analysis indicator library

Streaming indicator computation:
- Supported indicators: MA, BOLL, LRL (LinearReg Line)
- Each feed of one bar produces the indicator value for that bar (None when not enough data).
- Multi-granularity aggregation: feeding a list of bars first aggregates them into one bar,
  enabling weekly/monthly-level indicator calculation.

ReturnStats computation:
- Overall + per-year metrics:
- total return, annualized return (CAGR), volatility, max drawdown, Sharpe ratio.

StEvaluator:
- Multi-code strategy evaluator tracking cash, holdings, trades and fees.
- Provides portfolio/per-code performance, market value and exposure.

Usage:
    ma = MA(period=5)
    for bar in daily_bars:
        val = ma.feed(bar)   # one value per day
        if val is not None:
            print(val)

    # weekly MA
    ma_w = MA(period=10)
    for week in weekly_batches:   # week is a list of bar dicts
        val = ma_w.feed(week)     # aggregated internally, then weekly MA is computed

    # Return
    rs = ReturnStats(risk_free=0.0, annual_days=252)
    rs.feed('20240601', 1.0)
    ...
    result = rs.result()   # -> {'all': {...}, '2024': {...}, '2025': {...}, ...}

Bar format: { "open": 1.0, "high": 1.2, "low": 0.9, "close": 1.1, "volume": 1000 }
Feilds may be missing if the target indicator does not requre it

"""

from collections import deque
import copy
import datetime
import math
import numbers
import sys


def main(argv):
    boller = BOLL()
    lrler = LRL(20)
    data = [
        {"time": "20261112", "close": 43.44},
        {"time": "20261113", "close": 42.67},
        {"time": "20261116", "close": 42.2},
        {"time": "20261117", "close": 42.31},
        {"time": "20261118", "close": 42.29},
        {"time": "20261119", "close": 42.21},
        {"time": "20261120", "close": 40.71},
        {"time": "20261123", "close": 42.55},
        {"time": "20261124", "close": 42.38},
        {"time": "20261125", "close": 42.95},
        {"time": "20261126", "close": 44.15},
        {"time": "20261127", "close": 45.05},
        {"time": "20261130", "close": 44.92},
        {"time": "20261201", "close": 44.5},
        {"time": "20261202", "close": 43.93},
        {"time": "20261203", "close": 44.46},
        {"time": "20261204", "close": 45.2},
        {"time": "20261207", "close": 44.57},
        {"time": "20261208", "close": 45.46},
        {"time": "20261209", "close": 44.95},
    ]
    for bar in data:
        print(bar)
        boller.feed(bar)
        lrler.feed(bar["close"])
    res = boller.value()
    print("Calculated:", res)
    groundtruth = { "mid": 43.55, "upper": 46.22, "lower": 40.87 }
    print("Ground truth:", groundtruth)
    for k in res.keys():
        if not math.isclose(res[k], groundtruth[k], abs_tol=0.005):
            raise Exception(f"ERROR Mismatch {k}: {groundtruth[k]} {res[k]}")
    print(lrler.value(), lrler.extrapolate(1))
    print("OK")


def aggregate_bars(bars):
    """
    Aggregate a batch of OHLCV bar dicts into one, or a list of values into one value:
    open = first open; close = last close; high = max; low = min; volume = sum.
    Missing fields are omitted.
    A list of numbers aggregates to the last number (same as close = last close).
    """
    if not bars:
        return {}
    if isinstance(bars[0], numbers.Number): # value list
        return bars[-1]
    result = {}
    first = bars[0]
    last = bars[-1]
    if 'open' in first:
        result['open'] = first['open']
    if 'close' in last:
        result['close'] = last['close']
    highs = [b['high'] for b in bars if 'high' in b]
    if highs:
        result['high'] = max(highs)
    lows = [b['low'] for b in bars if 'low' in b]
    if lows:
        result['low'] = min(lows)
    volumes = [b['volume'] for b in bars if 'volume' in b]
    if volumes:
        result['volume'] = sum(volumes)
    return result


# ---------------------------------------------------------------------------
#  indicator base class

class Indicator:
    """
    Base class for streaming indicators.

    feed(dict)   — feed one bar, return the current indicator value; None if not enough data
    feed(number) — feed one price
    feed(list)   — first aggregate the list (bars/values) into one, then feed it, supporting
                    coarser granularities like weekly / monthly
    """

    def __init__(self, price_field='close'):
        self.price_field = price_field

    def _normalize(self, bar_or_bars):
        """Aggregate a list input; pass a single bar/price through."""
        if isinstance(bar_or_bars, list):
            return aggregate_bars(bar_or_bars)
        return bar_or_bars

    def _get_price(self, bar):
        """Get the price field from a bar; return None if missing."""
        return bar.get(self.price_field)

    def feed(self, bar_or_bars):
        """
        Feed one bar/price (or a batch of bars/prices to be aggregated), return the current indicator value.
        Returns None when not enough data or price is missing.
        """
        bar = self._normalize(bar_or_bars)
        if isinstance(bar, numbers.Number) and not isinstance(bar, bool):
            price = bar
        else:
            price = self._get_price(bar)
        if price is None:
            return None
        return self._update(price)

    def _update(self, price):
        """Subclass implements: consume one price, update internal state, return indicator value."""
        raise NotImplementedError

    def fork(self):
        """
        Create an independent copy of this indicator with the same internal state.
        The fork can be fed new data without affecting the original.
        """
        return copy.deepcopy(self)

    def value(self, accept_incomplete=False):
        """
        Current indicator value (does not feed new data); None when not enough data.
        accept_incomplete=True computes over the available prefix while the window
        is still filling, if applicable.
        """
        raise NotImplementedError


# ---------------------------------------------------------------------------
#  MA - simple moving average

class MA(Indicator):
    """
    Simple Moving Average.

    period:       window length
    price_field:  price field to use, default 'close'
    """

    def __init__(self, period, price_field='close'):
        super().__init__(price_field)
        if period <= 0:
            raise ValueError("MA period must be positive")
        self.period = period
        self._window = deque(maxlen=period)
        self._sum = 0.0

    def _update(self, price):
        # Subtract oldest, append newest — O(1) sliding window update
        if len(self._window) == self.period:
            self._sum -= self._window[0]
        self._window.append(price)
        self._sum += price
        if len(self._window) == self.period:
            return self._sum / self.period
        return None

    def value(self, accept_incomplete=False):
        n = len(self._window)
        if n == self.period:
            return self._sum / self.period
        if accept_incomplete and n > 0:
            return self._sum / n
        return None

    def reset(self):
        self._window.clear()
        self._sum = 0.0


# ---------------------------------------------------------------------------
#  BOLL - Bollinger Bands

class BOLL(Indicator):
    """
    Bollinger Bands.

    period:       MA (middle band) period, default 20
    std_period:   std dev period; None means same as period (default)
    k:            std dev multiplier, default 2.0
    price_field:  price field to use, default 'close'

    Returns dict: {'upper': ..., 'mid': ..., 'lower': ...}
    Output is available only when both windows are full.
    """

    def __init__(self, period=20, std_period=None, k=2.0, price_field='close'):
        super().__init__(price_field)
        if period <= 0:
            raise ValueError("BOLL period must be positive")
        if std_period is None:
            std_period = period
        if std_period <= 1:
            raise ValueError("BOLL std_period must be >= 2")
        self.period = period
        self.std_period = std_period
        self.k = k
        self._max_period = max(period, std_period)
        self._window = deque()
        self._ma_sum = 0.0
        self._std_sum = 0.0
        self._std_sum_sq = 0.0

    def _update(self, price):
        self._window.append(price)
        self._ma_sum += price
        self._std_sum += price
        self._std_sum_sq += price * price

        # index of the element falling out of each window on this tick;
        # negative means the window isn't full yet (nothing to drop).
        ma_out = len(self._window) - self.period - 1
        if ma_out >= 0:
            self._ma_sum -= self._window[ma_out]

        std_out = len(self._window) - self.std_period - 1
        if std_out >= 0:
            self._std_sum -= self._window[std_out]
            self._std_sum_sq -= self._window[std_out] * self._window[std_out]

        # drop the oldest element when master window is oversize
        if len(self._window) > self._max_period:
            self._window.popleft()

        if len(self._window) >= self._max_period:
            return self._calc()
        return None

    def _calc(self):
        mid = self._ma_sum / self.period
        mean = self._std_sum / self.std_period
        # standard deviation (Bessel's correction): divide by N-1
        variance = (self._std_sum_sq / self.std_period - mean * mean) * self.std_period / (self.std_period - 1)
        if variance < 0:
            variance = 0.0
        std = math.sqrt(variance)
        return {
            'upper': mid + self.k * std,
            'mid': mid,
            'lower': mid - self.k * std,
        }

    def value(self, accept_incomplete=False):
        n = len(self._window)
        if n >= self._max_period:
            return self._calc()
        if not accept_incomplete:
            return None

        # The mean and std windows fill independently; use each prefix length.
        ma_n = min(n, self.period)
        std_n = min(n, self.std_period)
        # Bessel std divides by std_n - 1, so std needs at least 2 points.
        if std_n < 2:
            return None

        mid = self._ma_sum / ma_n
        std_mean = self._std_sum / std_n
        variance = (self._std_sum_sq / std_n - std_mean * std_mean) * std_n / (std_n - 1)
        if variance < 0:
            variance = 0.0
        std = math.sqrt(variance)
        return {
            'upper': mid + self.k * std,
            'mid': mid,
            'lower': mid - self.k * std,
        }

    def reset(self):
        self._window.clear()
        self._ma_sum = 0.0
        self._std_sum = 0.0
        self._std_sum_sq = 0.0


# ---------------------------------------------------------------------------
#  LRL - Linear Regression Line (rolling)

class LRL(Indicator):
    """
    Rolling Linear Regression Line.

    For each bar, fits a line y = slope * x + intercept over the most recent
    `period` prices
        value = slope * (period - 1) + intercept

    In addition, `extrapolate(days)` returns the fitted value advanced by
    `days` bars beyond the current one, using the latest slope/intercept.

    period:       window length
    price_field:  price field to use, default 'close'

    Returns dict: {'value': ..., 'slope': ..., 'intercept': ...}
    """

    def __init__(self, period, price_field='close'):
        super().__init__(price_field)
        if period <= 1:
            raise ValueError("LRL period must be >= 2")
        self.period = period
        self._window = deque(maxlen=period)
        # running sums for O(1) update of slope/intercept
        self._sum_y = 0.0
        self._sum_xy = 0.0
        # precomputed x constants: x_i = i for i in 0..period-1
        self._sum_x = (period - 1) * period / 2.0
        self._sum_x2_const = 0.0
        for i in range(period):
            self._sum_x2_const += i * i

    def _update(self, price):
        pre_len = len(self._window)
        was_full = (pre_len == self.period)

        if was_full:
            # Drop oldest (at x=0), shift remaining bars left by one position.
            # After shift, every y_i's x decreases by 1, so sum_xy decreases by sum_y.
            oldest = self._window[0]
            self._window.popleft()
            self._sum_y -= oldest
            self._sum_xy -= self._sum_y
            # sum_x2 is constant over a full window (same set of x indices 0..period-1)

        # New bar goes at x = pre_len (filling) or x = period-1 (full, after drop + shift).
        x_pos = pre_len if not was_full else self.period - 1
        self._window.append(price)
        self._sum_y += price
        self._sum_xy += price * x_pos

        if len(self._window) == self.period:
            return self._calc()
        return None

    def _calc(self):
        n = self.period
        sum_x2 = self._sum_x2_const  # constant when window is full
        # slope = (n*sum_xy - sum_x*sum_y) / (n*sum_x2 - sum_x^2)
        denom = n * sum_x2 - self._sum_x * self._sum_x
        if denom == 0:
            slope = 0.0
            intercept = self._sum_y / n
        else:
            slope = (n * self._sum_xy - self._sum_x * self._sum_y) / denom
            intercept = (self._sum_y - slope * self._sum_x) / n
        # value at the rightmost bar (x = period - 1)
        value = slope * (n - 1) + intercept
        return {
            'value': value,
            'slope': slope,
            'intercept': intercept,
        }

    def value(self, accept_incomplete=False):
        n = len(self._window)
        if n == self.period:
            return self._calc()
        # A line needs 2 points; x positions during fill are 0..n-1.
        if not accept_incomplete or n < 2:
            return None
        sum_x = n * (n - 1) / 2.0
        sum_x2 = (n - 1) * n * (2 * n - 1) / 6.0
        denom = n * sum_x2 - sum_x * sum_x
        slope = (n * self._sum_xy - sum_x * self._sum_y) / denom
        intercept = (self._sum_y - slope * sum_x) / n
        return {
            'value': slope * (n - 1) + intercept,
            'slope': slope,
            'intercept': intercept,
        }

    def extrapolate(self, days, accept_incomplete=False):
        """
        Extrapolate the regression line `days` bars beyond the current bar.
        days=0 gives the current value; days=1 gives the next-bar extrapolation.
        Returns None below the minimum 2 points, or when incomplete is rejected.
        """
        calc = self.value(accept_incomplete)
        if calc is None:
            return None
        return calc['value'] + calc['slope'] * days

    def reset(self):
        self._window.clear()
        self._sum_y = 0.0
        self._sum_xy = 0.0


# ---------------------------------------------------------------------------
#  ReturnStats - portfolio / series performance metrics

class ReturnStats:
    """
    Compute performance metrics from a daily value series (e.g. NAV / equity curve).

    Interface:
        rs = ReturnStats(risk_free=0.0, annual_days=252)
        rs.feed('20240601', 1.0)
        rs.feed('20240602', 1.02)
        ...
        result = rs.result()   # -> {'all': {...}, '2024': {...}, '2025': {...}, ...}

    Metrics (per period):
        profit             — absolute value change (end - start)
        annualized_profit  — profit scaled by 365 / calendar days
        total_return       — total return over the period (end / start - 1)
        annualized_return  — CAGR, based on calendar days (365-day year)
        volatility         — annualized daily return std dev (annual_days = 252 by default)
        max_drawdown       — maximum peak-to-trough decline (0..1)
        sharpe_ratio       — (annualized_return - risk_free) / volatility

    Output includes one entry for the full period ('all') plus one per calendar year.
    """

    # risk_free is the baseline return for Sharpe-Ratio
    def __init__(self, risk_free=0.0, annual_days=252):
        self.risk_free = risk_free
        self.annual_days = annual_days
        self._prev_value = None
        self._prev_date = None
        self._full = self.__class__._PeriodStats()
        self._years = {}        # { '2024': _PeriodStats, ... }
        self._current_year = None

    def start(self, date_str, value):
        """
        Set the baseline before the first feed, if needed

        The return will be produced from this baseline.
        If start() is not called, the first feeded value is treated as baseline.
        """
        if self._prev_date is not None:
            raise RuntimeError("ReturnStats.start() must be called before the first feed")

        date = datetime.date(int(date_str[:4]), int(date_str[4:6]), int(date_str[6:8]))
        year = date_str[:4]
        self._full.start(date, value)
        self._years[year] = self.__class__._PeriodStats()
        self._years[year].start(date, value)
        self._current_year = year
        self._prev_value = value
        self._prev_date = date

    def feed(self, date_str, value, buy=0, sell=0):
        """
        Feed one daily data point.

        date_str: date in 'yyyymmdd' string format
        value:    NAV / price at that date
        buy:      number of buy trades on this day (default 0)
        sell:     number of sell trades on this day (default 0)
        """
        date = datetime.date(int(date_str[:4]), int(date_str[4:6]), int(date_str[6:8]))
        year = date_str[:4]

        if self._prev_value is None:
            # no explicit start — first data point only initializes the series
            self.start(date_str, value)
            self._full.buy_count += buy
            self._full.sell_count += sell
            self._years[year].buy_count += buy
            self._years[year].sell_count += sell
            return

        daily_ret = (value / self._prev_value) - 1.0

        # update full-period stats
        self._full.update(date, value, daily_ret, buy, sell)

        # update yearly stats — start a new year bucket on year change
        if year not in self._years:
            self._years[year] = self.__class__._PeriodStats()
            self._years[year].start_from_prev(self._prev_date, self._prev_value)
            self._current_year = year
        self._years[year].update(date, value, daily_ret, buy, sell)

        self._prev_value = value
        self._prev_date = date

    def result(self):
        """
        Return all computed metrics as a dict.
        Keys: 'all' for full period, plus one per calendar year (sorted).
        Each value is a dict: {profit, annualized_profit, total_return,
        annualized_return, volatility, max_drawdown, sharpe_ratio}, or None
        if insufficient data.
        """
        # print(self._full.start_value, self._full.end_value)
        out = {'all': self._full.metrics(self.risk_free, self.annual_days)}
        for year in sorted(self._years.keys()):
            out[year] = self._years[year].metrics(self.risk_free, self.annual_days)
        return out
    
    def getvalue(self):
        return self._prev_value

    def reset(self):
        """Clear all state."""
        self._prev_value = None
        self._prev_date = None
        self._full = self.__class__._PeriodStats()
        self._years.clear()
        self._current_year = None

    class _PeriodStats:
        """
        Running performance stats for one period (full range or a single year).

        Tracks: start/end value & date for total return / CAGR,
        running sum/sq of daily returns for volatility, running peak for max drawdown.
        """

        def __init__(self):
            self.start_date = None   # datetime.date
            self.start_value = None  # base value at start_date
            self.end_date = None
            self.end_value = None
            self.ret_sum = 0.0       # sum of simple daily returns
            self.ret_sq_sum = 0.0    # sum of squared daily returns
            self.n_returns = 0       # number of daily return observations
            self.peak = None         # running peak value
            self.max_dd = 0.0        # max drawdown (0..1)
            self.buy_count = 0       # total buy trade count
            self.sell_count = 0      # total sell trade count

        def start(self, date, value):
            """Initialize with the first data point — no daily return yet."""
            self.start_date = date
            self.start_value = value
            self.end_date = date
            self.end_value = value
            self.peak = value

        def start_from_prev(self, prev_date, prev_value):
            """
            Initialize a new year bucket: the year's total return starts from
            the last value of the previous year, and the first daily return
            will be added by the first update() call.
            """
            self.start_date = prev_date
            self.start_value = prev_value
            self.peak = prev_value

        def update(self, date, value, daily_ret, buy=0, sell=0):
            """Consume one daily return, the new value, and trade counts."""
            self.end_date = date
            self.end_value = value
            self.ret_sum += daily_ret
            self.ret_sq_sum += daily_ret * daily_ret
            self.n_returns += 1
            self.buy_count += buy
            self.sell_count += sell
            if value > self.peak:
                self.peak = value
            dd = 1.0 - value / self.peak
            if dd > self.max_dd:
                self.max_dd = dd

        def metrics(self, risk_free, annual_days):
            """
            Compute the full set of performance metrics.
            Returns None if no daily returns have been observed.
            """
            if self.start_value is None or self.n_returns == 0 or self.start_value == 0:
                return None
            profit = self.end_value - self.start_value
            total_ret = self.end_value / self.start_value - 1.0
            calendar_days = (self.end_date - self.start_date).days
            annualized_profit = profit * 365.0 / calendar_days if calendar_days > 0 else 0.0
            # CAGR — annualized return using calendar days (365-day year)
            if calendar_days > 0 and self.end_value > 0 and self.start_value > 0:
                cagr = (self.end_value / self.start_value) ** (365.0 / calendar_days) - 1.0
            else:
                cagr = 0.0
            # daily volatility from arithmetic returns
            mean_daily = self.ret_sum / self.n_returns
            var_daily = self.ret_sq_sum / self.n_returns - mean_daily * mean_daily
            if var_daily < 0:
                var_daily = 0.0
            daily_vol = math.sqrt(var_daily)
            annual_vol = daily_vol * math.sqrt(annual_days)
            # Sharpe ratio: CAGR / annualized vol (common retail convention)
            if annual_vol > 0:
                sharpe = (cagr - risk_free) / annual_vol
            else:
                sharpe = 0.0
            return {
                'profit': profit,
                'annualized_profit': annualized_profit,
                'total_return': total_ret,
                'annualized_return': cagr,
                'volatility': annual_vol,
                'max_drawdown': self.max_dd,
                'sharpe_ratio': sharpe,
                'buy': self.buy_count,
                'sell': self.sell_count,
            }


# ---------------------------------------------------------------------------
#  StEvaluator - strategy evaluator with multi-code holdings & fees

class StEvaluator:
    """
    Strategy performance evaluator.

    Tracks cash, per-code holdings, trades with fees, and computes:
    - overall portfolio return metrics (via ReturnStats), overall + per-year
    - per-code P&L, cumulative + per-year (each code has its own ReturnStats)

    Interface:
        ev = StEvaluator(init_cash=1000000, buy_fee=0.0003, sell_fee=0.0013)
        ev.buy(price=10.0, quantity=1000, code='600000')
        ev.sell(price=11.0, quantity=500, code='600000')
        ev.feed('20240601', {'600000': 10.5})
        result = ev.result()

    result() structure extends ReturnStats.result():
    - top-level keys are 'all' plus one per calendar year, exactly like
      ReturnStats.result(); each entry is the portfolio ReturnStats metrics
      plus a 'codes' dict
    """

    # Constant added to a code's cumulative P&L before feeding ReturnStats,
    # keeping the NAV-like series positive and avoiding division by zero.
    CODE_NAV_BASE = 10000.0

    def __init__(self, init_cash, buy_fee=0.0, sell_fee=0.0, risk_free=0.0, annual_days=252):
        self.init_cash = init_cash
        self.cash = init_cash
        self.buy_fee_rate = buy_fee
        self.sell_fee_rate = sell_fee
        self.holdings = {}			# {code: quantity}
        self.buy_cost = {}			# {code: cumulative buy cost incl fees}
        self.sell_proceeds = {}		# {code: cumulative sell proceeds net of fees}
        self._pending_buys = 0		# portfolio-level buy trades since last feed
        self._pending_sells = 0		# portfolio-level sell trades since last feed
        self._code_pending = {}		# {code: [buy_count, sell_count]} since last feed
        self._latest_prices = {}	# last known prices per code (from feed)
        self._risk_free = risk_free
        self._annual_days = annual_days
        self._rs = ReturnStats(risk_free=risk_free, annual_days=annual_days)
        self._code_rs = {}			# {code: dedicated ReturnStats}

    def _tracked_codes(self):
        """Codes that have a position or any buy/sell history."""
        return set(self.holdings) | set(self.buy_cost) | set(self.sell_proceeds)

    # Tolerance for floating-point quantity/cash comparisons.
    _EPS = 1e-12

    def buy(self, price, quantity, code=''):
        """
        Buy `quantity` shares of `code` at `price`.
        price does NOT include fees — buy fee is added to the cost.
        """
        if quantity <= 0:
            raise ValueError(f"StEvaluator.buy: quantity must be positive, got {quantity}")
        cost = price * quantity
        fee = cost * self.buy_fee_rate
        total_cost = cost + fee
        if not self.affordable(price, quantity):
            raise ValueError(
                f"StEvaluator.buy: insufficient cash, need {total_cost:.6f} "
                f"but available {self.cash:.6f} for code '{code}'"
            )
        self.cash -= total_cost
        self.holdings[code] = self.holdings.get(code, 0.0) + quantity
        self.buy_cost[code] = self.buy_cost.get(code, 0.0) + total_cost
        self._latest_prices[code] = price
        self._pending_buys += 1
        pending = self._code_pending.setdefault(code, [0, 0])
        pending[0] += 1

    def sell(self, price, quantity, code=''):
        """
        Sell `quantity` shares of `code` at `price`.
        price does NOT include fees — sell fee is deducted from proceeds.
        """
        if quantity <= 0:
            raise ValueError(f"StEvaluator.sell: quantity must be positive, got {quantity}")
        held = self.holdings.get(code, 0.0)
        if quantity > held and not math.isclose(quantity, held, rel_tol=self._EPS, abs_tol=self._EPS):
            raise ValueError(
                f"StEvaluator.sell: insufficient position for code '{code}', "
                f"try sell {quantity} but held {held}"
            )
        proceeds = price * quantity
        fee = proceeds * self.sell_fee_rate
        net_proceeds = proceeds - fee
        self.cash += net_proceeds
        remaining = held - quantity
        if remaining <= 0.0 or math.isclose(remaining, 0.0, rel_tol=self._EPS, abs_tol=self._EPS):
            self.holdings[code] = 0
        else:
            self.holdings[code] = remaining
        self.sell_proceeds[code] = self.sell_proceeds.get(code, 0.0) + net_proceeds
        self._latest_prices[code] = price
        self._pending_sells += 1
        pending = self._code_pending.setdefault(code, [0, 0])
        pending[1] += 1

    def getcash(self):
        """Return current cash balance."""
        return self.cash

    def affordable(self, price, quantity, cash=None):
        """
        Return whether buying `quantity` shares at `price` is affordable with
        `cash` (default: current cash), including the buy fee.
        """
        if cash is None:
            cash = self.cash
        total = price * quantity * (1.0 + self.buy_fee_rate)
        return total <= cash or math.isclose(total, cash, rel_tol=self._EPS, abs_tol=self._EPS)

    def buypower(self, price, cash=None):
        """
        Return the max integer share count buyable at `price` with `cash`
        (default: current cash), including the buy fee.
        """
        if cash is None:
            cash = self.cash
        if price <= 0:
            raise ValueError(f"StEvaluator.buypower: price must be positive, got {price}")
        qty = int(math.floor(cash / (price * (1.0 + self.buy_fee_rate))))
        # At an exact-integer boundary float division may round down to qty-1;
        # accept qty+1 when affordable.
        if self.affordable(price, qty + 1, cash):
            qty += 1
        return qty

    def position(self, code=None):
        """
        Return stock holdings.

        code None: a copy of {code: quantity} for all currently held codes.
        code given: the held quantity of that code (0 if not held).
        """
        if code is not None:
            return self.holdings.get(code, 0)
        if len(self.holdings) == 1 and "" in self.holdings:
            return self.holdings[""]
        return dict(self.holdings)

    def mktvalue(self, code=None):
        """
        Return holdings market value using each code's latest price.

        code None: scalar for the default code '', otherwise {code: market_value}.
        code given: that code's market value (0 if no position).
        """
        if code is not None:
            return self.holdings.get(code, 0) * self._latest_prices.get(code, 0.0)
        values = {
            c: qty * self._latest_prices.get(c, 0.0) for c, qty in self.holdings.items()
        }
        if len(values) == 1 and "" in values:
            return values[""]
        return values

    def exposure(self):
        """Return total holdings market value divided by total assets."""
        market_value = sum(
            qty * self._latest_prices.get(code, 0.0) for code, qty in self.holdings.items()
        )
        total_value = market_value + self.cash
        if total_value < 0.001:
            return 0.0
        return market_value / total_value

    def feed(self, date_str, value):
        """
        Feed one daily data point — mark holdings to market and update portfolio stats.

        date_str: date in 'yyyymmdd' string format
        value:    single price (for single/default code '') or {code: price} dict.
                  Must cover all currently held codes.
        """
        if isinstance(value, dict):
            prices = value
        else:
            prices = {'': value}

        # verify all currently held codes have a price
        for code in self.holdings:
            if code not in prices:
                raise ValueError(f"StEvaluator.feed: missing price for held code '{code}'")

        self._latest_prices.update(prices)

        # ---- portfolio level: total NAV = cash + holdings market value ----
        total_value = self.cash
        for code, qty in self.holdings.items():
            total_value += qty * prices[code]
        if self._rs._prev_value is None:
            # The evaluator starts at init_cash, so first-day fees and P&L are
            # included instead of being hidden in the initial baseline.
            self._rs.start(date_str, self.init_cash)
        self._rs.feed(date_str, total_value, self._pending_buys, self._pending_sells)
        self._pending_buys = 0
        self._pending_sells = 0

        # ---- per-code level: feed BASE + cumulative P&L to its own ReturnStats ----
        # Every tracked code is fed on every date, including closed codes (qty 0),
        # so their NAV series stays continuous (flat after exit).
        for code in self._tracked_codes():
            qty = self.holdings.get(code, 0)
            mv = qty * prices.get(code, 0.0)
            bc = self.buy_cost.get(code, 0.0)
            sp = self.sell_proceeds.get(code, 0.0)
            cum_pnl = sp + mv - bc
            nav = self.CODE_NAV_BASE + cum_pnl

            crs = self._code_rs.get(code)
            if crs is None:
                crs = ReturnStats(risk_free=self._risk_free, annual_days=self._annual_days)
                self._code_rs[code] = crs
                # Zero-P&L baseline; the feed below captures first-day fees and
                # P&L, so every period's end_value - start_value is true P&L.
                crs.start(date_str, self.CODE_NAV_BASE)

            buy_cnt, sell_cnt = self._code_pending.get(code, (0, 0))
            crs.feed(date_str, nav, buy_cnt, sell_cnt)

        self._code_pending.clear()

    @staticmethod
    def _code_period_entry(crs, period_stats):
        """
        Build one code's stats for a single ReturnStats period bucket.

        Ratio metrics are omitted because CODE_NAV_BASE is not the code's
        allocated capital; P&L amounts and trade counts are independent of it.
        """
        metrics = period_stats.metrics(crs.risk_free, crs.annual_days)
        if metrics is None:
            return {}
        return {
            'profit': metrics['profit'],
            'buy': metrics['buy'],
            'sell': metrics['sell'],
        }

    def result(self):
        """
        Return performance metrics.

        Top-level keys are 'all' plus one per calendar year, exactly matching
        ReturnStats.result(). Every entry is the portfolio ReturnStats metrics
        plus a 'codes' dict:

            {
              'all':  { ...portfolio metrics..., 'codes': {code: {...}} },
              '2024': { ...portfolio metrics..., 'codes': {code: {...}} },
              ...
            }

        Each code entry contains period P&L and trade counts:
            profit, buy, sell.
        Ratio metrics from the synthetic code NAV are omitted.
        The 'all' code entry additionally carries the current snapshot:
            buy_cost, sell_proceeds, market_value, quantity.
        """
        out = self._rs.result()

        for period_key in list(out.keys()):
            period_out = out[period_key]
            if period_out is None:
                period_out = {}
                out[period_key] = period_out

            codes_stats = {}
            for code, crs in self._code_rs.items():
                if period_key == 'all':
                    period_stats = crs._full
                else:
                    period_stats = crs._years.get(period_key)
                    if period_stats is None:
                        continue

                entry = self._code_period_entry(crs, period_stats)

                if period_key == 'all':
                    qty = self.holdings.get(code, 0)
                    bc = self.buy_cost.get(code, 0.0)
                    sp = self.sell_proceeds.get(code, 0.0)
                    mv = qty * self._latest_prices.get(code, 0.0)
                    entry['buy_cost'] = bc
                    entry['sell_proceeds'] = sp
                    entry['market_value'] = mv
                    entry['quantity'] = qty

                codes_stats[code] = entry

            period_out['codes'] = codes_stats

        return out

    def reset(self):
        """Clear all state."""
        self.cash = self.init_cash
        self.holdings.clear()
        self.buy_cost.clear()
        self.sell_proceeds.clear()
        self._pending_buys = 0
        self._pending_sells = 0
        self._code_pending.clear()
        self._latest_prices.clear()
        self._code_rs.clear()
        self._rs.reset()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
