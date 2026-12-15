"""
zta.py - streaming technical analysis indicator library

Streaming indicator computation:
- Each feed of one bar produces the indicator value for that bar (None when not enough data).
- Multi-granularity aggregation: feeding a list of bars first aggregates them into one bar,
  enabling weekly/monthly-level indicator calculation.

ReturnStats computation:
- Overall + per-year metrics:
- total return, annualized return (CAGR), volatility, max drawdown, Sharpe ratio.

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
import sys


def main(argv):
    boller = BOLL()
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
    res = boller.value
    print("Calculated:", res)
    groundtruth = { "mid": 43.55, "upper": 46.22, "lower": 40.87 }
    print("Ground truth:", groundtruth)
    for k in res.keys():
        if not math.isclose(res[k], groundtruth[k], abs_tol=0.005):
            raise Exception(f"ERROR Mismatch {k}: {groundtruth[k]} {res[k]}")
    print("OK")


def aggregate_bars(bars):
    """
    Aggregate a batch of OHLCV bars into a single bar.
    open = first bar's open; close = last bar's close; high = max; low = min; volume = sum.
    Missing fields are omitted from the result.
    """
    if not bars:
        return {}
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

    feed(dict)  — feed one bar, return the current indicator value; None if not enough data
    feed(list)  — first aggregate the list into one bar, then feed it, supporting
                   coarser granularities like weekly / monthly
    """

    def __init__(self, price_field='close'):
        self.price_field = price_field

    def _normalize(self, bar_or_bars):
        """Normalize input to a single bar dict. A list input is aggregated first."""
        if isinstance(bar_or_bars, list):
            return aggregate_bars(bar_or_bars)
        return bar_or_bars

    def _get_price(self, bar):
        """Get the price field from a bar; return None if missing."""
        return bar.get(self.price_field)

    def feed(self, bar_or_bars):
        """
        Feed one bar (or a batch of bars to be aggregated), return the current indicator value.
        Returns None when not enough data or price is missing.
        """
        bar = self._normalize(bar_or_bars)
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

    @property
    def value(self):
        """Current indicator value (read-only, does not feed new data). None when not enough data."""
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

    @property
    def value(self):
        if len(self._window) == self.period:
            return self._sum / self.period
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

    @property
    def value(self):
        if len(self._window) >= self._max_period:
            return self._calc()
        return None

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

	@property
	def value(self):
		"""Current LRL value dict, or None if window not full."""
		if len(self._window) == self.period:
			return self._calc()
		return None

	def extrapolate(self, days):
		"""
		Extrapolate the regression line `days` bars beyond the current bar.
		days=0 gives the current value; days=1 gives the next-bar extrapolation, etc.
		Returns None if the window is not yet full.
		"""
		if len(self._window) != self.period:
			return None
		calc = self._calc()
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
            # first data point — no daily return yet
            self._full.start(date, value)
            self._years[year] = self.__class__._PeriodStats()
            self._years[year].start(date, value)
            self._current_year = year
            self._prev_value = value
            self._prev_date = date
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
        Each value is a dict: {total_return, annualized_return, volatility,
        max_drawdown, sharpe_ratio}, or None if insufficient data.
        """
        out = {'all': self._full.metrics(self.risk_free, self.annual_days)}
        for year in sorted(self._years.keys()):
            out[year] = self._years[year].metrics(self.risk_free, self.annual_days)
        return out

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
            total_ret = self.end_value / self.start_value - 1.0
            calendar_days = (self.end_date - self.start_date).days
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
                'total_return': total_ret,
                'annualized_return': cagr,
                'volatility': annual_vol,
                'max_drawdown': self.max_dd,
                'sharpe_ratio': sharpe,
                'buy': self.buy_count,
                'sell': self.sell_count,
            }


if __name__ == "__main__":
    sys.exit(main(sys.argv))
