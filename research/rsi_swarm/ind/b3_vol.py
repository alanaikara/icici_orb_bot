"""Batch 3: volatility / band / stretch indicator filters for engine.py.

Every filter uses only current and past bars (rolling, ewm, expanding, shift(1)).
No shift(-k), no center=True. Output masks are bool Series on df.index.
"""
import numpy as np
import pandas as pd


def _bool(s, index):
    return s.reindex(index).fillna(False).astype(bool)


def _tr(df):
    prev_c = df['close'].shift(1)
    return pd.concat([df['high'] - df['low'],
                      (df['high'] - prev_c).abs(),
                      (df['low'] - prev_c).abs()], axis=1).max(axis=1)


def _atr14(df):
    return _tr(df).rolling(14, min_periods=14).mean()


def _boll(df, n=20, k=2.0):
    mid = df['close'].rolling(n, min_periods=n).mean()
    sd = df['close'].rolling(n, min_periods=n).std(ddof=0)
    return mid, mid + k * sd, mid - k * sd


# 1. BB_REENTRY: close was outside the band on prev bar and is back inside now.
def bb_reentry(df):
    c = df['close']
    _, up, lo = _boll(df)
    ce = (c.shift(1) < lo.shift(1)) & (c > lo)
    pe = (c.shift(1) > up.shift(1)) & (c < up)
    return _bool(ce, df.index), _bool(pe, df.index)


# 2. KELTNER_LOW: close beyond EMA20 -/+ 2*ATR14.
def keltner_low(df):
    c = df['close']
    ema = c.ewm(span=20, adjust=False, min_periods=20).mean()
    atr = _atr14(df)
    ce = c < ema - 2 * atr
    pe = c > ema + 2 * atr
    return _bool(ce, df.index), _bool(pe, df.index)


# 3. DONCHIAN_RECLAIM: bar makes a 20-bar low but closes in upper half (mirror for PE).
def donchian_reclaim(df):
    h, l, c = df['high'], df['low'], df['close']
    mid = (h + l) / 2
    ll = l.rolling(20, min_periods=20).min()
    hh = h.rolling(20, min_periods=20).max()
    ce = (l <= ll) & (c >= mid)
    pe = (h >= hh) & (c <= mid)
    return _bool(ce, df.index), _bool(pe, df.index)


# 4. ATR_EXPAND: ATR14 > 1.5 x its 100-bar mean, plus close vs EMA20 side.
def atr_expand(df):
    c = df['close']
    atr = _atr14(df)
    avg = atr.rolling(100, min_periods=100).mean()
    ema = c.ewm(span=20, adjust=False, min_periods=20).mean()
    expanded = atr > 1.5 * avg
    ce = expanded & (c < ema)
    pe = expanded & (c > ema)
    return _bool(ce, df.index), _bool(pe, df.index)


# 5. ZSCORE_LOW: z-score of close vs 60-bar mean/std.
def zscore_low(df):
    c = df['close']
    m = c.rolling(60, min_periods=60).mean()
    s = c.rolling(60, min_periods=60).std(ddof=0)
    z = (c - m) / s.replace(0, np.nan)
    ce = z < -2.5
    pe = z > 2.5
    return _bool(ce, df.index), _bool(pe, df.index)


# 6. DAY_AVG_STRETCH: close vs running (per-day, since first bar) mean of typical price.
def day_avg_stretch(df):
    c = df['close']
    tp = (df['high'] + df['low'] + c) / 3
    day = df['date'].values
    cum = tp.groupby(day).cumsum()
    cnt = tp.groupby(day).cumcount() + 1
    davg = cum / cnt
    ce = c < davg * (1 - 0.005)
    pe = c > davg * (1 + 0.005)
    return _bool(ce, df.index), _bool(pe, df.index)


# 7. BB_SQUEEZE_BREAK: band width was in lowest 20% of last 200 bars on prev bar,
#    then close breaks the band this bar (CE above upper, PE below lower).
def bb_squeeze_break(df):
    c = df['close']
    mid, up, lo = _boll(df)
    width = (up - lo) / mid.replace(0, np.nan)
    thr = width.rolling(200, min_periods=200).quantile(0.2)
    squeeze = (width <= thr)
    sq_prev = squeeze.shift(1).fillna(False).astype(bool)
    ce = sq_prev & (c > up) & (c.shift(1) <= up.shift(1))
    pe = sq_prev & (c < lo) & (c.shift(1) >= lo.shift(1))
    return _bool(ce, df.index), _bool(pe, df.index)


FILTERS = {
    'BB_REENTRY': bb_reentry,
    'KELTNER_LOW': keltner_low,
    'DONCHIAN_RECLAIM': donchian_reclaim,
    'ATR_EXPAND': atr_expand,
    'ZSCORE_LOW': zscore_low,
    'DAY_AVG_STRETCH': day_avg_stretch,
    'BB_SQUEEZE_BREAK': bb_squeeze_break,
}
