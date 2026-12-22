"""Candle-pattern filters for the RSI(14) 1-min swarm engine.

Each func(df) -> (ce_mask, pe_mask) boolean Series on df.index.
Only past/current bars are used (shift(k) with k >= 0, rolling windows ending at the current bar).
Shifted references are also required to be on the same calendar day, so no pattern spans overnight.
"""
import numpy as np
import pandas as pd


def _bool(x, index):
    return pd.Series(np.asarray(x, dtype=bool), index=index)


def _same(df, k):
    # True where bar t-k belongs to the same day as bar t
    return np.array((df.date == df.date.shift(k)).fillna(False).values, dtype=bool)


def _parts(df):
    o, h, l, c = df.open.values, df.high.values, df.low.values, df.close.values
    body = np.abs(c - o)
    top = np.maximum(o, c)
    bot = np.minimum(o, c)
    upper = h - top
    lower = bot - l
    rng = h - l
    return o, h, l, c, body, upper, lower, rng


# 1. HAMMER: lower wick >= 2x body, upper wick <= body, body > 0. PE = shooting star (mirror).
def hammer(df):
    o, h, l, c, body, upper, lower, rng = _parts(df)
    ce = (body > 0) & (lower >= 2 * body) & (upper <= body)
    pe = (body > 0) & (upper >= 2 * body) & (lower <= body)
    return _bool(ce, df.index), _bool(pe, df.index)


# 2. ENGULF: bullish engulfing (prev red, this green, this body covers prev body). PE = bearish engulfing.
def engulf(df):
    o, h, l, c = df.open.values, df.high.values, df.low.values, df.close.values
    po = np.roll(o, 1); pc = np.roll(c, 1)
    sd = _same(df, 1); sd[0] = False
    prev_red = pc < po
    prev_green = pc > po
    this_green = c > o
    this_red = c < o
    ce = sd & prev_red & this_green & (o <= pc) & (c >= po)
    pe = sd & prev_green & this_red & (o >= pc) & (c <= po)
    return _bool(ce, df.index), _bool(pe, df.index)


# 3. RED3_GREEN: 3 red bars in a row, then this bar green. PE = 3 green then red.
def red3_green(df):
    o, c = df.open.values, df.close.values
    red = c < o
    green = c > o
    n = len(df)
    ok1 = _same(df, 1); ok2 = _same(df, 2); ok3 = _same(df, 3)
    r1 = np.roll(red, 1); r2 = np.roll(red, 2); r3 = np.roll(red, 3)
    g1 = np.roll(green, 1); g2 = np.roll(green, 2); g3 = np.roll(green, 3)
    ce = ok1 & ok2 & ok3 & r1 & r2 & r3 & green
    pe = ok1 & ok2 & ok3 & g1 & g2 & g3 & red
    # roll wraps around at index 0..2; those rows fail the same-day checks already
    return _bool(ce, df.index), _bool(pe, df.index)


# 4. HA_FLIP: Heikin Ashi candle turns green after red. PE = red after green.
def ha_flip(df):
    o, h, l, c = (df.open.values.astype(float), df.high.values.astype(float),
                  df.low.values.astype(float), df.close.values.astype(float))
    n = len(df)
    ha_c = (o + h + l + c) / 4.0
    ha_o = np.empty(n)
    if n:
        ha_o[0] = (o[0] + c[0]) / 2.0
    for i in range(1, n):
        ha_o[i] = (ha_o[i - 1] + ha_c[i - 1]) / 2.0
    ha_green = ha_c > ha_o
    ha_red = ha_c < ha_o
    # previous HA candle, same day only
    sd = _same(df, 1)
    pg = np.roll(ha_green, 1); pr = np.roll(ha_red, 1)
    ce = sd & ha_green & pr
    pe = sd & ha_red & pg
    return _bool(ce, df.index), _bool(pe, df.index)


# 5. INSIDE_BREAK: previous bar was inside the bar before it, and this close breaks previous high (PE: below previous low).
def inside_break(df):
    h, l, c = df.high.values, df.low.values, df.close.values
    hp1 = np.roll(h, 1); lp1 = np.roll(l, 1)   # previous bar
    hp2 = np.roll(h, 2); lp2 = np.roll(l, 2)   # bar before previous
    sd1 = _same(df, 1); sd2 = _same(df, 2)
    inside_prev = (hp1 <= hp2) & (lp1 >= lp2) & sd1 & sd2
    ce = inside_prev & (c > hp1)
    pe = inside_prev & (c < lp1)
    return _bool(ce, df.index), _bool(pe, df.index)


# 6. LONG_WICK: lower wick > 60% of range and range > 1.5x avg range of last 20 bars. PE = upper-wick mirror.
def long_wick(df):
    o, h, l, c, body, upper, lower, rng = _parts(df)
    avg = pd.Series(rng, index=df.index).rolling(20, min_periods=20).mean().values
    big = rng > 1.5 * avg  # NaN -> False during warm-up
    ce = (rng > 0) & (lower > 0.6 * rng) & big
    pe = (rng > 0) & (upper > 0.6 * rng) & big
    return _bool(ce, df.index), _bool(pe, df.index)


# 7. CLOSE_TOP: close in top 25% of range and low is lowest low of last 10 bars. PE = close in bottom 25%, high is highest of last 10.
def close_top(df):
    h, l, c = df.high.values, df.low.values, df.close.values
    rng = h - l
    low10 = pd.Series(l, index=df.index).rolling(10, min_periods=10).min().values
    high10 = pd.Series(h, index=df.index).rolling(10, min_periods=10).max().values
    with np.errstate(divide='ignore', invalid='ignore'):
        pos = (c - l) / rng
    ce = (rng > 0) & (pos >= 0.75) & (l == low10)
    pe = (rng > 0) & (pos <= 0.25) & (h == high10)
    return _bool(ce, df.index), _bool(pe, df.index)


FILTERS = {
    'HAMMER': hammer,
    'ENGULF': engulf,
    'RED3_GREEN': red3_green,
    'HA_FLIP': ha_flip,
    'INSIDE_BREAK': inside_break,
    'LONG_WICK': long_wick,
    'CLOSE_TOP': close_top,
}
