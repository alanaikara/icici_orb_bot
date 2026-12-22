"""b6 level / structure filters for the RSI(14) 1-min screening engine.

Each func(df) -> (ce_mask, pe_mask), boolean Series on df.index.
Only current and past data is used. Previous-day values come from completed
days only (daily table shifted by one DAY, then mapped back to minutes).
"""
import numpy as np
import pandas as pd


def _daily(df):
    g = df.groupby('date')
    return pd.DataFrame({'h': g['high'].max(), 'l': g['low'].min(), 'c': g['close'].last()})


def _prev_day(df):
    """Previous completed day's high, low, close, mapped to each minute."""
    sh = _daily(df).shift(1)
    ph = df['date'].map(sh['h']).astype(float)
    pl = df['date'].map(sh['l']).astype(float)
    pc = df['date'].map(sh['c']).astype(float)
    return ph, pl, pc


def _bool(ce, pe):
    return ce.fillna(False).astype(bool), pe.fillna(False).astype(bool)


def NEAR_PDL(df):
    ph, pl, _ = _prev_day(df)
    c = df['close']
    ce = (c - pl).abs() <= 0.002 * pl
    pe = (c - ph).abs() <= 0.002 * ph
    return _bool(ce, pe)


def BELOW_PDL(df):
    ph, pl, _ = _prev_day(df)
    c = df['close']
    return _bool(c < pl, c > ph)


def PIVOT_S1(df):
    ph, pl, pc = _prev_day(df)
    P = (ph + pl + pc) / 3.0
    S1 = 2 * P - ph
    R1 = 2 * P - pl
    c = df['close']
    return _bool(c <= S1, c >= R1)


def ORB_RECLAIM(df):
    tod = df['tod']
    d = df['date']
    c = df['close']
    in_orb = (tod >= 555) & (tod <= 569)          # 09:15 .. 09:29 bars
    orb_lo = df['low'].where(in_orb).groupby(d).cummin().groupby(d).ffill()
    orb_hi = df['high'].where(in_orb).groupby(d).cummax().groupby(d).ffill()
    after = tod >= 570                             # after 09:30
    day_low = df['low'].groupby(d).cummin()
    day_high = df['high'].groupby(d).cummax()
    ce = after & (day_low < orb_lo) & (c > orb_lo)
    pe = after & (day_high > orb_hi) & (c < orb_hi)
    return _bool(ce, pe)


def DROP_HALF(df):
    op = df['open'].groupby(df['date']).transform('first')
    c = df['close']
    return _bool(c <= op * 0.995, c >= op * 1.005)


def DROP_ONEHALF(df):
    op = df['open'].groupby(df['date']).transform('first')
    c = df['close']
    return _bool(c <= op * 0.985, c >= op * 1.015)


def MIDDAY(df):
    m = (df['tod'] >= 660) & (df['tod'] <= 810)    # 11:00 .. 13:30
    return _bool(m, m)


def RANGE_DONE(df):
    d = df['date']
    c = df['close']
    rh = df['high'].groupby(d).cummax()
    rl = df['low'].groupby(d).cummin()
    rng = rh - rl
    daily = _daily(df)
    avg = (daily['h'] - daily['l']).rolling(14, min_periods=14).mean().shift(1)
    avg_m = d.map(avg).astype(float)
    wide = rng > avg_m
    ce = wide & ((c - rl) <= 0.2 * rng)
    pe = wide & ((rh - c) <= 0.2 * rng)
    return _bool(ce, pe)


def RSI15_LOW(df):
    # 15-min closes labelled by bar start L; bar L is complete at L+14 min.
    key = df.index.floor('15min')
    bar_close = df['close'].groupby(key).last()
    dlt = bar_close.diff()
    g = dlt.clip(lower=0).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    l = (-dlt.clip(upper=0)).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    rsi_b = (100 - 100 / (1 + g / l)).where(l != 0, 100.0)
    # last completed bar at minute t: label floor(t - 14 min, 15min)
    comp_key = (df.index - pd.Timedelta(minutes=14)).floor('15min')
    r15 = pd.Series(rsi_b.reindex(comp_key).values, index=df.index)
    return _bool(r15 < 40, r15 > 60)


FILTERS = {
    'NEAR_PDL': NEAR_PDL,
    'BELOW_PDL': BELOW_PDL,
    'PIVOT_S1': PIVOT_S1,
    'ORB_RECLAIM': ORB_RECLAIM,
    'DROP_HALF': DROP_HALF,
    'DROP_ONEHALF': DROP_ONEHALF,
    'MIDDAY': MIDDAY,
    'RANGE_DONE': RANGE_DONE,
    'RSI15_LOW': RSI15_LOW,
}
