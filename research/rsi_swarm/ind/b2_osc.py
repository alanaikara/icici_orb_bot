"""Batch 2 oscillator filters for engine.py. Causal only: no shift(-k), no centered windows.

Each func(df) -> (ce_mask, pe_mask) boolean Series on df.index.
Uses df.close / df.high / df.low and df.rsi (Wilder 14, supplied by the engine).
"""
import numpy as np
import pandas as pd


def _b(x, index):
    """Boolean Series on index; NaN -> False."""
    return pd.Series(x, index=index).fillna(False).astype(bool)


def _ewm(x, span):
    return x.ewm(span=span, adjust=False).mean()


def _roll_mad(x, n):
    """Rolling mean absolute deviation around the rolling mean (vectorized, causal)."""
    from numpy.lib.stride_tricks import sliding_window_view
    v = np.asarray(x, dtype=float)
    out = np.full(len(v), np.nan)
    if len(v) >= n:
        w = sliding_window_view(v, n)
        out[n - 1:] = np.abs(w - w.mean(axis=1, keepdims=True)).mean(axis=1)
    return pd.Series(out, index=x.index)


def _roll_sum(x, n):
    return x.rolling(n, min_periods=n).sum()


# 1. MACD(12,26,9) histogram: below 0 and rising (PE: above 0 and falling)
def macd_hist_turn(df):
    c = df.close
    macd = _ewm(c, 12) - _ewm(c, 26)
    hist = macd - _ewm(macd, 9)
    ce = (hist < 0) & (hist > hist.shift(1))
    pe = (hist > 0) & (hist < hist.shift(1))
    return _b(ce, df.index), _b(pe, df.index)


# 2. MACD line crosses signal line (PE: crosses below)
def macd_cross(df):
    c = df.close
    macd = _ewm(c, 12) - _ewm(c, 26)
    sig = _ewm(macd, 9)
    ce = (macd > sig) & (macd.shift(1) <= sig.shift(1))
    pe = (macd < sig) & (macd.shift(1) >= sig.shift(1))
    return _b(ce, df.index), _b(pe, df.index)


# 3. Stochastic: %K(14) slowed by 3, %D = 3-period SMA of %K.
#    CE: %K crosses above %D while %K < 20. PE: %K crosses below %D while %K > 80.
def stoch_cross(df):
    hi = df.high.rolling(14, min_periods=14).max()
    lo = df.low.rolling(14, min_periods=14).min()
    raw = 100 * (df.close - lo) / (hi - lo)
    k = raw.rolling(3, min_periods=3).mean()
    d = k.rolling(3, min_periods=3).mean()
    ce = (k > d) & (k.shift(1) <= d.shift(1)) & (k < 20)
    pe = (k < d) & (k.shift(1) >= d.shift(1)) & (k > 80)
    return _b(ce, df.index), _b(pe, df.index)


# 4. StochRSI(14,14), %K smoothed 3, on the engine's RSI(14).
#    CE: %K crosses above 0.2. PE: %K crosses below 0.8.
def stochrsi_up(df):
    r = df.rsi
    hh = r.rolling(14, min_periods=14).max()
    ll = r.rolling(14, min_periods=14).min()
    k = ((r - ll) / (hh - ll)).rolling(3, min_periods=3).mean()
    ce = (k > 0.2) & (k.shift(1) <= 0.2)
    pe = (k < 0.8) & (k.shift(1) >= 0.8)
    return _b(ce, df.index), _b(pe, df.index)


# 5. Williams %R(14): was < -80 on previous bar and rises (PE: was > -20 and falls)
def willr_turn(df):
    hh = df.high.rolling(14, min_periods=14).max()
    ll = df.low.rolling(14, min_periods=14).min()
    wr = -100 * (hh - df.close) / (hh - ll)
    ce = (wr.shift(1) < -80) & (wr > wr.shift(1))
    pe = (wr.shift(1) > -20) & (wr < wr.shift(1))
    return _b(ce, df.index), _b(pe, df.index)


# 6. CCI(20) crosses back above -100 (PE: back below +100)
def cci_turn(df):
    tp = ((df.high + df.low + df.close) / 3).astype(float)
    sma = tp.rolling(20, min_periods=20).mean()
    md = _roll_mad(tp, 20)
    cci = (tp - sma) / (0.015 * md)
    ce = (cci > -100) & (cci.shift(1) <= -100)
    pe = (cci < 100) & (cci.shift(1) >= 100)
    return _b(ce, df.index), _b(pe, df.index)


# 7. ROC(10) negative and higher than previous bar (PE: positive and lower)
def roc_turn(df):
    c = df.close
    roc = (c / c.shift(10) - 1) * 100
    ce = (roc < 0) & (roc > roc.shift(1))
    pe = (roc > 0) & (roc < roc.shift(1))
    return _b(ce, df.index), _b(pe, df.index)


# 8. Chande Momentum Oscillator(14): CE < -50, PE > +50
def cmo_low(df):
    d = df.close.diff()
    up = _roll_sum(d.clip(lower=0), 14)
    dn = _roll_sum((-d).clip(lower=0), 14)
    cmo = 100 * (up - dn) / (up + dn)
    return _b(cmo < -50, df.index), _b(cmo > 50, df.index)


FILTERS = {
    'MACD_HIST_TURN': macd_hist_turn,
    'MACD_CROSS': macd_cross,
    'STOCH_CROSS': stoch_cross,
    'STOCHRSI_UP': stochrsi_up,
    'WILLR_TURN': willr_turn,
    'CCI_TURN': cci_turn,
    'ROC_TURN': roc_turn,
    'CMO_LOW': cmo_low,
}
