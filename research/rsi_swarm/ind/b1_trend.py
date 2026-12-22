"""Batch 1: trend / moving-average indicator filters for the RSI(14) 1-min swarm engine.

Every func(df) -> (ce_mask, pe_mask). Only past/current data is used:
no negative shifts, no centred windows. Loops are used only in the
Supertrend and Parabolic SAR recursions (both are inherently recursive).
"""
import numpy as np
import pandas as pd


def _bool(s, index):
    return pd.Series(s, index=index).fillna(False).astype(bool)


def _ema(x, span):
    return x.ewm(span=span, adjust=False).mean()


def _wma(x, n):
    """Causal weighted MA, weights n..1 (newest = n). Vectorized over rows; loop only over n weights."""
    num = pd.Series(0.0, index=x.index)
    for j in range(n):
        num = num + x.shift(j) * (n - j)
    return num / (n * (n + 1) / 2.0)


# 1. EMA_CROSS: EMA9 crosses above EMA21 this minute (PE: below)
def f_ema_cross(df):
    c = df.close
    e9, e21 = _ema(c, 9), _ema(c, 21)
    ce = (e9 > e21) & (e9.shift(1) <= e21.shift(1))
    pe = (e9 < e21) & (e9.shift(1) >= e21.shift(1))
    return _bool(ce, df.index), _bool(pe, df.index)


# 2. EMA50_STRETCH: close below EMA50 by more than 0.25% (PE: above by more than 0.25%)
def f_ema50_stretch(df):
    c = df.close
    e50 = _ema(c, 50)
    ce = c < e50 * (1 - 0.0025)
    pe = c > e50 * (1 + 0.0025)
    return _bool(ce, df.index), _bool(pe, df.index)


# 3. HMA_TURN: Hull MA(20) turns up this minute (falling -> rising); PE: turns down
def f_hma_turn(df):
    c = df.close
    n = 20
    half = n // 2
    sq = int(round(np.sqrt(n)))
    raw = 2 * _wma(c, half) - _wma(c, n)
    hma = _wma(raw, sq)
    d = hma.diff()
    ce = (d > 0) & (d.shift(1) <= 0)
    pe = (d < 0) & (d.shift(1) >= 0)
    return _bool(ce, df.index), _bool(pe, df.index)


def _supertrend_dir(high, low, close, period=10, mult=3.0):
    """Supertrend direction: +1 up, -1 down, 0 before warm-up. Recursive, numpy loop."""
    h, l, c = high.values.astype(float), low.values.astype(float), close.values.astype(float)
    n = len(c)
    prev_c = np.concatenate(([np.nan], c[:-1]))
    tr = np.fmax.reduce([h - l, np.abs(h - prev_c), np.abs(l - prev_c)])
    tr = np.where(np.isnan(prev_c), h - l, tr)
    atr = pd.Series(tr).ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean().values
    hl2 = (h + l) / 2.0
    up_b = hl2 + mult * atr
    lo_b = hl2 - mult * atr
    fu = np.full(n, np.nan)
    fl = np.full(n, np.nan)
    d = np.zeros(n, dtype=np.int8)
    start = int(np.argmax(~np.isnan(atr))) if np.any(~np.isnan(atr)) else n
    for i in range(start, n):
        if i == start or np.isnan(fu[i - 1]):
            fu[i], fl[i] = up_b[i], lo_b[i]
            d[i] = 1 if c[i] >= hl2[i] else -1
            continue
        fu[i] = up_b[i] if (up_b[i] < fu[i - 1] or c[i - 1] > fu[i - 1]) else fu[i - 1]
        fl[i] = lo_b[i] if (lo_b[i] > fl[i - 1] or c[i - 1] < fl[i - 1]) else fl[i - 1]
        if c[i] > fu[i - 1]:
            d[i] = 1
        elif c[i] < fl[i - 1]:
            d[i] = -1
        else:
            d[i] = d[i - 1]
    return d


# 4. SUPERTREND_FLIP: Supertrend(10, 3) flips to up (PE: flips to down)
def f_supertrend_flip(df):
    d = _supertrend_dir(df.high, df.low, df.close, 10, 3.0)
    prev = np.concatenate(([0], d[:-1]))
    ce = (d == 1) & (prev == -1)
    pe = (d == -1) & (prev == 1)
    return _bool(ce, df.index), _bool(pe, df.index)


def _psar_trend(high, low, af0=0.02, af_max=0.2):
    """Parabolic SAR trend: True = SAR below price (uptrend). Recursive, numpy loop."""
    h, l = high.values.astype(float), low.values.astype(float)
    n = len(h)
    up = np.zeros(n, dtype=bool)
    if n == 0:
        return up
    is_up = True
    sar = l[0]
    ep = h[0]
    af = af0
    up[0] = is_up
    for i in range(1, n):
        if is_up:
            sar = sar + af * (ep - sar)
            sar = min(sar, l[i - 1], l[i - 2] if i >= 2 else l[i - 1])
            if l[i] < sar:
                is_up = False
                sar, ep, af = ep, l[i], af0
            elif h[i] > ep:
                ep = h[i]
                af = min(af + af0, af_max)
        else:
            sar = sar + af * (ep - sar)
            sar = max(sar, h[i - 1], h[i - 2] if i >= 2 else h[i - 1])
            if h[i] > sar:
                is_up = True
                sar, ep, af = ep, h[i], af0
            elif l[i] < ep:
                ep = l[i]
                af = min(af + af0, af_max)
        up[i] = is_up
    return up


# 5. PSAR_FLIP: Parabolic SAR(0.02, 0.2) flips below price (PE: flips above price)
def f_psar_flip(df):
    up = _psar_trend(df.high, df.low, 0.02, 0.2)
    prev = np.concatenate(([False], up[:-1]))
    ce = up & ~prev
    pe = ~up & prev
    return _bool(ce, df.index), _bool(pe, df.index)


def _lin_slope(y, n=20):
    """Slope of least-squares line over the last n bars (x = 0..n-1), causal, vectorized."""
    yv = pd.Series(y)
    Sy = yv.rolling(n).sum()
    # sum_j j*y[t-n+1+j] == sum_k (n-1-k)*y[t-k], k = lag 0..n-1
    Sxy = pd.Series(0.0, index=yv.index)
    for k in range(n):
        Sxy = Sxy + yv.shift(k) * (n - 1 - k)
    Sx = n * (n - 1) / 2.0
    Sxx = (n - 1) * n * (2 * n - 1) / 6.0
    return (n * Sxy - Sx * Sy) / (n * Sxx - Sx * Sx)


# 6. LINREG_TURN: 20-bar linreg slope of close turns negative -> positive (PE: positive -> negative)
def f_linreg_turn(df):
    s = pd.Series(_lin_slope(df.close.values, 20).values, index=df.index)
    ce = (s > 0) & (s.shift(1) < 0)
    pe = (s < 0) & (s.shift(1) > 0)
    return _bool(ce, df.index), _bool(pe, df.index)


# 7. SMA200_UP: close above 200-bar SMA and that SMA rising vs 10 bars ago (PE: mirror)
def f_sma200_up(df):
    c = df.close
    sma = c.rolling(200).mean()
    ce = (c > sma) & (sma > sma.shift(10))
    pe = (c < sma) & (sma < sma.shift(10))
    return _bool(ce, df.index), _bool(pe, df.index)


FILTERS = {
    'EMA_CROSS': f_ema_cross,
    'EMA50_STRETCH': f_ema50_stretch,
    'HMA_TURN': f_hma_turn,
    'SUPERTREND_FLIP': f_supertrend_flip,
    'PSAR_FLIP': f_psar_flip,
    'LINREG_TURN': f_linreg_turn,
    'SMA200_UP': f_sma200_up,
}
