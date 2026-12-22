"""Batch 4: trend-strength / momentum-cross indicator filters for engine.py.

All functions use only past and current bars (causal EWM, rolling, shift(1)+).
Each returns (ce_mask, pe_mask) as boolean Series on df.index.
"""
import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view


def _cross_up(a, b):
    return (a > b) & (a.shift(1) <= b.shift(1))


def _cross_dn(a, b):
    return (a < b) & (a.shift(1) >= b.shift(1))


def _wilder(x, n):
    return x.ewm(alpha=1.0 / n, adjust=False, min_periods=n).mean()


def _bool(s):
    return s.fillna(False).astype(bool)


def _adx_parts(df, n=14):
    h, l, c = df.high, df.low, df.close
    up = h.diff()
    dn = -l.diff()
    plus_dm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=df.index)
    minus_dm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=df.index)
    prev_c = c.shift(1)
    tr = pd.concat([h - l, (h - prev_c).abs(), (l - prev_c).abs()], axis=1).max(axis=1)
    atr = _wilder(tr, n)
    pdi = 100.0 * _wilder(plus_dm, n) / atr
    mdi = 100.0 * _wilder(minus_dm, n) / atr
    dx = 100.0 * (pdi - mdi).abs() / (pdi + mdi)
    adx = _wilder(dx, n)
    return adx, pdi, mdi


def _aroon(df, n=25):
    """Aroon Up/Down with periods-since-extreme over the last n+1 bars (current bar included)."""
    def since(x, fn):
        w = sliding_window_view(np.asarray(x, dtype=float), n + 1)[:, ::-1]  # col 0 = current bar
        a = fn(w, axis=1)  # ties -> most recent bar
        return np.concatenate([np.full(n, np.nan), 100.0 * (n - a) / n])
    up = since(df.high.values, np.argmax)
    dn = since(df.low.values, np.argmin)
    return pd.Series(up, index=df.index), pd.Series(dn, index=df.index)


def _vortex(df, n=14):
    h, l, c = df.high, df.low, df.close
    prev_c = c.shift(1)
    tr = pd.concat([h - l, (h - prev_c).abs(), (l - prev_c).abs()], axis=1).max(axis=1)
    vmp = (h - l.shift(1)).abs()
    vmm = (l - h.shift(1)).abs()
    trs = tr.rolling(n, min_periods=n).sum()
    vip = vmp.rolling(n, min_periods=n).sum() / trs
    vim = vmm.rolling(n, min_periods=n).sum() / trs
    return vip, vim


def _trix(close, n=15):
    e1 = close.ewm(span=n, adjust=False).mean()
    e2 = e1.ewm(span=n, adjust=False).mean()
    e3 = e2.ewm(span=n, adjust=False).mean()
    return 100.0 * (e3 - e3.shift(1)) / e3.shift(1)


def _tsi(close, r=25, s=13, sig=7):
    m = close.diff()
    am = m.abs()
    num = m.ewm(span=r, adjust=False).mean().ewm(span=s, adjust=False).mean()
    den = am.ewm(span=r, adjust=False).mean().ewm(span=s, adjust=False).mean()
    tsi = 100.0 * num / den
    return tsi, tsi.ewm(span=sig, adjust=False).mean()


# 1. ADX_RANGE: ADX(14) < 20, same for CE and PE
def ADX_RANGE(df):
    adx, _, _ = _adx_parts(df, 14)
    m = _bool(adx < 20)
    return m, m.copy()


# 2. ADX_DI_CROSS: ADX > 25 and +DI crosses above -DI (PE: -DI crosses above +DI)
def ADX_DI_CROSS(df):
    adx, pdi, mdi = _adx_parts(df, 14)
    strong = adx > 25
    ce = _bool(strong & _cross_up(pdi, mdi))
    pe = _bool(strong & _cross_up(mdi, pdi))
    return ce, pe


# 3. AROON_CROSS: Aroon(25) Up crosses above Down (PE: Down crosses above Up)
def AROON_CROSS(df):
    up, dn = _aroon(df, 25)
    return _bool(_cross_up(up, dn)), _bool(_cross_up(dn, up))


# 4. VORTEX_CROSS: VI+ crosses above VI- (PE: VI- crosses above VI+)
def VORTEX_CROSS(df):
    vip, vim = _vortex(df, 14)
    return _bool(_cross_up(vip, vim)), _bool(_cross_up(vim, vip))


# 5. TRIX_TURN: TRIX(15) rises vs previous bar while below 0 (PE: falls while above 0)
def TRIX_TURN(df):
    t = _trix(df.close, 15)
    ce = _bool((t > t.shift(1)) & (t < 0))
    pe = _bool((t < t.shift(1)) & (t > 0))
    return ce, pe


# 6. ICHIMOKU_TK: Tenkan(9) crosses above Kijun(26) (PE: below). Cloud not used.
def ICHIMOKU_TK(df):
    tenkan = (df.high.rolling(9, min_periods=9).max() + df.low.rolling(9, min_periods=9).min()) / 2
    kijun = (df.high.rolling(26, min_periods=26).max() + df.low.rolling(26, min_periods=26).min()) / 2
    return _bool(_cross_up(tenkan, kijun)), _bool(_cross_dn(tenkan, kijun))


# 7. ELDER_BULL: bull power rising 2 bars with bear power < 0 (PE: bear power falling 2 bars with bull power > 0)
def ELDER_BULL(df):
    ema13 = df.close.ewm(span=13, adjust=False).mean()
    bull = df.high - ema13
    bear = df.low - ema13
    d_bull = bull.diff()
    d_bear = bear.diff()
    ce = _bool((d_bull > 0) & (d_bull.shift(1) > 0) & (bear < 0))
    pe = _bool((d_bear < 0) & (d_bear.shift(1) < 0) & (bull > 0))
    return ce, pe


# 8. TSI_CROSS: TSI(25,13) crosses above its 7-EMA signal (PE: below)
def TSI_CROSS(df):
    tsi, sig = _tsi(df.close, 25, 13, 7)
    return _bool(_cross_up(tsi, sig)), _bool(_cross_dn(tsi, sig))


FILTERS = {
    'ADX_RANGE': ADX_RANGE,
    'ADX_DI_CROSS': ADX_DI_CROSS,
    'AROON_CROSS': AROON_CROSS,
    'VORTEX_CROSS': VORTEX_CROSS,
    'TRIX_TURN': TRIX_TURN,
    'ICHIMOKU_TK': ICHIMOKU_TK,
    'ELDER_BULL': ELDER_BULL,
    'TSI_CROSS': TSI_CROSS,
}
