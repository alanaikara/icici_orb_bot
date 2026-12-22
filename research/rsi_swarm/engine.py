#!/usr/bin/env python3
"""Shared screening engine for 'RSI(14) 1-min + one indicator' NIFTY ideas. ONE engine for every agent.

Indicator file = a Python file with  FILTERS = {name: func}.
  func(df) -> (ce_mask, pe_mask): boolean pandas Series on df.index.
  df columns: open, high, low, close (NIFTY spot 1-min, 09:15-15:29, whole history, days in a row),
              rsi (Wilder 14, 1-min), date (Timestamp day), tod (minutes since 00:00).
  ce_mask = minutes where the indicator says "buy a CALL now" (bullish); pe_mask = "buy a PUT now".
  Use ONLY data up to and including that minute (no .shift(-k), no centered windows, no future day info).
  Spot has NO volume. You may use numpy/pandas only.

For each filter, the engine tests 2 versions:
  same : RSI<30 at that minute AND ce_mask  (PE: RSI>70 AND pe_mask)
  lb5  : RSI<30 at any of the last 5 minutes (same day) AND ce_mask at this minute (PE mirror)
One trade a day: first signal minute <= 14:44 (either side). Entry = next minute's spot open.
Score (spot points in the trade direction): fwd30 = close 30 min after entry - entry, fwd60, eod = 15:14 close.
PASS (screen) on DISCOVERY 2025-07-28..2026-01-31 only: trades >= 40, mean fwd60 >= 15 pts, t(fwd60) >= 2.0,
  and mean fwd60 still > 0 without the best 5 trades.
The engine also checks every filter for look-ahead (recomputes on cut-off data at 25 random minutes).
Holdout (2026-02-01..2026-06-15) and later data are hidden unless --boss.

Usage: python engine.py ind/<file>.py [--boss]
"""
import os, sys, importlib.util, numpy as np, pandas as pd
SPOT = os.environ.get('SPOT', 'Reports/rsi1aday/swarm/spot_1min.csv.gz')
DISC = (pd.Timestamp('2025-07-28'), pd.Timestamp('2026-01-31'))
HOLD = (pd.Timestamp('2026-02-01'), pd.Timestamp('2026-06-15'))
LATE = (pd.Timestamp('2026-06-16'), pd.Timestamp('2026-12-18'))

def load():
    s = pd.read_csv(SPOT, parse_dates=['datetime']).drop_duplicates('datetime').set_index('datetime').sort_index()
    tod = s.index.hour*60 + s.index.minute
    s = s[(tod >= 555) & (tod <= 929)].copy()
    d = s.close.diff()
    g = d.clip(lower=0).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    l = (-d.clip(upper=0)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    s['rsi'] = (100 - 100/(1+g/l)).where(l != 0, 100.0)
    s['date'] = s.index.normalize(); s['tod'] = s.index.hour*60 + s.index.minute
    return s

def trades(s, ce, pe, mode):
    lo = s.rsi < 30; hi = s.rsi > 70
    if mode == 'lb5':
        lo = lo.groupby(s.date).transform(lambda x: x.rolling(5, min_periods=1).max()).astype(bool)
        hi = hi.groupby(s.date).transform(lambda x: x.rolling(5, min_periods=1).max()).astype(bool)
    c = (lo & ce.reindex(s.index).fillna(False).astype(bool)) & (s.tod <= 884)
    p = (hi & pe.reindex(s.index).fillna(False).astype(bool)) & (s.tod <= 884)
    sig = pd.DataFrame({'c': c, 'p': p, 'date': s.date})
    sig = sig[sig.c | sig.p]
    first = sig.groupby('date').head(1)
    out = []
    close = s.close; opn = s.open; idx = s.index
    pos = pd.Series(np.arange(len(s)), index=idx)
    for t, r in first.iterrows():
        i = pos[t] + 1
        if i >= len(s) or s.date.iloc[i] != r.date: continue
        e = opn.iloc[i]; sgn = 1 if r.c else -1
        day = s[s.date == r.date]
        def at(mins):
            tt = idx[i] + pd.Timedelta(minutes=mins)
            w = day[day.index <= min(tt, r.date + pd.Timedelta(hours=15, minutes=14))]
            return sgn*(w.close.iloc[-1] - e)
        out.append(dict(date=r.date, side='CE' if r.c else 'PE', t=t, f30=at(30), f60=at(60),
                        eod=sgn*(day[day.index <= r.date + pd.Timedelta(hours=15, minutes=14)].close.iloc[-1] - e)))
    return pd.DataFrame(out)

def stats(T):
    if len(T) < 2: return dict(n=len(T), f30=np.nan, f60=np.nan, t60=np.nan, ex5=np.nan, eod=np.nan)
    x = T.f60.values
    return dict(n=len(T), f30=T.f30.mean(), f60=x.mean(), t60=x.mean()/x.std(ddof=1)*np.sqrt(len(x)),
                ex5=np.sort(x)[:-5].mean() if len(x) > 6 else np.nan, eod=T.eod.mean())

def lookahead(s, func, name, rng):
    ce, pe = func(s)
    pts = rng.choice(np.arange(2000, len(s)), 25, replace=False)
    bad = 0
    for k in pts:
        cut = s.iloc[:k+1]
        c2, p2 = func(cut)
        t = s.index[k]
        if bool(ce.get(t, False)) != bool(c2.get(t, False)) or bool(pe.get(t, False)) != bool(p2.get(t, False)): bad += 1
    return bad

def main():
    path = sys.argv[1]; boss = '--boss' in sys.argv
    spec = importlib.util.spec_from_file_location('ind', path); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    s = load(); rng = np.random.default_rng(7)
    base = pd.Series(True, index=s.index)
    rows = []
    items = list(m.FILTERS.items())
    if boss: items = [('RSI_ONLY', lambda d: (base, base))] + items
    for name, func in items:
        try:
            ce, pe = func(s)
            la = 0 if name == 'RSI_ONLY' else lookahead(s, func, name, rng)
        except Exception as ex:
            print(f'{name}: ERROR {type(ex).__name__}: {ex}'); continue
        for mode in ('same', 'lb5'):
            T = trades(s, ce, pe, mode)
            if T.empty: rows.append(dict(name=name, mode=mode, n=0, verdict='NO TRADES', lookahead_bad=la)); continue
            D = T[(T.date >= DISC[0]) & (T.date <= DISC[1])]
            st = stats(D)
            ok = la == 0 and st['n'] >= 40 and st['f60'] >= 15 and st['t60'] >= 2.0 and (st['ex5'] or -1) > 0
            row = dict(name=name, mode=mode, **{k: round(v, 2) if isinstance(v, float) else v for k, v in st.items()},
                       ce_share=round((D.side == 'CE').mean(), 2) if len(D) else np.nan, lookahead_bad=la,
                       verdict='PASS' if ok else ('LOOKAHEAD' if la else 'FAIL'))
            if boss:
                for lab, (a, b) in (('hold', HOLD), ('late', LATE)):
                    st2 = stats(T[(T.date >= a) & (T.date <= b)])
                    row.update({f'{lab}_n': st2['n'], f'{lab}_f60': round(st2['f60'], 2), f'{lab}_t60': round(st2['t60'], 2)})
            rows.append(row)
    R = pd.DataFrame(rows)
    pd.set_option('display.width', 250); pd.set_option('display.max_columns', 30)
    print(R.to_string(index=False))

if __name__ == '__main__':
    main()
