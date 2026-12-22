#!/usr/bin/env python3
"""1-min RSI(14) < 30 (buy CE) / > 70 (buy PE) PLUS one filter, fixed 22 Dec 2026 before looking.
Filters (CE side; PE side is the mirror):
  DIV    : close is below every close of earlier RSI<30 minutes today that are >= 5 min old, and RSI now is
           above the lowest RSI of those minutes (bullish divergence). Needs such earlier minutes.
  BB     : close < lower Bollinger band (20, 2) of 1-min closes.
  DROP1  : close <= day open * (1 - 1.0%)  (PE: >= open * 1.01).
  RSI5   : RSI(14) of the last COMPLETED 5-min bar < 30 (PE: > 70).
  REV    : close > high of the previous minute, and RSI < 30 at this or one of the 2 previous minutes
           (PE: close < previous low, RSI > 70 in last 3 minutes). Signal = this minute.
For all but REV the signal minute needs RSI < 30 (> 70) AND the filter at the same minute.
One trade a day (first signal, either side, signal minute <= 14:44). Strike = close rounded to 100,
nearest resolved expiry >= day, entry = open of first option bar within 5 min after signal.
Exits: ride (first opposite RSI touch, close of that minute, else 15:14) or sl (SL 30, target 75, else 15:14).
Lot 65, costs as before. Choose on OOS (< 2026-06-16), confirm on IS (2026-06-16..2026-12-15).
"""
import sqlite3, sys, numpy as np, pandas as pd
DB = sys.argv[1] if len(sys.argv) > 1 else 'Data/options_1min.db'
LOT, SLIP = 65, 0.001
OOS_END, IS_END = pd.Timestamp('2026-06-16'), pd.Timestamp('2026-12-15')
FILTERS = ('DIV', 'BB', 'DROP1', 'RSI5', 'REV')

def cost_net(e, x):
    b = e*(1+SLIP)*LOT; s = x*(1-SLIP)*LOT
    return s - b - (47.2 + 0.001*s + 0.0005*(b+s)*1.18 + 0.00003*b)

def wilder(c):
    d = c.diff()
    g = d.clip(lower=0).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    l = (-d.clip(upper=0)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    return (100 - 100/(1+g/l)).where(l != 0, 100.0).where(g.notna())

def prepare(s):
    s = s.copy()
    s['rsi'] = wilder(s.close)
    m = s.close.rolling(20).mean(); sd = s.close.rolling(20).std(ddof=0)
    s['bbl'] = m - 2*sd; s['bbu'] = m + 2*sd
    # 5-min bars by day (09:15-09:19 -> label 09:15); a 5-min bar is complete at label+4 min
    k = s.index.floor('5min')
    f = s.groupby(k).close.last()
    r5 = wilder(f)
    done = r5.copy(); done.index = done.index + pd.Timedelta(minutes=4)   # available from the bar's last minute
    s['rsi5'] = done.reindex(s.index).ffill()
    s['prevh'] = s.high.shift(); s['prevl'] = s.low.shift()
    return s

def day_masks(g):
    """Return dict filter -> (ce_mask, pe_mask) for one day's frame g."""
    r = g.rsi; c = g.close; op = g.open.iloc[0]
    lo = r < 30; hi = r > 70
    out = {}
    # DIV
    ce = np.zeros(len(g), bool); pe = np.zeros(len(g), bool)
    times = g.index
    for i in range(len(g)):
        old = times <= times[i] - pd.Timedelta(minutes=5)
        if lo.iloc[i]:
            prior = old & lo.values
            if prior.any() and c.iloc[i] < c.values[prior].min() and r.iloc[i] > r.values[prior].min(): ce[i] = True
        if hi.iloc[i]:
            prior = old & hi.values
            if prior.any() and c.iloc[i] > c.values[prior].max() and r.iloc[i] < r.values[prior].max(): pe[i] = True
    out['DIV'] = (ce, pe)
    out['BB'] = ((lo & (c < g.bbl)).values, (hi & (c > g.bbu)).values)
    out['DROP1'] = ((lo & (c <= op*0.99)).values, (hi & (c >= op*1.01)).values)
    out['RSI5'] = ((lo & (g.rsi5 < 30)).values, (hi & (g.rsi5 > 70)).values)
    lo3 = lo.rolling(3, min_periods=1).max().astype(bool); hi3 = hi.rolling(3, min_periods=1).max().astype(bool)
    out['REV'] = ((lo3 & (c > g.prevh)).values, (hi3 & (c < g.prevl)).values)
    return out

def first_signal(g, ce, pe):
    ok = (g.index.hour*60 + g.index.minute) <= 14*60+44
    cands = []
    for side, m in (('CE', ce & ok), ('PE', pe & ok)):
        idx = np.flatnonzero(m)
        if len(idx): cands.append((g.index[idx[0]], side, float(g.close.iloc[idx[0]])))
    return min(cands) if cands else None

def simulate(path, entry, X, opp_t):
    if X == 'sl':
        sl, tg = entry - 30, entry + 75
        for o, h, l in zip(path.open, path.high, path.low):
            if o <= sl: return o, 'SLgap'
            if o >= tg: return o, 'TGgap'
            if l <= sl: return sl, 'SL'
            if h >= tg: return tg, 'TGT'
        return path.close.iloc[-1], 'TIME'
    if opp_t is not None:
        p = path[path.index >= opp_t]
        if len(p): return p.close.iloc[0], 'OPP'
    return path.close.iloc[-1], 'TIME'

def run(spot, get_bars, get_exp, days):
    rows = []
    for day in days:
        g = spot[spot.index.normalize() == day]
        if g.empty: continue
        masks = day_masks(g)
        exp = get_exp(day)
        for F in FILTERS:
            sg = first_signal(g, *masks[F])
            if sg is None or exp is None: continue
            t, side, c = sg
            strike = int(round(c/100)*100)
            b = get_bars(exp, strike, 'call' if side == 'CE' else 'put', day)
            a = b[(b.index > t) & (b.index <= t + pd.Timedelta(minutes=5))]
            if a.empty: continue
            et = a.index[0]; entry = float(a.open.iloc[0])
            path = b[(b.index >= et) & (b.index <= day + pd.Timedelta(hours=15, minutes=14))]
            later = g[g.index > t]
            opp = later[later.rsi > 70] if side == 'CE' else later[later.rsi < 30]
            opp_t = opp.index[0] if len(opp) else None
            for X in ('ride', 'sl'):
                px, why = simulate(path, entry, X, opp_t)
                rows.append(dict(tag=f'{F}_{X}', day=day, side=side, strike=strike, expiry=exp, sig=t, entry_t=et,
                                 entry=entry, exit=float(px), why=why, net=cost_net(entry, float(px))))
    return pd.DataFrame(rows)

def tstat(x):
    x = np.asarray(x, float); return x.mean()/x.std(ddof=1)*np.sqrt(len(x)) if len(x) > 1 and x.std(ddof=1) > 0 else np.nan

def main():
    con = sqlite3.connect(f'file:{DB}?mode=ro', uri=True)
    spot = pd.read_sql("select datetime, open, high, low, close from spot_1min order by datetime", con, parse_dates=['datetime']).drop_duplicates('datetime').set_index('datetime')
    tod = spot.index.hour*60 + spot.index.minute
    spot = prepare(spot[(tod >= 555) & (tod <= 929)])
    exps = sorted(pd.to_datetime(pd.read_sql("select distinct resolved from expiries where resolved is not null", con).resolved))
    get_exp = lambda d: next((e for e in exps if e >= d), None)
    cache = {}
    def get_bars(exp, k, r, day):
        key = (exp, k, r, day)
        if key not in cache:
            b = pd.read_sql("select datetime, open, high, low, close from option_bars where expiry=? and strike=? and right=? and datetime>=? and datetime<?",
                            con, params=(exp.strftime('%Y-%m-%d'), k, r, day.strftime('%Y-%m-%d'), (day+pd.Timedelta(days=1)).strftime('%Y-%m-%d')), parse_dates=['datetime'])
            cache[key] = b.drop_duplicates('datetime').set_index('datetime').sort_index()
        return cache[key]
    days = [d for d in sorted(spot.index.normalize().unique())[1:] if d <= IS_END]
    T = run(spot, get_bars, get_exp, days)
    T.to_csv('Reports/rsi1aday/filter_trades.csv', index=False)
    print(f'days {len(days)} ({days[0].date()}..{days[-1].date()}), trades {len(T)}')
    print(f"{'tag':<12}{'OOS_n':>6}{'OOS_net':>10}{'OOS_t':>7}{'OOS_ex5':>10}{'IS_n':>6}{'IS_net':>10}{'IS_t':>7}{'CE_net':>9}{'PE_net':>9}")
    for tag, q in T.groupby('tag', sort=False):
        o = q[q.day < OOS_END].net.values; i = q[q.day >= OOS_END].net.values
        ex5 = np.sort(o)[:-5].sum() if len(o) > 5 else 0
        print(f"{tag:<12}{len(o):>6}{o.sum():>10.0f}{tstat(o):>7.2f}{ex5:>10.0f}{len(i):>6}{i.sum():>10.0f}{tstat(i):>7.2f}"
              f"{q[q.side=='CE'].net.sum():>9.0f}{q[q.side=='PE'].net.sum():>9.0f}")

if __name__ == '__main__':
    main()
