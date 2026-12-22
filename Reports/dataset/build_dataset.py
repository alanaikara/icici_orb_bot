"""Build Data/nifty_bt.db: one clean NIFTY intraday options backtest dataset.
Source: Data/options_1min.db (ICICI Breeze). Read only. Run: python3 Reports/dataset/build_dataset.py SRC OUT
"""
import sqlite3, sys, os, json, datetime as dt
import pandas as pd, numpy as np
SRC, OUT = sys.argv[1], sys.argv[2]
HERE = os.path.dirname(os.path.abspath(__file__))
s = sqlite3.connect(f'file:{SRC}?mode=ro', uri=True)
o = sqlite3.connect(OUT)
AUCTION_START = '2026-08-03'          # NSE closing auction; Kite/Volrix index freeze ~15:15 after this
SPECIAL = {'2025-10-21': 'Diwali Muhurat session', '2026-11-08': 'Sunday Muhurat session', '2026-02-01': 'Budget Sunday session'}
# India VIX closes from NSE (get_index_history, India VIX) for days the Yahoo table lacks. o,h,l,c
NSE_VIX = {'2026-01-01':(9.475,9.475,8.72,9.19),'2026-12-07':(15.06,15.715,13.995,14.96),'2026-12-08':(14.96,14.96,14.0075,14.43),
 '2026-12-09':(14.4325,14.78,13.685,14.45),'2026-12-10':(14.45,14.69,13.93,14.52),'2026-12-11':(14.52,15.3875,14.02,14.85),
 '2026-12-14':(14.845,15.38,14.365,14.97),'2026-12-15':(14.9675,15.1075,12.5375,14.25),'2026-12-16':(14.245,14.8025,13.88,14.58),
 '2026-12-17':(14.5775,14.9525,14.085,14.16),'2026-12-18':(14.1625,14.4425,13.265,13.39)}

def lot_size(d):  # NSE: 75 until 30 Dec 2025, then 65 (same contracts move to 65 after 30 Dec 2025)
    return 75 if d <= '2025-12-30' else 65
def stt_sell_rate(d):  # STT on option sale (premium): 0.10% until 31 Mar 2026, 0.15% from 1 Apr 2026 (Budget 2026)
    return 0.0010 if d < '2026-04-01' else 0.0015

# ---- option bars (resumable, one expiry per commit)
o.execute('''CREATE TABLE IF NOT EXISTS opt_1min (date TEXT, tm TEXT, expiry TEXT, strike INTEGER, cp TEXT,
  open REAL, high REAL, low REAL, close REAL, volume INTEGER, oi INTEGER,
  PRIMARY KEY (date, expiry, cp, strike, tm)) WITHOUT ROWID''')
o.execute('CREATE TABLE IF NOT EXISTS _copied (expiry TEXT PRIMARY KEY)')
o.execute(f"ATTACH DATABASE 'file:{SRC}?mode=ro' AS src")
import time; t0=time.time()
exps=[r[0] for r in s.execute('select resolved from expiries where resolved is not null order by resolved')]
done={r[0] for r in o.execute('select expiry from _copied')}
for e in exps:
    if e in done: continue
    if time.time()-t0 > float(os.environ.get('BUDGET','150')): print('budget hit, re-run to continue'); sys.exit(3)
    o.execute('''INSERT OR IGNORE INTO opt_1min SELECT substr(datetime,1,10), substr(datetime,12,5), expiry, strike,
      CASE right WHEN 'call' THEN 'CE' ELSE 'PE' END, open, high, low, close, volume, oi
      FROM src.option_bars WHERE expiry=? AND substr(datetime,12,5) BETWEEN '09:15' AND '15:30' ORDER BY 1,3,5,4,2''',(e,))
    o.execute('INSERT INTO _copied VALUES (?)',(e,)); o.commit()
print('options copied', time.time()-t0)
o.execute('DROP TABLE IF EXISTS main.spot_1min')
o.execute('''CREATE TABLE main.spot_1min AS SELECT substr(datetime,1,10) date, substr(datetime,12,5) tm, open, high, low, close
  FROM src.spot_1min ORDER BY datetime''')
o.execute('CREATE UNIQUE INDEX ix_spot ON spot_1min(date, tm)')
for t in ['expiry_calendar','vix_daily','days','lot_size','cost_model','xcheck_volrix','meta']: o.execute(f'DROP TABLE IF EXISTS main.{t}')
o.commit()
# ---- trading calendar
spot_daily = pd.read_sql('select * from src.spot_daily', o)
opt_dates = [r[0] for r in o.execute('select distinct date from opt_1min order by 1')]
spot_dates = [r[0] for r in o.execute('select distinct date from spot_1min order by 1')]
cal = sorted(set(spot_daily.date) | set(opt_dates) | set(spot_dates))
# ---- expiry calendar
ex = pd.read_sql("select candidate, resolved, status, trade_days, note from src.expiries where resolved is not null", o)
ex['weekday'] = pd.to_datetime(ex.resolved).dt.day_name()
ex['holiday_shift'] = ex.candidate != ex.resolved
ex['lot_size'] = ex.resolved.map(lot_size)
ex.to_sql('expiry_calendar', o, index=False)
# ---- VIX
vix = pd.read_sql('select * from src.vix_daily', o)
add = pd.DataFrame([dict(date=d, open=v[0], high=v[1], low=v[2], close=v[3], source='NSE index history') for d, v in NSE_VIX.items() if d not in set(vix.date)])
vix = pd.concat([vix, add]).sort_values('date'); vix.to_sql('vix_daily', o, index=False)
vixc = vix.set_index('date').close
# ---- per-day table
print('per-day profile ...')
cnt = pd.read_sql("select date, expiry, strike, cp, count(*) n from opt_1min where tm<='15:29' group by 1,2,3,4", o)
sp = pd.read_sql('select * from spot_1min', o)
rows = []
for d in cal:
    if d < (opt_dates[0] if opt_dates else d): continue
    g = cnt[cnt.date == d]; s1 = sp[sp.date == d]
    exps = sorted(g.expiry.unique()); e = exps[0] if exps else None
    g = g[g.expiry == e] if e else g
    full = {(int(k), c) for k, c, n in zip(g.strike, g.cp, g.n) if n >= 370}
    r = dict(date=d, weekday=pd.Timestamp(d).day_name(), expiry=e, n_expiries=len(exps), lot_size=lot_size(d),
             stt_sell_rate=stt_sell_rate(d), feed_regime='post_auction' if d >= AUCTION_START else 'pre_auction',
             special_session=SPECIAL.get(d), n_contracts=len(g), strike_min=int(g.strike.min()) if len(g) else None,
             strike_max=int(g.strike.max()) if len(g) else None, spot_minutes=len(s1[s1.tm <= '15:29']))
    if e:
        r['dte_cal'] = (pd.Timestamp(e) - pd.Timestamp(d)).days
        r['dte_trd'] = sum(1 for x in cal if d < x <= e)
        r['is_expiry_day'] = int(d == e)
    if len(s1):
        r.update(spot_open=float(s1.open.iloc[0]), spot_high=float(s1.high.max()), spot_low=float(s1.low.min()),
                 spot_close=float(s1[s1.tm <= '15:29'].close.iloc[-1]))
        at = s1[s1.tm == '09:20']
        if len(at):
            sp920 = float(at.close.iloc[0]); atm = int(round(sp920 / 50) * 50); r.update(spot_0920=sp920, atm_0920=atm)
            r['atm_ce_full'] = int((atm, 'CE') in full); r['atm_pe_full'] = int((atm, 'PE') in full)
            for c, sg in [('CE', 1), ('PE', -1)]:
                k = atm
                while (k, c) in full: k += sg * 50
                r[f'{c.lower()}_otm_band_pts'] = abs(k - atm) - 50 if (atm, c) in full else None
                lim = int(sp920 * 0.06)
                r[f'{c.lower()}_holes_0_6pct'] = sum(1 for kk in range(atm, atm + sg * lim, sg * 50) if (kk, c) not in full)
    dd = spot_daily[spot_daily.date == d]
    if len(dd): r['spot_daily_close'] = float(dd.close.iloc[0])
    r['vix_close'] = float(vixc[d]) if d in vixc.index else None
    prev = [x for x in vixc.index if x < d]; r['vix_prev_close'] = float(vixc[prev[-1]]) if prev else None
    rows.append(r)
days = pd.DataFrame(rows)
def grade(r):
    if r.special_session or r.n_contracts == 0: return 'X'
    if not r.spot_minutes or r.spot_minutes < 360 or not r.get('atm_ce_full') or not r.get('atm_pe_full'): return 'C'
    if (r.ce_holes_0_6pct or 0) + (r.pe_holes_0_6pct or 0) > 0: return 'B'
    return 'A'
days['grade'] = days.apply(grade, axis=1)
days.to_sql('days', o, index=False)
# ---- lot size, cost model, Volrix cross-check, meta
pd.DataFrame([dict(from_date='2024-12-26', to_date='2025-12-30', lot=75, source='NSE lot revision; 5paisa / madefortrade summaries'),
              dict(from_date='2025-12-31', to_date=None, lot=65, source='NSE: 75 to 65 after 30 Dec 2025')]).to_sql('lot_size', o, index=False)
pd.DataFrame([
 dict(item='brokerage', rate=20.0, unit='Rs per executed order', side='both', from_date=None, source='zerodha.com/charges 22 Dec 2026'),
 dict(item='stt_option_sell', rate=0.0010, unit='x premium turnover', side='sell', from_date='2024-10-01', source='Finance Act 2024'),
 dict(item='stt_option_sell', rate=0.0015, unit='x premium turnover', side='sell', from_date='2026-04-01', source='Budget 2026; zerodha.com/charges'),
 dict(item='stt_exercised_itm', rate=0.0015, unit='x intrinsic value', side='buyer at expiry', from_date='2026-04-01', source='zerodha.com/charges'),
 dict(item='exchange_txn_nse', rate=0.0003553, unit='x premium turnover', side='both', from_date=None, source='zerodha.com/charges 22 Dec 2026'),
 dict(item='sebi', rate=10/1e7, unit='x premium turnover', side='both', from_date=None, source='zerodha.com/charges'),
 dict(item='stamp', rate=0.00003, unit='x premium turnover', side='buy', from_date=None, source='zerodha.com/charges'),
 dict(item='gst', rate=0.18, unit='x (brokerage+exchange+sebi)', side='both', from_date=None, source='zerodha.com/charges'),
 dict(item='slippage_default', rate=0.005, unit='x premium per side (research desk rule); test 0.1%-1%', side='both', from_date=None, source='project rule')
]).to_sql('cost_model', o, index=False)
xc = os.path.join(HERE, 'volrix_xcheck.csv')
if os.path.exists(xc): pd.read_csv(xc).to_sql('xcheck_volrix', o, index=False)
meta = dict(built_at=dt.datetime.now().isoformat(timespec='seconds'), source=os.path.abspath(SRC),
            opt_rows=o.execute('select count(*) from opt_1min').fetchone()[0], spot_rows=o.execute('select count(*) from spot_1min').fetchone()[0],
            days=len(days), grades=days.grade.value_counts().to_dict(), auction_start=AUCTION_START,
            notes='Times are bar start, IST. 15:30 bar kept (closing print). Only nearest weekly expiry has 5 days before expiry; next expiry rows exist on some days.')
pd.DataFrame([dict(key=k, value=json.dumps(v) if not isinstance(v, str) else v) for k, v in meta.items()]).to_sql('meta', o, index=False)
o.execute('CREATE INDEX ix_days ON days(date)'); o.execute('DROP TABLE _copied'); o.commit(); o.close()
print(json.dumps(meta, indent=1, default=str))
