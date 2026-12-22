"""Reader for Data/nifty_bt.db, the NIFTY intraday options backtest dataset.

Build it with:  python3 Reports/dataset/build_dataset.py Data/options_1min.db Data/nifty_bt.db

Rules this reader keeps for every backtest:
  * Times are the START of a 1-minute bar, IST ('09:15' = 09:15:00-09:15:59).
  * A signal on bar T may fill at the earliest at bar T+1 (use fill_price(..., tm=next bar)).
  * Never fill at the 09:15 bar (opening auction effects); first fill 09:16.
  * Prices of a missing minute are carried forward at most MAX_STALE minutes, then None.
  * Use only days with grade in ('A','B') when a test needs ATM strikes and spot.
"""
import sqlite3, os
import pandas as pd

DB = os.path.join(os.path.dirname(__file__), '..', '..', 'Data', 'nifty_bt.db')
MAX_STALE = 5


class NiftyData:
    def __init__(self, path=DB):
        self.c = sqlite3.connect(f'file:{os.path.abspath(path)}?mode=ro', uri=True)
        self.days = pd.read_sql('select * from days', self.c).set_index('date')
        self._cost = pd.read_sql('select * from cost_model', self.c)

    # ---- calendar
    def trading_days(self, grades=('A', 'B'), start=None, end=None):
        d = self.days[self.days.grade.isin(grades)]
        if start: d = d[d.index >= start]
        if end: d = d[d.index <= end]
        return list(d.index)

    def day(self, date):
        return self.days.loc[date]

    # ---- spot and options
    def spot(self, date):
        return pd.read_sql('select tm, open, high, low, close from spot_1min where date=? order by tm',
                           self.c, params=(date,)).set_index('tm')

    def chain(self, date, expiry=None):
        """All bars of one expiry on one day (default: nearest expiry in the data)."""
        expiry = expiry or self.days.loc[date, 'expiry']
        return pd.read_sql('select tm, strike, cp, open, high, low, close, volume, oi from opt_1min '
                           'where date=? and expiry=?', self.c, params=(date, expiry))

    def series(self, date, strike, cp, expiry=None):
        """One contract's minute bars for a day, on the full 09:15-15:30 grid, carried forward MAX_STALE minutes."""
        expiry = expiry or self.days.loc[date, 'expiry']
        df = pd.read_sql('select tm, open, high, low, close, volume, oi from opt_1min where date=? and expiry=? '
                         'and strike=? and cp=? order by tm', self.c, params=(date, expiry, int(strike), cp)).set_index('tm')
        grid = [f'{h:02d}:{m:02d}' for h in range(9, 16) for m in range(60) if '09:15' <= f'{h:02d}:{m:02d}' <= '15:30']
        df = df.reindex(grid)
        df['stale'] = df.close.isna()
        df['close'] = df.close.ffill(limit=MAX_STALE)
        return df

    def atm(self, date, tm, step=50):
        s = self.spot(date)
        if tm not in s.index: return None
        return int(round(s.loc[tm, 'close'] / step) * step)

    # ---- costs (Zerodha, from cost_model table)
    def order_cost(self, date, side, premium, qty):
        """Charges for ONE executed option order. side 'buy' or 'sell'; premium per unit; qty in units (lots x lot size)."""
        turnover = premium * qty
        rate = lambda item: self._rate(item, date)
        brok = rate('brokerage')
        exch = turnover * rate('exchange_txn_nse')
        sebi = turnover * rate('sebi')
        stt = turnover * rate('stt_option_sell') if side == 'sell' else 0.0
        stamp = turnover * rate('stamp') if side == 'buy' else 0.0
        gst = (brok + exch + sebi) * rate('gst')
        return brok + exch + sebi + stt + stamp + gst

    def slip(self, premium, side, pct=None):
        """Fill price after slippage: buyer pays more, seller gets less."""
        pct = self._rate('slippage_default', None) if pct is None else pct
        return premium * (1 + pct) if side == 'buy' else premium * (1 - pct)

    def _rate(self, item, date):
        r = self._cost[self._cost.item == item]
        if date is not None and r.from_date.notna().any():
            r = r[(r.from_date.isna()) | (r.from_date <= date)].sort_values('from_date')
        return float(r.rate.iloc[-1])
