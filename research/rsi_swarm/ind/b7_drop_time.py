"""Batch 7 (Alan, 22 Dec): size of the day's fall x time of day. Grid fixed before looking: 3 x 3 x 3 = 27 filters.
CE: NIFTY down >= X% from REF, signal minute inside WINDOW.  PE: mirror (up >= X% from REF).
REF: OPEN (today's 09:15 open), PCLOSE (previous day's last close), EXT (CE: today's high so far; PE: today's low so far).
X: 0.5, 0.75, 1.0.   WINDOW: AM 09:30-10:59, MID 11:00-13:29, PM 13:30-14:44.
"""
import numpy as np, pandas as pd

def _refs(df):
    g = df.groupby('date')
    op = g.open.transform('first')
    last = g.close.last()
    pclose = df.date.map(last.shift(1))
    hi = g.high.cummax(); lo = g.low.cummin()
    return op, pclose, hi, lo

WIN = {'AM': (570, 659), 'MID': (660, 809), 'PM': (810, 884)}

def make(ref, x, win):
    def f(df):
        op, pc, hi, lo = _refs(df)
        a, b = WIN[win]; t = (df.tod >= a) & (df.tod <= b)
        c = df.close
        if ref == 'OPEN': rc, rp = op, op
        elif ref == 'PCLOSE': rc, rp = pc, pc
        else: rc, rp = hi, lo
        ce = t & (c <= rc*(1 - x/100)); pe = t & (c >= rp*(1 + x/100))
        return ce.fillna(False).astype(bool), pe.fillna(False).astype(bool)
    return f

FILTERS = {f'{r}_{x}_{w}': make(r, x, w) for r in ('OPEN', 'PCLOSE', 'EXT') for x in (0.5, 0.75, 1.0) for w in ('AM', 'MID', 'PM')}
