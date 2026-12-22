import sqlite3, pandas as pd, numpy as np, os, json, sys
c=sqlite3.connect('file:'+(sys.argv[1] if len(sys.argv)>1 else 'Data/options_1min.db')+'?mode=ro',uri=True)
v=pd.DataFrame(json.load(open('Reports/dataset/volrix_sample.json')))
v['t']=v.t.str.replace('T',' ')
rows=[]
for (d,k,r),g in v.groupby(['d','k','r']):
    rr='call' if r=='CE' else 'put'
    b=pd.read_sql(f"select expiry,datetime t,open o,high h,low l,close c,volume vb,oi oib from option_bars where datetime>='{d} 00' and datetime<'{d} 99' and strike={k} and right='{rr}'",c)
    ex=sorted(b.expiry.unique()); b=b[b.expiry==ex[0]] if ex else b
    m=g.merge(b,on='t',suffixes=('_v','_b'))
    if not len(m): rows.append(dict(d=d,k=k,r=r,n_v=len(g),n_b=len(b),n_match=0)); continue
    dc=(m.c_b-m.c_v).abs(); rel=dc/m.c_v.clip(lower=1)
    # lag test: best shift
    lag={}
    for s in [-1,0,1]:
        mm=g.assign(t2=pd.to_datetime(g.t)+pd.Timedelta(minutes=s)).merge(b.assign(t2=pd.to_datetime(b.t)),on='t2')
        lag[s]=float((mm.c_x-mm.c_y).abs().median()) if 'c_x' in mm else float((mm['c_v' if 'c_v' in mm else 'c_x']-mm['c_b' if 'c_b' in mm else 'c_y']).abs().median())
    pre=m[m.t.str[11:16]<'15:15']
    rows.append(dict(d=d,k=k,r=r,expiry=ex[0] if ex else None,n_v=len(g),n_b=len(b),n_match=len(m),
        med_abs=round(float(dc.median()),2),p95_abs=round(float(dc.quantile(.95)),2),max_abs=round(float(dc.max()),2),
        med_rel_pct=round(100*float(rel.median()),2),exact_close_pct=round(100*float((dc<0.051).mean()),1),
        close_0920_v=float(m[m.t.str[11:16]=='09:20'].c_v.iloc[0]) if (m.t.str[11:16]=='09:20').any() else None,
        close_0920_b=float(m[m.t.str[11:16]=='09:20'].c_b.iloc[0]) if (m.t.str[11:16]=='09:20').any() else None,
        close_1515_v=float(m[m.t.str[11:16]=='15:15'].c_v.iloc[0]) if (m.t.str[11:16]=='15:15').any() else None,
        close_1515_b=float(m[m.t.str[11:16]=='15:15'].c_b.iloc[0]) if (m.t.str[11:16]=='15:15').any() else None,
        hi_v=float(g.h.max()),hi_b=float(b.h.max()),lo_v=float(g.l.min()),lo_b=float(b.l.min()),
        lag_m1=round(lag[-1],2),lag_0=round(lag[0],2),lag_p1=round(lag[1],2),
        med_abs_pre1515=round(float((pre.c_b-pre.c_v).abs().median()),2), vol_ratio=round(float(m.vb.sum()/max(m.v.sum(),1)),3)))
o=pd.DataFrame(rows); o.to_csv('Reports/dataset/volrix_xcheck.csv',index=False)
pd.set_option('display.width',300); pd.set_option('display.max_columns',40); print(o.to_string())
