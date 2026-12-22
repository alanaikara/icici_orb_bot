import sqlite3, pandas as pd, numpy as np, os, sys
c=sqlite3.connect('file:'+(sys.argv[1] if len(sys.argv)>1 else 'Data/options_1min.db')+'?mode=ro',uri=True)
prof=pd.read_csv('Reports/dataset/day_profile.csv')
cnt=pd.read_sql("select substr(datetime,1,10) d, expiry, strike, right, count(*) n from option_bars where substr(datetime,12,5)<='15:29' group by 1,2,3,4",c)
cnt.to_csv('Reports/dataset/contract_day_counts.csv',index=False)
rows=[]
for _,p in prof.iterrows():
    if pd.isna(p.spot0920): continue
    g=cnt[(cnt.d==p.date)&(cnt.expiry==p.expiry)]
    full={(int(k),r) for k,r,n in zip(g.strike,g.right,g.n) if n>=370}
    atm=int(p.atm); res={'date':p.date}
    for r in ['call','put']:
        # contiguous band from ATM outward (OTM side), in points
        sgn=1 if r=='call' else -1; k=atm; 
        while (k,r) in full: k+=sgn*50
        res[f'{r}_band_otm']=abs(k-atm)-50 if (atm,r) in full else -1
        # ITM side
        k=atm
        while (k,r) in full: k-=sgn*50
        res[f'{r}_band_itm']=abs(k-atm)-50 if (atm,r) in full else -1
        # first hole between atm and 9% OTM
        holes=[kk for kk in range(atm, atm+sgn*int(p.spot0920*0.06), sgn*50) if (kk,r) not in full]
        res[f'{r}_holes_0_6pct']=len(holes)
    rows.append(res)
b=pd.DataFrame(rows); b.to_csv('Reports/dataset/band.csv',index=False)
print(b.describe().T[['min','25%','50%','75%','max']])
print((b.call_holes_0_6pct>0).sum(), (b.put_holes_0_6pct>0).sum(), len(b))
sp=set(r[0] for r in c.execute("select distinct substr(datetime,1,10) from spot_1min"))
od=set(prof.date)
print('spot days w/o options', sorted(sp-od)); print('option days w/o spot', len(od-sp), min(od-sp), max(od-sp))
