import sqlite3, pandas as pd, numpy as np, json, sys
DB=sys.argv[1] if len(sys.argv)>1 else 'Data/options_1min.db'
c=sqlite3.connect(f'file:{DB}?mode=ro',uri=True)
spot=pd.read_sql("select datetime,close from spot_1min",c,parse_dates=['datetime'])
spot['d']=spot.datetime.dt.strftime('%Y-%m-%d'); spot['t']=spot.datetime.dt.strftime('%H:%M')
s920=spot[spot.t=='09:20'].set_index('d').close
out=[]
dates=[r[0] for r in c.execute("select distinct substr(datetime,1,10) from option_bars order by 1")]
for d in dates:
    df=pd.read_sql(f"select expiry,strike,right,substr(datetime,12,5) t,close,volume,oi from option_bars where datetime>='{d} 00' and datetime<'{d} 99'",c)
    exps=sorted(df.expiry.unique()); ex=exps[0]
    df=df[df.expiry==ex]
    cnt=df[df.t<='15:29'].groupby(['strike','right']).size()
    rec=dict(date=d,expiry=ex,n_exp=len(exps),n_contracts=len(cnt),kmin=int(df.strike.min()),kmax=int(df.strike.max()))
    sp=s920.get(d)
    rec['spot0920']=None if sp is None else float(sp)
    if sp is not None:
        atm=int(round(sp/50)*50); rec['atm']=atm
        for off in [0,100,200,300,500]:
            for r,sgn in [('call',1),('put',-1)]:
                k=atm+sgn*off
                rec[f'{r[0]}{off}']=int(cnt.get((k,r),0))
        # pct OTM coverage
        for p in [1,2,3,5]:
            kc=int(round(sp*(1+p/100)/50)*50); kp=int(round(sp*(1-p/100)/50)*50)
            rec[f'c{p}pct']=int(cnt.get((kc,'call'),0)); rec[f'p{p}pct']=int(cnt.get((kp,'put'),0))
    out.append(rec)
pd.DataFrame(out).to_csv('Reports/dataset/day_profile.csv',index=False)
print(len(out))
