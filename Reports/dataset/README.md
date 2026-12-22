# NIFTY intraday options backtest dataset

Builds `Data/nifty_bt.db` from the ICICI Breeze download `Data/options_1min.db` (read only).

```bash
python3 Reports/dataset/profile.py Data/options_1min.db        # day_profile.csv: ATM / OTM coverage per day
python3 Reports/dataset/band.py Data/options_1min.db           # band.csv: strike holes per day
python3 Reports/dataset/xcheck_volrix.py Data/options_1min.db  # compare with volrix_sample.json (Volrix minute bars)
python3 Reports/dataset/build_dataset.py Data/options_1min.db Data/nifty_bt.db   # resumable; re-run if it stops at the time budget
```

Read it in a backtest with `src/backtest/nifty_dataset.py` (`NiftyData`). Use days with grade A or B.
Grades: A = spot + ATM + every 50-pt strike to 6% OTM full; B = spot + ATM full, some near-OTM strikes missing;
C = no spot minutes or no ATM; X = no options or special session.

Notes: bar times are bar start (IST). After 3 Aug 2026 the official close comes from the closing auction
and can differ from the 15:29 bar by 100+ points; settle expiries on `days.spot_daily_close`.
