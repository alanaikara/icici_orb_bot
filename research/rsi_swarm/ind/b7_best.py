"""Only candidate from batch 7 to open the locked holdout: PCLOSE_0.5_AM.
Holdout rule fixed BEFORE opening (22 Dec): Feb-Jun 2026 mean fwd60 >= 15 pts and t >= 1.0; else FAILED."""
import importlib.util, os
_p = os.path.join(os.path.dirname(__file__), 'b7_drop_time.py')
_s = importlib.util.spec_from_file_location('b7', _p); _m = importlib.util.module_from_spec(_s); _s.loader.exec_module(_m)
FILTERS = {'PCLOSE_0.5_AM': _m.FILTERS['PCLOSE_0.5_AM']}
