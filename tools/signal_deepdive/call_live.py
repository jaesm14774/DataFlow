"""Feasibility check for the PRE-call effect: only calls that the live collector actually saw >= N days
before the call (法說會_歷史.create_time, live era from 2023-02). Entry = close of the first session
after the day it was seen; exit = close of the call day (variable hold) or fixed 5 sessions."""
import numpy as np, pandas as pd
import stats as S
from events import panel
P, elig, grp, meta, regime = panel()
ac = P['ac']; sessions = ac.index
base = ac.where(elig)
h = pd.read_parquet('data/call_hist.parquet'); h['call'] = pd.to_datetime(h.d); h['seen'] = pd.to_datetime(h.create_time).dt.normalize()
h['code'] = h.code.astype(str).str.strip()
h = h[(h.seen >= '2023-02-01') & h.code.isin(ac.columns)].drop_duplicates(['code', 'call'])
h['lead'] = (h.call - h.seen).dt.days
rows = []
for _, r in h[h.lead >= 4].iterrows():
    i0 = sessions.searchsorted(r.seen, side='right')      # first session after the day it was seen
    i1 = sessions.searchsorted(r.call, side='right') - 1  # call day (or last session before)
    if i0 >= len(sessions) or i1 <= i0 or not elig.iat[i0 - 1, ac.columns.get_loc(r.code)]: continue  # elig[i0-1] = liquid and not locked at the i0 entry close
    c = ac[r.code]; e = c.iat[i0]
    mkt = base.iloc[i1] / base.iloc[i0] - 1
    for lab, j in (('到法說當日', i1), ('固定5日', min(i0 + 5, len(sessions) - 1))):
        mk = (base.iloc[j] / base.iloc[i0] - 1).mean() * 100
        rows.append(dict(code=r.code, d=sessions[i0], lead=r.lead, hold=lab, n_sess=j - i0, ret=(c.iat[j] / e - 1) * 100, ex=(c.iat[j] / e - 1) * 100 - mk))
d = pd.DataFrame(rows).dropna()
for lab, g in d.groupby('hold'):
    x = g.groupby('d').ex.mean()
    print(lab, 'events', len(g), 'dates', len(x), 'mean sessions', round(g.n_sess.mean(), 1), 'ex %.2f' % x.mean(), 'net %.2f' % (x.mean() - 0.6), 't %.2f' % S.nw_t(x.values, 5), 'win %.2f' % (g.ex > 0).mean())
    for y, gy in g.groupby(g.d.dt.year):
        print('   ', y, len(gy), round(gy.groupby('d').ex.mean().mean(), 2))
d.to_csv('call_live.csv', index=False)
