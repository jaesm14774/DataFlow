"""One-way cuts for the event pushes (GRID.md dims that exist for events + event-specific details)."""
import numpy as np, pandas as pd
import stats as S
COST = S.COST
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 500)
ev = pd.read_parquet('data/event_panel.parquet')


def summ(g, h, col='xm'):
    c = f'{col}{h}'
    x = g.dropna(subset=[c]).groupby('d')[c].mean().sort_index()
    if len(x) < 30: return None
    i, o = x[x.index < S.SPLIT], x[x.index >= S.SPLIT]
    yr = x.groupby(x.index.year).mean()
    return dict(n=int(g[c].notna().sum()), dates_is=len(i), dates_oos=len(o), ex=x.mean(), t=S.nw_t(x.values, h),
                net=x.mean() - COST, t_net=S.nw_t(x.values - COST, h), ex_is=i.mean(), ex_oos=o.mean(),
                t_is=S.nw_t(i.values, h), t_oos=S.nw_t(o.values, h), yrs_pos=f'{int((yr > 0).sum())}/{len(yr)}',
                win=(g[c] > 0).mean(), xi=g[f'xi{h}'].mean())


rows = []
sets = {'buyback': (ev[ev.event == 'buyback'], ['ind', 'quarter', 'trend', 'mkt_vol', 'size', 'mkt', 'era', 'prerun', 'purpose', 'history', 'px_vs_range', 'amt_vs_turnover', 'liq50'], (5, 10, 20, 60)),
        'call_POST': (ev[(ev.event == 'call') & ev.kind.str.startswith('POST')], ['ind', 'call_q', 'trend', 'mkt_vol', 'size', 'mkt', 'era', 'prerun', 'liq50'], (5, 10, 20)),
        'call_PRE': (ev[(ev.event == 'call') & ev.kind.str.startswith('PRE')], ['ind', 'call_q', 'size', 'prerun'], (5, 10))}
for name, (g, dims, hs) in sets.items():
    for h in hs:
        s = summ(g, h)
        if s: rows.append(dict(set=name, h=h, dim='ALL', level='ALL', **s))
        for dim in dims:
            for lvl, gg in g.groupby(dim, observed=True):
                s = summ(gg, h)
                if s: rows.append(dict(set=name, h=h, dim=dim, level=str(lvl), **s))
t = pd.DataFrame(rows)
fam = t[t.dim != 'ALL']
p_buy = pd.Series([S.p_two(x) if x > 0 else 1.0 for x in fam.t_net], index=fam.index)
p_av = pd.Series([S.p_two(x) if x < 0 else 1.0 for x in fam.t], index=fam.index)
flag = S.bh(pd.concat([p_buy.rename(lambda i: f'b{i}'), p_av.rename(lambda i: f'a{i}')]))
t['BUY'] = [bool(flag.get(f'b{i}', False)) for i in t.index] & (t.ex_is > COST) & (t.ex_oos > COST)
t['AVOID'] = [bool(flag.get(f'a{i}', False)) for i in t.index] & (t.ex_is < 0) & (t.t_is <= -2) & (t.ex_oos < 0)
t.to_csv('events_cells.csv', index=False, encoding='utf-8-sig')
print('cells', len(fam) * 2, 'BUY', int(t.BUY.sum()), 'AVOID', int(t.AVOID.sum()))
cols = ['set', 'h', 'dim', 'level', 'n', 'dates_is', 'dates_oos', 'ex', 't', 'ex_is', 'ex_oos', 't_is', 't_oos', 'yrs_pos', 'xi', 'BUY', 'AVOID']
print(t[cols].round(2).to_string(index=False))
