"""Follow-ups after strata.py (labelled as such in the report):
1. per-year evidence of the pushed rules (their horizon and 60d);
2. 60d one-way cuts for the rules whose overall 60d excess clears cost (reference: 60d crosses quarters,
   so calendar dims are excluded here);
3. held-out filter test: filters picked mechanically on IS (<2023) only, then measured on OOS.
   Pick rule: within each regime dim, keep the levels whose IS mean excess >= the rule's IS mean."""
import numpy as np, pandas as pd
import stats as S
from strata import attach

COST = S.COST
pd.set_option('display.width', 250); pd.set_option('display.max_rows', 500)
ev = attach(pd.read_parquet('data/events.parquet'))
CORE = {'foreign_trust_both_buy_3d': 20, 'breakout_60d_volume': 10}
LONG60 = ['foreign_trust_both_buy_3d', 'trust_buy_5d_top', 'inst_buy_streak_5d', 'margin_cleanup_up', 'foreign_buy_5d_top', 'breakout_60d_volume']


def daily(g, h, col='xm'):
    c = f'{col}{h}'
    return g.dropna(subset=[c]).groupby('d')[c].mean().sort_index()


def summ(g, h, col='xm'):
    x = daily(g, h, col)
    if len(x) < 15: return None
    i, o = x[x.index < S.SPLIT], x[x.index >= S.SPLIT]
    return dict(n=int(g[f'{col}{h}'].notna().sum()), dates=len(x), ex=x.mean(), net=x.mean() - COST,
                t_net=S.nw_t(x.values - COST, h), is_net=i.mean() - COST if len(i) else np.nan,
                oos_net=o.mean() - COST if len(o) else np.nan, t_is_net=S.nw_t(i.values - COST, h),
                t_oos_net=S.nw_t(o.values - COST, h), dates_is=len(i), dates_oos=len(o))


out = {}
# 1. yearly
yr = []
for r, h in list(CORE.items()) + [(r, 60) for r in CORE]:
    g = ev[ev.rule == r]
    for y, gy in g.groupby(g.d.dt.year):
        x = daily(gy, h)
        if len(x) >= 5:
            yr.append(dict(rule=r, h=h, year=y, n=int(gy[f'xm{h}'].notna().sum()), dates=len(x), net=x.mean() - COST,
                           ind_part=(gy[f'xm{h}'] - gy[f'xi{h}']).mean()))
yr = pd.DataFrame(yr)
print('=== 1. yearly net excess (market baseline) and industry part (xm - xi)')
print(yr.pivot_table(index='year', columns=['rule', 'h'], values='net').round(2).to_string())
print(yr.pivot_table(index='year', columns=['rule', 'h'], values='ind_part').round(2).to_string())
yr.to_csv('refine_yearly.csv', index=False, encoding='utf-8-sig')

# 2. 60d one-way cuts
rows = []
for r in LONG60:
    g = ev[ev.rule == r]
    s = summ(g, 60); s.update(rule=r, dim='ALL', level='ALL'); rows.append(s)
    s = summ(g, 60, 'xi'); s.update(rule=r, dim='ALL(xi)', level='ALL'); rows.append(s)
    for dim in ['ind', 'trend', 'mkt_vol', 'mkt_mom', 'size', 'mkt', 'prerun', 'strength']:
        for lvl, gg in g.groupby(dim, observed=True):
            s = summ(gg, 60)
            if s and s['dates_is'] >= 20 and s['dates_oos'] >= 20:
                s.update(rule=r, dim=dim, level=str(lvl)); rows.append(s)
t60 = pd.DataFrame(rows)
t60['p'] = [S.p_two(x) if x > 0 else 1.0 for x in t60.t_net]
fam = t60[~t60.dim.str.startswith('ALL')]
t60['bh'] = S.bh(fam.p).reindex(t60.index).fillna(False)
t60['pass'] = (t60.is_net > 0) & (t60.t_is_net >= 2) & (t60.oos_net > 0) & t60.bh
t60.to_csv('refine_60d.csv', index=False, encoding='utf-8-sig')
cols = ['rule', 'dim', 'level', 'n', 'dates_is', 'dates_oos', 'is_net', 'oos_net', 't_net', 't_is_net', 't_oos_net', 'bh', 'pass']
print('=== 2. 60d cuts: cells', len(fam), 'pass', int(t60['pass'].sum()))
print(t60[cols].round(2).to_string(index=False))

# 3. IS-picked composite filters, measured OOS
DIMS = ['trend', 'mkt_vol', 'size']  # 3-dim version; lny/prerun dropped after the 5-dim run showed tiny samples (post hoc)
res = []
for r, hs in [('foreign_trust_both_buy_3d', (20, 60)), ('breakout_60d_volume', (10, 60)), ('trust_buy_5d_top', (20, 60)),
              ('inst_buy_streak_5d', (20, 60))]:
    g = ev[ev.rule == r]
    for h in hs:
        gi = g[g.d < S.SPLIT]
        base_is = daily(gi, h).mean()
        keep = {}
        for dim in DIMS:
            lv = []
            for lvl, gg in gi.groupby(dim, observed=True):
                x = daily(gg, h)
                if len(x) >= 20 and x.mean() >= base_is: lv.append(lvl)
            keep[dim] = lv
        mask = np.ones(len(g), bool)
        for dim, lv in keep.items():
            mask &= g[dim].isin(lv).values
        for lab, gg in (('rule as pushed', g), ('IS-picked filters', g[mask]), ('rejected by filters', g[~mask])):
            s = summ(gg, h)
            if s: res.append(dict(rule=r, h=h, variant=lab, kept='; '.join(f'{k}={",".join(map(str, v))}' for k, v in keep.items()) if lab != 'rule as pushed' else '', **s))
res = pd.DataFrame(res)
res.to_csv('refine_filters.csv', index=False, encoding='utf-8-sig')
print('=== 3. IS-picked filters (picked on <2023, judged on >=2023)')
print(res[['rule', 'h', 'variant', 'n', 'dates_is', 'dates_oos', 'is_net', 'oos_net', 't_is_net', 't_oos_net']].round(2).to_string(index=False))
print(res[res.variant == 'IS-picked filters'][['rule', 'h', 'kept']].to_string(index=False))
