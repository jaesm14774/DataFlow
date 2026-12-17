"""Pre-registered one-way cuts and two-way hypotheses from GRID.md, for every rule x 5/10/20d.
Writes strata_cells.csv (every cell, both baselines, IS/OOS/ALL) and prints the gate survivors."""
import numpy as np, pandas as pd
import stats as S
import industry

COST = S.COST
HZ = (5, 10, 20)
CONTROLS = {'foreign_sell_5d_bottom', 'tdcc_big_holder_down'}
CORE = {'foreign_trust_both_buy_3d': 20, 'breakout_60d_volume': 10}


def tercile(s, labels=('低', '中', '高')):
    return pd.qcut(s, 3, labels=labels)


def calendar_windows(dates):
    """Per session: report-deadline window and lunar-new-year windows (from the full session calendar)."""
    d = pd.Series(pd.DatetimeIndex(sorted(set(pd.read_parquet('data/universe.parquet').d.unique()) | set(dates))))
    pos = pd.Series(np.arange(len(d)), index=d)
    deadline = pd.Series(False, index=d)
    for y in range(d.dt.year.min(), d.dt.year.max() + 1):
        for m, dd in ((3, 31), (5, 15), (8, 14), (11, 14)):
            i = d.searchsorted(pd.Timestamp(y, m, dd))
            deadline.iloc[max(0, i - 10):i + 11] = True
    lny = pd.Series('', index=d)
    gaps = d.diff().dt.days
    lny_end = (d.dt.month == 1) & (d.dt.day >= 20) | (d.dt.month == 2)  # LNY reopening falls between Jan 20 and Feb 28; excludes New-Year bridges
    for i in np.where((gaps >= 5) & lny_end)[0]:
        lny.iloc[max(0, i - 10):i] = '封關前10日'
        lny.iloc[i:i + 10] = '開紅後10日'
    return deadline, lny


def attach(ev):
    ev = ev.copy()
    ev['quarter'] = 'Q' + ev.d.dt.quarter.astype(str)
    ev['yearend'] = np.where(ev.d.dt.month >= 11, '11-12月', '其他月')
    ev['exdiv'] = np.where(ev.d.dt.month.between(6, 9), '6-9月', '其他月')
    deadline, lny = calendar_windows(ev.d.unique())
    ev['deadline'] = np.where(ev.d.map(deadline), '財報截止±10日', '其他')
    ev['lny'] = ev.d.map(lny).replace('', '其他')
    ev['trend'] = np.where(ev.mkt_above_ma120, '多頭(>MA120)', '空頭(<MA120)')
    dates = ev.drop_duplicates('d').set_index('d')
    ev['mkt_vol'] = ev.d.map(tercile(dates.mkt_vol20))
    ev['mkt_mom'] = ev.d.map(tercile(dates.mkt_ret20))
    ev['size'] = pd.cut(ev.size_pct, [0, 1 / 3, 2 / 3, 1.0001], labels=['小', '中', '大'])
    ev['era'] = pd.cut(ev.d.dt.year, [2014, 2018, 2021, 2023, 2026], labels=['2015-18', '2019-21', '2022-23', '2024-26'])
    ev['strength'] = ev.groupby('rule').metric.transform(lambda s: tercile(s.abs().rank(method='first')).astype(str))
    ev['prerun'] = ev.groupby('rule').ret20.transform(lambda s: tercile(s.rank(method='first')).astype(str))
    ev['elec'] = np.where(ev.ind.isin(industry.ELECTRONICS), '電子', '非電子')
    return ev


ONE_WAY = ['ind', 'quarter', 'yearend', 'exdiv', 'deadline', 'lny', 'trend', 'mkt_vol', 'mkt_mom', 'size', 'mkt', 'era', 'strength', 'prerun']
TWO_WAY = {  # GRID.md H-A .. H-E
    'H-A': (['trust_buy_5d_top', 'foreign_trust_both_buy_3d'], ['yearend', 'quarter']),
    'H-B': (['breakout_60d_volume'], ['trend', 'mkt_mom']),
    'H-C': (['breakout_60d_volume'], ['size', 'prerun']),
    'H-D': (['foreign_buy_5d_top', 'foreign_trust_both_buy_3d', 'inst_buy_streak_5d', 'oversold_foreign_buy'], ['elec', 'size']),
    'H-E': (list(CORE), ['prerun', 'trend']),
}


def daily(g, h, col):
    c = f'{col}{h}'
    return g.dropna(subset=[c]).groupby('d')[c].mean().sort_index()


def score(g, h, col):
    x = daily(g, h, col)
    i, o = x[x.index < S.SPLIT], x[x.index >= S.SPLIT]
    if len(i) < 20 or len(o) < 20:
        return None
    n = g[f'{col}{h}'].notna().sum()
    yr = x.groupby(x.index.year).agg(['mean', 'size']); yr = yr[yr['size'] >= 5]
    return {
        'n': int(n), 'dates_is': len(i), 'dates_oos': len(o),
        'ex': x.mean(), 'ex_is': i.mean(), 'ex_oos': o.mean(),
        't_net': S.nw_t(x.values - COST, h), 't_gross': S.nw_t(x.values, h),
        't_is_net': S.nw_t(i.values - COST, h), 't_is_gross': S.nw_t(i.values, h),
        't_oos_net': S.nw_t(o.values - COST, h),
        'yrs_pos_net': f"{int((yr['mean'] > COST).sum())}/{len(yr)}",
        'yrs_neg': f"{int((yr['mean'] < 0).sum())}/{len(yr)}",
        'win': (g[f'{col}{h}'] > COST).mean(),
    }


def run():
    ev = attach(pd.read_parquet("data/events.parquet"))
    rows = []
    for rule, g in ev.groupby('rule'):
        for h in HZ:
            for col in ('xm', 'xi'):
                base = score(g, h, col)
                if base: rows.append({'rule': rule, 'h': h, 'base': col, 'dim': 'ALL', 'level': 'ALL', **base})
                for dim in ONE_WAY:
                    for lvl, gg in g.groupby(dim, observed=True):
                        s = score(gg, h, col)
                        if s: rows.append({'rule': rule, 'h': h, 'base': col, 'dim': dim, 'level': str(lvl), **s})
            for hyp, (rules, dims) in TWO_WAY.items():
                if rule not in rules: continue
                a, b = dims
                for (la, lb), gg in g.groupby([a, b], observed=True):
                    s = score(gg, h, 'xm')
                    if s: rows.append({'rule': rule, 'h': h, 'base': 'xm', 'dim': f'{hyp}:{a}x{b}', 'level': f'{la}|{lb}', **s})
    t = pd.DataFrame(rows)
    # gate. buy side: net excess; avoid side: gross excess negative. Each cell is tested in the
    # direction that matches its rule (controls = avoid) and, for long rules, also as an avoid flag.
    t['buy_pass'] = (t.ex_is > COST) & (t.t_is_net >= 2) & (t.ex_oos > COST)
    t['avoid_pass'] = (t.ex_is < 0) & (t.t_is_gross <= -2) & (t.ex_oos < 0)
    t['p_buy'] = [S.p_two(x) if x > 0 else 1.0 for x in t.t_net]
    t['p_avoid'] = [S.p_two(x) if x < 0 else 1.0 for x in t.t_gross]
    fam = t[t.dim != 'ALL']
    p = pd.concat([fam.p_buy.rename(lambda i: f'b{i}'), fam.p_avoid.rename(lambda i: f'a{i}')])
    flag = S.bh(p, 0.10)
    t['bh_buy'] = t.index.map(lambda i: bool(flag.get(f'b{i}', False)))
    t['bh_avoid'] = t.index.map(lambda i: bool(flag.get(f'a{i}', False)))
    t['BUY'] = t.buy_pass & t.bh_buy
    t['AVOID'] = t.avoid_pass & t.bh_avoid
    t.to_csv('strata_cells.csv', index=False, encoding='utf-8-sig')
    m = len(p)
    print(f'cells tested (buy+avoid tests): {m}; expected false positives at raw p<0.05: {0.05 * m:.0f}')
    print('raw buy_pass', int(fam.buy_pass.sum()), '| BUY (also BH)', int(t.BUY.sum()),
          '| raw avoid_pass', int(fam.avoid_pass.sum()), '| AVOID (also BH)', int(t.AVOID.sum()))
    return t


if __name__ == '__main__':
    pd.set_option('display.width', 250); pd.set_option('display.max_rows', 400)
    t = run()
    cols = ['rule', 'h', 'base', 'dim', 'level', 'n', 'dates_is', 'dates_oos', 'ex', 'ex_is', 'ex_oos', 't_net', 't_is_net', 't_oos_net', 'yrs_pos_net', 'win']
    print(t[t.BUY][cols].sort_values(['rule', 'h', 'base', 'dim']).round(2).to_string())
    print(t[t.AVOID][cols[:-2] + ['t_gross', 'yrs_neg']].sort_values(['rule', 'h']).round(2).to_string())
