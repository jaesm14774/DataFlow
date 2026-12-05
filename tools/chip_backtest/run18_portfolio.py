"""Tradeable portfolio backtest: monthly rebalance, equal weight, real costs, total-return prices.

READ FIRST - this is NOT an out-of-sample test. Every ingredient below was already seen to work
(or fail) on this same history (REPORT sections 1, 14, 15, 17). The question here is only whether
those event-study edges survive as something one could actually hold: costs, turnover, drawdown,
capacity. Forward evidence is what can confirm it.

Definitions (fixed before the first run; every variant is reported, none is dropped):
 signal   : last session of each month, 2015-01 onward; trade at the next session's open
 universe : 4-digit common stocks, 20d mean turnover >= NT$10m (sensitivity: 50m)
 flow     : mean of the percentile ranks of 投信 5d and 外資 20d net buy / volume
 hi       : percentile rank of close / 250d high
 imom     : percentile rank of 6-1 intraday momentum (run17 H3)
 fh       : percentile rank of foreign holding ratio 13w change (2018+, missing = not used)
 avoid    : drop revenue-yoy-acceleration bottom20% (data ends 2025-02), omom_12_1 top20%,
            max20 top20%, imom_6_1 bottom20%; a missing value never excludes
 V0  equal weight of the whole universe (benchmark)
 V1  top N by mean(flow, hi)
 V2  V1 after avoid
 V3  top N by mean(flow, hi, imom) after avoid
 V4  whole universe after avoid, equal weight (negative screen only, no selection)
 V5  top N by mean(flow, hi, fh) after avoid, evaluated 2018-02 onward
 N = 30 (sensitivity: 20, 50). A holding is kept while it ranks inside the top 2N.
 costs    : buy 0.1425%, sell 0.1425% + 0.3% tax (sensitivity: +0.1% slippage per side)
 a name opening >= 8.5% above its reference price cannot be newly bought.
 If a score feed is missing on a signal date (institutional data gaps), last month's holdings are
 kept untraded. (Added after the first run silently skipped those months' returns - a bug fix.)
 Benchmark timing: the index has closes only, so open execution is compared with it one session
 boundary apart. "close" execution (trade at the close of the session after the signal, same
 buy block applied to closes locked at limit-up) is the like-for-like comparison with the index.
 (Added after review; the definitions above are unchanged.)
 Revenue data ends 2025-02, so the acc screen is inactive for 2015 and from 2025-04 signals on.
 Not modelled: limit-down exits, market impact, delisted stocks (absent from the database)."""
import numpy as np, pandas as pd, bt
from run6_stats import nw_t
from run16_adjusted import inst_features, revenue_features, qfiis_features
from run17_price_factors import features as price_features

BUY, SELL = 0.001425, 0.001425 + 0.003
START = pd.Timestamp('2015-01-01')


def prepare():
    px = bt.load_adjusted_px().sort_values(['code', 'd']).reset_index(drop=True)
    g = px.groupby('code', sort=False)
    px['adv20'] = (px.c_raw * px.v * 1000).groupby(px.code, sort=False).transform(lambda s: s.rolling(20, min_periods=15).mean())
    px['hi250'] = px.c / g.c.transform(lambda s: s.rolling(250, min_periods=120).max())
    nxt = g[['o', 'c']].shift(-1)
    px['next_open'] = nxt.o
    px['gap'] = nxt.o / px.c - 1  # reference-adjusted next-open gap
    locked = (px.c_raw >= px.h_raw) & (px.c / g.c.shift() - 1 >= 0.095)
    px['next_locked'] = locked.groupby(px.code, sort=False).shift(-1, fill_value=False).astype(bool)
    days = np.sort(px.d.unique())
    X = px[['code', 'd', 'adv20', 'hi250', 'next_open', 'gap', 'next_locked']]
    X = X.merge(price_features(px), on=['code', 'd'], how='left')
    X = X.merge(inst_features(px), on=['code', 'd'], how='left')
    month_end = pd.Series(days).groupby(pd.Series(days).dt.to_period('M')).max().values
    month_end = month_end[(month_end >= np.datetime64(START)) & (month_end < days[-1])]
    X = X[X.d.isin(month_end)].replace([np.inf, -np.inf], np.nan)
    # slow features: carry the latest published value to the signal date
    X = X.sort_values('d')
    rv = revenue_features(days)[['code', 'd', 'acc']].dropna().sort_values('d')
    X = pd.merge_asof(X, rv, on='d', by='code', tolerance=pd.Timedelta(days=45))
    fh = qfiis_features(days)[['code', 'd', 'd13']].dropna().sort_values('d')
    X = pd.merge_asof(X, fh, on='d', by='code', tolerance=pd.Timedelta(days=14))
    O = px.pivot(index='d', columns='code', values='o').reindex(days)
    C = px.pivot(index='d', columns='code', values='c').reindex(days).ffill()
    return X, O, C, days, month_end


def period_returns(P, C, days, month_end):
    """Return of each name from the entry price (matrix P: opens or closes of the session after
    signal i) to the same price after signal i+1 (last known close when a name does not trade that
    day; the last period ends at the last close)."""
    entry = [days[np.searchsorted(days, s) + 1] for s in month_end]
    R = []
    for i, e in enumerate(entry):
        start = P.loc[e]
        end = (P.loc[entry[i + 1]].fillna(C.loc[entry[i + 1]])) if i + 1 < len(entry) else C.iloc[-1]
        R.append(end / start - 1)
    R = pd.DataFrame(R, index=pd.to_datetime(month_end))
    return R, pd.to_datetime(entry)


def score(S, variant, min_adv):
    """Cross-section on one signal date -> (candidates, score or None for hold-everything)."""
    U = S[(S.adv20 >= min_adv) & S.next_open.gt(0)].set_index('code')
    if variant == 'V0':
        return U, None
    r = lambda f: U[f].rank(pct=True)
    flow = (r('t_r5') + r('f_r20')) / 2
    parts = {'V1': [flow, r('hi250')], 'V2': [flow, r('hi250')], 'V3': [flow, r('hi250'), r('imom_6_1')],
             'V4': [], 'V5': [flow, r('hi250'), r('d13')]}[variant]
    bad = pd.Series(False, index=U.index)
    if variant != 'V1':
        bad = (r('acc') <= 0.2) | (r('omom_12_1') > 0.8) | (r('max20') > 0.8) | (r('imom_6_1') <= 0.2)
    if not parts:
        return U[~bad], None
    sc = pd.concat(parts, axis=1)
    sc = sc.mean(axis=1).where(sc.iloc[:, 0].notna() & sc.iloc[:, 1].notna())
    return U, sc.where(~bad).dropna().sort_values(ascending=False)


def simulate(X, R, variant, n=30, min_adv=1e7, slip=0.0, start=START, close_exec=False):
    by = {d: g for d, g in X.groupby('d')}
    w = pd.Series(dtype=float)  # drifted weights carried into the rebalance
    out = []
    for d in R.index[R.index >= start]:
        U, sc = score(by[d], variant, min_adv)
        buyable = U.index[~U.next_locked] if close_exec else U.index[U.gap < 0.085]
        if sc is not None and sc.empty:
            if w.empty:
                continue
            names = None  # score feed missing on the signal date: keep last month's holdings
        elif sc is None:
            names = [c for c in U.index if c in w.index or c in buyable]
        else:
            keep = [c for c in sc.index[:2 * n] if c in w.index]
            keep = keep[:n]
            add = [c for c in sc.index if c not in keep and c in buyable]
            names = keep + add[:n - len(keep)]
        if names is not None and not names:
            continue
        target = w if names is None else pd.Series(1.0 / len(names), index=names)
        names = list(target.index)
        both = pd.concat([w, target], axis=1, keys=['old', 'new']).fillna(0.0)
        delta = both.new - both.old
        buys, sells = delta[delta > 0].sum(), -delta[delta < 0].sum()
        cost = buys * (BUY + slip) + sells * (SELL + slip)
        ret = R.loc[d].reindex(names).fillna(0.0)
        gross = float((target * ret).sum())
        out.append((d, gross, gross - cost, (buys + sells) / 2, len(names)))
        w = target * (1 + ret) / (1 + gross)
    return pd.DataFrame(out, columns=['d', 'gross', 'net', 'turnover', 'names']).set_index('d')


def metrics(m, bench, tri, label):
    net = m.net
    eq = (1 + net).cumprod()
    yrs = len(net) / 12
    ex = net - bench.reindex(net.index)
    exi = net - tri.reindex(net.index)
    return {'portfolio': label, 'months': len(net), 'cagr': eq.iloc[-1] ** (1 / yrs) - 1,
            'vol': net.std() * np.sqrt(12), 'sharpe': net.mean() / net.std() * np.sqrt(12),
            'max_dd': (eq / eq.cummax().clip(lower=1) - 1).min(), 'turnover_yr': m.turnover.mean() * 12,
            'cost_drag_yr': (m.gross - m.net).mean() * 12, 'avg_names': m.names.mean(),
            'ex_universe_yr': ex.mean() * 12, 'ex_universe_t': nw_t(ex.values, 3),
            'ex_tri_yr': exi.mean() * 12, 'ex_tri_t': nw_t(exi.values, 3),
            'tri_cagr': (1 + tri.reindex(net.index)).prod() ** (1 / yrs) - 1,
            'ex_univ_2015_20': ex[ex.index < '2021-01-01'].mean() * 12,
            'ex_univ_2021on': ex[ex.index >= '2021-01-01'].mean() * 12}


def random_percentile(X, R, m, n=30, min_adv=1e7, sims=2000, seed=7):
    """Share of random n-stock monthly portfolios (same dates, same universe, gross) beaten."""
    rng = np.random.default_rng(seed)
    by = {d: g for d, g in X.groupby('d')}
    total = np.ones(sims)
    for d in m.index:
        U, _ = score(by[d], 'V0', min_adv)
        r = R.loc[d].reindex(U.index[U.gap < 0.085]).fillna(0.0).values
        total *= 1 + r[np.argsort(rng.random((sims, len(r))), axis=1)[:, :n]].mean(axis=1)
    return float((total < (1 + m.gross).prod()).mean())


def tri_returns(entry, R, last_day, close_exec=False):
    """Index return per period. Open execution: close before the entry open (index has closes only);
    close execution: close of the entry session itself (like-for-like)."""
    t = pd.read_parquet(f'{bt.S}/tri.parquet').set_index('d').tri.sort_index()
    shift = pd.Timedelta(days=0 if close_exec else 1)
    at = [t.asof(e - shift) for e in entry] + [t.asof(pd.Timestamp(last_day))]
    return pd.Series(np.array(at[1:]) / np.array(at[:-1]) - 1, index=R.index)


def main():
    X, O, C, days, month_end = prepare()
    R, entry = period_returns(O, C, days, month_end)
    tri = tri_returns(entry, R, days[-1])
    Rc, _ = period_returns(C.where(O.notna()), C, days, month_end)
    tri_c = tri_returns(entry, Rc, days[-1], close_exec=True)
    rows, monthly, yearly = [], {}, {}
    for min_adv in (1e7, 5e7):
        base = simulate(X, R, 'V0', min_adv=min_adv)
        base_fh = base[base.index >= '2018-02-01']
        tag = f'adv{int(min_adv / 1e6)}m'
        for variant in ('V0', 'V1', 'V2', 'V3', 'V4', 'V5'):
            for n in ((30,) if variant in ('V0', 'V4') else (20, 30, 50)):
                for slip in (0.0, 0.001):
                    start = pd.Timestamp('2018-02-01') if variant == 'V5' else START
                    m = simulate(X, R, variant, n=n, min_adv=min_adv, slip=slip, start=start)
                    bench = (base_fh if variant == 'V5' else base).net
                    row = metrics(m, bench, tri, variant)
                    row.update({'universe': tag, 'N': n, 'slip': slip})
                    if n == 30 and slip == 0 and variant not in ('V0', 'V4'):
                        row['beats_random'] = random_percentile(X, R, m, n=n, min_adv=min_adv)
                    rows.append(row)
                    if n == 30 and slip == 0 and min_adv == 1e7:
                        monthly[variant] = m.net
    # like-for-like against the index (close execution) and the window where every avoid screen is live
    check = []
    base_c = simulate(X, Rc, 'V0', close_exec=True).net
    base_o = simulate(X, R, 'V0').net
    for variant in ('V0', 'V1', 'V2', 'V3', 'V4', 'V5'):
        start = pd.Timestamp('2018-02-01') if variant == 'V5' else START
        for n in ((30,) if variant in ('V0', 'V4') else (20, 30, 50)):
            m = simulate(X, Rc, variant, n=n, start=start, close_exec=True)
            om = simulate(X, R, variant, n=n, start=start)
            for exec_, mm, bench, index in (('close', m, base_c, tri_c), ('open', om, base_o, tri)):
                for window, lo, hi in (('all', None, None), ('acc_screen_live', '2016-02-01', '2025-03-01'), ('from_2025_03', '2025-03-01', None)):
                    part = mm[(mm.index >= (lo or '1900')) & (mm.index < (hi or '2100'))]
                    row = metrics(part, bench, index, variant)
                    d = pd.concat([part.net, index.reindex(part.index)], axis=1, keys=['p', 'i']).dropna()
                    beta = np.polyfit(d.i, d.p, 1)[0]; resid = d.p - beta * d.i
                    row.update({'exec': exec_, 'window': window, 'N': n, 'beta': beta,
                                'alpha_yr': resid.mean() * 12, 'alpha_t': nw_t(resid.values, 3)})
                    check.append(row)
    K = pd.DataFrame(check); K.to_csv('run18_checks.csv', index=False)
    M = pd.DataFrame(rows)
    M.to_csv('run18_portfolio.csv', index=False)
    Y = pd.DataFrame(monthly).assign(TAIEX_TR=tri)
    Y.to_csv(f'{bt.S}/run18_monthly.csv')
    risk = []
    for c in Y:
        x = Y[c].dropna(); eq = (1 + x).cumprod()
        row = {'series': c, 'months': len(x), 'cagr': eq.iloc[-1] ** (12 / len(x)) - 1, 'sharpe': x.mean() / x.std() * np.sqrt(12),
               'max_dd': (eq / eq.cummax().clip(lower=1) - 1).min()}
        if c != 'TAIEX_TR':
            d = Y[[c, 'TAIEX_TR']].dropna(); beta, _ = np.polyfit(d.TAIEX_TR, d[c], 1)
            resid = d[c] - beta * d.TAIEX_TR
            row.update({'beta': beta, 'alpha_yr': resid.mean() * 12, 'alpha_t': nw_t(resid.values, 3)})
        risk.append(row)
    risk = pd.DataFrame(risk); risk.to_csv('run18_risk.csv', index=False)
    print(risk.round(3).to_string(index=False))
    yearly = Y.groupby(Y.index.year).apply(lambda g: (1 + g).prod(min_count=1) - 1)
    yearly.to_csv('run18_yearly.csv')
    pd.set_option('display.width', 260); pd.set_option('display.max_columns', 30); pd.set_option('display.max_rows', 100)
    cols = ['universe', 'portfolio', 'N', 'slip', 'cagr', 'tri_cagr', 'sharpe', 'max_dd', 'turnover_yr', 'cost_drag_yr',
            'ex_universe_yr', 'ex_universe_t', 'ex_tri_yr', 'ex_tri_t', 'ex_univ_2015_20', 'ex_univ_2021on', 'beats_random']
    print(M[cols].round(3).to_string(index=False))
    print(yearly.round(3).to_string())
    print(K[K.N == 30][['exec', 'window', 'portfolio', 'months', 'cagr', 'tri_cagr', 'sharpe', 'max_dd', 'ex_tri_yr', 'ex_tri_t', 'ex_universe_yr', 'ex_universe_t', 'beta', 'alpha_yr', 'alpha_t']].round(3).to_string(index=False))
    a = K[(K.window == 'all') & K.portfolio.isin(['V1', 'V2', 'V3'])]
    print(a.groupby('exec')[['cagr', 'ex_tri_yr', 'ex_tri_t', 'alpha_yr', 'alpha_t']].agg(['min', 'max']).round(3).T.to_string())


if __name__ == '__main__':
    main()
