"""The event-study method shared by run6 / run9 / run13 / run14, as importable functions (run16+):
next-open entry, baseline = same date x 60d-momentum quintile x 20d-turnover tercile, one event per
stock per 20 days, Newey-West t on the monthly mean excess."""
import numpy as np, pandas as pd, bt

LAGS = {'r20': 3, 'r60': 3, 'r120': 6, 'r240': 11}


def nw_t(x, L):
    x = np.asarray(pd.Series(x).dropna(), float); n = len(x)
    if n < 8: return np.nan
    u = x - x.mean(); v = (u * u).sum() / n
    for l in range(1, min(L, n - 1) + 1): v += 2 * (1 - l / (L + 1)) * (u[l:] * u[:-l]).sum() / n
    return x.mean() / np.sqrt(v / n) if v > 0 else np.nan


def matched(px):
    """Eligible (code, d) rows with forward outcomes and their matched-cell excess ex_*."""
    res = bt.add_excess(bt.add_liquidity(px, bt.build_outcomes(px)))
    E = res[res.elig].copy()
    E['mq'] = E.groupby('d').mom60.transform(lambda s: pd.qcut(s.rank(method='first'), 5, labels=False, duplicates='drop'))
    E['lq'] = E.groupby('d').adv20.transform(lambda s: pd.qcut(s.rank(method='first'), 3, labels=False, duplicates='drop'))
    for c in bt.OUTCOMES + ['r20', 'r60', 'r120', 'r240']:
        E['ex_' + c] = E[c] - E.groupby(['d', 'mq', 'lq'])[c].transform('mean')
    return E


def event_stats(ev, label, horizons=('r20', 'r60', 'r120', 'r240')):
    ev = bt.cooldown(ev) if len(ev) else ev
    r = {'signal': label, 'n': len(ev)}
    ev = ev.assign(m=ev.d.dt.to_period('M'))
    for c in horizons:
        if ev['ex_' + c].notna().sum() < 30: continue
        r[c + '_ex'] = ev['ex_' + c].mean(); r[c + '_t'] = nw_t(ev.groupby('m')['ex_' + c].mean().values, LAGS[c])
        yr = ev.dropna(subset=['ex_' + c]).groupby(ev.d.dt.year)['ex_' + c].mean()
        r['yrs_' + c] = f"{(yr > 0).sum()}/{len(yr)}"
    return r
