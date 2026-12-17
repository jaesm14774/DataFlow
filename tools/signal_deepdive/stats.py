"""Date-clustered statistics for one cell of events (same convention as production rule_lifecycle):
evidence unit = signal date (mean excess of that date's hits), Newey-West t with lag = horizon,
0.6% round-trip cost subtracted from the mean excess."""
import math, numpy as np, pandas as pd

COST = 0.6
SPLIT = pd.Timestamp('2023-01-01')


def nw_t(x, lag):
    x = np.asarray(x, float); n = len(x)
    if n < 10: return np.nan
    e = x - x.mean(); var = e @ e / n
    for k in range(1, min(lag, n - 1) + 1):
        var += 2 * (1 - k / (lag + 1)) * (e[k:] @ e[:-k]) / n
    return float(x.mean() / math.sqrt(var / n)) if var > 0 else np.nan


def cell(ev, h, col='xm', min_dates=20):
    """ev: events with d, r{h}, {col}{h}. Returns dict of stats or None if too thin."""
    c = f'{col}{h}'
    e = ev[['d', f'r{h}', c]].dropna()
    if e.d.nunique() < min_dates:
        return None
    daily = e.groupby('d')[c].mean().sort_index()
    yr = daily.groupby(daily.index.year).mean()
    yr = yr[daily.groupby(daily.index.year).size() >= 5]
    is_, oos = daily[daily.index < SPLIT], daily[daily.index >= SPLIT]
    return {
        'n': len(e), 'dates': len(daily),
        'ex': daily.mean(), 'ex_net': daily.mean() - COST, 't': nw_t(daily.values, h),
        'win': (e[c] > 0).mean(), 'raw': e[f'r{h}'].mean(),
        'yrs_pos': f'{int((yr > 0).sum())}/{len(yr)}',
        'is_ex': is_.mean() if len(is_) >= 10 else np.nan,
        'oos_ex': oos.mean() if len(oos) >= 10 else np.nan,
        'is_t': nw_t(is_.values, h), 'oos_t': nw_t(oos.values, h),
    }


def table(ev, by, h, col='xm', min_dates=20):
    out = []
    for key, g in ev.groupby(by, observed=True):
        s = cell(g, h, col, min_dates)
        if s is None: continue
        s.update(dict(zip(by if isinstance(by, list) else [by], key if isinstance(key, tuple) else [key])))
        out.append(s)
    return pd.DataFrame(out)


def p_two(t):
    return math.erfc(abs(t) / math.sqrt(2)) if pd.notna(t) else 1.0


def bh(p, alpha=0.10):
    p = pd.Series(p).fillna(1.0); m = len(p)
    order = p.sort_values().index
    thr = pd.Series(alpha * (np.arange(m) + 1) / m, index=order)
    ok = p.loc[order] <= thr
    out = pd.Series(False, index=p.index)
    if ok.any():
        k = np.where(ok.values)[0].max()
        out.loc[order[:k + 1]] = True
    return out
