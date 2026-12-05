"""New price-only factor families from the literature, on total-return prices.

PRE-REGISTERED (written before the first run; signs and cut-offs are not to be edited after
seeing results - a new definition is a new trial and must be added to the trial count):

 H1 imom_12_1   intraday momentum: sum of log(close/open), sessions t-251..t-21.  top20% = +1
 H2 omom_12_1   overnight momentum: sum of log(open/prev close), same window.      top20% = -1
 H3 imom_6_1    as H1, sessions t-125..t-21.                                       top20% = +1
 H4 omom_6_1    as H2, sessions t-125..t-21.                                       top20% = -1
     (H1-H4: Ho, Hsiao, Lo & Yang 2023, Pacific-Basin Finance Journal, Taiwan.)
 H5 fip         frog-in-the-pan (Da, Gurun & Warachka 2014): among 12-1 winners (top20%),
                information discreteness ID = sign(ret) x (%down days - %up days);
                lowest third of ID (continuous information) = +1, highest third = control.
 H6 mod_mom     moderate winners, 12-1 return percentile (70,90] = +1; extreme (90,100] = control
                (Taiwan evidence that extreme absolute-strength names spoil momentum).
 H7 calm_mom    12-1 winners outside the top20% of 60d volatility = +1; winners inside = control.
 H8 max20       lottery: highest single-day return in the last 20 sessions, top20% = -1.
 H9 vol60       low volatility: 60d daily-return std, bottom20% = +1.
 Reference (not a hypothesis): plain 12-1 momentum top20%.

Method: eligible universe and next-open entry as bt.py; excess vs same date x 60d-momentum x
20d-turnover matched cell (house standard; "u_" columns give excess vs the whole same-day
universe because momentum matching absorbs part of any momentum factor); 20-day cooldown;
Newey-West t on monthly means. Primary horizon 60 sessions. Multiplicity: Benjamini-Hochberg
over the 9 hypotheses at 60d, one-sided in the registered direction; the report bar t>=3.5
also applies. Survivorship bias remains. Read-only; nothing promoted."""
import math, numpy as np, pandas as pd, bt
from run6_stats import matched, nw_t, LAGS

HZ = ('r20', 'r60', 'r240')


def features(px):
    px = px.sort_values(['code', 'd']).reset_index(drop=True)
    g = px.groupby('code', sort=False)
    prev = g.c.shift()
    li = np.log(px.c / px.o)
    lo = np.log(px.o / prev)
    ret = px.c / prev - 1
    by = px.code

    def roll(x, w, fn, mp):
        return x.groupby(by, sort=False).transform(lambda s: getattr(s.rolling(w, min_periods=mp), fn)())

    def lagged(x, skip):
        return x.groupby(by, sort=False).shift(skip)

    F = px[['code', 'd']].copy()
    F['imom_12_1'] = lagged(roll(li, 231, 'sum', 180), 21)
    F['omom_12_1'] = lagged(roll(lo, 231, 'sum', 180), 21)
    F['imom_6_1'] = lagged(roll(li, 105, 'sum', 80), 21)
    F['omom_6_1'] = lagged(roll(lo, 105, 'sum', 80), 21)
    F['pret'] = g.c.shift(21) / g.c.shift(252) - 1
    up = (ret > 0).astype(float).where(ret.notna()); down = (ret < 0).astype(float).where(ret.notna())
    F['id'] = np.sign(F.pret) * (lagged(roll(down, 231, 'mean', 180), 21) - lagged(roll(up, 231, 'mean', 180), 21))
    F['max20'] = roll(ret, 20, 'max', 15)
    F['vol60'] = roll(ret, 60, 'std', 45)
    return F


def collect(E, mask):
    ev = E[mask]
    return bt.cooldown(ev).assign(m=lambda x: x.d.dt.to_period('M'))


def stats(ev, label):
    r = {'group': label, 'n': len(ev)}
    for c in HZ:
        for prefix, col in (('', 'ex_' + c), ('u_', 'exu_' + c)):
            if ev[col].notna().sum() < 30: continue
            mo = ev.groupby('m')[col].mean()
            r[prefix + c + '_ex'] = ev[col].mean(); r[prefix + c + '_t'] = nw_t(mo.values, LAGS[c])
        yr = ev.dropna(subset=['ex_' + c]).groupby(ev.d.dt.year)['ex_' + c].mean()
        r['yrs_' + c] = f'{(yr > 0).sum()}/{len(yr)}'
    r['r60_ex_pre2019'] = ev[ev.d < '2019-01-01'].ex_r60.mean()
    r['r60_ex_2019on'] = ev[ev.d >= '2019-01-01'].ex_r60.mean()
    return r


def spread_t(a, b, c):
    s = (a.groupby('m')['ex_' + c].mean() - b.groupby('m')['ex_' + c].mean()).dropna()
    return s.mean(), nw_t(s.values, LAGS[c])


def main():
    px = bt.load_adjusted_px()
    E = matched(px)
    for c in HZ:
        E['exu_' + c] = E[c] - E.groupby('d')[c].transform('mean')
    E = E.merge(features(px), on=['code', 'd'], how='left').replace([np.inf, -np.inf], np.nan)
    rk = lambda f: E.groupby('d')[f].rank(pct=True)
    n_ok = lambda f: E.groupby('d')[f].transform('count') >= 200
    R = {f: rk(f).where(n_ok(f)) for f in ('imom_12_1', 'omom_12_1', 'imom_6_1', 'omom_6_1', 'pret', 'max20', 'vol60')}
    win = R['pret'] > 0.8
    idr = E.id.where(win).groupby(E.d).rank(pct=True)
    # (hypothesis, registered sign, test mask, control mask)
    H = [
        ('H1 imom_12_1', +1, R['imom_12_1'] > 0.8, R['imom_12_1'] <= 0.2),
        ('H2 omom_12_1', -1, R['omom_12_1'] > 0.8, R['omom_12_1'] <= 0.2),
        ('H3 imom_6_1', +1, R['imom_6_1'] > 0.8, R['imom_6_1'] <= 0.2),
        ('H4 omom_6_1', -1, R['omom_6_1'] > 0.8, R['omom_6_1'] <= 0.2),
        ('H5 fip', +1, win & (idr <= 1 / 3), win & (idr > 2 / 3)),
        ('H6 mod_mom', +1, (R['pret'] > 0.7) & (R['pret'] <= 0.9), R['pret'] > 0.9),
        ('H7 calm_mom', +1, win & (R['vol60'] <= 0.8), win & (R['vol60'] > 0.8)),
        ('H8 max20', -1, R['max20'] > 0.8, R['max20'] <= 0.2),
        ('H9 low_vol60', +1, R['vol60'] <= 0.2, R['vol60'] > 0.8),
    ]
    rows, verdict = [], []
    for name, sign, test, ctrl in H:
        a, b = collect(E, test.fillna(False)), collect(E, ctrl.fillna(False))
        rows += [stats(a, name + ' test'), stats(b, name + ' control')]
        v = {'hypothesis': name, 'sign': sign}
        for c in HZ:
            v[c + '_spread'], v[c + '_spread_t'] = spread_t(a, b, c)
        t = rows[-2]['r60_t']
        v['r60_ex'] = rows[-2]['r60_ex']; v['r60_t'] = t
        v['p_one'] = 0.5 * math.erfc(sign * t / math.sqrt(2))
        verdict.append(v)
    rows.append(stats(collect(E, (R['pret'] > 0.8).fillna(False)), 'ref plain 12-1 momentum top20'))
    V = pd.DataFrame(verdict)
    order = V.p_one.sort_values()
    ok = order <= 0.10 * np.arange(1, len(V) + 1) / len(V)
    V['bh10_pass'] = V.p_one <= (order[ok].max() if ok.any() else -1)
    V['bar_t35'] = V.sign * V.r60_t >= 3.5
    S = pd.DataFrame(rows)
    S.to_csv('run17_groups.csv', index=False); V.to_csv('run17_verdict.csv', index=False)
    pd.set_option('display.width', 250); pd.set_option('display.max_columns', 40)
    print(S[['group', 'n', 'r20_ex', 'r20_t', 'r60_ex', 'r60_t', 'r240_ex', 'r240_t', 'yrs_r60', 'r60_ex_pre2019', 'r60_ex_2019on']].round(4).to_string(index=False))
    print(S[['group', 'u_r20_ex', 'u_r20_t', 'u_r60_ex', 'u_r60_t', 'u_r240_ex', 'u_r240_t']].round(4).to_string(index=False))
    print(V.round(4).to_string(index=False))


if __name__ == '__main__':
    main()
