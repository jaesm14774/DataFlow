"""Re-run the headline studies on total-return prices (bt.load_adjusted_px) next to the original
unadjusted prices. Definitions, signs and method are those of run6 / run9 / run13 / run14 and are
not changed: next-open entry, same date x 60d-momentum x 20d-turnover matched baseline, 20-day
cooldown, Newey-West t on the monthly mean excess. Only the price basis differs. It changes the
returns and also the samples (mom60, near-high and the next-open gap filter are computed on the
same basis), so the delta is the total effect of the "價格未還原" caveat. Needs dump.py (inst, holder, revenue, val, px), run15a, and
fetch_qfiis.py. Read-only, nothing promoted."""
import numpy as np, pandas as pd, bt
from run6_stats import nw_t, matched, event_stats

S = bt.S


def inst_features(px):
    P = px[['code', 'd', 'v']].merge(pd.read_parquet(f'{S}/inst.parquet').assign(d=lambda x: pd.to_datetime(x.d))
                                     .drop_duplicates(['code', 'd']), on=['code', 'd'], how='left')
    P = P.sort_values(['code', 'd']).reset_index(drop=True)
    vol = (P.v * 1000).where(P.v > 0)
    for k, w in (('t', 5), ('f', 20)):
        x = P[k].fillna(0) / vol
        P[f'{k}_r{w}'] = x.groupby(P.code).transform(lambda s: s.rolling(w, min_periods=max(2, w // 2)).sum())
        P.loc[P[k].isna(), f'{k}_r{w}'] = np.nan
    return P[['code', 'd', 't_r5', 'f_r20']]


def revenue_features(days):
    rv = pd.read_parquet(f'{S}/revenue.parquet')
    rv['m'] = pd.to_datetime(rv.m); rv['yoy'] = pd.to_numeric(rv.yoy, errors='coerce')
    rv = rv.drop_duplicates(['code', 'm']).sort_values(['code', 'm'])
    prev_ok = rv.groupby('code').m.shift(1) == (rv.m - pd.offsets.MonthBegin(1))
    rv['acc'] = rv.yoy - rv.groupby('code').yoy.shift(1).where(prev_ok)
    avail = rv.m + pd.offsets.MonthBegin(1) + pd.Timedelta(days=10)  # the 11th of month M+1
    i = np.searchsorted(days, avail.values, side='left'); ok = i < len(days)
    rv = rv[ok].copy(); rv['d'] = days[i[ok]]
    return rv[['code', 'd', 'yoy', 'acc']]


def qfiis_features(days):
    Q = pd.read_parquet(f'{S}/qfiis.parquet')
    Q['d'] = pd.to_datetime(Q.d); Q['code'] = Q.code.astype(str).str.strip()
    Q = Q[Q.code.str.match(r'^[1-9]\d{3}$')].drop_duplicates(['d', 'code']).sort_values(['code', 'd'])
    num = lambda s: pd.to_numeric(s.astype(str).str.replace(',', ''), errors='coerce')
    Q['issued'] = num(Q.issued); Q['pct'] = num(Q.held_pct)
    g = Q.groupby('code')
    Q['d13'] = Q.pct - g.pct.shift(13)
    Q.loc[(Q.issued / g.issued.shift(13) - 1).abs() > 0.02, 'd13'] = np.nan
    i = np.searchsorted(days, Q.d.values, side='right'); ok = i < len(days)  # one-session publication lag
    Q = Q[ok].copy(); Q['d'] = days[i[ok]]
    return Q[['code', 'd', 'd13']]


def value_features():
    V = pd.read_parquet(f'{S}/val.parquet'); V['d'] = pd.to_datetime(V.d); V['code'] = V.code.astype(str)
    for c in ('pe', 'pb', 'dy'): V[c] = pd.to_numeric(V[c], errors='coerce')
    V = V.drop_duplicates(['d', 'code'])
    V['earnings_yield'] = np.where(V.pe > 0, 100 / V.pe, np.nan)
    V['book_to_market'] = np.where(V.pb > 0, 1 / V.pb, np.nan)
    V['dividend_yield'] = np.where(V.dy > 0, V.dy, np.nan)
    return V[['code', 'd', 'earnings_yield', 'book_to_market', 'dividend_yield']]


def study(px):
    E = matched(px)
    days = np.sort(px.d.unique())
    rows = []
    E = E.merge(inst_features(px), on=['code', 'd'], how='left')
    rk = lambda f: E.groupby('d')[f].rank(pct=True)
    B, F = rk('t_r5') > 0.8, rk('f_r20') > 0.8
    for name, m in (('投信5日 top20', B), ('投信&外資20日', B & F), ('外資20日 top20', F),
                    ('ctrl 近250日新高>0.95', E.hi250 > 0.95), ('ctrl 動能60日 top20', rk('mom60') > 0.8)):
        rows.append(event_stats(E[m], name))
    # run9 ranks inside the eligible universe; run13/run14 rank across every company with the
    # feature and only then keep eligible stocks. Each study keeps its own original definition.
    M = E.merge(value_features(), on=['code', 'd'], how='inner')
    for f in ('earnings_yield', 'book_to_market', 'dividend_yield'):
        rows += two_sides(M[M[f].notna()], f)
    for frame, cols in ((revenue_features(days), ('yoy', 'acc')), (qfiis_features(days), ('d13',))):
        for f in cols:
            rows += two_sides(frame[frame[f].notna()], f, E)
    return pd.DataFrame(rows)


def two_sides(Z, f, E=None):
    n = Z.groupby('d')[f].transform('size'); r = Z.groupby('d')[f].rank(pct=True)
    out = []
    for side, mask in (('TOP20', r > 0.8), ('BOTTOM20', r <= 0.2)):
        ev = Z[mask & (n >= 200)]
        if E is not None:
            ev = E.merge(ev[['code', 'd']], on=['code', 'd'], how='inner')
        out.append(event_stats(ev, f'{f} {side}'))
    return out


if __name__ == '__main__':
    out = []
    for basis, loader in (('raw', bt.load_px), ('total_return', bt.load_adjusted_px)):
        out.append(study(loader()).assign(basis=basis))
    R = pd.concat(out, ignore_index=True)
    R.to_csv('run16_adjusted.csv', index=False, encoding='utf-8-sig')
    pd.set_option('display.width', 250); pd.set_option('display.max_columns', 30); pd.set_option('display.max_rows', 100)
    cols = ['basis', 'n', 'r20_ex', 'r20_t', 'r60_ex', 'r60_t', 'r240_ex', 'r240_t', 'yrs_r60', 'yrs_r240']
    print(R.set_index(['signal', 'basis']).sort_index(level=0, sort_remaining=False)[cols[1:]].round(4).to_string())
