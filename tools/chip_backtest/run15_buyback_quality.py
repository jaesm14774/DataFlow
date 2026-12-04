"""Buyback "good executor" study (庫藏股_歷史).

Rule under test (fixed before looking at returns): at announcement time the company has >=4 earlier
buyback programmes whose period already ended (+7 days for the result filing), and the mean execution
ratio after dropping one max and one min is > 80%. Buy at the next trading day's open, hold 1/3/5
calendar years (or to the last price date if the window has not finished).

Returns are total returns rebuilt from data/corp_actions.parquet (run15a); raw-price results are
reported alongside. Benchmarks use the same entry/exit dates: all stocks, and a 60d-momentum x
20d-turnover matched cell. Prices contain essentially no delisted stocks. Read-only SELECT."""
import numpy as np, pandas as pd, bt, db
from sqlalchemy import text

RATE = '本次已買回股數佔預定買回股數比例(%)(空白為尚在執行中)'
YEARS = (1, 3, 5)
START = pd.Timestamp('2011-01-01')  # 2010 price coverage is only ~145 stocks
RNG = np.random.default_rng(7)


def roc(x):
    try:
        y, m, d = str(x).strip().split('/'); return pd.Timestamp(int(y) + 1911, int(m), int(d))
    except Exception:
        return pd.NaT


def trimmed(v):
    s = np.sort(v); return s[1:-1].mean() if len(s) >= 3 else np.nan


def load_history(e):
    cols = ['證券代號', '公司名稱', '董事會決議日期', '買回目的', '預定買回期間起', '預定買回期間迄', RATE]
    a = pd.read_sql(text('select * from 庫藏股_歷史'), e)[cols].assign(src=0)
    b = pd.read_sql(text('select * from delete_庫藏股'), e)[cols].assign(src=1)  # mostly delisted firms
    h = pd.concat([a, b], ignore_index=True)
    h.columns = ['code', 'name', 'bd', 'purpose', 'start', 'end', 'rate', 'src']
    h['code'] = h.code.astype(str).str.strip(); h['bd'] = h.bd.map(roc)
    h['start'] = pd.to_datetime(h.start, errors='coerce'); h['end'] = pd.to_datetime(h.end, errors='coerce')
    h['rate'] = pd.to_numeric(h.rate, errors='coerce')
    # a delete-table row is only added when the live table has no record for that code+start
    live = set(zip(h[h.src == 0].code, h[h.src == 0].start))
    h = h[(h.src == 0) | ~pd.Series(list(zip(h.code, h.start)), index=h.index).isin(live)]
    h = h.dropna(subset=['bd', 'end']).sort_values(['code', 'bd', 'src']).drop_duplicates(['code', 'bd'])
    return h[h.code.str.match(r'^[1-9]\d{3}$')].reset_index(drop=True)


def qualify(h, code, asof):
    p = h[(h.code == code) & (h.end + pd.Timedelta(days=7) < asof)].rate.dropna().clip(0, 100).values
    return len(p), (trimmed(p) if len(p) >= 3 else np.nan)


def build_market():
    px = bt.load_px()
    ca = pd.read_parquet(f'{bt.S}/corp_actions.parquet')
    ca = ca.drop_duplicates(['code', 'd', 'factor'])
    days_by = {c: g.d.values for c, g in px.groupby('code')}
    fmap = {}
    for code, d, f in zip(ca.code, ca.d.values, ca.factor):
        ds = days_by.get(code)
        if ds is None: continue
        i = np.searchsorted(ds, d)
        if 0 < i < len(ds): fmap[(code, ds[i])] = fmap.get((code, ds[i]), 1.0) * f
    px['f'] = [fmap.get(k, 1.0) for k in zip(px.code, px.d.values)]
    g = px.groupby('code', sort=False)
    px['ratio'] = px.c / (g.c.shift() * px.f)
    px['seq'] = g.cumcount()
    # split-like gap with no reference record: treat the overnight move as a corporate action
    odd = ((px.ratio < 0.6) | (px.ratio > 1.7)) & (px.seq > 10)
    print('corporate-action days applied', len(fmap), '| unexplained split-like gaps neutralised', int(odd.sum()))
    px.loc[odd, 'ratio'] = (px.c / px.o)[odd]
    px['ratio'] = px.ratio.fillna(1.0)
    px['idx'] = px.groupby('code', sort=False).ratio.cumprod()
    px['io'] = px.idx * px.o / px.c
    px['gap'] = px.o / (px.groupby('code', sort=False).c.shift() * px.f) - 1
    px['adv20'] = (px.c * px.v * 1000).groupby(px.code).transform(lambda s: s.rolling(20, min_periods=15).mean())
    px['mom60'] = px.groupby('code').idx.pct_change(60)
    px['mq'] = px.groupby('d').mom60.transform(lambda s: np.ceil(s.rank(pct=True) * 5))
    px['lq'] = px.groupby('d').adv20.transform(lambda s: np.ceil(s.rank(pct=True) * 3))
    return px


def nw_t(x, L):
    x = np.asarray(pd.Series(x).dropna(), float); n = len(x)
    if n < 8: return np.nan
    u = x - x.mean(); v = (u * u).sum() / n
    for l in range(1, min(L, n - 1) + 1): v += 2 * (1 - l / (L + 1)) * (u[l:] * u[:-l]).sum() / n
    return x.mean() / np.sqrt(v / n) if v > 0 else np.nan


def boot_ci(s, col, B=4000):
    """95% CI of the mean, resampling whole entry years."""
    g = s.dropna(subset=[col]).groupby(s.entry_d.dt.year)[col].agg(['sum', 'count']).values
    if len(g) < 4: return (np.nan, np.nan)
    pick = g[RNG.integers(0, len(g), (B, len(g)))].sum(axis=1)
    return tuple(np.percentile(pick[:, 0] / pick[:, 1], [2.5, 97.5]))


def boot_diff(a, b, col, B=4000):
    yrs = np.union1d(a.entry_d.dt.year.unique(), b.entry_d.dt.year.unique())
    def tab(s):
        t = s.dropna(subset=[col]).groupby(s.entry_d.dt.year)[col].agg(['sum', 'count'])
        return t.reindex(yrs).fillna(0).values
    ta, tb = tab(a), tab(b)
    i = RNG.integers(0, len(yrs), (B, len(yrs)))
    pa, pb = ta[i].sum(axis=1), tb[i].sum(axis=1)
    ok = (pa[:, 1] > 0) & (pb[:, 1] > 0)
    d = pa[ok, 0] / pa[ok, 1] - pb[ok, 0] / pb[ok, 1]
    return a[col].mean() - b[col].mean(), *np.percentile(d, [2.5, 97.5])


def build_events(h, px, skip_limit_up=True):
    days = np.sort(px.d.unique()); last = pd.Timestamp(days[-1])
    I = px.pivot(index='d', columns='code', values='idx').reindex(days).ffill()
    IO = px.pivot(index='d', columns='code', values='io').reindex(days)
    C = px.pivot(index='d', columns='code', values='c').reindex(days).ffill()
    O = px.pivot(index='d', columns='code', values='o').reindex(days)
    MQ = px.pivot(index='d', columns='code', values='mq').reindex(days)
    LQ = px.pivot(index='d', columns='code', values='lq').reindex(days)
    by = {c: g.reset_index(drop=True) for c, g in px.groupby('code')}
    ev = h[(h.bd >= START) & (h.bd < last)]
    drop = {'no_price': 0, 'limit_up_open': 0}; rows = []
    for r in ev.itertuples():
        g = by.get(r.code)
        i = np.searchsorted(g.d.values, np.datetime64(r.bd), side='right') if g is not None else 0
        if g is None or i == 0 or i >= len(g) or (g.d.iat[i] - r.bd).days > 15 or not g.o.iat[i] > 0:
            drop['no_price'] += 1; continue
        ed = g.d.iat[i]
        if skip_limit_up and g.gap.iat[i] >= (0.095 if ed >= pd.Timestamp('2015-06-01') else 0.065):
            drop['limit_up_open'] += 1; continue
        n, tm = qualify(h, r.code, r.bd)
        row = {'code': r.code, 'name': r.name, 'bd': r.bd, 'entry_d': ed, 'purpose': str(r.purpose).strip(),
               'n_prior': n, 'tm': tm, 'adv20': g.adv20.iat[i - 1]}
        ei = np.searchsorted(days, np.datetime64(ed))
        sd = g.d.iat[i - 1]
        m, l = MQ.at[sd, r.code], LQ.at[sd, r.code]
        cell = ((MQ.loc[sd] == m) & (LQ.loc[sd] == l)).values if m == m and l == l else None
        base_io = IO.values[ei]; has = base_io > 0
        for k in YEARS:
            target = ed + pd.DateOffset(years=k); cut = target > last
            xi = len(days) - 1 if cut else np.searchsorted(days, np.datetime64(target))
            allr = I.values[xi] / base_io - 1
            me = allr[I.columns.get_loc(r.code)]
            u = allr[has]
            row.update({f'cut{k}': cut, f'r{k}': me, f'w{k}': float(me > 0),
                        f'raw{k}': C.values[xi][C.columns.get_loc(r.code)] / O.at[ed, r.code] - 1,
                        f'u_win{k}': (u > 0).mean(), f'u_mean{k}': u.mean(), f'u_med{k}': np.median(u),
                        f'exu{k}': me - u.mean()})
            row[f'rawup{k}'] = float(row[f'raw{k}'] > 0)
            if cell is not None and (cell & has).sum() >= 10:
                mr = allr[cell & has]
                row.update({f'exm{k}': me - mr.mean(), f'exmed{k}': me - np.median(mr),
                            f'exw{k}': float(me > 0) - (mr > 0).mean(), f'm_win{k}': (mr > 0).mean()})
        rows.append(row)
    E = pd.DataFrame(rows)
    E['grp'] = np.select([(E.n_prior >= 4) & (E.tm > 80), E.n_prior >= 4], ['pass', 'fail80'], 'few')
    print(f'events since {START.date()}: {len(ev)} | usable {len(E)} | dropped {drop} | last price {last.date()}')
    return E, last


def summarise(s, k, label, matured):
    if matured: s = s[~s[f'cut{k}']]
    if not len(s): return {'group': label, 'years': k, 'n': 0}
    mo = s.groupby(s.entry_d.dt.to_period('M'))[f'exm{k}'].mean()
    lo, hi = boot_ci(s, f'exm{k}'); wlo, whi = boot_ci(s, f'exw{k}')
    return {'group': label, 'years': k, 'n': len(s), 'cos': s.code.nunique(), 'unfinished': int(s[f'cut{k}'].sum()),
            'up_raw': s[f'rawup{k}'].mean(), 'up': s[f'w{k}'].mean(), 'mkt_up': s[f'u_win{k}'].mean(),
            'match_up': s[f'm_win{k}'].mean(), 'mean': s[f'r{k}'].mean(), 'med': s[f'r{k}'].median(),
            'raw_mean': s[f'raw{k}'].mean(), 'raw_med': s[f'raw{k}'].median(),
            'mkt_mean': s[f'u_mean{k}'].mean(), 'mkt_med': s[f'u_med{k}'].mean(),
            'ex_mkt': s[f'exu{k}'].mean(), 'ex_match': s[f'exm{k}'].mean(), 'ex_match_lo': lo, 'ex_match_hi': hi,
            'ex_match_t': nw_t(mo.values, 12 * k), 'ex_vs_med': s[f'exmed{k}'].median(),
            'exwin_match': s[f'exw{k}'].mean(), 'exwin_lo': wlo, 'exwin_hi': whi}


def main():
    e = db.eng()
    h = load_history(e)
    print('history rows', len(h), 'companies', h.code.nunique(), '| rates >100 capped:', int((h.rate > 100).sum()))
    px = build_market()
    E, last = build_events(h, px)
    A, _ = build_events(h, px, skip_limit_up=False)
    print('\n===== sensitivity: limit-up opens included (incl. unfinished)')
    for g in ('pass', 'fail80'):
        s = A[A.grp == g]
        print(g, len(s), {f'up{k}': round(s[f'w{k}'].mean(), 3) for k in YEARS}, {f'ex_match{k}': round(s[f'exm{k}'].mean(), 3) for k in YEARS})
    used = set(zip(A.code, A.bd))
    gone = [r for r in h[(h.bd >= START) & (h.bd < last)].itertuples() if (r.code, r.bd) not in used]
    q = [qualify(h, r.code, r.bd) for r in gone]
    print('events without price', len(gone), '| of which pass the rule', sum(n >= 4 and t > 80 for n, t in q))
    E.to_csv(f'{bt.S}/run15_events.csv', index=False, encoding='utf-8-sig')
    groups = [('pass (>=4 prior, trimmed >80%)', E[E.grp == 'pass']), ('>=4 prior, trimmed <=80%', E[E.grp == 'fail80']),
              ('<4 prior', E[E.grp == 'few']), ('all announcements', E)]
    pd.set_option('display.width', 300); pd.set_option('display.max_columns', 40); pd.set_option('display.max_rows', 200)
    out = []
    for matured in (False, True):
        R = pd.DataFrame([summarise(s, k, lab, matured) for k in YEARS for lab, s in groups])
        R.insert(0, 'mode', 'matured only' if matured else 'incl. unfinished (to last price)')
        out.append(R)
        print('\n=====', R['mode'].iat[0]); print(R.drop(columns='mode').round(3).T.to_string())
    pd.concat(out).to_csv(f'{bt.S}/run15_summary.csv', index=False, encoding='utf-8-sig')

    print('\n===== pass minus fail80 (year-block bootstrap 95% CI)')
    P, F = E[E.grp == 'pass'], E[E.grp == 'fail80']
    for matured in (False, True):
        for k in YEARS:
            a = P[~P[f'cut{k}']] if matured else P; b = F[~F[f'cut{k}']] if matured else F
            for c in (f'w{k}', f'exw{k}', f'exm{k}'):
                d, lo, hi = boot_diff(a, b, c)
                print(f"{'matured' if matured else 'all':8s} {k}y {c:5s} diff {d:+.3f} [{lo:+.3f}, {hi:+.3f}]")

    print('\n===== sensitivity (matured only): matched excess mean / excess win rate')
    sens = []
    def add(label, s):
        for k in YEARS:
            x = s[~s[f'cut{k}']]
            sens.append({'variant': label, 'y': k, 'n': len(x), 'up': x[f'w{k}'].mean(), 'med': x[f'r{k}'].median(),
                         'ex_match': x[f'exm{k}'].mean(), 'ex_vs_med': x[f'exmed{k}'].median(), 'exwin': x[f'exw{k}'].mean()})
    for cnt in (4, 6, 8):
        for th in (70, 80, 90):
            add(f'n>={cnt} tm>{th}', E[(E.n_prior >= cnt) & (E.tm > th)])
    add('pass, adv20>=1e7', P[P.adv20 >= 1e7]); add('pass, adv20<1e7', P[P.adv20 < 1e7])
    add('pass, purpose 1 (employees)', P[P.purpose == '1']); add('pass, purpose 3 (protect value)', P[P.purpose == '3'])
    add('pass, entry <2019', P[P.entry_d < '2019-01-01']); add('pass, entry >=2019', P[P.entry_d >= '2019-01-01'])
    keep = []; seen = {}
    for r in P.sort_values('entry_d').itertuples():
        if r.code not in seen or (r.entry_d - seen[r.code]).days >= 365: keep.append(r.Index); seen[r.code] = r.entry_d
    add('pass, max 1 per company per year', P.loc[keep])
    print(pd.DataFrame(sens).round(3).to_string(index=False))

    print('\n===== pass group by entry year (incl. unfinished)')
    Y = P.groupby(P.entry_d.dt.year).agg(n=('code', 'size'), cos=('code', 'nunique'),
        up1=('w1', 'mean'), mkt_up1=('u_win1', 'mean'), ex1=('exm1', 'mean'),
        up3=('w3', 'mean'), mkt_up3=('u_win3', 'mean'), ex3=('exm3', 'mean'),
        up5=('w5', 'mean'), mkt_up5=('u_win5', 'mean'), ex5=('exm5', 'mean'))
    print(Y.round(3).to_string())

    n = pd.read_sql(text('select * from 庫藏股通知'), e)
    n['start'] = pd.to_datetime(n['預定買回期間起'], errors='coerce'); n['code'] = n['證券代號'].astype(str).str.strip()
    n = n[n.start >= last - pd.Timedelta(days=90)].drop_duplicates(['code', 'start'])
    print(f'\n===== announcements notified in the last 90 days that pass the rule ({len(n)} checked)')
    for r in n.sort_values('start').itertuples():
        cnt, tm = qualify(h, r.code, r.start - pd.Timedelta(days=7))  # no board date here; stay conservative
        if cnt >= 4 and tm > 80: print(r.code, r.公司名稱, r.start.date(), 'n=', cnt, 'trimmed=', round(tm, 1))


if __name__ == '__main__':
    main()
