"""Event pushes: 庫藏股 (buyback still executing) and 法說會 (earnings-call calendar).

Timing as the pushes really happen:
  * 庫藏股: MOPS lists the buyback on its board-resolution date; the 06:00 push lands the next morning.
    Event session t = first session on/after the resolution date; entry = close of t+1.
  * 法說會: the weekly Saturday job pushes calls that are new since last week, i.e. calls already held
    (median create_time in 法說會_歷史 = call date + 3 days). Event session t = last session before the
    first Saturday after the call; entry = close of the next session (Monday). A PRE variant (enter 5
    sessions before the call) is shown for reference only: the push never gives that lead time.
Outcome: total-return close-to-close, 5/10/20/60 sessions, minus same-date eligible mean (xm) and
leave-one-out same-industry mean (xi). Eligible: 20d median turnover >= NT$10m. One event per company
per 20 sessions. Writes data/event_panel.parquet."""
import re, numpy as np, pandas as pd
import bt, industry
from strata import tercile

S = bt.S
HZ = (5, 10, 20, 60)


def roc(s):
    g = re.findall(r'\d+', str(s))
    return pd.Timestamp(int(g[0]) + 1911, int(g[1]), int(g[2])) if len(g) == 3 else pd.NaT


def panel():
    px = bt.load_adjusted_px(); px = px[px.d >= '2010-06-01']
    ac = px.pivot(index='d', columns='code', values='c')
    rc = px.pivot(index='d', columns='code', values='c_raw').reindex_like(ac)
    v = px.pivot(index='d', columns='code', values='v').reindex_like(ac)
    hi = px.pivot(index='d', columns='code', values='h_raw').reindex_like(ac)
    f = px.pivot(index='d', columns='code', values='f').reindex_like(ac).fillna(1.0)
    ref = rc.ffill().shift(1) * f
    lim = pd.Series(np.where(ac.index < pd.Timestamp('2015-06-01'), 0.065, 0.095), index=ac.index)
    locked = ((rc >= hi) & (rc / ref - 1).ge(lim, axis=0)).fillna(False)
    blocked = locked.shift(-1, fill_value=False).astype(bool)
    t20 = (rc * v * 1000).rolling(20, min_periods=15).median()
    elig = (t20 >= 1e7) & ~blocked
    meta = pd.read_parquet(f'{S}/meta.parquet').drop_duplicates('code').set_index('code')
    grp = pd.Series({c: industry.group(meta.ind.get(c) if c in meta.index else None) for c in ac.columns})
    out = {'ac': ac, 'size_pct': t20.where(elig).rank(axis=1, pct=True), 'ret20': (ac / ac.shift(20) - 1) * 100,
           'liq50': t20 >= 5e7, 'rc': rc}
    for h in HZ:
        r = ((ac.shift(-1 - h) / ac.shift(-1) - 1).clip(-0.5, 0.5) * 100).where(~blocked)
        rb = r.where(elig)
        out[f'r{h}'] = r
        out[f'xm{h}'] = r.sub(rb.mean(axis=1), axis=0)
        gs = rb.T.groupby(grp.values).sum(min_count=1).T.reindex(columns=grp.values).set_axis(ac.columns, axis=1)
        gn = rb.notna().T.groupby(grp.values).sum().T.reindex(columns=grp.values).set_axis(ac.columns, axis=1)
        peers = gn - rb.notna().astype(int)
        out[f'xi{h}'] = r - (gs - rb.fillna(0)) / peers.where(peers >= 5)
    dr = (ac / ac.shift(1) - 1).where(elig.shift(1, fill_value=False)).clip(-0.11, 0.11).mean(axis=1).fillna(0)
    ew = (1 + dr).cumprod()
    regime = pd.DataFrame({'mkt_above_ma120': ew > ew.rolling(120).mean(), 'mkt_vol20': dr.rolling(20).std() * np.sqrt(250) * 100}, index=ac.index)
    return out, elig, grp, meta, regime


def attach_events(ev, P, elig, grp, meta, regime, on_or_before=False):
    sessions = P['ac'].index
    ev = ev[ev.code.isin(P['ac'].columns)].copy()
    # buyback: first session on/after d0; call POST: last session on/before d0 (the Friday before the push)
    pos = sessions.searchsorted(ev.d0.values, side='right') - 1 if on_or_before else sessions.searchsorted(ev.d0.values)
    ok = (pos >= 0) & (pos < len(sessions))
    ev = ev[ok].copy(); ev['d'] = sessions[pos[ok]]
    e_idx = pd.MultiIndex.from_arrays([ev.d, ev.code])
    ev = ev[elig.stack(future_stack=True).reindex(e_idx).fillna(False).astype(bool).values]  # eligibility before cooldown
    ev = ev.sort_values(['code', 'd'])
    keep, last = [], {}
    si = {d: i for i, d in enumerate(sessions)}
    for c, d in zip(ev.code, ev.d):
        i = si[d]
        if c in last and i - last[c] < 20: keep.append(False)
        else: keep.append(True); last[c] = i
    ev = ev[keep]
    idx = pd.MultiIndex.from_arrays([ev.d, ev.code])
    pick = lambda w: w.stack(future_stack=True).reindex(idx).values
    ev['elig'] = pick(elig).astype(bool)
    for k in ['size_pct', 'ret20', 'liq50', 'rc'] + [f'{p}{h}' for h in HZ for p in ('r', 'xm', 'xi')]:
        ev[k] = pick(P[k])
    ev = ev[ev.elig].copy()
    ev['ind'] = ev.code.map(grp)
    ev['mkt'] = ev.code.map(meta.mkt)
    ev = ev.merge(regime, left_on='d', right_index=True, how='left')
    ev['quarter'] = 'Q' + ev.d.dt.quarter.astype(str)
    ev['trend'] = np.where(ev.mkt_above_ma120, '多頭(>MA120)', '空頭(<MA120)')
    ev['mkt_vol'] = tercile(ev.mkt_vol20).astype(str)
    ev['size'] = pd.cut(ev.size_pct, [0, 1 / 3, 2 / 3, 1.0001], labels=['小', '中', '大']).astype(str)
    ev['prerun'] = tercile(ev.ret20.rank(method='first')).astype(str)
    ev['era'] = pd.cut(ev.d.dt.year, [2009, 2014, 2018, 2022, 2026], labels=['2010-14', '2015-18', '2019-22', '2023-26']).astype(str)
    return ev


def buyback_events():
    b = pd.read_parquet(f'{S}/buyback.parquet')
    b['d0'] = b['董事會決議日期'].map(roc)
    b['code'] = b['證券代號'].astype(str).str.strip()
    b = b.dropna(subset=['d0']).sort_values('d0')
    b['purpose'] = b['買回目的'].astype(str).str.strip().map({'1': '轉讓員工', '2': '認股權', '3': '維護信用'}).fillna('其他')
    b['ratio'] = pd.to_numeric(b['本次已買回股數佔預定買回股數比例(%)(空白為尚在執行中)'], errors='coerce').clip(upper=100)
    b['end'] = pd.to_datetime(b['預定買回期間迄'], errors='coerce')
    b['lo'] = pd.to_numeric(b['買回價格區間最低'], errors='coerce'); b['hi_'] = pd.to_numeric(b['買回價格區間最高'], errors='coerce')
    b['shares'] = pd.to_numeric(b['預定買回股數'], errors='coerce')
    # point-in-time history shown in the push: mean execution ratio of the company's buybacks whose
    # window ended (+7 days) before this resolution date
    hist = []
    for _, r in b.iterrows():
        prev = b[(b.code == r.code) & (b.end + pd.Timedelta(days=7) < r.d0)]
        hist.append((len(prev), prev.ratio.mean() if len(prev) else np.nan))
    b['n_prev'] = [h[0] for h in hist]; b['prev_ratio'] = [h[1] for h in hist]
    b['history'] = np.select([b.n_prev == 0, b.prev_ratio >= 80, b.prev_ratio < 50], ['首次', '過去執行率≥80%', '過去執行率<50%'], '過去執行率50-80%')
    return b[['code', 'd0', 'purpose', 'history', 'prev_ratio', 'n_prev', 'lo', 'hi_', 'shares']]


def call_events():
    h = pd.read_parquet(f'{S}/call_hist.parquet')
    h['code'] = h.code.astype(str).str.strip(); h['call'] = pd.to_datetime(h.d)
    h = h.dropna(subset=['call']).drop_duplicates(['code', 'call'])
    first = h.call + pd.Timedelta(days=3)  # rows land ~3 days after the call (median, live era)
    sat = first + pd.to_timedelta((5 - first.dt.weekday) % 7, unit='D')  # first Saturday on/after call+3d
    post = h.assign(d0=sat - pd.Timedelta(days=1), kind='POST(推播後)')  # last session before Saturday -> entry Monday close
    pre = h.assign(d0=h.call - pd.Timedelta(days=8), kind='PRE(會前5日,推播做不到)')
    return pd.concat([post, pre])[['code', 'd0', 'call', 'kind']]


if __name__ == '__main__':
    P, elig, grp, meta, regime = panel()
    bb = attach_events(buyback_events(), P, elig, grp, meta, regime)
    bb['px_vs_range'] = np.select([bb.rc < bb.lo, bb.rc > bb.hi_], ['股價低於買回區間下限', '股價高於區間上限'], '股價在區間內')
    bb['amt_vs_turnover'] = tercile((bb.shares * bb.lo).rank(method='first')).astype(str)
    bb['event'] = 'buyback'
    parts = [bb]
    cs = []
    for kind, g in call_events().groupby('kind'):
        e = attach_events(g, P, elig, grp, meta, regime, on_or_before=kind.startswith('POST')); e['kind'] = kind; cs.append(e)
    cl = pd.concat(cs); cl['event'] = 'call'
    cl['call_q'] = 'Q' + cl.call.dt.quarter.astype(str)
    out = pd.concat([bb, cl], ignore_index=True)
    out.to_parquet(f'{S}/event_panel.parquet')
    print(out.groupby(['event', 'kind'], dropna=False).size())
