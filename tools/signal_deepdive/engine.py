"""Event panel for the production push rules, with per-event attributes for stratified tests.

Signals are computed exactly as production does (dags/source_extension/signal_rules.compute_panel
on unadjusted closes, same lags, same liquidity filter). Only the outcome side differs:
  * forward returns on total-return closes (dividends included), entry = close of t+1
    (production convention), horizons 5/10/20/60 sessions, clipped at +-50% like production;
  * a name whose t+1 close is locked limit-up cannot be bought at that close: dropped from both
    hits and baseline;
  * two baselines per date: the liquid universe (production) and the same-industry liquid peers.
Read-only. Writes data/events.parquet and data/universe.parquet.
"""
import sys, pathlib, numpy as np, pandas as pd
import bt, industry

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / 'dags'))
from source_extension import signal_rules  # noqa: E402

S = bt.S
HZ = (5, 10, 20, 60)
START = pd.Timestamp('2015-06-01')  # production backfill start


def load_inputs():
    px = bt.load_adjusted_px()
    px = px[px.d >= '2014-06-01']
    price = px[['d', 'code', 'c_raw', 'v']].rename(columns={'d': 'date', 'c_raw': 'close', 'v': 'vol'})
    i = pd.read_parquet(f'{S}/inst.parquet').rename(columns={'d': 'date', 'f': 'foreign', 't': 'trust'})
    m = pd.read_parquet(f'{S}/margin.parquet').rename(columns={'d': 'date', 'mb': 'margin_bal', 'sr': 'short_ratio'})
    h = pd.read_parquet(f'{S}/holder.parquet').rename(columns={'資料日期': 'date', '證券代號': 'code', '>400張大股東持有百分比': 'big_pct'})
    for frame, cols in ((i, ('foreign', 'trust', 'total')), (m, ('margin_bal', 'short_ratio'))):
        frame['date'] = pd.to_datetime(frame.date)
        for c in cols:
            frame[c] = pd.to_numeric(frame[c], errors='coerce')
    text = h.date.astype(str).str.replace('-', '', regex=False).str.slice(0, 8)
    h = h[text.str.fullmatch(r'\d{8}')].copy()
    h['date'] = pd.to_datetime(text[h.index], format='%Y%m%d')
    return px, price, i[i.date >= '2014-06-01'], m[m.date >= '2014-06-01'], h[h.date >= '2014-06-01'][['date', 'code', 'big_pct']]


def build():
    px, price, inst, margin, tdcc = load_inputs()
    panel = signal_rules.compute_panel(price, inst, margin, tdcc, with_forward=False)
    sessions, cols = panel.sessions, panel.close.columns
    wide = lambda c: px.pivot(index='d', columns='code', values=c).reindex(index=sessions, columns=cols)
    ac, raw_c, raw_h, f = wide('c'), wide('c_raw'), wide('h_raw'), wide('f').fillna(1.0)
    vol = wide('v')
    ref = raw_c.ffill().shift(1) * f
    limit = pd.Series(np.where(sessions < pd.Timestamp('2015-06-01'), 0.065, 0.095), index=sessions)
    locked = ((raw_c >= raw_h) & (raw_c / ref - 1).ge(limit, axis=0)).fillna(False)
    blocked_next = locked.shift(-1, fill_value=False).astype(bool)  # cannot buy at t+1 close

    meta = pd.read_parquet(f'{S}/meta.parquet').drop_duplicates('code').set_index('code')
    grp = pd.Series({c: industry.group(meta.ind.get(c) if c in meta.index else None) for c in cols})
    mkt = pd.Series({c: (meta.mkt.get(c) if c in meta.index else None) or '?' for c in cols})

    base = panel.liquid & ~blocked_next
    gcols = grp.values
    fwd, ex_m, ex_i, ex_s = {}, {}, {}, {}
    # size bucket (tercile of 20d median turnover among the liquid universe, same date)
    t20_ = (raw_c * vol * 1000).rolling(20, min_periods=15).median()
    sb = np.ceil(t20_.where(panel.liquid).rank(axis=1, pct=True) * 3).clip(1, 3)
    for h in HZ:
        r = ((ac.shift(-1 - h) / ac.shift(-1) - 1).clip(-0.5, 0.5) * 100).where(~blocked_next)
        fwd[h] = r
        rb = r.where(base)
        ex_m[h] = r.sub(rb.mean(axis=1), axis=0)
        gs = rb.T.groupby(gcols).sum(min_count=1).T          # date x group sum
        gn = rb.notna().T.groupby(gcols).sum().T             # date x group count
        s_ = gs.reindex(columns=gcols).set_axis(cols, axis=1)
        n_ = gn.reindex(columns=gcols).set_axis(cols, axis=1)
        own = rb.fillna(0); own_n = rb.notna().astype(int)
        peers_n = n_ - own_n
        loo = (s_ - own) / peers_n.where(peers_n >= 5)      # leave-one-out peer mean, >=5 peers
        ex_i[h] = r - loo
        # leave-one-out same-date, same-size-tercile mean (size-matched baseline)
        xs = pd.DataFrame(np.nan, index=r.index, columns=cols)
        for k in (1, 2, 3):
            m = rb.where(sb == k)
            ssum = m.sum(axis=1, min_count=1); scnt = m.notna().sum(axis=1)
            peers = scnt.values[:, None] - m.notna().astype(int).values
            mean_loo = (ssum.values[:, None] - m.fillna(0).values) / np.where(peers >= 5, peers, np.nan)
            xs = xs.where(sb != k, r - mean_loo)
        ex_s[h] = xs

    # per stock-day attributes (all known at the signal close)
    turnover = raw_c * vol * 1000
    t20 = turnover.rolling(20, min_periods=15).median()
    attrs = {
        'size_pct': t20.where(panel.liquid).rank(axis=1, pct=True),  # turnover rank within the liquid universe (size proxy)
        'ret5': (raw_c / raw_c.shift(5) - 1) * 100,
        'ret20': (raw_c / raw_c.shift(20) - 1) * 100,
        'ret60': (ac / ac.shift(60) - 1) * 100,
        'hi250': ac / ac.rolling(250, min_periods=120).max(),
        'price': raw_c,
        'day_ret': (raw_c / ref - 1) * 100,
    }
    # market regime from the liquid equal-weight universe (total return)
    dr = (ac / ac.shift(1) - 1).where(panel.liquid.shift(1, fill_value=False)).clip(-0.11, 0.11)
    ew = (1 + dr.mean(axis=1).fillna(0)).cumprod()
    regime = pd.DataFrame({
        'mkt_ret20': (ew / ew.shift(20) - 1) * 100,
        'mkt_ret60': (ew / ew.shift(60) - 1) * 100,
        'mkt_above_ma120': ew > ew.rolling(120).mean(),
        'mkt_vol20': dr.mean(axis=1).rolling(20).std() * np.sqrt(250) * 100,
        'breadth_n': panel.liquid.sum(axis=1),
    }, index=sessions)

    # stack every wide frame once (long form), then reindex per rule
    longs = {k: w.loc[w.index >= START].stack(future_stack=True) for k, w in attrs.items()}
    for h in HZ:
        for nm, w in ((f'r{h}', fwd[h]), (f'xm{h}', ex_m[h]), (f'xi{h}', ex_i[h]), (f'xs{h}', ex_s[h])):
            longs[nm] = w.loc[w.index >= START].stack(future_stack=True)
    rows = []
    for rule in signal_rules.RULES:
        if rule.id in getattr(signal_rules, 'SIGNAL_ALIASES', {}):
            continue  # same signal as another rule (a holding-period version)
        sig = panel.signals[rule.id] & base
        sig = sig.loc[sig.index >= START]
        st = sig.stack()
        idx = st[st].index
        if len(idx) == 0:
            continue
        ev = pd.DataFrame({'rule': rule.id, 'd': idx.get_level_values(0), 'code': idx.get_level_values(1)})
        ev['metric'] = panel.metrics[rule.id].loc[panel.metrics[rule.id].index >= START].stack(future_stack=True).reindex(idx).values
        for k, w in longs.items():
            ev[k] = w.reindex(idx).values
        rows.append(ev)
        print(rule.id, len(ev), flush=True)
    ev = pd.concat(rows, ignore_index=True)
    ev['ind'] = ev.code.map(grp); ev['mkt'] = ev.code.map(mkt)
    ev = ev.merge(regime, left_on='d', right_index=True, how='left')
    ev.to_parquet(f'{S}/events.parquet')

    # universe daily stats for context (per date x group mean forward return)
    uni = []
    for h in HZ:
        rb = fwd[h].where(base)
        g = rb.T.groupby(grp).mean().T.stack().rename(f'r{h}')
        uni.append(g)
    u = pd.concat(uni, axis=1).reset_index().rename(columns={'level_0': 'd', 'level_1': 'ind'})
    u.columns = ['d', 'ind'] + [f'r{h}' for h in HZ]
    u = u.merge(regime, left_on='d', right_index=True, how='left')
    u.to_parquet(f'{S}/universe.parquet')
    print('events', ev.shape, 'universe', u.shape)
    return ev


if __name__ == '__main__':
    build()
