"""Holdable check: tranche portfolios built from daily rule hits vs the TWSE total-return index (TRI).

Capital is split into H tranches; each session one tranche (k = session mod H) sells what it holds and
buys that day's hits equal-weight at the t+1 close (hits already exclude names locked limit-up at t+1).
A tranche with no hits holds the TRI. Cost: 0.1425% buy, 0.4425% sell (fee + tax), on traded weight.
Regime filter uses only past data: equal-weight universe above its 120-session mean, and its 20-session
volatility not above the expanding 2/3 quantile of its own history.
Not out-of-sample for the filters: they were chosen after seeing 2015-2022 (and partly the full) data."""
import numpy as np, pandas as pd
import bt

BUY, SELL = 0.001425, 0.004425
ev = pd.read_parquet('data/events.parquet')
px = bt.load_adjusted_px(); px = px[px.d >= '2015-01-01']
ret = px.pivot(index='d', columns='code', values='c').pct_change().clip(-0.5, 0.5)
sessions = ret.index
tri = pd.read_parquet('data/tri.parquet').set_index('d').tri.reindex(sessions).ffill().pct_change().fillna(0)

dates = ev.drop_duplicates('d').set_index('d').sort_index()
thr = dates.mkt_vol20.expanding(250).quantile(2 / 3)
vol_ok = (dates.mkt_vol20 <= thr) | thr.isna()  # no history yet -> no volatility filter
regime_ok = dates.mkt_above_ma120.astype(bool) & vol_ok


def run(hits_by_day, H):
    """hits_by_day: dict session -> list of codes (signal date t). Returns daily net returns."""
    pos = sessions.get_indexer
    tranche_w = [dict() for _ in range(H)]  # code -> weight inside tranche (sums to 1); {} = TRI
    out = np.zeros(len(sessions)); turnover = 0.0
    r_np = ret.fillna(0.0)
    for i in range(1, len(sessions)):
        d = sessions[i]
        # mark-to-market every tranche with today's returns
        day = 0.0
        rr = r_np.iloc[i].to_dict()
        for k in range(H):
            w = tranche_w[k]
            if not w:
                g = tri.iloc[i]
            else:
                g = sum(wt * rr.get(c, 0.0) for c, wt in w.items())
                # drift weights
                tot = sum(wt * (1 + rr.get(c, 0.0)) for c, wt in w.items())
                tranche_w[k] = {c: wt * (1 + rr.get(c, 0.0)) / tot for c, wt in w.items()} if tot > 0 else {}
            day += g / H
        # rebalance tranche k at today's close using signals from the previous session (entry t+1 close)
        k = i % H
        sig = hits_by_day.get(sessions[i - 1], [])
        new = {c: 1 / len(sig) for c in sig} if sig else {}
        old = tranche_w[k]
        traded_sell = sum(abs(old.get(c, 0) - new.get(c, 0)) for c in old if old.get(c, 0) > new.get(c, 0))
        traded_buy = sum(new.get(c, 0) - old.get(c, 0) for c in new if new.get(c, 0) > old.get(c, 0))
        cost = (traded_sell * SELL + traded_buy * BUY) / H
        turnover += (traded_buy + traded_sell) / H
        tranche_w[k] = new
        out[i] = day - cost
    return pd.Series(out, index=sessions), turnover / (len(sessions) / 250)


def stats(r, label):
    r = r[r.index >= '2015-07-01']
    ann = (1 + r).prod() ** (250 / len(r)) - 1
    ex = r - tri.reindex(r.index)
    mo = ex.groupby(ex.index.to_period('M')).sum()
    t = mo.mean() / (mo.std() / np.sqrt(len(mo)))
    beta = np.polyfit(tri.reindex(r.index), r, 1)[0]
    eq = (1 + r).cumprod(); dd = (eq / eq.cummax() - 1).min()
    yr = (1 + r).groupby(r.index.year).prod() - 1
    tyr = (1 + tri.reindex(r.index)).groupby(r.index.year).prod() - 1
    return dict(label=label, ann=ann, vs_tri_yr=mo.mean() * 12, t_vs_tri=t, beta=beta, maxdd=dd,
                yrs_beat=f'{int((yr > tyr).sum())}/{len(yr)}', oos_ann=(1 + r[r.index >= '2023-01-01']).prod() ** (250 / len(r[r.index >= '2023-01-01'])) - 1)


def hits(rule, filt=None):
    e = ev[ev.rule == rule]
    if filt is not None:
        e = e[filt(e)]
    return e.groupby('d').code.apply(list).to_dict()


if __name__ == '__main__':
    pd.set_option('display.width', 250)
    big = lambda e: e.size_pct > 1 / 3
    reg = lambda e: e.d.map(regime_ok).fillna(False).values
    variants = [
        ('外資+投信 連3日, 持有20日（現行推播口徑）', 'foreign_trust_both_buy_3d', None, 20),
        ('外資+投信 連3日, 持有60日', 'foreign_trust_both_buy_3d', None, 60),
        ('外資+投信 連3日, 60日, 只在多頭且非高波動時進場', 'foreign_trust_both_buy_3d', reg, 60),
        ('外資+投信 連3日, 60日, 多頭非高波動 + 排除小型', 'foreign_trust_both_buy_3d', lambda e: reg(e) & big(e).values, 60),
        ('突破60日高+爆量, 持有10日（現行推播口徑）', 'breakout_60d_volume', None, 10),
        ('突破60日高+爆量, 10日, 多頭非高波動 + 排除小型', 'breakout_60d_volume', lambda e: reg(e) & big(e).values, 10),
        ('投信5日買超前5%, 60日, 多頭非高波動 + 排除小型', 'trust_buy_5d_top', lambda e: reg(e) & big(e).values, 60),
    ]
    rows = [stats(tri, '加權報酬指數 (TRI)')]
    for label, rule, f, H in variants:
        r, to = run(hits(rule, f), H)
        s = stats(r, label); s['turnover_yr'] = to; rows.append(s)
        print(label, 'done', flush=True)
    t = pd.DataFrame(rows)
    t.to_csv('portfolio.csv', index=False, encoding='utf-8-sig')
    print(t.round(3).to_string(index=False))
