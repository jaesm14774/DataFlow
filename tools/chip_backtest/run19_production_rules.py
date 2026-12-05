"""Stress test of the production rule evidence (dags/source_extension) without changing it.

Uses the production modules unchanged (signal_rules.compute_panel, rule_lifecycle gate: IS<2023,
OOS>=2023, entry = close of t+1, 0.6% round trip, BH over rules x 5/10/20) and swaps only the
forward-return matrix:
  A production        unadjusted closes (what the weekly revalidation does today)
  B total_return      same signals, forward returns on total-return closes
  C B + fillable      drop names whose t+1 session closes locked at limit-up (cannot be bought
                      at that close); dropped from hits and from the same-day baseline alike
  D B + next_open     enter at the t+1 open instead (names opening >=8.5% above reference dropped)
Plus one extra candidate, evaluated as a separate variant ("C+near_high", so that it does not
change the BH family of the production rules): near_high_250 (close >= 95% of the 250d
high), the price control that already beat most chip signals in REPORT section 1. It was chosen
after seeing that history, so passing here is a reason to forward-track it, not a validation.
Signals are computed from raw prices exactly as in production. Read-only; nothing is written to
any database."""
import sys, numpy as np, pandas as pd, bt
sys.path.insert(0, str(__import__('pathlib').Path(__file__).resolve().parents[2] / 'dags'))
from source_extension import rule_lifecycle, signal_rules

START = pd.Timestamp('2015-06-01')  # rule_revalidation.BACKFILL_START
S = bt.S


def inputs():
    px = bt.load_adjusted_px()
    px = px[px.d >= '2014-06-01']
    price = px[['d', 'code', 'c_raw', 'v']].rename(columns={'d': 'date', 'c_raw': 'close', 'v': 'vol'})
    i = pd.read_parquet(f'{S}/inst.parquet').rename(columns={'d': 'date', 'f': 'foreign', 't': 'trust'})
    m = pd.read_parquet(f'{S}/margin.parquet').rename(columns={'d': 'date', 'mb': 'margin_bal', 'sr': 'short_ratio'})
    h = pd.read_parquet(f'{S}/holder.parquet').rename(columns={'資料日期': 'date', '證券代號': 'code', '>400張大股東持有百分比': 'big_pct'})
    for frame, cols in ((i, ('foreign', 'trust', 'total')), (m, ('margin_bal', 'short_ratio'))):
        frame['date'] = pd.to_datetime(frame.date)
        for c in cols: frame[c] = pd.to_numeric(frame[c], errors='coerce')
    text = h.date.astype(str).str.replace('-', '', regex=False).str.slice(0, 8)
    h = h[text.str.fullmatch(r'\d{8}')].copy(); h['date'] = pd.to_datetime(text[h.index], format='%Y%m%d')
    return px, price, i[i.date >= '2014-06-01'], m[m.date >= '2014-06-01'], h[h.date >= '2014-06-01'][['date', 'code', 'big_pct']]


def main():
    px, price, inst, margin, tdcc = inputs()
    panel = signal_rules.compute_panel(price, inst, margin, tdcc)
    wide = lambda col: px.pivot(index='d', columns='code', values=col).reindex(index=panel.sessions, columns=panel.close.columns)
    ac, ao = wide('c'), wide('o')
    raw_c, raw_h, raw_o, f = wide('c_raw'), wide('h_raw'), wide('o_raw'), wide('f').fillna(1.0)
    ref = raw_c.ffill().shift(1) * f
    limit = pd.Series(np.where(panel.sessions < pd.Timestamp('2015-06-01'), 0.065, 0.095), index=panel.sessions)
    locked_close = (raw_c >= raw_h) & (raw_c / ref - 1).ge(limit, axis=0)
    high_open = (raw_o / ref - 1) >= 0.085

    def forward(entry, blocked):
        out = {}
        for h in signal_rules.HORIZONS:
            r = (ac.shift(-1 - h) / entry - 1).clip(-signal_rules.RET_CLIP, signal_rules.RET_CLIP) * 100.0
            out[h] = r if blocked is None else r.mask(blocked.shift(-1, fill_value=False).astype(bool))
        return out

    variants = {'A production': panel.forward, 'B total_return': forward(ac.shift(-1), None),
                'C B+fillable': forward(ac.shift(-1), locked_close), 'D B+next_open': forward(ao.shift(-1), high_open)}
    near = (panel.close / panel.close.rolling(250, min_periods=120).max() >= 0.95) & panel.liquid
    variants['C+near_high'] = variants['C B+fillable']
    rows, share = [], []
    for name, fwd in variants.items():
        panel.forward = fwd
        ids = [r.id for r in signal_rules.RULES]
        if name == 'C+near_high':
            panel.signals['near_high_250'] = near
            ids.append('near_high_250')
        daily = rule_lifecycle.daily_excess_table(panel, rule_ids=ids)
        daily = daily[daily.signal_date >= START]
        v = rule_lifecycle.verdicts(rule_lifecycle.summarize(daily))
        if name == 'C+near_high':
            v = v[v.signal == 'near_high_250']
        rows.append(v.assign(variant=name))
    for rid, sig in panel.signals.items():
        s = sig[sig.index >= START]
        share.append({'rule': rid, 'hits': int(s.values.sum()),
                      'locked_limit_up_next_close': float((s & locked_close.shift(-1, fill_value=False).reindex(s.index)).values.sum() / max(s.values.sum(), 1))})
    V = pd.concat(rows, ignore_index=True)
    V.to_csv('run19_production_rules.csv', index=False)
    L = pd.DataFrame(share); L.to_csv('run19_locked_share.csv', index=False)
    pd.set_option('display.width', 250); pd.set_option('display.max_rows', 300)
    cols = ['signal', 'horizon', 'variant', 'dates', 'mean_excess_pct', 'mean_excess_after_cost_pct', 't_nw', 'is_mean', 'stock_win_rate_after_cost', 'base_win_rate_after_cost', 'bh_pass', 'passes']
    print(V.sort_values(['signal', 'horizon', 'variant'])[cols].round(3).to_string(index=False))
    print(L.round(4).to_string(index=False))


if __name__ == '__main__':
    main()
