"""Survivorship-free (UNION ALL delete_*) quantitative factor & portfolio study.

Strictly read-only on exported parquets. Methodological guardrails:
  1. Survivorship-free universe: active tables UNION ALL delete_* archived delisted tables.
  2. Total-return backward price adjustment via official TWSE/TPEx corporate actions.
  3. Exact point-in-time lags:
       - price / inst / valuation / daytrade: lag 0 -> entry at t+1 close
       - margin balance & utilization: lag 1 session
       - TDCC weekly holders: lag 3 sessions
       - monthly revenue (month M): available on first session on/after 11th of month M+1
  4. Exclude unbuyable t+1 locked limit-up entries (high == low == close & ret >= +9.5%).
  5. Newey-West HAC t-statistics + Benjamini-Hochberg FDR q-values + strict IS (2015-2022)
     vs OOS (2023-2026) split.
  6. Portfolio simulations include 0.3% one-way (0.6% round-trip) cost on actual turnover,
     plus 0.5% one-way (1.0% RT) slippage stress test, benchmarked against TAIEX TRI.
"""

from __future__ import annotations

import json
import os
import sys
import time
from typing import Any

import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.abspath(__file__))
LAB_DATA = os.path.join(ROOT, "data")
SD_DATA = os.path.join(ROOT, "..", "signal_deepdive", "data")

MIN_TURNOVER_NTD = 50_000_000.0
RET_CLIP = 0.80  # wider clip for 240d total returns (individual Taiwan winners can > +50%)
RET_CLIP_60 = 0.60
IS_END = pd.Timestamp("2022-12-31")
OOS_START = pd.Timestamp("2023-01-01")
STUDY_START = pd.Timestamp("2015-01-01")


def newey_west_t(series: np.ndarray, max_lag: int) -> float:
    x = np.asarray(series, dtype=float)
    x = x[np.isfinite(x)]
    n = len(x)
    if n < 20:
        return np.nan
    mu = x.mean()
    e = x - mu
    gamma0 = np.dot(e, e) / n
    var = gamma0
    lag = min(max_lag, n - 1)
    for k in range(1, lag + 1):
        w = 1.0 - k / (lag + 1.0)
        cov = np.dot(e[k:], e[:-k]) / n
        var += 2.0 * w * cov
    if var <= 0:
        return np.nan
    se = np.sqrt(var / n)
    return float(mu / se)


def two_sided_p_from_t(t_val: float) -> float:
    if not np.isfinite(t_val):
        return 1.0
    from math import erfc, sqrt
    return float(erfc(abs(t_val) / sqrt(2.0)))


def bh_fdr(p_values: list[float]) -> list[float]:
    m = len(p_values)
    if m == 0:
        return []
    order = np.argsort(p_values)
    ranked = np.asarray(p_values, dtype=float)[order]
    q = np.empty(m, dtype=float)
    prev = 1.0
    for i in range(m - 1, -1, -1):
        val = min(prev, ranked[i] * m / (i + 1))
        q[i] = val
        prev = val
    out = np.empty(m, dtype=float)
    out[order] = np.clip(q, 0.0, 1.0)
    return out.tolist()


def apply_corp_actions(close: pd.DataFrame, ca: pd.DataFrame) -> pd.DataFrame:
    if ca.empty or close.empty:
        return close
    df = ca.copy()
    df["d"] = pd.to_datetime(df["d"], errors="coerce")
    df["code"] = df["code"].astype(str).str.strip()
    df["factor"] = pd.to_numeric(df["factor"], errors="coerce")
    df = df[df["d"].notna() & df["factor"].notna() & (df["factor"] > 0.05) & (df["factor"] < 20.0)]
    df = df[df["code"].isin(close.columns)]
    grouped = df.groupby(["d", "code"])["factor"].prod().unstack("code")
    sessions = close.index
    mapped = pd.DataFrame(1.0, index=sessions, columns=close.columns)
    for action_date, row in grouped.iterrows():
        pos = int(sessions.searchsorted(action_date, side="left"))
        if 0 < pos < len(sessions):
            valid = row.dropna()
            if not valid.empty:
                mapped.loc[sessions[pos], valid.index] = (
                    mapped.loc[sessions[pos], valid.index].values * valid.values
                )
    cum_right = mapped.iloc[::-1].cumprod().iloc[::-1]
    mult = cum_right.shift(-1, fill_value=1.0)
    return close * mult


def _pivot_union(active: pd.DataFrame, delisted: pd.DataFrame, dcol: str, ccol: str, vcol: str, sessions: pd.Index, cols: pd.Index) -> pd.DataFrame:
    frames = []
    for df in (active, delisted):
        if df is not None and not df.empty and vcol in df.columns:
            sub = df[[dcol, ccol, vcol]].copy()
            sub.columns = ["d", "code", "v"]
            frames.append(sub)
    if not frames:
        return pd.DataFrame(np.nan, index=sessions, columns=cols)
    both = pd.concat(frames, ignore_index=True)
    both["d"] = pd.to_datetime(both["d"], errors="coerce")
    both["code"] = both["code"].astype(str).str.strip()
    both["v"] = pd.to_numeric(both["v"], errors="coerce")
    both = both[both["d"].notna() & both["code"].isin(cols)].drop_duplicates(["d", "code"], keep="first")
    return both.pivot(index="d", columns="code", values="v").reindex(index=sessions, columns=cols)


def load_data() -> dict[str, Any]:
    t0 = time.time()
    print("[1/4] Loading active + delisted (delete_*) parquets...", flush=True)
    px_act = pd.read_parquet(os.path.join(SD_DATA, "px.parquet"))
    px_del = pd.read_parquet(os.path.join(LAB_DATA, "del_px.parquet"))
    px_act["code"] = px_act["code"].astype(str).str.strip()
    px_del["code"] = px_del["code"].astype(str).str.strip()
    active_codes = set(px_act["code"].unique())
    delisted_only_codes = sorted(set(px_del["code"].unique()) - active_codes)
    print(f"  Active codes: {len(active_codes)}, Delisted-only codes restored: {len(delisted_only_codes)} ({len(px_del):,} price rows)", flush=True)

    px_all = pd.concat([px_act, px_del], ignore_index=True)
    px_all["d"] = pd.to_datetime(px_all["d"])
    px_all = px_all[px_all["d"] >= "2013-01-01"].drop_duplicates(["d", "code"], keep="first")
    for col in ("o", "h", "l", "c", "v"):
        px_all[col] = pd.to_numeric(px_all[col], errors="coerce")
    px_all = px_all[px_all["c"] > 0]

    sessions = pd.Index(sorted(px_all["d"].unique()))
    p = px_all.set_index(["d", "code"])
    close = p["c"].unstack("code").reindex(sessions)
    open_ = p["o"].unstack("code").reindex(sessions)
    high = p["h"].unstack("code").reindex(sessions)
    low = p["l"].unstack("code").reindex(sessions)
    vol = p["v"].unstack("code").reindex(sessions)
    cols = close.columns

    ca = pd.read_parquet(os.path.join(SD_DATA, "corp_actions.parquet"))
    adj_close = apply_corp_actions(close, ca)
    # Also compute open adjusted by same ratio (adj_close / close) for overnight/intraday consistency
    adj_ratio = (adj_close / close).replace([np.inf, -np.inf], np.nan)
    adj_open = open_ * adj_ratio

    tri_df = pd.read_parquet(os.path.join(SD_DATA, "tri.parquet"))
    tri_df["d"] = pd.to_datetime(tri_df["d"])
    tri = tri_df.drop_duplicates("d").set_index("d")["tri"].sort_index().reindex(sessions).ffill()

    # Liquidity & locked limit-up
    shares = vol * 1000.0
    turnover = close * shares
    med_turn20 = turnover.rolling(20, min_periods=15).median()
    liquid = (med_turn20 >= MIN_TURNOVER_NTD) & (close > 0)
    day_ret_raw = close / close.shift(1) - 1.0
    locked_lu = ((high > 0) & (low > 0) & ((high - low).abs() <= 1e-6) & (day_ret_raw >= 0.095)).fillna(False)

    # Active-only mask for survivorship bias audit
    is_delisted_col = pd.Series([c in set(delisted_only_codes) for c in cols], index=cols)

    # Load auxiliary tables (active + delete_*)
    val_act = pd.read_parquet(os.path.join(SD_DATA, "val.parquet"))
    val_del = pd.read_parquet(os.path.join(LAB_DATA, "del_val.parquet"))
    pe = _pivot_union(val_act, val_del, "d", "code", "pe", sessions, cols)
    pb = _pivot_union(val_act, val_del, "d", "code", "pb", sessions, cols)
    dy = _pivot_union(val_act, val_del, "d", "code", "dy", sessions, cols)

    dt_act = pd.read_parquet(os.path.join(LAB_DATA, "daytrade.parquet"))
    dt_del = pd.read_parquet(os.path.join(LAB_DATA, "del_daytrade.parquet"))
    dt_shares = _pivot_union(dt_act, dt_del, "d", "code", "dt_shares", sessions, cols)

    mu_act = pd.read_parquet(os.path.join(LAB_DATA, "margin_util.parquet"))
    mu_del = pd.read_parquet(os.path.join(LAB_DATA, "del_margin.parquet"))
    margin_util = _pivot_union(mu_act, mu_del, "d", "code", "mu", sessions, cols)

    ig_act = pd.read_parquet(os.path.join(LAB_DATA, "inst_gross.parquet"))
    ig_del = pd.read_parquet(os.path.join(LAB_DATA, "del_inst.parquet"))
    fb = _pivot_union(ig_act, ig_del, "d", "code", "fb", sessions, cols)
    fs = _pivot_union(ig_act, ig_del, "d", "code", "fs", sessions, cols)
    tb = _pivot_union(ig_act, ig_del, "d", "code", "tb", sessions, cols)
    ts = _pivot_union(ig_act, ig_del, "d", "code", "ts", sessions, cols)

    # Monthly revenue (active + delisted) mapped strictly PIT -> first session >= 11th of M+1
    rev_act = pd.read_parquet(os.path.join(LAB_DATA, "revenue.parquet"))
    rev_del = pd.read_parquet(os.path.join(LAB_DATA, "del_revenue.parquet"))
    rev_all = pd.concat([rev_act, rev_del], ignore_index=True)
    rev_all["d"] = pd.to_datetime(rev_all["d"], errors="coerce")
    rev_all["code"] = rev_all["code"].astype(str).str.strip()
    rev_all = rev_all[rev_all["d"].notna() & rev_all["code"].isin(cols)].drop_duplicates(["d", "code"], keep="first")
    for c_ in ("rev", "mom", "yoy", "cum_yoy"):
        rev_all[c_] = pd.to_numeric(rev_all[c_], errors="coerce")
    rev_all = rev_all.sort_values(["code", "d"])
    # Compute monthly features on monthly grid BEFORE mapping to PIT daily availability
    rev_all["month"] = rev_all["d"].dt.month
    rev_all["rev_12m_max"] = rev_all.groupby("code")["rev"].transform(lambda s: s.rolling(12, min_periods=9).max())
    rev_all["rev_12m_high_ratio"] = rev_all["rev"] / rev_all["rev_12m_max"].replace(0, np.nan)
    rev_all["yoy_prev3"] = rev_all.groupby("code")["yoy"].transform(lambda s: s.shift(1).rolling(3, min_periods=3).mean())
    rev_all["rev_yoy_acc"] = rev_all["yoy"] - rev_all["yoy_prev3"]
    # Seasonal-adjusted MoM surprise: current MoM minus prior 3 years' same-calendar-month average MoM
    rev_all["mom_seasonal_base"] = rev_all.groupby(["code", "month"])["mom"].transform(
        lambda s: s.shift(1).rolling(3, min_periods=2).mean()
    )
    rev_all["rev_seasonal_surprise"] = rev_all["mom"] - rev_all["mom_seasonal_base"]
    # PIT availability date = 11th of month following report month
    rev_all["avail_d"] = (rev_all["d"] + pd.offsets.MonthBegin(1)) + pd.Timedelta(days=10)

    def _map_pit_monthly(col_name: str) -> pd.DataFrame:
        piv = rev_all.pivot_table(index="avail_d", columns="code", values=col_name, aggfunc="last").sort_index()
        # Reindex to union of sessions & avail_d, forward-fill (limit 45 trading days ~ 2 months), then select sessions
        union_idx = sessions.union(piv.index).sort_values()
        return piv.reindex(index=union_idx, columns=cols).ffill(limit=45).reindex(sessions)

    rev_12m_high_ratio = _map_pit_monthly("rev_12m_high_ratio")
    rev_yoy_acc = _map_pit_monthly("rev_yoy_acc")
    rev_seasonal_surprise = _map_pit_monthly("rev_seasonal_surprise")

    # TDCC holders (active + delisted), lag 3 sessions
    h_act = pd.read_parquet(os.path.join(SD_DATA, "holder.parquet"))
    h_del = pd.read_parquet(os.path.join(LAB_DATA, "del_holder.parquet"))
    h_cols = ["資料日期", "證券代號", "總股東人數", "平均張數/人", ">400張大股東持有百分比"]
    h_all = pd.concat([h_act[h_cols], h_del[h_cols]], ignore_index=True)
    h_all["d"] = pd.to_datetime(h_all["資料日期"].astype(str).str.replace("-", "", regex=False).str.slice(0, 8), format="%Y%m%d", errors="coerce")
    h_all["code"] = h_all["證券代號"].astype(str).str.strip()
    h_all["holders"] = pd.to_numeric(h_all["總股東人數"], errors="coerce")
    h_all = h_all[h_all["d"].notna() & h_all["code"].isin(cols) & (h_all["holders"] > 0)].drop_duplicates(["d", "code"], keep="first")
    h_piv = h_all.pivot(index="d", columns="code", values="holders").sort_index()
    # 4-week log change in total shareholders (scale-free retail crowding proxy!)
    h_chg4w = np.log(h_piv / h_piv.shift(4))
    # Map weekly TDCC dates with 3-session publication lag
    retail_crowd_4w = pd.DataFrame(np.nan, index=sessions, columns=cols)
    for dt_w, row in h_chg4w.iterrows():
        pos = int(sessions.searchsorted(dt_w, side="left")) + 3
        if pos < len(sessions):
            retail_crowd_4w.iloc[pos] = row.reindex(cols).values
    retail_crowd_4w = retail_crowd_4w.ffill(limit=10)

    print(f"  Loaded & aligned all panels in {time.time() - t0:.1f}s | sessions={len(sessions)}, stocks={len(cols)}", flush=True)
    return {
        "sessions": sessions,
        "cols": cols,
        "close": close,
        "adj_close": adj_close,
        "adj_open": adj_open,
        "high": high,
        "low": low,
        "vol": vol,
        "shares": shares,
        "turnover": turnover,
        "med_turn20": med_turn20,
        "liquid": liquid,
        "locked_lu": locked_lu,
        "is_delisted_col": is_delisted_col,
        "delisted_only_codes": delisted_only_codes,
        "tri": tri,
        "pe": pe,
        "pb": pb,
        "dy": dy,
        "dt_shares": dt_shares,
        "margin_util": margin_util,
        "fb": fb,
        "fs": fs,
        "tb": tb,
        "ts": ts,
        "rev_12m_high_ratio": rev_12m_high_ratio,
        "rev_yoy_acc": rev_yoy_acc,
        "rev_seasonal_surprise": rev_seasonal_surprise,
        "retail_crowd_4w": retail_crowd_4w,
    }


def compute_factors(data: dict[str, Any]) -> dict[str, pd.DataFrame]:
    t0 = time.time()
    print("[2/4] Computing 18 pre-registered untried factors + 2 benchmark avoid references...", flush=True)
    adj_c = data["adj_close"]
    adj_o = data["adj_open"]
    high = data["high"]
    low = data["low"]
    close = data["close"]
    shares = data["shares"]
    turnover = data["turnover"]
    tri = data["tri"]

    ret1 = adj_c.pct_change(fill_method=None)
    mkt_ret1 = tri.pct_change(fill_method=None)

    # 60d rolling market beta & daily residuals (vectorized)
    mkt_var60 = mkt_ret1.rolling(60, min_periods=40).var()
    cov60 = ret1.rolling(60, min_periods=40).cov(mkt_ret1)
    beta60 = cov60.div(mkt_var60, axis=0).clip(-2.0, 4.0)
    resid1 = ret1 - beta60.mul(mkt_ret1, axis=0)

    # Group A: Microstructure & Price-Volume
    log_turn = np.log(turnover.where(turnover > 0))
    ch3_turnover_vol_20d = log_turn.rolling(20, min_periods=15).std()
    abnormal_turnover_20_240 = (
        shares.rolling(20, min_periods=15).mean()
        / shares.rolling(240, min_periods=120).mean().replace(0, np.nan)
    )
    pv_corr_20d = adj_c.rolling(20, min_periods=15).corr(shares)
    ivol_20d = resid1.rolling(20, min_periods=15).std()
    ret_skew_60d = ret1.rolling(60, min_periods=40).skew()
    residual_mom_6m = resid1.shift(20).rolling(120, min_periods=80).sum()
    std20 = ret1.rolling(20, min_periods=15).std()
    std60 = ret1.rolling(60, min_periods=40).std().replace(0, np.nan)
    prox_52w = adj_c / adj_c.rolling(240, min_periods=120).max().replace(0, np.nan)
    vcp_breakout = prox_52w.rank(axis=1, pct=True) - 0.5 * (std20 / std60).rank(axis=1, pct=True)
    hl_rng = (high - low).replace(0, np.nan)
    ibs_5d = ((close - low) / hl_rng).clip(0.0, 1.0).rolling(5, min_periods=4).mean()
    daytrade_ratio_20d = (
        (data["dt_shares"] / shares.replace(0, np.nan)).clip(0.0, 1.0).rolling(20, min_periods=15).mean()
    )

    # Group B: Implied Quality / Profitability & Value (10yr survivorship-free!)
    pe = data["pe"]
    pb = data["pb"]
    dy = data["dy"]
    valid_pe_pb = (pe > 0) & (pb > 0) & (pe < 500) & (pb < 100)
    implied_roe = (pb / pe).where(valid_pe_pb).clip(-1.0, 2.0)
    implied_roe_chg_yoy = implied_roe - implied_roe.shift(240)
    earnings_yield = (1.0 / pe).where((pe > 0) & (pe < 500), 0.0)
    earnings_yield = earnings_yield.where(pe.notna())
    value_quality_composite = (
        implied_roe.rank(axis=1, pct=True)
        + earnings_yield.rank(axis=1, pct=True)
        + dy.where(dy >= 0).rank(axis=1, pct=True)
    ) / 3.0

    # Group C: Advanced Monthly Revenue (already PIT lagged)
    rev_seasonal_surprise = data["rev_seasonal_surprise"]
    rev_12m_high_ratio = data["rev_12m_high_ratio"]

    # Group D: Advanced Chips & Retail Proxy
    gross_buy20 = (data["fb"].fillna(0) + data["tb"].fillna(0)).rolling(20, min_periods=15).sum()
    gross_sell20 = (data["fs"].fillna(0) + data["ts"].fillna(0)).rolling(20, min_periods=15).sum()
    gross_tot20 = (gross_buy20 + gross_sell20).replace(0, np.nan)
    inst_order_imbalance_20d = (gross_buy20 - gross_sell20) / gross_tot20
    retail_crowd_4w_chg = data["retail_crowd_4w"]
    margin_util_level = data["margin_util"].shift(1)  # margin lag 1

    # Reference avoid factors from signal_deepdive (re-verified survivorship-free)
    overnight_r = (adj_o / adj_c.shift(1) - 1.0).clip(-0.15, 0.15)
    overnight_mom_12_1 = np.log1p(overnight_r).shift(20).rolling(220, min_periods=160).sum()
    rev_yoy_acc = data["rev_yoy_acc"]

    print(f"  Computed all 20 factor panels in {time.time() - t0:.1f}s", flush=True)
    return {
        # (factor_df, expected_direction: +1 means higher is better, -1 means lower is better / higher is avoid)
        "ch3_turnover_vol_20d": (ch3_turnover_vol_20d, -1, "Microstructure"),
        "abnormal_turnover_20_240": (abnormal_turnover_20_240, -1, "Microstructure"),
        "pv_corr_20d": (pv_corr_20d, -1, "Microstructure"),
        "ivol_20d": (ivol_20d, -1, "Microstructure"),
        "ret_skew_60d": (ret_skew_60d, -1, "Microstructure"),
        "residual_mom_6m": (residual_mom_6m, +1, "Microstructure"),
        "vcp_breakout": (vcp_breakout, +1, "Microstructure"),
        "ibs_5d": (ibs_5d, -1, "Microstructure"),
        "daytrade_ratio_20d": (daytrade_ratio_20d, -1, "Microstructure"),
        "implied_roe": (implied_roe, +1, "Quality/Value"),
        "implied_roe_chg_yoy": (implied_roe_chg_yoy, +1, "Quality/Value"),
        "earnings_yield": (earnings_yield, +1, "Quality/Value"),
        "value_quality_composite": (value_quality_composite, +1, "Quality/Value"),
        "rev_seasonal_surprise": (rev_seasonal_surprise, +1, "Revenue"),
        "rev_12m_high_ratio": (rev_12m_high_ratio, +1, "Revenue"),
        "inst_order_imbalance_20d": (inst_order_imbalance_20d, +1, "Chips"),
        "retail_crowd_4w_chg": (retail_crowd_4w_chg, -1, "Chips"),
        "margin_util_level": (margin_util_level, -1, "Chips"),
        # Reference benchmarks from prior study (survivorship-free re-check)
        "ref_overnight_mom_12_1": (overnight_mom_12_1, -1, "RefAvoid"),
        "ref_rev_yoy_acc": (rev_yoy_acc, +1, "RefAvoid"),
    }


def compute_forward_returns(data: dict[str, Any]) -> dict[int, pd.DataFrame]:
    """Entry at t+1 close (excluding locked limit-up at t+1), exit at t+1+h close.

    Delisted stocks that cease trading before t+1+h exit at their last available close
    within the holding window (never silently dropped!).
    """
    adj_c = data["adj_close"]
    # Forward-fill prices up to holding window so a stock delisted mid-hold realizes its last traded price
    entry = adj_c.shift(-1)
    unbuyable = data["locked_lu"].shift(-1, fill_value=False)
    fwd: dict[int, pd.DataFrame] = {}
    for h, clip in ((60, RET_CLIP_60), (240, RET_CLIP)):
        adj_ff = adj_c.ffill(limit=h)
        exit_px = adj_ff.shift(-1 - h)
        ret = (exit_px / entry - 1.0).clip(-clip, clip) * 100.0
        ret = ret.mask(unbuyable)
        fwd[h] = ret
    return fwd


def evaluate_factors(data: dict[str, Any], factors: dict[str, Any], fwd: dict[int, pd.DataFrame]) -> pd.DataFrame:
    print("[3/4] Running survivorship-free factor quintile tests (60d & 240d, NW t, BH FDR, IS vs OOS)...", flush=True)
    liquid = data["liquid"]
    sessions = data["sessions"]
    mask_study = sessions >= STUDY_START
    mask_is = (sessions >= STUDY_START) & (sessions <= IS_END)
    mask_oos = sessions >= OOS_START

    rows = []
    for name, (fac, direction, group) in factors.items():
        for h in (60, 240):
            f_ret = fwd[h]
            valid = liquid & fac.notna() & f_ret.notna()
            # Cross-sectional percentile rank within liquid valid universe on each day
            fac_valid = fac.where(valid)
            # Orient so "Top" (Q5) is expected winner and "Bottom" (Q1) is expected loser/avoid
            oriented = fac_valid * direction
            pct = oriented.rank(axis=1, pct=True)

            # Universe daily mean return (equal-weight across valid liquid stocks)
            univ_mean = f_ret.where(valid).mean(axis=1)
            q5_mean = f_ret.where(valid & (pct >= 0.80)).mean(axis=1)
            q1_mean = f_ret.where(valid & (pct <= 0.20)).mean(axis=1)

            q5_ex = q5_mean - univ_mean
            q1_ex = q1_mean - univ_mean
            spread = q5_mean - q1_mean

            full_sp = spread[mask_study].dropna()
            is_sp = spread[mask_is].dropna()
            oos_sp = spread[mask_oos].dropna()

            t_full = newey_west_t(full_sp.values, h)
            t_is = newey_west_t(is_sp.values, h)
            t_oos = newey_west_t(oos_sp.values, h)
            t_q5 = newey_west_t(q5_ex[mask_study].dropna().values, h)
            t_q1 = newey_west_t(q1_ex[mask_study].dropna().values, h)

            # Positive years count for spread
            yr_means = full_sp.groupby(full_sp.index.year).mean()
            yrs_pos = int((yr_means > 0).sum())
            yrs_tot = int(len(yr_means))

            rows.append({
                "factor": name,
                "group": group,
                "dir": "+" if direction > 0 else "-",
                "horizon": h,
                "n_days": len(full_sp),
                "q5_excess_pct": round(float(q5_ex[mask_study].mean()), 2),
                "q5_t": round(float(t_q5), 2) if np.isfinite(t_q5) else np.nan,
                "q1_excess_pct": round(float(q1_ex[mask_study].mean()), 2),
                "q1_t": round(float(t_q1), 2) if np.isfinite(t_q1) else np.nan,
                "spread_full_pct": round(float(full_sp.mean()), 2),
                "t_full": round(float(t_full), 2) if np.isfinite(t_full) else np.nan,
                "p_full": two_sided_p_from_t(t_full),
                "spread_is_pct": round(float(is_sp.mean()), 2),
                "t_is": round(float(t_is), 2) if np.isfinite(t_is) else np.nan,
                "spread_oos_pct": round(float(oos_sp.mean()), 2),
                "t_oos": round(float(t_oos), 2) if np.isfinite(t_oos) else np.nan,
                "yrs_pos": f"{yrs_pos}/{yrs_tot}",
            })
    res = pd.DataFrame(rows)
    # Apply BH FDR separately to the 18x2=36 new factor tests
    new_mask = res["group"] != "RefAvoid"
    res["fdr_q"] = np.nan
    res.loc[new_mask, "fdr_q"] = [round(q, 4) for q in bh_fdr(res.loc[new_mask, "p_full"].tolist())]
    res.loc[~new_mask, "fdr_q"] = [round(p, 4) for p in res.loc[~new_mask, "p_full"].tolist()]
    return res


def run_survivorship_audit(data: dict[str, Any], fwd: dict[int, pd.DataFrame]) -> dict[str, Any]:
    """Quantify survivorship bias: active-only vs active+delisted liquid universe (2015-2026)."""
    liquid = data["liquid"]
    is_del = data["is_delisted_col"]
    mask = data["sessions"] >= STUDY_START
    out = {}
    for h in (60, 240):
        f_ret = fwd[h]
        all_mean = f_ret.where(liquid).mean(axis=1)[mask].dropna()
        act_mean = f_ret.where(liquid.loc[:, ~is_del]).mean(axis=1)[mask].dropna()
        del_sub = f_ret.loc[:, is_del].where(liquid.loc[:, is_del])
        del_obs = int(del_sub[mask].notna().sum().sum())
        del_mean = float(del_sub[mask].stack().mean()) if del_obs > 0 else np.nan
        out[f"h{h}"] = {
            "all_mean_pct": round(float(all_mean.mean()), 3),
            "active_only_mean_pct": round(float(act_mean.mean()), 3),
            "bias_pp": round(float(act_mean.mean() - all_mean.mean()), 3),
            "delisted_stock_days": del_obs,
            "delisted_mean_ret_pct": round(del_mean, 2) if np.isfinite(del_mean) else None,
        }
    return out


def simulate_portfolio(
    score: pd.DataFrame,
    avoid_mask: pd.DataFrame | None,
    data: dict[str, Any],
    *,
    rebalance_days: int = 60,
    top_n: int = 20,
    buffer_rank: int | None = None,
    weighting: str = "ew",
    regime_scale: pd.Series | None = None,
    one_way_cost: float = 0.003,
    start_date: pd.Timestamp = pd.Timestamp("2016-01-04"),
    exclude_delisted: bool = False,
) -> dict[str, Any]:
    """Daily mark-to-market total-return portfolio simulation with exact t+1 execution & turnover cost."""
    sessions = data["sessions"]
    adj_c = data["adj_close"]
    # Forward-fill prices for delisted stocks so exit at next rebalance uses last traded price
    adj_ff = adj_c.ffill(limit=max(rebalance_days + 5, 65))
    daily_ret = adj_ff.pct_change(fill_method=None).clip(-0.5, 0.5).fillna(0.0)
    liquid = data["liquid"].copy()
    if exclude_delisted:
        liquid.loc[:, data["is_delisted_col"]] = False
    locked_lu = data["locked_lu"]
    med_turn = data["med_turn20"]

    start_pos = int(sessions.searchsorted(start_date, side="left"))
    n_sess = len(sessions)
    port_rets = np.zeros(n_sess - start_pos, dtype=float)
    turnovers = []

    current_w: dict[str, float] = {}
    rebal_counter = 0

    # Signal at day t executes at day t+1 close -> earns daily_ret from t+2 onward
    for pos in range(start_pos, n_sess):
        # 1. Earn today's return on holdings held coming into today
        r_today = 0.0
        if current_w:
            row_r = daily_ret.iloc[pos]
            for c, w in current_w.items():
                r_today += w * float(row_r.get(c, 0.0))
            # Drift weights by today's returns
            total_after = 1.0 + r_today
            if total_after > 0:
                current_w = {c: w * (1.0 + float(row_r.get(c, 0.0))) / total_after for c, w in current_w.items()}
                # Note: cash weight stays 1 - sum(w)

        # 2. Check if today is an execution day (signal was pos-1, executed at pos close)
        if rebal_counter % rebalance_days == 0 and pos > 0:
            sig_pos = pos - 1
            elig = liquid.iloc[sig_pos] & score.iloc[sig_pos].notna() & (~locked_lu.iloc[pos]) & adj_c.iloc[pos].notna()
            if avoid_mask is not None:
                elig = elig & (~avoid_mask.iloc[sig_pos].fillna(False))
            s_day = score.iloc[sig_pos][elig].sort_values(ascending=False)
            ranks = pd.Series(np.arange(1, len(s_day) + 1), index=s_day.index)

            if buffer_rank is not None and current_w:
                # Keep existing holdings still eligible & within buffer_rank
                kept = [c for c in current_w if c in ranks.index and ranks[c] <= buffer_rank]
                kept.sort(key=lambda c: ranks[c])
                kept = kept[:top_n]
                needed = top_n - len(kept)
                adds = [c for c in s_day.index if c not in kept][:needed]
                target_codes = kept + adds
            else:
                target_codes = list(s_day.index[:top_n])

            target_w: dict[str, float] = {}
            if target_codes:
                scale = float(regime_scale.iloc[sig_pos]) if regime_scale is not None and pd.notna(regime_scale.iloc[sig_pos]) else 1.0
                if weighting == "sqrt_liq":
                    liq_vals = med_turn.iloc[sig_pos].reindex(target_codes).clip(lower=MIN_TURNOVER_NTD).fillna(MIN_TURNOVER_NTD)
                    raw_w = np.sqrt(liq_vals.values)
                    raw_w = raw_w / raw_w.sum()
                    # Cap single stock at 12%
                    for _ in range(5):
                        raw_w = np.minimum(raw_w, 0.12)
                        raw_w = raw_w / raw_w.sum()
                    target_w = {c: float(w * scale) for c, w in zip(target_codes, raw_w)}
                else:
                    w_each = scale / len(target_codes)
                    target_w = {c: w_each for c in target_codes}

            # Compute one-way turnover = 0.5 * sum(|w_new - w_old|) (including cash changes)
            all_keys = set(current_w) | set(target_w)
            stock_diff = sum(abs(target_w.get(c, 0.0) - current_w.get(c, 0.0)) for c in all_keys)
            # Cost paid on total stock traded volume (buys + sells = stock_diff * one_way_cost)
            cost = stock_diff * one_way_cost
            r_today -= cost
            turnovers.append(stock_diff / 2.0)  # one-way turnover fraction
            current_w = target_w

        port_rets[pos - start_pos] = r_today
        rebal_counter += 1

    idx = sessions[start_pos:]
    s_ret = pd.Series(port_rets, index=idx)
    return {"daily_ret": s_ret, "avg_one_way_turn": float(np.mean(turnovers)) if turnovers else 0.0, "rebalances": len(turnovers)}


def portfolio_metrics(daily_ret: pd.Series, tri_ret: pd.Series, label: str, avg_turn: float = 0.0, rebal_days: int = 60) -> dict[str, Any]:
    def _stats(r: pd.Series, b: pd.Series) -> dict[str, Any]:
        r = r.dropna()
        b = b.reindex(r.index).dropna()
        r = r.reindex(b.index)
        n = len(r)
        if n < 60:
            return {}
        eq = (1.0 + r).cumprod()
        years = n / 245.0
        cagr = float(eq.iloc[-1] ** (1.0 / years) - 1.0) * 100.0
        vol = float(r.std() * np.sqrt(245.0)) * 100.0
        sharpe = float((r.mean() / r.std()) * np.sqrt(245.0)) if r.std() > 0 else np.nan
        dd = eq / eq.cummax() - 1.0
        mdd = float(dd.min()) * 100.0
        calmar = cagr / abs(mdd) if mdd < 0 else np.nan
        # CAPM Beta & annualized Alpha
        cov = np.cov(r.values, b.values)
        beta = float(cov[0, 1] / cov[1, 1]) if cov[1, 1] > 0 else np.nan
        alpha_daily = r.values - beta * b.values
        alpha_ann = float(alpha_daily.mean() * 245.0) * 100.0
        alpha_t = newey_west_t(alpha_daily, 10)
        return {
            "cagr": round(cagr, 2),
            "vol": round(vol, 2),
            "sharpe": round(sharpe, 2),
            "mdd": round(mdd, 2),
            "calmar": round(calmar, 2),
            "beta": round(beta, 2),
            "alpha_ann": round(alpha_ann, 2),
            "alpha_t": round(alpha_t, 2) if np.isfinite(alpha_t) else np.nan,
        }

    full = _stats(daily_ret, tri_ret)
    is_s = _stats(daily_ret[daily_ret.index <= IS_END], tri_ret)
    oos_s = _stats(daily_ret[daily_ret.index >= OOS_START], tri_ret)
    ann_turn = avg_turn * (245.0 / rebal_days) * 100.0 if rebal_days > 0 else 0.0
    yr_rets = daily_ret.groupby(daily_ret.index.year).apply(lambda s: round(float((1.0 + s).prod() - 1.0) * 100.0, 1)).to_dict()
    return {
        "name": label,
        "full": full,
        "is": is_s,
        "oos": oos_s,
        "ann_turn_pct": round(ann_turn, 1),
        "yearly": yr_rets,
    }


def main() -> None:
    data = load_data()
    factors = compute_factors(data)
    fwd = compute_forward_returns(data)

    surv_audit = run_survivorship_audit(data, fwd)
    print("\n=== Survivorship Bias Audit (2015-2026) ===")
    print(json.dumps(surv_audit, indent=2))

    fac_table = evaluate_factors(data, factors, fwd)
    print("\n=== Factor Evaluation (60d & 240d, Survivorship-Free, Total-Return, Excl. Locked LU) ===")
    print(fac_table.to_string(index=False))

    # [4/4] Portfolio Architectures vs TAIEX TRI
    print("\n[4/4] Running Portfolio Architecture Simulations (2016-2026 & OOS 2023-2026)...", flush=True)
    liquid = data["liquid"]

    def _pct_rank(df: pd.DataFrame, direction: int = 1) -> pd.DataFrame:
        return (df.where(liquid) * direction).rank(axis=1, pct=True)

    def _combine_ranks(frames: list[pd.DataFrame], min_valid: int = 3) -> pd.DataFrame:
        """Mean cross-sectional rank across available factors (gracefully survives single-feed gaps)."""
        total = pd.DataFrame(0.0, index=data["sessions"], columns=data["cols"])
        cnt = pd.DataFrame(0, index=data["sessions"], columns=data["cols"])
        for f in frames:
            m = f.notna()
            total = total.add(f.fillna(0.0))
            cnt = cnt.add(m.astype(int))
        return total.div(cnt.where(cnt >= min_valid))

    # Pre-committed Economic Multi-Factor Score (no peeking at OOS!):
    # Value+Quality (Implied ROE + E/P + Yield) + Residual Momentum 6m + Inst Order Imbalance + 12M Rev High
    off_score = _combine_ranks(
        [
            _pct_rank(factors["value_quality_composite"][0], +1),
            _pct_rank(factors["residual_mom_6m"][0], +1),
            _pct_rank(factors["inst_order_imbalance_20d"][0], +1),
            _pct_rank(factors["rev_12m_high_ratio"][0], +1),
        ],
        min_valid=3,
    )

    # Also build an IS-only data-driven composite: top factors with IS 240d |t_is| >= 2.0 (excluding RefAvoid)
    is_winners = fac_table[
        (fac_table["group"] != "RefAvoid")
        & (fac_table["horizon"] == 240)
        & (fac_table["t_is"] >= 2.0)
    ].sort_values("t_is", ascending=False)
    print("  IS-only (2015-2022) winners at 240d (t_is >= 2.0):", is_winners[["factor", "dir", "t_is", "spread_is_pct"]].to_dict("records"))

    is_score_parts = []
    for _, row in is_winners.iterrows():
        f_df, f_dir, _ = factors[row["factor"]]
        is_score_parts.append(_pct_rank(f_df, f_dir))
    is_driven_score = _combine_ranks(is_score_parts, min_valid=max(3, len(is_score_parts) // 2)) if is_score_parts else off_score

    # Defensive avoid filter: exclude top-20% IVOL, top-20% overnight mom, bottom-20% rev_yoy_acc, top-20% retail crowding
    avoid_mask = (
        (_pct_rank(factors["ivol_20d"][0], +1) >= 0.80)
        | (_pct_rank(factors["ref_overnight_mom_12_1"][0], +1) >= 0.80)
        | (_pct_rank(factors["ref_rev_yoy_acc"][0], +1) <= 0.20)
        | (_pct_rank(factors["retail_crowd_4w_chg"][0], +1) >= 0.80)
    )

    # Market Regime scale: TAIEX >= MA120 and breadth (% liquid stocks > MA60) >= 35% -> 1.0 else 0.5
    tri = data["tri"]
    tri_ma120 = tri.rolling(120, min_periods=80).mean()
    above_ma60 = (data["adj_close"] > data["adj_close"].rolling(60, min_periods=40).mean()).where(liquid)
    breadth_ma60 = above_ma60.mean(axis=1)
    regime_scale = pd.Series(
        np.where((tri >= tri_ma120) & (breadth_ma60 >= 0.35), 1.0, 0.5),
        index=data["sessions"],
    )

    start_dt = pd.Timestamp("2016-01-04")
    tri_daily = tri.pct_change(fill_method=None).fillna(0.0)
    tri_daily = tri_daily[tri_daily.index >= start_dt]

    sims = {}
    sims["P0_TAIEX_TRI"] = {"daily_ret": tri_daily, "avg_one_way_turn": 0.0, "rebal_days": 0}

    p1 = simulate_portfolio(off_score, None, data, rebalance_days=20, top_n=20, buffer_rank=None, weighting="ew", start_date=start_dt)
    sims["P1_Monthly_EW20_Econ"] = {**p1, "rebal_days": 20}

    p2 = simulate_portfolio(off_score, None, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="ew", start_date=start_dt)
    sims["P2_Quarterly_EW20_Buf_Econ"] = {**p2, "rebal_days": 60}

    p3 = simulate_portfolio(off_score, avoid_mask, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="ew", start_date=start_dt)
    sims["P3_Quarterly_EW20_Buf_Def"] = {**p3, "rebal_days": 60}

    p4 = simulate_portfolio(off_score, avoid_mask, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", start_date=start_dt)
    sims["P4_Quarterly_SqrtLiq20_Buf_Def"] = {**p4, "rebal_days": 60}

    p5 = simulate_portfolio(off_score, avoid_mask, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", regime_scale=regime_scale, start_date=start_dt)
    sims["P5_Quarterly_SqrtLiq20_Regime"] = {**p5, "rebal_days": 60}

    p_is = simulate_portfolio(is_driven_score, avoid_mask, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", start_date=start_dt)
    sims["P6_Quarterly_IS_Winners_SqrtLiq"] = {**p_is, "rebal_days": 60}

    # Core-Satellite blends (60% TAIEX TRI + 40% Satellite, rebalanced quarterly -> tiny blend rebalance drag ~0.05%/yr)
    cs_ew = 0.60 * tri_daily + 0.40 * p3["daily_ret"].reindex(tri_daily.index).fillna(0.0)
    sims["P7_CoreSat_60TRI_40EW_Def"] = {"daily_ret": cs_ew, "avg_one_way_turn": 0.40 * p3["avg_one_way_turn"], "rebal_days": 60}

    cs_sq = 0.60 * tri_daily + 0.40 * p4["daily_ret"].reindex(tri_daily.index).fillna(0.0)
    sims["P8_CoreSat_60TRI_40Sqrt_Def"] = {"daily_ret": cs_sq, "avg_one_way_turn": 0.40 * p4["avg_one_way_turn"], "rebal_days": 60}

    cs_is = 0.60 * tri_daily + 0.40 * p_is["daily_ret"].reindex(tri_daily.index).fillna(0.0)
    sims["P9_CoreSat_60TRI_40IS_Sqrt"] = {"daily_ret": cs_is, "avg_one_way_turn": 0.40 * p_is["avg_one_way_turn"], "rebal_days": 60}

    # Stress tests: 1.0% RT cost (0.5% one-way) & Active-only (survivorship-biased) comparison on P4
    p4_hi_cost = simulate_portfolio(off_score, avoid_mask, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", one_way_cost=0.005, start_date=start_dt)
    sims["P4_Stress_1pctRT_Cost"] = {**p4_hi_cost, "rebal_days": 60}

    p4_act_only = simulate_portfolio(off_score, avoid_mask, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", start_date=start_dt, exclude_delisted=True)
    sims["P4_ActiveOnly_NoDelete"] = {**p4_act_only, "rebal_days": 60}

    results = []
    for name, sim in sims.items():
        results.append(portfolio_metrics(sim["daily_ret"], tri_daily, name, sim["avg_one_way_turn"], sim["rebal_days"]))

    print("\n=== Portfolio Summary (Full 2016-2026 vs OOS 2023-2026) ===")
    summary_rows = []
    for r in results:
        summary_rows.append({
            "Portfolio": r["name"],
            "CAGR%": r["full"].get("cagr"),
            "Sharpe": r["full"].get("sharpe"),
            "MDD%": r["full"].get("mdd"),
            "Calmar": r["full"].get("calmar"),
            "Beta": r["full"].get("beta"),
            "Alpha%": r["full"].get("alpha_ann"),
            "Alpha_t": r["full"].get("alpha_t"),
            "Turn%/yr": r["ann_turn_pct"],
            "OOS_CAGR%": r["oos"].get("cagr"),
            "OOS_Sharpe": r["oos"].get("sharpe"),
            "OOS_MDD%": r["oos"].get("mdd"),
        })
    sum_df = pd.DataFrame(summary_rows)
    print(sum_df.to_string(index=False))

    # Save JSON summary & markdown report
    out_json = os.path.join(ROOT, "results.json")
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(
            {
                "delisted_codes_restored": len(data["delisted_only_codes"]),
                "survivorship_audit": surv_audit,
                "factors": fac_table.to_dict("records"),
                "is_winners_240d": is_winners[["factor", "dir", "t_is", "spread_is_pct"]].to_dict("records"),
                "portfolios": results,
            },
            f,
            ensure_ascii=False,
            indent=2,
            default=str,
        )
    print(f"\nSaved {out_json}", flush=True)


if __name__ == "__main__":
    main()
