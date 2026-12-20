"""Secondary portfolio architecture check using IS-verified 60d offensive + 240d defensive factors.

Transparently separated from the primary pre-committed test in run_study.py so the user
can compare both pre-committed and IS-selected factor portfolios side-by-side.
"""

from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

import run_study as rs


def main() -> None:
    data = rs.load_data()
    factors = rs.compute_factors(data)
    liquid = data["liquid"]

    def _rk(name: str, direction: int) -> pd.DataFrame:
        return (factors[name][0].where(liquid) * direction).rank(axis=1, pct=True)

    def _combine(frames: list[pd.DataFrame], min_valid: int = 3) -> pd.DataFrame:
        total = pd.DataFrame(0.0, index=data["sessions"], columns=data["cols"])
        cnt = pd.DataFrame(0, index=data["sessions"], columns=data["cols"])
        for f in frames:
            m = f.notna()
            total = total.add(f.fillna(0.0))
            cnt = cnt.add(m.astype(int))
        return total.div(cnt.where(cnt >= min_valid))

    # Strictly IS-verified (2015-2022 t_is >= 2.5) offensive blend (graceful across missing revenue/TDCC gaps):
    # vcp_breakout (60d t_is=3.61) + rev_12m_high_ratio (60d t_is=4.85)
    # + retail_crowd_4w_chg (60d t_is=5.05) + value_quality_composite (240d t_is=4.61)
    # + ch3_turnover_vol_20d (240d t_is=3.96)
    score_v2 = _combine(
        [
            _rk("vcp_breakout", +1),
            _rk("rev_12m_high_ratio", +1),
            _rk("retail_crowd_4w_chg", -1),
            _rk("value_quality_composite", +1),
            _rk("ch3_turnover_vol_20d", -1),
        ],
        min_valid=3,
    )

    # Also test a Balanced Offensive V3 (removes low-vol/ch3 from offensive rank so Beta doesn't collapse to 0.45):
    # vcp_breakout + rev_12m_high_ratio + retail_crowd_4w_chg + inst_order_imbalance_20d + value_quality_composite
    score_v3 = _combine(
        [
            _rk("vcp_breakout", +1),
            _rk("rev_12m_high_ratio", +1),
            _rk("retail_crowd_4w_chg", -1),
            _rk("inst_order_imbalance_20d", +1),
            _rk("value_quality_composite", +1),
        ],
        min_valid=3,
    )

    # Strictly IS-verified avoid filters (top-15%/bottom-15% extreme landmines only so we don't starve growth leaders)
    avoid_v2 = (
        (_rk("ivol_20d", +1) >= 0.85)
        | (_rk("margin_util_level", +1) >= 0.85)
        | (_rk("daytrade_ratio_20d", +1) >= 0.85)
        | (_rk("ref_overnight_mom_12_1", +1) >= 0.85)
        | (_rk("ref_rev_yoy_acc", +1) <= 0.15)
    )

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
    s_ew = rs.simulate_portfolio(score_v2, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="ew", start_date=start_dt)
    sims["V2_Quarterly_EW20_Buf_Def"] = {**s_ew, "rebal_days": 60}

    s_sq = rs.simulate_portfolio(score_v2, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", start_date=start_dt)
    sims["V2_Quarterly_SqrtLiq20_Buf_Def"] = {**s_sq, "rebal_days": 60}

    s_reg = rs.simulate_portfolio(score_v2, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", regime_scale=regime_scale, start_date=start_dt)
    sims["V2_Quarterly_SqrtLiq20_Regime"] = {**s_reg, "rebal_days": 60}

    s_sq_hi = rs.simulate_portfolio(score_v2, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", one_way_cost=0.005, start_date=start_dt)
    sims["V2_SqrtLiq_Stress_1pctRT"] = {**s_sq_hi, "rebal_days": 60}

    cs_60_40 = 0.60 * tri_daily + 0.40 * s_sq["daily_ret"].reindex(tri_daily.index).fillna(0.0)
    sims["V2_CoreSat_60TRI_40Sqrt"] = {"daily_ret": cs_60_40, "avg_one_way_turn": 0.40 * s_sq["avg_one_way_turn"], "rebal_days": 60}

    cs_50_50 = 0.50 * tri_daily + 0.50 * s_sq["daily_ret"].reindex(tri_daily.index).fillna(0.0)
    sims["V2_CoreSat_50TRI_50Sqrt"] = {"daily_ret": cs_50_50, "avg_one_way_turn": 0.50 * s_sq["avg_one_way_turn"], "rebal_days": 60}

    s_v3_ew = rs.simulate_portfolio(score_v3, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="ew", start_date=start_dt)
    sims["V3_Balanced_EW20_Buf_Def"] = {**s_v3_ew, "rebal_days": 60}

    s_v3_sq = rs.simulate_portfolio(score_v3, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", start_date=start_dt)
    sims["V3_Balanced_SqrtLiq20_Buf_Def"] = {**s_v3_sq, "rebal_days": 60}

    s_v3_reg = rs.simulate_portfolio(score_v3, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", regime_scale=regime_scale, start_date=start_dt)
    sims["V3_Balanced_SqrtLiq20_Regime"] = {**s_v3_reg, "rebal_days": 60}

    s_v3_hi = rs.simulate_portfolio(score_v3, avoid_v2, data, rebalance_days=60, top_n=20, buffer_rank=50, weighting="sqrt_liq", one_way_cost=0.005, start_date=start_dt)
    sims["V3_Balanced_Stress_1pctRT"] = {**s_v3_hi, "rebal_days": 60}

    cs_v3_60 = 0.60 * tri_daily + 0.40 * s_v3_sq["daily_ret"].reindex(tri_daily.index).fillna(0.0)
    sims["V3_CoreSat_60TRI_40Sqrt"] = {"daily_ret": cs_v3_60, "avg_one_way_turn": 0.40 * s_v3_sq["avg_one_way_turn"], "rebal_days": 60}

    cs_v3_50 = 0.50 * tri_daily + 0.50 * s_v3_sq["daily_ret"].reindex(tri_daily.index).fillna(0.0)
    sims["V3_CoreSat_50TRI_50Sqrt"] = {"daily_ret": cs_v3_50, "avg_one_way_turn": 0.50 * s_v3_sq["avg_one_way_turn"], "rebal_days": 60}

    results = [
        rs.portfolio_metrics(sim["daily_ret"], tri_daily, name, sim["avg_one_way_turn"], sim["rebal_days"])
        for name, sim in sims.items()
    ]
    rows = []
    for r in results:
        rows.append({
            "Portfolio": r["name"],
            "CAGR%": r["full"].get("cagr"),
            "Sharpe": r["full"].get("sharpe"),
            "MDD%": r["full"].get("mdd"),
            "Calmar": r["full"].get("calmar"),
            "Beta": r["full"].get("beta"),
            "Alpha%": r["full"].get("alpha_ann"),
            "Alpha_t": r["full"].get("alpha_t"),
            "Turn%/yr": r["ann_turn_pct"],
            "IS_CAGR%": r["is"].get("cagr"),
            "IS_Sharpe": r["is"].get("sharpe"),
            "OOS_CAGR%": r["oos"].get("cagr"),
            "OOS_Sharpe": r["oos"].get("sharpe"),
            "OOS_MDD%": r["oos"].get("mdd"),
        })
    print(pd.DataFrame(rows).to_string(index=False))

    out_path = os.path.join(rs.ROOT, "results_v2_followup.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2, default=str)
    print(f"Saved {out_path}")


if __name__ == "__main__":
    main()
