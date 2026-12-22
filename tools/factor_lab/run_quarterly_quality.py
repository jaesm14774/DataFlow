"""Do quarterly margins, profitability and peer-relative valuation predict Taiwan stock returns?

The growth / quality / short screens in anthropics/financial-services (``idea-generation`` and
``comps-analysis``) rest on expanding margins, high ROE, low leverage and an unjustified valuation
premium over peers. This script asks whether those screens would have worked here before any of
them is allowed to influence a message.

Pre-registration (written on 2026-12-22, before any result was computed)
-----------------------------------------------------------------------
Universe, returns and statistics are those of ``run_study`` (prices including delisted stocks,
total return, entry at t+1 close, 20d median turnover >= NT$50M, IS 2015-2022, OOS 2023-2026).
Only general-industry statements are used: banks and insurers have no gross margin and other
filing deadlines. A quarter becomes usable the day after its statutory deadline.

    factor               sign  definition
    op_margin_chg_yoy     +    single-quarter operating margin minus the same quarter last year
    gross_margin_chg_yoy  +    same for gross margin
    earnings_surprise     +    (EPS_q - EPS_q-4) / std of the previous 8 such differences
    roe_ttm               +    4-quarter parent net income / parent equity
    gross_profit_assets   +    4-quarter gross profit / total assets
    leverage_chg_yoy      -    liabilities / assets minus the same quarter last year
    pb_vs_industry        -    percentile of P/B within the industry (expensive = high)
    premium_unjustified   -    P/B percentile minus ROE percentile within the industry

Horizons 60 and 240 sessions, i.e. 16 tests corrected together (Benjamini-Hochberg).

    spread gate  q <= 0.05, IS and OOS spread both in the registered direction with t >= 2,
                 and at least 70% of the years positive
    avoid gate   worst quintile below the universe with t <= -2 over the full sample, and
                 below it in both IS and OOS with q <= 0.05 for the 16 avoid tests
    increment    a factor that passes is re-tested inside terciles of ``rev_12m_high_ratio``,
                 the strongest known revenue factor, because margins and revenue move together

Amendment (2026-12-22, after a dry run on shuffled company codes and before any result that uses
quarterly statements)

    placebo gate   Shuffled codes should pass nothing, yet one factor passed the avoid gate with
                   t = -4.6: overlapping 240-session returns make Newey-West t values too large.
                   Whatever passes above must also beat 200 shuffles of the company labels with an
                   empirical one-sided p <= 0.01. The two revenue conditions already used in the
                   weekly holdings review go through the same check as a benchmark.
    seen early     ``pb_vs_industry`` does not use quarterly statements, so the dry run showed its
                   real result (OOS t = 0.6 at 240 sessions). The new gate can only reject more.
    survivorship   MOPS no longer serves companies that have since been delisted, so statement
                   factors cover survivors only even though prices do not. ``survivorship`` in the
                   output counts what is missing.

2023-2026 has been looked at in earlier studies, so passing makes a factor a candidate for a
forward shadow or an annotation. It does not make it a rule.

Replication (defined after ``premium_unjustified`` passed, before this check was computed)

    The statement data has two weaknesses the daily exchange valuation table does not: survivors
    only, and figures restated after the fact. P/B divided by P/E is ROE, so the same factor can be
    rebuilt from that table alone, with the values as published each day and delisted stocks
    included where their industry is known. A missing P/E next to a positive P/B is a loss and
    ranks as the lowest ROE. Financial companies stay out, as in the registered factor.

        premium_daily              the rebuilt factor; it has to pass the same avoid and placebo gates
        premium_daily_profitable   without loss makers, to see whether they alone carry the effect

Usage (after ``fetch_quarterly_financials.py`` and ``dump_extra.py industry``):
    python tools/factor_lab/run_quarterly_quality.py
    python tools/factor_lab/run_quarterly_quality.py --replicate   # only the replication
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os

import numpy as np
import pandas as pd

import run_study as study
from fetch_quarterly_financials import single_quarter

# Q3 is available from mid-November and is only superseded after 31 March (about 95 sessions).
MAX_CARRY_SESSIONS = 100
MIN_INDUSTRY_PEERS = 8
PLACEBO_SHUFFLES = 200
PLACEBO_P = 0.01
PLACEBO_STEP = 5  # every fifth session; overlapping returns carry almost no extra information
BENCHMARKS = (("rev_12m_high_ratio", 60), ("rev_yoy_acc", 60))
RESULT_PATH = os.path.join(study.ROOT, "results_quarterly_quality.json")
DIRECTIONS = {
    "op_margin_chg_yoy": +1,
    "gross_margin_chg_yoy": +1,
    "earnings_surprise": +1,
    "roe_ttm": +1,
    "gross_profit_assets": +1,
    "leverage_chg_yoy": -1,
    "pb_vs_industry": -1,
    "premium_unjustified": -1,
    # Replication only; not part of the 16 registered tests.
    "premium_daily": -1,
    "premium_daily_profitable": -1,
}


def quarterly_features(raw: pd.DataFrame) -> pd.DataFrame:
    """Per-company quarterly features; gaps in the quarter sequence stay NaN."""
    frame = single_quarter(raw[raw["general_industry"]])
    frame["t"] = frame["year"] * 4 + frame["quarter"]
    # A complete company x quarter grid makes shift(4) mean "same quarter last year" even when a
    # company skipped a filing.
    grid = pd.MultiIndex.from_product(
        [frame["code"].unique(), range(int(frame["t"].min()), int(frame["t"].max()) + 1)],
        names=["code", "t"],
    )
    frame = frame.set_index(["code", "t"]).reindex(grid)
    by_code = frame.groupby(level="code")

    revenue = frame["revenue_q"].where(frame["revenue_q"] > 0)
    frame["op_margin"] = (frame["operating_income_q"] / revenue).clip(-1, 1)
    frame["gross_margin"] = (frame["gross_profit_q"] / revenue).clip(-1, 1)
    leverage = frame["total_liabilities"] / frame["total_assets"].where(frame["total_assets"] > 0)
    frame["leverage"] = leverage
    for source, target in (
        ("op_margin", "op_margin_chg_yoy"),
        ("gross_margin", "gross_margin_chg_yoy"),
        ("leverage", "leverage_chg_yoy"),
        ("eps_q", "eps_chg_yoy"),
    ):
        frame[target] = frame[source] - by_code[source].shift(4)
    history = by_code["eps_chg_yoy"].transform(lambda s: s.shift(1).rolling(8, min_periods=6).std())
    frame["earnings_surprise"] = (frame["eps_chg_yoy"] / history.where(history > 0.01)).clip(-10, 10)

    ttm = {
        field: by_code[field].transform(lambda s: s.rolling(4, min_periods=4).sum())
        for field in ("parent_net_income_q", "gross_profit_q")
    }
    frame["roe_ttm"] = (
        ttm["parent_net_income_q"] / frame["parent_equity"].where(frame["parent_equity"] > 0)
    ).clip(-1, 1)
    frame["gross_profit_assets"] = ttm["gross_profit_q"] / frame["total_assets"].where(frame["total_assets"] > 0)
    return frame.reset_index()


def to_daily(features: pd.DataFrame, column: str, sessions: pd.Index, cols: pd.Index) -> pd.DataFrame:
    """Point-in-time daily panel: usable from the day after the statutory deadline."""
    usable = features[features["available_on"].notna() & features["code"].isin(cols)]
    wide = usable.assign(usable_on=usable["available_on"] + pd.Timedelta(days=1)).pivot(
        index="usable_on", columns="code", values=column
    )
    # inf marks "newest quarter exists but this company has no value": it stops an older quarter
    # from being carried past the next deadline.
    calendar = sessions.union(wide.index)
    values = wide.fillna(np.inf).reindex(index=calendar, columns=cols).ffill(limit=MAX_CARRY_SESSIONS)
    return values.replace(np.inf, np.nan).reindex(sessions)


def industry_percentile(panel: pd.DataFrame, industry: pd.Series) -> pd.DataFrame:
    """Percentile within the industry; groups below ``MIN_INDUSTRY_PEERS`` stay NaN."""
    out = pd.DataFrame(np.nan, index=panel.index, columns=panel.columns)
    for _, codes in industry.groupby(industry):
        members = [code for code in codes.index if code in panel.columns]
        if len(members) < MIN_INDUSTRY_PEERS:
            continue
        block = panel[members]
        out[members] = block.rank(axis=1, pct=True).where(block.notna().sum(axis=1) >= MIN_INDUSTRY_PEERS)
    return out


def build_factors(data: dict, features: pd.DataFrame, industry: pd.Series) -> dict[str, pd.DataFrame]:
    sessions, cols = data["sessions"], data["cols"]
    statement_columns = [name for name in DIRECTIONS if name in features.columns]
    factors = {name: to_daily(features, name, sessions, cols) for name in statement_columns}
    pb = data["pb"].where(data["pb"] > 0)
    # Peers are the liquid names of the day, matching the universe the factor is ranked in.
    liquid = data["liquid"]
    pb_pct = industry_percentile(pb.where(liquid), industry)
    roe_pct = industry_percentile(factors["roe_ttm"].where(liquid), industry)
    factors["pb_vs_industry"] = pb_pct
    factors["premium_unjustified"] = pb_pct - roe_pct
    return factors


def _excess(ret: pd.DataFrame, valid: pd.DataFrame, chosen: pd.DataFrame) -> pd.Series:
    return ret.where(chosen).mean(axis=1) - ret.where(valid).mean(axis=1)


def avoid_side(data: dict, factors: dict, fwd: dict) -> pd.DataFrame:
    """Worst-quintile excess split into IS and OOS (``run_study`` only reports the full sample)."""
    sessions = data["sessions"]
    rows = []
    for name, panel in factors.items():
        for horizon, ret in fwd.items():
            valid = data["liquid"] & panel.notna() & ret.notna()
            rank = (panel.where(valid) * DIRECTIONS[name]).rank(axis=1, pct=True)
            series = _excess(ret, valid, valid & (rank <= 0.20))
            full = series[sessions >= study.STUDY_START].dropna()
            t_full = study.newey_west_t(full.values, horizon)
            rows.append({
                "factor": name, "horizon": horizon,
                "avoid_full": round(float(full.mean()), 2), "avoid_t": round(t_full, 2),
                "avoid_is": round(float(full[full.index <= study.IS_END].mean()), 2),
                "avoid_oos": round(float(full[full.index >= study.OOS_START].mean()), 2),
                "avoid_years_neg": f"{int((full.groupby(full.index.year).mean() < 0).sum())}"
                                   f"/{full.index.year.nunique()}",
                "p": study.two_sided_p_from_t(t_full),
            })
    frame = pd.DataFrame(rows)
    frame["avoid_q"] = [round(q, 4) for q in study.bh_fdr(frame.pop("p").tolist())]
    return frame


def apply_gates(frame: pd.DataFrame) -> pd.DataFrame:
    years = frame["yrs_pos"].str.split("/", expand=True).astype(int)
    frame["spread_pass"] = (
        (frame["fdr_q"] <= 0.05) & (frame["t_is"] >= 2) & (frame["t_oos"] >= 2)
        & (years[0] / years[1] >= 0.70)
    )
    frame["avoid_pass"] = (
        (frame["avoid_q"] <= 0.05) & (frame["avoid_t"] <= -2)
        & (frame["avoid_is"] < 0) & (frame["avoid_oos"] < 0)
    )
    return frame


def increment_over_revenue(data: dict, panel: pd.DataFrame, direction: int, ret: pd.DataFrame, horizon: int) -> dict:
    """Spread and avoid excess measured inside revenue terciles, then averaged."""
    control = data["rev_12m_high_ratio"]
    valid = data["liquid"] & panel.notna() & ret.notna() & control.notna()
    tercile = control.where(valid).rank(axis=1, pct=True)
    spreads, avoids = [], []
    for low, high in ((0, 1 / 3), (1 / 3, 2 / 3), (2 / 3, 1.01)):
        inside = valid & (tercile > low) & (tercile <= high)
        rank = (panel.where(inside) * direction).rank(axis=1, pct=True)
        spreads.append(ret.where(inside & (rank >= 0.80)).mean(axis=1) - ret.where(inside & (rank <= 0.20)).mean(axis=1))
        avoids.append(_excess(ret, inside, inside & (rank <= 0.20)))
    mask = data["sessions"] >= study.STUDY_START
    spread = (sum(spreads) / 3)[mask].dropna()
    avoid = (sum(avoids) / 3)[mask].dropna()
    return {
        "spread": round(float(spread.mean()), 2),
        "spread_t": round(study.newey_west_t(spread.values, horizon), 2),
        "avoid": round(float(avoid.mean()), 2),
        "avoid_t": round(study.newey_west_t(avoid.values, horizon), 2),
    }


def _spread_and_avoid_t(panel: pd.DataFrame, ret: pd.DataFrame, liquid: pd.DataFrame, lag: int) -> tuple[float, float]:
    valid = liquid & panel.notna() & ret.notna()
    rank = panel.where(valid).rank(axis=1, pct=True)
    worst = ret.where(rank <= 0.20).mean(axis=1)
    spread = (ret.where(rank >= 0.80).mean(axis=1) - worst).dropna()
    avoid = (worst - ret.where(valid).mean(axis=1)).dropna()
    return study.newey_west_t(spread.values, lag), study.newey_west_t(avoid.values, lag)


def placebo_test(data: dict, panel: pd.DataFrame, direction: int, ret: pd.DataFrame, horizon: int) -> dict:
    """Compare the observed t values with those of randomly relabelled companies.

    Relabelling keeps how slowly the factor moves and how returns overlap, and removes only the
    link between a company's factor and its own return.
    """
    days = data["sessions"][data["sessions"] >= study.STUDY_START][::PLACEBO_STEP]
    liquid = data["liquid"].loc[days]
    oriented = panel.loc[days] * direction
    codes = oriented.columns[(oriented.notna() & liquid).any()]
    oriented, liquid, returns = oriented[codes], liquid[codes], ret.loc[days, codes]
    lag = horizon // PLACEBO_STEP
    observed = _spread_and_avoid_t(oriented, returns, liquid, lag)

    def shuffled(seed: int) -> tuple[float, float]:
        order = np.random.default_rng(seed).permutation(len(codes))
        relabelled = pd.DataFrame(oriented.to_numpy()[:, order], index=oriented.index, columns=codes)
        return _spread_and_avoid_t(relabelled, returns, liquid, lag)

    with ThreadPoolExecutor(max_workers=6) as pool:
        null = np.array(list(pool.map(shuffled, range(PLACEBO_SHUFFLES))))
    return {
        "spread_t": round(observed[0], 2), "avoid_t": round(observed[1], 2),
        "null_spread_t_p95": round(float(np.nanpercentile(null[:, 0], 95)), 2),
        "null_avoid_t_p05": round(float(np.nanpercentile(null[:, 1], 5)), 2),
        "spread_p": round((1 + int((null[:, 0] >= observed[0]).sum())) / (PLACEBO_SHUFFLES + 1), 4),
        "avoid_p": round((1 + int((null[:, 1] <= observed[1]).sum())) / (PLACEBO_SHUFFLES + 1), 4),
    }


def replicate_with_daily_valuation(data: dict, industry: pd.Series, fwd: dict) -> dict:
    """Rebuild ``premium_unjustified`` from published P/E and P/B and send it through every gate."""
    members = industry[industry != "金融保險業"]
    eligible = data["liquid"] & (data["pb"] > 0)
    eligible.loc[:, ~eligible.columns.isin(members.index)] = False
    pb = data["pb"].where(eligible)
    pe = data["pe"].where(eligible)
    loss = eligible & ~(pe > 0)
    roe = (pb / pe.where(pe > 0)).where(~loss, -1.0).where(eligible)
    factors = {}
    for name, keep in (("premium_daily", eligible), ("premium_daily_profitable", eligible & ~loss)):
        factors[name] = industry_percentile(pb.where(keep), members) - industry_percentile(roe.where(keep), members)
    result = study.evaluate_factors(data, {n: (f, -1, "Replication") for n, f in factors.items()}, fwd)
    result = apply_gates(result.drop(columns=["p_full", "group"]).merge(
        avoid_side(data, factors, fwd), on=["factor", "horizon"]))
    checks = {
        f"{name}_{horizon}": {
            "placebo": placebo_test(data, panel, -1, ret, horizon),
            "increment_over_revenue": increment_over_revenue(data, panel, -1, ret, horizon),
        }
        for name, panel in factors.items() for horizon, ret in fwd.items()
    }
    worst = factors["premium_daily"].rank(axis=1, pct=True) >= 0.80
    delisted = set(data["delisted_only_codes"])
    return {
        "delisted_with_industry": len(delisted & set(members.index)),
        "delisted_total": len(delisted),
        "median_names_per_day": int(factors["premium_daily"].notna().sum(axis=1).median()),
        "loss_share_of_worst_quintile": round(float((worst & loss).sum().sum() / worst.sum().sum()), 3),
        "results": result.to_dict("records"),
        "checks": checks,
    }


def survivorship_check(raw: pd.DataFrame, delisted: list[str]) -> dict:
    """Share of delisted stocks that MOPS still serves in the quarters they were trading."""
    seen = set(raw["code"])
    covered = [code for code in delisted if code in seen]
    return {"delisted_in_prices": len(delisted), "present_in_mops": len(covered),
            "missing": sorted(set(delisted) - seen)}


def load_industry() -> pd.Series:
    frame = pd.read_parquet(os.path.join(study.LAB_DATA, "industry.parquet"))
    return frame.drop_duplicates("code").set_index("code")["industry"].replace("", np.nan).dropna()


def replicate_only() -> None:
    data = study.load_data()
    outcome = replicate_with_daily_valuation(data, load_industry(), study.compute_forward_returns(data))
    with open(RESULT_PATH, encoding="utf-8") as handle:
        output = json.load(handle)
    output["replication"] = outcome
    with open(RESULT_PATH, "w", encoding="utf-8") as handle:
        json.dump(output, handle, ensure_ascii=False, indent=1, default=str)
    print(pd.DataFrame(outcome.pop("results")).to_string(index=False))
    print(json.dumps(outcome, ensure_ascii=False))


def main() -> None:
    raw = pd.read_parquet(os.path.join(study.LAB_DATA, "fin_q.parquet"))
    industry = load_industry()

    data = study.load_data()
    features = quarterly_features(raw)
    factors = build_factors(data, features, industry)
    fwd = study.compute_forward_returns(data)

    registered = {name: (panel, DIRECTIONS[name], "Quarterly") for name, panel in factors.items()}
    result = study.evaluate_factors(data, registered, fwd).drop(columns=["p_full", "group"])
    result = apply_gates(result.merge(avoid_side(data, factors, fwd), on=["factor", "horizon"]))

    passed = result[result["spread_pass"] | result["avoid_pass"]]
    increments = {
        f"{row.factor}_{row.horizon}": increment_over_revenue(
            data, factors[row.factor], DIRECTIONS[row.factor], fwd[row.horizon], row.horizon)
        for row in passed.itertuples()
    }
    placebo = {}
    for row in passed.itertuples():
        test = placebo_test(data, factors[row.factor], DIRECTIONS[row.factor], fwd[row.horizon], row.horizon)
        test["confirmed_spread"] = bool(row.spread_pass and test["spread_p"] <= PLACEBO_P)
        test["confirmed_avoid"] = bool(row.avoid_pass and test["avoid_p"] <= PLACEBO_P)
        placebo[f"{row.factor}_{row.horizon}"] = test
    benchmarks = {
        f"{name}_{horizon}": placebo_test(data, data[name], +1, fwd[horizon], horizon) for name, horizon in BENCHMARKS
    }
    output = {
        "quarters": int(raw.groupby(["year", "quarter"]).ngroups),
        "survivorship": survivorship_check(raw, data["delisted_only_codes"]),
        "median_names_per_day": {
            name: int((panel.notna() & data["liquid"])[data["sessions"] >= study.STUDY_START].sum(axis=1).median())
            for name, panel in factors.items()
        },
        "results": result.to_dict("records"),
        "increment_over_revenue": increments,
        "placebo": placebo,
        "placebo_benchmarks": benchmarks,
        "replication": replicate_with_daily_valuation(data, industry, fwd),
    }
    with open(RESULT_PATH, "w", encoding="utf-8") as handle:
        json.dump(output, handle, ensure_ascii=False, indent=1, default=str)
    with pd.option_context("display.width", 250, "display.max_columns", 40):
        print(result.to_string(index=False))
    print(json.dumps({k: v for k, v in output.items() if k != "results"}, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--replicate", action="store_true", help="run only the daily-valuation replication")
    replicate_only() if parser.parse_args().replicate else main()
