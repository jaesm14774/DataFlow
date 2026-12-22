"""Weekly revalidation of avoid / support conditions: same numbers as the study, slow to change status."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools" / "factor_lab"))

import run_quarterly_quality as quality  # noqa: E402
import run_study as study  # noqa: E402
from source_extension import condition_revalidation as cr  # noqa: E402
from source_extension import digest_context, rule_revalidation  # noqa: E402

TODAY = dt.date(2026, 12, 26)
CONDITIONS = {condition.key: condition for condition in cr.CONDITIONS}


# ---------------------------------------------------------------- same numbers as the study


def _market():
    """Synthetic market with delistings, price actions, locked limit-ups, losses and gaps."""

    rng = np.random.default_rng(5)
    days = pd.bdate_range("2014-11-03", "2024-03-29")
    codes = [f"{1101 + i}" for i in range(44)]
    steps = rng.normal(0.0003, 0.02, (len(days), len(codes)))
    steps[rng.random(steps.shape) < 0.002] = 0.0995
    close = 50 * np.exp(np.cumsum(np.log1p(steps), axis=0))
    price = pd.DataFrame({
        "d": np.repeat(days, len(codes)), "code": np.tile(codes, len(days)), "c": close.ravel(),
        "v": rng.lognormal(8.2, 0.6, close.size)})
    price["o"] = price["c"]
    locked = np.vstack([np.zeros(len(codes), bool), steps[1:] > 0.099]).ravel()
    price["h"], price["l"] = price["c"] * np.where(locked, 1, 1.01), price["c"] * np.where(locked, 1, 0.99)
    price.loc[price["code"].isin(codes[:3]), "v"] /= 50  # never liquid
    gone = {codes[10]: "2019-05-10", codes[20]: "2022-08-05", codes[30]: "2023-02-10"}
    price = price[price["d"] <= price["code"].map(gone).fillna("2030-01-01").astype("datetime64[ns]")]

    valuation = price[["d", "code"]].assign(
        pe=rng.uniform(5, 40, len(price)), pb=rng.uniform(0.5, 6, len(price)), dy=1.0)
    valuation.loc[rng.random(len(valuation)) < 0.1, "pe"] = np.nan
    months = pd.date_range("2014-01-01", "2024-02-01", freq="MS")
    revenue = pd.DataFrame({"code": np.repeat(codes, len(months)), "d": np.tile(months, len(codes))})
    revenue["rev"] = rng.integers(50, 150, len(revenue)).astype(float)
    revenue["yoy"] = rng.normal(5, 20, len(revenue))
    revenue["mom"] = revenue["cum_yoy"] = 0.0
    revenue = revenue[rng.random(len(revenue)) > 0.03]
    actions = pd.DataFrame({
        "d": rng.choice(days, 150), "code": rng.choice(codes, 150), "factor": rng.uniform(0.85, 1.4, 150)})
    industry = pd.Series(["半導體業"] * 18 + ["水泥工業"] * 16 + ["金融保險業"] * 10, index=codes)

    def split(frame):
        archived = frame["code"].isin(gone)
        return frame[~archived], frame[archived]

    blank = pd.DataFrame({"d": days[:1], "code": codes[:1], "dt_shares": 1.0, "mu": 1.0,
                          "fb": 1.0, "fs": 1.0, "tb": 1.0, "ts": 1.0})
    holder = pd.DataFrame({"資料日期": ["20200103"], "證券代號": codes[:1], "總股東人數": [1.0],
                           "平均張數/人": [1.0], ">400張大股東持有百分比": [1.0]})
    files = {"corp_actions": actions, "tri": pd.DataFrame({"d": days, "tri": 1.0}), "holder": holder, "del_holder": holder}
    for name in ("daytrade", "margin_util", "inst_gross", "del_daytrade", "del_margin", "del_inst"):
        files[name] = blank
    for name, frame in (("px", price), ("val", valuation), ("revenue", revenue)):
        files[name], files[f"del_{name}"] = split(frame)
    return files, industry


@pytest.fixture(scope="module")
def both():
    files, industry = _market()
    patch = pytest.MonkeyPatch()
    patch.setattr(study.pd, "read_parquet", lambda path: files[Path(path).stem].copy())
    data = study.load_data()
    patch.undo()

    def joined(name, columns):
        return pd.concat([files[name], files[f"del_{name}"]], ignore_index=True).rename(columns=columns)

    calls = pd.DataFrame({"date": pd.to_datetime(["2020-03-04"]), "code": ["1110"]})
    panels = cr.build_panels({
        "price": joined("px", {"d": "date", "h": "high", "l": "low", "c": "close", "v": "vol"}),
        "valuation": joined("val", {"d": "date"}),
        "revenue": joined("revenue", {"d": "date", "rev": "revenue"}),
        "industry": industry.rename_axis("code").reset_index(name="industry"),
        "calls": calls,
    }, files["corp_actions"].rename(columns={"d": "date", "factor": "adj_factor"}))
    return data, industry, panels


def test_returns_match_the_study_including_delisted_and_adjusted_prices(both):
    data, _, panels = both
    expected = study.compute_forward_returns(data)
    for horizon in (60, 240):
        pd.testing.assert_frame_equal(panels["forward"][horizon], expected[horizon], check_names=False, check_freq=False)
    pd.testing.assert_frame_equal(panels["liquid"], data["liquid"], check_names=False, check_freq=False)
    # A stock that stopped trading while held still has a return, from its last price.
    last = data["close"]["1111"].last_valid_index()
    before = data["sessions"][data["sessions"].get_loc(last) - 10]
    assert pd.notna(panels["forward"][60].loc[before, "1111"])
    assert data["locked_lu"].to_numpy().any() and len(data["delisted_only_codes"]) == 3


def test_evidence_matches_the_study(both, monkeypatch):
    data, industry, panels = both
    monkeypatch.setattr(quality, "PLACEBO_SHUFFLES", 12)
    monkeypatch.setattr(cr, "PLACEBO_SHUFFLES", 12)
    fwd = study.compute_forward_returns(data)
    replication = quality.replicate_with_daily_valuation(data, industry, fwd)
    premium = next(r for r in replication["results"] if r["factor"] == "premium_daily" and r["horizon"] == 240)
    placebo = replication["checks"]["premium_daily_240"]["placebo"]
    found = cr.measure(panels, CONDITIONS["premium_unsupported"])
    assert round(found["excess_pct"], 2) == premium["avoid_full"]
    assert round(found["t_nw"], 2) == premium["avoid_t"]
    assert round(found["excess_before_split_pct"], 2) == premium["avoid_is"]
    assert round(found["excess_since_split_pct"], 2) == premium["avoid_oos"]
    assert round(found["placebo_t"], 2) == placebo["avoid_t"]
    assert round(found["placebo_p"], 4) == placebo["avoid_p"]

    factors = {name: (data[name], +1, "Revenue") for name in ("rev_12m_high_ratio", "rev_yoy_acc")}
    table = study.evaluate_factors(data, factors, fwd).set_index(["factor", "horizon"])
    for key, column in (("revenue_far_from_high", "q1"), ("revenue_near_high", "q5"), ("revenue_slowdown", "q1")):
        row = table.loc[(CONDITIONS[key].panel, 60)]
        found = cr.measure(panels, CONDITIONS[key])
        assert round(found["excess_pct"], 2) == row[f"{column}_excess_pct"]
        assert round(found["t_nw"], 2) == row[f"{column}_t"]
        assert found["signal_to"].year == 2024 and found["years_total"] == 9  # 2024 has too few dates to count


def test_random_relabelling_does_not_reward_a_condition_without_content(both, monkeypatch):
    _, _, panels = both
    monkeypatch.setattr(cr, "PLACEBO_SHUFFLES", 40)
    evidence = cr.measure(panels, CONDITIONS["revenue_slowdown"])
    assert evidence["placebo_p"] > cr.JOIN_P and not cr.passes_gate(evidence)
    # The same stocks flagged because of their future return must stand out.
    returns = panels["forward"][60]
    known = {**panels, "rev_yoy_acc": returns + np.random.default_rng(1).normal(0, 40, returns.shape)}
    assert cr.measure(known, CONDITIONS["revenue_slowdown"])["placebo_p"] == pytest.approx(1 / 41)


def test_a_call_counts_from_the_weekend_it_becomes_visible():
    sessions = pd.bdate_range("2026-06-01", "2026-08-28")
    universe = pd.DataFrame(True, index=sessions, columns=["1101", "1102"])
    universe["1102"] = False
    calls = pd.DataFrame([
        ("2026-06-03", "1101"),  # Wednesday: visible on Saturday the 6th
        ("2026-06-18", "1101"),  # within 20 sessions of the previous one
        ("2026-07-09", "1101"),  # Thursday: three days later is Sunday, so Saturday the 18th
        ("2026-06-03", "1102"),  # not liquid
        ("2026-08-27", "1101"),  # not visible before the data ends
        ("2026-06-03", "9999"),
    ], columns=["date", "code"]).assign(date=lambda f: pd.to_datetime(f["date"]))
    panel = cr._call_panel(calls, universe)
    assert [day.strftime("%m-%d") for day in panel.index[panel["1101"].notna()]] == ["06-05", "07-17"]
    assert panel["1102"].isna().all()


# ---------------------------------------------------------------- status


def _evidence(excess=-2.0, p=0.005, direction=-1, late=None, years=(10, 11), t=None):
    return {"excess_pct": excess, "placebo_p": p, "direction": direction, "t_nw": t if t is not None else excess * 2,
            "excess_before_split_pct": excess, "excess_since_split_pct": excess if late is None else late,
            "years_agree": years[0], "years_total": years[1]}


def _weeks(state, evidence, start, count, sessions_per_week=5):
    for week in range(count):
        day = start + dt.timedelta(days=7 * week)
        failing = (day - state.failing_since).days // 7 * sessions_per_week if state and state.failing_since else 0
        state = cr.decide(state, evidence, day, failing)
    return state, day


def test_a_bad_quarter_or_a_weak_recent_window_never_suspends_a_condition():
    state = cr.decide(None, _evidence(), TODAY, 0)
    assert (state.status, state.failing_since) == (cr.LISTED, None)
    weak_lately = _evidence(late=+1.5, years=(5, 11))
    state, _ = _weeks(state, weak_lately, TODAY, 60)
    assert (state.status, state.failing_since) == (cr.LISTED, None)
    state, day = _weeks(state, _evidence(p=0.2), TODAY + dt.timedelta(days=420), 12)
    assert state.status == cr.LISTED and state.failing_since == TODAY + dt.timedelta(days=420)
    # One sound evaluation resets the clock.
    state = cr.decide(state, _evidence(p=0.04), day + dt.timedelta(days=7), 60)
    assert (state.status, state.failing_since) == (cr.LISTED, None)


@pytest.mark.parametrize("bad", [_evidence(p=0.06), _evidence(excess=+0.5)])
def test_a_condition_that_keeps_failing_is_suspended_not_inverted(bad):
    state, _ = _weeks(cr.decide(None, _evidence(), TODAY, 0), bad, TODAY, 13)
    assert state.status == cr.LISTED
    state, day = _weeks(state, bad, TODAY + dt.timedelta(days=91), 1)
    assert (state.status, state.status_since) == (cr.SUSPENDED, day)
    assert {c.key: c.direction for c in cr.CONDITIONS} == {
        "revenue_slowdown": -1, "revenue_far_from_high": -1, "revenue_near_high": 1,
        "premium_unsupported": -1, "after_earnings_call": -1}


def test_repeating_the_same_data_does_not_suspend():
    state = cr.State(cr.LISTED, TODAY, TODAY, "")
    assert cr.decide(state, _evidence(p=0.5), TODAY + dt.timedelta(days=400), 59).status == cr.LISTED


def test_return_needs_the_full_gate_and_time():
    state = cr.State(cr.SUSPENDED, TODAY, TODAY, "")
    later = TODAY + dt.timedelta(days=90)
    assert cr.decide(state, _evidence(), later - dt.timedelta(days=1), 0).status == cr.SUSPENDED
    for weak in (_evidence(p=0.02), _evidence(late=0.1), _evidence(years=(7, 11)), _evidence(t=-1.9)):
        assert cr.decide(state, weak, later, 0).status == cr.SUSPENDED
    assert cr.decide(state, _evidence(), later, 0) == cr.State(
        cr.LISTED, later, None, "停列滿最短期間，且長期證據通過完整門檻")


def _history_row(key, evaluated_on, signal_to, dates=100, failing_since=None):
    return {"condition_key": key, "evaluated_on": evaluated_on, "signal_to": signal_to, "signal_dates": dates,
            "status": cr.LISTED, "status_since": dt.date(2026, 1, 3), "failing_since": failing_since, "reason": ""}


def _evaluate(monkeypatch, history, dates=100, p=0.5):
    measured = {**_evidence(p=p), "signal_from": dt.date(2015, 1, 5), "signal_to": dt.date(2026, 9, 24), "signal_dates": dates}
    monkeypatch.setattr(cr, "measure", lambda _panels, condition: {**measured, "direction": condition.direction})
    return cr.evaluate({"sessions": pd.bdate_range("2015-01-01", "2026-12-24")}, history, TODAY)


def test_evaluation_counts_sessions_since_the_first_failing_run(monkeypatch):
    first = TODAY - dt.timedelta(days=98)
    for matured_from, status in ((dt.date(2026, 6, 15), cr.SUSPENDED), (dt.date(2026, 9, 1), cr.LISTED)):
        history = [_history_row(c.key, day, matured_from, failing_since=first)
                   for day in (first, TODAY - dt.timedelta(days=7)) for c in cr.CONDITIONS]
        rows = _evaluate(monkeypatch, history)
        assert {row["status"] for row in rows} == {status}
        assert all(row["failing_since"] == first and row["data_through"] == dt.date(2026, 12, 24) for row in rows)


def test_a_history_that_became_shorter_is_an_error(monkeypatch):
    history = [_history_row(c.key, TODAY - dt.timedelta(days=7), dt.date(2026, 9, 17)) for c in cr.CONDITIONS]
    with pytest.raises(ValueError, match="went missing"):
        _evaluate(monkeypatch, history, dates=90)


# ---------------------------------------------------------------- corporate actions


def _twse(rows, stat="OK"):
    return {"stat": stat, "fields": ["資料日期", "股票代號", "股票名稱", "除權息前收盤價", "除權息參考價"], "data": rows}


def test_actions_are_read_by_field_name_and_only_for_ordinary_stocks():
    row = ["113年07月01日", "2330", "台積電", "1,000.00", "996.00"]
    parsed = cr.parse_actions("twse_exright", 2024, _twse([row, ["113年07月01日", "00939", "x", "20", "19"]]), 2026)
    assert parsed == [(dt.date(2024, 7, 1), "2330", 1000.0, 996.0)]
    fields = ["除權息參考價", "代號", "除權息日期", "除權息前收盤價"]
    tpex = {"tables": [{"totalCount": 1, "fields": fields, "data": [["9", "6488", "113/07/01", "10"]]}]}
    assert cr.parse_actions("tpex_exright", 2024, tpex, 2026) == [(dt.date(2024, 7, 1), "6488", 10.0, 9.0)]


@pytest.mark.parametrize("feed, payload", [
    ("twse_exright", _twse([], "很抱歉，沒有符合條件的資料!")),
    ("twse_exright", _twse([], "查詢過於頻繁")),
    ("twse_exright", _twse([["112年07月01日", "2330", "x", "10", "9"]])),
    ("twse_exright", {**_twse([["113年07月01日", "2330", "x", "10", "9"]]), "fields": ["a", "b", "c", "d", "e"]}),
    ("tpex_exright", {"tables": [{"totalCount": 9, "fields": ["除權息日期", "代號", "除權息前收盤價", "除權息參考價"],
                                  "data": [["113/07/01", "6488", "10", "9"]]}]}),
    ("tpex_exright", {}),
])
def test_an_incomplete_past_year_is_an_error(feed, payload):
    with pytest.raises(ValueError):
        cr.parse_actions(feed, 2024, payload, 2026)


def test_the_current_year_may_still_be_empty():
    assert cr.parse_actions("twse_exright", 2027, _twse([], "很抱歉，沒有符合條件的資料!"), 2027) == []


class _ActionStore:
    def __init__(self, stored):
        self.stored, self.written, self.committed = stored, [], []

    def execute(self, sql, params=()):
        pass

    def fetchall(self):
        return self.stored

    def executemany(self, _sql, rows):
        self.written += [(row[0], row[1].year) for row in rows]

    def commit(self):
        self.committed = list(self.written)


def test_backfill_skips_stored_years_and_keeps_progress_when_a_download_fails(monkeypatch):
    monkeypatch.setattr(cr, "ACTION_PAUSE_SECONDS", 0)
    years = {feed: range(spec[-1], 2027) for feed, spec in cr.ACTION_FEEDS.items()}
    stored = [(feed, year) for feed in years for year in years[feed] if (feed, year) != ("tpex_reduction", 2015)]
    store = _ActionStore(stored)
    monkeypatch.setattr(cr, "fetch_actions", lambda feed, year, _now: [(dt.date(year, 7, 1), "2330", 10.0, 9.0)])
    cr.refresh_actions(store, store, TODAY)
    assert store.committed == [
        (feed, year) for feed in years for year in ([2015] if feed == "tpex_reduction" else []) + [2025, 2026]]

    def fail_later(feed, year, _now):
        if feed == "tpex_exright":
            raise ValueError("layout changed")
        return [(dt.date(year, 7, 1), "2330", 10.0, 9.0)]

    store = _ActionStore([])
    monkeypatch.setattr(cr, "fetch_actions", fail_later)
    with pytest.raises(ValueError):
        cr.refresh_actions(store, store, TODAY)
    assert {feed for feed, _ in store.committed} == {"twse_exright", "twse_reduction"}


# ---------------------------------------------------------------- storage


class _Cursor:
    def __init__(self, rows=(), error=None):
        self.rows, self.error, self.queries = list(rows), error, []

    def execute(self, sql, params=()):
        self.queries.append(sql % tuple("'x'" for _ in params))  # catches a bare %
        if self.error:
            raise self.error

    def fetchall(self):
        return self.rows


def test_latest_evaluation_wins_and_a_missing_table_means_unknown():
    def row(day, status):
        return tuple({"condition_key": "premium_unsupported", "evaluated_on": day, "status": status}.get(c) for c in cr._COLUMNS)

    rows = [row(dt.date(2026, 12, 19), cr.LISTED), row(TODAY, cr.SUSPENDED)]
    assert cr.load_latest(_Cursor(rows))["premium_unsupported"]["status"] == cr.SUSPENDED
    assert cr.load_latest(_Cursor(error=RuntimeError(1146, "Table doesn't exist"))) == {}
    with pytest.raises(RuntimeError):
        cr.load_latest(_Cursor(error=RuntimeError(2013, "Lost connection")))


def test_every_input_includes_its_archive_of_delisted_stocks():
    class Stock(_Cursor):
        def fetchall(self):
            width = self.queries[-1].split("FROM")[0].count(",") + 1
            return [(dt.date(2026, 1, 5), "2330", *[1.0] * (width - 2))] if width > 2 or "資料日期" in self.queries[-1] \
                else [("2330", "半導體業")]

    cursor = Stock()
    inputs = cr.load_inputs(cursor, TODAY)
    for table in ("個股成交資訊", "個股基本指標", "月營收資訊", "全證券代碼相關資料表", "法說會"):
        active = sum(f"FROM `{table}`" in query for query in cursor.queries)
        assert active and active == sum(f"FROM `delete_{table}`" in query for query in cursor.queries)
    assert list(inputs["price"].columns) == ["date", "code", "high", "low", "close", "vol"]
    assert inputs["industry"].iloc[0].tolist() == ["2330", "半導體業"]


class _Connection:
    def __init__(self):
        self.commits = self.closed = 0

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed += 1

    dispose = close


@pytest.mark.parametrize("broken", ["refresh_actions", "load_inputs", "evaluate", "stale"])
def test_a_failed_run_stores_nothing(monkeypatch, broken):
    def fail(*_args):
        raise ValueError(broken)

    stored, ledger, stock = [], _Connection(), _Connection()
    monkeypatch.setattr(cr, "_open_connection", lambda: (ledger, _Cursor(), ledger))
    monkeypatch.setattr(cr, "get_sql_from_config", lambda _name: (stock, _Cursor(), stock))
    monkeypatch.setattr(cr, "ensure_tables", lambda _cursor: None)
    monkeypatch.setattr(cr, "load_actions", lambda _cursor: None)
    sessions = pd.bdate_range("2026-01-01", "2026-11-30" if broken == "stale" else "2026-12-25")
    monkeypatch.setattr(cr, "build_panels", lambda *_args: {"sessions": sessions})
    for name in ("refresh_actions", "load_inputs", "evaluate"):
        monkeypatch.setattr(cr, name, fail if name == broken else lambda *_args: [])
    monkeypatch.setattr(cr, "_store", lambda _cursor, row: stored.append(row))
    with pytest.raises(ValueError, match="stale" if broken == "stale" else broken):
        cr.run_weekly_condition_revalidation(TODAY)
    assert stored == [] and ledger.closed == 2


def test_condition_tables_stay_out_of_the_push_rules():
    assert len(cr.CONDITION_TABLE_STATEMENTS) == 2
    assert not set(cr.CONDITION_TABLE_STATEMENTS) & set(rule_revalidation.RULE_TABLE_STATEMENTS)
    source = Path(cr.__file__).read_text(encoding="utf-8")
    assert "discord" not in source.lower() and "INSERT INTO validated_rule" not in source


# ---------------------------------------------------------------- daily digest


class _DigestCursor:
    """Ledger and stock database in one; ``evaluation`` holds column values, None or an exception."""

    def __init__(self, evaluation):
        self.evaluation = evaluation

    def execute(self, sql, params=()):
        self.sql = sql
        if "validated_condition_evaluation" in sql and isinstance(self.evaluation, Exception):
            raise self.evaluation

    def fetchall(self):
        if "validated_condition_evaluation" in self.sql:
            row = self.evaluation and {"condition_key": "after_earnings_call", **self.evaluation}
            return [tuple(row.get(column) for column in cr._COLUMNS)] if row else []
        if "trading_attention_notice" in self.sql:
            return [("2330", "trading_attention_notice", dt.date(2026, 12, 21))]
        return [("2330",)] if "FROM 法說會" in self.sql else []


def _digest_tags(evaluation, **kwargs):
    cursor = _DigestCursor(evaluation)
    return digest_context.build_stock_risk_context(cursor, cursor, ["2330"], dt.date(2026, 12, 28), **kwargs)["2330"]


def _call_row(**changes):
    return {"status": "listed", "failing_since": None, "horizon_sessions": 20, "excess_pct": -0.94,
            "data_through": dt.date(2026, 12, 25), **changes}


def test_digest_quotes_the_latest_evaluation_of_the_earnings_call_condition():
    assert _digest_tags(_call_row()) == [
        "近期注意股", "近期法說會後(長期20日落後0.9%，至12/25)"]
    # Still listed while the clock runs, so a changed sign has to be visible.
    failing = _digest_tags(_call_row(excess_pct=0.31, failing_since=dt.date(2026, 11, 7)))[1]
    assert failing == "近期法說會後(長期20日領先0.3%，至12/25，觀察中)"


@pytest.mark.parametrize("evaluation", [
    None, _call_row(status="suspended"), Exception(1146, "table does not exist"), RuntimeError("connection lost")])
def test_digest_gives_no_call_warning_without_valid_evidence(evaluation):
    assert _digest_tags(evaluation) == ["近期注意股"]


def test_a_failed_evaluation_lookup_raises_for_strict_callers():
    with pytest.raises(RuntimeError):
        _digest_tags(RuntimeError("connection lost"), strict=True)
