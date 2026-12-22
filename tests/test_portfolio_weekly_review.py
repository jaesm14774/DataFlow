"""Weekly holdings review: what may count as evidence, what must read as unknown, and delivery."""

from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

import portfolio_weekly_review as review
from source_extension import condition_revalidation, digest_context
from source_extension.validated_signals import DIGEST_BYTE_BUDGET, request_bytes

TODAY = dt.date(2026, 12, 27)


# ---------------------------------------------------------------- calendar


def test_reporting_deadlines_cover_revenue_and_quarterly_filings():
    january = review.reporting_deadlines(dt.date(2027, 1, 1), 14)
    assert january == [(dt.date(2027, 1, 10), "12 月營收公布期限")]
    may = dict(review.reporting_deadlines(dt.date(2027, 5, 5), 14))
    assert set(may) == {dt.date(2027, 5, 10), dt.date(2027, 5, 15)}
    assert "第一季財報" in may[dt.date(2027, 5, 15)]


class _ScriptedCursor:
    """Returns the prepared rows of each query in order."""

    def __init__(self, *results):
        self.results = list(results)

    def execute(self, sql, params=()):
        sql % tuple("'x'" for _ in params)  # the driver formats the same way: catches a bare %

    def fetchall(self):
        return self.results.pop(0)


def test_disposition_counts_until_its_end_date_not_its_notice_date():
    cursor = _ScriptedCursor([
        ("2330", '{"end_date": "2026-12-30"}'), ("2330", '{"end_date": "2026-12-04"}'),
        ("2454", '{"end_date": "2026-12-26"}'),
    ])
    active = review.load_dispositions(cursor, ["2330", "2454"], TODAY)
    assert active == {"2330": dt.date(2026, 12, 30)}
    # Announced long ago, so digest_context no longer tags it; it is still in force.
    assert review.evidence_flags(None, [], True, active["2330"])["notices"] == ["處置中(到 12/30)"]
    assert review.evidence_flags(None, ["處置股"])["notices"] == []


def test_calendar_merges_every_source_in_date_order():
    cursor = _ScriptedCursor(
        [("2454", dt.date(2027, 1, 5), '{"action": "息", "cash_dividend_per_share": 24.5}')],
        [("2330", dt.date(2027, 1, 8))],
    )
    dispositions = {"2330": dt.date(2026, 12, 30), "2454": dt.date(2027, 2, 1)}
    events = review.load_calendar(cursor, ["2330", "2454"], {"2330": "台積電", "2454": "聯發科"}, TODAY, dispositions)
    assert events == [
        (dt.date(2026, 12, 30), "2330 台積電：處置最後一天"),
        (dt.date(2027, 1, 5), "2454 聯發科：除息，現金股利 24.5 元"),
        (dt.date(2027, 1, 8), "2330 台積電：法說會"),
    ]


def test_unannounced_dividend_is_not_shown_as_zero():
    assert review._exright_text({"action": "息", "cash_dividend_per_share": None}) == "除息，金額尚未公布"
    assert review._exright_text({"action": "權"}) == "除權"


# ---------------------------------------------------------------- revenue


def _revenue_history(values: dict[str, list[float]], months: int = 12) -> pd.DataFrame:
    dates = pd.date_range("2025-12-01", periods=months, freq="MS")
    return pd.DataFrame(
        [{"code": code, "month": day, "revenue": value, "yoy": 10.0}
         for code, series in values.items() for day, value in zip(dates, series)]
    )


def test_revenue_rank_uses_all_companies_and_marks_a_missing_month_as_stale():
    values = {f"{1000 + i}": [100.0] * 11 + [float(10 * (i + 1))] for i in range(10)}
    history = _revenue_history(values)
    history = history[~((history["code"] == "1009") & (history["month"] == history["month"].max()))]
    rows = review.revenue_check(history, set(history["code"]))
    assert rows["1009"]["stale"] is True
    assert rows["1000"]["high_ratio"] == pytest.approx(0.1)
    assert rows["1000"]["high_percentile"] == pytest.approx(1 / 9)
    assert rows["1008"]["high_percentile"] == 1.0
    assert "還沒有本期資料" in review.revenue_line(rows["1009"])


def test_stocks_outside_the_tested_universe_get_no_percentile():
    history = _revenue_history({f"{1000 + i}": [100.0] * 11 + [50.0 + i] for i in range(6)})
    rows = review.revenue_check(history, {"1001", "1002"})
    assert "high_percentile" not in rows["1000"] and rows["1002"]["high_percentile"] == 1.0


def test_a_few_early_filers_do_not_make_everyone_else_overdue():
    history = _revenue_history({f"{1000 + i}": [100.0] * 12 for i in range(10)})
    early = pd.DataFrame([{"code": "1000", "month": pd.Timestamp("2026-12-01"), "revenue": 1.0, "yoy": -99.0}])
    rows = review.revenue_check(pd.concat([history, early], ignore_index=True), set(history["code"]))
    assert {row["month"] for row in rows.values()} == {pd.Timestamp("2026-11-01")}
    assert not any(row["stale"] for row in rows.values())


def test_short_revenue_history_gives_no_high_ratio():
    rows = review.revenue_check(_revenue_history({"1000": [100.0] * 5}, months=5), {"1000"})
    assert rows["1000"]["high_ratio"] is None
    assert "high_percentile" not in rows["1000"]


# ---------------------------------------------------------------- evidence


def test_exchange_notices_are_never_counted_as_tested_evidence():
    flags = review.evidence_flags(
        {"high_percentile": 0.9, "acceleration_percentile": 0.1},
        ["近期注意股", "近期法說會後（歷史20日多落後）", "營收年增顯著減速(-31pp)"])
    assert flags["against"] == ["近期法說會後（歷史20日多落後）", review.SLOWDOWN_TAG]
    assert flags["notices"] == ["近期注意股"]
    assert flags["for"] == [review.HIGH_REVENUE_TAG]


def test_financial_companies_get_no_revenue_evidence():
    flags = review.evidence_flags(
        {"high_percentile": 0.05, "acceleration_percentile": 0.05}, ["近期法說會後（x）"], False)
    assert flags == {"against": ["近期法說會後（x）"], "for": [], "notices": []}


def test_tags_from_digest_context_are_still_recognised():
    """A renamed tag would silently move from tested evidence to notices, or be listed twice."""

    stock = _ScriptedCursor(
        [("2330",)],
        [("2330", dt.date(2026, 11, 1), -30.0), ("2330", dt.date(2026, 10, 1), 10.0),
         ("2330", dt.date(2026, 9, 1), 10.0), ("2330", dt.date(2026, 8, 1), 10.0)],
    )
    ledger = _ScriptedCursor(
        [("2330", "trading_attention_notice", TODAY), ("2330", "trading_disposition", TODAY)],
        [tuple({"condition_key": key, **row}.get(column) for column in condition_revalidation._COLUMNS)
         for key, row in _evidence().items()])
    tags = digest_context.build_stock_risk_context(ledger, stock, ["2330"], TODAY, strict=True)["2330"]
    assert len(tags) == 4 and any(tag.startswith("營收年增顯著減速") for tag in tags)
    flags = review.evidence_flags(None, tags)
    assert flags["notices"] == ["近期注意股"]
    assert len(flags["against"]) == 1 and flags["against"][0].startswith(review.CALL_TAG)
    # The figures move every week; what one review compares with the previous one must not.
    assert review._flag_key(flags["against"][0]) == review.CALL_TAG


def test_failed_risk_lookup_raises_only_in_strict_mode():
    class Broken(_ScriptedCursor):
        def execute(self, sql, params=()):
            raise RuntimeError("table missing")

    assert digest_context.build_stock_risk_context(Broken(), Broken(), ["2330"], TODAY) == {}
    with pytest.raises(RuntimeError):
        digest_context.build_stock_risk_context(Broken(), Broken(), ["2330"], TODAY, strict=True)


def _state(against=(), notices=(), period="2026Q3", revenue_known=True, premium_known=True,
           unverified=(), suspended=(), slowdown_known=True):
    return {"against": list(against), "for": [], "notices": list(notices), "period": period,
            "revenue_known": revenue_known, "premium_known": premium_known, "slowdown_known": slowdown_known,
            "unverified": tuple(unverified), "suspended": tuple(suspended)}


def test_change_line_ignores_a_moving_date_and_reports_real_changes():
    before = _state([review.SLOWDOWN_TAG], [review._flag_key("處置中(到 12/30)")])
    assert review.change_line(
        _state([review.SLOWDOWN_TAG], [review._flag_key("處置中(到 1/8)")]), before) == "和上次比：沒有變化"
    line = review.change_line(_state(notices=["近期注意股"], period="2026Q4"), before)
    assert f"反面解除「{review.SLOWDOWN_TAG}」" in line and "新增官方警示「近期注意股」" in line
    assert "官方警示解除「處置中」" in line and "2026Q4 財報已更新" in line
    assert "第一次檢查" in review.change_line(before, None)


def test_missing_data_does_not_clear_a_finding():
    before = _state([review.SLOWDOWN_TAG, review.PREMIUM_TAG])
    unknown = _state(revenue_known=False, slowdown_known=False, premium_known=False)
    assert review.change_line(unknown, before) == "和上次比：沒有變化"
    assert review.change_line(_state(), before).count("反面解除") == 2


def test_a_finding_that_was_unknown_for_a_week_does_not_return_as_new():
    known = _state([review.SLOWDOWN_TAG, review.PREMIUM_TAG])
    known["for"] = [review.HIGH_REVENUE_TAG]
    unknown = _state(revenue_known=False, slowdown_known=False, premium_known=False)
    saved = review.state_to_save(unknown, known)
    assert unknown["against"] == []  # the card itself never shows an unchecked finding
    assert review.change_line(known, saved) == "和上次比：沒有變化"
    assert review.state_to_save(_state(), known)["against"] == []
    assert review.state_to_save(unknown, None)["against"] == []


def _evidence(status=None, **changes):
    """One weekly evaluation per condition; ``status`` overrides the status of single conditions."""

    rows = {}
    for condition in condition_revalidation.CONDITIONS:
        rows[condition.key] = {
            "status": (status or {}).get(condition.key, "listed"), "status_since": dt.date(2026, 12, 26),
            "failing_since": None, "evaluated_on": dt.date(2026, 12, 26), "data_through": dt.date(2026, 12, 25),
            "horizon_sessions": condition.horizon, "excess_pct": 1.6 * condition.direction, "years_agree": 9,
            "years_total": 11, "signal_to": dt.date(2026, 9, 15), "evidence_json": f'{{"direction": {condition.direction}, "excess_since_split_pct": -0.3}}',
            **changes}
    return rows


def test_every_registered_condition_has_a_tag():
    assert set(review.CONDITION_TAGS) == {condition.key for condition in condition_revalidation.CONDITIONS}


def test_only_listed_conditions_count_and_notices_stay():
    call = "近期法說會後（歷史20日多落後）"
    flags = review.evidence_flags({"high_percentile": 0.9, "acceleration_percentile": 0.1}, [call, "近期注意股"], True, None, 0.9)
    assert review.keep_listed(flags, review.split_conditions(_evidence())) == flags
    gone = review.split_conditions(_evidence({"after_earnings_call": "suspended", "revenue_near_high": "suspended"}))
    assert review.keep_listed(flags, gone) == {
        "against": [review.SLOWDOWN_TAG, review.PREMIUM_TAG], "for": [], "notices": ["近期注意股"]}
    assert review.keep_listed(flags, review.split_conditions({})) == {"against": [], "for": [], "notices": ["近期注意股"]}


def test_a_suspended_condition_is_not_reported_as_an_improvement():
    before = _state([review.SLOWDOWN_TAG])
    suspended = _state(suspended=[review.SLOWDOWN_TAG])
    assert review.change_line(suspended, before) == "和上次比：沒有變化"
    assert review.state_to_save(suspended, before)["against"] == []


def test_a_condition_without_evaluation_is_unknown_and_remembered():
    before = _state(["近期法說會後（歷史20日多落後）"])
    unverified = _state(unverified=[review.CALL_TAG])
    assert review.change_line(unverified, before) == "和上次比：沒有變化"
    saved = review.state_to_save(unverified, before)
    assert saved["against"] == before["against"] and "unverified" not in saved and "suspended" not in saved


def test_a_missing_growth_rate_is_not_reported_as_the_end_of_a_slowdown():
    before = _state([review.SLOWDOWN_TAG, review.LOW_REVENUE_TAG])
    now = _state(slowdown_known=False)
    assert review.change_line(now, before) == f"和上次比：反面解除「{review.LOW_REVENUE_TAG}」"
    assert review.state_to_save(now, before)["against"] == [review.SLOWDOWN_TAG]
    # The slowdown needs four growth rates, the 12-month position nine months: one can be known alone.
    young = _state(revenue_known=False)
    assert not review._is_unknown(review.SLOWDOWN_TAG, young) and review._is_unknown(review.LOW_REVENUE_TAG, young)


def test_a_side_names_the_conditions_without_an_evaluation():
    partial = _evidence()
    del partial["after_earnings_call"]
    conditions = review.split_conditions(partial)
    against = tuple(tag for tag in review.CONDITION_TAGS.values() if tag not in review.SUPPORT_TAGS)
    missing = f"；沒有驗證結果、不判讀：{review.CALL_TAG}"
    assert review.findings_text([], against, conditions, "沒有命中") == "沒有命中" + missing
    assert review.findings_text([review.PREMIUM_TAG], against, conditions, "沒有命中") == review.PREMIUM_TAG + missing
    assert review.findings_text([], review.SUPPORT_TAGS, conditions, "沒有命中") == "沒有命中"
    assert review.findings_text([], against, review.split_conditions({}), "沒有命中") == "沒有驗證結果，不判讀"
    everything = review.split_conditions(_evidence())
    assert review.findings_text([], against, everything, "沒有命中") == "沒有命中"


def test_a_side_names_the_conditions_that_cannot_be_judged_for_this_stock():
    against = tuple(tag for tag in review.CONDITION_TAGS.values() if tag not in review.SUPPORT_TAGS)
    everything = review.split_conditions(_evidence())
    unknown = (review.SLOWDOWN_TAG, review.LOW_REVENUE_TAG, review.HIGH_REVENUE_TAG)
    names = "；這檔不判讀：營收減速、營收離高點遠"
    assert review.findings_text([], against, everything, "沒有命中", unknown) == "沒有命中" + names
    assert review.findings_text([review.PREMIUM_TAG], against, everything, "沒有命中", unknown) == review.PREMIUM_TAG + names
    assert review.findings_text([], review.SUPPORT_TAGS, everything, "沒有命中", unknown) == "這檔不判讀"
    # A suspended condition is judged for nobody, so it is not named as missing for this stock.
    stopped = review.split_conditions(_evidence({"revenue_slowdown": "suspended"}))
    assert review.findings_text([], against, stopped, "沒有命中", unknown) == "沒有命中；這檔不判讀：營收離高點遠"
    no_support = review.split_conditions(_evidence({"revenue_near_high": "suspended"}))
    assert review.findings_text([], review.SUPPORT_TAGS, no_support, "沒有命中") == "條件已停列，不判讀"
    assert set(review.SHORT_NAMES) == set(review.CONDITION_TAGS.values())


def test_evidence_text_shows_the_real_dates_and_every_status():
    text = review.evidence_text(_evidence(), TODAY)
    assert "目前長期證據（截至 2026-12-25" in text and "停列" not in text and "沒有完成" not in text
    assert f"{review.SLOWDOWN_TAG}：之後 60 日比同期個股平均 -1.6%（2023 年起 -0.3%），11 年中 9 年落後，訊號到 2026-09-15" in text
    assert text.count("剛開完會的幾天沒有測過") == 1
    assert f"{review.HIGH_REVENUE_TAG}：之後 60 日比同期個股平均 +1.6%（2023 年起 -0.3%），11 年中 9 年領先" in text
    failing = review.evidence_text(_evidence(failing_since=dt.date(2026, 11, 7)), TODAY)
    assert "2026-11-07 起未達保留門檻" in failing
    stopped = review.evidence_text(_evidence({"premium_unsupported": "suspended"}), TODAY)
    assert f"{review.PREMIUM_TAG}：2026-12-26 起停列" in stopped
    partial = _evidence()
    del partial["after_earnings_call"]
    assert f"{review.CALL_TAG}：沒有驗證結果，不判讀" in review.evidence_text(partial, TODAY)
    late = review.evidence_text(_evidence(), TODAY + dt.timedelta(days=20))
    assert "上次重算是 2026-12-26" in late
    assert "不代表沒有反面證據" in review.evidence_text({}, TODAY)


# ---------------------------------------------------------------- statements


def _income(revenue, gross, operating, eps):
    return {"營業收入": revenue, "營業毛利（毛損）淨額": gross, "營業利益（損失）": operating, "基本每股盈餘（元）": eps}


Q3 = dt.date(2026, 9, 30)


def test_quarter_view_subtracts_the_previous_cumulative_period():
    view = review.quarter_view({
        dt.date(2026, 6, 30): _income("1,000", "400", "200", "2.0"),
        Q3: _income("1,600", "580", "260", "2.9"),
    })
    assert view["period"] == "2026Q3" and view["end"] == dt.date(2026, 9, 30)
    assert view["margins"] == {"gross": pytest.approx(30.0), "operating": pytest.approx(10.0)}
    assert view["base_label"] == "上半年" and view["base_margins"]["gross"] == pytest.approx(40.0)
    assert view["eps"] == pytest.approx(0.9)


def test_quarter_view_prefers_the_same_quarter_last_year():
    view = review.quarter_view({
        dt.date(2025, 3, 31): _income(100, 20, 5, 1),
        dt.date(2025, 12, 31): _income(500, 90, 30, 5),
        dt.date(2026, 3, 31): _income(200, 60, 30, 2),
    })
    assert view["base_label"] == "去年同季" and view["base_margins"]["gross"] == pytest.approx(20.0)


def test_cumulative_figures_are_never_shown_as_one_quarter():
    assert review.quarter_view({Q3: _income(1600, 580, 260, 2.9)}) is None
    assert review.statement_line(None, []) == "財報：沒有可拆成單季的資料"


def test_tie_out_blocks_numbers_that_disagree():
    view = review.quarter_view({
        dt.date(2026, 6, 30): _income(1000, 400, 200, 2), Q3: _income(1600, 580, 260, 2.9)})
    balance = {"資產總計": "5,000", "負債總計": "2,000", "權益總計": "3,000"}
    assert review.tie_out(view, balance, 1_590.0) == ([], True)
    assert review.tie_out(view, None, None) == ([], False)
    assert "未對帳" in review.statement_line(view, [], False)
    problems, checked = review.tie_out(view, {**balance, "權益總計": "2,500"}, 1_000.0)
    assert len(problems) == 2 and checked
    assert "不判讀" in review.statement_line(view, problems) and "%（" not in review.statement_line(view, problems)


# ---------------------------------------------------------------- valuation


def _snapshot(own_pe, own_pb, peers=10):
    rows = [("9999", "半導體業", own_pe, own_pb)]
    rows += [(f"{1000 + i}", "半導體業", 10.0 + i, 1.0 + i / 10) for i in range(peers)]
    rows += [("8000", "水泥工業", 500.0, 50.0)]
    return pd.DataFrame(rows, columns=["code", "industry", "pe", "pb"])


def test_peer_valuation_compares_within_the_industry_and_excludes_itself():
    result = review.peer_valuation(_snapshot(40.0, 4.0), "9999")
    assert result["pe"]["peers"] == 10 and result["pe"]["median"] == pytest.approx(14.5)
    assert result["pe"]["higher_than_pct"] == 100.0
    assert result["roe"]["value"] == pytest.approx(10.0)
    assert "比 100% 的同業貴" in review.valuation_line(result)


def test_premium_flags_expensive_stocks_without_the_profit_to_match():
    # P/B rises with the index. The last stock loses money, the one before earns a matching ROE.
    rows = [(f"{1000 + i}", "半導體業", 20.0, 1.0 + i) for i in range(9)] + [("2000", "半導體業", float("nan"), 11.0)]
    rows += [("2881", "金融保險業", float("nan"), 9.0), ("1101", "水泥工業", float("nan"), 9.0)]
    snapshot = pd.DataFrame(rows, columns=["code", "industry", "pe", "pb"])
    ranks = review.premium_percentiles(snapshot, set(snapshot["code"]))
    assert max(ranks, key=ranks.get) == "2000" and ranks["2000"] == 1.0
    assert "2881" not in ranks and "1101" not in ranks  # financials and industries that are too small
    assert review.premium_percentiles(snapshot, {"1000", "2000"}) == {}
    assert review.evidence_flags(None, [], True, None, 0.9)["against"] == [review.PREMIUM_TAG]
    cheap = review.evidence_flags(None, [], True, None, 0.05)
    assert cheap["against"] == [] and cheap["for"] == []


def test_liquid_universe_uses_the_median_and_needs_enough_sessions():
    days = [day.date() for day in pd.bdate_range(end="2026-12-25", periods=20)]
    rows = [(day, "2330", 1000, 100) for day in days]                                  # NT$100M a day
    rows += [(day, "2617", 28, 400) for day in days]                                   # NT$11M a day
    rows += [(day, "3000", 100, 400 if i else 1_000_000) for i, day in enumerate(days)]  # one spike
    rows += [(day, "4000", 1000, 100) for day in days[:10]]                            # too few sessions
    assert review.load_liquid_codes(_ScriptedCursor(rows), TODAY) == {"2330"}


def test_loss_makers_and_small_industries_are_not_ranked():
    loss = review.peer_valuation(_snapshot(float("nan"), 4.0), "9999")
    assert "pe" not in loss and "沒有本益比" in review.valuation_line(loss)
    small = review.peer_valuation(_snapshot(40.0, 4.0, peers=3), "9999")
    assert review.valuation_line(small) == "估值：同業家數不足，不比較"
    assert review.peer_valuation(_snapshot(40.0, 4.0), "0050") is None


def test_valuation_date_requires_both_markets():
    cursor = _ScriptedCursor([
        (dt.date(2026, 12, 25), "2330", "上市", "半導體業", "22", "8"),
        (dt.date(2026, 12, 24), "2330", "上市", "半導體業", "21", "0"),
        (dt.date(2026, 12, 24), "6488", "上櫃", "半導體業", "-3", "2"),
    ])
    day, frame = review.load_valuation(cursor, TODAY)
    assert day == dt.date(2026, 12, 24)
    assert frame["pe"].notna().tolist() == [True, False] and frame["pb"].notna().tolist() == [False, True]


# ---------------------------------------------------------------- message size and delivery


def test_price_heading_reports_missing_and_short_history():
    prices = pd.DataFrame({"date": pd.date_range("2026-12-21", periods=5), "code": "0050", "close": 93.0, "vol": 1.0})
    assert "股價資料未滿 20 日" in review._price_heading("0050", "元大台灣50", review.price_view(prices, "0050", TODAY))
    assert "可能已下市" in review._price_heading("6452", "6452", review.price_view(prices, "6452", TODAY))


class _Database:
    """Answers each query by the table or event it reads; ``valuation`` can be emptied."""

    def __init__(self, valuation=True, evidence=None):
        self.valuation = valuation
        self.evidence = _evidence() if evidence is None else evidence

    def execute(self, sql, params=()):
        sql % tuple("'x'" for _ in params)
        self.sql = sql

    def fetchall(self):
        sql = self.sql
        if "validated_condition_evaluation" in sql:
            return [tuple({"condition_key": key, **row}.get(column) for column in condition_revalidation._COLUMNS)
                    for key, row in self.evidence.items()]
        if "個股成交資訊" in sql:
            days = pd.bdate_range(end="2026-12-25", periods=25)
            return [(day.date(), code, 100.0 + i, 1_000_000) for i, day in enumerate(days) for code in ("2330", "0050")]
        if "個股基本指標" in sql:
            rows = [(dt.date(2026, 12, 25), f"{3000 + i}", "上櫃" if i % 2 else "上市", "半導體業", 10 + i, 2) for i in range(12)]
            return [*rows, (dt.date(2026, 12, 25), "2330", "上市", "半導體業", 30, 8)] if self.valuation else []
        if "月營收資訊" in sql:
            return []
        if "全證券代碼相關資料表" in sql:
            return [("2330", "半導體業")]
        if "`法說會_首見`" in sql or "corporate_action_preannouncement" in sql:
            return []
        if "SELECT DISTINCT 證券代號" in sql:
            return [("2330",)]
        if "quarterly_income_statement" in sql or "三大法人買賣" in sql:
            return []
        if "SELECT entity_id, event_type" in sql:
            return [("2330", "trading_attention_notice", TODAY)]
        if "trading_disposition" in sql:
            return []
        raise AssertionError(f"unexpected query: {sql}")


HOLDINGS = {"2330": "台積電", "0050": "元大台灣50"}


@pytest.mark.parametrize("valuation", [True, False])
def test_review_keeps_checking_a_stock_when_valuation_is_missing(valuation):
    database = _Database(valuation)
    message, embeds, state = review.build_review(database, database, HOLDINGS, TODAY)
    text = "\n".join(embed["description"] for embed in embeds)
    assert "1 檔個股中 1 檔有反面證據或官方警示" in message
    assert "近期法說會後" in text and "官方警示：近期注意股" in text
    assert "這檔不判讀：營收減速、營收離高點遠、淨值比偏貴" in text and "支持：這檔不判讀" in text
    assert "沒有命中" not in text
    assert "在測試範圍外" not in text and state["2330"]["premium_known"] is False
    assert ("缺當日本益比與淨值比資料" in text) is not valuation
    assert "營收：沒有資料" in text and "財報：沒有可拆成單季的資料" in text and "法人：近 5 日沒有資料" in text
    assert set(state) == {"2330"} and state["2330"]["revenue_known"] is False
    assert state["2330"]["slowdown_known"] is False
    assert [e["title"] for e in embeds] == ["未來 14 天", "個股檢查", "ETF 與其他", "怎麼讀"]


def test_review_without_any_evaluation_gives_no_verdict():
    database = _Database(evidence={})
    message, embeds, state = review.build_review(database, database, HOLDINGS, TODAY)
    text = "\n".join(embed["description"] for embed in embeds)
    assert "正反面沒有驗證結果" in message and "反面：沒有驗證結果，不判讀" in text
    assert "近期法說會後" not in text and "官方警示：近期注意股" in text and "還沒有每週驗證結果" in text
    assert state["2330"]["against"] == []


def test_requests_respect_the_embed_count_limit():
    parts = review.split_requests("📋", [{"title": "x", "description": "y"}] * 23)
    assert [len(part) for _, part in parts] == [10, 10, 3]


def test_requests_stay_under_the_webhook_limit_and_lose_nothing():
    cards = [f"第{i}檔" + "字" * 600 for i in range(12)]
    embeds = [{"title": "個股檢查", "description": chunk} for chunk in review._chunks(cards)]
    parts = review.split_requests("📋 持股週檢", embeds)
    assert len(parts) > 1
    assert all(request_bytes(text, part) <= DIGEST_BYTE_BUDGET for text, part in parts)
    assert [e for _, part in parts for e in part] == embeds
    assert all(card in "".join(e["description"] for e in embeds) for card in cards)


class _Ledger:
    """In-memory stand-in for the claim / mark helpers of portfolio_alerts."""

    def __init__(self, monkeypatch, outcomes):
        self.status, self.posts, self.outcomes = {}, [], list(outcomes)
        monkeypatch.setattr(review.alerts, "_claim_notification", self.claim)
        monkeypatch.setattr(review.alerts, "_mark_notification", self.mark)
        monkeypatch.setattr(review.alerts, "_discord_notifier", lambda: self)

    def claim(self, _cursor, ticket, _text, _now):
        key = ticket["record"]["record_hash"]
        if self.status.get(key) in ("sent", "pending"):
            return False
        self.status[key] = "pending"
        return True

    def execute(self, _sql, params):
        self.row = (self.status[params[1]],)

    def fetchone(self):
        return self.row

    def mark(self, _cursor, ticket, _text, status, _now):
        self.status[ticket["record"]["record_hash"]] = status

    def notify(self, msg, embeds):
        self.posts.append(msg)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class _Connection:
    def commit(self):
        pass


def test_retry_sends_only_the_part_that_failed(monkeypatch):
    ledger = _Ledger(monkeypatch, [True, False, True])
    parts = [("一", []), ("二", [])]
    with pytest.raises(RuntimeError, match="part 2/2"):
        review._deliver(_Connection(), ledger, "2026-W52", parts)
    assert review._deliver(_Connection(), ledger, "2026-W52", parts) == 1
    assert ledger.posts == ["一", "二", "二"]
    assert review._deliver(_Connection(), ledger, "2026-W52", parts) == 0
    assert ledger.posts == ["一", "二", "二"]


def test_network_error_is_recorded_as_failed_and_raised(monkeypatch):
    ledger = _Ledger(monkeypatch, [ConnectionError("down")])
    with pytest.raises(ConnectionError):
        review._deliver(_Connection(), ledger, "2026-W52", [("一", [])])
    assert list(ledger.status.values()) == ["failed"]


@pytest.mark.parametrize("saved_week, writes", [("2026-W51", 1), ("2026-W52", 0)])
def test_state_is_repaired_when_a_run_died_after_sending(monkeypatch, saved_week, writes):
    saved = []

    class Closable(_Connection):
        def close(self):
            pass

        dispose = close

    monkeypatch.setattr(review, "_open_connection", lambda: (Closable(), None, Closable()))
    monkeypatch.setattr(review, "get_sql_from_config", lambda _name: (Closable(), None, Closable()))
    monkeypatch.setattr(review, "create_portfolio_schema", lambda _cursor: None)
    monkeypatch.setattr(review, "build_review", lambda *_args: ("📋", [], {"2330": {}}))
    monkeypatch.setattr(review, "_deliver", lambda *_args: 0)  # everything was already sent
    monkeypatch.setattr(review.alerts, "_load_holdings", lambda _cursor: HOLDINGS)
    monkeypatch.setattr(review.alerts, "_get_state", lambda *_args: '{"week": "%s", "stocks": {}}' % saved_week)
    monkeypatch.setattr(review.alerts, "_set_state", lambda _cursor, _key, text, _now: saved.append(text))
    assert review.send_weekly_review("2026-12-27") == {"status": "already_sent", "week": "2026-W52"}
    assert len(saved) == writes and all('"week": "2026-W52"' in text for text in saved)


def test_unfinished_claim_is_an_error_not_already_sent(monkeypatch):
    ledger = _Ledger(monkeypatch, [])
    ledger.status[review._ticket("2026-W52", 0)["record"]["record_hash"]] = "pending"
    with pytest.raises(RuntimeError, match="unfinished claim"):
        review._deliver(_Connection(), ledger, "2026-W52", [("一", [])])
    assert ledger.posts == []
