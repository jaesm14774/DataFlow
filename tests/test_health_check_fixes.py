"""Regression tests for the 2026-12-30 pipeline health-check fixes."""

import datetime as dt
import json
import re

import pytest
import requests

from source_extension import adapters, market_signals, registry


# --- diagnostics run after the digest ------------------------------------------------

class _Ti:
    def __init__(self, payload):
        self.payload = payload

    def xcom_pull(self, task_ids):
        assert task_ids == "capture_market_signal_snapshot"
        return self.payload


class _Closable:
    closed = False

    def close(self):
        self.closed = True

    dispose = close


def _run_diagnostics(monkeypatch, payload, family=None, backtest=None):
    connection, engine, calls = _Closable(), _Closable(), []
    monkeypatch.setattr(market_signals, "get_current_context", lambda: {"ti": _Ti(payload)})
    monkeypatch.setattr(market_signals, "_open_connection", lambda: (connection, object(), engine))

    def fake(name, outcome):
        def run(cursor, *, as_of_date):
            calls.append((name, as_of_date))
            if isinstance(outcome, Exception):
                raise outcome
            return outcome or {"status": "ready"}
        return run

    monkeypatch.setattr(market_signals, "_summarize_family_outcomes", fake("family", family))
    monkeypatch.setattr(market_signals, "summarize_daily_backtest", fake("backtest", backtest))
    return market_signals.run_daily_outcome_diagnostics(), calls, connection, engine


def test_daily_diagnostics_run_both_summaries_and_close_connections(monkeypatch):
    day = dt.date(2026, 12, 29)
    result, calls, connection, engine = _run_diagnostics(
        monkeypatch, {"scan_mode": "daily", "status": "ready", "as_of_date": "2026-12-29"})
    assert calls == [("family", day), ("backtest", day)]
    assert result["backtest_diagnostics"] == {"status": "ready"}
    assert connection.closed and engine.closed


@pytest.mark.parametrize("payload", [
    None,
    {"scan_mode": "intraday", "status": "ready", "as_of_date": "2026-12-29"},
    {"scan_mode": "daily", "status": "skipped", "as_of_date": "2026-12-25"},
    {"scan_mode": "daily", "status": "ready", "as_of_date": None},
])
def test_diagnostics_skip_everything_but_ready_daily_scans(monkeypatch, payload):
    result, calls, *_ = _run_diagnostics(monkeypatch, payload)
    assert result == {"status": "skipped"} and calls == []


def test_one_failing_summary_does_not_stop_the_other(monkeypatch):
    result, calls, connection, _ = _run_diagnostics(
        monkeypatch, {"scan_mode": "daily", "status": "ready", "as_of_date": dt.date(2026, 12, 29)},
        family=RuntimeError("boom"))
    assert result["family_outcome_diagnostics"]["status"] == "unavailable"
    assert result["backtest_diagnostics"]["status"] == "ready"
    assert len(calls) == 2 and connection.closed


def test_diagnostics_follow_the_notification_and_cannot_mask_its_failure():
    from market_signal_notify import dag

    task = dag.get_task("run_daily_outcome_diagnostics")
    assert task.upstream_task_ids == {"notify_market_signal_snapshot"}
    assert str(getattr(task.trigger_rule, "value", task.trigger_rule)) == "all_success"


# --- source writes are serialised ----------------------------------------------------

class _LockCursor:
    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def execute(self, sql, params=()):
        self.calls.append((sql, params))

    def fetchone(self):
        return self.answer


def test_source_write_lock_is_requested_and_checked():
    cursor = _LockCursor((1,))
    registry._acquire_source_write_lock(cursor)
    assert "GET_LOCK" in cursor.calls[0][0]
    assert cursor.calls[0][1] == (registry.SOURCE_WRITE_LOCK, registry.SOURCE_WRITE_LOCK_WAIT_SECONDS)
    for answer in ((0,), (None,), None):
        with pytest.raises(RuntimeError):
            registry._acquire_source_write_lock(_LockCursor(answer))


# --- insider transfers ---------------------------------------------------------------

def _transfer(method, by_method="", direct="250000", trust="0", market="twse"):
    source = registry.SOURCE_DEFINITIONS_BY_KEY[f"{market}_insider_transfer_planned"]
    twse = market == "twse"
    raw = {
        "公司代號" if twse else "SecuritiesCompanyCode": "6968",
        "公司名稱" if twse else "CompanyName": "測試",
        "出表日期" if twse else "Date": "1151221",
        "申報人身分" if twse else "申請人身分": "董事本人",
        "預定轉讓方式及股數-轉讓方式": method,
        "預定轉讓方式及股數-轉讓股數": by_method,
        "目前持有股數-自有持股": "691306",
        "目前持有股數-保留運用決定權信託股數": "0",
        "預定轉讓總股數-自有持股": direct,
        "預定轉讓總股數-保留運用決定權信託股數": trust,
        "有效轉讓期間": "1151224~1160123",
    }
    return adapters._normalize_market_record(source, raw)


@pytest.mark.parametrize("market", ["twse", "tpex"])
def test_negotiated_sale_uses_the_planned_total(market):
    record = _transfer("洽特定人", direct="250,000", trust="1000", market=market)
    assert record["quality_status"] == "ok"
    assert float(record["metric_value"]) == 251000
    assert json.loads(record["value_text"])["transfer_shares_basis"] == "planned_total"


def test_same_role_negotiated_sales_do_not_overwrite_each_other():
    first, second = _transfer("洽特定人", direct="100"), _transfer("洽特定人", direct="200")
    assert first["record_hash"] != second["record_hash"]
    # Keys of every other filing stay as they were.
    assert _transfer("一般交易", by_method="5")["record_key"].endswith(":1151224~1160123")


@pytest.mark.parametrize("method", ["贈與", "信託", "轉讓私募股票"])
def test_non_sales_without_a_share_count_stay_quarantined(method):
    assert _transfer(method)["quality_status"] == "quarantine"


def test_negotiated_sale_without_any_total_stays_quarantined():
    assert _transfer("洽特定人", direct="", trust="")["quality_status"] == "quarantine"
    assert _transfer("洽特定人", direct="0", trust="0")["quality_status"] == "quarantine"


def test_market_sale_still_uses_the_per_method_count():
    record = _transfer("一般交易(每日得轉讓股數限制)", by_method="50000")
    assert float(record["metric_value"]) == 50000
    assert json.loads(record["value_text"])["transfer_shares_basis"] == "by_method"


# --- day-trade polling ---------------------------------------------------------------

class _Log:
    def __init__(self):
        self.success, self.errors, self.inserted = 0, [], 0

    def raise_error(self, message):
        self.errors.append(message)

    def insert_to_log_record(self):
        self.inserted += 1


def _day_trade(collect=None, save=None):
    from stock.collect_logic import StockDayTradeCollectProcess

    def boom(error):
        def run():
            if error:
                raise error
        return run

    process = StockDayTradeCollectProcess.__new__(StockDayTradeCollectProcess)
    process.log_record, process.ended = _Log(), 0
    process.collect, process.save = boom(collect), boom(save)
    process.log_process_record = lambda: None

    def end():
        process.ended += 1
    process.end = end
    return process


@pytest.mark.parametrize("error", [ValueError("尚未公布"), requests.ConnectionError("down")])
def test_day_trade_not_published_yet_asks_for_another_poke(error):
    process = _day_trade(collect=error)
    assert process.process() is False
    assert process.ended == 1 and process.log_record.inserted == 0


def test_day_trade_success_is_logged_once():
    process = _day_trade()
    assert process.process() is True
    assert (process.log_record.success, process.log_record.inserted, process.ended) == (1, 1, 1)


@pytest.mark.parametrize("kwargs", [
    {"collect": KeyError("unexpected")}, {"save": RuntimeError("db")}, {"save": ValueError("db")},
])
def test_day_trade_real_errors_still_fail_the_task(kwargs):
    process = _day_trade(**kwargs)
    with pytest.raises(Exception):
        process.process()
    assert process.log_record.errors and process.log_record.inserted == 1 and process.ended == 1


def test_day_trade_waits_without_holding_a_worker():
    from basic_stock_collect_everyday import dag

    task = dag.get_task("stock_day_trade_collect")
    assert task.mode == "reschedule" and task.timeout == 6 * 60 * 60
    assert task.upstream_task_ids == {"stock_tpex_all_code_daily_deal_info_collect"}
    assert not dag.has_task("stock_broker_inout_tpex_trigger_insert")


# --- schedules, news window, delisting backup ----------------------------------------

def test_shareholding_poll_never_starts_with_the_weekly_dag():
    from basic_stock_collect_weekday import dag as weekly
    from stock_major_holder_refresh import dag as poll

    saturday = dt.datetime(2027, 1, 2, tzinfo=dt.timezone.utc)
    import croniter
    weekly_run = croniter.croniter(weekly.schedule_interval, saturday).get_next(dt.datetime)
    expression = poll.timetable._expression
    taipei = dt.timezone(dt.timedelta(hours=8))
    runs = croniter.croniter(expression, saturday.astimezone(taipei))
    polls = [runs.get_next(dt.datetime) for _ in range(3)]
    assert all(abs((p - weekly_run).total_seconds()) >= 1800 for p in polls)


def test_news_scan_is_bounded_by_id_not_by_publish_time():
    import inspect

    import news_ch_notify

    sql = inspect.getsource(news_ch_notify._news_notify_with_engine)
    assert "tb.id >= COALESCE" in sql and "MIN(recent.id)" in sql


def test_delisting_backup_keeps_tables_and_columns_aligned():
    from stock.collect_logic import StockBackUpProcess

    class Cursor:
        statements = []

        def execute(self, sql):
            self.statements.append(" ".join(sql.split()))

    process = StockBackUpProcess.__new__(StockBackUpProcess)
    process.cursor, process.conn = Cursor(), type("C", (), {"commit": lambda self: None})()
    process.back_up("9999")
    inserts = [s for s in Cursor.statements if s.startswith("insert")]
    assert not any("十日" in s for s in inserts)
    by_table = {re.search(r"from (\S+)", s).group(1): s for s in inserts}
    assert "`券商代號`" in by_table["券商進出總表"]
    assert "`當日沖銷交易成交股數`" in by_table["當沖資訊"]
    assert "`距離`" in by_table["地緣券商推薦"]
    assert len(inserts) == 14
