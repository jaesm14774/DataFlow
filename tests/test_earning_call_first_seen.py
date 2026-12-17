import datetime as dt

import pandas as pd
import pytest

from stock import earning_call_first_seen as fs


def _mops(rows):
    return pd.DataFrame(rows, columns=["證券代號", "證券名稱", "資料日期", "file_url"])


def test_only_calls_from_today_on_are_kept_once_per_code_and_date():
    today = dt.date(2026, 12, 17)
    this_month = _mops([
        ["2330", "台積電", "2026-12-10", "x.pdf"],  # already held: not a pre-announcement
        ["2317", "鴻海", "2026-12-17", None],
        ["2454", "聯發科", "2026-12-28", None],
    ])
    next_month = _mops([
        ["2454", "聯發科", "2026-12-28", None],  # duplicate across months
        ["2412", "中華電", "2027-01-05", None],
        ["9999", "壞日期", "not a date", None],
    ])
    out = fs.upcoming_calls([this_month, next_month, None], today)
    assert list(map(tuple, out[["證券代號", "資料日期"]].values)) == [
        ("2317", dt.date(2026, 12, 17)), ("2454", dt.date(2026, 12, 28)), ("2412", dt.date(2027, 1, 5)),
    ]


def test_first_seen_is_never_rewritten_only_last_seen_moves():
    sql = fs.INSERT_SQL
    update = sql.split("ON DUPLICATE KEY UPDATE", 1)[1]
    assert "first_seen" not in update and "last_seen_on" in update
    rows = fs.snapshot_rows(
        pd.DataFrame([["2317", dt.date(2026, 12, 18), "鴻海"]], columns=["證券代號", "資料日期", "證券名稱"]),
        dt.date(2026, 12, 17), dt.datetime(2026, 12, 17, 18, 0),
    )
    assert rows == [("2317", dt.date(2026, 12, 18), "鴻海", dt.date(2026, 12, 17),
                     dt.datetime(2026, 12, 17, 18, 0), dt.date(2026, 12, 17))]


def test_snapshot_never_sends_discord_and_fails_loudly_when_mops_is_empty(monkeypatch):
    proc = fs.StockEarningCallFirstSeenProcess.__new__(fs.StockEarningCallFirstSeenProcess)
    proc.get_earnings_call = lambda y, m: _mops([])
    monkeypatch.setattr(fs.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="查無法說會"):
        proc.collect()
    assert "notification" not in fs.StockEarningCallFirstSeenProcess.process.__code__.co_names


def test_collect_asks_for_this_month_and_next_month(monkeypatch):
    asked = []
    proc = fs.StockEarningCallFirstSeenProcess.__new__(fs.StockEarningCallFirstSeenProcess)
    proc.get_earnings_call = lambda y, m: asked.append((y, m)) or _mops([["2412", "中華電", "2027-01-05", None]])
    monkeypatch.setattr(fs.time, "sleep", lambda s: None)
    monkeypatch.setattr(fs, "taipei_now", lambda: dt.datetime(2026, 12, 31, 18, 0, 5, 123))
    proc.collect()
    assert asked == [("115", "12"), ("116", "01")] or asked == [("115", "12"), ("116", "1")]
    assert len(proc.result) == 1 and proc.today == dt.date(2026, 12, 31)
