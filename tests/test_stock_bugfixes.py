"""Regression tests for Phase 1 stock collector and notifier bug fixes."""

from __future__ import annotations

import datetime as dt
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from stock import calculate_logic, collect_logic, earning_call_notify, lottery_notify, treasury_stock


def _mops_table_html(rows):
    body = "".join(
        "<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>"
        for row in rows
    )
    return (
        "<html><body><table>"
        "<tr><th>公司代號</th><th>公司名稱</th><th>召開法人說明會日期</th>"
        "<th>中文檔案</th><th>英文檔案</th></tr>"
        f"{body}</table></body></html>"
    )


def test_earning_call_fetches_both_twse_and_tpex_and_handles_null_urls(monkeypatch):
    proc = earning_call_notify.StockEarningCallCollectProcess.__new__(
        earning_call_notify.StockEarningCallCollectProcess
    )
    proc.market_sleep_seconds = 0
    seen_typeks = []

    def fake_sim(event):
        typek = event["data"]["TYPEK"]
        seen_typeks.append(typek)
        if typek == "sii":
            return {
                "text": _mops_table_html([
                    ["2330", "台積電", "115/12/18", "2330_zh.pdf", ""],
                ])
            }
        return {
            "text": _mops_table_html([
                ["6488", "環球晶", "115/12/19", "", ""],
            ])
        }

    proc.simulate_request = fake_sim
    df = proc.get_earnings_call("115", "12")
    assert seen_typeks == ["sii", "otc"]
    assert set(df["證券代號"]) == {"2330", "6488"}
    assert df.loc[df["證券代號"] == "2330", "file_url"].iloc[0].endswith("2330_zh.pdf")
    assert pd.isna(df.loc[df["證券代號"] == "6488", "file_url"].iloc[0])


def test_earning_call_notification_batches_into_chunks_with_caution_note():
    df = pd.DataFrame([
        {
            "資料日期": "2026-12-18",
            "市場別": "上櫃",
            "證券代號": f"{6000 + i}",
            "證券名稱": f"測試公司{i}",
            "file_url": f"https://mopsov.twse.com.tw/nas/STR/{6000 + i}.pdf",
        }
        for i in range(25)
    ])
    chunks = earning_call_notify.StockEarningCallCollectProcess._format_notification_chunks(df, max_chars=700)
    assert len(chunks) >= 2
    assert all(len(c) <= 900 for c in chunks)
    assert "法說會後 20 日" in chunks[0]
    joined = "\n".join(chunks)
    assert "6000" in joined and "6024" in joined


def test_lottery_notification_writes_once_not_n_squared(monkeypatch):
    proc = lottery_notify.StockLotteryCollectProcess.__new__(
        lottery_notify.StockLotteryCollectProcess
    )
    proc.engine = object()
    proc.notify_df = pd.DataFrame([
        {
            "證券代號": "2330",
            "證券名稱": "台積電",
            "市場別": "上市",
            "開始日期": "2026-12-20",
            "截止日期": "2026-12-22",
            "抽籤日期": "2026-12-24",
            "撥券日期": "2026-12-30",
            "申購價格": 500.0,
            "參考價格": 1000.0,
            "抽中獲利": 500000.0,
            "可申購股數(張)": 1,
            "中籤率": "1.2%",
            "承銷股數(張)": 1000,
            "主要經營業務": "晶圓代工",
        },
        {
            "證券代號": "6488",
            "證券名稱": "環球晶",
            "市場別": "上櫃",
            "開始日期": "2026-12-21",
            "截止日期": "2026-12-23",
            "抽籤日期": "2026-12-25",
            "撥券日期": "2026-12-31",
            "申購價格": 300.0,
            "參考價格": np.nan,
            "抽中獲利": np.nan,
            "可申購股數(張)": 1,
            "中籤率": "",
            "承銷股數(張)": 500,
            "主要經營業務": "矽晶圓",
        },
    ])

    sent_messages = []

    class FakeNotifier:
        def notify(self, msg):
            sent_messages.append(msg)
            return True

    written_batches = []
    monkeypatch.setattr(lottery_notify, "discord_notifier", lambda *a, **k: FakeNotifier())
    monkeypatch.setattr(
        pd.DataFrame,
        "to_sql",
        lambda self, name, con, index=True, if_exists="fail": written_batches.append((name, len(self))),
    )

    proc.notification()
    assert len(sent_messages) == 2
    assert "價差 +100.0%" in sent_messages[0]
    assert "尚無市價" in sent_messages[1]
    assert written_batches == [("股票申購_notification", 2)]


def test_lottery_target_years_handles_dec_jan_boundary():
    proc = lottery_notify.StockLotteryCollectProcess.__new__(
        lottery_notify.StockLotteryCollectProcess
    )
    proc.now_time = dt.datetime(2026, 12, 28)
    assert proc._target_years() == [2026, 2027]
    proc.now_time = dt.datetime(2027, 1, 3)
    assert proc._target_years() == [2026, 2027]
    proc.now_time = dt.datetime(2026, 6, 15)
    assert proc._target_years() == [2026]
    assert not hasattr(lottery_notify.StockLotteryCollectProcess, "error")


def test_treasury_first_time_buyback_is_never_silently_dropped():
    notify_result = pd.DataFrame([
        {
            "證券代號": "9999",
            "公司名稱": "首發科技",
            "買回價格區間最低": 50.0,
            "買回價格區間最高": 80.0,
            "預定買回期間起": "2026-12-20",
            "預定買回期間迄": "2027-02-19",
        },
        {
            "證券代號": "2317",
            "公司名稱": "鴻海新名",
            "買回價格區間最低": 100.0,
            "買回價格區間最高": 150.0,
            "預定買回期間起": "2026-12-20",
            "預定買回期間迄": "2027-02-19",
        },
    ])
    history_record = pd.DataFrame([
        {
            "證券代號": "2317",
            "公司名稱": "鴻海",
            "本次已買回股數佔預定買回股數比例(%)(空白為尚在執行中)": 85.0,
        },
    ])
    proc = treasury_stock.StockTreasuryHistoryInfoCollectProcess.__new__(
        treasury_stock.StockTreasuryHistoryInfoCollectProcess
    )
    merged = proc._build_notification_frame(
        notify_result, history_record, proc.calculate_old_record_mean
    )
    assert list(merged["證券代號"]) == ["9999", "2317"]
    msg_first = proc._format_buyback_message(merged.iloc[0])
    msg_repeat = proc._format_buyback_message(merged.iloc[1])
    assert "首次實施庫藏股" in msg_first
    assert "過往 1 次" in msg_repeat and "85.0%" in msg_repeat


def test_treasury_incremental_diff_preserves_unchanged_rows():
    existing = pd.DataFrame([
        {"證券代號": "2330", "預定買回期間起": pd.Timestamp("2025-05-01"), "是否執行完畢": "Y", "預定買回股數": 1000, "id": 1},
        {"證券代號": "2317", "預定買回期間起": pd.Timestamp("2025-06-01"), "是否執行完畢": "Y", "預定買回股數": 2000, "id": 2},
    ])
    incoming = pd.DataFrame([
        {"證券代號": "2330", "預定買回期間起": pd.Timestamp("2025-05-01"), "是否執行完畢": "Y", "預定買回股數": 1000},
        {"證券代號": "2317", "預定買回期間起": pd.Timestamp("2025-06-01"), "是否執行完畢": "Y", "預定買回股數": 2500},
        {"證券代號": "2454", "預定買回期間起": pd.Timestamp("2026-12-01"), "是否執行完畢": "Y", "預定買回股數": 500},
    ])
    changed = treasury_stock.StockTreasuryHistoryInfoCollectProcess._select_changed_history_rows(
        incoming, existing
    )
    assert list(changed["證券代號"]) == ["2317", "2454"]


def test_now_time_is_dynamic_and_supports_override(monkeypatch):
    t1 = dt.datetime(2026, 12, 19, 16, 0)
    t2 = dt.datetime(2026, 12, 20, 16, 0)
    times = iter([t1, t2, t1, t2])
    monkeypatch.setattr(collect_logic, "taipei_now", lambda: next(times))
    monkeypatch.setattr(calculate_logic, "taipei_now", lambda: next(times))

    c = collect_logic.StockCollectLogic.__new__(collect_logic.StockCollectLogic)
    assert c.now_time == t1
    assert c.now_time == t2
    c.now_time = dt.datetime(2025, 1, 2)
    assert c.now_time == dt.datetime(2025, 1, 2)

    calc = calculate_logic.StockCalculateLogic.__new__(calculate_logic.StockCalculateLogic)
    assert calc.now_time == t1
    assert calc.now_time == t2


def test_day_trade_tpex_table_lookup_and_no_connection_leak(monkeypatch):
    payload = {
        "tables": [
            {"fields": ["日期", "總計"], "data": [["115/12/18", "100"]]},
            {"fields": ["說明"], "data": [["x"]]},
            {"fields": ["證券代號", "證券名稱", "當沖註記", "當日沖銷交易成交股數", "買進", "賣出"],
             "data": [["6488", "環球晶", "", "1,000", "500,000", "510,000"]]},
        ]
    }
    rows = collect_logic.StockDayTradeCollectProcess._extract_tpex_day_trade_rows(payload)
    assert rows[0][0] == "6488"

    with pytest.raises(ValueError, match="缺少 tables"):
        collect_logic.StockDayTradeCollectProcess._extract_tpex_day_trade_rows({"tables": []})
    with pytest.raises(ValueError, match="找不到"):
        collect_logic.StockDayTradeCollectProcess._extract_tpex_day_trade_rows(
            {"tables": [{"fields": ["說明"], "data": []}]}
        )

    proc = collect_logic.StockDayTradeCollectProcess.__new__(
        collect_logic.StockDayTradeCollectProcess
    )
    attempts = {"n": 0, "reconnected": 0, "saved": 0, "ended": 0}

    def fake_collect():
        attempts["n"] += 1
        if attempts["n"] < 2:
            raise RuntimeError("not ready yet")

    proc.collect = fake_collect
    proc._reconnect_db = lambda: attempts.__setitem__("reconnected", attempts["reconnected"] + 1)
    proc.save = lambda: attempts.__setitem__("saved", attempts["saved"] + 1)
    proc.log_process_record = lambda: None
    proc.end = lambda: attempts.__setitem__("ended", attempts["ended"] + 1)
    proc.log_record = MagicMock()
    monkeypatch.setattr(collect_logic.time, "sleep", lambda s: None)

    proc.process()
    assert attempts == {"n": 2, "reconnected": 1, "saved": 1, "ended": 1}
    assert proc.log_record.success == 1


def test_international_stock_consolidates_into_single_notification(monkeypatch):
    import international_stock

    proc = international_stock.StockInternationalCollectProcess.__new__(
        international_stock.StockInternationalCollectProcess
    )
    proc.engine = object()
    sample = pd.DataFrame([
        {"stock_name": "道瓊工業指數", "close": 42000.0, "variety": "0.5%", "created_at": "2026-12-19 05:00:00", "create_date": "2026-12-19"},
        {"stock_name": "費城半導體指數", "close": 5100.0, "variety": "-1.2%", "created_at": "2026-12-19 05:00:00", "create_date": "2026-12-19"},
        {"stock_name": "其他未追蹤指數", "close": 100.0, "variety": "0.1%", "created_at": "2026-12-19 05:00:00", "create_date": "2026-12-19"},
    ])
    monkeypatch.setattr(international_stock.pd, "read_sql_query", lambda *a, **k: sample.copy())

    sent = []

    class FakeNotifier:
        def notify(self, msg):
            sent.append(msg)
            return True

    written = []
    monkeypatch.setattr(international_stock, "discord_notifier", lambda *a, **k: FakeNotifier())
    monkeypatch.setattr(
        pd.DataFrame,
        "to_sql",
        lambda self, name, con, index=True, if_exists="fail": written.append((name, list(self["stock_name"]))),
    )

    proc.notification()
    assert len(sent) == 1
    assert "道瓊工業指數" in sent[0] and "費城半導體指數" in sent[0]
    assert "其他未追蹤指數" not in sent[0]
    assert len(written) == 2
    assert set(written[0][1]) == {"其他未追蹤指數"}
    assert set(written[1][1]) == {"道瓊工業指數", "費城半導體指數"}

