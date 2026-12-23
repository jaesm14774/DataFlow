"""Offline tests for tools/backfill_earning_call_otc.py."""

import importlib.util
import os

import pandas as pd
import pytest

from stock import earning_call_notify

_PATH = os.path.join(os.path.dirname(__file__), "..", "tools", "backfill_earning_call_otc.py")
_SPEC = importlib.util.spec_from_file_location("backfill_earning_call_otc", _PATH)
tool = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(tool)


def _collector(rows):
    """The real parser behind a fake MOPS answer; every write or notification is an error."""
    cls = earning_call_notify.StockEarningCallCollectProcess
    collector = cls.__new__(cls)
    collector.requests = []
    body = "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
    html = ("<table><tr><th>公司代號</th><th>公司名稱</th><th>召開法人說明會日期</th><th>中文檔案</th>"
            f"<th>英文檔案</th></tr>{body}</table>") if rows else "查無資料"

    def simulate_request(event):
        collector.requests.append(event["data"])
        return {"text": html}

    def forbidden(*args, **kwargs):
        raise AssertionError("the backfill must not call this")

    collector.simulate_request = simulate_request
    collector.notification = collector.save = collector.process = forbidden
    return collector


def _frame(rows):
    return pd.DataFrame(rows, columns=["資料日期", "證券代號", "證券名稱", "市場別", "file_url"])


def test_fetch_asks_for_otc_with_a_zero_padded_month_and_labels_the_market():
    collector = _collector([["6488", "環球晶", "112/05/09", "a.pdf", ""], ["5483", "中美晶", "112/5/10 至 112/5/11", "", ""]])
    frame = tool.fetch_month(collector, 2023, 5)
    assert [(r["TYPEK"], r["year"], r["month"]) for r in collector.requests] == [("otc", "112", "05")]
    assert frame["資料日期"].tolist() == ["2023-05-09", "2023-05-10"]
    assert set(frame["市場別"]) == {"上櫃"}
    assert pd.isna(frame["file_url"].iloc[1])


def test_an_empty_month_is_an_error():
    with pytest.raises(RuntimeError, match="2023-05.*no OTC calls"):
        tool.fetch_month(_collector([]), 2023, 5, retry_sleep=0)


def test_only_missing_rows_and_missing_links_are_written(monkeypatch):
    fetched = _frame([
        ["2023-01-03", "1111", "新", "上櫃", "new.pdf"],
        ["2023-01-04", "2222", "補連結", "上櫃", "late.pdf"],
        ["2023-01-05", "3333", "已有", "上櫃", "changed.pdf"],
        ["2023-01-06", "4444", "上市列", "上櫃", "x.pdf"],
        ["2023-01-07", "5555", "無市場別", "上櫃", "x.pdf"],
        ["2023-01-08", "6666", "仍無檔案", "上櫃", None],
    ])
    existing = _frame([
        [pd.Timestamp("2023-01-04").date(), "2222", "補連結", "上櫃", None],
        [pd.Timestamp("2023-01-05").date(), "3333", "已有", "上櫃", "old.pdf"],
        [pd.Timestamp("2023-01-06").date(), "4444", "上市列", "上市", None],
        [pd.Timestamp("2023-01-07").date(), "5555", "無市場別", None, None],
        [pd.Timestamp("2023-01-08").date(), "6666", "仍無檔案", "上櫃", None],
    ])
    plan = tool.plan_rows(fetched, existing)
    assert plan["action"].tolist() == ["new", "relink", "kept", "other_market", "other_market", "kept"]

    written = []
    monkeypatch.setattr("lib.db_upsert.replace_by_keys",
                        lambda df, table, *rest: written.append((table, df)) or (1, len(df)))
    assert tool.apply_plan(plan, None, None, None) == (1, 2)
    assert written[0][0] == "法說會"
    assert written[0][1]["證券代號"].tolist() == ["1111", "2222"]
    assert list(written[0][1].columns) == tool.COLUMNS


def test_apply_refuses_to_run_without_a_reviewed_snapshot(tmp_path):
    with pytest.raises(SystemExit):
        tool.main(["--snapshot", str(tmp_path / "missing.csv"), "--apply"])


def test_snapshot_must_cover_the_requested_months():
    fetched = _frame([["2023-01-03", "1111", "新", "上櫃", None]])
    tool.check_snapshot_range(fetched, [(2023, 1)])
    with pytest.raises(ValueError, match="2023-02"):
        tool.check_snapshot_range(fetched, [(2023, 1), (2023, 2)])


def test_codes_mangled_by_the_html_parser_are_rejected():
    collector = _collector([["6488", "環球晶", "112/05/09", "a.pdf", ""]])
    original = collector.get_earnings_call
    collector.get_earnings_call = lambda *a, **k: original(*a, **k).assign(證券代號="6488.0")
    with pytest.raises(ValueError, match="6488.0"):
        tool.fetch_month(collector, 2023, 5)


def test_count_check_catches_other_markets_and_unexpected_deletes():
    def counts(listed, otc):
        index = pd.MultiIndex.from_tuples([(2023, "上市"), (2023, "上櫃")], names=["y", "market"])
        return pd.Series([listed, otc], index=index)

    plan = pd.DataFrame({"action": ["new"] * 5 + ["relink", "kept"]})
    tool.check_counts(counts(10, 4), counts(10, 9), plan, 1)
    with pytest.raises(RuntimeError, match="other markets"):
        tool.check_counts(counts(10, 4), counts(9, 9), plan, 1)
    with pytest.raises(RuntimeError, match="expected 5"):
        tool.check_counts(counts(10, 4), counts(10, 8), plan, 1)
    with pytest.raises(RuntimeError, match="replaced"):
        tool.check_counts(counts(10, 4), counts(10, 9), plan, 2)
