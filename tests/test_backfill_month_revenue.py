"""Offline unit tests for tools/backfill_month_revenue.py."""

from __future__ import annotations

import datetime as dt
import importlib.util
import os

import pandas as pd


def _load_backfill():
    path = os.path.join(os.path.dirname(__file__), "..", "tools", "backfill_month_revenue.py")
    spec = importlib.util.spec_from_file_location("backfill_month_revenue", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_parse_mops_t21_html_handles_multiindex_commas_and_na_markers():
    mod = _load_backfill()
    html = """
    <html><body>
      <table>
        <thead>
          <tr>
            <th colspan="2">公司</th>
            <th colspan="5">營業收入</th>
            <th colspan="3">累計營業收入</th>
            <th>備註</th>
          </tr>
          <tr>
            <th>公司 代號</th><th>公司名稱</th>
            <th>當月營收</th><th>上月營收</th><th>去年當月營收</th>
            <th>上月比較 增減(%)</th><th>去年同月 增減(%)</th>
            <th>當月累計營收</th><th>去年累計營收</th><th>前期比較 增減(%)</th>
            <th>備註</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td>2330</td><td>台積電</td>
            <td>586,890,319</td><td>511,857,399</td><td>367,473,051</td>
            <td>14.65</td><td>59.70</td>
            <td>4,485,617,293</td><td>3,130,436,902</td><td>43.29</td><td>-</td>
          </tr>
          <tr>
            <td>7780</td><td>新股測試</td>
            <td>100,000</td><td>90,000</td><td>0</td>
            <td>11.11</td><td>不適用</td>
            <td>500,000</td><td>0</td><td>---</td><td>-</td>
          </tr>
          <tr>
            <td>合計</td><td></td>
            <td>586,990,319</td><td>511,947,399</td><td>367,473,051</td>
            <td>14.65</td><td>59.70</td>
            <td>4,486,117,293</td><td>3,130,436,902</td><td>43.29</td><td></td>
          </tr>
        </tbody>
      </table>
    </body></html>
    """
    df = mod.parse_mops_t21_html(html, 2026, 10)
    assert list(df["證券代號"]) == ["2330", "7780"]
    assert df.loc[0, "資料日期"] == "2026-10-01"
    assert df.loc[0, "當月營收"] == 586890319
    assert df.loc[0, "去年同月增減(%)"] == 59.7
    assert pd.isna(df.loc[1, "去年同月增減(%)"])
    assert pd.isna(df.loc[1, "前期比較增減(%)"])


def test_split_active_and_delisted_respects_table_separation():
    mod = _load_backfill()
    frame = pd.DataFrame([
        {"證券代號": "2330", "資料日期": "2025-03-01", "當月營收": 100},
        {"證券代號": "1589", "資料日期": "2025-03-01", "當月營收": 50},
        {"證券代號": "9105", "資料日期": "2025-03-01", "當月營收": 20},
        {"證券代號": "BAD01", "資料日期": "2025-03-01", "當月營收": 10},
    ])
    active_df, delisted_df = mod.split_active_and_delisted(
        frame,
        active_codes={"2330"},
        delisted_dates={"1589": dt.date(2026, 11, 18)},
    )
    assert list(active_df["證券代號"]) == ["2330"]
    assert list(delisted_df["證券代號"]) == ["1589", "9105"]


def test_month_range_spans_year_boundary():
    mod = _load_backfill()
    months = mod.month_range("2025-02", "2026-09")
    assert len(months) == 20
    assert months[0] == (2025, 2)
    assert months[-1] == (2026, 9)


def test_insert_ignore_rows_maps_exact_columns_and_types():
    mod = _load_backfill()
    captured: list[tuple[str, list[dict]]] = []

    class _FakeResult:
        def __init__(self, n: int):
            self.rowcount = n

    class _FakeConn:
        def execute(self, stmt, params):
            captured.append((str(stmt), params))
            return _FakeResult(len(params))

    df = pd.DataFrame([
        {
            "證券代號": "2330",
            "資料日期": "2025-03-01",
            "當月營收": 285957000.0,
            "上月營收": 260009000.0,
            "去年當月營收": None,
            "上月營收增減(%)": 9.98,
            "去年同月增減(%)": float("nan"),
            "當月累計營收": 839254000.0,
            "去年累計營收": 592644000.0,
            "前期比較增減(%)": 41.61,
        }
    ])
    conn = _FakeConn()
    assert mod.insert_ignore_rows(conn, "月營收資訊", df) == 1
    sql_a, params_a = captured[0]
    assert "INSERT IGNORE INTO `月營收資訊`" in sql_a
    assert params_a[0]["p0"] == "2330"
    assert params_a[0]["p1"] == "2025-03-01"
    assert params_a[0]["p2"] == 285957000 and type(params_a[0]["p2"]) is int
    assert params_a[0]["p4"] is None
    assert params_a[0]["p5"] == 9.98 and type(params_a[0]["p5"]) is float
    assert params_a[0]["p6"] is None
    assert "p10" not in params_a[0]

    del_date = dt.date(2026, 8, 15)
    assert mod.insert_ignore_rows(conn, "delete_月營收資訊", df, delisted_dates={"2330": del_date}) == 1
    sql_d, params_d = captured[1]
    assert "INSERT IGNORE INTO `delete_月營收資訊`" in sql_d
    assert "`delete_time`" in sql_d
    assert params_d[0]["p10"] == del_date
