"""MOPS quarterly statement parser used by tools/factor_lab (no network)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
import sys

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools" / "factor_lab"))

import fetch_quarterly_financials as mops  # noqa: E402

GENERAL = """<table><tr><th>公司代號</th><th>公司名稱</th><th>營業收入</th><th>營業毛利（毛損）</th>
<th>營業毛利（毛損）淨額</th><th>營業利益（損失）</th><th>基本每股盈餘（元）</th></tr>
<tr><td>1101</td><td>甲</td><td>1,000</td><td>300</td><td>290</td><td>(50)</td><td>-0.5</td></tr></table>"""
SECURITIES = """<table><tr><th>公司代號</th><th>公司名稱</th><th>營業利益</th><th>基本每股盈餘（元）</th></tr>
<tr><td>6005</td><td>乙</td><td>80</td><td>1.2</td></tr></table>"""


def test_parse_keeps_every_industry_and_flags_the_general_layout():
    frame = mops.parse_statement_html(f"<html>{GENERAL}{SECURITIES}</html>", "income").set_index("code")
    assert frame.loc["1101", "gross_profit"] == 290  # net of unrealised sales wins over the raw figure
    assert bool(frame.loc["1101", "general_industry"]) and not bool(frame.loc["6005", "general_industry"])
    assert pd.isna(frame.loc["6005", "revenue"]) and frame.loc["6005", "eps"] == pytest.approx(1.2)


def test_a_page_without_company_rows_is_an_error_not_an_empty_quarter():
    with pytest.raises(ValueError, match="no income table"):
        mops.parse_statement_html("<table><tr><th>訊息</th></tr><tr><td>查詢過於頻繁</td></tr></table>", "income")


def test_single_quarter_subtracts_and_never_guesses_a_missing_quarter():
    base = {field: float("nan") for field in mops.FLOW_FIELDS}
    rows = [{**base, "code": "1101", "year": 2025, "quarter": q, "revenue": r}
            for q, r in ((1, 100.0), (2, 250.0), (4, 700.0))]
    rows.append({**base, "code": "1102", "year": 2025, "quarter": 3, "revenue": 90.0})
    out = mops.single_quarter(pd.DataFrame(rows)).set_index(["code", "quarter"])["revenue_q"]
    assert out[("1101", 1)] == 100 and out[("1101", 2)] == 150
    assert pd.isna(out[("1101", 4)]) and pd.isna(out[("1102", 3)])


def test_availability_is_the_statutory_deadline():
    assert mops.statutory_deadline(2025, 4) == dt.date(2026, 3, 31)
    assert mops.statutory_deadline(2025, 3) == dt.date(2025, 11, 14)
    assert mops.quarter_range("2024Q4", "2025Q2") == [(2024, 4), (2025, 1), (2025, 2)]
    with pytest.raises(ValueError):
        mops.parse_quarter("2024-3")
