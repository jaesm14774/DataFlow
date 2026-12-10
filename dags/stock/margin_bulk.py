"""Official batch margin-trade (融資融券) parsers for TWSE MI_MARGN and TPEx margin/balance.

Pure functions (no DB / config / network imports). Replaces per-code MoneyDJ scraping
while matching all 10 numeric columns 100% and adding ETF coverage.
"""
from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np
import pandas as pd
from stock.parsing import clean_comma, gregorian_to_roc_text

TWSE_MI_MARGN_URL = "https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN"
TPEX_MARGIN_BALANCE_URL = "https://www.tpex.org.tw/www/zh-tw/margin/balance"

COLUMNS = [
    "資料日期",
    "證券代號",
    "當日融資變化",
    "當日融券變化",
    "融資剩餘額",
    "融券剩餘額",
    "券資比",
    "融資買進",
    "融資賣出",
    "融資使用率",
    "融券賣出",
    "融券買進",
]


class MarginSourceError(RuntimeError):
    """官方融資融券來源缺漏目標交易日資料、日期不符或欄位版面改變。"""


def _to_date(value: dt.date | dt.datetime) -> dt.date:
    return value.date() if isinstance(value, dt.datetime) else value


def _normalize_valid_codes(valid_codes: Iterable[str] | None) -> set[str] | None:
    if valid_codes is None:
        return None
    return {str(code).strip() for code in valid_codes if str(code).strip()}


def _to_int_series(values: Iterable[Any], column_name: str, context: str) -> pd.Series:
    parsed = pd.Series(
        [clean_comma(v, output_not_string=True, unparsable=np.nan) for v in values],
        dtype="float64",
    )
    invalid = int(parsed.isna().sum())
    if invalid:
        raise MarginSourceError(
            f"融資融券來源含非數字格 | 欄位={column_name} | 異常筆數={invalid} | {context}"
        )
    return parsed.round().astype("int64")


def _safe_ratio_pct(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    denom = denominator.astype("float64")
    num = numerator.astype("float64")
    ratio = np.where(denom > 0, (num / denom) * 100.0, 0.0)
    return pd.Series(np.round(ratio, 2), dtype="float64")


def _find_twse_margin_table(tables: list[Any]) -> Mapping[str, Any] | None:
    for table in tables:
        if not isinstance(table, Mapping):
            continue
        fields = [str(f).strip() for f in (table.get("fields") or [])]
        if (
            len(fields) >= 15
            and fields[0] == "代號"
            and fields[2:7] == ["買進", "賣出", "現金償還", "前日餘額", "今日餘額"]
            and "限額" in fields[7]
            and fields[8:13] == ["買進", "賣出", "現券償還", "前日餘額", "今日餘額"]
        ):
            return table
    return None


def _find_tpex_margin_table(tables: list[Any]) -> Mapping[str, Any] | None:
    for table in tables:
        if not isinstance(table, Mapping):
            continue
        fields = [str(f).strip() for f in (table.get("fields") or [])]
        if (
            len(fields) >= 18
            and fields[0] == "代號"
            and fields[2:7] == ["前資餘額(張)", "資買", "資賣", "現償", "資餘額"]
            and fields[9:15] == ["資限額", "前券餘額(張)", "券賣", "券買", "券償", "券餘額"]
        ):
            return table
    return None


def is_twse_margin_published(payload: Mapping[str, Any], day: dt.date | dt.datetime) -> bool:
    """True when TWSE MI_MARGN has published non-empty rows for `day`."""
    try:
        frame = twse_margin_frame(payload, day)
        return not frame.empty
    except MarginSourceError:
        return False


def is_tpex_margin_published(payload: Mapping[str, Any], day: dt.date | dt.datetime) -> bool:
    """True when TPEx margin/balance has published non-empty rows for `day`."""
    try:
        frame = tpex_margin_frame(payload, day)
        return not frame.empty
    except MarginSourceError:
        return False


def twse_margin_frame(
    payload: Mapping[str, Any],
    day: dt.date | dt.datetime,
    valid_codes: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Parse TWSE MI_MARGN (`selectType=ALL`) response into `融資融券` columns."""
    target = _to_date(day)
    if not isinstance(payload, Mapping):
        raise MarginSourceError(f"上市融資融券回應格式錯誤 | 請求日={target}")

    stat = payload.get("stat")
    source_date = str(payload.get("date") or "").strip()
    tables = payload.get("tables") or []
    context = f"請求日={target} | stat={stat} | 來源日期={source_date}"

    if stat != "OK" or not isinstance(tables, list) or not tables:
        raise MarginSourceError(f"上市融資融券沒有資料 | {context}")
    if source_date != target.strftime("%Y%m%d"):
        raise MarginSourceError(f"上市融資融券回應日期不符 | {context}")

    table = _find_twse_margin_table(tables)
    if table is None:
        raise MarginSourceError(f"上市融資融券欄位版面改變 | {context}")

    rows = table.get("data") or []
    if not rows:
        raise MarginSourceError(f"上市融資融券資料列為空 | {context}")

    allowed = _normalize_valid_codes(valid_codes)
    filtered = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 15:
            continue
        code = str(row[0]).strip()
        if not code:
            continue
        if allowed is not None and code not in allowed:
            continue
        filtered.append((code, row))

    if not filtered:
        raise MarginSourceError(f"上市融資融券過濾主檔後無可用資料 | {context}")

    codes = [item[0] for item in filtered]
    data_rows = [item[1] for item in filtered]

    m_buy = _to_int_series((r[2] for r in data_rows), "融資買進", context)
    m_sell = _to_int_series((r[3] for r in data_rows), "融資賣出", context)
    m_prev = _to_int_series((r[5] for r in data_rows), "融資前日餘額", context)
    m_bal = _to_int_series((r[6] for r in data_rows), "融資剩餘額", context)
    m_lim = _to_int_series((r[7] for r in data_rows), "融資限額", context)
    s_buy = _to_int_series((r[8] for r in data_rows), "融券買進", context)
    s_sell = _to_int_series((r[9] for r in data_rows), "融券賣出", context)
    s_prev = _to_int_series((r[11] for r in data_rows), "融券前日餘額", context)
    s_bal = _to_int_series((r[12] for r in data_rows), "融券剩餘額", context)

    frame = pd.DataFrame(
        {
            "資料日期": target.isoformat(),
            "證券代號": codes,
            "當日融資變化": (m_bal - m_prev).values,
            "當日融券變化": (s_bal - s_prev).values,
            "融資剩餘額": m_bal.values,
            "融券剩餘額": s_bal.values,
            "券資比": _safe_ratio_pct(s_bal, m_bal).values,
            "融資買進": m_buy.values,
            "融資賣出": m_sell.values,
            "融資使用率": _safe_ratio_pct(m_bal, m_lim).values,
            "融券賣出": s_sell.values,
            "融券買進": s_buy.values,
        },
        columns=COLUMNS,
    )
    return frame.drop_duplicates(subset=["證券代號", "資料日期"]).reset_index(drop=True)


def tpex_margin_frame(
    payload: Mapping[str, Any],
    day: dt.date | dt.datetime,
    valid_codes: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Parse TPEx margin/balance response into `融資融券` columns."""
    target = _to_date(day)
    if not isinstance(payload, Mapping):
        raise MarginSourceError(f"上櫃融資融券回應格式錯誤 | 請求日={target}")

    stat = str(payload.get("stat") or "").strip()
    source_date = str(payload.get("date") or "").strip()
    tables = payload.get("tables") or []
    roc_date = gregorian_to_roc_text(target.strftime("%Y/%m/%d"))
    context = f"請求日={target} | stat={stat} | 來源日期={source_date}"

    if stat.lower() != "ok" or not isinstance(tables, list) or not tables:
        raise MarginSourceError(f"上櫃融資融券沒有資料 | {context}")
    if source_date and source_date != target.strftime("%Y%m%d"):
        raise MarginSourceError(f"上櫃融資融券回應日期不符 | {context}")

    table = _find_tpex_margin_table(tables)
    if table is None:
        raise MarginSourceError(f"上櫃融資融券欄位版面改變 | {context}")

    table_date = str(table.get("date") or "").strip()
    if table_date and table_date != roc_date:
        raise MarginSourceError(
            f"上櫃融資融券回應日期不符 | {context} | 表格日期={table_date}"
        )

    rows = table.get("data") or []
    if not rows:
        raise MarginSourceError(f"上櫃融資融券沒有資料 | {context} | 筆數=0")

    allowed = _normalize_valid_codes(valid_codes)
    filtered = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 18:
            continue
        code = str(row[0]).strip()
        if not code:
            continue
        if allowed is not None and code not in allowed:
            continue
        filtered.append((code, row))

    if not filtered:
        raise MarginSourceError(f"上櫃融資融券過濾主檔後無可用資料 | {context}")

    codes = [item[0] for item in filtered]
    data_rows = [item[1] for item in filtered]

    # Note: TPEx column order is 券賣(11) then 券買(12), opposite of TWSE MI_MARGN.
    m_prev = _to_int_series((r[2] for r in data_rows), "前資餘額(張)", context)
    m_buy = _to_int_series((r[3] for r in data_rows), "資買", context)
    m_sell = _to_int_series((r[4] for r in data_rows), "資賣", context)
    m_bal = _to_int_series((r[6] for r in data_rows), "資餘額", context)
    m_lim = _to_int_series((r[9] for r in data_rows), "資限額", context)
    s_prev = _to_int_series((r[10] for r in data_rows), "前券餘額(張)", context)
    s_sell = _to_int_series((r[11] for r in data_rows), "券賣", context)
    s_buy = _to_int_series((r[12] for r in data_rows), "券買", context)
    s_bal = _to_int_series((r[14] for r in data_rows), "券餘額", context)

    frame = pd.DataFrame(
        {
            "資料日期": target.isoformat(),
            "證券代號": codes,
            "當日融資變化": (m_bal - m_prev).values,
            "當日融券變化": (s_bal - s_prev).values,
            "融資剩餘額": m_bal.values,
            "融券剩餘額": s_bal.values,
            "券資比": _safe_ratio_pct(s_bal, m_bal).values,
            "融資買進": m_buy.values,
            "融資賣出": m_sell.values,
            "融資使用率": _safe_ratio_pct(m_bal, m_lim).values,
            "融券賣出": s_sell.values,
            "融券買進": s_buy.values,
        },
        columns=COLUMNS,
    )
    return frame.drop_duplicates(subset=["證券代號", "資料日期"]).reset_index(drop=True)
