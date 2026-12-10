"""Official batch daily-deal parsers for TWSE MI_INDEX and TPEx dailyQuotes.

Pure functions (no DB / config / network imports) so all format-drift, date-mismatch,
and unit-conversion contracts can be unit tested offline.
"""
from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np
import pandas as pd
from stock.parsing import clean_comma, gregorian_to_roc_text

TWSE_MI_INDEX_URL = "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX"
TPEX_DAILY_QUOTES_URL = "https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotes"

COLUMNS = ["證券代號", "資料日期", "開盤", "最高", "最低", "收盤", "成交量"]
_TWSE_REQUIRED_FIELDS = {"證券代號", "成交股數", "開盤價", "最高價", "最低價", "收盤價"}
_TPEX_REQUIRED_FIELDS = {"代號", "開盤", "最高", "最低", "收盤", "成交股數"}


class DailyDealSourceError(RuntimeError):
    """官方日成交來源缺少目標交易日資料、日期不符或欄位改版，拒絕寫入。"""


def _to_date(value: dt.date | dt.datetime) -> dt.date:
    return value.date() if isinstance(value, dt.datetime) else value


def _to_number(value: Any) -> float:
    parsed = clean_comma(value, output_not_string=True, unparsable=np.nan)
    try:
        num = float(parsed)
    except (TypeError, ValueError):
        return np.nan
    return num if np.isfinite(num) else np.nan


def _normalize_valid_codes(valid_codes: Iterable[str] | None) -> set[str] | None:
    if valid_codes is None:
        return None
    return {str(code).strip() for code in valid_codes if str(code).strip()}


def twse_daily_deal_frame(
    payload: Mapping[str, Any],
    day: dt.date | dt.datetime,
    valid_codes: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Parse TWSE MI_INDEX (`type=ALLBUT0999`) response into `個股成交資訊` columns."""
    target = _to_date(day)
    if not isinstance(payload, Mapping):
        raise DailyDealSourceError(f"上市日成交回應格式錯誤 | 請求日={target}")

    stat = payload.get("stat")
    source_date = str(payload.get("date") or "").strip()
    tables = payload.get("tables") or []
    context = f"請求日={target} | stat={stat} | 來源日期={source_date}"

    if stat != "OK" or not isinstance(tables, list) or not tables:
        raise DailyDealSourceError(f"上市日成交沒有資料 | {context}")
    if source_date != target.strftime("%Y%m%d"):
        raise DailyDealSourceError(f"上市日成交回應日期不符 | {context}")

    quote_table = None
    for table in tables:
        if not isinstance(table, Mapping):
            continue
        fields = table.get("fields") or []
        if _TWSE_REQUIRED_FIELDS.issubset(set(fields)):
            quote_table = table
            break

    if quote_table is None:
        raise DailyDealSourceError(f"上市日成交欄位版面改變（找不到行情表）| {context}")

    rows = quote_table.get("data") or []
    if not rows:
        raise DailyDealSourceError(f"上市日成交資料列為空 | {context}")

    raw = pd.DataFrame(rows, columns=quote_table["fields"])
    raw["證券代號"] = raw["證券代號"].astype(str).str.strip()

    allowed = _normalize_valid_codes(valid_codes)
    if allowed is not None:
        raw = raw[raw["證券代號"].isin(allowed)]
    if raw.empty:
        raise DailyDealSourceError(f"上市日成交過濾主檔後無可用資料 | {context}")

    frame = pd.DataFrame(
        {
            "證券代號": raw["證券代號"].values,
            "資料日期": target.isoformat(),
            "開盤": raw["開盤價"].map(_to_number).values,
            "最高": raw["最高價"].map(_to_number).values,
            "最低": raw["最低價"].map(_to_number).values,
            "收盤": raw["收盤價"].map(_to_number).values,
            "成交量": (raw["成交股數"].map(_to_number) / 1000.0).values,
        },
        columns=COLUMNS,
    )
    return frame.drop_duplicates(subset=["證券代號", "資料日期"]).reset_index(drop=True)


def tpex_daily_deal_frame(
    payload: Mapping[str, Any],
    day: dt.date | dt.datetime,
    valid_codes: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Parse TPEx dailyQuotes response into `個股成交資訊` columns."""
    target = _to_date(day)
    if not isinstance(payload, Mapping):
        raise DailyDealSourceError(f"上櫃日成交回應格式錯誤 | 請求日={target}")

    stat = str(payload.get("stat") or "").strip()
    source_date = str(payload.get("date") or "").strip()
    tables = payload.get("tables") or []
    roc_date = gregorian_to_roc_text(target.strftime("%Y/%m/%d"))
    context = f"請求日={target} | stat={stat} | 來源日期={source_date}"

    if stat.lower() != "ok" or not isinstance(tables, list) or not tables:
        raise DailyDealSourceError(f"上櫃日成交沒有資料 | {context}")
    if source_date and source_date != target.strftime("%Y%m%d"):
        raise DailyDealSourceError(f"上櫃日成交回應日期不符 | {context}")

    quote_table = None
    for table in tables:
        if not isinstance(table, Mapping):
            continue
        fields = table.get("fields") or []
        if _TPEX_REQUIRED_FIELDS.issubset(set(fields)):
            quote_table = table
            break

    if quote_table is None:
        raise DailyDealSourceError(f"上櫃日成交欄位版面改變（找不到行情表）| {context}")

    table_date = str(quote_table.get("date") or "").strip()
    if table_date and table_date != roc_date:
        raise DailyDealSourceError(
            f"上櫃日成交回應日期不符 | {context} | 表格日期={table_date}"
        )

    rows = quote_table.get("data") or []
    if not rows:
        raise DailyDealSourceError(f"上櫃日成交沒有資料 | {context} | 筆數=0")

    raw = pd.DataFrame(rows, columns=quote_table["fields"])
    raw["證券代號"] = raw["代號"].astype(str).str.strip()

    allowed = _normalize_valid_codes(valid_codes)
    if allowed is not None:
        raw = raw[raw["證券代號"].isin(allowed)]
    if raw.empty:
        raise DailyDealSourceError(f"上櫃日成交過濾主檔後無可用資料 | {context}")

    frame = pd.DataFrame(
        {
            "證券代號": raw["證券代號"].values,
            "資料日期": target.isoformat(),
            "開盤": raw["開盤"].map(_to_number).values,
            "最高": raw["最高"].map(_to_number).values,
            "最低": raw["最低"].map(_to_number).values,
            "收盤": raw["收盤"].map(_to_number).values,
            "成交量": (raw["成交股數"].map(_to_number) / 1000.0).values,
        },
        columns=COLUMNS,
    )
    return frame.drop_duplicates(subset=["證券代號", "資料日期"]).reset_index(drop=True)
