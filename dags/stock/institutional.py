"""官方三大法人回應的解析與驗收規則（純函數，不依賴 config / DB / 網路）。

任一市場沒有回傳指定交易日的資料就丟出 InstitutionalSourceError：寧可讓任務失敗，
也不要寫入 0 筆或只寫入單一市場卻回報成功。
"""

from __future__ import annotations

import datetime as dt

import pandas as pd

from stock.parsing import gregorian_to_roc_text

# 現行上櫃版面：欄名重複，只能依位置命名
_TPEX_FIELDS = (
    ['代號', '名稱']
    + ['買進股數', '賣出股數', '買賣超股數'] * 7
    + ['三大法人買賣超股數合計']
)
_TPEX_COLUMNS = [
    '證券代號', '證券名稱',
    '外陸資買進股數(不含外資自營商)', '外陸資賣出股數(不含外資自營商)', '外陸資買賣超股數(不含外資自營商)',
    '外資自營商買進股數', '外資自營商賣出股數', '外資自營商買賣超股數',
    '外資及陸資買進股數', '外資及陸資賣出股數', '外資及陸資買賣超股數',
    '投信買進股數', '投信賣出股數', '投信買賣超股數',
    '自營商買進股數(自行買賣)', '自營商賣出股數(自行買賣)', '自營商買賣超股數(自行買賣)',
    '自營商買進股數(避險)', '自營商賣出股數(避險)', '自營商買賣超股數(避險)',
    '自營商買進股數', '自營商賣出股數', '自營商買賣超股數',
    '三大法人買賣超股數',
]
# 舊上櫃版面（2017 年的交易日仍以此格式回傳）：沒有外資自營商分項，用字也不同
_TPEX_LEGACY_FIELDS = [
    '代號', '名稱', '外資及陸資買股數', '外資及陸資賣股數', '外資及陸資淨買股數',
    '投信買進股數', '投信賣股數', '投信淨買股數', '自營淨買股數',
    '自營商(自行買賣)買股數', '自營商(自行買賣)賣股數', '自營商(自行買賣)淨買股數',
    '自營商(避險)買股數', '自營商(避險)賣股數', '自營商(避險)淨買股數',
    '三大法人買賣超股數',
]
_TPEX_LEGACY_COLUMNS = [
    '證券代號', '證券名稱', '外資買進股數', '外資賣出股數', '外資買賣超股數',
    '投信買進股數', '投信賣出股數', '投信買賣超股數', '自營商買賣超股數',
    '自營商買進股數(自行買賣)', '自營商賣出股數(自行買賣)', '自營商買賣超股數(自行買賣)',
    '自營商買進股數(避險)', '自營商賣出股數(避險)', '自營商買賣超股數(避險)',
    '三大法人買賣超股數',
]


class InstitutionalSourceError(RuntimeError):
    """來源沒有給出指定交易日的完整資料，本次不得寫入任何一筆。"""


def tpex_request_date(day: dt.date) -> str:
    return gregorian_to_roc_text(day.strftime('%Y/%m/%d'))


def twse_frame(payload: dict, day: dt.date) -> pd.DataFrame:
    """上市 T86 回應 -> 原始欄名的 DataFrame（含資料日期）。"""
    stat = payload.get('stat')
    source_date = payload.get('date')
    fields = payload.get('fields')
    rows = payload.get('data')
    context = f'請求日={day} | stat={stat} | 來源日期={source_date} | 筆數={len(rows or [])}'

    if stat != 'OK' or not fields or not rows:
        raise InstitutionalSourceError(f'上市三大法人沒有資料 | {context}')
    if source_date != day.strftime('%Y%m%d'):
        raise InstitutionalSourceError(f'上市三大法人回應日期不符 | {context}')

    frame = pd.DataFrame(rows, columns=fields)
    frame['資料日期'] = day.isoformat()
    return frame


def tpex_frame(payload: dict, day: dt.date) -> pd.DataFrame:
    """上櫃 dailyTrade 回應 -> 統一欄名的 DataFrame（含資料日期）。"""
    tables = payload.get('tables') or []
    # 舊版面把資料放在第二個 table，第一個是空物件
    table = next((t for t in tables if t.get('data')), None)
    context = f"請求日={day} | stat={payload.get('stat')} | 來源日期={payload.get('date')}"

    if table is None:
        raise InstitutionalSourceError(f'上櫃三大法人沒有資料 | {context} | 筆數=0')
    if table.get('date') != tpex_request_date(day):
        raise InstitutionalSourceError(f"上櫃三大法人回應日期不符 | {context} | 表格日期={table.get('date')}")

    fields = table.get('fields')
    if fields == _TPEX_FIELDS:
        columns = _TPEX_COLUMNS
    elif fields == _TPEX_LEGACY_FIELDS:
        columns = _TPEX_LEGACY_COLUMNS
    else:
        raise InstitutionalSourceError(f'上櫃三大法人欄位版面改變 | {context} | 欄位={fields}')

    frame = pd.DataFrame(table['data'], columns=columns)
    frame['資料日期'] = day.isoformat()
    return frame
