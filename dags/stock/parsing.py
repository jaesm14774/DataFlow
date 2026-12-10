"""股票資料共用的純函數（不依賴 config / DB），collect 與 calculate 兩邊共用。"""
import datetime
import re
from collections.abc import Iterable

import numpy as np
import pandas as pd
from bs4 import BeautifulSoup

KEEP = object()  # clean_comma(unparsable=KEEP)：無法轉成數字時保留原字串
ISIN_COLUMNS = [
    '有價證券代號',
    '有價證券名稱',
    '國際證券辨識號碼(ISIN Code)',
    '上市日',
    '市場別',
    '產業別',
    'CFICode',
    '備註',
]
DEFAULT_ISIN_SECTIONS = ('股票', 'ETF')


def clean_comma(txt, output_not_string=False, unparsable=np.nan):
    """清除千分位逗號。

    output_not_string=True 時強制轉數字(先 int 再 float)；
    無法轉換時回傳 unparsable（預設 np.nan，傳 KEEP 則回傳清除逗號後的原字串）。
    """
    try:
        txt = str(txt).strip()
    except Exception:
        pass

    if not isinstance(txt, str):
        return txt

    txt = txt.replace(',', '')
    if not output_not_string:
        return txt

    try:
        return int(txt)
    except Exception:
        try:
            return float(txt)
        except Exception:
            return txt if unparsable is KEEP else unparsable


def make_regular_date_format(dt):
    """民國 9 碼('112/01/02')或西元 10 碼日期 -> 'YYYY-MM-DD'，其餘格式 raise ValueError。"""
    if isinstance(dt, datetime.datetime):
        dt = str(dt)

    if len(dt) == 9:  # 民國轉西元
        dt = f'{int(dt[:3]) + 1911}{dt[3:]}'
    elif len(dt) == 10:  # 西元年
        pass
    else:
        raise ValueError(f'沒看過的日期格式: {dt}')

    return dt.replace('/', '-')


def roc_to_gregorian_text(t):
    """'112/01/02' -> '2023/01/02'（只轉換開頭的年份）。"""
    year = re.search(string=t, pattern=r'^(\d+)/').group(1)
    return re.sub(string=t, pattern=year, repl=str(int(year) + 1911))


def gregorian_to_roc_text(t):
    """'2023/01/02' -> '112/01/02'（只轉換開頭的年份）。"""
    year = re.search(string=t, pattern=r'^(\d+)/').group(1)
    return re.sub(string=t, pattern=year, repl=str(int(year) - 1911))


def is_common_equity_cfi(cfi_code) -> bool:
    """ISO 10962 CFI code: 普通股為 ES*（如 ESVUFR/ESVTFR），ETF 為 CE*。"""
    return str(cfi_code or '').strip().upper().startswith('ES')


def parse_isin_securities(
    html: str,
    included_sections: Iterable[str] = DEFAULT_ISIN_SECTIONS,
    *,
    require_all_sections: bool = True,
) -> pd.DataFrame:
    """依 ISIN 網頁 `<table class="h4">` 內 `<b>` 區段標題擷取指定類別證券（預設「股票」與「ETF」）。

    不依賴區段先後順序（上市 ETF 在股票之後，上櫃 ETF 在股票之前），
    並於網頁改版導致缺少表格或指定區段為空時拋出 ValueError。
    """
    sections = tuple(str(s).strip() for s in included_sections if str(s).strip())
    if not sections:
        raise ValueError('included_sections 不可為空')
    section_set = set(sections)

    soup = BeautifulSoup(html or '', 'lxml')
    table = soup.find('table', class_='h4')
    if table is None:
        raise ValueError('ISIN 網頁找不到 class="h4" 的證券代碼表')

    current_section = None
    counts = {sec: 0 for sec in sections}
    records = []
    for row in table.find_all('tr'):
        tds = row.find_all('td')
        bold = row.find('b')
        if bold is not None and len(tds) == 1:
            current_section = bold.text.strip()
            continue
        if len(tds) != 7 or current_section not in section_set:
            continue

        code_and_name = tds[0].text.strip()
        if '\u3000' in code_and_name:
            code, name = code_and_name.split('\u3000', 1)
        else:
            parts = code_and_name.split(None, 1)
            if len(parts) < 2:
                continue
            code, name = parts[0], parts[1]

        code = clean_comma(code)
        name = name.strip()
        if not code:
            continue

        records.append({
            '有價證券代號': code,
            '有價證券名稱': name,
            '國際證券辨識號碼(ISIN Code)': tds[1].text.strip(),
            '上市日': tds[2].text.strip(),
            '市場別': tds[3].text.strip(),
            '產業別': tds[4].text.strip(),
            'CFICode': tds[5].text.strip(),
            '備註': tds[6].text.strip(),
        })
        counts[current_section] += 1

    if require_all_sections:
        missing = [sec for sec in sections if counts.get(sec, 0) == 0]
        if missing:
            raise ValueError(f'ISIN 網頁缺少必要區段或筆數為 0: {missing}')

    if not records:
        raise ValueError(f'ISIN 網頁未解析出任何符合 {sections} 的證券資料')

    return pd.DataFrame(records, columns=ISIN_COLUMNS)
