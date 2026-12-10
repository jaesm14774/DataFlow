"""Offline regression tests for ETF expansion and official batch daily-deal/margin collectors."""
from __future__ import annotations

import datetime as dt
import math
from unittest.mock import MagicMock

import pandas as pd
import pytest
from stock import calculate_logic as calc_logic
from stock import collect_logic as cl
from stock import daily_deal_bulk, margin_bulk
from stock.parsing import is_common_equity_cfi, parse_isin_securities

DAY = dt.date(2026, 12, 10)
ROC_DAY = "115/12/10"

TWSE_ISIN_HTML = """
<html><body><table class="h4">
  <tr align="center"><td>有價證券代號及名稱 </td><td>國際證券辨識號碼(ISIN Code)</td><td>上市日</td><td>市場別</td><td>產業別</td><td>CFICode</td><td>備註</td></tr>
  <tr><td colspan="7"><b> 股票  </b></td></tr>
  <tr><td>2330\u3000台積電</td><td>TW0002330008</td><td>1994/09/05</td><td>上市</td><td>半導體業</td><td>ESVUFR</td><td></td></tr>
  <tr><td colspan="7"><b> 上市認購(售)權證  </b></td></tr>
  <tr><td>030001\u3000某權證</td><td>TW0000300010</td><td>2026/01/01</td><td>上市</td><td></td><td>RWXXXX</td><td></td></tr>
  <tr><td colspan="7"><b> 特別股  </b></td></tr>
  <tr><td>2881A\u3000富邦特</td><td>TW0002881A01</td><td>2016/05/01</td><td>上市</td><td>金融保險業</td><td>EPNNAR</td><td></td></tr>
  <tr><td colspan="7"><b> ETF  </b></td></tr>
  <tr><td>0050\u3000元大台灣50</td><td>TW0000050004</td><td>2003/06/30</td><td>上市</td><td></td><td>CEOGEU</td><td></td></tr>
  <tr><td>00631L\u3000元大台灣50正2</td><td>TW00000631L1</td><td>2014/10/31</td><td>上市</td><td></td><td>CEOILU</td><td></td></tr>
  <tr><td>00980A\u3000主動野村臺灣優選</td><td>TW00000980A1</td><td>2025/05/05</td><td>上市</td><td></td><td>CEOJEU</td><td></td></tr>
  <tr><td colspan="7"><b> ETN  </b></td></tr>
  <tr><td>020000\u3000富邦特選蘋果N</td><td>TW0000200000</td><td>2019/04/30</td><td>上市</td><td></td><td>DMXXXX</td><td></td></tr>
</table></body></html>
"""

# TPEx puts ETF *before* 股票 on strMode=4
TPEX_ISIN_HTML = """
<html><body><table class="h4">
  <tr align="center"><td>有價證券代號及名稱 </td><td>國際證券辨識號碼(ISIN Code)</td><td>上市日</td><td>市場別</td><td>產業別</td><td>CFICode</td><td>備註</td></tr>
  <tr><td colspan="7"><b> 上櫃認購(售)權證  </b></td></tr>
  <tr><td>700001\u3000上櫃權證</td><td>TW0007000010</td><td>2026/01/01</td><td>上櫃</td><td></td><td>RWXXXX</td><td></td></tr>
  <tr><td colspan="7"><b> ETF  </b></td></tr>
  <tr><td>00679B\u3000元大美債20年</td><td>TW00000679B8</td><td>2017/01/17</td><td>上櫃</td><td></td><td>CEOIBU</td><td></td></tr>
  <tr><td>00687C\u3000國泰20年美債+櫃U</td><td>TW00000687C9</td><td>2025/01/02</td><td>上櫃</td><td></td><td>CEOIBU</td><td></td></tr>
  <tr><td>00890B\u3000凱基ESG BBB 債 15+</td><td>TW00000890B3</td><td>2021/03/01</td><td>上櫃</td><td></td><td>CEOIBU</td><td></td></tr>
  <tr><td colspan="7"><b> 股票  </b></td></tr>
  <tr><td>3293\u3000鈊象</td><td>TW0003293007</td><td>2004/03/12</td><td>上櫃</td><td>文化創意業</td><td>ESVUFR</td><td></td></tr>
  <tr><td colspan="7"><b> 特別股  </b></td></tr>
  <tr><td>8349A\u3000恒耀甲特</td><td>TW0008349A01</td><td>2020/01/01</td><td>上櫃</td><td>鋼鐵工業</td><td>EPNNAR</td><td></td></tr>
</table></body></html>
"""


def _twse_mi_index_payload(date_str="20261210", rows=None, stat="OK"):
    fields = [
        "證券代號", "證券名稱", "成交股數", "成交筆數", "成交金額",
        "開盤價", "最高價", "最低價", "收盤價", "漲跌(+/-)", "漲跌價差",
        "最後揭示買價", "最後揭示買量", "最後揭示賣價", "最後揭示賣量", "本益比",
    ]
    default_rows = [
        ["2330", "台積電", "28,217,385", "50,000", "59,000,000,000", "2,160.00", "2,160.00", "2,110.00", "2,110.00", "-", "50.00", "2,110.00", "10", "2,115.00", "5", "25.0"],
        ["0050", "元大台灣50", "86,152,923", "40,000", "7,800,000,000", "92.75", "92.75", "90.65", "91.10", "-", "1.50", "91.10", "100", "91.15", "50", "0.00"],
        ["00631L", "元大台灣50正2", "417,745,672", "80,000", "10,200,000,000", "--", "--", "--", "--", "", "0.00", "--", "0", "--", "0", "0.00"],
        ["9999", "未收錄", "1,000", "1", "10,000", "10.00", "10.00", "10.00", "10.00", "", "0.00", "10.00", "1", "10.05", "1", "0.00"],
    ]
    return {
        "stat": stat,
        "date": date_str,
        "tables": [
            {"title": "價格指數", "fields": ["指數", "收盤指數"], "data": [["加權", "23000"]]},
            {"title": "每日收盤行情", "fields": fields, "data": default_rows if rows is None else rows},
        ],
    }


def _tpex_daily_quotes_payload(date_str="20261210", table_date=ROC_DAY, rows=None, stat="ok"):
    fields = [
        "代號", "名稱", "收盤", "漲跌", "開盤", "最高", "最低", "均價",
        "成交股數", "成交金額(元)", "成交筆數", "最後買價", "最後買量(張數)",
        "最後賣價", "最後賣量(張數)", "發行股數", "次日 參考價", "次日 漲停價", "次日 跌停價",
    ]
    default_rows = [
        ["3293", "鈊象", "818.00", "0.00", "825.00", "843.00", "816.00", "826.59", "3,507,458", "2,899,237,271", "1,200", "818", "1", "819", "1", "281,000,000", "818", "899", "737"],
        ["00679B", "元大美債20年", "26.54", "+0.19", "26.44", "26.60", "26.44", "26.53", "16,238,205", "430,752,757", "4,000", "26.54", "10", "26.55", "10", "10,000,000,000", "26.54", "29.19", "23.89"],
        ["00687C", "國泰20年美債+櫃U", "---", "---", "---", "---", "---", "---", "0", "0", "0", "---", "0", "---", "0", "1,000,000", "9.10", "10.01", "8.19"],
        ["700001", "某權證", "1.20", "0.00", "1.20", "1.20", "1.20", "1.20", "10,000", "12,000", "1", "1.20", "1", "1.21", "1", "10,000,000", "1.20", "1.32", "1.08"],
    ]
    return {
        "stat": stat,
        "date": date_str,
        "tables": [
            {"title": "上櫃股票行情", "date": table_date, "fields": fields, "data": default_rows if rows is None else rows},
            {"title": "管理股票", "date": None, "fields": fields, "data": []},
        ],
    }


def _twse_margin_payload(date_str="20261210", rows=None, stat="OK", fields=None):
    default_fields = [
        "代號", "名稱", "買進", "賣出", "現金償還", "前日餘額", "今日餘額", "次一營業日限額",
        "買進", "賣出", "現券償還", "前日餘額", "今日餘額", "次一營業日限額", "資券互抵", "註記",
    ]
    default_rows = [
        ["2330", "台積電", "290", "387", "13", "27,218", "27,108", "6,483,092", "0", "0", "0", "0", "0", "6,483,092", "0", ""],
        ["0050", "元大台灣50", "1,258", "520", "34", "44,659", "45,363", "6,667,500", "91", "109", "0", "678", "696", "6,667,500", "50", ""],
        ["00980A", "主動零限額測試", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "X"],
    ]
    return {
        "stat": stat,
        "date": date_str,
        "tables": [
            {"title": "信用交易統計", "fields": ["項目", "買進"], "data": [["融資", "1"]]},
            {"title": "融資融券彙總 (全部)", "fields": fields or default_fields, "data": default_rows if rows is None else rows},
        ],
    }


def _tpex_margin_payload(date_str="20261210", table_date=ROC_DAY, rows=None, stat="ok", fields=None):
    default_fields = [
        "代號", "名稱", "前資餘額(張)", "資買", "資賣", "現償", "資餘額", "資屬證金",
        "資使用率(%)", "資限額", "前券餘額(張)", "券賣", "券買", "券償", "券餘額",
        "券屬證金", "券使用率(%)", "券限額", "資券相抵(張)", "備註",
    ]
    default_rows = [
        # 8069: m_prev=10345, m_buy=786, m_sell=470, m_bal=10660, m_lim=273830, s_prev=61, s_sell=21, s_buy=7, s_bal=75
        ["8069", "元太", "10,345", "786", "470", "1", "10,660", "243", "3.89", "273,830", "61", "21", "7", "0", "75", "2", "0.02", "273,830", "23", ""],
        ["00679B", "元大美債20年", "2,329", "11", "45", "0", "2,295", "7", "0.16", "1,426,048", "0", "0", "0", "0", "0", "0", "0.0", "1,426,048", "0", ""],
    ]
    return {
        "stat": stat,
        "date": date_str,
        "tables": [
            {"title": "上櫃股票融資融券餘額", "date": table_date, "fields": fields or default_fields, "data": default_rows if rows is None else rows},
        ],
    }


# ---------- 1. ISIN parsing & CFI helpers ----------

def test_parse_isin_extracts_stocks_and_etfs_regardless_of_section_order():
    twse_df = parse_isin_securities(TWSE_ISIN_HTML)
    assert list(twse_df["有價證券代號"]) == ["2330", "0050", "00631L", "00980A"]
    assert all(code not in set(twse_df["有價證券代號"]) for code in ("030001", "2881A", "020000"))

    tpex_df = parse_isin_securities(TPEX_ISIN_HTML)
    assert list(tpex_df["有價證券代號"]) == ["00679B", "00687C", "00890B", "3293"]
    # Spaces inside ETF name must remain intact
    assert tpex_df.loc[tpex_df["有價證券代號"] == "00890B", "有價證券名稱"].iloc[0] == "凱基ESG BBB 債 15+"
    assert all(code not in set(tpex_df["有價證券代號"]) for code in ("700001", "8349A"))


def test_parse_isin_raises_when_required_section_missing():
    no_etf_html = TWSE_ISIN_HTML.replace("<b> ETF  </b>", "<b> 其他  </b>")
    with pytest.raises(ValueError, match="ETF"):
        parse_isin_securities(no_etf_html)
    with pytest.raises(ValueError, match='class="h4"'):
        parse_isin_securities("<html><body>empty</body></html>")


def test_is_common_equity_cfi_distinguishes_stocks_from_etfs():
    assert is_common_equity_cfi("ESVUFR") is True
    assert is_common_equity_cfi("ESVTFR") is True
    assert is_common_equity_cfi("CEOGEU") is False
    assert is_common_equity_cfi("CEOIBU") is False
    assert is_common_equity_cfi("") is False
    assert is_common_equity_cfi(None) is False


# ---------- 2. All-code collector & renew_info ETF guard ----------

def test_all_code_collector_keeps_etfs_in_master_but_excludes_from_renew_new_code(monkeypatch):
    class _Resp:
        def __init__(self, text):
            self.text = text

        def raise_for_status(self):
            return None

    def fake_get(url, **kwargs):
        return _Resp(TWSE_ISIN_HTML if "strMode=2" in url else TPEX_ISIN_HTML)

    old_master = pd.DataFrame({"證券代號": ["2330", "9998"]})
    monkeypatch.setattr(cl.requests, "get", fake_get)
    monkeypatch.setattr(cl.pd, "read_sql_query", lambda *a, **kw: old_master)

    obj = object.__new__(cl.StockAllCodeInfoCollectProcess)
    obj.engine = object()
    obj.collect()

    assert set(obj.result["證券代號"]) == {"2330", "3293", "0050", "00631L", "00980A", "00679B", "00687C", "00890B"}
    # Only new common equity (3293) is queued for MOPS company/geo-broker renewal
    assert obj.new_code == ["3293"]
    assert set(obj.new_etf_code) == {"0050", "00631L", "00980A", "00679B", "00687C", "00890B"}
    assert obj.delete_code == ["9998"]


def test_renew_info_skips_etf_without_calling_mops_lambda(monkeypatch):
    obj = object.__new__(cl.StockRenwInfoProcess)
    obj.engine = object()
    called = []
    monkeypatch.setattr(
        cl.pd, "read_sql_query", lambda *a, **kw: pd.DataFrame({"CFICode": ["CEOGEU"]})
    )
    monkeypatch.setattr(obj, "simulate_request", lambda event: called.append(event))

    obj.renew_info("0050")
    assert called == []


def test_renew_info_handles_mops_company_not_found_html_gracefully(monkeypatch):
    obj = object.__new__(cl.StockRenwInfoProcess)
    obj.engine = object()
    monkeypatch.setattr(
        cl.pd, "read_sql_query", lambda *a, **kw: pd.DataFrame({"CFICode": []})
    )
    monkeypatch.setattr(
        obj,
        "simulate_request",
        lambda event: {"text": "<html><body><h3>0050 之公司不存在！</h3></body></html>"},
    )
    # Must return cleanly instead of raising AttributeError on None.find_next('table')
    obj.renew_info("0050")


# ---------- 3. Daily deal official batch parsers ----------

def test_twse_daily_deal_frame_parses_stocks_and_etfs_and_converts_lots():
    frame = daily_deal_bulk.twse_daily_deal_frame(
        _twse_mi_index_payload(), DAY, valid_codes=["2330", "0050", "00631L"]
    ).set_index("證券代號")

    assert list(frame.index) == ["2330", "0050", "00631L"]
    assert set(frame["資料日期"]) == {"2026-12-10"}
    assert frame.loc["2330", "收盤"] == pytest.approx(2110.0)
    assert frame.loc["2330", "成交量"] == pytest.approx(28217.385)
    assert frame.loc["0050", "收盤"] == pytest.approx(91.10)
    assert frame.loc["0050", "成交量"] == pytest.approx(86152.923)
    assert math.isnan(frame.loc["00631L", "收盤"])


def test_tpex_daily_deal_frame_parses_stocks_and_etfs_and_excludes_warrants():
    frame = daily_deal_bulk.tpex_daily_deal_frame(
        _tpex_daily_quotes_payload(), DAY, valid_codes=["3293", "00679B", "00687C"]
    ).set_index("證券代號")

    assert list(frame.index) == ["3293", "00679B", "00687C"]
    assert "700001" not in frame.index
    assert frame.loc["3293", "收盤"] == pytest.approx(818.0)
    assert frame.loc["3293", "成交量"] == pytest.approx(3507.458)
    assert frame.loc["00679B", "收盤"] == pytest.approx(26.54)
    assert frame.loc["00679B", "成交量"] == pytest.approx(16238.205)
    assert math.isnan(frame.loc["00687C", "收盤"])


@pytest.mark.parametrize(
    "fn, payload, match",
    [
        (daily_deal_bulk.twse_daily_deal_frame, {"stat": "很抱歉，沒有符合條件的資料!", "tables": []}, "上市日成交沒有資料"),
        (daily_deal_bulk.twse_daily_deal_frame, _twse_mi_index_payload(date_str="20261209"), "回應日期不符"),
        (daily_deal_bulk.twse_daily_deal_frame, _twse_mi_index_payload(rows=[]), "資料列為空"),
        (daily_deal_bulk.tpex_daily_deal_frame, _tpex_daily_quotes_payload(rows=[]), "上櫃日成交沒有資料"),
        (daily_deal_bulk.tpex_daily_deal_frame, _tpex_daily_quotes_payload(table_date="115/12/09"), "回應日期不符"),
    ],
)
def test_daily_deal_parsers_reject_empty_or_mismatched_payloads(fn, payload, match):
    with pytest.raises(daily_deal_bulk.DailyDealSourceError, match=match):
        fn(payload, DAY)


# ---------- 4. Margin trade official batch parsers ----------

def test_twse_margin_frame_matches_exact_formulas_and_handles_zero_denominators():
    frame = margin_bulk.twse_margin_frame(
        _twse_margin_payload(), DAY, valid_codes=["2330", "0050", "00980A"]
    ).set_index("證券代號")

    assert list(frame.index) == ["2330", "0050", "00980A"]
    assert frame.loc["2330", "當日融資變化"] == -110
    assert frame.loc["2330", "融資剩餘額"] == 27108
    assert frame.loc["2330", "融資使用率"] == pytest.approx(0.42)
    assert frame.loc["2330", "券資比"] == pytest.approx(0.0)

    assert frame.loc["0050", "當日融資變化"] == 704
    assert frame.loc["0050", "當日融券變化"] == 18
    assert frame.loc["0050", "融資買進"] == 1258
    assert frame.loc["0050", "融資賣出"] == 520
    assert frame.loc["0050", "融券買進"] == 91
    assert frame.loc["0050", "融券賣出"] == 109
    assert frame.loc["0050", "融資使用率"] == pytest.approx(0.68)
    assert frame.loc["0050", "券資比"] == pytest.approx(1.53)

    # Zero denominator must yield 0.0, not inf/NaN
    assert frame.loc["00980A", "融資使用率"] == 0.0
    assert frame.loc["00980A", "券資比"] == 0.0


def test_tpex_margin_frame_maps_reversed_short_sell_buy_columns_correctly():
    frame = margin_bulk.tpex_margin_frame(
        _tpex_margin_payload(), DAY, valid_codes=["8069", "00679B"]
    ).set_index("證券代號")

    assert list(frame.index) == ["8069", "00679B"]
    assert frame.loc["8069", "當日融資變化"] == 315
    assert frame.loc["8069", "當日融券變化"] == 14
    assert frame.loc["8069", "融券賣出"] == 21
    assert frame.loc["8069", "融券買進"] == 7
    assert frame.loc["8069", "融資使用率"] == pytest.approx(3.89)
    assert frame.loc["8069", "券資比"] == pytest.approx(0.70)

    assert frame.loc["00679B", "當日融資變化"] == -34
    assert frame.loc["00679B", "融資剩餘額"] == 2295
    assert frame.loc["00679B", "融資使用率"] == pytest.approx(0.16)


def test_margin_published_probes_and_drift_rejection():
    assert margin_bulk.is_twse_margin_published(_twse_margin_payload(), DAY) is True
    assert margin_bulk.is_twse_margin_published({"stat": "很抱歉，沒有符合條件的資料", "tables": []}, DAY) is False
    assert margin_bulk.is_tpex_margin_published(_tpex_margin_payload(), DAY) is True
    assert margin_bulk.is_tpex_margin_published(_tpex_margin_payload(rows=[]), DAY) is False

    with pytest.raises(margin_bulk.MarginSourceError, match="欄位版面改變"):
        margin_bulk.twse_margin_frame(_twse_margin_payload(fields=["代號", "名稱"]), DAY)
    with pytest.raises(margin_bulk.MarginSourceError, match="欄位版面改變"):
        margin_bulk.tpex_margin_frame(_tpex_margin_payload(fields=["代號", "名稱"]), DAY)


def test_margin_daily_process_collects_both_markets_and_probes_official_ready(monkeypatch):
    obj = object.__new__(cl.StockMarginTradeDailyProcess)
    obj.app_name = "stock_margin_trade_daily"
    obj.target_date = DAY
    obj.twse_codes = {"2330", "0050"}
    obj.tpex_codes = {"8069", "00679B"}
    monkeypatch.setattr(obj, "fetch_twse_margin_payload", lambda day: _twse_margin_payload())
    monkeypatch.setattr(obj, "fetch_tpex_margin_payload", lambda day: _tpex_margin_payload())

    assert obj.is_source_ready() is True
    obj.collect()
    assert len(obj.result) == 1
    assert set(obj.result[0]["證券代號"]) == {"2330", "0050", "8069", "00679B"}


# ---------- 5. Isolation walls (broker, weekly recommendation, market_signals) ----------

def test_broker_collector_sql_filters_common_equities_only():
    import inspect

    source = inspect.getsource(cl.StockBrokerInOutTWSECollectProcess.__init__)
    assert "CFICode like 'ES%%'" in source


def test_weekly_recommendations_exclude_etfs_from_watchlist(monkeypatch):
    all_code_info = pd.DataFrame({
        "證券代號": ["2330", "0050"],
        "證券名稱": ["台積電", "元大台灣50"],
        "CFICode": ["ESVUFR", "CEOGEU"],
        "產業別": ["半導體業", ""],
        "市場別": ["上市", "上市"],
    })
    company_info = pd.DataFrame({
        "證券代號": ["2330"],
        "公司名稱": ["台積電"],
        "已發行普通股數": ["25,932,070,992股"],
        "主要經營業務": ["晶圓代工"],
        "公司地址": ["新竹科學園區"],
    })
    major_rows = pd.DataFrame({
        "資料日期": ["20261128", "20261205", "20261128", "20261205"],
        "證券代號": ["2330", "2330", "0050", "0050"],
        ">400張大股東持有百分比": [80.0, 83.0, 40.0, 46.0],
        ">1000張大股東持有百分比": [75.0, 78.0, 35.0, 41.0],
    })

    def fake_sql(query, engine):
        if "公司資訊" in query:
            return company_info.copy()
        if "全證券代碼相關資料表" in query:
            return all_code_info.copy()
        return major_rows.copy()

    monkeypatch.setattr(calc_logic.pd, "read_sql_query", fake_sql)
    proc = object.__new__(calc_logic.StockMajorHolderRecommendationListProcess)
    proc.engine = MagicMock()
    proc.lastest_date = ["20261205", "20261128"]
    proc.load()
    proc.calculate()
    assert list(proc.result["證券代號"]) == ["2330"]
    assert "0050" not in set(proc.result["證券代號"])


def test_daily_deal_collector_uses_batch_for_twse_and_tpex(monkeypatch):
    twse_obj = object.__new__(cl.StockAllCodeDailyDealInfoCollectProcess)
    twse_obj._type = "twse"
    twse_obj.really_date = DAY
    twse_obj._diff_table_name = "股票模板_diff"
    twse_obj.cursor = MagicMock()
    twse_obj.conn = MagicMock()
    twse_obj.all_code_info = pd.DataFrame({"證券代號": ["2330", "0050", "3293"], "市場別": ["上市", "上市", "上櫃"]})
    monkeypatch.setattr(twse_obj, "fetch_twse_payload", lambda: _twse_mi_index_payload())
    twse_obj.collect()
    assert len(twse_obj.result) == 1
    assert set(twse_obj.result[0]["證券代號"]) == {"2330", "0050"}

    tpex_obj = object.__new__(cl.StockAllCodeDailyDealInfoCollectProcess)
    tpex_obj._type = "tpex"
    tpex_obj.really_date = DAY
    tpex_obj._diff_table_name = "股票模板_diff2"
    tpex_obj.cursor = MagicMock()
    tpex_obj.conn = MagicMock()
    tpex_obj.all_code_info = pd.DataFrame({"證券代號": ["2330", "3293", "00679B"], "市場別": ["上市", "上櫃", "上櫃"]})
    monkeypatch.setattr(tpex_obj, "fetch_tpex_payload", lambda: _tpex_daily_quotes_payload())
    tpex_obj.collect()
    assert len(tpex_obj.result) == 1
    assert set(tpex_obj.result[0]["證券代號"]) == {"3293", "00679B"}


def test_weekly_margin_collector_backfills_recent_sessions_via_batch(monkeypatch):
    obj = object.__new__(cl.StockMarginTradeCollectProcess)
    obj.app_name = "stock_margin_trade"
    obj.twse_codes = {"2330", "0050"}
    obj.tpex_codes = {"8069", "00679B"}
    sessions = [dt.date(2026, 12, 9), dt.date(2026, 12, 10)]
    monkeypatch.setattr(obj, "_recent_trading_dates", lambda: sessions)
    monkeypatch.setattr(cl.time, "sleep", lambda *_: None)
    monkeypatch.setattr(
        obj,
        "fetch_twse_margin_payload",
        lambda day: _twse_margin_payload(date_str=day.strftime("%Y%m%d")),
    )
    monkeypatch.setattr(
        obj,
        "fetch_tpex_margin_payload",
        lambda day: _tpex_margin_payload(
            date_str=day.strftime("%Y%m%d"),
            table_date=f"{day.year - 1911}/{day.month:02d}/{day.day:02d}",
        ),
    )

    obj.collect()
    assert len(obj.result) == 2
    combined = pd.concat(obj.result, ignore_index=True)
    assert set(combined["資料日期"]) == {"2026-12-09", "2026-12-10"}
    assert set(combined["證券代號"]) == {"2330", "0050", "8069", "00679B"}


def test_market_signals_master_query_restricts_to_common_equities():
    import ast
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "dags/source_extension/market_signals.py"
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    fn_node = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "_load_daily_candidates"
    )
    fn_text = ast.get_source_segment(source, fn_node) or ""
    assert "FROM 全證券代碼相關資料表" in fn_text
    assert "CFICode LIKE 'ES%'" in fn_text
