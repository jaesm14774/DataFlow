"""Offline contract and parser tests for P0 official sources and retained fields."""

from __future__ import annotations

import datetime as dt
import json

import pytest

from source_extension import adapters, registry


def _source(key: str) -> dict:
    return registry.SOURCE_DEFINITIONS_BY_KEY[key]


def test_monthly_revenue_moved_off_intraday_and_all_contracts_valid():
    assert _source("twse_monthly_revenue")["schedule_hint"] == "daily"
    assert _source("tpex_monthly_revenue")["schedule_hint"] == "daily"
    for source in registry.SOURCE_DEFINITIONS:
        assert adapters.validate_source_contract(source), source["source_key"]
    for key in (
        "tpex_balance_sheet_basi",
        "tpex_balance_sheet_fh",
        "tpex_income_statement_basi",
        "tpex_income_statement_fh",
    ):
        assert key in registry.SOURCE_DEFINITIONS_BY_KEY
        assert registry.source_allows_empty_result(key)


def test_parse_roc_date_supports_delimited_single_digit_dates():
    assert adapters.parse_roc_date("115年6月8日") == dt.date(2026, 6, 8)
    assert adapters.parse_roc_date("115/12/21") == dt.date(2026, 12, 21)
    assert adapters.parse_roc_date("2026-6-8") == dt.date(2026, 6, 8)


def test_quarterly_financials_retain_extended_fields_in_value_text():
    is_src = _source("twse_income_statement_ci")
    is_rec = adapters._normalize_market_record(
        is_src,
        {
            "出表日期": "1151115",
            "年度": "115",
            "季別": "3",
            "公司代號": "2330",
            "公司名稱": "台積電",
            "營業收入": "750000000",
            "營業毛利（毛損）淨額": "420000000",
            "營業費用": "70000000",
            "營業利益（損失）": "350000000",
            "營業外收入及支出": "15000000",
            "稅前淨利（淨損）": "365000000",
            "本期淨利（淨損）": "320000000",
            "淨利（淨損）歸屬於母公司業主": "319000000",
            "基本每股盈餘（元）": "12.30",
        },
    )
    assert is_rec["quality_status"] == "ok"
    is_details = json.loads(is_rec["value_text"])
    assert is_details["gross_profit"] == 420000000.0
    assert is_details["operating_income"] == 350000000.0
    assert is_details["non_operating_income"] == 15000000.0

    bs_src = _source("twse_balance_sheet_ci")
    bs_rec = adapters._normalize_market_record(
        bs_src,
        {
            "出表日期": "1151115",
            "年度": "115",
            "季別": "3",
            "公司代號": "2330",
            "公司名稱": "台積電",
            "流動資產": "2000000",
            "非流動資產": "3000000",
            "資產總計": "5000000",
            "流動負債": "1000000",
            "非流動負債": "500000",
            "負債總計": "1500000",
            "股本": "259320",
            "保留盈餘": "3100000",
            "歸屬於母公司業主之權益合計": "3490000",
            "庫藏股票": "0",
            "權益總計": "3500000",
            "每股參考淨值": "135.20",
        },
    )
    bs_details = json.loads(bs_rec["value_text"])
    assert bs_details["share_capital"] == 259320.0
    assert bs_details["retained_earnings"] == 3100000.0
    assert bs_details["book_value_per_share"] == 135.2


def test_quote_and_insti_flow_retain_trade_count_and_dealer_split():
    quote_rec = adapters._normalize_market_record(
        _source("twse_equity_quotes_daily"),
        {
            "Date": "1151218",
            "Code": "2330",
            "Name": "台積電",
            "TradeVolume": "30000000",
            "TradeValue": "31500000000",
            "OpeningPrice": "1040",
            "HighestPrice": "1055",
            "LowestPrice": "1035",
            "ClosingPrice": "1050",
            "Change": "10",
            "Transaction": "45678",
        },
    )
    qd = json.loads(quote_rec["value_text"])
    assert qd["trade_value"] == 31500000000.0
    assert qd["transaction_count"] == 45678.0

    flow_rec = adapters._normalize_market_record(
        _source("tpex_institutional_flow_daily"),
        {
            "Date": "1151218",
            "SecuritiesCompanyCode": "6488",
            "CompanyName": "環球晶",
            "Foreign Investors include Mainland Area Investors (Foreign Dealers excluded)-Difference": "1000",
            "ForeignDealers-Difference": "0",
            "SecuritiesInvestmentTrustCompanies-Difference": "500",
            "Dealers-Difference": "300",
            "Dealers(Proprietary)-Difference": "400",
            "Dealers(Hedge)-Difference": "-100",
            "TotalDifference": "1800",
        },
    )
    fd = json.loads(flow_rec["value_text"])
    assert fd["dealers_proprietary_net_shares"] == 400.0
    assert fd["dealers_hedge_net_shares"] == -100.0


def test_exright_and_capital_reduction_parsers():
    twse_ex = adapters._normalize_twse_exright_table(
        _source("twse_exright_daily"),
        {
            "stat": "OK",
            "fields": ["資料日期", "股票代號", "股票名稱", "除權息前收盤價", "除權息參考價", "權值+息值", "權/息"],
            "data": [["115年12月21日", "00713", "元大台灣高息低波", "59.10", "57.85", "1.25", "息"]],
        },
        dt.date(2026, 12, 21),
    )
    assert len(twse_ex) == 1
    assert twse_ex[0]["effective_date"] == dt.date(2026, 12, 21)
    assert twse_ex[0]["metric_value"] == pytest.approx(57.85 / 59.10, rel=1e-6)
    assert adapters._normalize_twse_exright_table(
        _source("twse_exright_daily"), {"stat": "很抱歉，沒有符合條件的資料!"}, dt.date(2026, 12, 21)
    ) == []

    cap_red = adapters._normalize_twse_capital_reduction_table(
        _source("twse_capital_reduction_daily"),
        {
            "stat": "OK",
            "fields": ["恢復買賣日期", "股票代號", "名稱", "停止買賣前收盤價格", "恢復買賣參考價", "減資原因"],
            "data": [["115/12/21", "6141", "柏承", "26.75", "33.69", "彌補虧損"]],
        },
        dt.date(2026, 12, 21),
    )
    assert len(cap_red) == 1
    assert cap_red[0]["metric_value"] == pytest.approx(33.69 / 26.75, rel=1e-6)

    tpex_ex = adapters._normalize_market_record(
        _source("tpex_exright_daily"),
        {
            "Date": "1151221",
            "SecuritiesCompanyCode": "00697B",
            "CompanyName": "元大美債",
            "ClosePriceBeforeExRightsDiviend": "36.35",
            "ExRightsDiviendQuote": "36.02",
            "CashDividend": "0.33",
            "StockDividend": "0",
            "ExRightsDiviend": "除息",
        },
    )
    assert tpex_ex["quality_status"] == "ok"
    assert tpex_ex["metric_value"] == pytest.approx(36.02 / 36.35, rel=1e-6)


def test_pre_disposition_halt_delisted_and_taifex_and_regime_parsers():
    pre_twse = adapters._normalize_market_record(
        _source("twse_pre_disposition_daily"),
        {
            "Code": "2033",
            "Name": "佳大",
            "RecentlyMetAttentionSecuritiesCriteria": "115年12月8日至115年12月18日等九個營業日已有五次",
        },
    )
    assert pre_twse["effective_date"] == dt.date(2026, 12, 18)
    assert pre_twse["event_type"] == "trading_pre_disposition"

    halt_empty = adapters._normalize_market_record(
        _source("tpex_trading_halt_daily"),
        {"Date": "20261220", "SecuritiesCompanyCode": "", "CompanyName": "", "暫停交易": "", "恢復交易": ""},
    )
    assert halt_empty is None

    fut = adapters._normalize_taifex_position_record(
        _source("taifex_futures_daily"),
        {
            "Date": "20261218",
            "Contract": "MTX",
            "ContractMonth(Week)": "202701",
            "Open": "23000",
            "High": "23100",
            "Low": "22900",
            "Last": "23050",
            "Volume": "150000",
            "OpenInterest": "45000",
            "TradingSession": "一般",
        },
    )
    assert fut["entity_id"] == "MTX::202701::一般"
    assert fut["metric_value"] == 45000.0

    pcr = adapters._normalize_taifex_position_record(
        _source("taifex_put_call_ratio_daily"),
        {
            "Date": "20261218",
            "PutVolume": "406742",
            "CallVolume": "456156",
            "PutCallVolumeRatio%": "89.17",
            "PutOI": "30645",
            "CallOI": "80626",
            "PutCallOIRatio%": "38.01",
        },
    )
    assert pcr["metric_value"] == 38.01
    assert pcr["effective_date"] == dt.date(2026, 12, 18)

    sbl = adapters._normalize_twse_sbl_balance_total_table(
        _source("twse_sbl_balance_total_daily"),
        {
            "stat": "OK",
            "date": "20261218",
            "fields": ["證券代號", "證券名稱", "前日", "借券", "還券", "本日餘額", "收盤", "市值", "市場別"],
            "data": [["2330", "台積電", "10,000", "500", "200", "10,300", "1050", "10,815,000", "集中市場"]],
        },
        {("2330", "上市")},
        dt.date(2026, 12, 18),
    )
    assert len(sbl) == 1 and sbl[0]["metric_value"] == 10300.0

    breadth = adapters._normalize_twse_market_breadth_table(
        _source("twse_market_breadth_daily"),
        {
            "stat": "OK",
            "date": "20261218",
            "tables": [
                {"title": "漲跌證券數合計", "fields": ["類型", "整體市場", "股票"], "data": [
                    ["上漲(漲停)", "7,216(90)", "600(28)"],
                    ["下跌(跌停)", "5,140(106)", "411(2)"],
                    ["持平", "939", "69"],
                ]}
            ],
        },
        dt.date(2026, 12, 18),
    )
    bd = json.loads(breadth[0]["value_text"])
    assert bd["stock_advancers"] == 600 and bd["stock_limit_up"] == 28
    assert bd["stock_decliners"] == 411 and bd["stock_limit_down"] == 2

    bfi = adapters._normalize_twse_insti_amount_table(
        _source("twse_insti_amount_daily"),
        {
            "stat": "OK",
            "date": "20261218",
            "fields": ["單位名稱", "買進金額", "賣出金額", "買賣差額"],
            "data": [["投信", "5,000,000", "3,000,000", "2,000,000"]],
        },
        dt.date(2026, 12, 18),
    )
    assert bfi[0]["metric_value"] == 2000000.0

    sector = adapters._normalize_market_record(
        _source("tpex_sector_turnover_daily"),
        {"Date": "1151218", "Sector": "光電業", "TradeAmount": "3854752664", "TradeWeight": "5.27", " NumberOfSharesTraded": "49584936"},
    )
    assert json.loads(sector["value_text"])["shares_traded"] == 49584936.0

    delist = adapters._normalize_market_record(
        _source("twse_delisted_companies"),
        {"DelistingDate": "115/11/18", "Company": "永冠-KY", "Code": "1589"},
    )
    assert delist["effective_date"] == dt.date(2026, 11, 18) and delist["entity_id"] == "1589"
