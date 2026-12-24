"""Unit tests for total-return adjustments, delisted UNION ALL, limit-up masking, digest context, and portfolio alerts."""

from __future__ import annotations

import datetime as dt
import json

import numpy as np
import pandas as pd
import pytest

import portfolio_alerts
from source_extension import (
    digest_context,
    rule_detection,
    signal_rules,
    validated_signals,
    validated_tracking,
)


def test_build_adjusted_close_restores_ex_dividend_total_return():
    dates = pd.bdate_range("2026-07-01", periods=5)
    # 100 -> 100 -> ex-div 10 NTD on day 2 (ref 90, closes 90) -> 90 -> 99 (+10% after ex-div)
    close = pd.DataFrame({"2330": [100.0, 100.0, 90.0, 90.0, 99.0]}, index=dates)
    ca = pd.DataFrame([{"date": dates[2], "code": "2330", "adj_factor": 0.90}])
    adj = signal_rules.build_adjusted_close(close, ca)
    # Return from day 0 (before ex-div) to day 2 (ex-div day) should be 0%, not -10%
    assert adj.loc[dates[2], "2330"] / adj.loc[dates[0], "2330"] - 1.0 == pytest.approx(0.0, abs=1e-6)
    # Return from day 0 to day 4 should be +10%
    assert adj.loc[dates[4], "2330"] / adj.loc[dates[0], "2330"] - 1.0 == pytest.approx(0.10, abs=1e-6)


def test_locked_limit_up_entry_is_excluded_from_forward_returns():
    dates = pd.bdate_range("2026-01-02", periods=30)
    rows = []
    for idx, d in enumerate(dates):
        if idx == 10:
            # Signal day t=10 -> t+1=11 is locked limit-up (+10% with high==low==close)
            rows.append({"date": d, "code": "2330", "close": 100.0, "high": 102.0, "low": 98.0, "vol": 2000.0})
        elif idx == 11:
            rows.append({"date": d, "code": "2330", "close": 110.0, "high": 110.0, "low": 110.0, "vol": 2000.0})
        else:
            rows.append({"date": d, "code": "2330", "close": 100.0, "high": 101.0, "low": 99.0, "vol": 2000.0})
    price = pd.DataFrame(rows)
    panel_raw = signal_rules.compute_panel(price, exclude_locked_limit_up=False)
    panel_filt = signal_rules.compute_panel(price, exclude_locked_limit_up=True)
    assert pd.notna(panel_raw.forward[5].loc[dates[10], "2330"])
    assert pd.isna(panel_filt.forward[5].loc[dates[10], "2330"])


def test_fetch_inputs_unions_delete_tables_when_include_delisted_true():
    executed = []

    class FakeCursor:
        def execute(self, sql, params=()):
            executed.append(sql)

        def fetchall(self):
            return []

    rule_detection.fetch_inputs(FakeCursor(), dt.date(2026, 12, 18), include_delisted=True)
    assert any("delete_個股成交資訊" in sql and "UNION ALL" in sql for sql in executed)
    assert any("delete_三大法人買賣" in sql and "UNION ALL" in sql for sql in executed)
    assert any("delete_融資融券" in sql and "UNION ALL" in sql for sql in executed)
    assert any("delete_大戶比例" in sql and "UNION ALL" in sql for sql in executed)


def test_validated_tracking_settles_with_corp_actions():
    dates = pd.bdate_range("2026-06-01", periods=30)
    rows = []
    for idx, d in enumerate(dates):
        # 2330 drops from 100 to 90 on day 22 due to 10 NTD cash dividend; 2317 stays 100
        px_2330 = 100.0 if idx < 22 else 90.0
        rows.append({"date": d, "code": "2330", "close": px_2330, "vol": 2000.0})
        rows.append({"date": d, "code": "2317", "close": 100.0, "vol": 2000.0})
    prices = pd.DataFrame(rows)
    picks = [{"id": 1, "as_of_date": dates[20].date(), "entity_id": "2330"}]
    ca = pd.DataFrame([{"date": dates[22], "code": "2330", "adj_factor": 0.90}])

    raw_out = validated_tracking.compute_pick_outcomes(prices, picks, horizon=5, min_turnover_ntd=50_000_000)
    adj_out = validated_tracking.compute_pick_outcomes(
        prices, picks, horizon=5, min_turnover_ntd=50_000_000, corp_actions=ca
    )
    assert raw_out[0]["stock_return_pct"] == pytest.approx(-10.0, abs=1e-4)
    assert adj_out[0]["stock_return_pct"] == pytest.approx(0.0, abs=1e-4)


def test_digest_renders_market_regime_and_risk_avoid_sublines():
    regime = {
        "index_moves": {"上市": {"close": 23000.0, "change_pct": 0.85}},
        "taiex_ma_window": 120,
        "taiex_above_ma": True,
        "taiex_ma_gap_pct": 4.2,
        "vol20_ann_pct": 16.5,
        "limit_up": 28,
        "limit_down": 2,
        "foreign_tx_net_oi": -32000,
        "retail_mtx_ratio_pct": 24.5,
        "put_call_oi_ratio_pct": 112.4,
    }
    lines = digest_context.format_market_regime_lines(regime)
    assert len(lines) == 2
    assert "高於 MA120" in lines[0] and "20日年化波動 16.5%" in lines[0]
    assert "漲停 28／跌停 2" in lines[1] and "散戶小台多空比 +24.5%（偏多（逆向警示））" in lines[1]

    states = [
        {
            "id": rule.id,
            "label": rule.label,
            "meaning": rule.meaning,
            "metric_label": rule.metric_label,
            "metric_format": rule.metric_format,
            "sources": rule.sources,
            "is_control": rule.is_control,
            "status": "active" if rule.id == "breakout_60d_volume" else "candidate",
            "horizon_sessions": 10,
            "evidence": {"oos_dates": 100, "mean_excess_pct": 0.8, "mean_excess_after_cost_pct": 0.2, "win_rate_pct": 45.0, "base_win_rate_pct": 40.0},
            "params": {"max_names_shown": 5, "min_turnover_ntd": 50_000_000},
        }
        for rule in signal_rules.RULES
    ]
    detection = {
        "status": "ok",
        "breadth": {"stocks": 1500, "up": 900, "down": 550, "median_return_pct": 0.4},
        "rules": {
            r.id: {
                "status": "ok",
                "missing_feeds": [],
                "hits": [{"code": "2330", "close": 1050.0, "day_return_pct": 2.1, "metric": 2.8}]
                if r.id == "breakout_60d_volume"
                else [],
            }
            for r in signal_rules.RULES
        },
    }
    msg, embeds = validated_signals.build_validated_digest(
        dt.date(2026, 12, 18),
        validated_signals.load_registry(),
        detection,
        states,
        names={"2330": "台積電"},
        risk_context={"2330": ["準處置預警", "近期法說會後（歷史20日多落後）"]},
    )
    full_text = msg + "".join(e["title"] + e["description"] for e in embeds)
    assert "散戶小台多空比" not in full_text  # futures sentiment is not part of the push
    assert "⚠️準處置預警、法說會後" in full_text and "歷史20日" not in full_text


def test_portfolio_alerts_new_risk_governance_and_deceleration_rules(monkeypatch):
    monkeypatch.setattr(portfolio_alerts, "_taipei_today", lambda: dt.date(2026, 12, 18))
    rule_by_key = {r["rule_key"]: r for r in portfolio_alerts.DEFAULT_ALERT_RULES}

    # Disposition & pre-disposition
    assert "處置股" in portfolio_alerts.evaluate_record({}, rule_by_key["held_trading_disposition"])
    pre_reason = portfolio_alerts.evaluate_record(
        {"value_text": json.dumps({"criteria": "九個營業日已有五次"})},
        rule_by_key["held_trading_pre_disposition"],
    )
    assert "準處置預警" in pre_reason and "九個營業日已有五次" in pre_reason

    # Insider transfer respects 100-lot threshold
    assert portfolio_alerts.evaluate_record({"metric_value": 50_000}, rule_by_key["held_insider_transfer"]) is None
    assert "200 張" in portfolio_alerts.evaluate_record({"metric_value": 200_000}, rule_by_key["held_insider_transfer"])

    # Validated revenue deceleration triggers ONLY on >= 25pp drop into negative YoY
    decel_rule = rule_by_key["held_revenue_deceleration"]
    assert portfolio_alerts.evaluate_record({"metric_value": -10.0}, decel_rule, previous_revenue_yoy=20.0) is not None
    assert portfolio_alerts.evaluate_record({"metric_value": 10.0}, decel_rule, previous_revenue_yoy=40.0) is None
    assert portfolio_alerts.evaluate_record({"metric_value": -5.0}, decel_rule, previous_revenue_yoy=10.0) is None

    # Upcoming earning call pre-alert
    ec_reason = portfolio_alerts.evaluate_record(
        {"effective_date": dt.date(2026, 12, 23)},
        rule_by_key["held_upcoming_earning_call"],
    )
    assert "還有 5 天" in ec_reason and "會後 20 日" in ec_reason
