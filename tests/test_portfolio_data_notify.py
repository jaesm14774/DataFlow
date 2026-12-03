import datetime as dt
import json

import portfolio_alerts
from portfolio_alerts import (
    DEFAULT_ALERT_RULES,
    SOURCE_LABELS,
    evaluate_record,
    find_alerts,
    normalize_stock_code,
    sanitize_discord_text,
)


def _rule(rule_key):
    return next(rule for rule in DEFAULT_ALERT_RULES if rule["rule_key"] == rule_key)


def test_normalize_stock_code_preserves_market_code_shape():
    assert normalize_stock_code("2330") == "2330"
    assert normalize_stock_code(2330) == "2330"
    assert normalize_stock_code("50") == "0050"
    assert normalize_stock_code("") is None


def test_material_event_requires_important_keyword():
    rule = _rule("held_company_material_event")
    important = {
        "title": "董事會決議現金增資",
        "value_text": "補充說明",
    }
    ordinary = {"title": "一般公告", "value_text": "例行資訊"}
    assert evaluate_record(important, rule) == "命中重要關鍵字：現金增資"
    assert evaluate_record(ordinary, rule) is None


def test_revenue_growth_alone_never_triggers_an_alert():
    """Reported revenue growth has no validated surprise definition, so it must not push."""
    rule = _rule("held_revenue_warning")
    for record, previous in (({"metric_value": -25.0}, None),
                             ({"metric_value": -3.0}, 8.0),
                             ({"metric_value": 12.0}, 10.0)):
        assert evaluate_record(record, rule, previous_revenue_yoy=previous) is None


def test_dividend_rule_notifies_new_record():
    rule = _rule("held_dividend_announcement")
    assert evaluate_record({}, rule) == "出現新的股利／除權息資料"


def test_discord_text_cannot_trigger_mentions():
    sanitized = sanitize_discord_text("@everyone 重大公告", max_chars=8)
    assert "@\u200b" in sanitized
    assert "@everyone" not in sanitized


def _exright_row(code="00850", cash=1.0, action="息", ex_date=dt.date(2026, 11, 20)):
    return {
        "id": 1,
        "source_key": "twse_exright_preannouncement_daily",
        "record_hash": "a" * 64,
        "entity_id": code,
        "event_type": "corporate_action_preannouncement",
        "event_time": None,
        "effective_date": ex_date,
        "title": f"{code} 除權息預告",
        "metric_name": "cash_dividend_per_share",
        "metric_value": cash,
        "value_text": json.dumps({"action": action, "cash_dividend_per_share": cash}),
        "source_url": "https://example.invalid",
    }


class _Cursor:
    """Returns one batch of source rows, then the notification ledger."""

    def __init__(self, rows, ledger=()):
        self.rows = rows
        self.ledger = list(ledger)
        self.calls = []

    def execute(self, sql, params=()):
        self.calls.append((sql, params))
        self.is_ledger = "FROM portfolio_notification_record" in sql
        self.description = [(name,) for name in self.rows[0]]

    def fetchall(self):
        if self.is_ledger:
            return self.ledger
        return [tuple(row.values()) for row in self.rows]


def _exright_alerts(row, ledger=()):
    rule = _rule("held_exright_preannouncement")
    cursor = _Cursor([row], ledger)
    alerts = find_alerts(
        cursor, {row["entity_id"]: "名稱"}, {rule["rule_key"]: rule}, dt.datetime(2026, 11, 3, 12)
    )
    return alerts, cursor


def test_etf_codes_longer_than_four_characters_are_not_truncated():
    assert normalize_stock_code("00850") == "00850"
    assert normalize_stock_code("006201") == "006201"
    _, cursor = _exright_alerts(_exright_row("006201"))
    sql, params = cursor.calls[0]
    assert "CASE WHEN CHAR_LENGTH(TRIM(source_records.entity_id)) < 4" in sql
    assert "006201" in params
    assert sql.count("%s") == len(params)


def test_exright_query_only_looks_forward_from_taiwan_today(monkeypatch):
    monkeypatch.setattr(portfolio_alerts, "_taipei_today", lambda: dt.date(2026, 11, 3))
    _, cursor = _exright_alerts(_exright_row())
    assert cursor.calls[0][1][-2:] == (dt.date(2026, 11, 3), dt.date(2027, 11, 3))


def test_exright_alert_is_sent_once_and_again_when_amount_is_published():
    unannounced, _ = _exright_alerts(_exright_row(cash=None))
    first_hash = unannounced[0]["record"]["record_hash"]
    ledger = [("held_exright_preannouncement", first_hash)]
    assert _exright_alerts(_exright_row(cash=None), ledger)[0] == []
    announced = _exright_alerts(_exright_row(cash=1.0), ledger)[0]
    assert len(announced) == 1
    assert announced[0]["record"]["record_hash"] != first_hash


def test_exright_message_shows_date_amount_and_premium_floor(monkeypatch):
    monkeypatch.setattr(portfolio_alerts, "_taipei_today", lambda: dt.date(2026, 11, 3))
    alert = _exright_alerts(_exright_row("006201", cash=0.9, action="除息"))[0][0]
    message = portfolio_alerts._format_alert(alert, "元大富櫃50", alert["reason"])
    assert "除息交易日：2026/11/20（還有 17 天）" in message
    assert "現金股利：0.9 元" in message
    assert "未滿 22,223 股／單位" in message
    assert SOURCE_LABELS["twse_exright_preannouncement_daily"] in message


def test_exright_message_without_amount_or_with_rights(monkeypatch):
    monkeypatch.setattr(portfolio_alerts, "_taipei_today", lambda: dt.date(2026, 11, 20))
    pending = portfolio_alerts._format_exright_lines(_exright_row(cash=None), dt.date(2026, 11, 20))
    assert "就是今天" in pending[0]
    assert any("尚未公布" in line for line in pending)
    rights = portfolio_alerts._format_exright_lines(
        _exright_row(cash=2.0, action="權息"), dt.date(2026, 11, 3)
    )
    assert rights[0].startswith("除權息交易日")
    assert not any("未滿" in line for line in rights)


def test_exright_sources_are_approved_for_notification():
    for key in ("twse_exright_preannouncement_daily", "tpex_exright_preannouncement_daily"):
        assert key in portfolio_alerts.APPROVED_SOURCE_KEYS


def test_exright_message_takes_etf_name_from_the_notice(monkeypatch):
    monkeypatch.setattr(portfolio_alerts, "_taipei_today", lambda: dt.date(2026, 11, 3))
    row = _exright_row()
    row["title"] = "元大臺灣ESG永續 除權息預告"
    alert = _exright_alerts(row)[0][0]
    message = portfolio_alerts._format_alert(alert, "00850", alert["reason"])
    assert "**00850 元大臺灣ESG永續｜" in message
