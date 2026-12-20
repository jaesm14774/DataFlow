"""Data notifications for the user's enabled holdings.

This module deliberately reuses the existing ``stock.持股清單`` and Discord
configuration used by the news notifier.  It does not send Airflow failure
messages and it keeps its own notification ledger so news notifications are
not affected.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from decimal import ROUND_CEILING, Decimal
from typing import Any

from lib.notify import DiscordNotify, discord_notifier
from source_extension.registry import SOURCE_DEFINITIONS, _open_connection
from source_extension.schema import create_portfolio_schema


NOTIFICATION_CHANNEL = "新聞即時通"
MAX_ALERTS_PER_RUN = 20
EXRIGHT_EVENT_TYPE = "corporate_action_preannouncement"
UPCOMING_EARNING_CALL_EVENT_TYPE = "upcoming_earning_call"
# Single-payment dividend threshold of the NHI supplementary premium.
NHI_DIVIDEND_THRESHOLD = 20000
# Ex-dividend dates are Taiwan dates; the Airflow containers run on UTC.
TAIPEI = dt.timezone(dt.timedelta(hours=8))
APPROVED_SOURCE_KEYS = tuple(item["source_key"] for item in SOURCE_DEFINITIONS)
SOURCE_LABELS = {
    "twse_company_events": "TWSE 上市公司重大訊息",
    "tpex_company_events": "TPEx 上櫃公司重大訊息",
    "twse_monthly_revenue": "TWSE 上市公司月營收公開資料",
    "tpex_monthly_revenue": "TPEx 上櫃公司月營收公開資料",
    "twse_dividends": "TWSE 上市公司股利公開資料",
    "tpex_dividends": "TPEx 上櫃公司股利公開資料",
    "twse_exright_preannouncement_daily": "TWSE 上市除權除息預告",
    "tpex_exright_preannouncement_daily": "TPEx 上櫃除權除息預告",
    "twse_trading_disposition_daily": "TWSE 上市處置有價證券公告",
    "tpex_trading_disposition_daily": "TPEx 上櫃處置有價證券公告",
    "twse_pre_disposition_daily": "TWSE 上市累計注意交易（準處置）",
    "tpex_pre_disposition_daily": "TPEx 上櫃累計注意交易（準處置）",
    "twse_trading_attention_daily": "TWSE 上市注意交易資訊",
    "tpex_trading_attention_daily": "TPEx 上櫃注意交易資訊",
    "twse_trading_halt_daily": "TWSE 上市暫停／恢復交易公告",
    "tpex_trading_halt_daily": "TPEx 上櫃暫停／恢復交易公告",
    "twse_insider_transfer_planned": "TWSE 上市內部人事前申報轉讓",
    "tpex_insider_transfer_planned": "TPEx 上櫃內部人事前申報轉讓",
    "twse_director_shareholding_shortfall_daily": "TWSE 上市董監持股成數不足",
    "tpex_director_shareholding_shortfall_daily": "TPEx 上櫃董監持股成數不足",
    "stock_earning_call_first_seen": "MOPS 法說會預告（首次得知追蹤）",
}

DEFAULT_ALERT_RULES: tuple[dict[str, Any], ...] = (
    {
        "rule_key": "held_company_material_event",
        "rule_name": "持股公司重大訊息",
        "event_type": "company_event",
        "config": {
            "lookback_days": 7,
            "keywords": [
                "暫停交易",
                "停止買賣",
                "終止上市",
                "下市",
                "減資",
                "合併",
                "分割",
                "公開收購",
                "財務困難",
                "跳票",
                "違約",
                "重大訴訟",
                "現金增資",
                "除權",
                "除息",
            ],
        },
    },
    {
        "rule_key": "held_revenue_warning",
        "rule_name": "持股公司月營收異常",
        "event_type": "monthly_revenue",
        "config": {"lookback_days": 90},
        "enabled": False,
    },
    {
        "rule_key": "held_revenue_deceleration",
        "rule_name": "持股月營收年增顯著減速",
        "event_type": "monthly_revenue",
        "config": {"lookback_days": 45, "min_deceleration_pp": 25.0, "require_negative_yoy": True},
    },
    {
        "rule_key": "held_dividend_announcement",
        "rule_name": "持股公司股利公告",
        "event_type": "dividend",
        "config": {"lookback_days": 45, "future_days": 365},
    },
    {
        "rule_key": "held_exright_preannouncement",
        "rule_name": "持股除權息預告",
        "event_type": EXRIGHT_EVENT_TYPE,
        "config": {"future_days": 365},
    },
    {
        "rule_key": "held_trading_disposition",
        "rule_name": "持股列入處置（分盤交易）",
        "event_type": "trading_disposition",
        "config": {"lookback_days": 7},
    },
    {
        "rule_key": "held_trading_pre_disposition",
        "rule_name": "持股準處置預警（累計注意）",
        "event_type": "trading_pre_disposition",
        "config": {"lookback_days": 5},
    },
    {
        "rule_key": "held_trading_halt",
        "rule_name": "持股暫停／恢復交易公告",
        "event_type": "trading_halt_notice",
        "config": {"lookback_days": 5},
    },
    {
        "rule_key": "held_trading_attention",
        "rule_name": "持股列入注意交易資訊",
        "event_type": "trading_attention_notice",
        "config": {"lookback_days": 5},
    },
    {
        "rule_key": "held_insider_transfer",
        "rule_name": "持股內部人事前申報轉讓",
        "event_type": "insider_transfer_planned",
        "config": {"lookback_days": 7, "min_shares": 100_000},
    },
    {
        "rule_key": "held_director_shortfall",
        "rule_name": "持股董監持股成數不足",
        "event_type": "statutory_director_shareholding_shortfall",
        "config": {"lookback_days": 35},
    },
    {
        "rule_key": "held_upcoming_earning_call",
        "rule_name": "持股法說會即將召開（會前提醒）",
        "event_type": UPCOMING_EARNING_CALL_EVENT_TYPE,
        "config": {"future_days": 14},
    },
)


def _now() -> dt.datetime:
    return dt.datetime.now().replace(microsecond=0)


def _taipei_today() -> dt.date:
    return dt.datetime.now(TAIPEI).date()


def _sql_stock_code(column: str) -> str:
    """SQL twin of normalize_stock_code.

    A bare LPAD(x, 4, '0') also truncates, turning ETF 00850 into 0085.
    """

    return (
        f"CASE WHEN CHAR_LENGTH(TRIM({column})) < 4 "
        f"THEN LPAD(TRIM({column}), 4, '0') ELSE TRIM({column}) END"
    )


def _exright_details(record: dict[str, Any]) -> dict[str, Any]:
    try:
        details = json.loads(record.get("value_text") or "{}")
    except ValueError:
        return {}
    return details if isinstance(details, dict) else {}


def _exright_version_hash(record: dict[str, Any]) -> str:
    """Ledger key that changes when the announced terms change.

    The source record_hash only covers market, code and date, so an amount that
    is published after the date would otherwise never be sent.
    """

    details = _exright_details(record)
    terms = [
        details.get(key)
        for key in (
            "action",
            "cash_dividend_per_share",
            "stock_dividend_ratio",
            "subscription_ratio",
            "subscription_price_per_share",
        )
    ]
    text = f"{record['record_hash']}|{json.dumps(terms, ensure_ascii=False)}"
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def normalize_stock_code(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    if not text:
        return None
    return text.zfill(4) if text.isdigit() and len(text) < 4 else text


def sanitize_discord_text(value: Any, max_chars: int = 400) -> str:
    """Keep source text from triggering mentions or oversized messages."""

    text = "" if value is None else str(value)
    text = text.replace("@", "@\u200b")
    return text[:max_chars]


def ensure_alert_rules() -> None:
    conn, cursor, engine = _open_connection()
    try:
        create_portfolio_schema(cursor)
        now = _now()
        sql = """
            INSERT INTO portfolio_alert_rules (
                rule_key, rule_name, event_type, config_text, enabled,
                created_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                rule_name=VALUES(rule_name), event_type=VALUES(event_type),
                enabled=IF(VALUES(rule_key)='held_revenue_warning', VALUES(enabled), enabled),
                updated_at=VALUES(updated_at)
        """
        for rule in DEFAULT_ALERT_RULES:
            cursor.execute(
                sql,
                (
                    rule["rule_key"],
                    rule["rule_name"],
                    rule["event_type"],
                    json.dumps(rule["config"], ensure_ascii=False, sort_keys=True),
                    1 if rule.get("enabled", True) else 0,
                    now,
                    now,
                ),
            )
        conn.commit()
    finally:
        conn.close()
        engine.dispose()


def _load_holdings(cursor) -> dict[str, str]:
    """Return enabled holdings as code -> display name."""

    cursor.execute(
        "SELECT `持股清單` FROM stock.`持股清單` WHERE notify_status=%s",
        (1,),
    )
    codes = {
        code
        for code in (normalize_stock_code(row[0]) for row in cursor.fetchall())
        if code
    }
    if not codes:
        return {}

    cursor.execute("SELECT `證券代號`, `證券名稱` FROM stock.`全證券代碼相關資料表`")
    names: dict[str, str] = {}
    for code, name in cursor.fetchall():
        normalized = normalize_stock_code(code)
        if normalized:
            names[normalized] = str(name).strip()
    return {code: names.get(code, code) for code in sorted(codes)}


def _load_rules(cursor) -> dict[str, dict[str, Any]]:
    cursor.execute(
        """
        SELECT rule_key, rule_name, event_type, config_text
        FROM portfolio_alert_rules
        WHERE enabled=1
        ORDER BY id
        """
    )
    rules = {}
    for rule_key, rule_name, event_type, config_text in cursor.fetchall():
        rules[rule_key] = {
            "rule_key": rule_key,
            "rule_name": rule_name,
            "event_type": event_type,
            "config": json.loads(config_text or "{}"),
        }
    return rules


def _load_recent_records(
    cursor,
    codes: list[str],
    now: dt.datetime,
    rules: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    placeholders = ", ".join(["%s"] * len(codes))
    source_placeholders = ", ".join(["%s"] * len(APPROVED_SOURCE_KEYS))
    config_by_event = {rule["event_type"]: rule["config"] for rule in rules.values()}
    company_days = int(config_by_event.get("company_event", {}).get("lookback_days", 7))
    revenue_days = int(config_by_event.get("monthly_revenue", {}).get("lookback_days", 90))
    dividend_days = int(config_by_event.get("dividend", {}).get("lookback_days", 45))
    dividend_future_days = int(config_by_event.get("dividend", {}).get("future_days", 365))
    risk_days = max(
        int(config_by_event.get("trading_disposition", {}).get("lookback_days", 7)),
        int(config_by_event.get("trading_pre_disposition", {}).get("lookback_days", 5)),
        int(config_by_event.get("trading_halt_notice", {}).get("lookback_days", 5)),
        int(config_by_event.get("trading_attention_notice", {}).get("lookback_days", 5)),
        int(config_by_event.get("insider_transfer_planned", {}).get("lookback_days", 7)),
    )
    shortfall_days = int(
        config_by_event.get("statutory_director_shareholding_shortfall", {}).get("lookback_days", 35)
    )
    exright_future_days = int(config_by_event.get(EXRIGHT_EVENT_TYPE, {}).get("future_days", 365))
    today = _taipei_today()
    cursor.execute(
        f"""
        SELECT source_records.id, source_records.source_key, source_records.record_hash,
               source_records.entity_id, source_records.event_type, source_records.event_time,
               source_records.effective_date, source_records.title, source_records.metric_name,
               source_records.metric_value, source_records.value_text, source_records.source_url
        FROM source_records
        INNER JOIN source_registry registry
                ON registry.source_key=source_records.source_key
               AND registry.enabled=1
               AND registry.approval_status='approved'
               AND registry.priority_score >= 75
        WHERE source_records.source_key IN ({source_placeholders})
          AND source_records.quality_status='ok'
          AND source_records.entity_type='stock'
          AND {_sql_stock_code("source_records.entity_id")} IN ({placeholders})
          AND (
              (
                  source_records.event_type='company_event'
                  AND source_records.event_time >= %s
                  AND source_records.event_time <= %s
              )
              OR (
                  source_records.event_type='monthly_revenue'
                  AND source_records.effective_date >= %s
                  AND source_records.effective_date <= %s
              )
              OR (
                  source_records.event_type='dividend'
                  AND (
                      (source_records.event_time >= %s AND source_records.event_time <= %s)
                      OR (
                          source_records.effective_date >= %s
                          AND source_records.effective_date <= %s
                      )
                  )
              )
              OR (
                  source_records.event_type IN (
                      'trading_disposition',
                      'trading_pre_disposition',
                      'trading_halt_notice',
                      'trading_attention_notice',
                      'insider_transfer_planned'
                  )
                  AND source_records.effective_date >= %s
                  AND source_records.effective_date <= %s
              )
              OR (
                  source_records.event_type='statutory_director_shareholding_shortfall'
                  AND source_records.effective_date >= %s
                  AND source_records.effective_date <= %s
              )
              OR (
                  source_records.event_type='corporate_action_preannouncement'
                  AND source_records.effective_date >= %s
                  AND source_records.effective_date <= %s
              )
          )
        ORDER BY COALESCE(source_records.event_time, CAST(source_records.effective_date AS DATETIME)), source_records.id
        """,
        tuple(APPROVED_SOURCE_KEYS)
        + tuple(codes)
        + (
            now - dt.timedelta(days=company_days),
            now + dt.timedelta(days=1),
            now.date() - dt.timedelta(days=revenue_days),
            now.date() + dt.timedelta(days=31),
            now - dt.timedelta(days=dividend_days),
            now + dt.timedelta(days=1),
            now.date() - dt.timedelta(days=dividend_days),
            now.date() + dt.timedelta(days=dividend_future_days),
            today - dt.timedelta(days=risk_days),
            today + dt.timedelta(days=7),
            today - dt.timedelta(days=shortfall_days),
            today + dt.timedelta(days=1),
            today,
            today + dt.timedelta(days=exright_future_days),
        ),
    )
    columns = [column[0] for column in cursor.description]
    records = [dict(zip(columns, row)) for row in cursor.fetchall()]
    for record in records:
        if record["event_type"] == EXRIGHT_EVENT_TYPE:
            record["record_hash"] = _exright_version_hash(record)
    return records


def _load_upcoming_earning_calls(
    cursor, codes: list[str], today: dt.date, future_days: int = 14,
) -> list[dict[str, Any]]:
    """Load upcoming earning calls for held stocks from ``stock.法說會_首見``."""
    if not codes:
        return []
    placeholders = ", ".join(["%s"] * len(codes))
    try:
        cursor.execute(
            f"""
            SELECT 證券代號, 資料日期, 證券名稱, first_seen_on
            FROM stock.`法說會_首見`
            WHERE {_sql_stock_code("證券代號")} IN ({placeholders})
              AND 資料日期 >= %s AND 資料日期 <= %s
            ORDER BY 資料日期, 證券代號
            """,
            tuple(codes) + (today, today + dt.timedelta(days=future_days)),
        )
        rows = cursor.fetchall()
    except Exception:
        return []
    out: list[dict[str, Any]] = []
    for code, call_date, name, first_seen in rows:
        norm = normalize_stock_code(code)
        if not norm or call_date is None:
            continue
        call_dt = call_date.date() if isinstance(call_date, dt.datetime) else call_date
        rec_hash = hashlib.sha256(f"earning_call_pre:{norm}:{call_dt}".encode("utf-8")).hexdigest()
        out.append({
            "id": None,
            "source_key": "stock_earning_call_first_seen",
            "record_hash": rec_hash,
            "entity_id": norm,
            "event_type": UPCOMING_EARNING_CALL_EVENT_TYPE,
            "event_time": None,
            "effective_date": call_dt,
            "title": f"{name or norm} 法說會預告（{call_dt:%Y/%m/%d}）",
            "metric_name": None,
            "metric_value": None,
            "value_text": json.dumps(
                {"call_date": str(call_dt), "first_seen_on": str(first_seen or "")},
                ensure_ascii=False,
            ),
            "source_url": "https://mopsov.twse.com.tw/mops/web/t100sb02_1",
        })
    return out


def _trailing_3m_revenue_avg(cursor, record: dict[str, Any]) -> float | None:
    """Return prior 3-month average monthly revenue YoY (%) for validated deceleration checks."""
    if record.get("effective_date") is None:
        return None
    try:
        cursor.execute(
            f"""
            SELECT metric_value
            FROM source_records
            WHERE source_key=%s AND event_type='monthly_revenue'
              AND quality_status='ok'
              AND {_sql_stock_code("entity_id")}=%s AND effective_date < %s
              AND metric_value IS NOT NULL
            ORDER BY effective_date DESC, id DESC
            LIMIT 3
            """,
            (
                record["source_key"],
                normalize_stock_code(record["entity_id"]),
                record["effective_date"],
            ),
        )
        rows = [float(r[0]) for r in cursor.fetchall() if r and r[0] is not None]
        if len(rows) < 3:
            return None
        return sum(rows) / 3.0
    except Exception:
        return None


def _previous_revenue(cursor, record: dict[str, Any]) -> float | None:
    if record["effective_date"] is None:
        return None
    cursor.execute(
        f"""
        SELECT metric_value
        FROM source_records
        WHERE source_key=%s AND event_type='monthly_revenue'
          AND quality_status='ok'
          AND {_sql_stock_code("entity_id")}=%s AND effective_date < %s
        ORDER BY effective_date DESC, id DESC
        LIMIT 1
        """,
        (
            record["source_key"],
            normalize_stock_code(record["entity_id"]),
            record["effective_date"],
        ),
    )
    row = cursor.fetchone()
    return float(row[0]) if row and row[0] is not None else None


def evaluate_record(
    record: dict[str, Any],
    rule: dict[str, Any],
    previous_revenue_yoy: float | None = None,
) -> str | None:
    """Return a human-readable reason when a record should notify."""

    config = rule["config"]
    if rule["event_type"] == "company_event":
        title = record.get("title") or ""
        text = f"{title} {record.get('value_text') or ''}"
        keywords = config.get("keywords", [])
        routine_report_phrases = ("合併財務報告", "合併財報", "合併自結損益")
        if any(phrase in title for phrase in routine_report_phrases):
            keywords = [keyword for keyword in keywords if keyword != "合併"]
        matched = next((keyword for keyword in keywords if keyword in text), None)
        return f"命中重要關鍵字：{matched}" if matched else None

    if rule["event_type"] == "monthly_revenue":
        if rule["rule_key"] == "held_revenue_deceleration":
            current_yoy = record.get("metric_value")
            if current_yoy is None or previous_revenue_yoy is None:
                return None
            current_val = float(current_yoy)
            decel_pp = current_val - float(previous_revenue_yoy)
            min_decel = float(config.get("min_deceleration_pp", 25.0))
            require_neg = bool(config.get("require_negative_yoy", True))
            if decel_pp <= -min_decel and (not require_neg or current_val < 0):
                return (
                    f"月營收年增率 {current_val:+.1f}% 較前三月均值 ({previous_revenue_yoy:+.1f}%) "
                    f"大幅減速 {decel_pp:+.1f} 個百分點（歷史實證避雷區間）"
                )
            return None
        # Do not turn a reported growth rate into a warning without a
        # point-in-time expectation and a validated surprise definition.
        return None

    if rule["event_type"] == "dividend":
        return "出現新的股利／除權息資料"
    if rule["event_type"] == EXRIGHT_EVENT_TYPE:
        return "持股出現尚未到期的除權息預告"
    if rule["event_type"] == "trading_disposition":
        return "持股被交易所列入處置股（分盤交易／預收款券，流動性顯著受限）"
    if rule["event_type"] == "trading_pre_disposition":
        details = _exright_details(record)
        criteria = details.get("criteria") or record.get("title") or ""
        return f"持股達累計注意交易門檻（準處置預警）：{criteria}"[:190]
    if rule["event_type"] == "trading_halt_notice":
        return "持股出現暫停交易／恢復交易公告"
    if rule["event_type"] == "trading_attention_notice":
        return "持股列入當日注意交易資訊"
    if rule["event_type"] == "insider_transfer_planned":
        shares = record.get("metric_value")
        min_shares = float(config.get("min_shares", 100_000))
        if shares is not None and float(shares) < min_shares:
            return None
        lots_txt = f"約 {float(shares) / 1000:,.0f} 張" if shares is not None else "達申報門檻"
        return f"持股內部人事前申報轉讓（{lots_txt}）"
    if rule["event_type"] == "statutory_director_shareholding_shortfall":
        return "持股出現董監持股成數不足公告"
    if rule["event_type"] == UPCOMING_EARNING_CALL_EVENT_TYPE:
        ex_date = record.get("effective_date")
        today = _taipei_today()
        if isinstance(ex_date, dt.datetime):
            ex_date = ex_date.date()
        days_left = (ex_date - today).days if isinstance(ex_date, dt.date) else None
        when = f"還有 {days_left} 天" if days_left is not None and days_left > 0 else "今日召開"
        return f"法說會即將於 {ex_date} 召開（{when}；歷史實證會後 20 日多落後大盤，請提前檢視部位）"
    return None


def _format_exright_lines(record: dict[str, Any], today: dt.date) -> list[str]:
    details = _exright_details(record)
    action = str(details.get("action") or "")
    has_cash = "息" in action
    has_rights = "權" in action
    label = "除權息" if has_cash and has_rights else "除權" if has_rights else "除息"

    ex_date = record.get("effective_date")
    if isinstance(ex_date, dt.datetime):
        ex_date = ex_date.date()
    if isinstance(ex_date, dt.date):
        days = (ex_date - today).days
        when = f"還有 {days} 天" if days > 0 else "就是今天，今天才買進不參與本次分配"
        lines = [f"{label}交易日：{ex_date:%Y/%m/%d}（{when}）"]
        if days > 0:
            lines.append(f"參與條件：{label}交易日前一個交易日收盤時持有")
    else:
        lines = [f"{label}交易日：未提供"]

    if has_cash:
        cash = details.get("cash_dividend_per_share")
        if cash is None or float(cash) <= 0:
            lines.append("每股／單位現金股利：尚未公布（公布後會再通知）")
        else:
            amount = Decimal(str(cash))
            lines.append(f"每股／單位現金股利：{amount.normalize():f} 元")
            if not has_rights:
                units = int((NHI_DIVIDEND_THRESHOLD / amount).to_integral_value(ROUND_CEILING))
                lines.append(
                    f"二代健保：持有未滿 {units:,} 股／單位，本次單次股利達不到 2 萬元門檻；"
                    "以上要看股利所得金額（ETF 只計 54C）"
                )
    if has_rights:
        lines.append("本次含除權，二代健保門檻需連同股票股利另外確認")
    return lines


def _format_alert(alert: dict[str, Any], name: str, reason: str) -> str:
    record = alert["record"]
    code = normalize_stock_code(record["entity_id"]) or str(record["entity_id"])
    event_type = alert["rule"]["event_type"]
    if event_type == EXRIGHT_EVENT_TYPE and name == code:
        # The security master has no ETFs; the exchange notice carries the name.
        name = str(record.get("title") or code).removesuffix(" 除權息預告")
    display_name = sanitize_discord_text(name, 80)
    source_key = record["source_key"]
    lines = [
        "🚨 **持股資料警示｜自動偵測（非新聞）**",
        f"**{code} {display_name}｜{sanitize_discord_text(alert['rule']['rule_name'], 80)}**",
    ]

    effective_date = record.get("effective_date")
    event_time = record.get("event_time")
    if event_type == EXRIGHT_EVENT_TYPE:
        lines.extend(_format_exright_lines(record, _taipei_today()))
    elif event_type == "monthly_revenue":
        if isinstance(effective_date, (dt.datetime, dt.date)):
            period = effective_date.strftime("%Y/%m")
        else:
            period = sanitize_discord_text(effective_date or "未提供", 20)
        lines.append(f"資料月份：{period}")
        if record.get("metric_value") is not None:
            lines.append(f"月營收年增率：{float(record['metric_value']):.2f}%")
        if event_time:
            if isinstance(event_time, (dt.datetime, dt.date)):
                release_date = event_time.strftime("%Y/%m/%d")
            else:
                release_date = sanitize_discord_text(event_time, 30)
            lines.append(f"公告日期：{release_date}")
    else:
        event_date = event_time or effective_date
        if isinstance(event_date, (dt.datetime, dt.date)):
            event_date = event_date.strftime("%Y/%m/%d")
        lines.append(f"資料日期：{sanitize_discord_text(event_date or '未提供', 30)}")

    lines.append(f"警示依據：{sanitize_discord_text(reason, 200)}")
    if record.get("title") and event_type not in ("monthly_revenue", EXRIGHT_EVENT_TYPE):
        lines.append(f"標題：{sanitize_discord_text(record['title'])}")
    lines.append(f"資料來源：{SOURCE_LABELS.get(source_key, source_key)}")
    lines.append(f"原始資料：{sanitize_discord_text(record.get('source_url') or '未提供', 500)}")
    return "\n".join(lines)


def find_alerts(cursor, holdings: dict[str, str], rules: dict[str, dict[str, Any]], now: dt.datetime) -> list[dict[str, Any]]:
    if not holdings or not rules:
        return []
    codes = sorted(holdings)
    records = _load_recent_records(cursor, codes, now, rules)
    if any(r["event_type"] == UPCOMING_EARNING_CALL_EVENT_TYPE for r in rules.values()):
        ec_rule = next(r for r in rules.values() if r["event_type"] == UPCOMING_EARNING_CALL_EVENT_TYPE)
        ec_days = int(ec_rule["config"].get("future_days", 14))
        records.extend(_load_upcoming_earning_calls(cursor, codes, _taipei_today(), future_days=ec_days))
    if not records:
        return []

    hashes = [record["record_hash"] for record in records]
    placeholders = ", ".join(["%s"] * len(hashes))
    cursor.execute(
        f"""
        SELECT rule_key, record_hash
        FROM portfolio_notification_record
        WHERE status IN ('sent', 'baseline')
          AND record_hash IN ({placeholders})
        """,
        tuple(hashes),
    )
    notified = {(row[0], row[1]) for row in cursor.fetchall()}

    alerts: list[dict[str, Any]] = []
    for record in records:
        code = normalize_stock_code(record["entity_id"])
        if not code:
            continue
        matching_rules = [
            rule for rule in rules.values() if rule["event_type"] == record["event_type"]
        ]
        if not matching_rules:
            continue
        for rule in matching_rules:
            if (rule["rule_key"], record["record_hash"]) in notified:
                continue
            previous = None
            if record["event_type"] == "monthly_revenue":
                if rule["rule_key"] == "held_revenue_deceleration":
                    previous = _trailing_3m_revenue_avg(cursor, record)
                else:
                    previous = _previous_revenue(cursor, record)
            reason = evaluate_record(record, rule, previous)
            if reason:
                alerts.append({"record": record, "rule": rule, "reason": reason, "code": code})

    priority = {
        "held_trading_halt": 0,
        "held_trading_disposition": 0,
        "held_trading_pre_disposition": 0,
        "held_company_material_event": 1,
        # Time-bound: must not be pushed out by the per-run cap.
        "held_exright_preannouncement": 1,
        "held_upcoming_earning_call": 2,
        "held_insider_transfer": 2,
        "held_director_shortfall": 2,
        "held_trading_attention": 3,
        "held_revenue_deceleration": 3,
        "held_dividend_announcement": 4,
        "held_revenue_warning": 5,
    }
    alerts.sort(key=lambda item: (priority.get(item["rule"]["rule_key"], 99), item["code"]))
    return alerts[:MAX_ALERTS_PER_RUN]


def _discord_notifier() -> DiscordNotify:
    return discord_notifier(NOTIFICATION_CHANNEL)


def _get_state(cursor, state_key: str) -> str | None:
    cursor.execute(
        "SELECT state_text FROM portfolio_notification_state WHERE state_key=%s",
        (state_key,),
    )
    row = cursor.fetchone()
    return row[0] if row else None


def _set_state(cursor, state_key: str, state_text: str, now: dt.datetime) -> None:
    cursor.execute(
        """
        INSERT INTO portfolio_notification_state (state_key, state_text, updated_at)
        VALUES (%s, %s, %s)
        ON DUPLICATE KEY UPDATE state_text=VALUES(state_text), updated_at=VALUES(updated_at)
        """,
        (state_key, state_text, now),
    )


def _write_baseline_record(cursor, alert: dict[str, Any], now: dt.datetime) -> None:
    record = alert["record"]
    cursor.execute(
        """
        INSERT IGNORE INTO portfolio_notification_record (
            rule_key, record_hash, source_key, entity_id, event_type,
            notification_channel, status, message_text, notified_at, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, 'baseline', %s, NULL, %s)
        """,
        (
            alert["rule"]["rule_key"],
            record["record_hash"],
            record["source_key"],
            normalize_stock_code(record["entity_id"]) or str(record["entity_id"]),
            record["event_type"],
            NOTIFICATION_CHANNEL,
            "initial baseline; no message sent",
            now,
        ),
    )


def _claim_notification(cursor, alert: dict[str, Any], message: str, now: dt.datetime) -> bool:
    record = alert["record"]
    rule_key = alert["rule"]["rule_key"]
    record_hash = record["record_hash"]
    cursor.execute(
        """
        SELECT status, created_at
        FROM portfolio_notification_record
        WHERE rule_key=%s AND record_hash=%s
        FOR UPDATE
        """,
        (rule_key, record_hash),
    )
    existing = cursor.fetchone()
    if existing:
        status, created_at = existing
        if status == "sent":
            return False
        if status == "pending" and created_at and now - created_at < dt.timedelta(hours=1):
            return False
        cursor.execute(
            """
            UPDATE portfolio_notification_record
            SET status='pending', message_text=%s, notified_at=NULL, created_at=%s
            WHERE rule_key=%s AND record_hash=%s
            """,
            (message, now, rule_key, record_hash),
        )
        return True

    cursor.execute(
        """
        INSERT INTO portfolio_notification_record (
            rule_key, record_hash, source_key, entity_id, event_type,
            notification_channel, status, message_text, notified_at, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, 'pending', %s, NULL, %s)
        """,
        (
            rule_key,
            record_hash,
            record["source_key"],
            normalize_stock_code(record["entity_id"]) or str(record["entity_id"]),
            record["event_type"],
            NOTIFICATION_CHANNEL,
            message,
            now,
        ),
    )
    return True


def _mark_notification(cursor, alert: dict[str, Any], message: str, status: str, now: dt.datetime) -> None:
    cursor.execute(
        """
        UPDATE portfolio_notification_record
        SET status=%s, message_text=%s, notified_at=%s
        WHERE rule_key=%s AND record_hash=%s
        """,
        (
            status,
            message,
            now if status == "sent" else None,
            alert["rule"]["rule_key"],
            alert["record"]["record_hash"],
        ),
    )


def send_portfolio_notifications() -> dict[str, int]:
    ensure_alert_rules()
    conn, cursor, engine = _open_connection()
    sent = 0
    failed = 0
    try:
        holdings = _load_holdings(cursor)
        if not holdings:
            return {"holdings": 0, "candidates": 0, "baseline": 0, "sent": 0, "failed": 0}
        rules = _load_rules(cursor)
        now = _now()
        alerts = find_alerts(cursor, holdings, rules, now)
        if _get_state(cursor, "initial_baseline_initialized") is None:
            for alert in alerts:
                _write_baseline_record(cursor, alert, now)
            _set_state(cursor, "initial_baseline_initialized", "1", now)
            conn.commit()
            return {
                "holdings": len(holdings),
                "candidates": len(alerts),
                "baseline": len(alerts),
                "sent": 0,
                "failed": 0,
            }

        notifier = _discord_notifier() if alerts else None
        for alert in alerts:
            message = _format_alert(alert, holdings[alert["code"]], alert["reason"])
            claimed = _claim_notification(cursor, alert, message, _now())
            conn.commit()
            if not claimed:
                continue
            try:
                if notifier.notify(msg=message) is not True:
                    raise RuntimeError("Discord returned a non-success status")
                _mark_notification(cursor, alert, message, "sent", _now())
                conn.commit()
                sent += 1
            except Exception:
                conn.rollback()
                try:
                    _mark_notification(cursor, alert, message, "failed", _now())
                    conn.commit()
                except Exception:
                    conn.rollback()
                failed += 1
        return {
            "holdings": len(holdings),
            "candidates": len(alerts),
            "baseline": 0,
            "sent": sent,
            "failed": failed,
        }
    finally:
        conn.close()
        engine.dispose()
