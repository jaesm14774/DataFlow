"""One weekly message that looks at every enabled holding as a whole.

``portfolio_alerts`` sends one message per event. Nothing answers "taken together, does anything
speak against what I hold, and what is coming up?". This module answers that once a week:

* a two-week calendar of dated events for the holdings;
* per stock, the evidence *against* it first, then revenue, single-quarter margins, valuation
  against industry peers and institutional flow;
* what changed since the previous review.

Only conditions with long-horizon evidence count as 反面 or 支持. ``condition_revalidation`` re-measures
that evidence over the full history every week; this module lists a condition while its latest result
says so, prints the date of that result, and gives no verdict when there is none. Quintiles are taken
over the same liquid universe as in the evaluation; a holding outside it gets no verdict from them.
Exchange notices such as 處置 and 注意 are facts worth knowing but have too little history to test,
so they get their own line. Everything else is printed as a plain number and labelled as not
validated. The module never states a target price or a buy / sell opinion, and a value that is
missing or fails a tie-out is reported as unknown, not as zero or as fine.

The layout follows the catalyst-calendar, thesis-tracker and comps-analysis skills of
https://github.com/anthropics/financial-services (Apache-2.0); no code or text is copied.

Print a review for any codes without sending or storing anything:
    python portfolio_weekly_review.py --codes 2330,2454
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import hashlib
import json
import logging
from typing import Any

import pandas as pd

import portfolio_alerts as alerts
from lib.get_sql import get_sql_from_config
from source_extension import condition_revalidation, digest_context, flow_context
from source_extension.registry import _open_connection
from source_extension.schema import create_portfolio_schema
from source_extension.validated_signals import DIGEST_BYTE_BUDGET, EMBED_MAX_CHARS, request_bytes

LOGGER = logging.getLogger(__name__)

RULE_KEY = "weekly_holdings_review"
STATE_KEY = "weekly_holdings_review_state"
CALENDAR_DAYS = 14
RETURN_SESSIONS = 20
MIN_PEERS = 8
MIN_TURNOVER_TWD = 50_000_000  # 20-session median, the universe every quintile was tested in
REVENUE_MONTHS = 12
MIN_REVENUE_MONTHS = 9       # same minimum as rev_12m_high_ratio in tools/factor_lab
REVENUE_MONTH_COVERAGE = 0.8 # a month counts as published once 80% of companies have reported
STATEMENT_TIE_PCT = 2.0      # 99% of 3,839 filings agree with cumulative monthly revenue within 1.8%
DISPOSITION_LOOKBACK_DAYS = 45
CALL_SEEN_WITHIN_DAYS = 3    # the MOPS snapshot runs daily; an older sighting was rescheduled
STALE_PRICE_DAYS = 10
PRICE_LOOKBACK_DAYS = 60
MAX_EMBEDS = 10              # Discord limit per message
WEEKDAYS = "一二三四五六日"
# Monthly revenue of banks, insurers and brokers includes gains and losses on financial assets:
# in 2026 it ranged from negative to +45,934% a year, so growth and highs say nothing there.
REVENUE_UNRELIABLE_INDUSTRIES = {"金融保險業"}
CALL_TAG = "近期法說會後"
SLOWDOWN_TAG = "營收成長減速幅度為最大的五分之一"
LOW_REVENUE_TAG = "營收離近一年高點最遠的五分之一"
HIGH_REVENUE_TAG = "營收位置在前五分之一（接近或創近一年新高）"
PREMIUM_TAG = "淨值比在同業中偏貴、獲利撐不起來（歷史240日多落後）"
# Every finding that counts as evidence starts with one of these; the keys are those of the weekly
# revalidation. The texts are also what one review compares with the previous one, so keep them stable.
CONDITION_TAGS = {
    "revenue_slowdown": SLOWDOWN_TAG,
    "revenue_far_from_high": LOW_REVENUE_TAG,
    "revenue_near_high": HIGH_REVENUE_TAG,
    "premium_unsupported": PREMIUM_TAG,
    "after_earnings_call": CALL_TAG,
}
SUPPORT_TAGS = (HIGH_REVENUE_TAG,)
SHORT_NAMES = {SLOWDOWN_TAG: "營收減速", LOW_REVENUE_TAG: "營收離高點遠", HIGH_REVENUE_TAG: "營收接近新高",
               PREMIUM_TAG: "淨值比偏貴", CALL_TAG: "法說會後"}
REVALIDATION_LATE_DAYS = 14  # the revalidation is weekly, so by then a run was missed
# digest_context reports these from an announcement window or a fixed threshold; this module uses
# the actual end date and the market-wide quintile that was tested, so its versions replace them.
REPLACED_TAGS = ("處置股", "營收年增顯著減速")
INCOME_COLUMNS = {
    "revenue": ("營業收入",),
    "gross_profit": ("營業毛利（毛損）淨額", "營業毛利（毛損）"),
    "operating_income": ("營業利益（損失）",),
    "eps": ("基本每股盈餘（元）",),
}
BALANCE_COLUMNS = {
    "assets": ("資產總計", "資產總額"),
    "liabilities": ("負債總計", "負債總額"),
    "equity": ("權益總計", "權益總額"),
}


# ------------------------------------------------------------------ small helpers


def _num(value: Any) -> float | None:
    number = pd.to_numeric(str(value).replace(",", ""), errors="coerce") if value is not None else None
    return None if number is None or pd.isna(number) else float(number)


def _date(value: Any) -> dt.date | None:
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    try:
        return dt.date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _pick(payload: dict[str, Any], names: tuple[str, ...]) -> float | None:
    return next((n for n in (_num(payload.get(name)) for name in names) if n is not None), None)


def _placeholders(items: list[str]) -> str:
    return ", ".join(["%s"] * len(items))


def _day(day: dt.date) -> str:
    return f"{day.month}/{day.day}（{WEEKDAYS[day.weekday()]}）"


def _ratio(value: float) -> str:
    return f"{value:.1f}" if value < 100 else f"{value:.0f}"


# ------------------------------------------------------------------ calendar


def reporting_deadlines(start: dt.date, days: int) -> list[tuple[dt.date, str]]:
    """Statutory disclosure deadlines for general-industry companies inside the window."""

    out = []
    for offset in range(days + 1):
        day = start + dt.timedelta(days=offset)
        if day.day == 10:
            month = 12 if day.month == 1 else day.month - 1
            out.append((day, f"{month} 月營收公布期限"))
        label = {(3, 31): "去年年報", (5, 15): "第一季財報", (8, 14): "第二季財報", (11, 14): "第三季財報"}.get(
            (day.month, day.day))
        if label:
            out.append((day, f"{label}公布期限（金融業另有規定）"))
    return out


def _exright_text(details: dict[str, Any]) -> str:
    action = str(details.get("action") or "")
    label = "除權息" if "權" in action and "息" in action else "除權" if "權" in action else "除息"
    if "息" not in action:
        return label
    cash = _num(details.get("cash_dividend_per_share"))
    return f"{label}，現金股利 {cash:g} 元" if cash else f"{label}，金額尚未公布"


def load_dispositions(cursor, codes: list[str], today: dt.date) -> dict[str, dt.date]:
    """Last restricted day of every disposition still in force; ``effective_date`` is only the notice."""

    cursor.execute(
        f"""
        SELECT entity_id, value_text FROM source_records
        WHERE quality_status='ok' AND entity_type='stock' AND event_type='trading_disposition'
          AND entity_id IN ({_placeholders(codes)}) AND effective_date BETWEEN %s AND %s
        """,
        (*codes, today - dt.timedelta(days=DISPOSITION_LOOKBACK_DAYS), today),
    )
    active: dict[str, dt.date] = {}
    for code, text in cursor.fetchall():
        finish = _date(digest_context._safe_json(text).get("end_date"))
        if finish and finish >= today:
            active[code] = max(finish, active.get(code, finish))
    return active


def load_calendar(
    cursor, codes: list[str], names: dict[str, str], today: dt.date, dispositions: dict[str, dt.date],
) -> list[tuple[dt.date, str]]:
    """Dated events for the holdings in the next two weeks, oldest first."""

    end = today + dt.timedelta(days=CALENDAR_DAYS)
    events = [(day, f"{code} {names.get(code, '')}：處置最後一天") for code, day in dispositions.items() if day <= end]
    cursor.execute(
        f"""
        SELECT entity_id, effective_date, value_text
        FROM source_records
        WHERE quality_status='ok' AND entity_type='stock' AND event_type='corporate_action_preannouncement'
          AND entity_id IN ({_placeholders(codes)}) AND effective_date BETWEEN %s AND %s
        """,
        (*codes, today, end),
    )
    for code, effective, text in cursor.fetchall():
        events.append((_date(effective), f"{code} {names.get(code, '')}：{_exright_text(digest_context._safe_json(text))}"))
    cursor.execute(
        f"""
        SELECT 證券代號, 資料日期 FROM stock.`法說會_首見`
        WHERE 證券代號 IN ({_placeholders(codes)}) AND 資料日期 BETWEEN %s AND %s AND last_seen_on >= %s
        """,
        (*codes, today, end, today - dt.timedelta(days=CALL_SEEN_WITHIN_DAYS)),
    )
    for code, day in cursor.fetchall():
        events.append((_date(day), f"{code} {names.get(code, '')}：法說會"))
    return sorted(set(events))


# ------------------------------------------------------------------ revenue


def revenue_check(history: pd.DataFrame, universe: set[str]) -> dict[str, dict[str, Any]]:
    """Growth and 12-month-high position per code, ranked within ``universe`` for the same month.

    ``history`` has columns code, month, revenue, yoy. The reference month is the latest one that
    nearly all companies have reported: early filers must not make everyone else look overdue.
    """

    if history.empty:
        return {}
    counts = history.groupby("month")["code"].nunique()
    reference = counts[counts >= counts.max() * REVENUE_MONTH_COVERAGE].index.max()
    frame = history[history["month"] <= reference].sort_values(["code", "month"])
    rows = {}
    for code, group in frame.groupby("code"):
        window = group.tail(REVENUE_MONTHS)
        last = group.iloc[-1]
        if last["month"] != reference:
            rows[code] = {"month": last["month"], "stale": True}
            continue
        prior = group["yoy"].iloc[-4:-1]
        highest = window["revenue"].max()
        yoy = None if pd.isna(last["yoy"]) else float(last["yoy"])
        prior3 = float(prior.mean()) if len(prior) == 3 and prior.notna().all() else None
        rows[code] = {
            "month": last["month"],
            "stale": False,
            "yoy": yoy,
            "prior3": prior3,
            "acceleration": yoy - prior3 if yoy is not None and prior3 is not None else None,
            "high_ratio": float(last["revenue"] / highest)
            if window["revenue"].count() >= MIN_REVENUE_MONTHS and highest > 0 else None,
        }
    for source, target in (("high_ratio", "high_percentile"), ("acceleration", "acceleration_percentile")):
        values = pd.Series({c: r[source] for c, r in rows.items()
                            if c in universe and r.get(source) is not None}, dtype=float)
        for code, percentile in values.rank(pct=True).items():
            rows[code][target] = float(percentile)
    return rows


def load_revenue(cursor, today: dt.date) -> pd.DataFrame:
    cursor.execute(
        """
        SELECT TRIM(證券代號), 資料日期, 當月營收, `去年同月增減(%%)`, 當月累計營收
        FROM stock.月營收資訊
        WHERE 資料日期 >= %s AND 資料日期 < %s AND 證券代號 REGEXP '^[1-9][0-9]{3}$'
        """,
        # A month is reported after it ends, so the current month can never be in the data.
        (today.replace(day=1) - dt.timedelta(days=REVENUE_MONTHS * 31 + 31), today.replace(day=1)),
    )
    frame = pd.DataFrame(cursor.fetchall(), columns=["code", "month", "revenue", "yoy", "cumulative"])
    for column in ("revenue", "yoy", "cumulative"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


# ------------------------------------------------------------------ quarterly statements


def quarter_view(income: dict[dt.date, dict[str, Any]]) -> dict[str, Any] | None:
    """Latest single quarter and the period it is compared with.

    Filings are cumulative from January. The comparison prefers the same quarter last year, then
    the previous single quarter, then the cumulative period before the latest quarter.
    """

    cumulative = {
        (day.year, (day.month + 2) // 3): {key: _pick(payload, names) for key, names in INCOME_COLUMNS.items()}
        for day, payload in income.items()
    }

    def single(year: int, quarter: int) -> dict[str, float | None] | None:
        current = cumulative.get((year, quarter))
        if current is None or quarter == 1:
            return current
        previous = cumulative.get((year, quarter - 1))
        if previous is None:
            return None
        return {
            key: None if current[key] is None or previous[key] is None else current[key] - previous[key]
            for key in current
        }

    if not cumulative:
        return None
    year, quarter = max(cumulative)
    latest = single(year, quarter)
    if latest is None:
        return None
    before = (year, quarter - 1) if quarter > 1 else (year - 1, 4)
    options = (
        (single(year - 1, quarter), "去年同季"),
        (single(*before), "前一季"),
        (cumulative.get((year, quarter - 1)) if quarter > 1 else None,
         "上半年" if quarter == 3 else "前三季" if quarter == 4 else "第一季"),
    )
    base, base_label = next(((b, label) for b, label in options if b and _margins(b)), (None, ""))
    return {
        "period": f"{year}Q{quarter}",
        "end": dt.date(year, quarter * 3, calendar.monthrange(year, quarter * 3)[1]),
        "eps": latest["eps"],
        "margins": _margins(latest),
        "base_margins": _margins(base) if base else {},
        "base_label": base_label,
        "cumulative_revenue": cumulative[(year, quarter)]["revenue"],
    }


def _margins(values: dict[str, float | None]) -> dict[str, float]:
    revenue = values.get("revenue")
    if not revenue or revenue <= 0:
        return {}
    return {
        key: values[source] / revenue * 100.0
        for key, source in (("gross", "gross_profit"), ("operating", "operating_income"))
        if values.get(source) is not None
    }


def tie_out(
    view: dict[str, Any], balance: dict[str, Any] | None, monthly_cumulative: float | None,
) -> tuple[list[str], bool]:
    """Return (reasons not to trust the filing, whether any check could be made at all)."""

    problems: list[str] = []
    checked = False
    if balance:
        assets, liabilities, equity = (_pick(balance, BALANCE_COLUMNS[key]) for key in ("assets", "liabilities", "equity"))
        if None not in (assets, liabilities, equity):
            checked = True
            if abs(assets - liabilities - equity) > max(2.0, abs(assets) * 0.001):
                problems.append("資產不等於負債加權益")
    revenue = view.get("cumulative_revenue")
    if revenue and monthly_cumulative:
        checked = True
        gap = (revenue / monthly_cumulative - 1.0) * 100.0
        if abs(gap) > STATEMENT_TIE_PCT:
            problems.append(f"季報營收與月營收累計相差 {gap:+.1f}%")
    return problems, checked


def load_statements(cursor, codes: list[str]) -> dict[str, dict[str, dict[dt.date, dict[str, Any]]]]:
    cursor.execute(
        f"""
        SELECT entity_id, event_type, effective_date, payload
        FROM source_records
        WHERE quality_status='ok' AND entity_id IN ({_placeholders(codes)})
          AND event_type IN ('quarterly_income_statement', 'quarterly_balance_sheet')
        ORDER BY id
        """,
        tuple(codes),
    )
    out: dict[str, dict[str, dict[dt.date, dict[str, Any]]]] = {}
    for code, event_type, day, payload in cursor.fetchall():
        kind = "income" if event_type == "quarterly_income_statement" else "balance"
        period = _date(day)
        if period:
            out.setdefault(code, {"income": {}, "balance": {}})[kind][period] = digest_context._safe_json(payload)
    return out


# ------------------------------------------------------------------ peer valuation


def peer_valuation(snapshot: pd.DataFrame, code: str) -> dict[str, Any] | None:
    """Position of one stock inside its industry; ``snapshot`` has code, industry, pe, pb.

    PE <= 0 means a loss, not a cheap stock, so those peers are left out of the PE comparison.
    """

    row = snapshot[snapshot["code"] == code]
    if row.empty or not row.iloc[0]["industry"]:
        return None
    own = row.iloc[0]
    peers = snapshot[(snapshot["industry"] == own["industry"]) & (snapshot["code"] != code)].copy()
    peers["roe"] = peers["pb"] / peers["pe"] * 100.0
    result: dict[str, Any] = {"industry": own["industry"]}
    for key in ("pe", "pb"):
        values = peers[key].dropna()
        if pd.isna(own[key]) or len(values) < MIN_PEERS:
            continue
        result[key] = {
            "value": float(own[key]), "median": float(values.median()), "peers": len(values),
            "higher_than_pct": float((values < own[key]).mean() * 100.0),
        }
    if not pd.isna(own["pe"]) and not pd.isna(own["pb"]) and peers["roe"].count() >= MIN_PEERS:
        # P/B divided by P/E is earnings over book value, so this needs no extra data source.
        result["roe"] = {"value": float(own["pb"] / own["pe"] * 100.0), "median": float(peers["roe"].median())}
    result["no_pe"] = bool(pd.isna(own["pe"]))
    return result


def premium_percentiles(snapshot: pd.DataFrame, universe: set[str]) -> dict[str, float]:
    """How expensive P/B is for the ROE behind it, as a percentile (1.0 = least supported).

    Same construction as ``premium_daily`` in tools/factor_lab/run_quarterly_quality.py: the P/B
    percentile minus the ROE percentile inside each industry, then ranked across the universe. ROE
    is P/B over P/E; no P/E next to a positive P/B is a loss and ranks lowest.
    """

    frame = snapshot[snapshot["code"].isin(universe) & (snapshot["pb"] > 0)
                     & ~snapshot["industry"].isin(REVENUE_UNRELIABLE_INDUSTRIES)].copy()
    frame["roe"] = (frame["pb"] / frame["pe"]).fillna(-1.0)
    groups = frame.groupby("industry")
    frame["gap"] = groups["pb"].rank(pct=True) - groups["roe"].rank(pct=True)
    frame = frame[groups["code"].transform("size") >= MIN_PEERS]
    return dict(zip(frame["code"], frame["gap"].rank(pct=True)))


def load_liquid_codes(cursor, today: dt.date) -> set[str]:
    """Stocks whose 20-session median turnover reaches the threshold used in the factor studies."""

    cursor.execute(
        """
        SELECT 資料日期, TRIM(證券代號), 收盤, 成交量 FROM stock.個股成交資訊
        WHERE 資料日期 BETWEEN %s AND %s AND 證券代號 REGEXP '^[1-9][0-9]{3}$'
        """,
        (today - dt.timedelta(days=45), today),
    )
    frame = pd.DataFrame(cursor.fetchall(), columns=["day", "code", "close", "lots"])
    frame = frame[frame["day"].isin(sorted(frame["day"].unique())[-RETURN_SESSIONS:])]
    turnover = pd.to_numeric(frame["close"], errors="coerce") * pd.to_numeric(frame["lots"], errors="coerce") * 1000
    stats = turnover.groupby(frame["code"]).agg(["median", "count"])
    return set(stats.index[(stats["median"] >= MIN_TURNOVER_TWD) & (stats["count"] >= 15)])


def load_industries(cursor, codes: list[str]) -> dict[str, str]:
    """Industry of each holding that is a stock. ETFs have none, which is how the two are told apart."""

    cursor.execute(
        f"""
        SELECT TRIM(證券代號), TRIM(產業別) FROM stock.全證券代碼相關資料表
        WHERE 證券代號 IN ({_placeholders(codes)}) AND TRIM(COALESCE(產業別, '')) <> ''
        """,
        tuple(codes),
    )
    return dict(cursor.fetchall())


def load_valuation(cursor, today: dt.date) -> tuple[dt.date | None, pd.DataFrame]:
    """Latest day on which both markets are present, so listed and OTC peers share one date."""

    cursor.execute(
        """
        SELECT b.資料日期, TRIM(b.證券代號), TRIM(t.市場別), TRIM(t.產業別), b.本益比, b.股價淨值比
        FROM stock.個股基本指標 b
        JOIN stock.全證券代碼相關資料表 t ON t.證券代號 = b.證券代號
        WHERE b.資料日期 BETWEEN %s AND %s AND b.證券代號 REGEXP '^[1-9][0-9]{3}$'
        """,
        (today - dt.timedelta(days=STALE_PRICE_DAYS), today),
    )
    frame = pd.DataFrame(cursor.fetchall(), columns=["day", "code", "market", "industry", "pe", "pb"])
    if frame.empty:
        return None, frame
    complete = frame.groupby("day")["market"].agg(lambda s: {"上市", "上櫃"} <= set(s))
    if not complete.any():
        return None, frame.iloc[0:0]
    day = complete[complete].index.max()
    latest = frame[frame["day"] == day].copy()
    for column in ("pe", "pb"):
        values = pd.to_numeric(latest[column], errors="coerce")
        latest[column] = values.where(values > 0)
    return _date(day), latest


# ------------------------------------------------------------------ price and flow


def load_prices(cursor, codes: list[str], today: dt.date) -> pd.DataFrame:
    cursor.execute(
        f"""
        SELECT 資料日期, TRIM(證券代號), 收盤, 成交量 FROM stock.個股成交資訊
        WHERE 資料日期 BETWEEN %s AND %s AND 證券代號 IN ({_placeholders(codes)})
        """,
        (today - dt.timedelta(days=PRICE_LOOKBACK_DAYS), today, *codes),
    )
    frame = pd.DataFrame(cursor.fetchall(), columns=["date", "code", "close", "vol"])
    for column in ("close", "vol"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


def price_view(prices: pd.DataFrame, code: str, today: dt.date) -> dict[str, Any] | None:
    series = prices[(prices["code"] == code) & (prices["close"] > 0)].sort_values("date")
    if series.empty:
        return None
    closes = series["close"].tolist()
    last_day = _date(series["date"].iloc[-1])
    change = (closes[-1] / closes[-1 - RETURN_SESSIONS] - 1.0) * 100.0 if len(closes) > RETURN_SESSIONS else None
    return {"close": closes[-1], "day": last_day, "change_pct": change,
            "stale": (today - last_day).days > STALE_PRICE_DAYS}


def load_institutions(cursor, codes: list[str], prices: pd.DataFrame) -> dict[str, dict[str, Any]]:
    days = sorted({_date(day) for day in prices["date"]})[-flow_context.WINDOW_SESSIONS:]
    if not days:
        return {}
    cursor.execute(
        f"""
        SELECT 資料日期, TRIM(證券代號), 外資買賣超股數, 投信買賣超股數, 自營商買賣超股數
        FROM stock.三大法人買賣
        WHERE 資料日期 BETWEEN %s AND %s AND 證券代號 IN ({_placeholders(codes)})
        """,
        (days[0], days[-1], *codes),
    )
    # A row with a missing figure is dropped, so it lowers the coverage instead of counting as zero.
    inst = {(code, _date(day)): (_num(f), _num(t), _num(d))
            for day, code, f, t, d in cursor.fetchall() if None not in (f, t, d)}
    volume = {(code, _date(day)): float(vol) for day, code, vol in zip(prices["date"], prices["code"], prices["vol"])
              if not pd.isna(vol)}
    out = {}
    for code in codes:
        info = flow_context.institution_context(code, days, inst, volume)
        if info:
            out[code] = info
    return out


# ------------------------------------------------------------------ one stock


def evidence_flags(
    revenue: dict[str, Any] | None, risk_tags: list[str], revenue_usable: bool = True,
    disposition_end: dt.date | None = None, premium_percentile: float | None = None,
) -> dict[str, list[str]]:
    """Split findings into tested evidence (against / for) and untested exchange notices."""

    against = [tag for tag in risk_tags if tag.startswith(CALL_TAG)]
    notices = [tag for tag in risk_tags if not tag.startswith((CALL_TAG, *REPLACED_TAGS))]
    if disposition_end:
        notices.insert(0, f"處置中(到 {disposition_end.month}/{disposition_end.day})")
    supporting: list[str] = []
    if revenue_usable and revenue:
        slowdown, position = revenue.get("acceleration_percentile"), revenue.get("high_percentile")
        if slowdown is not None and slowdown <= 0.20:
            against.append(SLOWDOWN_TAG)
        if position is not None and position <= 0.20:
            against.append(LOW_REVENUE_TAG)
        elif position is not None and position >= 0.80:
            supporting.append(HIGH_REVENUE_TAG)
    # Only the expensive side held up over 2015-2026; a cheap, profitable stock is not a finding.
    if premium_percentile is not None and premium_percentile >= 0.80:
        against.append(PREMIUM_TAG)
    return {"against": against, "for": supporting, "notices": notices}


def split_conditions(evidence: dict[str, dict[str, Any]]) -> dict[str, tuple[str, ...]]:
    """Tags of the conditions that are listed, suspended, or have no evaluation (``unverified``)."""

    groups: dict[str, list[str]] = {condition_revalidation.LISTED: [], condition_revalidation.SUSPENDED: [],
                                    "unverified": []}
    for key, tag in CONDITION_TAGS.items():
        groups[evidence[key]["status"] if key in evidence else "unverified"].append(tag)
    return {name: tuple(tags) for name, tags in groups.items()}


def keep_listed(flags: dict[str, list[str]], conditions: dict[str, tuple[str, ...]]) -> dict[str, list[str]]:
    """Drop findings whose condition is suspended or has no evaluation; exchange notices stay."""

    listed = conditions[condition_revalidation.LISTED]
    return {**flags, **{key: [tag for tag in flags[key] if tag.startswith(listed)] for key in ("against", "for")}}


def findings_text(
    found: list[str], tags: tuple[str, ...], conditions: dict[str, tuple[str, ...]], none_found: str,
    unknown: tuple[str, ...] = (),
) -> str:
    """Findings of one side. What could not be checked is named, never read as "not hit".

    ``unknown``: conditions that cannot be judged for this stock (no data, or outside the tested group);
    the other lines of the card say why.
    """

    unverified = [tag for tag in tags if tag in conditions["unverified"]]
    if len(unverified) == len(tags):
        return "沒有驗證結果，不判讀"
    listed = [tag for tag in tags if tag in conditions[condition_revalidation.LISTED]]
    unusable = [tag for tag in listed if tag in unknown]
    if not listed:
        text = "條件已停列，不判讀"
    elif len(unusable) == len(listed) and not found:
        text = "這檔不判讀"
    else:
        text = "；".join(found) or none_found
        if unusable:
            text += "；這檔不判讀：" + "、".join(SHORT_NAMES[tag] for tag in unusable)
    return text + ("；沒有驗證結果、不判讀：" + "、".join(unverified) if unverified else "")


def evidence_text(evidence: dict[str, dict[str, Any]], today: dt.date) -> str:
    """The long-horizon evidence behind the findings, with the date its data really ends on."""

    known = {key: evidence[key] for key in CONDITION_TAGS if key in evidence}
    if not known:
        return "正反面條件還沒有每週驗證結果，這次一律不判讀，不代表沒有反面證據。"
    lines = [f"「反面」與「支持」只列長期證據仍成立的條件。目前長期證據（截至 "
             f"{min(row['data_through'] for row in known.values())}，每週以全段歷史重算，含下市股）："]
    for key, tag in CONDITION_TAGS.items():
        row = known.get(key)
        if row is None:
            lines.append(f"・{tag}：沒有驗證結果，不判讀")
            continue
        details = digest_context._safe_json(row["evidence_json"])
        recent = _num(details.get("excess_since_split_pct"))
        text = (f"之後 {row['horizon_sessions']} 日比同期個股平均 {row['excess_pct']:+.1f}%"
                + (f"（2023 年起 {recent:+.1f}%）" if recent is not None else "")
                + f"，{row['years_total']} 年中 {row['years_agree']} 年{'落後' if details.get('direction') == -1 else '領先'}"
                # Returns must mature first, so the newest signal is up to a year older than the prices.
                + f"，訊號到 {row['signal_to']}")
        if tag == CALL_TAG:
            text += "。只測過日成交值中位數 1,000 萬以上的個股，而且從會後第一個週末起算（至少隔三天），剛開完會的幾天沒有測過"
        if row["status"] == condition_revalidation.SUSPENDED:
            text = f"{row['status_since']} 起停列，長期證據不再支持；{text}"
        elif row["failing_since"]:
            text += f"；{row['failing_since']} 起未達保留門檻，持續 {condition_revalidation.MIN_FAILING_DAYS} 天以上才停列"
        lines.append(f"・{tag}：{text}")
    evaluated = min(row["evaluated_on"] for row in known.values())
    if (today - evaluated).days > REVALIDATION_LATE_DAYS:
        lines.append(f"注意：上次重算是 {evaluated}，之後的每週驗證沒有完成。")
    return "\n".join(lines)


def revenue_line(revenue: dict[str, Any] | None, usable: bool = True) -> str:
    if not revenue:
        return "營收：沒有資料"
    month = f"{revenue['month'].month} 月"
    if revenue["stale"]:
        return f"營收：最新只到 {month}，還沒有本期資料"
    if revenue["yoy"] is None:
        return f"營收：{month}沒有去年同月可比"
    text = f"營收：{month}年增 {revenue['yoy']:+.1f}%"
    if not usable:
        return text + "（金融業營收含金融資產評價，不判讀）"
    if revenue["prior3"] is not None:
        text += f"（前三個月平均 {revenue['prior3']:+.1f}%）"
    if revenue["high_ratio"] is not None:
        text += "，創近一年新高" if revenue["high_ratio"] >= 0.9999 else f"，為近一年最高月的 {revenue['high_ratio'] * 100:.0f}%"
    return text


def statement_line(view: dict[str, Any] | None, problems: list[str], checked: bool = True) -> str:
    if view is None:
        return "財報：沒有可拆成單季的資料"
    if problems:
        return f"財報：{view['period']} 數字對不起來（{'；'.join(problems)}），這次不判讀"
    parts = []
    for key, label in (("gross", "毛利率"), ("operating", "營益率")):
        value, base = view["margins"].get(key), view["base_margins"].get(key)
        if value is not None:
            parts.append(f"{label} {value:.1f}%" + (f"（{view['base_label']} {base:.1f}%）" if base is not None else ""))
    if view["eps"] is not None:
        parts.append(f"每股盈餘約 {view['eps']:.2f} 元")
    if not parts:
        return f"財報：{view['period']} 沒有可用欄位"
    return f"財報：{view['period']} 單季 " + "、".join(parts) + ("" if checked else "（缺資料，未對帳）")


def valuation_line(valuation: dict[str, Any] | None) -> str:
    if not valuation:
        return "估值：缺當日本益比與淨值比資料，無法和同業比"
    parts = []
    if "pe" in valuation:
        pe = valuation["pe"]
        parts.append(f"本益比 {_ratio(pe['value'])}（{valuation['industry']} {pe['peers']} 檔中位數 {_ratio(pe['median'])}，"
                     f"比 {pe['higher_than_pct']:.0f}% 的同業貴）")
    elif valuation["no_pe"]:
        parts.append("沒有本益比（多半是近四季虧損）")
    if "pb" in valuation:
        pb = valuation["pb"]
        parts.append(f"淨值比 {_ratio(pb['value'])}（中位數 {_ratio(pb['median'])}）")
    if "roe" in valuation:
        parts.append(f"換算股東權益報酬率 {valuation['roe']['value']:.0f}%（中位數 {valuation['roe']['median']:.0f}%）")
    return "估值：" + "、".join(parts) if parts else "估值：同業家數不足，不比較"


def _is_unknown(finding: str, current: dict[str, Any]) -> bool:
    """True when the data or the evaluation behind a finding is missing now, so nobody knows if it holds."""

    if finding == SLOWDOWN_TAG:
        known = current["slowdown_known"]
    elif finding == PREMIUM_TAG:
        known = current["premium_known"]
    else:
        known = current["revenue_known"] or not finding.startswith("營收")
    return not known or finding.startswith(current["unverified"])


def _is_suspended(finding: str, current: dict[str, Any]) -> bool:
    """The condition stopped counting; that says nothing about the stock, so it is not an improvement."""

    return finding.startswith(current["suspended"])


def change_line(current: dict[str, Any], previous: dict[str, Any] | None) -> str:
    """What moved since the last review; a first review says so instead of implying no change."""

    if previous is None:
        return "和上次比：第一次檢查，下次開始比較"
    parts = []
    for key, gained, lost in (
        ("against", "新增反面", "反面解除"), ("notices", "新增官方警示", "官方警示解除"), ("for", "新增支持", "支持消失"),
    ):
        before, now = set(previous.get(key) or []), set(current[key])
        parts += [f"{gained}「{item}」" for item in sorted(now - before)]
        parts += [f"{lost}「{item}」" for item in sorted(before - now)
                  if not _is_unknown(item, current) and not _is_suspended(item, current)]
    if current.get("period") and previous.get("period") and current["period"] != previous["period"]:
        parts.append(f"{current['period']} 財報已更新")
    return "和上次比：" + ("；".join(parts) if parts else "沒有變化")


def state_to_save(current: dict[str, Any], previous: dict[str, Any] | None) -> dict[str, Any]:
    """Keep findings that could not be checked this time, or they would return as new next time."""

    saved = {key: value for key, value in current.items() if key not in ("unverified", "suspended")}
    for key in ("against", "for"):
        unknown = {item for item in (previous or {}).get(key) or []
                   if _is_unknown(item, current) and not _is_suspended(item, current)}
        saved[key] = sorted(set(current[key]) | unknown)
    return saved


def _flag_key(text: str) -> str:
    """Drop a changing detail such as the date in 處置中(到 1/5) so it is not reported as new weekly."""

    return text.split("(")[0].strip()


# ------------------------------------------------------------------ assembly


def build_review(
    cursor, stock_cursor, holdings: dict[str, str], today: dt.date, previous: dict[str, Any] | None = None,
) -> tuple[str, list[dict[str, Any]], dict[str, Any]]:
    """Return (message, embeds, state). Read-only."""

    previous = previous or {}
    codes = sorted(holdings)
    prices = load_prices(cursor, codes, today)
    valuation_day, snapshot = load_valuation(cursor, today)
    # Classified by the security master, never by today's valuation: a missing valuation row must not
    # turn a stock into an "ETF" and skip its risk check.
    industries = load_industries(cursor, codes)
    stocks = [code for code in codes if code in industries]
    others = [code for code in codes if code not in stocks]
    embeds: list[dict[str, Any]] = []
    state: dict[str, Any] = {}
    flagged = 0
    evidence = condition_revalidation.load_latest(cursor)
    conditions = split_conditions(evidence)
    against_tags = tuple(tag for tag in CONDITION_TAGS.values() if tag not in SUPPORT_TAGS)
    verified = not set(against_tags) <= set(conditions["unverified"])

    dispositions = load_dispositions(cursor, codes, today)
    events = load_calendar(cursor, codes, holdings, today, dispositions)
    if stocks:
        events = sorted(events + reporting_deadlines(today, CALENDAR_DAYS))
    lines = [f"{_day(day)}　{text}" for day, text in events] or ["持股沒有已公告的除權息、法說會或處置到期。"]
    lines.append("只列官方已公告的日期；聯準會、物價指數等總經事件沒有收錄。")
    embeds.append({"title": f"未來 {CALENDAR_DAYS} 天", "description": "\n".join(lines), "color": 0x2980B9})

    if stocks:
        revenue_history = load_revenue(cursor, today)
        universe = load_liquid_codes(cursor, today)
        revenue = revenue_check(revenue_history, universe)
        premiums = premium_percentiles(snapshot, universe)
        statements = load_statements(cursor, stocks)
        institutions = load_institutions(cursor, stocks, prices[prices["code"].isin(stocks)])
        # strict: a failed lookup must fail the task, not read as "nothing speaks against this stock".
        risks = digest_context.build_stock_risk_context(cursor, stock_cursor, stocks, today, strict=True)
        cards = []
        for code in stocks:
            filings = statements.get(code, {"income": {}, "balance": {}})
            view = quarter_view(filings["income"])
            problems, checked = [], False
            if view:
                same = revenue_history[(revenue_history["code"] == code)
                                       & (revenue_history["month"].map(_date) == view["end"].replace(day=1))]
                monthly = _num(same["cumulative"].iloc[0]) if not same.empty else None
                problems, checked = tie_out(view, filings["balance"].get(view["end"]), monthly)
            usable = industries[code] not in REVENUE_UNRELIABLE_INDUSTRIES
            flags = keep_listed(evidence_flags(revenue.get(code), risks.get(code, []), usable,
                                               dispositions.get(code), premiums.get(code)), conditions)
            current = {key: sorted(_flag_key(tag) for tag in tags) for key, tags in flags.items()}
            current["period"] = view["period"] if view else None
            current["revenue_known"] = usable and "high_percentile" in revenue.get(code, {})
            # Position needs revenue only; the slowdown also needs four months of growth rates.
            current["slowdown_known"] = usable and "acceleration_percentile" in revenue.get(code, {})
            current["premium_known"] = code in premiums
            current["unverified"] = conditions["unverified"]
            current["suspended"] = conditions[condition_revalidation.SUSPENDED]
            state[code] = state_to_save(current, previous.get(code))
            flagged += bool(flags["against"] or flags["notices"])
            unknown = tuple(tag for tag in CONDITION_TAGS.values() if _is_unknown(tag, current))
            institution = institutions.get(code)
            card = [
                _price_heading(code, holdings[code], price_view(prices, code, today)),
                "⚠️ 反面：" + findings_text(flags["against"], against_tags, conditions, "沒有命中長期測試過的避開條件", unknown),
                "支持：" + findings_text(flags["for"], SUPPORT_TAGS, conditions, "沒有命中長期測試過的加分條件", unknown),
                *(["官方警示：" + "；".join(flags["notices"])] if flags["notices"] else []),
                *([] if code in universe else ["（近 20 日成交值中位數不到 5,000 萬，在測試範圍外，營收與估值不列正反面）"]),
                change_line(current, previous.get(code)),
                revenue_line(revenue.get(code), usable),
                statement_line(view, problems, checked),
                valuation_line(peer_valuation(snapshot, code)),
                flow_context.institution_line(institution) if institution else "法人：近 5 日沒有資料",
            ]
            cards.append((len(flags["against"]) + len(flags["notices"]), "\n".join(card)))
        # The holding with the most evidence against it is what the reader should see first.
        cards.sort(key=lambda item: -item[0])
        for index, chunk in enumerate(_chunks([text for _, text in cards])):
            embeds.append({"title": "個股檢查" + ("（續）" if index else ""), "description": chunk,
                           "color": 0xE67E22 if any(count for count, _ in cards) else 0x27AE60})
    if others:
        embeds.append({
            "title": "ETF 與其他",
            "description": "\n".join(_price_heading(code, holdings[code], price_view(prices, code, today)) for code in others),
            "color": 0x7F8C8D,
        })
    embeds.append({
        "title": "怎麼讀",
        "description": (
            f"{evidence_text(evidence, today)}\n"
            "以上是一群股票的長期平均，單一個股不一定適用，命中不代表該賣或該買。"
            "其餘的官方警示、財報、估值、法人數字只當背景，不計入正反面。"
            f"股價未還原除權息；同業估值日期 {valuation_day or '無資料'}。以上不構成投資建議。"
        ),
        "color": 0x95A5A6,
    })
    summary = f"{len(stocks)} 檔個股中 {flagged} 檔有" + ("反面證據或官方警示" if verified else "官方警示；正反面沒有驗證結果")
    message = f"📋 持股週檢｜{today:%Y/%m/%d}｜" + (summary if stocks else "沒有個股持股")
    return message, embeds, state


def _price_heading(code: str, name: str, price: dict[str, Any] | None) -> str:
    heading = f"**{code} {alerts.sanitize_discord_text(name, 40)}**" if name != code else f"**{code}**"
    if price is None:
        return f"{heading}｜近 {PRICE_LOOKBACK_DAYS} 天沒有股價，可能已下市或代號有誤"
    text = f"{heading}｜收 {price['close']:g}"
    if price["stale"]:
        return f"{text}（最後成交日 {price['day']}）"
    change = price["change_pct"]
    return text + (f"｜近 {RETURN_SESSIONS} 日 {change:+.1f}%" if change is not None else f"｜股價資料未滿 {RETURN_SESSIONS} 日")


def _chunks(cards: list[str]) -> list[str]:
    """Group whole cards into descriptions of at most ``EMBED_MAX_CHARS``."""

    out: list[str] = []
    for card in cards:
        if out and len(out[-1]) + len(card) + 2 <= EMBED_MAX_CHARS:
            out[-1] += "\n\n" + card
        else:
            out.append(card)
    return out


def split_requests(message: str, embeds: list[dict[str, Any]]) -> list[tuple[str, list[dict[str, Any]]]]:
    """Pack embeds into as few webhook calls as fit the byte limit, which CJK text reaches quickly."""

    parts: list[tuple[str, list[dict[str, Any]]]] = [(message, [])]
    for embed in embeds:
        text, current = parts[-1]
        if current and (len(current) >= MAX_EMBEDS or request_bytes(text, [*current, embed]) > DIGEST_BYTE_BUDGET):
            parts.append((f"{message}（續）", [embed]))
        else:
            current.append(embed)
    return parts


# ------------------------------------------------------------------ delivery


def _ticket(week: str, part: int) -> dict[str, Any]:
    return {
        "rule": {"rule_key": RULE_KEY},
        "record": {
            "record_hash": hashlib.sha256(f"{RULE_KEY}:{week}:{part}".encode()).hexdigest(),
            "source_key": RULE_KEY, "entity_id": "portfolio", "event_type": RULE_KEY,
        },
    }


def _deliver(connection, cursor, week: str, parts: list[tuple[str, list[dict[str, Any]]]]) -> int:
    """Send the parts not sent yet this week; a retry therefore never repeats a delivered part."""

    sent = 0
    for number, (text, embeds) in enumerate(parts):
        ticket = _ticket(week, number)
        claimed = alerts._claim_notification(cursor, ticket, text, alerts._now())
        connection.commit()
        if not claimed:
            cursor.execute(
                "SELECT status FROM portfolio_notification_record WHERE rule_key=%s AND record_hash=%s",
                (RULE_KEY, ticket["record"]["record_hash"]),
            )
            if cursor.fetchone()[0] != "sent":
                # An earlier run died between claiming and recording. The claim expires after an hour.
                raise RuntimeError(f"Part {number + 1}/{len(parts)} has an unfinished claim; retry later")
            continue
        delivered = False
        try:
            delivered = alerts._discord_notifier().notify(msg=text, embeds=embeds) is True
        finally:
            alerts._mark_notification(cursor, ticket, text, "sent" if delivered else "failed", alerts._now())
            connection.commit()
        if not delivered:
            raise RuntimeError(f"Discord rejected part {number + 1}/{len(parts)} of the weekly holdings review")
        sent += 1
    return sent


def send_weekly_review(scheduled_on: str | None = None) -> dict[str, Any]:
    """Send at most one review per ISO week; each part is claimed in the ledger before the call.

    ``scheduled_on`` (ISO date) names the week, so a retry after midnight on Monday stays the same review.
    """

    today = alerts._taipei_today()
    year, number, _ = (_date(scheduled_on) or today).isocalendar()
    week = f"{year}-W{number:02d}"
    connection, cursor, engine = _open_connection()
    stock_connection = stock_engine = None
    try:
        create_portfolio_schema(cursor)
        holdings = alerts._load_holdings(cursor)
        if not holdings:
            return {"status": "no_holdings"}
        stock_connection, stock_cursor, stock_engine = get_sql_from_config("stock")
        saved = json.loads(alerts._get_state(cursor, STATE_KEY) or "{}")
        message, embeds, state = build_review(cursor, stock_cursor, holdings, today, saved.get("stocks"))
        parts = split_requests(message, embeds)
        sent = _deliver(connection, cursor, week, parts)
        # The second condition repairs a run that died after sending but before saving.
        if sent or saved.get("week") != week:
            record = json.dumps({"week": week, "stocks": state}, ensure_ascii=False)
            alerts._set_state(cursor, STATE_KEY, record, alerts._now())
            connection.commit()
        if not sent:
            return {"status": "already_sent", "week": week}
        return {"status": "sent", "week": week, "holdings": len(holdings), "parts": len(parts)}
    finally:
        for conn, eng in ((stock_connection, stock_engine), (connection, engine)):
            if conn:
                conn.close()
            if eng:
                eng.dispose()


def preview(codes: list[str] | None = None, today: dt.date | None = None) -> str:
    """Render a review as text. Reads only: nothing is sent, claimed or stored."""

    today = today or alerts._taipei_today()
    connection, cursor, engine = _open_connection()
    stock_connection, stock_cursor, stock_engine = get_sql_from_config("stock")
    try:
        holdings = alerts._load_holdings(cursor)
        if codes:
            cursor.execute(
                f"SELECT TRIM(證券代號), TRIM(證券名稱) FROM stock.全證券代碼相關資料表 WHERE 證券代號 IN ({_placeholders(codes)})",
                tuple(codes),
            )
            names = dict(cursor.fetchall())
            holdings = {code: names.get(code, code) for code in codes}
        message, embeds, _ = build_review(cursor, stock_cursor, holdings, today)
        blocks = []
        for text, part in split_requests(message, embeds):
            blocks.append(f"{text}  <{request_bytes(text, part):,} bytes>")
            blocks += [f"【{embed['title']}】\n{embed['description']}" for embed in part]
        return "\n\n".join(blocks)
    finally:
        stock_connection.close()
        stock_engine.dispose()
        connection.close()
        engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Print the weekly holdings review without sending it.")
    parser.add_argument("--codes", help="comma-separated stock codes; default is the enabled holdings")
    arguments = parser.parse_args()
    print(preview([c.strip() for c in arguments.codes.split(",") if c.strip()] if arguments.codes else None))
