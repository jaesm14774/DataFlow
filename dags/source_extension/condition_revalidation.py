"""Weekly, full-history revalidation of the avoid / support conditions of the holdings review.

``rule_revalidation`` covers buy rules: whatever is active there is pushed as a stock pick. The
conditions here work the other way round, they annotate a stock somebody already holds, so they
have their own table and never touch ``RULES`` or ``validated_rule_*`` (the daily digest announces
every row of ``validated_rule_history``). Nothing in this module sends a message.

Every run recomputes the whole history, delisted stocks included, with the definitions of
``tools/factor_lab`` (``run_study.py`` and ``run_quarterly_quality.py``); the earnings-call
condition follows section 7 of ``docs/signal_deepdive_report.md``. Changing a definition means
registering a new condition key, never editing an existing one.

* return: total return from the close of t+1 to the close of t+1+h, clipped, without entries locked
  limit-up; a stock that stops trading while held leaves at its last price;
* evidence unit: the signal date (mean of the flagged stocks minus the same-day universe mean),
  Newey-West t over the horizon;
* overlapping holding periods inflate that t, so the observed value is also compared with 200
  random relabellings of the companies. The one-sided share that does at least as well is
  ``placebo_p``, and that is what decides, not the t value.

Status policy (written on 2026-12-22, before any number of this module was computed)

* Every condition starts as ``listed``: all of them were already in use on that day.
* An evaluation is *failing* when, over the full history, the excess has the wrong sign or
  ``placebo_p`` is above 0.05. Joining takes 0.01; the gap keeps a borderline value from flapping.
* ``listed`` -> ``suspended`` only when every evaluation has been failing for at least 90 days and at
  least 60 further sessions of signals have matured in that time. One sound evaluation resets the
  clock. No short window is an input anywhere.
* ``suspended`` -> ``listed`` after at least 90 days through the full gate: t of at least 2,
  the years before 2023 and those from 2023 on both in the registered direction, at least 70% of the
  years in that direction, and ``placebo_p`` of at most 0.01. Factors are measured from 2015, the
  earnings calls over every call on record, as in their studies.
* The registered direction never changes. A condition that reverses is suspended, not inverted.

Missing input is unknown: a failed download, a stale price table or a history that became shorter
raises, nothing is stored, and readers keep the previous result with its real date.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import datetime as dt
import json
import logging
import sys
import time
from typing import Any

import numpy as np
import pandas as pd
import requests

from lib.get_sql import get_sql_from_config
from source_extension.adapters import parse_number, parse_roc_date
from source_extension.registry import _open_connection
from source_extension.rule_lifecycle import MIN_DATES_FOR_YEAR, newey_west_t
from source_extension.schema import SCHEMA_STATEMENTS, create_schema
from source_extension.signal_rules import build_adjusted_close, locked_limit_up_mask

LOGGER = logging.getLogger(__name__)

LISTED, SUSPENDED = "listed", "suspended"
WORST, BEST, EVENT = "worst_quintile", "best_quintile", "event"

HISTORY_START = dt.date(2010, 6, 1)
FACTOR_START = pd.Timestamp("2015-01-01")
SPLIT_DATE = pd.Timestamp("2023-01-01")
MIN_TURNOVER_TWD = 50_000_000
CALL_MIN_TURNOVER_TWD = 10_000_000
CALL_COOLDOWN_SESSIONS = 20
RETURN_CLIP = {20: 0.50, 60: 0.60, 240: 0.80}
MIN_INDUSTRY_PEERS = 8
FINANCIAL_INDUSTRY = "金融保險業"
REVENUE_CARRY_SESSIONS = 45

PLACEBO_SHUFFLES = 200
PLACEBO_STEP = 5  # every fifth session; overlapping returns carry almost no extra information
PLACEBO_WORKERS = 6
JOIN_P = 0.01
KEEP_P = 0.05
JOIN_T = 2.0
JOIN_YEAR_SHARE = 0.70
MIN_FAILING_DAYS = 90
MIN_FAILING_SESSIONS = 60
MIN_SUSPENDED_DAYS = 90

STALE_PRICE_DAYS = 16        # longer than the Lunar New Year closure
MIN_HISTORY_SHARE = 0.98     # fewer signal dates than this share of last time means data went missing

CONDITION_TABLE_STATEMENTS = tuple(s for s in SCHEMA_STATEMENTS if "validated_condition_" in s)


@dataclass(frozen=True)
class Condition:
    key: str
    panel: str      # name in the dict returned by ``build_panels``; higher is always better
    side: str
    direction: int  # registered sign of the excess return
    horizon: int


CONDITIONS = (
    Condition("revenue_slowdown", "rev_yoy_acc", WORST, -1, 60),
    Condition("revenue_far_from_high", "rev_12m_high_ratio", WORST, -1, 60),
    Condition("revenue_near_high", "rev_12m_high_ratio", BEST, +1, 60),
    Condition("premium_unsupported", "premium_support", WORST, -1, 240),
    Condition("after_earnings_call", "earnings_call", EVENT, -1, 20),
)


# ------------------------------------------------------------------ corporate actions

# source_records only holds these from 2026-12-21 on and lacks TPEx capital reductions, and history
# must not be added there because the buy rules would silently change with it.
ACTION_PAUSE_SECONDS = 3.0
ACTION_FEEDS = {
    # feed: (url, date, code, previous close, reference price, first year the exchange serves)
    "twse_exright": (
        "https://www.twse.com.tw/rwd/zh/exRight/TWT49U?startDate={y}0101&endDate={y}1231&response=json",
        "資料日期", "股票代號", "除權息前收盤價", "除權息參考價", 2010),
    "twse_reduction": (
        "https://www.twse.com.tw/rwd/zh/reducation/TWTAUU?startDate={y}0101&endDate={y}1231&response=json",
        "恢復買賣日期", "股票代號", "停止買賣前收盤價格", "恢復買賣參考價", 2011),
    "tpex_exright": (
        "https://www.tpex.org.tw/www/zh-tw/bulletin/exDailyQ?startDate={y}%2F01%2F01&endDate={y}%2F12%2F31&response=json",
        "除權息日期", "代號", "除權息前收盤價", "除權息參考價", 2010),
    "tpex_reduction": (
        "https://www.tpex.org.tw/www/zh-tw/bulletin/revivt?startDate={y}%2F01%2F01&endDate={y}%2F12%2F31&response=json",
        "恢復買賣日期", "股票代號", "最後交易日之收盤價格", "減資恢復買賣開始日參考價格", 2013),
}


def parse_actions(feed: str, year: int, payload: Any, current_year: int) -> list[tuple[dt.date, str, float, float]]:
    """(date, code, previous close, reference price) of ordinary stocks; anything unexpected raises."""

    _, date_field, code_field, previous_field, reference_field, _ = ACTION_FEEDS[feed]
    if not isinstance(payload, dict):
        raise ValueError(f"{feed} {year}: response is not an object")
    table = payload
    if feed.startswith("tpex"):
        tables = payload.get("tables")
        if not isinstance(tables, list) or not tables:
            raise ValueError(f"{feed} {year}: no table in the response")
        table = tables[0]
    elif str(payload.get("stat") or "").upper() != "OK" and "沒有符合條件" not in str(payload.get("stat")):
        raise ValueError(f"{feed} {year}: status {payload.get('stat')!r}")
    rows = table.get("data") or []
    if not rows:
        if year >= current_year:
            return []
        raise ValueError(f"{feed} {year}: a past year cannot be empty")
    total = table.get("totalCount")
    if total is not None and int(total) != len(rows):
        raise ValueError(f"{feed} {year}: {len(rows)} of {total} rows received")
    fields = [str(field).strip() for field in table.get("fields") or []]
    try:
        positions = [fields.index(name) for name in (date_field, code_field, previous_field, reference_field)]
    except ValueError as exc:
        raise ValueError(f"{feed} {year}: field layout changed ({exc})") from exc
    out = {}
    for row in rows:
        day, code, previous, reference = (row[position] for position in positions)
        code = str(code).strip()
        if not (len(code) == 4 and code.isdigit() and code[0] != "0"):
            continue
        parsed = parse_roc_date(day)
        if parsed is None or parsed.year != year:
            raise ValueError(f"{feed} {year}: unexpected date {day!r}")
        previous, reference = parse_number(previous), parse_number(reference)
        if previous and reference and previous > 0 and reference > 0:
            out.setdefault((parsed, code), (parsed, code, previous, reference))
    return list(out.values())


def fetch_actions(feed: str, year: int, current_year: int) -> list[tuple[dt.date, str, float, float]]:
    url = ACTION_FEEDS[feed][0].format(y=year)
    for attempt in range(4):
        try:
            response = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=60)
            response.raise_for_status()
            return parse_actions(feed, year, response.json(), current_year)
        except requests.RequestException:
            if attempt == 3:
                raise
            LOGGER.warning("%s %s failed, retrying", feed, year, exc_info=True)
            time.sleep(10 * (attempt + 1))
    raise AssertionError("unreachable")


def refresh_actions(connection, cursor, today: dt.date) -> int:
    """Store years never fetched plus the last two; each year is committed so a retry continues."""

    cursor.execute("SELECT DISTINCT feed, YEAR(action_date) FROM validated_condition_price_action")
    stored = {(feed, int(year)) for feed, year in cursor.fetchall()}
    count = 0
    for feed in ACTION_FEEDS:
        for year in range(ACTION_FEEDS[feed][-1], today.year + 1):
            if (feed, year) in stored and year < today.year - 1:
                continue
            rows = fetch_actions(feed, year, today.year)
            if rows:
                cursor.executemany(
                    "INSERT INTO validated_condition_price_action "
                    "(feed, action_date, stock_code, previous_close, reference_price) VALUES (%s,%s,%s,%s,%s) "
                    "ON DUPLICATE KEY UPDATE previous_close=VALUES(previous_close), "
                    "reference_price=VALUES(reference_price)",
                    [(feed, *row) for row in rows],
                )
            connection.commit()
            count += len(rows)
            time.sleep(ACTION_PAUSE_SECONDS)
    return count


def load_actions(cursor) -> pd.DataFrame:
    cursor.execute(
        "SELECT action_date, stock_code, reference_price / previous_close FROM validated_condition_price_action"
    )
    frame = pd.DataFrame(cursor.fetchall(), columns=["date", "code", "adj_factor"])
    if frame.empty:
        raise ValueError("no corporate actions stored; unadjusted prices must not be used instead")
    return frame


# ------------------------------------------------------------------ stock database

_CODES = "證券代號 REGEXP '^[1-9][0-9]{3}$'"


def _select(cursor, sql: str, params: tuple, columns: list[str], text: tuple[str, ...] = ("code",)) -> pd.DataFrame:
    cursor.execute(sql, params)
    frame = pd.DataFrame(cursor.fetchall(), columns=columns)
    for column in columns:
        if column == "date":
            frame[column] = pd.to_datetime(frame[column])
        elif column in text:
            # one shared object per distinct value instead of one per row
            frame[column] = [sys.intern(str(value).strip()) if value is not None else "" for value in frame[column]]
        else:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


def _by_year(cursor, table: str, fields: str, columns: list[str], start: dt.date, end: dt.date) -> pd.DataFrame:
    """Active rows before archived ones; read year by year so the driver never holds everything."""

    parts = []
    for year in range(start.year, end.year + 1):
        bounds = (max(start, dt.date(year, 1, 1)), min(end, dt.date(year, 12, 31)))
        for name in (table, f"delete_{table}"):
            parts.append(_select(
                cursor,
                f"SELECT 資料日期, 證券代號, {fields} FROM `{name}` WHERE 資料日期 BETWEEN %s AND %s AND {_CODES}",
                bounds, columns))
    return pd.concat([part for part in parts if not part.empty], ignore_index=True)


def load_inputs(cursor, today: dt.date) -> dict[str, pd.DataFrame]:
    """Long frames from the ``stock`` database, each including its ``delete_*`` archive."""

    def both(fields: str, table: str) -> str:
        return (f"SELECT {fields} FROM `{table}` WHERE {_CODES} "
                f"UNION ALL SELECT {fields} FROM `delete_{table}` WHERE {_CODES}")

    return {
        "price": _by_year(cursor, "個股成交資訊", "最高, 最低, 收盤, 成交量",
                          ["date", "code", "high", "low", "close", "vol"], HISTORY_START, today),
        "valuation": _by_year(cursor, "個股基本指標", "本益比, 股價淨值比", ["date", "code", "pe", "pb"],
                              dt.date(FACTOR_START.year, 1, 1), today),
        "revenue": _select(cursor, both("資料日期, 證券代號, 當月營收, `去年同月增減(%%)`", "月營收資訊"), (),
                           ["date", "code", "revenue", "yoy"]),
        "industry": _select(cursor, both("證券代號, 產業別", "全證券代碼相關資料表"), (),
                            ["code", "industry"], text=("code", "industry")),
        "calls": _select(cursor, both("資料日期, 證券代號", "法說會"), (), ["date", "code"]),
    }


# ------------------------------------------------------------------ panels


def _wide(frame: pd.DataFrame, column: str, sessions: pd.Index, codes: pd.Index) -> pd.DataFrame:
    """Date x code panel; an active row wins over an archived one because it comes first."""

    frame = frame[frame["code"].isin(codes)].drop_duplicates(["date", "code"])
    return frame.pivot(index="date", columns="code", values=column).reindex(index=sessions, columns=codes)


def _revenue_panels(revenue: pd.DataFrame, sessions: pd.Index, codes: pd.Index) -> dict[str, pd.DataFrame]:
    """Monthly figures, usable from the 11th of the following month and carried until the next one."""

    frame = revenue[revenue["date"].notna() & revenue["code"].isin(codes)]
    frame = frame.drop_duplicates(["date", "code"]).sort_values(["code", "date"]).copy()
    by_code = frame.groupby("code")
    highest = by_code["revenue"].transform(lambda s: s.rolling(12, min_periods=9).max())
    frame["rev_12m_high_ratio"] = frame["revenue"] / highest.replace(0, np.nan)
    frame["rev_yoy_acc"] = frame["yoy"] - by_code["yoy"].transform(lambda s: s.shift(1).rolling(3, min_periods=3).mean())
    frame["usable_on"] = frame["date"] + pd.offsets.MonthBegin(1) + pd.Timedelta(days=10)
    out = {}
    for name in ("rev_12m_high_ratio", "rev_yoy_acc"):
        monthly = frame.pivot_table(index="usable_on", columns="code", values=name, aggfunc="last").sort_index()
        calendar = sessions.union(monthly.index).sort_values()
        out[name] = monthly.reindex(index=calendar, columns=codes).ffill(limit=REVENUE_CARRY_SESSIONS).reindex(sessions)
    return out


def _industry_percentile(panel: pd.DataFrame, industry: pd.Series) -> pd.DataFrame:
    out = pd.DataFrame(np.nan, index=panel.index, columns=panel.columns)
    for _, members in industry.groupby(industry):
        block = panel[members.index.intersection(panel.columns)]
        if block.shape[1] >= MIN_INDUSTRY_PEERS:
            out[block.columns] = block.rank(axis=1, pct=True).where(block.notna().sum(axis=1) >= MIN_INDUSTRY_PEERS)
    return out


def _premium_support(pe: pd.DataFrame, pb: pd.DataFrame, industry: pd.DataFrame, liquid: pd.DataFrame) -> pd.DataFrame:
    """ROE percentile minus P/B percentile among industry peers: low = expensive without the profit.

    P/B over P/E is ROE. No P/E next to a positive P/B is a loss and ranks as the lowest ROE.
    """

    groups = industry.drop_duplicates("code").set_index("code")["industry"]
    groups = groups[(groups != "") & (groups != FINANCIAL_INDUSTRY)]
    eligible = liquid & (pb > 0)
    eligible.loc[:, ~eligible.columns.isin(groups.index)] = False
    pb, pe = pb.where(eligible), pe.where(eligible)
    loss = eligible & ~(pe > 0)
    roe = (pb / pe.where(pe > 0)).where(~loss, -1.0).where(eligible)
    return -(_industry_percentile(pb, groups) - _industry_percentile(roe, groups))


def _call_panel(calls: pd.DataFrame, universe: pd.DataFrame) -> pd.DataFrame:
    """1.0 on the last session before the first Saturday that is at least three days after a call.

    That Saturday is when the weekly collection makes a call visible, and it is the timing the
    published result was measured with. One event per company in 20 sessions.
    """

    sessions = universe.index
    events = calls.dropna().drop_duplicates(["date", "code"])
    known = events["date"] + pd.Timedelta(days=3)
    friday = known + pd.to_timedelta((5 - known.dt.weekday) % 7 - 1, unit="D")
    position = pd.Series(sessions.searchsorted(friday, side="right") - 1, index=events.index)
    column = pd.Series(universe.columns.get_indexer(events["code"]), index=events.index)
    usable = (position >= 0) & (column >= 0) & (friday <= sessions[-1])
    flags = np.full(universe.shape, np.nan)
    allowed = universe.to_numpy()
    last: dict[int, int] = {}
    for col, row in sorted(zip(column[usable], position[usable])):
        if allowed[row, col] and row - last.get(col, -CALL_COOLDOWN_SESSIONS) >= CALL_COOLDOWN_SESSIONS:
            flags[row, col] = 1.0
            last[col] = row
    return pd.DataFrame(flags, index=sessions, columns=universe.columns)


def build_panels(inputs: dict[str, pd.DataFrame], actions: pd.DataFrame) -> dict[str, Any]:
    """Every factor, universe and forward return on one date x code grid."""

    price = inputs["price"].drop_duplicates(["date", "code"])
    price = price[price["close"] > 0]
    sessions = pd.Index(sorted(price["date"].unique()))
    codes = pd.Index(sorted(price["code"].unique()))
    close, high, low, vol = (_wide(price, name, sessions, codes) for name in ("close", "high", "low", "vol"))
    turnover = (close * vol * 1000.0).rolling(20, min_periods=15).median()
    liquid = (turnover >= MIN_TURNOVER_TWD) & (close > 0)
    unbuyable = locked_limit_up_mask(close, high, low).shift(-1, fill_value=False).astype(bool)
    call_universe = (turnover >= CALL_MIN_TURNOVER_TWD) & ~unbuyable
    adjusted = build_adjusted_close(close, actions)
    entry = adjusted.shift(-1)
    forward = {
        horizon: ((adjusted.ffill(limit=horizon).shift(-1 - horizon) / entry - 1.0).clip(-clip, clip) * 100.0)
        .mask(unbuyable)
        for horizon, clip in RETURN_CLIP.items()
    }
    pe, pb = (_wide(inputs["valuation"], name, sessions, codes) for name in ("pe", "pb"))
    return {
        "sessions": sessions,
        "forward": forward,
        "liquid": liquid,
        "call_universe": call_universe,
        "premium_support": _premium_support(pe, pb, inputs["industry"], liquid),
        "earnings_call": _call_panel(inputs["calls"], call_universe),
        **_revenue_panels(inputs["revenue"], sessions, codes),
    }


# ------------------------------------------------------------------ evidence


def excess_series(panel: pd.DataFrame, returns: pd.DataFrame, universe: pd.DataFrame, side: str) -> pd.Series:
    """Per date: mean return of the flagged stocks minus that of every comparable stock."""

    valid = universe & returns.notna()
    if side == EVENT:
        flagged = valid & panel.notna()
    else:
        valid = valid & panel.notna()
        rank = panel.where(valid).rank(axis=1, pct=True)
        flagged = rank <= 0.20 if side == WORST else rank >= 0.80
    return (returns.where(flagged).mean(axis=1) - returns.where(valid).mean(axis=1)).dropna()


def placebo_test(
    panel: pd.DataFrame, returns: pd.DataFrame, universe: pd.DataFrame, condition: Condition,
) -> dict[str, float]:
    """Compare the observed t with those of randomly relabelled companies.

    Relabelling keeps how slowly a condition moves and how returns overlap, and removes only the link
    between a company's condition and its own return.
    """

    if condition.side == EVENT:
        days, lag = panel.index[panel.notna().any(axis=1)], condition.horizon
    else:
        days, lag = panel.index[::PLACEBO_STEP], condition.horizon // PLACEBO_STEP
    panel, universe, returns = panel.loc[days], universe.loc[days], returns.loc[days]
    codes = panel.columns[(panel.notna() & universe).any()]
    # An event is compared with every stock of the day, a quintile only with stocks that have the factor.
    if condition.side != EVENT:
        universe, returns = universe[codes], returns[codes]
    values = panel[codes].to_numpy()

    def score(order: np.ndarray) -> float:
        relabelled = pd.DataFrame(values[:, order], index=days, columns=codes)
        if condition.side == EVENT:
            relabelled = relabelled.reindex(columns=universe.columns)
        series = excess_series(relabelled, returns, universe, condition.side)
        return condition.direction * newey_west_t(series.to_numpy(), lag)

    observed = score(np.arange(len(codes)))
    with ThreadPoolExecutor(max_workers=PLACEBO_WORKERS) as pool:
        null = np.array(list(pool.map(
            lambda seed: score(np.random.default_rng(seed).permutation(len(codes))), range(PLACEBO_SHUFFLES))))
    # An undefined null value counts against the condition.
    at_least_as_good = int((~(null < observed)).sum())
    return {
        "placebo_p": (1 + at_least_as_good) / (PLACEBO_SHUFFLES + 1),
        "placebo_t": condition.direction * observed,
        "null_t_p95": condition.direction * float(np.nanpercentile(null, 95)),
    }


def measure(panels: dict[str, Any], condition: Condition) -> dict[str, Any]:
    """Long-horizon evidence of one condition; every figure keeps its natural sign."""

    panel, returns = panels[condition.panel], panels["forward"][condition.horizon]
    if condition.side == EVENT:
        universe = panels["call_universe"]
    else:
        keep = panels["sessions"] >= FACTOR_START
        panel, returns, universe = panel[keep], returns[keep], panels["liquid"][keep]
    series = excess_series(panel, returns, universe, condition.side)
    early, late = series[series.index < SPLIT_DATE], series[series.index >= SPLIT_DATE]
    if min(len(early), len(late)) < MIN_DATES_FOR_YEAR:
        raise ValueError(f"{condition.key}: only {len(early)} + {len(late)} usable signal dates")
    years = series.groupby(series.index.year).agg(["mean", "count"])
    years = years[years["count"] >= MIN_DATES_FOR_YEAR]  # a year with fewer dates is unknown, not a vote
    return {
        "horizon": condition.horizon,
        "direction": condition.direction,
        "signal_from": series.index[0].date(),
        "signal_to": series.index[-1].date(),
        "signal_dates": len(series),
        "excess_pct": float(series.mean()),
        "t_nw": newey_west_t(series.to_numpy(), condition.horizon),
        "excess_before_split_pct": float(early.mean()),
        "excess_since_split_pct": float(late.mean()),
        "years_total": len(years),
        "years_agree": int((years["mean"] * condition.direction > 0).sum()),
        "excess_by_year_pct": {str(year): round(float(mean), 2) for year, mean in years["mean"].items()},
        **placebo_test(panel, returns, universe, condition),
    }


# ------------------------------------------------------------------ status


@dataclass(frozen=True)
class State:
    status: str
    status_since: dt.date
    failing_since: dt.date | None
    reason: str


def is_failing(evidence: dict[str, Any]) -> bool:
    return not (evidence["excess_pct"] * evidence["direction"] > 0 and evidence["placebo_p"] <= KEEP_P)


def passes_gate(evidence: dict[str, Any]) -> bool:
    sign = evidence["direction"]
    return bool(
        evidence["t_nw"] * sign >= JOIN_T
        and evidence["excess_before_split_pct"] * sign > 0
        and evidence["excess_since_split_pct"] * sign > 0
        and evidence["years_agree"] >= JOIN_YEAR_SHARE * evidence["years_total"] > 0
        and evidence["placebo_p"] <= JOIN_P
    )


def decide(previous: State | None, evidence: dict[str, Any], today: dt.date, new_sessions: int) -> State:
    """Next status. ``new_sessions``: signal sessions matured since the first failing evaluation."""

    failing = is_failing(evidence)
    if previous is None:
        return State(LISTED, today, today if failing else None, "初次登錄：登錄前已在使用"
                     + ("；長期證據未達保留門檻，開始計時" if failing else ""))
    if previous.status == SUSPENDED:
        if (today - previous.status_since).days >= MIN_SUSPENDED_DAYS and passes_gate(evidence):
            return State(LISTED, today, None, "停列滿最短期間，且長期證據通過完整門檻")
        return State(SUSPENDED, previous.status_since, previous.failing_since, "維持停列：尚未滿足恢復條件")
    if not failing:
        return State(LISTED, previous.status_since, None, "長期證據仍成立")
    since = previous.failing_since or today
    if (today - since).days >= MIN_FAILING_DAYS and new_sessions >= MIN_FAILING_SESSIONS:
        return State(SUSPENDED, today, since, "全段歷史持續未達保留門檻，且已滿最短期間與足夠新樣本")
    return State(LISTED, previous.status_since, since, "長期證據未達保留門檻，未滿停列所需期間")


# ------------------------------------------------------------------ storage

_COLUMNS = (
    "condition_key", "evaluated_on", "status", "status_since", "failing_since", "data_through",
    "signal_from", "signal_to", "signal_dates", "horizon_sessions", "excess_pct", "t_nw", "placebo_p",
    "years_agree", "years_total", "reason", "evidence_json",
)


def ensure_tables(cursor) -> None:
    create_schema(cursor, statements=CONDITION_TABLE_STATEMENTS)


def _rows(cursor, where: str, params: tuple = ()) -> list[dict[str, Any]]:
    cursor.execute(f"SELECT {', '.join(_COLUMNS)} FROM validated_condition_evaluation {where}", params)
    return [dict(zip(_COLUMNS, row)) for row in cursor.fetchall()]


def load_latest(cursor) -> dict[str, dict[str, Any]]:
    """Newest stored evaluation per condition; empty before the first weekly run. Read-only."""

    try:
        rows = _rows(cursor, "ORDER BY evaluated_on")
    except Exception as exc:
        if exc.args and exc.args[0] == 1146:  # MySQL: table does not exist yet
            return {}
        raise
    return {row["condition_key"]: row for row in rows}


def _store(cursor, row: dict[str, Any]) -> None:
    updates = ", ".join(f"{column}=VALUES({column})" for column in (*_COLUMNS[2:], "updated_at"))
    cursor.execute(
        f"INSERT INTO validated_condition_evaluation ({', '.join(_COLUMNS)}, updated_at) "
        f"VALUES ({', '.join(['%s'] * (len(_COLUMNS) + 1))}) ON DUPLICATE KEY UPDATE {updates}",
        (*(row[column] for column in _COLUMNS), dt.datetime.now()),
    )


def evaluate(panels: dict[str, Any], history: list[dict[str, Any]], today: dt.date) -> list[dict[str, Any]]:
    """One row per condition. ``history`` holds the evaluations before ``today``, oldest first."""

    sessions = panels["sessions"]
    rows = []
    for condition in CONDITIONS:
        past = [row for row in history if row["condition_key"] == condition.key]
        evidence = measure(panels, condition)
        previous, new_sessions = None, 0
        if past:
            last = past[-1]
            if evidence["signal_dates"] < MIN_HISTORY_SHARE * last["signal_dates"]:
                raise ValueError(f"{condition.key}: {evidence['signal_dates']} signal dates, "
                                 f"{last['signal_dates']} last time; input data went missing")
            previous = State(last["status"], last["status_since"], last["failing_since"], last["reason"])
            first_failing = next((row for row in past if row["evaluated_on"] == last["failing_since"]), None)
            if first_failing:
                new_sessions = int(((sessions > pd.Timestamp(first_failing["signal_to"]))
                                    & (sessions <= pd.Timestamp(evidence["signal_to"]))).sum())
        state = decide(previous, evidence, today, new_sessions)
        rows.append({
            "condition_key": condition.key, "evaluated_on": today, "status": state.status,
            "status_since": state.status_since, "failing_since": state.failing_since,
            "data_through": sessions[-1].date(), "horizon_sessions": condition.horizon, "reason": state.reason,
            **{name: evidence[name] for name in (
                "signal_from", "signal_to", "signal_dates", "excess_pct", "t_nw", "placebo_p",
                "years_agree", "years_total")},
            "evidence_json": json.dumps(evidence, ensure_ascii=False, default=str),
        })
    return rows


def run_weekly_condition_revalidation(today: dt.date | None = None) -> dict[str, Any]:
    """Airflow entry point: refresh price actions, re-measure every condition, store one row each."""

    today = today or dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date()
    ledger = stock = None
    try:
        ledger = _open_connection()
        connection, cursor, _ = ledger
        ensure_tables(cursor)
        refresh_actions(connection, cursor, today)
        actions = load_actions(cursor)
        history = _rows(cursor, "WHERE evaluated_on < %s ORDER BY evaluated_on", (today,))
        connection.commit()
        stock = get_sql_from_config("stock")
        panels = build_panels(load_inputs(stock[1], today), actions)
        last_session = panels["sessions"][-1].date()
        if (today - last_session).days > STALE_PRICE_DAYS:
            raise ValueError(f"prices end on {last_session}; refusing to evaluate stale data")
        rows = evaluate(panels, history, today)
        for row in rows:
            _store(cursor, row)
        connection.commit()
        result = {row["condition_key"]: {k: row[k] for k in ("status", "excess_pct", "t_nw", "placebo_p", "reason")}
                  for row in rows}
        LOGGER.info("condition revalidation through %s: %s", last_session, result)
        return result
    finally:
        for opened in (stock, ledger):
            if opened:
                opened[0].close()
                opened[2].dispose()
