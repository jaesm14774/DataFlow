"""Per-stock risk/avoid context for the daily validated digest, plus market-regime helpers
that the digest does not currently display.

All outputs here are strictly informational annotations (never modifying rule hit
definitions or selection criteria). Every database lookup is best-effort so a missing
or late auxiliary feed can never block or fail the daily digest.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import re
from typing import Any

import numpy as np
import pandas as pd

from source_extension import condition_revalidation

LOGGER = logging.getLogger(__name__)


def _safe_json(text: Any) -> dict[str, Any]:
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def build_market_regime(
    ledger_cursor,
    stock_cursor,
    as_of_date: dt.date,
    daily_run: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble a concise market-regime snapshot for the daily digest header.

    Combines:
      1. Index moves (TAIEX / TPEx) from ``daily_run`` or ``source_records``.
      2. TAIEX trend vs MA120 and 20-day annualized volatility (when index history exists).
      3. Official TWSE limit-up / limit-down counts (``twse_market_breadth_daily``).
      4. TAIFEX sentiment: foreign TX net OI, retail MTX long/short ratio, Put/Call OI ratio.
    """
    regime: dict[str, Any] = {}
    daily_run = daily_run or {}
    moves = daily_run.get("market_index_moves") or {}
    if moves:
        regime["index_moves"] = moves

    if ledger_cursor is None:
        return regime

    # 1. TAIEX trend (vs MA120) + 20d realized volatility from twse_market_index_daily
    try:
        ledger_cursor.execute(
            """
            SELECT effective_date, metric_value
            FROM source_records
            WHERE source_key = 'twse_market_index_daily'
              AND quality_status = 'ok'
              AND effective_date <= %s
              AND metric_value IS NOT NULL
            ORDER BY effective_date DESC
            LIMIT 130
            """,
            (as_of_date,),
        )
        idx_rows = list(reversed(ledger_cursor.fetchall()))
        if len(idx_rows) >= 21:
            closes = pd.Series([float(r[1]) for r in idx_rows], dtype=float)
            latest_close = float(closes.iloc[-1])
            rets = closes.pct_change().dropna()
            vol20_ann = float(rets.tail(20).std() * np.sqrt(252) * 100.0)
            regime["vol20_ann_pct"] = round(vol20_ann, 1)
            if len(closes) >= 60:
                ma_window = min(len(closes), 120)
                ma_val = float(closes.tail(ma_window).mean())
                regime["taiex_ma_window"] = ma_window
                regime["taiex_above_ma"] = latest_close >= ma_val
                regime["taiex_ma_gap_pct"] = round((latest_close / ma_val - 1.0) * 100.0, 1)
    except Exception:
        LOGGER.warning("market regime index history lookup failed", exc_info=True)

    # 2. TWSE official breadth (limit-up / limit-down)
    try:
        ledger_cursor.execute(
            """
            SELECT effective_date, value_text
            FROM source_records
            WHERE source_key = 'twse_market_breadth_daily'
              AND quality_status = 'ok'
              AND effective_date <= %s
            ORDER BY effective_date DESC
            LIMIT 1
            """,
            (as_of_date,),
        )
        row = ledger_cursor.fetchone()
        if row:
            bd = _safe_json(row[1])
            if bd.get("stock_limit_up") is not None or bd.get("stock_limit_down") is not None:
                regime["limit_up"] = bd.get("stock_limit_up")
                regime["limit_down"] = bd.get("stock_limit_down")
    except Exception:
        LOGGER.warning("market regime breadth lookup failed", exc_info=True)

    # 3. TAIFEX foreign TX net OI + retail MTX long/short ratio + Put/Call OI ratio
    try:
        ledger_cursor.execute(
            """
            SELECT entity_id, metric_value, effective_date
            FROM source_records
            WHERE source_key = 'taifex_index_futures_positions_daily'
              AND quality_status = 'ok'
              AND effective_date = (
                  SELECT MAX(effective_date) FROM source_records
                  WHERE source_key = 'taifex_index_futures_positions_daily'
                    AND quality_status = 'ok' AND effective_date <= %s
              )
            """,
            (as_of_date,),
        )
        fut_pos = ledger_cursor.fetchall()
        tx_foreign_oi = None
        mtx_inst_net_oi = 0.0
        mtx_found = False
        fut_date = None
        for entity_id, val, eff_dt in fut_pos:
            if val is None:
                continue
            eid = str(entity_id or "")
            fut_date = fut_date or eff_dt
            if ("臺股期貨" in eid or eid.startswith("TX::")) and "外資" in eid:
                tx_foreign_oi = float(val)
            if "小型臺指" in eid or eid.startswith("MTX::"):
                mtx_inst_net_oi += float(val)
                mtx_found = True
        if tx_foreign_oi is not None:
            regime["foreign_tx_net_oi"] = int(round(tx_foreign_oi))

        if mtx_found and fut_date is not None:
            ledger_cursor.execute(
                """
                SELECT SUM(metric_value)
                FROM source_records
                WHERE source_key = 'taifex_futures_daily'
                  AND quality_status = 'ok'
                  AND effective_date = %s
                  AND entity_id LIKE 'MTX::%%::一般'
                  AND metric_value IS NOT NULL
                """,
                (fut_date,),
            )
            tot_row = ledger_cursor.fetchone()
            total_mtx_oi = float(tot_row[0]) if tot_row and tot_row[0] else 0.0
            if total_mtx_oi > 0:
                # Retail MTX net OI = -(sum of 3 institutional groups' MTX net OI)
                retail_ratio_pct = (-mtx_inst_net_oi) / total_mtx_oi * 100.0
                regime["retail_mtx_ratio_pct"] = round(retail_ratio_pct, 1)
    except Exception:
        LOGGER.warning("market regime TAIFEX futures lookup failed", exc_info=True)

    try:
        ledger_cursor.execute(
            """
            SELECT metric_value
            FROM source_records
            WHERE source_key = 'taifex_put_call_ratio_daily'
              AND quality_status = 'ok'
              AND effective_date <= %s
              AND metric_value IS NOT NULL
            ORDER BY effective_date DESC
            LIMIT 1
            """,
            (as_of_date,),
        )
        pcr_row = ledger_cursor.fetchone()
        if pcr_row and pcr_row[0] is not None:
            regime["put_call_oi_ratio_pct"] = round(float(pcr_row[0]), 1)
    except Exception:
        LOGGER.warning("market regime PCR lookup failed", exc_info=True)

    return regime


def format_market_regime_lines(regime: dict[str, Any] | None) -> list[str]:
    """Format market-regime snapshot into 1-2 compact plain-language lines."""
    if not regime:
        return []
    lines: list[str] = []

    idx_parts: list[str] = []
    moves = regime.get("index_moves") or {}
    for market_key, label in (("上市", "加權"), ("上櫃", "櫃買")):
        info = moves.get(market_key)
        if isinstance(info, dict) and info.get("close") is not None:
            chg = info.get("change_pct")
            chg_txt = f" ({chg:+.2f}%)" if chg is not None else ""
            idx_parts.append(f"{label} {float(info['close']):,.0f}{chg_txt}")
    if regime.get("taiex_above_ma") is not None:
        win = regime.get("taiex_ma_window", 120)
        trend_lbl = f"多頭（高於 MA{win} {regime.get('taiex_ma_gap_pct', 0):+.1f}%）" if regime["taiex_above_ma"] else f"偏空（低於 MA{win} {regime.get('taiex_ma_gap_pct', 0):+.1f}%）"
        idx_parts.append(f"趨勢：{trend_lbl}")
    if regime.get("vol20_ann_pct") is not None:
        vol = float(regime["vol20_ann_pct"])
        vol_tag = "高波動" if vol >= 25.0 else ("低波動" if vol <= 14.0 else "常態波動")
        idx_parts.append(f"20日年化波動 {vol:.1f}%（{vol_tag}）")
    if idx_parts:
        lines.append("大盤狀態：" + "｜".join(idx_parts))

    sent_parts: list[str] = []
    if regime.get("limit_up") is not None and regime.get("limit_down") is not None:
        sent_parts.append(f"漲停 {regime['limit_up']}／跌停 {regime['limit_down']} 家")
    if regime.get("foreign_tx_net_oi") is not None:
        sent_parts.append(f"外資台指未平倉 {regime['foreign_tx_net_oi']:+,} 口")
    if regime.get("retail_mtx_ratio_pct") is not None:
        r = float(regime["retail_mtx_ratio_pct"])
        mood = "偏多（逆向警示）" if r >= 20.0 else ("偏空" if r <= -20.0 else "中性")
        sent_parts.append(f"散戶小台多空比 {r:+.1f}%（{mood}）")
    if regime.get("put_call_oi_ratio_pct") is not None:
        sent_parts.append(f"選擇權 P/C OI 比 {regime['put_call_oi_ratio_pct']:.1f}%")
    if sent_parts:
        lines.append("市場情緒：" + "｜".join(sent_parts))
    return lines


def _call_evidence_tag(ledger_cursor) -> str | None:
    """Tag for a recent earnings call with its latest weekly evidence, or None when it must not count.

    None means the condition is suspended or was never evaluated: without evidence there is nothing to
    warn about. The changing part stays inside "(" because the weekly review compares the text before it.
    Keep it short: it can repeat on every line, and a digest over its size budget drops other
    annotations or is split into more messages.
    """

    row = condition_revalidation.load_latest(ledger_cursor).get("after_earnings_call")
    if row is None or row["status"] != condition_revalidation.LISTED:
        return None
    excess, through = float(row["excess_pct"]), row["data_through"]
    return (f"近期法說會後(長期{row['horizon_sessions']}日{'落後' if excess < 0 else '領先'}{abs(excess):.1f}%，"
            f"至{through.month}/{through.day}{'，觀察中' if row['failing_since'] else ''})")


def build_stock_risk_context(
    ledger_cursor,
    stock_cursor,
    codes: list[str],
    as_of_date: dt.date,
    strict: bool = False,
) -> dict[str, list[str]]:
    """Collect hard risk red flags & empirically verified avoid clues per hit stock.

    Returns ``{code: [tag1, tag2, ...]}``; empty list entries are omitted.
    Never alters signal hits. A failed lookup is logged and skipped so it cannot block the daily
    digest; ``strict=True`` raises instead, for callers that report "no flag" as a finding.
    """
    unique_codes = sorted({str(c).strip() for c in codes if str(c).strip()})
    if not unique_codes:
        return {}
    tags: dict[str, list[str]] = {c: [] for c in unique_codes}
    placeholders = ", ".join(["%s"] * len(unique_codes))

    if ledger_cursor is not None:
        # 1. Regulatory & governance risk flags from source_records (last 10 calendar days)
        recent_start = as_of_date - dt.timedelta(days=10)
        try:
            ledger_cursor.execute(
                f"""
                SELECT entity_id, event_type, MAX(effective_date) AS max_dt
                FROM source_records
                WHERE quality_status = 'ok'
                  AND entity_type = 'stock'
                  AND entity_id IN ({placeholders})
                  AND event_type IN (
                      'trading_disposition',
                      'trading_pre_disposition',
                      'trading_attention_notice',
                      'trading_halt_notice',
                      'insider_transfer_planned'
                  )
                  AND effective_date BETWEEN %s AND %s
                GROUP BY entity_id, event_type
                """,
                tuple(unique_codes) + (recent_start, as_of_date),
            )
            flag_labels = {
                "trading_disposition": "處置股",
                "trading_pre_disposition": "準處置預警",
                "trading_attention_notice": "近期注意股",
                "trading_halt_notice": "近期暫停交易",
                "insider_transfer_planned": "近10日內部人申報轉讓",
            }
            for code, event_type, eff_dt in ledger_cursor.fetchall():
                c = str(code).strip()
                label = flag_labels.get(str(event_type))
                if c in tags and label and label not in tags[c]:
                    tags[c].append(label)
        except Exception:
            if strict:
                raise
            LOGGER.warning("risk_context source_records lookup failed", exc_info=True)

    if stock_cursor is not None:
        # 2. Recent earnings call, only while the weekly revalidation still lists it as an avoid clue
        try:
            call_tag = _call_evidence_tag(ledger_cursor) if ledger_cursor is not None else None
            if call_tag:
                call_start = as_of_date - dt.timedelta(days=28)
                stock_cursor.execute(
                    f"""
                    SELECT DISTINCT 證券代號
                    FROM 法說會
                    WHERE 證券代號 IN ({placeholders})
                      AND 資料日期 BETWEEN %s AND %s
                    """,
                    tuple(unique_codes) + (call_start, as_of_date),
                )
                for (code,) in stock_cursor.fetchall():
                    c = str(code).strip()
                    if c in tags:
                        tags[c].append(call_tag)
        except Exception:
            if strict:
                raise
            LOGGER.warning("risk_context earning_call lookup failed", exc_info=True)

        # 3. Empirically verified avoid clue: severe monthly revenue YoY deceleration
        #    (bottom 20% rev_yoy_acc: -3.3% 240d, t=-5.2)
        #    Financials are left out: their revenue includes gains and losses on financial assets.
        try:
            rev_start = as_of_date - dt.timedelta(days=180)
            stock_cursor.execute(
                f"""
                SELECT 證券代號, 資料日期, `去年同月增減(%%)`
                FROM 月營收資訊
                WHERE 證券代號 IN ({placeholders})
                  AND 資料日期 >= %s
                  AND 證券代號 NOT IN (
                      SELECT 證券代號 FROM 全證券代碼相關資料表 WHERE TRIM(產業別) = '金融保險業'
                  )
                ORDER BY 證券代號, 資料日期 DESC
                """,
                tuple(unique_codes) + (rev_start,),
            )
            by_code: dict[str, list[float]] = {}
            for code, _dt, yoy in stock_cursor.fetchall():
                if yoy is None:
                    continue
                c = str(code).strip()
                lst = by_code.setdefault(c, [])
                if len(lst) < 4:
                    lst.append(float(yoy))
            for c, vals in by_code.items():
                if len(vals) >= 4:
                    latest = vals[0]
                    prior3 = sum(vals[1:4]) / 3.0
                    decel = latest - prior3
                    if decel <= -25.0 and latest < 0:
                        tags[c].append(f"營收年增顯著減速({decel:+.0f}pp)")
        except Exception:
            if strict:
                raise
            LOGGER.warning("risk_context monthly_revenue lookup failed", exc_info=True)

    return {c: items for c, items in tags.items() if items}


def risk_note(tags: list[str] | None) -> str:
    """The flags of one stock in their shortest form, without the bracketed detail."""

    if not tags:
        return ""
    short = [re.split(r"[(（]", tag)[0].removeprefix("近10日") for tag in tags]
    # a halt in the last 10 days is not a halt today, so that one keeps its 近期
    short = [tag if tag == "近期暫停交易" else tag.removeprefix("近期") for tag in short]
    return "⚠️" + "、".join(short)
