"""Plain-language daily digest built from the rules that currently have long-term evidence.

Only rules whose status is ``active`` may push names to Discord. A rule's status is not
a one-off verdict: it comes from the weekly long-horizon revalidation
(``rule_revalidation`` / ``rule_lifecycle``), with ``validated_signals.json`` supplying
seed statuses and configuration. The wording therefore says "目前長期證據（截至 …）", never
"通過驗證", and short-term live results are labelled reference-only.

Rule definitions live in ``signal_rules`` and are shared with the research backtest and
the weekly revalidation, so a rule cannot mean one thing in testing and another here.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import pandas as pd

from . import digest_context
from . import flow_context as flow
from . import signal_rules
from .rule_lifecycle import ACTIVE, STATUS_LABELS

REGISTRY_PATH = Path(__file__).with_name("validated_signals.json")
# Discord rejects a request body above ~10,000 bytes (HTTP 413). The wire format escapes every
# CJK character (about 6 bytes), so the budget is measured the way the sender measures it.
DIGEST_BYTE_BUDGET = 9_000
EMBED_MAX_CHARS = 1_400  # one embed must always fit a request on its own; long ones are split


def load_registry(path: Path | str = REGISTRY_PATH) -> dict[str, Any]:
    with open(path, encoding="utf-8") as handle:
        registry = json.load(handle)
    if not isinstance(registry, dict) or not isinstance(registry.get("rules"), list):
        raise ValueError("validated_signals.json must contain a 'rules' list")
    return registry


def active_rules(states: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [rule for rule in states if rule.get("status") == ACTIVE]


def fetch_price_history(stock_cursor, as_of_date: dt.date, calendar_days: int = 130) -> pd.DataFrame:
    start = as_of_date - dt.timedelta(days=calendar_days)
    stock_cursor.execute(
        "SELECT 資料日期, 證券代號, 收盤, 成交量 FROM 個股成交資訊 "
        "WHERE 資料日期 BETWEEN %s AND %s",
        (start, as_of_date),
    )
    frame = pd.DataFrame(stock_cursor.fetchall(), columns=["date", "code", "close", "vol"])
    for column in ("close", "vol"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


def fetch_names(stock_cursor, as_of_date: dt.date) -> dict[str, str]:
    stock_cursor.execute(
        "SELECT 證券代號, 證券名稱 FROM 個股基本指標 WHERE 資料日期 = "
        "(SELECT MAX(資料日期) FROM 個股基本指標 WHERE 資料日期 <= %s)",
        (as_of_date,),
    )
    return {str(code): str(name or "").strip() for code, name in stock_cursor.fetchall()}


def _pct(value: float | None) -> str:
    return "—" if value is None else f"{value:+.1f}%"


def request_bytes(message: str, embeds: list[dict[str, Any]]) -> int:
    return len(json.dumps({"content": message, "embeds": embeds}).encode("utf-8"))


def split_long_embeds(embeds: list[dict[str, Any]], max_chars: int = EMBED_MAX_CHARS) -> list[dict[str, Any]]:
    """Split embeds whose description is long on line boundaries, so none can exceed a request alone."""

    out: list[dict[str, Any]] = []
    for embed in embeds:
        text = embed.get("description") or ""
        if len(text) <= max_chars:
            out.append(embed)
            continue
        # A stock row and its "└" annotation lines are one block: never split between them.
        blocks: list[list[str]] = []
        for line in text.split("\n"):
            if blocks and line.startswith(flow.SUBLINE_PREFIX):
                blocks[-1].append(line)
            else:
                blocks.append([line])
        units: list[str] = []
        for block in blocks:
            joined = "\n".join(block)
            if len(joined) <= max_chars:
                units.append(joined)
            else:  # an oversized block falls back to plain line splitting
                units.extend(block)
        chunks, current = [], ""
        for line in units:
            while len(line) > max_chars:  # a single pathological line
                if current:
                    chunks.append(current)
                    current = ""
                chunks.append(line[:max_chars])
                line = line[max_chars:]
            if current and len(current) + 1 + len(line) > max_chars:
                chunks.append(current)
                current = line
            else:
                current = f"{current}\n{line}" if current else line
        if current:
            chunks.append(current)
        for index, chunk in enumerate(chunks):
            title = embed["title"] if index == 0 else f"{embed['title']}（續 {index}）"
            out.append({**embed, "title": title, "description": chunk})
    return out


def _format_metric(rule: dict[str, Any], value: float | None) -> str:
    if value is None:
        return ""
    text = rule["metric_format"].format(value)
    return f"｜量 {text}" if text.endswith("倍") else f"｜{rule['metric_label']} {text}"


def long_term_summary(rule: dict[str, Any]) -> str:
    """One short line of a rule's long-horizon evidence, after trading cost."""

    evidence = rule.get("evidence") or {}
    if not evidence.get("oos_dates"):
        return "長期資料還在累積"
    definition = signal_rules.RULES_BY_ID.get(rule.get("id"))
    oos_from = definition.oos_from if definition is not None else None
    since = f"（只算 {oos_from} 之後）" if oos_from else ""
    return (
        f"抱 {evidence.get('horizon', rule['horizon_sessions'])} 個交易日，"
        f"比全市場 {evidence['mean_excess_after_cost_pct']:+.2f}%，"
        f"勝率 {evidence['win_rate_pct']:.0f}%（隨便選 {evidence['base_win_rate_pct']:.0f}%）{since}"
    )


def build_validated_digest(
    as_of_date: dt.date,
    registry: dict[str, Any],
    detection: dict[str, Any],
    states: list[dict[str, Any]],
    names: dict[str, str] | None = None,
    tracking_embeds: list[dict[str, Any]] | None = None,
    transitions: list[dict[str, Any]] | None = None,
    evidence_as_of: dt.date | str | None = None,
    flow_context: dict[str, Any] | None = None,
    risk_context: dict[str, list[str]] | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """After-close digest: market snapshot + hits of the rules that are currently active.

    ``flow_context`` (see ``flow_context.build_flow_context``) adds one institution line under
    each shown stock and ``risk_context`` adds short avoid flags. Both are annotation only and
    never alter rule hit definitions. The layout is fixed: say each thing once, and never add
    detail just because there is room for it.
    """

    names = names or {}
    flow_codes = (flow_context or {}).get("codes") or {}
    flow_error = (flow_context or {}).get("error")
    risk_codes = risk_context or {}
    label_of = {rule["id"]: rule["label"] for rule in states}
    active = active_rules(states)
    date_text = as_of_date.strftime("%Y/%m/%d")
    as_of_text = str(evidence_as_of or registry.get("validated_on") or "")[:10]
    status = detection.get("status")
    rule_results = detection.get("rules") or {}

    hit_rules = [r for r in active if rule_results.get(r["id"], {}).get("hits")]
    total_hits = len({row["code"] for r in hit_rules for row in rule_results[r["id"]]["hits"]})
    if status != "ok":
        message = f"📊 台股收盤摘要｜{date_text}｜價格資料未到齊"
    else:
        message = f"📊 台股收盤摘要｜{date_text}｜選出 {total_hits} 檔"
    embeds: list[dict[str, Any]] = []
    annotated: set[str] = set()
    unit_noted = False
    breadth = detection.get("breadth") or {}
    if status == "ok" and breadth.get("stocks"):
        embeds.append({
            "title": "今天市場",
            "description": (
                f"成交夠熱絡的 {breadth['stocks']} 檔：漲 {breadth['up']}、跌 {breadth['down']}，"
                f"中位數 {_pct(breadth.get('median_return_pct'))}"
            ),
            "color": 0x34495E,
        })
    if status != "ok":
        embeds.append({
            "title": "價格資料尚未更新",
            "description": "今天先不判斷訊號，**這不代表沒有訊號**。",
            "color": 0xE67E22,
        })
    elif not active:
        embeds.append({
            "title": "目前沒有推播中的規則",
            "description": "沒有規則的長期成績達標，今天只有市場概況。",
            "color": 0x7F8C8D,
        })
    else:
        waiting = [r for r in active if rule_results.get(r["id"], {}).get("status") == "data_not_ready"]
        for rule in hit_rules:
            hits = rule_results[rule["id"]]["hits"]
            limit = int(rule["params"]["max_names_shown"])
            lines = []
            for row in hits[:limit]:
                code = row["code"]
                sub_lines = flow.context_lines(flow_codes.get(code), "brief")
                # an institution rule's ranking number repeats what the line under the stock shows
                metric = "" if sub_lines and "inst" in rule["sources"] else _format_metric(rule, row["metric"])
                risk = digest_context.risk_note(risk_codes.get(code))
                lines.append(
                    f"**{code} {names.get(code, '')}**　{row['close']:g}（{_pct(row['day_return_pct'])}）"
                    f"{metric}{'　' + risk if risk else ''}"
                )
                if sub_lines and code in annotated:
                    sub_lines = [flow.SAME_AS_ABOVE]  # the same stock under another rule: say it once
                elif sub_lines:
                    annotated.add(code)
                lines.extend(sub_lines)
            if annotated and not unit_noted:
                lines.insert(0, flow.UNIT_NOTE)
                unit_noted = True
            if len(hits) > limit:
                lines.append(f"另有 {len(hits) - limit} 檔未列出")
            embeds.append({"title": rule["label"], "description": "\n".join(lines), "color": 0x27AE60})
        if not hit_rules and not waiting:
            embeds.append({
                "title": "今天沒有股票符合條件",
                "description": "、".join(r["label"] for r in active),
                "color": 0x7F8C8D,
            })
        if waiting:
            embeds.append({
                "title": "部分資料尚未更新",
                "description": (
                    "以下規則今天先不判斷，**不代表沒有訊號**：\n"
                    + "\n".join(f"・{r['label']}" for r in waiting)
                ),
                "color": 0xE67E22,
            })
        if hit_rules:
            parts = [f"・{rule['label']}：{long_term_summary(rule)}" for rule in hit_rules]
            parts.append("勝率＝扣交易成本後贏過全市場平均的比例")
            embeds.append({
                "title": f"歷史成績（已扣成本，截至 {as_of_text}）",
                "description": "\n".join(parts),
                "color": 0x2980B9,
            })
    if flow_error:
        embeds.append({
            "title": "籌碼補充資料暫時無法取得",
            "description": "法人數字這次抓不到，股票名單不受影響。",
            "color": 0xE67E22,
        })
    if any(rule.get("status_source") == "fallback_error" for rule in states):
        embeds.append({
            "title": "規則狀態讀取失敗",
            "description": "今天暫用預設狀態，已暫停的規則可能仍被列出。",
            "color": 0xE67E22,
        })
    recent = [t for t in transitions or [] if t["to"] != t["from"]]
    if recent:
        embeds.append({
            "title": "規則狀態變更",
            "description": "\n".join(
                f"・{label_of.get(t['rule_id'], t['rule_id'])}：{STATUS_LABELS.get(t['from'], t['from'])}"
                f" → {STATUS_LABELS.get(t['to'], t['to'])}（{t['reason']}）"
                for t in recent
            ),
            "color": 0x8E44AD,
        })
    embeds.extend(tracking_embeds or [])
    return message, split_long_embeds(embeds)
