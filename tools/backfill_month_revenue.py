"""Backfill historical monthly revenue from official MOPS static summary HTML.

Source (official TWSE/TPEx MOPS static monthly aggregates, unit: thousand TWD):
    https://mopsov.twse.com.tw/nas/t21/{sii|otc}/t21sc03_{roc_year}_{month}_{0|1}.html
    - sii: listed (TWSE); otc: OTC (TPEx)
    - 0: domestic companies; 1: foreign primary-listed (KY) companies

Routing honors DataFlow's active / delisted table separation:
    - Codes currently in `全證券代碼相關資料表` -> INSERT IGNORE into `stock.月營收資訊`
    - Delisted / historical codes not in `全證券代碼相關資料表` (4-digit equity or in
      `delete_全證券代碼相關資料表`) -> INSERT IGNORE into `stock.delete_月營收資訊`

Usage:
    python tools/backfill_month_revenue.py --start 2025-02 --end 2026-09 --dry-run
    python tools/backfill_month_revenue.py --start 2025-02 --end 2026-09 --apply --verify
"""

from __future__ import annotations

import argparse
import datetime as dt
from io import StringIO
import math
import os
import re
import sys
import time
from typing import Any

import pandas as pd
import requests
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_SQL_CONFIG = os.path.join(REPO_ROOT, "dags", "stock", "config", "sql_config.txt")


def make_engine(database: str = "stock", config_path: str = DEFAULT_SQL_CONFIG):
    cfg = pd.read_csv(config_path, encoding="utf_8_sig", index_col="name")["value"]
    url = URL.create(
        "mysql+pymysql",
        username=cfg["user"],
        password=cfg["password"],
        host=cfg["host"],
        port=int(cfg["port"]),
        database=database,
        query={"charset": "utf8mb4"},
    )
    return create_engine(url)

MOPS_STATIC_URL = "https://mopsov.twse.com.tw/nas/t21/{market}/t21sc03_{roc_year}_{month}_{ky}.html"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

DB_COLUMNS = [
    "證券代號",
    "資料日期",
    "當月營收",
    "上月營收",
    "去年當月營收",
    "上月營收增減(%)",
    "去年同月增減(%)",
    "當月累計營收",
    "去年累計營收",
    "前期比較增減(%)",
]

INT_COLUMNS = ("當月營收", "上月營收", "去年當月營收", "當月累計營收", "去年累計營收")
FLOAT_COLUMNS = ("上月營收增減(%)", "去年同月增減(%)", "前期比較增減(%)")


def month_range(start_ym: str, end_ym: str) -> list[tuple[int, int]]:
    sy, sm = map(int, start_ym.split("-"))
    ey, em = map(int, end_ym.split("-"))
    out: list[tuple[int, int]] = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        out.append((y, m))
        m += 1
        if m > 12:
            m = 1
            y += 1
    return out


def _clean_number(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        if math.isnan(value) or math.isinf(value):
            return None
        return float(value)
    text_val = str(value).strip().replace(",", "").replace("%", "")
    if not text_val or text_val in {"-", "--", "---", "不適用", "N/A", "nan", "None"}:
        return None
    try:
        parsed = float(text_val)
    except ValueError:
        return None
    if math.isnan(parsed) or math.isinf(parsed):
        return None
    return parsed


def parse_mops_t21_html(html: str, year: int, month: int) -> pd.DataFrame:
    """Parse one MOPS static t21sc03 HTML page into `stock.月營收資訊` schema."""
    if not html or ("公司" not in html and "營業收入" not in html):
        return pd.DataFrame(columns=DB_COLUMNS)

    try:
        tables = pd.read_html(StringIO(html), flavor="lxml")
    except ValueError:
        return pd.DataFrame(columns=DB_COLUMNS)

    report_date = f"{year:04d}-{month:02d}-01"
    frames: list[pd.DataFrame] = []
    for table in tables:
        if table.shape[1] not in (10, 11) or table.empty:
            continue
        cols = [
            re.sub(r"\s+", "", str(c[-1] if isinstance(c, tuple) else c))
            for c in table.columns
        ]
        if "公司代號" not in cols or "當月營收" not in cols:
            continue
        sub = table.iloc[:, :10].copy()
        sub.columns = cols[:10]
        frames.append(sub)

    if not frames:
        return pd.DataFrame(columns=DB_COLUMNS)

    raw = pd.concat(frames, ignore_index=True)
    raw["公司代號"] = raw["公司代號"].astype(str).str.strip()
    raw = raw[raw["公司代號"].str.fullmatch(r"[0-9A-Za-z]{4,6}") & (raw["公司代號"] != "合計")].copy()
    if raw.empty:
        return pd.DataFrame(columns=DB_COLUMNS)

    col_map = {
        "公司代號": "證券代號",
        "當月營收": "當月營收",
        "上月營收": "上月營收",
        "去年當月營收": "去年當月營收",
        "上月比較增減(%)": "上月營收增減(%)",
        "去年同月增減(%)": "去年同月增減(%)",
        "當月累計營收": "當月累計營收",
        "去年累計營收": "去年累計營收",
        "前期比較增減(%)": "前期比較增減(%)",
    }
    missing = [k for k in col_map if k not in raw.columns]
    if missing:
        raise ValueError(f"MOPS t21sc03 missing expected columns {missing}; got {list(raw.columns)}")

    out = pd.DataFrame()
    out["證券代號"] = raw["公司代號"].astype(str).str.strip()
    out["資料日期"] = report_date
    for src, dst in col_map.items():
        if src == "公司代號":
            continue
        nums = raw[src].map(_clean_number)
        if dst in INT_COLUMNS:
            out[dst] = nums.map(lambda v: int(round(v)) if v is not None else None)
        else:
            out[dst] = nums.map(lambda v: round(float(v), 4) if v is not None else None)

    out = out[out["當月營收"].notna()].drop_duplicates(subset=["證券代號", "資料日期"], keep="first")
    return out.loc[:, DB_COLUMNS].reset_index(drop=True)


def fetch_mops_month(
    year: int, month: int, *, session: requests.Session | None = None, sleep_sec: float = 0.4,
) -> pd.DataFrame:
    """Fetch all 4 official MOPS static files (sii/otc x domestic/KY) for one month."""
    roc_year = year - 1911
    http = session or requests.Session()
    parts: list[pd.DataFrame] = []
    for market in ("sii", "otc"):
        for ky in (0, 1):
            url = MOPS_STATIC_URL.format(market=market, roc_year=roc_year, month=month, ky=ky)
            last_err: Exception | None = None
            for attempt in range(1, 4):
                try:
                    resp = http.get(url, headers=HEADERS, timeout=25)
                    if resp.status_code == 404:
                        resp = None
                        break
                    resp.raise_for_status()
                    # MOPS static t21 HTML is encoded in cp950/big5
                    resp.encoding = "cp950"
                    parsed = parse_mops_t21_html(resp.text, year, month)
                    if not parsed.empty:
                        parts.append(parsed)
                    last_err = None
                    break
                except Exception as exc:
                    last_err = exc
                    time.sleep(attempt * 2.0)
            if last_err is not None:
                raise RuntimeError(f"Failed fetching {url}: {last_err}") from last_err
            if sleep_sec > 0:
                time.sleep(sleep_sec)
    if not parts:
        raise RuntimeError(f"No MOPS monthly revenue rows found for {year:04d}-{month:02d}")
    combined = pd.concat(parts, ignore_index=True)
    # Keep first occurrence (sii before otc in market-transfer months)
    return combined.drop_duplicates(subset=["證券代號", "資料日期"], keep="first").reset_index(drop=True)


def split_active_and_delisted(
    frame: pd.DataFrame,
    active_codes: set[str],
    delisted_dates: dict[str, dt.date],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split parsed monthly revenue rows into active (`月營收資訊`) and delisted (`delete_月營收資訊`)."""
    codes = frame["證券代號"].astype(str).str.strip()
    is_active = codes.isin(active_codes)
    active_df = frame[is_active].reset_index(drop=True)

    # Non-active rows: keep 4-digit common stocks or any code recorded in delete_全證券代碼相關資料表
    non_active = frame[~is_active].copy()
    non_active_codes = non_active["證券代號"].astype(str).str.strip()
    keep_delisted = non_active_codes.isin(delisted_dates) | non_active_codes.str.fullmatch(r"[1-9]\d{3}")
    delisted_df = non_active[keep_delisted].reset_index(drop=True)
    return active_df, delisted_df


def _to_sql_value(val: Any, col_name: str = "") -> Any:
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except TypeError:
        pass
    if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
        return None
    if col_name in INT_COLUMNS:
        return int(round(float(val)))
    if col_name in FLOAT_COLUMNS:
        fval = float(val)
        return None if (math.isnan(fval) or math.isinf(fval)) else fval
    return str(val).strip() if col_name in ("證券代號", "資料日期") else val


def insert_ignore_rows(
    conn, table_name: str, frame: pd.DataFrame, *, delisted_dates: dict[str, dt.date] | None = None,
) -> int:
    """Idempotent INSERT IGNORE into `月營收資訊` or `delete_月營收資訊`."""
    if frame.empty:
        return 0
    is_delisted = table_name == "delete_月營收資訊"
    cols = DB_COLUMNS + (["delete_time"] if is_delisted else [])
    col_sql = ", ".join(f"`{c}`" for c in cols)
    param_sql = ", ".join(f":p{i}" for i in range(len(cols)))
    stmt = text(f"INSERT IGNORE INTO `{table_name}` ({col_sql}) VALUES ({param_sql})")

    today = dt.date.today()
    rows_params: list[dict[str, Any]] = []
    for row in frame.loc[:, DB_COLUMNS].itertuples(index=False, name=None):
        vals = [_to_sql_value(row[i], DB_COLUMNS[i]) for i in range(len(DB_COLUMNS))]
        if is_delisted:
            code = str(vals[0]).strip()
            vals.append((delisted_dates or {}).get(code, today))
        rows_params.append({f"p{i}": v for i, v in enumerate(vals)})

    result = conn.execute(stmt, rows_params)
    return int(result.rowcount or 0)


def verify_backfill(eng_stock, eng_crawler, start_ym: str, end_ym: str) -> dict[str, Any]:
    """Audit monthly row counts, NULLs, and cross-check 2026-06..2026-09 vs crawler.source_records."""
    start_dt = f"{start_ym}-01"
    end_dt = f"{end_ym}-01"
    counts_active = pd.read_sql(
        text(
            "SELECT 資料日期, COUNT(*) AS active_rows, "
            "SUM(當月營收 IS NULL) AS null_rev "
            "FROM 月營收資訊 WHERE 資料日期 BETWEEN :s AND :e "
            "GROUP BY 資料日期 ORDER BY 資料日期"
        ),
        eng_stock,
        params={"s": start_dt, "e": end_dt},
    )
    counts_del = pd.read_sql(
        text(
            "SELECT 資料日期, COUNT(*) AS delisted_rows "
            "FROM delete_月營收資訊 WHERE 資料日期 BETWEEN :s AND :e "
            "GROUP BY 資料日期 ORDER BY 資料日期"
        ),
        eng_stock,
        params={"s": start_dt, "e": end_dt},
    )
    merged = pd.merge(counts_active, counts_del, on="資料日期", how="outer").fillna(0)
    merged["active_rows"] = merged["active_rows"].astype(int)
    merged["delisted_rows"] = merged["delisted_rows"].astype(int)
    merged["null_rev"] = merged["null_rev"].astype(int)

    # Cross-check against crawler.source_records (twse/tpex_monthly_revenue, effective_date 2026-06..2026-09)
    sr = pd.read_sql(
        text(
            "SELECT effective_date AS 資料日期, entity_id AS 證券代號, "
            "CAST(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.\"營業收入-當月營收\"')), '') AS SIGNED) AS sr_rev "
            "FROM source_records "
            "WHERE source_key IN ('twse_monthly_revenue', 'tpex_monthly_revenue') "
            "  AND quality_status = 'ok' "
            "  AND effective_date BETWEEN :s AND :e"
        ),
        eng_crawler,
        params={"s": start_dt, "e": end_dt},
    )
    db_sub = pd.read_sql(
        text(
            "SELECT 資料日期, 證券代號, 當月營收 FROM 月營收資訊 WHERE 資料日期 BETWEEN :s AND :e "
            "UNION ALL "
            "SELECT 資料日期, 證券代號, 當月營收 FROM delete_月營收資訊 WHERE 資料日期 BETWEEN :s AND :e"
        ),
        eng_stock,
        params={"s": start_dt, "e": end_dt},
    )
    cross_summary: dict[str, Any] = {"sr_rows": len(sr)}
    if not sr.empty and not db_sub.empty:
        sr["資料日期"] = pd.to_datetime(sr["資料日期"]).dt.date
        db_sub["資料日期"] = pd.to_datetime(db_sub["資料日期"]).dt.date
        sr["證券代號"] = sr["證券代號"].astype(str).str.strip()
        db_sub["證券代號"] = db_sub["證券代號"].astype(str).str.strip()
        sr = sr.dropna(subset=["sr_rev"]).drop_duplicates(["資料日期", "證券代號"])
        chk = pd.merge(sr, db_sub, on=["資料日期", "證券代號"], how="inner")
        exact = int((chk["sr_rev"].astype("int64") == chk["當月營收"].astype("int64")).sum())
        diff = chk[chk["sr_rev"].astype("int64") != chk["當月營收"].astype("int64")]
        cross_summary.update({
            "matched_pairs": len(chk),
            "exact_revenue_matches": exact,
            "exact_match_pct": round(exact / len(chk) * 100.0, 2) if len(chk) else 0.0,
            "diff_count": len(diff),
            "diff_samples": diff.head(5).to_dict("records"),
        })
    return {"monthly_counts": merged, "cross_check": cross_summary}


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill stock.月營收資訊 from MOPS static t21sc03 HTML.")
    parser.add_argument("--start", default="2025-02", help="Start YYYY-MM (inclusive)")
    parser.add_argument("--end", default="2026-09", help="End YYYY-MM (inclusive)")
    parser.add_argument("--apply", action="store_true", help="Write missing rows into MySQL (default: dry-run)")
    parser.add_argument("--verify", action="store_true", help="Run post-backfill audit & source_records cross-check")
    parser.add_argument("--sleep", type=float, default=0.35, help="Pause between HTTP requests (seconds)")
    args = parser.parse_args()

    eng_s = make_engine("stock")
    eng_c = make_engine("crawler")

    active_df = pd.read_sql(text("SELECT 證券代號 FROM 全證券代碼相關資料表"), eng_s)
    active_codes = set(active_df["證券代號"].dropna().astype(str).str.strip())
    del_df = pd.read_sql(text("SELECT 證券代號, MAX(delete_time) AS dt FROM delete_全證券代碼相關資料表 GROUP BY 證券代號"), eng_s)
    delisted_dates = {
        str(r["證券代號"]).strip(): (r["dt"].date() if isinstance(r["dt"], dt.datetime) else r["dt"])
        for _, r in del_df.iterrows()
        if pd.notna(r["證券代號"]) and pd.notna(r["dt"])
    }
    print(f"[backfill] active_codes={len(active_codes)} delisted_master={len(delisted_dates)} mode={'APPLY' if args.apply else 'DRY-RUN'}", flush=True)

    months = month_range(args.start, args.end)
    session = requests.Session()
    tot_active_ins = 0
    tot_del_ins = 0

    for year, month in months:
        t0 = time.time()
        df = fetch_mops_month(year, month, session=session, sleep_sec=args.sleep)
        act_part, del_part = split_active_and_delisted(df, active_codes, delisted_dates)
        if args.apply:
            with eng_s.begin() as conn:
                ins_a = insert_ignore_rows(conn, "月營收資訊", act_part)
                ins_d = insert_ignore_rows(conn, "delete_月營收資訊", del_part, delisted_dates=delisted_dates)
            tot_active_ins += ins_a
            tot_del_ins += ins_d
            print(
                f"  {year:04d}-{month:02d} | fetched={len(df):4d} | active={len(act_part):4d} (+{ins_a:4d}) "
                f"| delisted={len(del_part):3d} (+{ins_d:3d}) | {time.time()-t0:.1f}s",
                flush=True,
            )
        else:
            print(
                f"  {year:04d}-{month:02d} | fetched={len(df):4d} | active={len(act_part):4d} "
                f"| delisted={len(del_part):3d} | {time.time()-t0:.1f}s (dry-run)",
                flush=True,
            )

    if args.apply:
        print(f"[backfill] DONE | inserted active={tot_active_ins:,} | inserted delisted={tot_del_ins:,}", flush=True)

    if args.verify:
        print("\n=== Post-Backfill Audit ===", flush=True)
        audit = verify_backfill(eng_s, eng_c, args.start, args.end)
        print(audit["monthly_counts"].to_string(index=False))
        print("\n=== Cross-check vs crawler.source_records (2026-06..2026-09) ===")
        print(audit["cross_check"])


if __name__ == "__main__":
    main()
