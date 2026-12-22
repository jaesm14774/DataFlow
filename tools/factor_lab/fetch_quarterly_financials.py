"""Fetch market-wide quarterly income statements and balance sheets from MOPS into one parquet.

``crawler.source_records`` only holds quarterly statements from 2026Q2 onward because the official
batch feeds publish the latest quarter only. MOPS serves every past quarter for a whole market in a
single response, which is enough to test year-over-year margin and quality factors.

Source (one POST per market x quarter x statement, unit: thousand TWD, year-to-date cumulative):
    https://mopsov.twse.com.tw/mops/web/ajax_t163sb04   income statement
    https://mopsov.twse.com.tw/mops/web/ajax_t163sb05   balance sheet

Two caveats that every consumer has to respect:
    - Income figures are cumulative from January. Use ``single_quarter`` before comparing quarters.
    - The page serves the latest restated figures and no filing date. Use the statutory deadline
      (``statutory_deadline``) as availability, never the period end.

Responses are cached as gzip so a rerun only asks MOPS for what is missing. Read-only: nothing here
touches the database. The production collectors use the same host, so requests stay sequential.

Usage:
    python tools/factor_lab/fetch_quarterly_financials.py --start 2014Q1 --end 2026Q3
    python tools/factor_lab/fetch_quarterly_financials.py --parse-only
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
from io import StringIO
from pathlib import Path
import re
import sys
import time

import pandas as pd
import requests

DATA_DIR = Path(__file__).resolve().parent / "data"
CACHE_DIR = DATA_DIR / "mops_quarterly_raw"
OUT_PATH = DATA_DIR / "fin_q.parquet"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
URL = "https://mopsov.twse.com.tw/mops/web/{endpoint}"
ENDPOINTS = {"income": "ajax_t163sb04", "balance": "ajax_t163sb05"}
MARKETS = ("sii", "otc")

# First matching column wins. General-industry (ci) names come first; the alternatives are the
# securities, insurance and mixed-industry layouts that report the same concept.
INCOME_FIELDS = {
    "revenue": ("營業收入",),
    "gross_profit": ("營業毛利（毛損）淨額", "營業毛利（毛損）"),
    "opex": ("營業費用",),
    "operating_income": ("營業利益（損失）",),
    "non_operating": ("營業外收入及支出",),
    "pretax": ("稅前淨利（淨損）",),
    "net_income": ("本期淨利（淨損）", "本期稅後淨利（淨損）"),
    "parent_net_income": ("淨利（淨損）歸屬於母公司業主", "淨利（損）歸屬於母公司業主"),
    "eps": ("基本每股盈餘（元）",),
}
BALANCE_FIELDS = {
    "current_assets": ("流動資產",),
    "total_assets": ("資產總計", "資產總額"),
    "current_liabilities": ("流動負債",),
    "total_liabilities": ("負債總計", "負債總額"),
    "total_equity": ("權益總計", "權益總額"),
    "parent_equity": ("歸屬於母公司業主之權益合計", "歸屬於母公司業主權益合計"),
    "book_value_per_share": ("每股參考淨值",),
}
FLOW_FIELDS = tuple(INCOME_FIELDS)


def parse_quarter(text: str) -> tuple[int, int]:
    match = re.fullmatch(r"(\d{4})Q([1-4])", text.strip().upper())
    if not match:
        raise ValueError(f"quarter must look like 2024Q3, got {text!r}")
    return int(match.group(1)), int(match.group(2))


def quarter_range(start: str, end: str) -> list[tuple[int, int]]:
    year, quarter = parse_quarter(start)
    last = parse_quarter(end)
    out = []
    while (year, quarter) <= last:
        out.append((year, quarter))
        year, quarter = (year, quarter + 1) if quarter < 4 else (year + 1, 1)
    return out


def statutory_deadline(year: int, quarter: int) -> dt.date:
    """Latest legal filing date for a general-industry company, used as the availability date."""
    return {
        1: dt.date(year, 5, 15),
        2: dt.date(year, 8, 14),
        3: dt.date(year, 11, 14),
        4: dt.date(year + 1, 3, 31),
    }[quarter]


def parse_statement_html(html: str, statement: str) -> pd.DataFrame:
    """Normalise every industry table on one MOPS page into one frame keyed by ``code``."""
    fields = INCOME_FIELDS if statement == "income" else BALANCE_FIELDS
    frames = []
    for table in pd.read_html(StringIO(html), flavor="lxml"):
        table.columns = [re.sub(r"\s+", "", str(c)) for c in table.columns]
        if "公司代號" not in table.columns:
            continue
        out = pd.DataFrame({"code": table["公司代號"].astype(str).str.strip()})
        for field, names in fields.items():
            source = next((name for name in names if name in table.columns), None)
            out[field] = (
                pd.to_numeric(table[source].astype(str).str.replace(",", ""), errors="coerce")
                if source else float("nan")
            )
        # Gross profit exists only in the general-industry layout; the balance sheet of that
        # layout splits current / non-current while also being shared with securities firms.
        out["general_industry"] = "營業毛利（毛損）" in table.columns
        frames.append(out[out["code"].str.fullmatch(r"\d{4,6}")])
    if not frames:
        raise ValueError(f"no {statement} table found; MOPS layout or response changed")
    merged = pd.concat(frames, ignore_index=True)
    return merged.drop_duplicates("code", keep="first")


def single_quarter(frame: pd.DataFrame) -> pd.DataFrame:
    """Turn year-to-date income fields into stand-alone quarters (``<field>_q``).

    A quarter whose preceding quarter is missing stays NaN: subtracting nothing would silently
    present a cumulative figure as a single quarter.
    """
    out = frame.sort_values(["code", "year", "quarter"]).copy()
    grouped = out.groupby(["code", "year"])
    consecutive = grouped["quarter"].shift(1) == out["quarter"] - 1
    for field in FLOW_FIELDS:
        previous = grouped[field].shift(1).where(consecutive)
        out[f"{field}_q"] = out[field].where(out["quarter"] == 1, out[field] - previous)
    return out


def _cache_path(market: str, year: int, quarter: int, statement: str) -> Path:
    return CACHE_DIR / f"{statement}_{market}_{year}Q{quarter}.html.gz"


def fetch_one(session: requests.Session, market: str, year: int, quarter: int, statement: str) -> str:
    response = session.post(
        URL.format(endpoint=ENDPOINTS[statement]),
        data={
            "encodeURIComponent": "1", "step": "1", "firstin": "1", "off": "1", "isQuery": "Y",
            "TYPEK": market, "year": str(year - 1911), "season": f"{quarter:02d}",
        },
        headers=HEADERS,
        timeout=60,
    )
    response.raise_for_status()
    response.encoding = "utf-8"
    parse_statement_html(response.text, statement)  # never cache a block page or an empty answer
    return response.text


def fetch_missing(quarters: list[tuple[int, int]], pause: float) -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    failures = 0
    for year, quarter in reversed(quarters):
        for market in MARKETS:
            for statement in ENDPOINTS:
                path = _cache_path(market, year, quarter, statement)
                if path.exists():
                    continue
                for attempt in range(1, 4):
                    try:
                        html = fetch_one(session, market, year, quarter, statement)
                        break
                    except (requests.RequestException, ValueError) as exc:
                        print(f"  retry {attempt} {path.name}: {exc!r}"[:200], flush=True)
                        time.sleep(20 * attempt)
                else:
                    failures += 1
                    if failures >= 3:
                        raise RuntimeError("MOPS keeps failing; stop instead of hammering the site")
                    continue
                path.write_bytes(gzip.compress(html.encode("utf-8")))
                time.sleep(pause)
        print(f"{year}Q{quarter} cached", flush=True)


def build_frame(quarters: list[tuple[int, int]]) -> pd.DataFrame:
    rows = []
    for year, quarter in quarters:
        for market in MARKETS:
            parts = {}
            for statement in ENDPOINTS:
                path = _cache_path(market, year, quarter, statement)
                if path.exists():
                    html = gzip.decompress(path.read_bytes()).decode("utf-8")
                    parts[statement] = parse_statement_html(html, statement)
            missing = [statement for statement in ENDPOINTS if statement not in parts]
            if missing:
                print(f"  not cached: {year}Q{quarter} {market} {', '.join(missing)}", flush=True)
            if "income" not in parts:
                continue
            frame = parts["income"]
            if "balance" in parts:
                frame = frame.merge(parts["balance"].drop(columns="general_industry"), on="code", how="left")
            frame.insert(0, "market", market)
            frame.insert(0, "quarter", quarter)
            frame.insert(0, "year", year)
            rows.append(frame)
    if not rows:
        raise RuntimeError("nothing cached yet")
    combined = pd.concat(rows, ignore_index=True)
    # A company that moved between markets can appear in both; keep the listed (sii) row.
    combined = combined.drop_duplicates(["code", "year", "quarter"], keep="first")
    combined["available_on"] = [
        pd.Timestamp(statutory_deadline(y, q)) for y, q in zip(combined["year"], combined["quarter"])
    ]
    return combined


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--start", default="2014Q1")
    parser.add_argument("--end", default="2026Q3")
    parser.add_argument("--pause", type=float, default=3.0, help="seconds between requests")
    parser.add_argument("--parse-only", action="store_true", help="rebuild the parquet from cache")
    args = parser.parse_args()
    quarters = quarter_range(args.start, args.end)
    if not args.parse_only:
        fetch_missing(quarters, args.pause)
    frame = build_frame(quarters)
    frame.to_parquet(OUT_PATH, index=False)
    print(f"{OUT_PATH.name}: {len(frame):,} rows, {frame['code'].nunique():,} companies, "
          f"{frame.groupby(['year', 'quarter']).ngroups} quarters")
    return 0


if __name__ == "__main__":
    sys.exit(main())
