"""Backfill missing OTC (上櫃) earnings calls in `stock.法說會` from MOPS t100sb02_1.

The weekly DAG only fetched listed companies (TYPEK=sii) until commit fec1b1a and looks back
three months, so OTC calls from 2023-01 on have to be filled in once.

Only `stock.法說會` is written (`法說會_diff` is the scratch table of replace_by_keys). Nothing is
sent to Discord and `法說會_歷史` is left alone: the weekly notification only considers the current
month and the two before it, so older rows can never be announced later.

    * A (證券代號, 資料日期) already in the table is kept, whatever its 市場別. The one exception is a
      上櫃 row without a file link, which is replaced once MOPS has the link. A rerun writes nothing.
    * MOPS lists companies under their current market. Companies that have since been delisted or moved
      to TWSE are therefore missing from the OTC answer, and this tool cannot recover their calls.
    * MOPS answers "no data" to a month that is not zero-padded, so an empty month is an error.

Usage (the dry run saves what it fetched; --apply writes exactly that file):
    python tools/backfill_earning_call_otc.py --snapshot otc_calls.csv
    python tools/backfill_earning_call_otc.py --snapshot otc_calls.csv --apply
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import os
import sys
import time

import pandas as pd

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO_ROOT, "dags"))
SQL_CONFIG = os.path.join(REPO_ROOT, "dags", "stock", "config", "sql_config.txt")

TABLE = "法說會"
DIFF_TABLE = "法說會_diff"
KEYS = ["證券代號", "資料日期"]
COLUMNS = ["資料日期", "證券代號", "證券名稱", "市場別", "file_url"]
MARKET = "上櫃"
MAX_LENGTHS = {"證券代號": 16, "證券名稱": 16, "file_url": 256}


def month_range(start: str, end: str) -> list[tuple[int, int]]:
    return [(p.year, p.month) for p in pd.period_range(start, end, freq="M")]


def make_collector():
    """The DAG's collector without its __init__, which opens the database and an execution log."""
    import boto3
    from stock import earning_call_notify
    from stock.config import config

    cls = earning_call_notify.StockEarningCallCollectProcess
    collector = cls.__new__(cls)
    collector.aws_client = boto3.client(
        "lambda", aws_access_key_id=config.aws_access_key_id,
        aws_secret_access_key=config.aws_secret_key, region_name="us-east-1",
    )
    return collector


def fetch_month(collector, year: int, month: int, attempts: int = 3, retry_sleep: float = 5.0) -> pd.DataFrame:
    label = f"{year:04d}-{month:02d}"
    for attempt in range(1, attempts + 1):
        try:
            frame = collector.get_earnings_call(str(year - 1911), f"{month:02d}", typeks=("otc",))
            if frame.empty:
                raise ValueError("MOPS returned no OTC calls")
            break
        except Exception as exc:
            if attempt == attempts:
                raise RuntimeError(f"{label}: {exc}") from exc
            time.sleep(attempt * retry_sleep)
    frame = frame.assign(市場別=MARKET).loc[:, COLUMNS]
    # Same text as MySQL's DATE, or a "2023-5-9" would not be recognised as an existing row.
    frame["資料日期"] = pd.to_datetime(frame["資料日期"], format="%Y-%m-%d").dt.strftime("%Y-%m-%d")
    odd = frame.loc[~frame["證券代號"].str.fullmatch(r"[0-9]{4}[0-9A-Z]{0,2}"), "證券代號"]
    if not odd.empty:
        raise ValueError(f"{label}: unexpected codes {odd.unique().tolist()}")
    for column, limit in MAX_LENGTHS.items():
        longest = frame[column].dropna().astype(str).str.len().max()
        if longest > limit:
            raise ValueError(f"{label}: {column} has {longest} characters, the column holds {limit}")
    return frame


def fetch_all(collector, months: list[tuple[int, int]], interval: float, workers: int = 4) -> pd.DataFrame:
    """One request starts every `interval` seconds; a slow answer does not hold up the next one."""
    with ThreadPoolExecutor(max_workers=workers) as pool:
        jobs = []
        for index, (year, month) in enumerate(months):
            if index:
                time.sleep(interval)
            jobs.append(pool.submit(fetch_month, collector, year, month))
        frames = [job.result() for job in jobs]
    return pd.concat(frames, ignore_index=True).drop_duplicates(KEYS).reset_index(drop=True)


def plan_rows(fetched: pd.DataFrame, existing: pd.DataFrame) -> pd.DataFrame:
    """Label each fetched row: new, relink (上櫃 row that gains its file), kept or other_market."""
    current = existing.loc[:, [*KEYS, "市場別", "file_url"]].copy()
    current["資料日期"] = pd.to_datetime(current["資料日期"]).dt.strftime("%Y-%m-%d")
    merged = fetched.merge(current, on=KEYS, how="left", suffixes=("", "_old"), indicator="found")
    exists = merged.pop("found") == "both"
    same_market = merged["市場別_old"] == MARKET
    merged["action"] = "new"
    merged.loc[exists, "action"] = "kept"
    merged.loc[exists & ~same_market, "action"] = "other_market"
    merged.loc[exists & same_market & merged["file_url_old"].isna() & merged["file_url"].notna(), "action"] = "relink"
    return merged


def monthly_report(plan: pd.DataFrame) -> pd.DataFrame:
    report = pd.crosstab(plan["資料日期"].str[:7], plan["action"])
    report = report.reindex(columns=["new", "relink", "kept", "other_market"], fill_value=0)
    report.insert(0, "fetched", report.sum(axis=1))
    report["no_file"] = plan["file_url"].isna().groupby(plan["資料日期"].str[:7]).sum()
    return report


def market_counts(engine) -> pd.Series:
    frame = pd.read_sql(
        f"SELECT YEAR(資料日期) AS y, COALESCE(市場別, '(NULL)') AS market, COUNT(*) AS n FROM {TABLE} GROUP BY 1, 2",
        engine,
    )
    return frame.set_index(["y", "market"])["n"]


def check_snapshot_range(fetched: pd.DataFrame, months: list[tuple[int, int]]) -> None:
    saved, asked = set(fetched["資料日期"].str[:7]), {f"{y:04d}-{m:02d}" for y, m in months}
    if saved != asked:
        raise ValueError(f"the snapshot does not match --start/--end; months that differ: {sorted(saved ^ asked)}")


def apply_plan(plan: pd.DataFrame, conn, cursor, engine) -> tuple[int, int]:
    from lib.db_upsert import replace_by_keys

    rows = plan.loc[plan["action"].isin(["new", "relink"]), COLUMNS]
    if rows.empty:
        return 0, 0
    return replace_by_keys(rows, TABLE, DIFF_TABLE, KEYS, conn, cursor, engine)


def check_counts(before: pd.Series, after: pd.Series, plan: pd.DataFrame, deleted: int) -> None:
    """Other markets keep their yearly counts, 上櫃 grows by the new rows, only relinked rows are replaced."""
    added, relinked = int((plan["action"] == "new").sum()), int((plan["action"] == "relink").sum())
    if deleted != relinked:
        raise RuntimeError(f"{deleted} existing rows were replaced, expected {relinked}")
    change = after.sub(before, fill_value=0)
    is_otc = change.index.get_level_values("market") == MARKET
    moved = change[~is_otc & (change != 0)]
    if not moved.empty:
        raise RuntimeError(f"rows of other markets changed:\n{moved}")
    if int(change[is_otc].sum()) != added:
        raise RuntimeError(f"上櫃 grew by {int(change[is_otc].sum())} rows, expected {added}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Backfill OTC earnings calls into stock.法說會.")
    parser.add_argument("--start", default="2023-01", help="First month, YYYY-MM")
    parser.add_argument("--end", default="2026-09", help="Last month, YYYY-MM (inclusive)")
    parser.add_argument("--snapshot", required=True, help="CSV of the fetched rows; reused when it exists")
    parser.add_argument("--interval", type=float, default=1.5, help="Seconds between request starts")
    parser.add_argument("--apply", action="store_true", help="Write to MySQL (default: dry run)")
    args = parser.parse_args(argv)

    months = month_range(args.start, args.end)
    if os.path.exists(args.snapshot):
        fetched = pd.read_csv(args.snapshot, dtype=str, encoding="utf-8-sig")
        check_snapshot_range(fetched, months)
        print(f"[法說會回補] 讀取快照 {args.snapshot}（{len(fetched)} 筆），不重新抓取")
    elif args.apply:
        parser.error("--apply needs the snapshot of a reviewed dry run")
    else:
        fetched = fetch_all(make_collector(), months, args.interval)
        fetched.to_csv(args.snapshot, index=False, encoding="utf-8-sig")

    from lib.get_sql import get_sql_from_config

    conn, cursor, engine = get_sql_from_config("stock", SQL_CONFIG)
    try:
        plan = plan_rows(fetched, pd.read_sql(f"SELECT 證券代號, 資料日期, 市場別, file_url FROM {TABLE}", engine))
        report = monthly_report(plan)
        print(report.to_string())
        print(report.groupby(report.index.str[:4]).sum().to_string())
        if not args.apply:
            print("[法說會回補] dry-run，未寫入資料庫")
            return
        before = market_counts(engine)
        deleted, inserted = apply_plan(plan, conn, cursor, engine)
        after = market_counts(engine)
        print(after[after.index.get_level_values("market") == MARKET].to_string())
        check_counts(before, after, plan, deleted)
        print(f"[法說會回補] 完成 | 寫入 {inserted} 筆（其中取代 {deleted} 筆）；其他市場別筆數不變；未發送通知")
    finally:
        conn.close()
        engine.dispose()


if __name__ == "__main__":
    main()
