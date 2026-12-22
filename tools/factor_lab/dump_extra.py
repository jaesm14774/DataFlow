"""Read-only export of active + delisted (delete_*) stock tables for survivorship-free research."""

from __future__ import annotations

import os
import sys
import time

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(ROOT_DIR))
DEFAULT_SQL_CONFIG = os.path.join(REPO_ROOT, "dags", "stock", "config", "sql_config.txt")
OUT_DIR = os.path.join(ROOT_DIR, "data")
os.makedirs(OUT_DIR, exist_ok=True)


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


QUERIES = {
    "px": (
        "SELECT 資料日期 d, 證券代號 code, 開盤 o, 最高 h, 最低 l, 收盤 c, 成交量 v "
        "FROM 個股成交資訊 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "val": (
        "SELECT 資料日期 d, 證券代號 code, `殖利率(%)` dy, 本益比 pe, 股價淨值比 pb "
        "FROM 個股基本指標 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "holder": (
        "SELECT 資料日期, 證券代號, 總股東人數, `平均張數/人`, `>400張大股東持有百分比`, `>1000張大股東持有百分比` "
        "FROM 大戶比例 WHERE 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "del_px": (
        "SELECT 資料日期 d, 證券代號 code, 開盤 o, 最高 h, 最低 l, 收盤 c, 成交量 v "
        "FROM delete_個股成交資訊 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "del_inst": (
        "SELECT 資料日期 d, 證券代號 code, 外資買進股數 fb, 外資賣出股數 fs, 外資買賣超股數 f, "
        "投信買進股數 tb, 投信賣出股數 ts, 投信買賣超股數 t, 自營商買賣超股數 s, 三大法人買賣超股數 total "
        "FROM delete_三大法人買賣 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "del_margin": (
        "SELECT 資料日期 d, 證券代號 code, 當日融資變化 mc, 當日融券變化 sc, 融資剩餘額 mb, "
        "融券剩餘額 sb, 券資比 sr, 融資使用率 mu "
        "FROM delete_融資融券 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "del_holder": (
        "SELECT 資料日期, 證券代號, 總股東人數, `平均張數/人`, `>400張大股東持有百分比`, `>1000張大股東持有百分比` "
        "FROM delete_大戶比例 WHERE 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "del_val": (
        "SELECT 資料日期 d, 證券代號 code, `殖利率(%)` dy, 本益比 pe, 股價淨值比 pb "
        "FROM delete_個股基本指標 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "del_revenue": (
        "SELECT 證券代號 code, 資料日期 d, 當月營收 rev, 上月營收 prev_rev, 去年當月營收 yoy_rev, "
        "`上月營收增減(%)` mom, `去年同月增減(%)` yoy, `前期比較增減(%)` cum_yoy "
        "FROM delete_月營收資訊 WHERE 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "del_daytrade": (
        "SELECT 資料日期 d, 證券代號 code, 當日沖銷交易成交股數 dt_shares "
        "FROM delete_當沖資訊 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "revenue": (
        "SELECT 證券代號 code, 資料日期 d, 當月營收 rev, 上月營收 prev_rev, 去年當月營收 yoy_rev, "
        "`上月營收增減(%)` mom, `去年同月增減(%)` yoy, `前期比較增減(%)` cum_yoy "
        "FROM 月營收資訊 WHERE 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "daytrade": (
        "SELECT 資料日期 d, 證券代號 code, 當日沖銷交易成交股數 dt_shares "
        "FROM 當沖資訊 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "margin_util": (
        "SELECT 資料日期 d, 證券代號 code, 融資使用率 mu "
        "FROM 融資融券 WHERE 資料日期 >= '2012-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "industry": (
        "SELECT TRIM(證券代號) code, TRIM(產業別) industry FROM 全證券代碼相關資料表 "
        "WHERE 證券代號 REGEXP '^[1-9][0-9]{3}$' UNION "
        "SELECT TRIM(證券代號), TRIM(產業別) FROM delete_全證券代碼相關資料表 "
        "WHERE 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
    "inst_gross": (
        "SELECT 資料日期 d, 證券代號 code, 外資買進股數 fb, 外資賣出股數 fs, "
        "投信買進股數 tb, 投信賣出股數 ts "
        "FROM 三大法人買賣 WHERE 資料日期 >= '2014-01-01' AND 證券代號 REGEXP '^[1-9][0-9]{3}$'"
    ),
}


def main() -> None:
    eng = make_engine("stock")
    targets = sys.argv[1:] or list(QUERIES.keys())
    for name in targets:
        sql = QUERIES[name]
        t0 = time.time()
        with eng.connect().execution_options(stream_results=True) as conn:
            chunks = list(pd.read_sql(text(sql), conn, chunksize=500_000))
        df = pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame()
        path = os.path.join(OUT_DIR, f"{name}.parquet")
        df.to_parquet(path, index=False)
        print(f"{name:14s} shape={str(df.shape):18s} {time.time() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
