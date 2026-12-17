"""Read-only export of tables to parquet under ./data. `python dump.py px inst` dumps the named ones."""
import sys, time, os, pandas as pd, db
from sqlalchemy import text
S = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'data'); os.makedirs(S, exist_ok=True)
e = db.eng()
Q = {
 'px': "select 資料日期 d,證券代號 code,開盤 o,最高 h,最低 l,收盤 c,成交量 v from 個股成交資訊 where 資料日期>='2012-01-01' and 證券代號 regexp '^[1-9][0-9]{3}$'",
 'inst': "select 資料日期 d,證券代號 code,外資買賣超股數 f,投信買賣超股數 t,自營商買賣超股數 s,三大法人買賣超股數 total from 三大法人買賣 where 證券代號 regexp '^[1-9][0-9]{3}$'",
 'margin': "select 資料日期 d,證券代號 code,當日融資變化 mc,當日融券變化 sc,融資剩餘額 mb,融券剩餘額 sb,券資比 sr from 融資融券 where 證券代號 regexp '^[1-9][0-9]{3}$'",
 'holder': "select * from 大戶比例",
 'val': "select 資料日期 d,證券代號 code,`殖利率(%)` dy,本益比 pe,股價淨值比 pb from 個股基本指標 where 證券代號 regexp '^[1-9][0-9]{3}$'",
 'revenue': "select * from 月營收資訊 where 證券代號 regexp '^[1-9][0-9]{3}$'",
 'main': "select 資料日期 d,證券代號 code,主力買賣超 m from 主力買賣超",
 'daytrade': "select * from 當沖資訊 where 證券代號 regexp '^[1-9][0-9]{3}$'",
 'buyback': "select * from 庫藏股_歷史",
 'call_hist': "select 資料日期 d,證券代號 code,create_time from 法說會_歷史",
 'call': "select 資料日期 d,證券代號 code,市場別 mkt,create_time from 法說會",
 'buyback_notified': "select 證券代號 code,預定買回期間起 start,create_time from 庫藏股通知",
 'meta': "select 證券代號 code,證券名稱 name,市場別 mkt,產業別 ind,上市日 listed from 全證券代碼相關資料表",
}
for name, sql in Q.items():
    if sys.argv[1:] and name not in sys.argv[1:]: continue
    t = time.time()
    chunks = list(pd.read_sql(text(sql), e.connect().execution_options(stream_results=True), chunksize=500000))
    d = pd.concat(chunks, ignore_index=True)
    d.to_parquet(f'{S}/{name}.parquet'); print(name, d.shape, f'{time.time()-t:.0f}s', flush=True)
