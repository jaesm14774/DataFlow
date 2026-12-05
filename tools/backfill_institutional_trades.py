"""回補 stock.三大法人買賣 缺漏的交易日（上市 T86 + 上櫃 dailyTrade 官方歷史端點）。

需在 Airflow worker 內執行（生產環境的相依套件、pandas 版本與 DB 設定）：

    docker cp tools/backfill_institutional_trades.py dataflow-airflow-worker-1:/tmp/
    docker exec -e PYTHONDONTWRITEBYTECODE=1 dataflow-airflow-worker-1 python /tmp/backfill_institutional_trades.py

預設是 dry-run：只抓取、解析並列出每天預計筆數，不寫資料庫。
--apply        寫入；只寫目前仍是 0 筆的日期，每天一個 transaction，並使用 dry-run 快取的原始回應。
--verify D...  用同一流程處理「庫內已有」的日期並逐欄比對（已有快取就不重抓）。
--dates D...   只處理指定日期（預設為 個股成交資訊 有、三大法人買賣 沒有的所有日期）。

以下兩個模式處理「當天有資料列、但值錯或不全」的日期；不加 --apply 只列出差異。
--apply 沿用 dry-run 快取的官方回應，寫入的就是確認過的那份：
--replace D...         整日換成官方資料：先把原列匯出備份，再於同一 transaction 內 delete + insert。
                       庫內有、官方沒有的代號要加 --drop-stored-only 才會刪。
                       --stored-codes-only 只改庫內已有代號的值，不新增代號。
                       --skip-archived 不加回已移到 delete_* 的下市代號（--insert-missing 也適用）。
--delete-phantom D...  刪掉非交易日的假資料（官方兩市場都回「沒有資料」且庫內無股價才刪，先備份）。
--insert-missing D...  只插入庫內缺的代號；庫內已有的列與官方不同（已知的上櫃自營翻倍除外）就拒絕。
"""

import argparse
import csv
import datetime as dt
import json
import os
import sys
import time

sys.path.insert(0, '/opt/airflow/dags')

import pandas as pd
from sqlalchemy import text

from lib.log_process_execution import BaseLogRecord
from stock import institutional
from stock.collect_logic import MySQLConnection, StockThreeMainInvestorCollectProcess
from stock.parsing import clean_comma

OUTPUT_DIR = '/opt/airflow/logs/backfill_institutional'
CACHE_DIR = f'{OUTPUT_DIR}/raw'
BACKUP_DIR = f'{OUTPUT_DIR}/backup'
DIFF_DIR = f'{OUTPUT_DIR}/replace_diff'
REQUEST_INTERVAL = 4.0          # 秒；證交所對連續請求很敏感，被擋會連帶影響每日收集
MAX_CONSECUTIVE_FAILURES = 3    # 連續失敗代表來源在擋或壞掉，停手
SINCE = '2015-01-01'
# 當日有股價的證券中，法人資料至少要涵蓋的比例；低於此值代表來源回應被截斷。
# 下限取自庫內最冷清的補班週六（上市約 0.42、上櫃約 0.18），正常交易日遠高於此。
MIN_PRICE_COVERAGE = {'twse': 0.35, 'tpex': 0.15}
TABLE = '三大法人買賣'
NUMERIC_COLUMNS = [
    '外資買進股數', '外資賣出股數', '外資買賣超股數', '投信買進股數', '投信賣出股數', '投信買賣超股數',
    '自營商買進股數', '自營商賣出股數', '自營商買賣超股數', '三大法人買賣超股數',
]

# 完整回應和庫內相比，差異列數在這個範圍內視為來源事後修訂
REVISION_ROWS = 20
# 正式收集器在上櫃現行版面會讓這兩欄翻倍（另案處理），這種差異是預期的
DOUBLED_COLUMNS = ('自營商買進股數', '自營商賣出股數')
# 官方回應比庫內少超過此比例時不整日替換，避免用被截斷的回應刪掉資料
MIN_REPLACE_ROW_RATIO = 0.99

_last_request = [0.0]


class CachedCollect(StockThreeMainInvestorCollectProcess):
    """沿用正式收集器的 collect()，只把抓取換成「有快取就讀快取、否則限速抓取」。"""

    def __init__(self, day: dt.date):
        # 刻意不呼叫父類 __init__：不需要排程用的執行紀錄與 Lambda client
        self.now_time = dt.datetime.combine(day, dt.time())
        self.payload_info = {}

    def _cached(self, market, fetch, validate):
        day = self.now_time.date()
        path = f'{CACHE_DIR}/{market}_{day.isoformat()}.json'
        if os.path.exists(path):
            with open(path, encoding='utf-8') as handle:
                payload = json.load(handle)
        else:
            wait = _last_request[0] + REQUEST_INTERVAL - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            try:
                payload = fetch()
            finally:
                _last_request[0] = time.monotonic()
            validate(payload, day)      # 不合格的回應不進快取
            with open(path, 'w', encoding='utf-8') as handle:
                json.dump(payload, handle, ensure_ascii=False)
        self.payload_info[market] = payload
        return payload

    def fetch_twse_payload(self):
        return self._cached('twse', super().fetch_twse_payload, institutional.twse_frame)

    def fetch_tpex_payload(self):
        return self._cached('tpex', super().fetch_tpex_payload, institutional.tpex_frame)

    def run(self):
        day = self.now_time.date()
        stdout = sys.stdout
        with open(os.devnull, 'w') as sink:     # collect() 逐日列印欄位清單，dry-run 時不需要
            sys.stdout = sink
            try:
                self.collect()
            finally:
                sys.stdout = stdout
        tpex = institutional.tpex_frame(self.payload_info['tpex'], day)
        info = {
            'twse_source_rows': len(institutional.twse_frame(self.payload_info['twse'], day)),
            'tpex_source_rows': len(tpex),
            # 只有現行版面自帶自營商合計欄
            'tpex_layout': '現行' if '自營商買進股數' in tpex.columns else '舊版',
        }
        frame = self.result.copy()
        self.doubled_codes = set()      # 庫內自營商買進／賣出可能是官方兩倍的代號
        if info['tpex_layout'] == '現行':
            use_official_dealer_totals(frame, tpex)
            self.doubled_codes = set(tpex['證券代號'].str.strip())
        if frame['證券代號'].duplicated().any():
            raise RuntimeError(f'{day} 上市與上櫃合併後證券代號重複')
        return frame, info


def use_official_dealer_totals(frame, tpex):
    """上櫃現行版面同時給自營商合計與自行/避險分項，正式收集器會三欄相加而讓買進、賣出股數翻倍；
    回補不寫入已知錯誤的值，直接採用官方合計欄。"""
    totals = tpex.assign(code=tpex['證券代號'].str.strip()).drop_duplicates('code').set_index('code')
    is_tpex = frame['證券代號'].isin(totals.index)
    for column in ('自營商買進股數', '自營商賣出股數'):
        official = totals[column].map(lambda value: clean_comma(value, output_not_string=True))
        frame.loc[is_tpex, column] = frame.loc[is_tpex, '證券代號'].map(official)


def dates_in(db, table):
    frame = pd.read_sql_query(
        f"SELECT DISTINCT 資料日期 AS d FROM {table} WHERE 資料日期 >= '{SINCE}'", db.engine)
    return set(pd.to_datetime(frame['d']).dt.date)


def missing_dates(db):
    return sorted(dates_in(db, '個股成交資訊') - dates_in(db, TABLE))


def stored_count(db, day):
    db.cursor.execute(f'SELECT COUNT(*) FROM {TABLE} WHERE 資料日期=%s', (day.isoformat(),))
    count = db.cursor.fetchone()[0]
    db.conn.commit()    # 結束讀取交易，下次查詢才看得到其他連線的寫入
    return count


def price_codes(db, day):
    frame = pd.read_sql_query(
        f"SELECT TRIM(p.證券代號) AS code, c.市場別 AS market FROM 個股成交資訊 p "
        f"JOIN 全證券代碼相關資料表 c ON c.證券代號 = p.證券代號 WHERE p.資料日期 = '{day}'", db.engine)
    return {market: set(group['code']) for market, group in frame.groupby('market')}


def check_coverage(db, day, codes, row):
    for market, key in (('上市', 'twse'), ('上櫃', 'tpex')):
        traded = price_codes(db, day).get(market, set())
        row[f'{key}_price_codes'] = len(traded)
        row[f'{key}_price_codes_covered'] = len(traded & codes)
        if traded and len(traded & codes) / len(traded) < MIN_PRICE_COVERAGE[key]:
            raise RuntimeError(f'{day} {market}涵蓋不足 {len(traded & codes)}/{len(traded)}，疑似回應不完整')


def previous_stored(db, day):
    db.cursor.execute(
        f'SELECT 資料日期, COUNT(*) FROM {TABLE} WHERE 資料日期 = '
        f'(SELECT MAX(資料日期) FROM {TABLE} WHERE 資料日期 < %s) GROUP BY 資料日期', (day.isoformat(),))
    row = db.cursor.fetchone()
    db.conn.commit()
    return row or (None, 0)


def insert_day(db, day, frame):
    record = BaseLogRecord(app_name='stock_three_main_investor_backfill', process_date=day.isoformat())
    try:
        if stored_count(db, day):
            raise RuntimeError(f'{day} 已有資料，不覆寫')
        with db.engine.begin() as connection:      # 筆數不符就整天 rollback
            frame.to_sql(TABLE, connection, index=False, if_exists='append', chunksize=5000)
            written = int(pd.read_sql_query(
                f"SELECT COUNT(*) AS n FROM {TABLE} WHERE 資料日期 = '{day}'", connection)['n'].iloc[0])
            if written != len(frame):
                raise RuntimeError(f'{day} 寫入筆數不符：預期 {len(frame)}，實際 {written}')
        record.set_insert_count(written)
        record.set_after_count(written)
        record.success = 1
    except Exception as exc:
        record.raise_error(repr(exc))
        raise
    finally:
        record.insert_to_log_record()


def process(db, days, apply):
    report, failures = [], 0
    for day in days:
        row = {'date': day.isoformat(), 'existing_rows': stored_count(db, day)}
        if row['existing_rows']:
            row['status'] = '略過：庫內已有資料'
            report.append(row)
            continue
        try:
            frame, info = CachedCollect(day).run()
            check_coverage(db, day, set(frame['證券代號']), row)
            previous_day, previous_rows = previous_stored(db, day)
            row.update(info, planned_rows=len(frame),
                       previous_stored_date=str(previous_day), previous_stored_rows=previous_rows)
            if apply:
                insert_day(db, day, frame)
                row['status'] = '已寫入'
            else:
                row['status'] = 'dry-run'
            failures = 0
        except Exception as exc:
            row['status'] = f'失敗: {type(exc).__name__}: {exc}'[:300]
            failures += 1
        report.append(row)
        print(json.dumps(row, ensure_ascii=False), flush=True)
        if failures >= MAX_CONSECUTIVE_FAILURES or (apply and failures):
            print('停止：來源或寫入失敗，剩餘日期未處理', flush=True)
            break
    return pd.DataFrame(report)


def read_stored(connection, day, lock=False):
    """庫內當天的原始列；一律 object dtype，整數與 NULL 不會被轉成浮點數。"""
    suffix = ' FOR UPDATE' if lock and connection.dialect.name == 'mysql' else ''
    result = connection.execute(
        text(f'SELECT * FROM {TABLE} WHERE 資料日期 = :day ORDER BY id{suffix}'), {'day': day.isoformat()})
    columns = list(result.keys())
    return pd.DataFrame([tuple(row) for row in result.fetchall()], columns=columns, dtype=object)


def diff_day(fresh, stored, doubled_codes):
    """逐代號比對官方重抓與庫內資料，回傳 (摘要, 差異明細)。"""
    new = fresh.assign(code=fresh['證券代號'].str.strip()).set_index('code')
    old = stored.assign(code=stored['證券代號'].str.strip()).set_index('code')
    if old.index.duplicated().any():
        raise RuntimeError('庫內同一天有重複的證券代號')
    shared = new.index.intersection(old.index)
    only_new, only_old = new.index.difference(old.index), old.index.difference(new.index)
    broken = pd.Series(False, index=shared)
    doubled = pd.Series(False, index=shared)
    null_to_value, value_to_null, changed, details = {}, {}, {}, []
    for column in NUMERIC_COLUMNS:
        after = pd.to_numeric(new.loc[shared, column], errors='coerce')
        before = pd.to_numeric(old.loc[shared, column], errors='coerce')
        different = ~((after == before) | (after.isna() & before.isna()))
        expected = pd.Series(False, index=shared)
        if column in DOUBLED_COLUMNS:
            expected = different & shared.isin(doubled_codes) & (before == after * 2)
        filled = different & before.isna()
        emptied = different & after.isna()
        other = different & ~filled & ~emptied & ~expected
        for counts, mask, kind in ((null_to_value, filled, 'NULL變有值'), (value_to_null, emptied, '有值變NULL'),
                                   (changed, other, '數值不同'), (None, expected, '預期:上櫃自營翻倍')):
            if counts is not None and mask.any():
                counts[column] = int(mask.sum())
            details += [(code, column, kind, before[code], after[code]) for code in shared[mask.values]]
        broken |= different & ~expected
        doubled |= expected
    details += [(code, '', '官方有、庫內沒有', None, None) for code in only_new]
    details += [(code, '', '庫內有、官方沒有', None, None) for code in only_old]
    broken_rows = int(broken.sum())
    if null_to_value or max(broken_rows, len(only_new), len(only_old)) > REVISION_ROWS:
        verdict = '需修正'
    elif broken_rows or len(only_new) or len(only_old):
        verdict = '僅少量差異'
    else:
        verdict = '一致'
    summary = {
        'stored_rows': len(old), 'fetched_rows': len(new), 'matched': len(shared),
        'only_fetched': len(only_new), 'only_stored': len(only_old), 'broken_rows': broken_rows,
        'null_to_value': null_to_value, 'value_to_null': value_to_null, 'changed': changed,
        'expected_doubled_rows': int(doubled.sum()), 'verdict': verdict,
    }
    return summary, pd.DataFrame(details, columns=['證券代號', '欄位', '類型', '庫內', '官方'])


def backup_rows(day, stored):
    """把即將刪除或覆蓋的原列（含 id、create_time）寫成 CSV，讀回逐格相符才算完成。"""
    os.makedirs(BACKUP_DIR, exist_ok=True)
    path = f"{BACKUP_DIR}/{day.isoformat()}_{dt.datetime.now():%Y%m%d%H%M%S%f}.csv"
    expected = [list(stored.columns)] + [
        ['' if value is None else str(value) for value in row] for row in stored.itertuples(index=False)]
    with open(path, 'x', encoding='utf-8-sig', newline='') as handle:
        csv.writer(handle).writerows(expected)
    with open(path, encoding='utf-8-sig', newline='') as handle:
        if list(csv.reader(handle)) != expected:
            raise RuntimeError(f'{day} 備份讀回與庫內不符: {path}')
    return path


def check_written(connection, day, expected, doubled_codes=frozenset()):
    """寫入後在同一 transaction 內逐格核對數值欄與代號；不符就整天 rollback。"""
    summary, _ = diff_day(expected, read_stored(connection, day), doubled_codes)
    if summary['verdict'] != '一致' or summary['stored_rows'] != len(expected):
        raise RuntimeError(f'{day} 寫入後核對不符: {summary}')


def replace_day(db, day, frame, stored, doubled_codes=frozenset(), drop_stored_only=False):
    """同一 transaction 內刪掉當天原列、寫入官方資料。

    寫入後核對只能證明「庫內＝這份回應」，證明不了回應完整，所以庫內有、官方沒有的代號
    預設不刪；確認過清單後才用 drop_stored_only 放行。"""
    if len(frame) < len(stored) * MIN_REPLACE_ROW_RATIO:
        raise RuntimeError(f'{day} 官方回應 {len(frame)} 筆少於庫內 {len(stored)} 筆，不替換')
    dropped = sorted(set(stored['證券代號'].str.strip()) - set(frame['證券代號'].str.strip()))
    if dropped and not drop_stored_only:
        raise RuntimeError(f'{day} 有 {len(dropped)} 個代號只在庫內、替換會刪掉（{dropped[:10]}），'
                           f'確認後加 --drop-stored-only')
    row = {'backup': backup_rows(day, stored)}
    with db.engine.begin() as connection:
        current = read_stored(connection, day, lock=True)
        if not current.equals(stored):
            raise RuntimeError(f'{day} 庫內資料在備份後被改過，不替換')
        deleted = connection.execute(
            text(f'DELETE FROM {TABLE} WHERE 資料日期 = :day'), {'day': day.isoformat()}).rowcount
        if deleted != len(stored):
            raise RuntimeError(f'{day} 刪除筆數不符：預期 {len(stored)}，實際 {deleted}')
        frame.to_sql(TABLE, connection, index=False, if_exists='append', chunksize=5000)
        check_written(connection, day, frame)
    row.update(deleted_rows=deleted, inserted_rows=len(frame))
    return row


def insert_missing_day(db, day, frame, stored, doubled_codes=frozenset(), drop_stored_only=False):
    """只插入庫內沒有的代號；庫內已有的列除了已知的上櫃自營翻倍外必須與官方一致。"""
    codes = set(stored['證券代號'].str.strip())
    missing = frame[~frame['證券代號'].isin(codes)]
    row = {'backup': backup_rows(day, stored)}
    with db.engine.begin() as connection:
        if not read_stored(connection, day, lock=True).equals(stored):
            raise RuntimeError(f'{day} 庫內資料在備份後被改過，不寫入')
        missing.to_sql(TABLE, connection, index=False, if_exists='append', chunksize=5000)
        check_written(connection, day, frame, doubled_codes)
        after = read_stored(connection, day)
        if not after[after['id'].isin(stored['id'])].reset_index(drop=True).equals(stored):
            raise RuntimeError(f'{day} 原有的列被改動，不寫入')
    row.update(deleted_rows=0, inserted_rows=len(missing))
    return row


def limit_to_stored_codes(frame, stored):
    """只改庫內已有代號的值。舊日期的官方回應含庫內本來就沒有的代號（已移到 delete_* 的下市股、
    歷史上櫃權證），整日替換會把它們加回來。"""
    return frame[frame['證券代號'].str.strip().isin(stored['證券代號'].str.strip())]


def archived_codes(db):
    """已下市、資料被 back_up() 移到 delete_* 的代號（目前代碼表裡沒有的才算）。"""
    frame = pd.read_sql_query(
        f'SELECT DISTINCT TRIM(證券代號) AS code FROM delete_{TABLE} WHERE TRIM(證券代號) NOT IN '
        f'(SELECT TRIM(證券代號) FROM 全證券代碼相關資料表)', db.engine)
    return set(frame['code'])


def leave_out_archived(frame, stored, archived):
    """不把已歸檔的下市代號加回主表（back_up() 不會再清第二次）；庫內本來就有的照常更新。"""
    codes = frame['證券代號'].str.strip()
    return frame[~codes.isin(archived) | codes.isin(stored['證券代號'].str.strip())]


def repair(db, days, mode, apply, drop_stored_only=False, stored_codes_only=False, skip_archived=False):
    """mode: 'replace' 或 'insert_missing'。apply=False 只列差異，不寫資料庫。"""
    report, failures = [], 0
    archived = archived_codes(db) if skip_archived else set()
    for day in days:
        row = {'date': day.isoformat()}
        collect = CachedCollect(day)
        try:
            frame, info = collect.run()
            row['tpex_layout'] = info['tpex_layout']
            check_coverage(db, day, set(frame['證券代號']), row)
            with db.engine.connect() as connection:
                stored = read_stored(connection, day)
            if stored.empty:
                raise RuntimeError(f'{day} 庫內沒有資料列，請改用 --apply 回補')
            if stored_codes_only:
                official = len(frame)
                frame = limit_to_stored_codes(frame, stored)
                row['new_codes_left_out'] = official - len(frame)
            if skip_archived:
                official = len(frame)
                frame = leave_out_archived(frame, stored, archived)
                row['archived_codes_left_out'] = official - len(frame)
            summary, details = diff_day(frame, stored, collect.doubled_codes)
            row.update(summary)
            os.makedirs(DIFF_DIR, exist_ok=True)
            details.to_csv(f'{DIFF_DIR}/{day.isoformat()}.csv', index=False, encoding='utf-8-sig')
            if mode == 'insert_missing' and (summary['broken_rows'] or summary['only_stored']):
                raise RuntimeError(f'{day} 庫內已有的列與官方不同，不能只插入缺漏代號')
            if not apply:
                row['status'] = 'dry-run'
            elif summary['verdict'] == '一致' or (mode == 'insert_missing' and not summary['only_fetched']):
                row['status'] = '略過：沒有需要寫入的差異'
            else:
                write_day = replace_day if mode == 'replace' else insert_missing_day
                row.update(write_with_log(
                    write_day, db, day, frame, stored, collect.doubled_codes, drop_stored_only))
                row['status'] = '已寫入'
            failures = 0
        except Exception as exc:
            row['status'] = f'失敗: {type(exc).__name__}: {exc}'[:300]
            # 兩個市場都拿到合格回應時，失敗不是來源在擋，不累計
            failures = failures + 1 if len(collect.payload_info) < 2 else 0
        report.append(row)
        print(json.dumps(row, ensure_ascii=False), flush=True)
        if failures >= MAX_CONSECUTIVE_FAILURES or (apply and row['status'].startswith('失敗')):
            print('停止：來源或寫入失敗，剩餘日期未處理', flush=True)
            break
    return pd.DataFrame(report)


def write_with_log(write_day, db, day, frame, stored, doubled_codes, drop_stored_only):
    record = BaseLogRecord(app_name='stock_three_main_investor_backfill', process_date=day.isoformat())
    try:
        row = write_day(db, day, frame, stored, doubled_codes, drop_stored_only)
        record.set_before_count(len(stored))
        record.set_delete_count(row['deleted_rows'])
        record.set_insert_count(row['inserted_rows'])
        record.set_after_count(len(stored) - row['deleted_rows'] + row['inserted_rows'])
        record.success = 1
        return row
    except Exception as exc:
        record.raise_error(repr(exc))
        raise
    finally:
        record.insert_to_log_record()


def official_says_no_data(twse, tpex, day):
    """兩個市場都明確回答「這天沒有資料」才算；被擋、逾時、格式改變都不算。"""
    tables = tpex.get('tables') or []
    return (twse.get('stat') == '很抱歉，沒有符合條件的資料!' and not twse.get('data')
            and tpex.get('stat') == 'ok' and tpex.get('date') == day.strftime('%Y%m%d')
            and bool(tables) and not any(table.get('data') for table in tables))


def fetch_uncached(day):
    collect = CachedCollect(day)
    payloads = []
    for fetch in (StockThreeMainInvestorCollectProcess.fetch_twse_payload,
                  StockThreeMainInvestorCollectProcess.fetch_tpex_payload):
        time.sleep(REQUEST_INTERVAL)
        payloads.append(fetch(collect))
    return payloads


def delete_day(db, day, stored):
    """備份後在同一 transaction 內刪掉整天。"""
    row = {'backup': backup_rows(day, stored)}
    with db.engine.begin() as connection:
        if not read_stored(connection, day, lock=True).equals(stored):
            raise RuntimeError(f'{day} 庫內資料在備份後被改過，不刪除')
        deleted = connection.execute(
            text(f'DELETE FROM {TABLE} WHERE 資料日期 = :day'), {'day': day.isoformat()}).rowcount
        if deleted != len(stored):
            raise RuntimeError(f'{day} 刪除筆數不符：預期 {len(stored)}，實際 {deleted}')
    row.update(deleted_rows=deleted, inserted_rows=0)
    return row


def delete_phantom(db, days, apply):
    """刪掉非交易日的假資料：官方兩市場都沒有資料、庫內也沒有任何股價才刪。"""
    report = []
    for day in days:
        with db.engine.connect() as connection:
            stored = read_stored(connection, day)
            prices = connection.execute(
                text('SELECT COUNT(*) FROM 個股成交資訊 WHERE 資料日期 = :day'), {'day': day.isoformat()}).scalar()
        row = {'date': day.isoformat(), 'stored_rows': len(stored), 'price_rows': int(prices)}
        if stored.empty:
            row['status'] = '略過：庫內沒有資料列'
        elif prices:
            row['status'] = '失敗: 這天有股價資料，不是假交易日'
        elif not official_says_no_data(*fetch_uncached(day), day):
            row['status'] = '失敗: 官方端點沒有明確回覆「沒有資料」'
        elif not apply:
            row['status'] = 'dry-run'
        else:
            row.update(write_with_log(lambda d, day_, _f, s, _c, _o: delete_day(d, day_, s),
                                      db, day, None, stored, None, None))
            row['status'] = '已刪除'
        report.append(row)
        print(json.dumps(row, ensure_ascii=False), flush=True)
        if row['status'].startswith('失敗'):
            break
    return pd.DataFrame(report)


def verify(db, days):
    clean = True
    for day in days:
        fresh, info = CachedCollect(day).run()
        stored = pd.read_sql_query(f"SELECT * FROM {TABLE} WHERE 資料日期 = '{day}'", db.engine)
        for frame in (fresh, stored):
            frame['證券代號'] = frame['證券代號'].str.strip()
        merged = fresh.merge(stored, on='證券代號', how='outer', suffixes=('_new', '_db'), indicator=True)
        both = merged[merged['_merge'] == 'both']
        mismatch = {}
        for column in NUMERIC_COLUMNS:
            new = pd.to_numeric(both[f'{column}_new'], errors='coerce')
            old = pd.to_numeric(both[f'{column}_db'], errors='coerce')
            different = ~((new == old) | (new.isna() & old.isna()))
            if different.any():
                mismatch[column] = int(different.sum())
        only_new = int((merged['_merge'] == 'left_only').sum())
        only_db = int((merged['_merge'] == 'right_only').sum())
        clean &= not (mismatch or only_new or only_db)
        print(json.dumps({
            'date': day.isoformat(), 'tpex_layout': info['tpex_layout'], 'fetched': len(fresh),
            'stored': len(stored), 'matched': len(both), 'only_fetched': only_new, 'only_stored': only_db,
            'mismatched_cells': mismatch,
        }, ensure_ascii=False), flush=True)
    return clean


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--drop-stored-only', action='store_true',
                        help='--replace 時允許刪掉庫內有、官方回應沒有的代號')
    parser.add_argument('--stored-codes-only', action='store_true',
                        help='--replace 時只改庫內已有代號的值，不新增代號')
    parser.add_argument('--skip-archived', action='store_true',
                        help='--replace / --insert-missing 時不加回已移到 delete_* 的下市代號')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--verify', nargs='+', type=dt.date.fromisoformat)
    mode.add_argument('--replace', nargs='+', type=dt.date.fromisoformat)
    mode.add_argument('--insert-missing', nargs='+', type=dt.date.fromisoformat)
    mode.add_argument('--delete-phantom', nargs='+', type=dt.date.fromisoformat)
    parser.add_argument('--dates', nargs='+', type=dt.date.fromisoformat)
    args = parser.parse_args()
    if args.verify and args.apply:
        parser.error('--verify 不寫資料庫，不能和 --apply 一起用')
    if args.dates and (args.replace or args.insert_missing or args.delete_phantom):
        parser.error('--replace / --insert-missing 直接在後面列日期，不用 --dates')
    if (args.drop_stored_only or args.stored_codes_only) and not args.replace:
        parser.error('--drop-stored-only / --stored-codes-only 只用於 --replace')
    if args.skip_archived and not (args.replace or args.insert_missing):
        parser.error('--skip-archived 只用於 --replace / --insert-missing')
    os.makedirs(CACHE_DIR, exist_ok=True)

    with MySQLConnection() as db:
        if args.verify:
            verify(db, args.verify)
            return
        if args.delete_phantom:
            report = delete_phantom(db, args.delete_phantom, args.apply)
            path = f"{OUTPUT_DIR}/delete_phantom_{'apply' if args.apply else 'dry_run'}_{dt.datetime.now():%Y%m%d%H%M%S}.csv"
            report.to_csv(path, index=False, encoding='utf-8-sig')
            print(f'報表 {path}')
            return
        if args.replace or args.insert_missing:
            name = 'replace' if args.replace else 'insert_missing'
            report = repair(db, args.replace or args.insert_missing, name, args.apply,
                            args.drop_stored_only, args.stored_codes_only, args.skip_archived)
            path = f"{OUTPUT_DIR}/{name}_{'apply' if args.apply else 'dry_run'}_{dt.datetime.now():%Y%m%d%H%M%S}.csv"
            report.to_csv(path, index=False, encoding='utf-8-sig')
            print(report['status'].str.split(':').str[0].value_counts().to_dict(), f'| 報表 {path}')
            return
        days = args.dates or missing_dates(db)
        if not days:
            print('沒有缺漏的交易日')
            return
        print(f"{'寫入' if args.apply else 'dry-run'} | 目標日期 {len(days)} 天", flush=True)
        report = process(db, days, args.apply)
        name = 'apply' if args.apply else 'dry_run'
        report.to_csv(f'{OUTPUT_DIR}/{name}.csv', index=False, encoding='utf-8-sig')
        done = report['status'].isin(['已寫入', 'dry-run'])
        total = int(report.loc[done, 'planned_rows'].sum()) if 'planned_rows' in report else 0
        print(f'完成 {int(done.sum())}/{len(days)} 天 | 合計 {total} 筆 | 報表 {OUTPUT_DIR}/{name}.csv')
        if not args.apply:
            return
        print(f'回補後仍缺: {[d.isoformat() for d in missing_dates(db)]}')


if __name__ == '__main__':
    main()
