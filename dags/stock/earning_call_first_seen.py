"""法說會「首次得知日」每日快照（point-in-time，不推播）。

`法說會` 表每週六整批重抓，`create_time` 會被改寫，所以無法回答「某場法說會最早在哪一天
就已經公告」。會前效應的前瞻追蹤需要這個時點，因此每天抓 MOPS 本月與下個月的法說會預告，
把尚未召開的場次寫進 `法說會_首見`：

* 主鍵 (證券代號, 資料日期)；`first_seen_on` 只在第一次看到時寫入，之後永不改寫；
* `last_seen_on` 每次看到都更新，用來辨識改期或取消（舊日期之後不再出現）。

只寫這張表，不碰 `法說會` / `法說會_歷史`，也不發 Discord。

預先登記的評分定義（2026-12-17，對應 tools/signal_deepdive/REPORT.md 的「會前 5 日」）：
訊號日 t = 法說會日之前第 6 個交易日，且 first_seen_on <= t（當晚已知道）；以 t+1 收盤
進場、持有 5 個交易日（約到法說會當日收盤）出場；扣 0.6% 來回成本，與同日流動母體
（20 日成交值中位數 >= 5,000 萬）平均比較，每個訊號日算一筆證據；只計入 2026-12-17
之後的訊號日。評分程式待資料累積後再接上；本表先保住不能事後補的時點資料。
"""
from stock.earning_call_notify import StockEarningCallCollectProcess
from stock.collect_logic import *
from lib.taipei_time import taipei_now
from dateutil.relativedelta import relativedelta


FIRST_SEEN_TABLE = '法說會_首見'
FIRST_SEEN_DDL = f"""
CREATE TABLE IF NOT EXISTS {FIRST_SEEN_TABLE} (
    證券代號 VARCHAR(16) NOT NULL,
    資料日期 DATE NOT NULL,
    證券名稱 VARCHAR(32) NULL,
    first_seen_on DATE NOT NULL,
    first_seen_at DATETIME NOT NULL,
    last_seen_on DATE NOT NULL,
    PRIMARY KEY (證券代號, 資料日期),
    KEY ix_first_seen_on (first_seen_on)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""
MONTHS_AHEAD = 1  # 本月 + 下個月


def upcoming_calls(frames, today):
    """把各月份的 MOPS 結果合併成「今天(含)之後才召開」的場次，每檔每日一筆。"""
    frames = [f for f in frames if f is not None and not f.empty]
    if not frames:
        return pd.DataFrame(columns=['證券代號', '資料日期', '證券名稱'])
    df = pd.concat(frames, ignore_index=True)
    df['證券代號'] = df['證券代號'].astype(str).str.strip()
    df['資料日期'] = pd.to_datetime(df['資料日期'], errors='coerce').dt.date
    df = df[df['資料日期'].notna() & (df['資料日期'] >= today)]
    df = df.drop_duplicates(subset=['證券代號', '資料日期'])
    return df.loc[:, ['證券代號', '資料日期', '證券名稱']].reset_index(drop=True)


def snapshot_rows(upcoming, today, now):
    return [
        (row.證券代號, row.資料日期, None if pd.isna(row.證券名稱) else str(row.證券名稱)[:32], today, now, today)
        for row in upcoming.itertuples(index=False)
    ]


INSERT_SQL = (
    f"INSERT INTO {FIRST_SEEN_TABLE} "
    "(證券代號, 資料日期, 證券名稱, first_seen_on, first_seen_at, last_seen_on) "
    "VALUES (%s,%s,%s,%s,%s,%s) "
    # first_seen_* 永不改寫；只延長 last_seen_on
    "ON DUPLICATE KEY UPDATE last_seen_on=GREATEST(last_seen_on, VALUES(last_seen_on))"
)


class StockEarningCallFirstSeenProcess(StockEarningCallCollectProcess):
    """每日法說會預告快照：只寫 `法說會_首見`。"""

    table_name = FIRST_SEEN_TABLE
    app_name = 'stock_earning_call_first_seen'

    def table_row_count(self, table_name):
        # 初始化時要先有表才能記錄列數
        if table_name == FIRST_SEEN_TABLE:
            self.cursor.execute(FIRST_SEEN_DDL)
            self.conn.commit()
        return super().table_row_count(table_name)

    def collect(self):
        now = taipei_now()
        self.today = now.date()
        self.seen_at = now.replace(microsecond=0)
        frames = []
        for i in range(0, MONTHS_AHEAD + 1):
            month = self.today + relativedelta(months=i)
            roc_time = self.revise_time_en_to_ch(month.strftime('%Y/%m/%d'))
            roc_year = re.search(string=roc_time, pattern=r'^(\d+)/').group(1)
            roc_month = re.search(string=roc_time, pattern=r'/(\d+)/').group(1)
            frames.append(self.get_earnings_call(roc_year, roc_month))
            time.sleep(5)
            print(f'[法說會首見] 已收 {roc_time} 區間')
        if all(f is None or f.empty for f in frames):
            raise RuntimeError('[法說會首見] 本月與下個月皆查無法說會資料，拒絕靜默成功')
        self.result = upcoming_calls(frames, self.today)

    def save(self):
        rows = snapshot_rows(self.result, self.today, self.seen_at)
        if not rows:
            return
        self.cursor.execute(
            f"SELECT COUNT(*) FROM {FIRST_SEEN_TABLE} WHERE first_seen_on=%s", (self.today,)
        )
        before = self.cursor.fetchone()[0]
        self.cursor.executemany(INSERT_SQL, rows)
        self.conn.commit()
        self.cursor.execute(
            f"SELECT COUNT(*) FROM {FIRST_SEEN_TABLE} WHERE first_seen_on=%s", (self.today,)
        )
        self.insert_count = int(self.cursor.fetchone()[0]) - int(before)
        print(f'[法說會首見] 尚未召開 {len(rows)} 場，今日首次看到 {self.insert_count} 場')

    def process(self):
        StockCollectLogic.process(self)  # collect → save → log，不呼叫 notification()


def earning_call_first_seen_snapshot():
    """法說會預告每日快照（不推播）。"""
    StockEarningCallFirstSeenProcess().process()
