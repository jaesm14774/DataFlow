# DataFlow Airflow DAG 全域架構與深度解析

本文件盤點 `dags/` 下全部 **30+ 支 Airflow DAG（分為常駐啟用與歷史暫停兩類）**（另有 1 筆已更名除役的歷史中繼資料 `stock_major_holder_refresh_process`），涵蓋系統資料流架構圖、各域子架構圖、每支 DAG 的排程（原始 Cron 與實際台北時間）、任務拓撲、外部來源、寫入目的地（MySQL / Discord / 下游 Trigger）及網頁格式漂移／假通過稽核紀錄。因來源與 DAG 增刪屬常態，總覽中的數量皆以區間估計表示（如 30+、80+）。

> **時區注意事項**：Airflow 預設時區為 UTC。凡以 `pendulum.datetime(..., tz="Asia/Taipei")` 或 `CronTriggerTimetable(..., timezone="Asia/Taipei")` 定義者直接依台北時間執行；凡以 naive `datetime.datetime(...)` 定義者皆為 **UTC**（下表已全數換算為實際 Asia/Taipei 執行時間，並標註與程式碼註解不一致處）。

---

## 1. 全域資料流架構圖

```mermaid
flowchart LR
    subgraph EXT["外部資料來源 External Sources"]
        E_STOCK["TWSE / TPEx / MOPS / Goodinfo / Yahoo Finance / 神秘金字塔 / 集保"]
        E_EXT["80+ 個官方來源 (TWSE/TPEx/MOPS/TAIFEX/CBC/CFTC/FRED/OpenAPI)"]
        E_NEWS["15+ 家中文新聞站 + 10+ 個國際財經與官方 RSS + PTT + YouTube"]
        E_LIFE["Google Play / 巴哈姆特 GNN 與哈啦區 / 4Gamers / QooApp / Money101 / 政府行事曆"]
    end

    subgraph AIRFLOW["Apache Airflow 2.10.5 排程編排層 (30+ DAGs)"]
        D_STOCK["台股傳統蒐集、法說追蹤與週運算"]
        D_EXT["官方擴展蒐集 source_extension"]
        D_SIG["訊號推播與週驗證"]
        D_NEWS["新聞 / 省錢 / 重磅快訊 / 社群"]
        D_LIFE["遊戲 / 信用卡 / 假日"]
        D_PAUSED["已暫停遺留 DAG"]
    end

    subgraph MYSQL["MySQL 儲存層 (docker_db)"]
        DB_STOCK[("stock DB\n個股/法人/券商/大戶/融資券/月營收/美股/法說會")]
        DB_CRAWLER[("crawler DB\nsource_records/market_signals/\nbreaking_news/ptt/youtube/money101")]
        DB_NEWS[("news_ch DB\nnews / save_money")]
        DB_GAME[("game DB\nnew_releases / pre_registration /\ngame_knowledge_*")]
        DB_HOLIDAY[("holiday DB\ntaiwan")]
        DB_LOGS[("logs / google DB\nlog / daily_trend")]
    end

    subgraph DISCORD["Discord 推播頻道 (dags/lib/notify.py)"]
        DC_STATUS["程式執行狀態 (DAG 失敗告警)"]
        DC_STOCK["股市 / 盤後訊號 / 持股通知"]
        DC_NEWS["新聞即時通 / 省錢好康"]
        DC_GAME["新上架遊戲 / 事前登錄遊戲 / Money101"]
        DC_BUG["程式bug權杖 (Django 錯誤)"]
    end

    E_STOCK --> D_STOCK
    E_EXT --> D_EXT
    E_NEWS --> D_NEWS
    E_LIFE --> D_LIFE

    D_STOCK --> DB_STOCK
    D_STOCK --> DC_STOCK
    D_STOCK --> DC_STATUS

    D_EXT --> DB_CRAWLER
    D_EXT -- "TriggerDagRun" --> D_SIG
    D_SIG --> DB_CRAWLER
    DB_STOCK -. "讀取行情與法人歷史" .-> D_SIG
    D_SIG --> DC_STOCK

    D_NEWS --> DB_NEWS
    D_NEWS --> DB_CRAWLER
    D_NEWS --> DC_NEWS

    D_LIFE --> DB_GAME
    D_LIFE --> DB_CRAWLER
    D_LIFE --> DB_HOLIDAY
    D_LIFE --> DC_GAME

    DB_HOLIDAY -. "休市判斷" .-> D_STOCK
    DB_HOLIDAY -. "休市判斷" .-> D_EXT
    DB_HOLIDAY -. "休市判斷" .-> D_SIG

    D_PAUSED -. "暫停中" .-> DB_LOGS
    D_PAUSED -. "暫停中" .-> DC_BUG
```

---

## 2. 分域資料流架構圖

### 2.1 台股傳統蒐集、週運算與國際股市 (`stock` DB)

```mermaid
flowchart TD
    HOL[("holiday.taiwan\n開休市判斷")]

    DAG_DAILY["stock_collect_everyday_process\n週一至五 16:10 TPE"]
    DAG_MARGIN["stock_margin_trade_daily_process\n週一至五 21:30 TPE"]
    DAG_INTL["stock_international_stock_process\n週一至六 06:20 TPE"]
    DAG_ANOTHER["another_stock_calculate_everyday_process\n週二至六 06:00 TPE (庫藏股/申購)"]
    DAG_EC_PIT["stock_earning_call_first_seen_daily\n每日 18:00 TPE (法說首次得知快照)"]
    DAG_WK_COL["stock_collect_weekday_process\n週六 09:00 TPE"]
    DAG_WK_CAL["stock_calculate_weekday_process\n被動 Trigger (僅寫庫)"]
    DAG_HOLDER["stock_major_holder_monday_refresh_process\n每日 09/15/21 TPE (僅週一有效)"]
    DAG_GEO["stock_calculate_everyday_process\n手動觸發 (地緣券商舊版)"]

    T_CODE[("全證券代碼相關資料表")]
    T_DEAL[("個股成交資訊")]
    T_INST[("三大法人買賣")]
    T_BROKER[("券商進出總表 / 分點進出 / 主力買賣超")]
    T_IND[("個股基本指標 / 當沖資訊")]
    T_MARGIN[("融資融券")]
    T_HOLDER[("大戶比 / 推薦名單")]
    T_REV[("月營收資訊")]
    T_EC[("法說會 / 法說會_首見")]
    T_EVT[("庫藏股 / 股票申購")]
    T_INTL[("國際股市")]
    DC_S["Discord 新聞即時通"]

    HOL -.-> DAG_DAILY
    HOL -.-> DAG_MARGIN
    HOL -.-> DAG_ANOTHER

    DAG_DAILY --> T_CODE
    DAG_DAILY --> T_INST
    DAG_DAILY --> T_DEAL
    DAG_DAILY --> T_BROKER
    DAG_DAILY --> T_IND

    DAG_MARGIN --> T_MARGIN
    DAG_INTL --> T_INTL
    DAG_INTL --> DC_S
    DAG_ANOTHER --> T_EVT
    DAG_ANOTHER --> DC_S
    DAG_EC_PIT --> T_EC

    DAG_WK_COL --> T_HOLDER
    DAG_WK_COL --> T_MARGIN
    DAG_WK_COL --> T_REV
    DAG_WK_COL --> T_EC
    DAG_WK_COL --> DC_S
    DAG_WK_COL -- "TriggerDagRun" --> DAG_WK_CAL

    T_HOLDER --> DAG_WK_CAL
    T_MARGIN --> DAG_WK_CAL
    T_REV --> DAG_WK_CAL
    DAG_WK_CAL --> T_HOLDER

    DAG_HOLDER --> T_HOLDER
    T_BROKER --> DAG_GEO
```

### 2.2 官方擴展來源 (`source_extension`) × 市場訊號 × 持股通知

```mermaid
flowchart LR
    subgraph COLLECT["source_extension 分頻蒐集 DAG (80+ 個核准啟用來源)"]
        SE_DAILY["source_extension_collect_process\n每日 04:00 TPE (daily)"]
        SE_CLOSE["source_extension_collect_after_close\n週一至五 20:00 TPE (daily_after_close)"]
        SE_INTRA["source_extension_collect_intraday\n週一至五 07-22 每15分 TPE (intraday)"]
        SE_WKEND["source_extension_collect_weekend\n週六日 08:00 TPE (intraday)"]
        SE_MONTH["source_extension_collect_monthly\n每月25日 04:00 TPE (monthly)"]
    end

    subgraph TABLES["crawler DB 擴展資料表"]
        SR[("source_records\n正規化官方紀錄")]
        SRL[("source_collection_runs /\nsource_registry / source_audit")]
        SIG_T[("market_signal_events /\nmarket_signal_runs /\nmarket_signal_rule_audit")]
        COND_T[("validated_condition_evaluation\n持股週檢條件的長期證據")]
    end

    subgraph DOWN["下游分析、推播與週驗證"]
        MSN["market_signal_notify\n被動 Trigger (盤後/盤中/週末)"]
        PDN["portfolio_data_notify\n被動 Trigger (晨間/盤中)"]
        PWR["portfolio_weekly_review_notify\n週日 20:00 TPE (建立時暫停)"]
        REVAL["market_signal_revalidate_weekly\n週六 09:00 TPE"]
    end

    STOCK_DB[("stock DB\n歷史收盤/法人/營收/大戶比")]
    DC_SIG["Discord 訊號與持股頻道"]

    SE_DAILY --> SR
    SE_CLOSE --> SR
    SE_INTRA --> SR
    SE_WKEND --> SR
    SE_MONTH --> SR
    COLLECT --> SRL

    SE_CLOSE -- "Trigger (after_close)" --> MSN
    SE_INTRA -- "Trigger (intraday)" --> MSN
    SE_WKEND -- "Trigger (weekend)" --> MSN

    SE_DAILY -- "Trigger (morning)" --> PDN
    SE_INTRA -- "Trigger (intraday)" --> PDN

    SR --> MSN
    STOCK_DB --> MSN
    MSN --> SIG_T
    MSN --> DC_SIG

    SR --> PDN
    STOCK_DB --> PDN
    PDN --> DC_SIG

    SR --> PWR
    STOCK_DB --> PWR
    COND_T --> PWR
    COND_T -- "法說會後" --> MSN
    PWR --> DC_SIG

    SR --> REVAL
    STOCK_DB --> REVAL
    REVAL --> SIG_T
    REVAL --> COND_T
```

### 2.3 中文新聞、省錢情報、重磅輿情快訊、PTT 與 YouTube

```mermaid
flowchart TD
    NEWS_DAG["news_ch_collect_process\n每日 8 次 (15+ 家新聞來源)"]
    NEWS_NOTIFY["news_ch_notify\n每日 6 次"]
    SAVE_DAG["save_money_ch_collect_process\n每日 3 次 (PTT 省錢版 + TVBS 優惠)"]
    BRK_DAG["breaking_news_alert\n每 5 分鐘 TPE (10+ 個國際/官方 RSS)"]
    BRK_SETTLE["breaking_news_reaction_settle\n每日 21:30 TPE"]
    PTT_DAG["ptt_collect_process\n每日 6 次 (Stock/Gossiping/Lifeismoney 等)"]
    YT_DAG["youtube_collect_process\n每日 09:25 TPE"]

    DB_N_NEWS[("news_ch.news")]
    DB_N_SAVE[("news_ch.save_money")]
    DB_C_BRK[("crawler.breaking_news_events")]
    DB_C_PTT[("crawler.ptt_article")]
    DB_C_YT[("crawler.youtube_video")]
    DB_S_TAIEX[("stock.個股成交資訊 / 國際股市")]

    DC_NEWS["Discord 新聞即時通"]
    DC_SAVE["Discord 省錢好康"]

    NEWS_DAG --> DB_N_NEWS
    DB_N_NEWS --> NEWS_NOTIFY
    NEWS_NOTIFY --> DC_NEWS

    SAVE_DAG --> DB_N_SAVE
    DB_N_NEWS -. "TVBS 優惠補齊作者與時間" .-> SAVE_DAG
    SAVE_DAG --> DC_SAVE

    BRK_DAG --> DB_C_BRK
    BRK_DAG --> DC_NEWS
    DB_C_BRK --> BRK_SETTLE
    DB_S_TAIEX --> BRK_SETTLE
    BRK_SETTLE --> DB_C_BRK

    PTT_DAG --> DB_C_PTT
    YT_DAG --> DB_C_YT
```

### 2.4 遊戲情報、信用卡、國定假日與已暫停 DAG

```mermaid
flowchart LR
    G_NEW["game_new_releases_collect\n每日 15:00 TPE\n(Google Play + 巴哈 GNN + 4Gamers)"]
    G_PRE["game_pre_registration_collect\n每日 17:00 TPE\n(Google Play + QooApp)"]
    G_KNOW["game_knowledge_collect\n每小時整點 TPE\n(巴哈哈啦區授權攻略)"]
    M101["money101_collect\n每 3 日 02:00 TPE\n(Money101 信用卡)"]
    HOL_DAG["taiwan_holiday_collect_process\n每月 1/18 日 09:00 TPE\n(政府行事曆)"]

    DB_G_NEW[("game.new_releases /\nnew_releases_tmp")]
    DB_G_PRE[("game.pre_registration /\npre_registration_tmp")]
    DB_G_KNOW[("game.game_knowledge_*")]
    DB_M101[("crawler.money101_cards")]
    DB_HOL[("holiday.taiwan")]

    DC_G_NEW["Discord 遊戲新上架"]
    DC_G_PRE["Discord 遊戲事前登錄"]
    DC_M101["Discord Money101 信用卡"]

    G_NEW --> DB_G_NEW --> DC_G_NEW
    G_PRE --> DB_G_PRE --> DC_G_PRE
    G_KNOW --> DB_G_KNOW
    M101 --> DB_M101 --> DC_M101
    HOL_DAG --> DB_HOL
```

---

## 3. 各域 DAG 深度逐一解析

### 3.1 台股傳統蒐集、法說追蹤與週運算

#### `stock_collect_everyday_process`
- **檔案**：`dags/basic_stock_collect_everyday.py`
- **狀態**：啟用（Unpaused）
- **排程**：`10 8 * * 1-5`（naive datetime = UTC → **週一至週五 16:10 TPE**）
- **任務拓撲**：
  `stock_deter_open_or_not`（Branch）
  - 休市 → `stock_collect_process_is_done`
  - 開市 → `stock_all_code_info_collect` → 並行（`stock_back_up_delete_code`、`stock_renew_info_new_code`）→ `stock_three_main_investor_collect` → 兩條支線並行：
    - 上市線：`stock_twse_all_code_daily_deal_info_collect` → `stock_broker_inout_twse_collect` → `stock_broker_inout_twse_collect_second_time`，完成後分岔為 `time_sleep_function`（等至 20:00 TPE）→ `stock_all_code_standard_metric_collect` 與 `calculate_mainforce_buy_sell` → `make_mainforce_buy_sell_recommendation_list`
    - 上櫃線：`stock_tpex_all_code_daily_deal_info_collect` → `stock_broker_inout_tpex_trigger_insert` → `stock_day_trade_collect`
- **核心邏輯**：
  - 依 `holiday.taiwan` 與 `BACKFILL_DATE` 判斷是否開盤。
  - 先更新上市櫃股票與 ETF 代碼總表（`全證券代碼相關資料表`）、備份下市代碼至 `delete_*` 歸檔表、建立新上市資料，再抓三大法人買賣超，後續任務以資料庫最新三大法人日期作為 `really_date`。
  - 上市券商分點採 TWSE `bsr` 搭配本地 Keras CNN 驗證碼辨識，完成兩輪後順帶計算上市主力買賣超；上櫃券商分點因防爬限制寫入 `券商進出_trigger` 供外部腳本觸發。
- **目的地**：`stock` DB（`全證券代碼相關資料表`、`delete_*` 歸檔表、`三大法人買賣`、`個股成交資訊`、`券商進出總表`、`券商分點進出`、`券商進出_trigger`、`主力買賣超`、`個股基本指標`、`當沖資訊`）；失敗與首次重試告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（已為 `StockAllCodeDailyDealInfoCollectProcess.save()` 補上空結果 `RuntimeError` 防呆，防止全站請求失敗時假通過）。

#### `stock_margin_trade_daily_process`
- **檔案**：`dags/stock_margin_daily.py`
- **狀態**：啟用
- **排程**：`30 21 * * 1-5`（`Asia/Taipei` → **週一至週五 21:30 TPE**）
- **任務拓撲**：`is_trading_day`（`ShortCircuitOperator`）→ `wait_margin_published`（`PythonSensor`，reschedule 模式每 20 分鐘探測一次、最長 8 小時）→ `collect_margin_daily`
- **核心邏輯**：休市日直接略過；開市日先探測 TWSE / TPEx 官方批次端點確認目標交易日已公布，再抓當日上市櫃融資融券餘額與變化，讓隔日訊號摘要能即時取用（獨立於週六週檢核任務）。
- **目的地**：`stock.融資融券`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康；已於父類 `StockMarginTradeCollectProcess.save()` 補上空資料拋錯保護。

#### `stock_international_stock_process`
- **檔案**：`dags/international_stock.py`
- **狀態**：啟用
- **排程**：`20 22 * * 0-5`（UTC → **週一至週六 06:20 TPE**，美股收盤後）
- **任務拓撲**：`international_stock_process`（單一任務）
- **核心邏輯**：呼叫 Yahoo Finance 抓取主要美股指數與關鍵標的日線行情，入庫後整理為「國際主要股市收盤摘要」推播 Discord。
- **目的地**：`stock.國際股市`、`stock.international_stock_notification` + Discord `新聞即時通`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `another_stock_calculate_everyday_process`
- **檔案**：`dags/another_stock_collect_everyday.py`
- **狀態**：啟用
- **排程**：`0 22 * * 1-5`（UTC → **週二至週六 06:00 TPE**）
- **任務拓撲**：
  `stock_deter_open_or_not`（Branch）
  - 休市 → `stock_collect_process_is_done`
  - 開市 → `treasury_history_collect` → `lottery_collect`
- **核心邏輯**：依 `holiday.taiwan` 與 `BACKFILL_DATE` 判斷開休市；開盤日依序抓取上市櫃庫藏股買回資訊（附歷史執行率）與股票公開申購（抽籤）資訊，更新資料表並推播新增項目。
- **目的地**：`stock` DB（庫藏股與股票申購相關表）+ Discord `新聞即時通`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `stock_earning_call_first_seen_daily`
- **檔案**：`dags/stock_earning_call_first_seen_daily.py`（實作位於 `dags/stock/earning_call_first_seen.py`）
- **狀態**：啟用
- **排程**：`0 18 * * *`（`Asia/Taipei` → **每日 18:00 TPE**）
- **任務拓撲**：`earning_call_first_seen_snapshot`（單一任務）
- **核心邏輯**：每日對 MOPS 本月與下月法說會預告做 point-in-time 快照，保留每場法說會的首次得知日（避免週六全表重寫蓋掉 `create_time`），供會前效應前瞻追蹤與持股會前提醒使用。本 DAG 本身不推播 Discord。
- **目的地**：`stock.法說會_首見`；失敗告警 → Discord `程式執行狀態`。

#### `stock_collect_weekday_process`
- **檔案**：`dags/basic_stock_collect_weekday.py`
- **狀態**：啟用
- **排程**：`0 1 * * 6`（UTC → **週六 09:00 TPE**）
- **任務拓撲**：
  `is_weekend_ornot`（Branch）
  - 非星期六 → `stock_collect_process_is_done`
  - 星期六 → 並行（`stock_major_holder_collect`、`stock_margin_trade_collect`、`stock_month_revenue_collect`）→ `earning_call_collect` → `calculate_trigger_weekday_dagrun`（觸發 `stock_calculate_weekday_process`）
- **核心邏輯**：
  - `stock_major_holder_collect`：神秘金字塔／集保千張大戶持股比例。
  - `stock_margin_trade_collect`：全市場融資融券週檢核補齊。
  - `stock_month_revenue_collect`：TWSE / TPEx OpenAPI 批次月營收（取代舊版逐檔 MOPS 爬蟲）。
  - `earning_call_collect`：透過 AWS Lambda 代理抓取 MOPS 上市（`sii`）與上櫃（`otc`）法說會行事曆，寫入資料庫並將新場次推播至 Discord `新聞即時通`。
- **目的地**：`stock` DB（`大戶比`、`融資融券`、`月營收資訊`、`法說會`）+ Discord `新聞即時通`（法說會）+ Trigger `stock_calculate_weekday_process`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：已補齊非星期六斷線分支、擴充法說會涵蓋上櫃（`otc`），並修正 `earning_call_notify.py` 僅在頁內出現「查無符合條件資料」時回空表，頁面改版則拋出 `ValueError`。

#### `stock_calculate_weekday_process`
- **檔案**：`dags/basic_stock_calculate_weekday.py`
- **狀態**：啟用
- **排程**：`None`（由 `stock_collect_weekday_process` 透過 `TriggerDagRunOperator` 觸發）
- **任務拓撲**：`make_major_holder_recommendation_list` → `make_month_revenue_recommendation_list`，並行 `make_margin_trade_recommendation_list`
- **核心邏輯**：依最新大戶比、月營收與融資融券資料更新週期性推薦清單資料表。本 DAG 目前**只寫入資料庫，不發送 Discord 推播**。
- **目的地**：`stock` DB 週推薦清單資料表；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：與上游 Trigger 目標名稱一致，邏輯正常。

#### `stock_major_holder_monday_refresh_process`
- **檔案**：`dags/stock_major_holder_refresh.py`
- **狀態**：啟用（註：Postgres 中仍留有舊名 `stock_major_holder_refresh_process` 的 `is_active=f` 歷史紀錄）
- **排程**：`0 9,15,21 * * *`（`Asia/Taipei` → **每日 09:00 / 15:00 / 21:00 TPE**，內部以週一與最新集保日期條件決定是否重抓）
- **核心邏輯**：補抓週末延遲公告的集保大戶比資料，確保週一開盤前後大戶比已更新至最新一週。
- **目的地**：`stock.大戶比`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `stock_calculate_everyday_process`
- **檔案**：`dags/basic_stock_calculate_everyday.py`
- **狀態**：啟用（排程為 `None`，僅手動執行）
- **排程**：`None`
- **核心邏輯**：早期地緣券商距離與每日分點異動計算（搭配 Google Maps 距離資料）。
- **目的地**：`stock` DB 計算表（不主動推播）。
- **稽核結果**：定位為手動遺留計算管線，未自動排程。

---

### 3.2 官方擴展來源、市場訊號與持股通知

#### `source_extension` 分頻蒐集 DAG（共用工廠 `dags/source_extension/dag.py`）
所有分頻 DAG 皆採用 `Asia/Taipei` 時區，依 `dags/source_extension/registry.py` 中 **80+ 個核准啟用來源**（涵蓋上市櫃個股與總經指標）的 `schedule_hint` 分流執行，透過 `adapters.py` 驗證 HTTP/JSON/CSV 契約後寫入 `crawler.source_records`、`crawler.source_collection_runs`、`crawler.source_registry`：

| `dag_id` | 排程（`Asia/Taipei`） | `schedule_hint` | 下游 Trigger |
|---|---|---|---|
| `source_extension_collect_process` | `0 4 * * *`（每日 04:00） | `daily` | `portfolio_data_notify` |
| `source_extension_collect_after_close` | `0 20 * * 1-5`（週一至五 20:00） | `daily_after_close` | `market_signal_notify`（先等 `wait_existing_equity_order_flow_collection`） |
| `source_extension_collect_intraday` | `*/15 7-22 * * 1-5`（週一至五 07-22 每 15 分） | `intraday` | `market_signal_notify`、`portfolio_data_notify` |
| `source_extension_collect_weekend` | `0 8 * * 6,0`（週六日 08:00） | `intraday` | `market_signal_notify` |
| `source_extension_collect_monthly` | `0 4 25 * *`（每月 25 日 04:00） | `monthly` | 無 |

- **目的地**：`crawler` DB（`source_records`、`source_collection_runs`、`source_registry`、`source_audit`）+ 上表下游 `TriggerDagRunOperator`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：2026-12 稽核修復 `twse_trading_attention_daily`（上市注意股）原 OpenAPI 端點恆回傳空白哨兵列的假通過問題，改接 TWSE 官方 RWD JSON 並加上欄位結構驗證；後續又擴充了多批 TWSE / TPEx / TAIFEX 官方缺口與上櫃季財報來源。

#### `market_signal_notify`
- **檔案**：`dags/market_signal_notify.py`（實作位於 `dags/source_extension/market_signals.py`）
- **狀態**：啟用
- **排程**：`None`（由 `source_extension_collect_after_close`、`intraday`、`weekend` 觸發）
- **核心邏輯**：
  - 結合 `crawler.source_records` 與 `stock` DB 歷史行情、法人、營收、大戶比，產出每日驗證規則摘要（validated daily digest）並追蹤已發佈訊號的後續報酬。摘要版面固定精簡：同一件事只說一次，不附免責提醒、券商分點、大盤情緒與週計分卡。
  - 盤中推播預設關閉（`INTRADAY_PUSH_ENABLED = False`），盤中觸發只寫入影子候選紀錄而不發送 Discord。
  - 注意股／處置股等公告事件**不會由本 DAG 直接推播**，僅寫入資料庫並作為摘要風險背景（個別持股的處置／注意預警改由 `portfolio_data_notify` 推播）。
  - 摘要的「⚠️法說會後」標記依 `validated_condition_evaluation` 的最新結果決定列不列；條件停列、還沒有驗證結果或讀取失敗時不列。括號裡的數字只出現在持股週檢，不放進摘要。
- **目的地**：`crawler` DB（`market_signal_events`、`market_signal_runs`、`market_signal_rule_audit` 等）+ Discord `新聞即時通`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `market_signal_revalidate_weekly`
- **檔案**：`dags/market_signal_revalidate_weekly.py`
- **狀態**：啟用
- **排程**：`0 9 * * 6`（`Asia/Taipei` → **週六 09:00 TPE**）
- **核心邏輯**：每週以全段歷史（採無存活者偏差口徑，合併現役表與 `delete_*` 下市歸檔表）重新驗證所有訊號規則的樣本外表現，依遲滯政策管理規則生命週期（`candidate` / `active` / `suspended`），並結算已到期訊號的實際報酬。
- **第二個任務 `revalidate_review_conditions`**（`dags/source_extension/condition_revalidation.py`）：重新驗證持股週檢的避開／支持條件，與買進規則互不相依，一邊失敗不影響另一邊；同時間只跑一個任務，由買進規則先跑。**成功時不推播**。
  - 條件：營收成長減速（60 日）、營收離近一年高點最遠與最近（各 60 日）、淨值比偏貴但獲利撐不起來（240 日）、法說會後（20 日）。定義與 `tools/factor_lab` 及 `signal_deepdive_report.md` 第七節相同；要改定義就登記新的條件代號。
  - 每週以全段歷史重算超額報酬、Newey-West t 值與逐年方向，含 `delete_*` 下市股。重疊持有期會讓 t 值偏大，所以另外隨機打亂公司代號 200 次，以亂數結果不輸給實際值的比例（`placebo_p`，越小越可信）作為判準。
  - 還原股價：`crawler.validated_condition_price_action` 存證交所／櫃買中心的除權息與減資參考價，首次執行回補 2010 年起（約 5 分鐘），之後每週只更新最近兩年。`source_records` 的同類資料從 2026-12-21 才開始，而且沒有上櫃減資。
  - 狀態：`listed`（列為正反面）與 `suspended`（停列）。全段歷史方向錯誤或 `placebo_p` > 0.05 才算不合格，連續不合格滿 90 天且新增 60 個以上交易日的成熟訊號才停列；恢復要通過更嚴的完整門檻。近期表現不影響狀態，方向永不翻轉。
  - 任何來源抓取失敗、股價過舊或歷史筆數變少都直接失敗、不寫入，週檢繼續使用上一次結果並顯示其真實日期。
- **目的地**：`crawler` DB（`market_signal_rule_audit`、`market_signal_outcomes`、`validated_condition_evaluation` 等）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `portfolio_data_notify`
- **檔案**：`dags/portfolio_data_notify.py`（實作位於 `dags/portfolio_alerts.py`）
- **狀態**：啟用
- **排程**：`None`（由 `source_extension_collect_process` 與 `source_extension_collect_intraday` 觸發）
- **核心邏輯**：讀取 `stock.持股清單` 已啟用標的，比對 `crawler.source_records` 與 `stock.法說會_首見`，推播個人化持股提醒（重大訊息、月營收異常與顯著減速、股利公告、除權息預告、處置／準處置／注意交易、暫停／恢復交易、內部人事前申報轉讓、董監持股成數不足，以及法說會即將召開會前提醒）。
- **目的地**：Discord `新聞即時通` + `crawler` DB 通知帳本；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `portfolio_weekly_review_notify`
- **檔案**：`dags/portfolio_weekly_review_notify.py`（實作位於 `dags/portfolio_weekly_review.py`）
- **狀態**：**建立時暫停**（`is_paused_upon_creation=True`），啟用後每週多一則推播
- **排程**：`0 20 * * 0`（`Asia/Taipei` → **週日 20:00 TPE**，首次為 2026-12-27）。之後才啟用時，Airflow 會立刻補跑最近一個週日；手動觸發會用掉當週的發送額度，試看請用下方的預覽指令
- **核心邏輯**：`portfolio_data_notify` 是「一事件一則」，本 DAG 每週把全部持股合成一次檢查：
  - 未來 14 天行事曆：除權息、法說會（只取 3 天內仍出現在 MOPS 快照的場次）、處置最後一天、月營收與季報法定期限。不含聯準會、物價指數等總經事件。
  - 每檔個股先列**反面**，再列支持與「和上次比」。只有長期測試過的條件才算正反面：法說會後、營收成長減速、營收離近一年高點的位置、淨值比偏貴但獲利撐不起來（證據見 [financial_services_adoption.md](./financial_services_adoption.md)）。是否列入、數字與截至日期都讀 `market_signal_revalidate_weekly` 的最新結果（`validated_condition_evaluation`）；停列的條件不再出現，也不會被說成「反面解除」；沒有驗證結果時一律不判讀。後三者以研究時的母體排名（20 日成交值中位數 5,000 萬以上），範圍外的持股明寫不判讀；缺資料、產業同業太少或金融股的營收，也逐檔寫出哪些條件不判讀，不會寫成「沒有命中」。
  - 處置／注意／內部人申報等列為**官方警示**；財報單季毛利率與營益率、同產業本益比／淨值比中位數、法人 5 日買賣超只當背景，不計分。
  - 季報數字先對帳（資產＝負債＋權益；季報營收與月營收累計差 2% 以內），對不起來就不判讀。金融保險業月營收含金融資產評價，不判讀。
- **發送保證**：同一個 ISO 週每一段只發一次（`portfolio_notification_record`），重試只補送失敗的段落；單次請求控制在 9,000 bytes 內。
- **目的地**：Discord `新聞即時通` + `crawler` DB 通知帳本與 `portfolio_notification_state`；失敗告警 → Discord `程式執行狀態`。
- **只看不送**：在 worker 容器的 `/opt/airflow/dags` 執行 `python portfolio_weekly_review.py --codes 2330,2454`，不寫入、不推播。

---

### 3.3 新聞、省錢、重磅輿情快訊、PTT 與 YouTube

#### `news_ch_collect_process`
- **檔案**：`dags/main_news_ch_collect.py`
- **狀態**：啟用
- **排程**：`30 0,2,4,6,8,10,15,21 * * *`（UTC → **08:30 / 10:30 / 12:30 / 14:30 / 16:30 / 18:30 / 23:30 / 05:30 TPE**）
- **核心邏輯**：抓取 `dags/news_ch/news_crawler/` 下 15+ 家中文新聞來源（Anue 鉅亨網、ChinaTimes 中時、CNA 中央社、ETtoday、iThome、LibertyTimes 自由時報、NewTalk 新頭殼、PTS 公視、SETN 三立、TheNewsLens 關鍵評論網、United 聯合報、TVBS、PanSci 泛科學、Reporter 報導者、EInfo 環境資訊中心等），過濾已存在網址並寫入資料庫。
- **目的地**：`news_ch.news`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：2026-12 稽核修復 3 個靜默格式漂移問題：
  1. **Reporter（報導者）**：原本 RSS 301 轉址至 `public.twreporter.org/rss/twreporter-rss.xml` 被主機白名單攔截。已新增 `_feed_host` 支援並維持文章主機白名單。
  2. **NewTalk（新頭殼）**：作者改版為 `<meta property="article:author">` 與 `.news-article-meta__author-link`。已補齊多層解析。
  3. **TVBS**：JSON-LD 移除 `keywords`。已補上 `<meta property="article:tag">` 去重回退。

#### `news_ch_notify`
- **檔案**：`dags/news_ch_notify.py`
- **狀態**：啟用
- **排程**：`30 1,4,6,10,14,22 * * *`（UTC → **09:30 / 12:30 / 14:30 / 18:30 / 22:30 / 06:30 TPE**）
- **核心邏輯**：從 `news_ch.news` 撈取近期未推播且符合關鍵字／分類條件的新聞摘要，推送至 Discord。
- **目的地**：Discord `新聞即時通`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `save_money_ch_collect_process`
- **檔案**：`dags/save_money_ch.py`
- **狀態**：啟用
- **排程**：`40 1,4,10 * * *`（UTC → **09:40 / 12:40 / 18:40 TPE**）
- **任務拓撲**：並行抓取 `PTT_SaveMoney`（Lifeismoney 省錢版）與 `TVBS_SaveMoney`（TVBS 優惠好康專題），去重寫入後推播新文章。
- **目的地**：`news_ch.save_money` + Discord 省錢好康頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：2026-12 稽核修復 `TVBS_SaveMoney` 舊 POST API 403 造成的長期 0 筆假通過，改解析 SSR 專題頁 `/topics/life/841` 的 `div.flex-row` 卡片，優先從 `news_ch.news` 補齊作者／時間並加上 JSON-LD fallback 與空表拋錯。

#### `breaking_news_alert`
- **檔案**：`dags/breaking_news_alert.py`（實作位於 `dags/breaking_news/`）
- **狀態**：啟用
- **排程**：`*/5 * * * *`（`Asia/Taipei` → **每 5 分鐘**）
- **核心邏輯**：掃描 10+ 個官方／通訊社／美國總統貼文 RSS（Fed、Truth Social、CNA 財經、WSJ、CNBC、BBC、Al Jazeera、Google News 等），依觸發類別與跨媒體印證計分、防重／限流後即時推播重大市場風險事件。
- **目的地**：`crawler.breaking_news_events` + Discord `新聞即時通`（可由 `BREAKING_NEWS_DISCORD_LABEL` 覆寫）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `breaking_news_reaction_settle`
- **檔案**：`dags/breaking_news_alert.py`
- **狀態**：啟用
- **排程**：`30 21 * * *`（`Asia/Taipei` → **每日 21:30 TPE**）
- **核心邏輯**：每日回填 `crawler.breaking_news_events` 中各警示事件後續的 TAIEX 日收盤報酬反應，對照全交易日基準線以長期校準評分門檻。
- **目的地**：更新 `crawler.breaking_news_events`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `ptt_collect_process`
- **檔案**：`dags/ptt_collect.py`
- **狀態**：啟用
- **排程**：`5 0,2,4,6,10,16 * * *`（UTC → **08:05 / 10:05 / 12:05 / 14:05 / 18:05 / 00:05 TPE**）
- **核心邏輯**：批次爬取指定 PTT 看板（Stock、Gossiping、Lifeismoney 等）最新文章與推噓文資訊。
- **目的地**：`crawler.ptt_article`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### `youtube_collect_process`
- **檔案**：`dags/youtube_collect.py`
- **狀態**：啟用
- **排程**：`25 1 * * *`（UTC → **每日 09:25 TPE**）
- **核心邏輯**：抓取追蹤 YouTube 頻道之最新影片中繼資料與觀看統計。
- **目的地**：`crawler.youtube_video`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

---

### 3.4 遊戲、信用卡與國定假日

#### `game_new_releases_collect`
- **檔案**：`dags/game_new_releases_collect.py`（實作位於 `dags/game/new_releases.py`）
- **狀態**：啟用
- **排程**：`0 7 * * *`（naive datetime = UTC → **實際為每日 15:00 TPE**；註：程式碼註解寫 `每天上午7點執行`，未計入 UTC+8 時差）
- **任務拓撲**：`fetch_new_releases_details` → `write_new_releases_to_sql` → `notify_new_releases`
- **核心邏輯**：使用 Selenium 抓取 Google Play 新上架遊戲、巴哈姆特 GNN 首頁與 4Gamers 新聞頁，依 `game_id` 與 `game_url` 去重寫入並推播新增項目。
- **目的地**：`game.new_releases`、`game.new_releases_tmp` + Discord 新上架遊戲頻道（註：`crawler.new_releases_tmp` 為早期殘留空表，現行皆寫入 `game` DB）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：2026-12 稽核修復巴哈 GNN / 4Gamers 改版解析、Google Play 繁中 alt 雜訊、來源吞錯假通過，以及無新遊戲未清空 `_tmp` 與 `log_record.success=0` 等問題。

#### `game_pre_registration_collect`
- **檔案**：`dags/game_pre_registration_collect.py`（實作位於 `dags/game/pre_registration.py`）
- **狀態**：啟用
- **排程**：`0 9 * * *`（naive datetime = UTC → **實際為每日 17:00 TPE**）
- **任務拓撲**：`fetch_game_details` → `write_to_sql` → `notify_new_games`
- **核心邏輯**：使用 Selenium 抓取 Google Play 事前登錄與 QooApp 事前登錄新聞，去重寫入並推播新項目。
- **目的地**：`game.pre_registration`、`game.pre_registration_tmp` + Discord 事前登錄遊戲頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：2026-12 稽核修復 Google Play 繁中標題清理、移除靜默 `except: return []` 假通過、設定 `log_record.success = 1` 並停止在通知失敗時吞錯。

#### `game_knowledge_collect`
- **檔案**：`dags/game_knowledge_collect.py`（實作位於 `dags/game/knowledge_*.py`）
- **狀態**：啟用
- **排程**：`0 * * * *`（`Asia/Taipei` → **每小時整點**）
- **核心邏輯**：以合規節流預算（每次 ≤50 請求、間隔 5 秒）增量蒐集已授權之巴哈姆特哈啦區遊戲攻略與討論，寫入知識庫資料表與視圖。
- **目的地**：`game` DB（`game_knowledge_*` 資料表）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（已支援中斷後重試、全刪除樓層頁防誤判，以及文章或分頁 404/410 時略過不中斷）。

#### `money101_collect`
- **檔案**：`dags/money101.py`（實作位於 `dags/credit_cards/money101_crawler.py`）
- **狀態**：啟用
- **排程**：`0 18 */3 * *`（naive datetime = UTC → **實際為每 3 日 02:00 TPE**；註：程式碼註解寫 `每天上午9點執行`，已過時）
- **任務拓撲**：`fetch_card_data` → `write_to_sql` → `notify_new_cards`
- **核心邏輯**：使用 Selenium 抓取 Money101 全台信用卡比較頁，解析回饋比例、首刷禮、優惠詳情與申請連結。
- **目的地**：`crawler.money101_cards`（及 `_tmp`）+ Discord Money101 頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：2026-12 稽核改寫解析器對接新版 `div[data-component="product-card"]`，補全 `urljoin`、空欄位／0 卡片 fail-fast 與 `log_record.success = 1`。

#### `taiwan_holiday_collect_process`
- **檔案**：`dags/collect_holiday_info.py`
- **狀態**：啟用
- **排程**：`0 1 18,1 * *`（UTC → **每月 1 日與 18 日 09:00 TPE**）
- **核心邏輯**：從中華民國政府行政機關辦公日曆表抓取年度國定假日與補班日，採交易式替換並保護既有紀錄（失敗自動回滾），供所有台股與訊號 DAG 判斷休市（註：表中含週六補班日 `isholiday='否'`，因台股週六本就不開盤，`is_taiwan_stock_market_closed` 僅查日期存在屬刻意設計）。
- **目的地**：`holiday.taiwan`；失敗告警 → Discord `程式執行狀態`。

---

### 3.5 已暫停／除役 DAG

| `dag_id` | 檔案 | 排程 | 目的地 | 暫停原因與現況稽核 |
|---|---|---|---|---|
| `django_bug_notify` | `dags/django_bug_notify.py` | 依設定（暫停） | 讀 `logs.log` (`notify=0`) → Discord `程式bug權杖` | 配合外部 Django 專案使用，目前未啟用 |
| `figurine_notification` | `dags/figurine_notify.py` | 暫停（自 2023-08-03） | Discord 公仔通知 | Shopee API 已改版（`KeyError('data')`）且呼叫缺少 `session` 參數，已棄用 |
| `google_daily_trend` | `dags/google_trend.py` | 暫停（自 2025-02-25） | `google.daily_trend` | Google 已下線舊版 `/trends/api/dailytrends`；若未來重啟需改接官方 RSS `https://trends.google.com/trending/rss?geo=TW` |
| `google_daily_trend_notify` | `dags/google_trend_notify.py` | 暫停 | 讀 `google.daily_trend` → Discord | 隨上游暫停；另存在 0 或 1 筆時 SQL `IN ()` / `IN (1,)` 語法缺陷，重啟前須改參數化查詢 |
| `mojim_song_collection` | `dags/song.py` | 暫停（自 2024-06-16） | 歌詞資料表 | 魔鏡歌詞網 (`mojim.com`) 已於 2024 年 7 月永久關站，應保留停用或移除 |

> 另備註：Airflow Postgres 中繼資料庫仍保留 1 筆已標記 `is_active=f` 的舊名紀錄 `stock_major_holder_refresh_process`（已更名為 `stock_major_holder_monday_refresh_process`）。

---

## 4. 2026-12 網頁格式漂移、靜默假通過與目的地稽核修復紀錄

| 影響 DAG / 模組 | 原先問題（假通過／漂移／目的地錯誤） | 修復方式與驗證結果 |
|---|---|---|
| `news_ch_collect_process`<br>`dags/news_ch/news_crawler/rss_sources.py` | **報導者自 2026-10-26 停更**：原 RSS 301 轉址至 `public.twreporter.org`，被主機白名單擋下且吞錯 | 支援 `_feed_host` 並更新為 `public.twreporter.org/rss/twreporter-rss.xml`，維持文章 `www.twreporter.org` 白名單；實測抓得 10 篇完整內文 |
| `news_ch_collect_process`<br>`dags/news_ch/news_crawler/newtalk.py` | **614/614 篇作者為空**：網站改版至 meta / JSON-LD / `.news-article-meta__author-link` | 依序解析 meta → JSON-LD → 新版 DOM（優先 `.news-article-meta__author-link`）；實測正確提取作者 |
| `news_ch_collect_process`<br>`dags/news_ch/news_crawler/tvbs.py` | **687/687 篇關鍵字為空**：JSON-LD 移除 `keywords` | 新增 `<meta property="article:tag">` 去重回退；實測多篇皆正常回傳關鍵字 |
| `save_money_ch_collect_process`<br>`dags/news_ch/news_crawler/tvbs_save_money.py`、`save_money.py` | **TVBS 優惠好康停更滿 1 年（自 2025-12-09）**：舊 POST API 403 且專題頁改版，原程式回空表假通過 | 改抓 SSR `/topics/life/841` 的 `div.flex-row` 單文卡片（排除側邊欄熱門文），參數化 SQL 補作者／時間並加上 JSON-LD fallback 與空表拋錯；實測抓得 16/16 篇不重複優惠文 |
| `source_extension_collect_after_close`<br>`dags/source_extension/adapters.py` | **上市注意股歷史 0 筆（43 次假通過）**：OpenAPI 端點恆回傳空白哨兵列，導致 `market_signal_notify` 缺少上市注意股風險資料 | 改接 TWSE 官方 RWD JSON 端點並驗證欄位結構；實測 2026-12-09 正規化 9 筆 |
| `money101_collect`<br>`dags/credit_cards/money101_crawler.py` | **Money101 改版寫入空欄位且 `success=0`**：Strategy 1 找 0 張，降級寫入 `rewards='{}'`、空首刷禮、相對 URL | 重寫解析器對接 `div[data-component="product-card"]`，補全 `urljoin`、空結果拋錯與 `log_record.success=1`；實測 69/69 張完整解析 |
| `game_new_releases_collect`<br>`dags/game/new_releases.py` | **巴哈 GNN 誤抓 Google News 連結、4Gamers 抓成「遊戲資訊」、無新資料重推舊表、3 來源吞錯、`success=0`** | 鎖定 `div.GN-lbox2B` 與 `h1.GN-lbox2D`、4Gamers 鎖定 `li a[href*="/news/detail/"]` + `<h3>`、清理 Google Play 繁中 alt、移除 `except: return []`、無新遊戲也清空 `_tmp` 並設 `success=1`；實測 GP 39 / 巴哈 30 / 4Gamers 25 筆全數正確 |
| `game_pre_registration_collect`<br>`dags/game/pre_registration.py` | **Google Play 標題含雜訊、吞錯假通過、`success=0`** | 補齊標題清理、移除靜默 `except: return []`、設定 `success=1` 並停止吞掉通知例外；實測 GP 60 / QooApp 10 筆 |
| `stock_collect_everyday_process`、`stock_margin_trade_daily_process`、`stock_collect_weekday_process`<br>`dags/stock/collect_logic.py`、`earning_call_notify.py`、`basic_stock_collect_weekday.py` | 個股成交／融資融券空結果未報錯；法說會改版吞掉 `ValueError`；週六 DAG 非星期六分支未接線 | 補齊空資料 `RuntimeError`、法說會僅在「查無資料」時回空表、接上 `stock_is_weekend_ornot_process >> stock_done` 分支 |
| `market_signal_notify`<br>`dags/source_extension/digest_context.py` | **「營收年增顯著減速」風險提示從未出現**：SQL 內的 `` `去年同月增減(%)` `` 未跳脫 `%`，pymysql 每次都拋 `ValueError`，又只記在 DEBUG | 改為 `%%`，查詢失敗改記 WARNING；同時排除金融保險業（月營收含金融資產評價，年增率沒有意義）。2026-12-22 對 1,957 檔唯讀實測，157 檔符合條件、金融股 0 檔。該提示只附註在已命中規則的個股下方，不影響選股 |
| `taiwan_holiday_collect_process`<br>`dags/collect_holiday_info.py` | **目的地不一致**：失敗告警寄到 `程式bug權杖` 而非其他 Airflow DAG 統一的 `程式執行狀態` | 統一改為 `程式執行狀態` |
| `source_extension_collect_*`<br>`dags/source_extension/registry.py` | **`source_records.updated_at` 每次輪詢都被改寫**：upsert 開頭已判斷內容有沒有變，結尾又無條件覆寫一次，沒變的列也像剛更新 | 移除結尾的覆寫；`updated_at` 只在內容改變時前進，`observed_at` 仍記錄最近一次看到的時間。既有列不回填 |
