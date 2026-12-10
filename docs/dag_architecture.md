# DataFlow Airflow DAG 全域架構與深度解析

本文件盤點 `dags/` 下全部 **28 個 DAG 檔案、33 支作用中 DAG（28 支啟用 + 5 支暫停）**（另有 1 筆已更名除役的歷史中繼資料 `stock_major_holder_refresh_process`），涵蓋系統資料流架構圖、各域子架構圖、每支 DAG 的排程（原始 Cron 與實際台北時間）、任務拓撲、外部來源、寫入目的地（MySQL / Discord / 下游 Trigger）及網頁格式漂移／假通過稽核紀錄。

> **時區注意事項**：Airflow 預設時區為 UTC。凡以 `pendulum.datetime(..., tz="Asia/Taipei")` 或 `CronTriggerTimetable(..., timezone="Asia/Taipei")` 定義者直接依台北時間執行；凡以 naive `datetime.datetime(...)` 定義者皆為 **UTC**（下表已全數換算為實際 Asia/Taipei 執行時間，並標註與程式碼註解不一致處）。

---

## 1. 全域資料流架構圖

```mermaid
flowchart LR
    subgraph EXT["外部資料來源 External Sources"]
        E_STOCK["TWSE / TPEx / MOPS / Goodinfo / Yahoo Finance / 神秘金字塔 / 集保"]
        E_EXT["69 個官方來源 (TWSE/TPEx/MOPS/TAIFEX/CBC/CFTC/FRED/OpenAPI)"]
        E_NEWS["15 家中文新聞站 + 11 個國際財經與官方 RSS + PTT + YouTube"]
        E_LIFE["Google Play / 巴哈姆特 GNN 與哈啦區 / 4Gamers / QooApp / Money101 / 政府行事曆"]
    end

    subgraph AIRFLOW["Apache Airflow 2.10.5 排程編排層 (28 Active + 5 Paused)"]
        D_STOCK["台股傳統蒐集與計算 (7 Active DAGs)"]
        D_EXT["官方擴展蒐集 source_extension (5 Active DAGs)"]
        D_SIG["訊號推播與週驗證 (3 Active DAGs)"]
        D_NEWS["新聞 / 省錢 / 重磅快訊 / 社群 (6 Active DAGs)"]
        D_LIFE["遊戲 / 信用卡 / 假日 (5 Active DAGs)"]
        D_PAUSED["已暫停遺留 DAG (5 Paused DAGs)"]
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
    DAG_ANOTHER["another_stock_calculate_everyday_process\n週二至六 06:00 TPE"]
    DAG_WK_COL["stock_collect_weekday_process\n週六 09:00 TPE"]
    DAG_WK_CAL["stock_calculate_weekday_process\n被動 Trigger"]
    DAG_HOLDER["stock_major_holder_monday_refresh_process\n每日 09/15/21 TPE (僅週一有效)"]
    DAG_GEO["stock_calculate_everyday_process\n手動觸發 (地緣券商舊版)"]

    T_CODE[("全證券代碼相關資料表")]
    T_DEAL[("個股成交資訊")]
    T_INST[("三大法人買賣")]
    T_BROKER[("券商進出總表 / 分點進出")]
    T_IND[("個股基本指標 / 當沖資訊")]
    T_MARGIN[("融資融券")]
    T_HOLDER[("大戶比 / 大戶比異常")]
    T_REV[("月營收 / 月營收異常")]
    T_EC[("法說會")]
    T_INTL[("國際股市")]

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
    DAG_ANOTHER --> T_IND

    DAG_WK_COL --> T_HOLDER
    DAG_WK_COL --> T_MARGIN
    DAG_WK_COL --> T_REV
    DAG_WK_COL --> T_EC
    DAG_WK_COL -- "TriggerDagRun" --> DAG_WK_CAL

    T_HOLDER --> DAG_WK_CAL
    T_REV --> DAG_WK_CAL
    DAG_WK_CAL --> T_HOLDER
    DAG_WK_CAL --> T_REV
    DAG_WK_CAL --> DC_S["Discord 股市相關頻道"]

    DAG_HOLDER --> T_HOLDER
    T_BROKER --> DAG_GEO
```

### 2.2 官方擴展來源 (`source_extension`) × 市場訊號 × 持股通知

```mermaid
flowchart LR
    subgraph COLLECT["source_extension 5 條蒐集 DAG (69 個啟用來源)"]
        SE_DAILY["source_extension_collect_process\n每日 04:00 TPE (daily_morning)"]
        SE_CLOSE["source_extension_collect_after_close\n週一至五 20:00 TPE (daily_after_close)"]
        SE_INTRA["source_extension_collect_intraday\n週一至五 07-22 每15分 TPE (intraday)"]
        SE_WKEND["source_extension_collect_weekend\n週六日 08:00 TPE (weekend)"]
        SE_MONTH["source_extension_collect_monthly\n每月25日 04:00 TPE (monthly)"]
    end

    subgraph TABLES["crawler DB 擴展資料表"]
        SR[("source_records\n正規化官方紀錄")]
        SRL[("source_collection_runs /\nsource_registry / source_audit")]
        SIG_T[("market_signal_events /\nmarket_signal_runs /\nmarket_signal_rule_audit")]
    end

    subgraph DOWN["下游分析、推播與週驗證"]
        MSN["market_signal_notify\n被動 Trigger (盤後/盤中/週末)"]
        PDN["portfolio_data_notify\n被動 Trigger (晨間/盤中)"]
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

    SR --> REVAL
    STOCK_DB --> REVAL
    REVAL --> SIG_T
```

### 2.3 中文新聞、省錢情報、重磅輿情快訊、PTT 與 YouTube

```mermaid
flowchart TD
    NEWS_DAG["news_ch_collect_process\n每日 8 次 (15 家新聞來源)"]
    NEWS_NOTIFY["news_ch_notify\n每日 6 次"]
    SAVE_DAG["save_money_ch_collect_process\n每日 3 次 (PTT 省錢版 + TVBS 優惠)"]
    BRK_DAG["breaking_news_alert\n每 5 分鐘 TPE (11 個國際/官方 RSS)"]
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
    G_KNOW["game_knowledge_collect\n每 10 分鐘 TPE\n(巴哈哈啦區授權攻略)"]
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

## 3. 全 33 支 DAG 深度逐一解析

### 3.1 台股傳統蒐集與運算（8 支啟用 DAG）

#### 1. `stock_collect_everyday_process`
- **檔案**：`dags/basic_stock_collect_everyday.py`
- **狀態**：啟用（Unpaused）
- **排程**：`10 8 * * 1-5`（naive datetime = UTC → **週一至週五 16:10 TPE**）
- **任務拓撲**：
  `is_taiwan_stock_close`（Branch）
  - 休市 → `stock_collect_process_is_done`
  - 開市 → `stock_all_code_info_collect` → `stock_three_institutional_collect` → 並行（`stock_all_code_daily_deal_info_twse_collect`、`stock_all_code_daily_deal_info_tpex_collect`、`stock_twse_broker_inout_collect`、`stock_tpex_broker_inout_trigger_insert`、`stock_index_collect`、`stock_day_trading_collect`）→ `stock_collect_process_is_done`
- **核心邏輯**：
  - 依 `holiday.taiwan` 與 `BACKFILL_DATE` 判斷是否開盤。
  - 先更新上市櫃股票代碼總表 (`全證券代碼相關資料表`) 與三大法人買賣超 (`三大法人買賣`)，後續任務以資料庫最新三大法人日期作為 `really_date`。
  - 上市券商分點採 TWSE `bsr` 搭配本地 Keras CNN 驗證碼辨識；上櫃券商分點因防爬限制寫入 `券商進出_trigger` 供外部腳本觸發。
- **目的地**：`stock` DB（`全證券代碼相關資料表`、`三大法人買賣`、`個股成交資訊`、`券商進出總表`、`券商分點進出`、`券商進出_trigger`、`個股基本指標`、`當沖資訊`）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（2026-12-09 覆蓋率完整）；本次為 `StockAllCodeDailyDealInfoCollectProcess.save()` 補上空結果 `RuntimeError` 防呆，防止全站請求失敗時假通過。

#### 2. `stock_margin_trade_daily_process`
- **檔案**：`dags/stock_margin_daily.py`
- **狀態**：啟用
- **排程**：`30 21 * * 1-5`（`Asia/Taipei` → **週一至週五 21:30 TPE**）
- **任務拓撲**：`is_taiwan_stock_close` →（開市）`stock_margin_trade_daily_collect` → `stock_margin_daily_done`
- **核心邏輯**：透過 TWSE / TPEx 官方端點蒐集當日上市櫃融資融券餘額與變化（獨立於週六總回補任務，確保盤後籌碼即時入庫）。
- **目的地**：`stock.融資融券`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康；已於父類 `StockMarginTradeCollectProcess.save()` 補上空資料拋錯保護。

#### 3. `stock_international_stock_process`
- **檔案**：`dags/international_stock.py`
- **狀態**：啟用
- **排程**：`20 22 * * 0-5`（UTC → **週一至週六 06:20 TPE**，美股收盤後）
- **任務拓撲**：`international_stock_collect`（單一任務）
- **核心邏輯**：呼叫 Yahoo Finance 抓取主要美股指數與關鍵個股（S&P500、NASDAQ、費半、台積電 ADR 等）日線行情。
- **目的地**：`stock.國際股市`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（最新交易日持續寫入）。

#### 4. `another_stock_calculate_everyday_process`
- **檔案**：`dags/another_stock_collect_everyday.py`
- **狀態**：啟用
- **排程**：`0 22 * * 1-5`（UTC → **週二至週六 06:00 TPE**）
- **任務拓撲**：`is_taiwan_stock_close` → `stock_day_trading_collect` / 衍生指標計算任務 → 完成
- **核心邏輯**：盤後衍生指標與輔助統計更新，依 `holiday.taiwan` 檢查開盤日。
- **目的地**：`stock` DB 相關衍生資料表；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康，目的地符合 repo 邏輯。

#### 5. `stock_collect_weekday_process`
- **檔案**：`dags/basic_stock_collect_weekday.py`
- **狀態**：啟用
- **排程**：`0 1 * * 6`（UTC → **週六 09:00 TPE**）
- **任務拓撲**：
  `is_weekend_ornot`（Branch）
  - 非星期六 → `stock_collect_process_is_done`（本次補齊斷線分支）
  - 星期六 → 並行（`stock_major_holder_collect`、`stock_margin_trade_collect`、`stock_month_revenue_collect`）→ `earning_call_collect` → `calculate_trigger_weekday_dagrun`（觸發 `stock_calculate_weekday_process`）
- **核心邏輯**：
  - `stock_major_holder_collect`：神秘金字塔／集保千張大戶持股比例。
  - `stock_margin_trade_collect`：全市場融資融券週檢核補齊。
  - `stock_month_revenue_collect`：TWSE / TPEx OpenAPI 批次月營收（已於 2025 取代失效的逐檔 MOPS 爬蟲）。
  - `earning_call_collect`：透過 AWS Lambda 代理查 MOPS 法說會行事曆（**備註：查詢參數 `TYPEK='sii'`，僅涵蓋上市，不含上櫃**）。
- **目的地**：`stock` DB（`大戶比`、`融資融券`、`月營收`、`法說會`）+ Trigger `stock_calculate_weekday_process`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：修復兩處問題：(1) 原本 `stock_is_weekend_ornot_process >> stock_done` 孤立分支未接線；(2) `earning_call_notify.py` 原本吞掉所有 `ValueError` 回傳空表，已改為僅在 HTML 出現「查無符合條件資料」時回空表，改版則拋出 `ValueError`。

#### 6. `stock_calculate_weekday_process`
- **檔案**：`dags/basic_stock_calculate_weekday.py`
- **狀態**：啟用
- **排程**：`None`（由 `stock_collect_weekday_process` 透過 `TriggerDagRunOperator` 觸發）
- **任務拓撲**：大戶比異動分析、月營收加速／創高計算、法說會提醒推播。
- **目的地**：`stock` DB 週計算結果表 + Discord 股市通知頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：與上游 Trigger 目標名稱一致，邏輯正常。

#### 7. `stock_major_holder_monday_refresh_process`
- **檔案**：`dags/stock_major_holder_refresh.py`
- **狀態**：啟用（註：Postgres 中仍留有舊名 `stock_major_holder_refresh_process` 的 `is_active=f` 歷史紀錄）
- **排程**：`0 9,15,21 * * *`（`Asia/Taipei` → **每日 09:00 / 15:00 / 21:00 TPE**，內部以週一與最新集保日期條件決定是否重抓）
- **核心邏輯**：補抓週末延遲公告的集保大戶比資料，確保週一開盤前後大戶比已更新至最新一週。
- **目的地**：`stock.大戶比`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### 8. `stock_calculate_everyday_process`
- **檔案**：`dags/basic_stock_calculate_everyday.py`
- **狀態**：啟用（但排程為 `None`，僅手動執行）
- **排程**：`None`
- **核心邏輯**：早期地緣券商距離與每日分點異動計算（搭配 Google Maps 距離資料）。
- **目的地**：`stock` DB 計算表與 Discord 股市通知。
- **稽核結果**：定位為手動遺留計算管線，未自動排程。

---

### 3.2 官方擴展來源、市場訊號與持股通知（8 支啟用 DAG）

#### 9–13. `source_extension` 五條分頻蒐集 DAG（共用工廠 `dags/source_extension/dag.py`）
所有 5 條 DAG 皆採用 `Asia/Taipei` 時區，依 `dags/source_extension/registry.py` 中 69 個啟用來源的 `schedule_tier` 分流執行，透過 `adapters.py` 驗證 HTTP/JSON/CSV 契約後寫入 `crawler.source_records`、`crawler.source_collection_runs`、`crawler.source_registry`：

| # | `dag_id` | 排程 (`Asia/Taipei`) | `schedule_tier` | 下游 Trigger |
|---|---|---|---|---|
| 9 | `source_extension_collect_process` | `0 4 * * *`（每日 04:00） | `daily_morning` | `portfolio_data_notify` |
| 10 | `source_extension_collect_after_close` | `0 20 * * 1-5`（週一至五 20:00） | `daily_after_close` | `market_signal_notify` |
| 11 | `source_extension_collect_intraday` | `*/15 7-22 * * 1-5`（週一至五 07–22 每 15 分） | `intraday` | `market_signal_notify`、`portfolio_data_notify` |
| 12 | `source_extension_collect_weekend` | `0 8 * * 6,0`（週六日 08:00） | `weekend` | `market_signal_notify` |
| 13 | `source_extension_collect_monthly` | `0 4 25 * *`（每月 25 日 04:00） | `monthly` | 無 |

- **目的地**：`crawler` DB（`source_records`、`source_collection_runs`、`source_registry`、`source_audit`）+ 上表 Downstream `TriggerDagRunOperator`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：68/69 來源正常落地；**發現並修復 1 個嚴重長期假通過 Bug**：`twse_trading_attention_daily`（上市注意股）原端點 `openapi.twse.com.tw/v1/announcement/notice` 長期僅回傳空白哨兵列 `{"Number":"0","Code":""}`，導致連續 43 次顯示綠燈卻 **歷史總筆數 = 0**，造成上市股在 `market_signal_notify` 缺乏注意股風險標記。已改接官方 RWD JSON `https://www.twse.com.tw/rwd/zh/announcement/notice?response=json` 並加上欄位結構驗證（實測 2026-12-09 成功解析 9 筆）。

#### 14. `market_signal_notify`
- **檔案**：`dags/market_signal_notify.py`
- **狀態**：啟用
- **排程**：`None`（由 `source_extension_collect_after_close`、`intraday`、`weekend` 觸發）
- **核心邏輯**：結合 `crawler.source_records` 與 `stock` DB 歷史行情／法人／營收／大戶比，依 `signal_rules.py` 與 `rule_lifecycle.py` 產出通過統計驗證的候選訊號、風險警示（含注意股／處置股）與去重規則，寫入帳本後推播 Discord。
- **目的地**：`crawler` DB（`market_signal_events`、`market_signal_runs`、`market_signal_rule_audit`）+ Discord 股市訊號頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康，邏輯與目的地完全一致。

#### 15. `market_signal_revalidate_weekly`
- **檔案**：`dags/market_signal_revalidate_weekly.py`
- **狀態**：啟用
- **排程**：`0 9 * * 6`（`Asia/Taipei` → **週六 09:00 TPE**）
- **核心邏輯**：每週回測並重新驗證所有訊號規則的樣本外勝率、期望值與生效狀態（自動升降級規則生命週期），結算已觸發訊號的後續報酬表現。
- **目的地**：`crawler` DB（`market_signal_rule_audit`、`market_signal_outcomes` 等）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### 16. `portfolio_data_notify`
- **檔案**：`dags/portfolio_data_notify.py`
- **狀態**：啟用
- **排程**：`None`（由 `source_extension_collect_process` 與 `source_extension_collect_intraday` 觸發）
- **核心邏輯**：依據使用者持股清單，彙整最新公司重大訊息、營收、法說會、除權息、融資券與法人籌碼變動，推播個人化持股提醒。
- **目的地**：Discord 持股通知頻道 + `crawler` DB 追蹤狀態；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

---

### 3.3 新聞、省錢、重磅輿情快訊、PTT 與 YouTube（7 支啟用 DAG）

#### 17. `news_ch_collect_process`
- **檔案**：`dags/main_news_ch_collect.py`
- **狀態**：啟用
- **排程**：`30 0,2,4,6,8,10,15,21 * * *`（UTC → **08:30 / 10:30 / 12:30 / 14:30 / 16:30 / 18:30 / 23:30 / 05:30 TPE**）
- **核心邏輯**：並行抓取 15 個中文新聞模組（`dags/news_ch/news_crawler/`：Anue 鉅亨、CNA 中央社、CTEE 工商時報、ETtoday、Liberty 自由、MoneyDJ、NewTalk 新頭殼、Reporter 報導者、Storm 風傳媒、TechNews 科技新報、TVBS、UDN 聯合、Yahoo 奇摩、經濟日報等），過濾已存在網址並寫入資料庫。
- **目的地**：`news_ch.news`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：發現並修復 3 個靜默格式漂移 Bug：
  1. **Reporter（報導者）**：自 2026-10-26 起完全停更（`www.twreporter.org/a/rss2.xml` 301 轉址至 `public.twreporter.org/rss/twreporter-rss.xml`，被 `safe_publisher_get` 主機白名單攔截並吞錯）。已新增 `_feed_host` 支援並維持文章主機白名單。
  2. **NewTalk（新頭殼）**：614/614 篇 `author` 全空（改版為 `<meta property="article:author">` 與 `.news-article-meta__author-link`）。已修復多層解析。
  3. **TVBS**：687/687 篇 `keyword` 全空（JSON-LD 移除 `keywords`）。已補上 `<meta property="article:tag">` 去重回退。

#### 18. `news_ch_notify`
- **檔案**：`dags/news_ch_notify.py`
- **狀態**：啟用
- **排程**：`30 1,4,6,10,14,22 * * *`（UTC → **09:30 / 12:30 / 14:30 / 18:30 / 22:30 / 06:30 TPE**）
- **核心邏輯**：從 `news_ch.news` 撈取近期未推播且符合關鍵字／分類條件的新聞摘要，推送至 Discord。
- **目的地**：Discord `新聞即時通`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### 19. `save_money_ch_collect_process`
- **檔案**：`dags/save_money_ch.py`
- **狀態**：啟用
- **排程**：`40 1,4,10 * * *`（UTC → **09:40 / 12:40 / 18:40 TPE**）
- **任務拓撲**：並行抓取 `PTT_SaveMoney`（Lifeismoney 省錢版）與 `TVBS_SaveMoney`（TVBS 優惠好康專題），去重寫入後推播新文章。
- **目的地**：`news_ch.save_money` + Discord 省錢好康頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：**發現並修復長達一年的靜默假通過 Bug**：`TVBS_SaveMoney` 自 2025-12-09 起舊 API `POST /pack/packdetail/841/1` 回傳 403 且專題頁移除 JSON-LD `itemListElement`，原程式吃掉錯誤回傳空 DataFrame，整整一年綠燈 0 筆。已重寫為解析 SSR 專題頁 `/topics/life/841` 的 `div.flex-row` 卡片（排除側邊欄星座熱門文），優先從 `news_ch.news` 補齊作者／時間（參數化 SQL 並於 `finally` 關連線），未命中時 fallback 抓文章 JSON-LD，且任何來源回傳空表即拋錯拒絕假通過。

#### 20. `breaking_news_alert`
- **檔案**：`dags/breaking_news_alert.py`（實作位於 `dags/breaking_news/`）
- **狀態**：啟用
- **排程**：`*/5 * * * *`（`Asia/Taipei` → **每 5 分鐘**）
- **核心邏輯**：掃描 11 個官方／通訊社／美國總統貼文 RSS（Fed、Truth Social、CNA 財經、WSJ、CNBC、BBC、Al Jazeera、Google News 等），依觸發類別與跨媒體印證計分、防重／限流後即時推播重大市場風險事件。
- **目的地**：`crawler.breaking_news_events` + Discord `新聞即時通`（可由 `BREAKING_NEWS_DISCORD_LABEL` 覆寫）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（11/11 來源於 2026-12-09/10 均有正常落地紀錄）。

#### 21. `breaking_news_reaction_settle`
- **檔案**：`dags/breaking_news_alert.py`
- **狀態**：啟用
- **排程**：`30 21 * * *`（`Asia/Taipei` → **每日 21:30 TPE**）
- **核心邏輯**：每日回填 `crawler.breaking_news_events` 中各警示事件後續的 TAIEX 日收盤報酬反應，對照全交易日基準線以長期校準評分門檻。
- **目的地**：更新 `crawler.breaking_news_events`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康。

#### 22. `ptt_collect_process`
- **檔案**：`dags/ptt_collect.py`
- **狀態**：啟用
- **排程**：`5 0,2,4,6,10,16 * * *`（UTC → **08:05 / 10:05 / 12:05 / 14:05 / 18:05 / 00:05 TPE**）
- **核心邏輯**：批次爬取指定 PTT 看板（Stock、Gossiping、Lifeismoney 等）最新文章與推噓文資訊。
- **目的地**：`crawler.ptt_article`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（最新文章持續更新）。

#### 23. `youtube_collect_process`
- **檔案**：`dags/youtube_collect.py`
- **狀態**：啟用
- **排程**：`25 1 * * *`（UTC → **每日 09:25 TPE**）
- **核心邏輯**：抓取追蹤 YouTube 頻道之最新影片中繼資料與觀看統計。
- **目的地**：`crawler.youtube_video`；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（最新影片持續更新）。

---

### 3.4 遊戲、信用卡與國定假日（5 支啟用 DAG）

#### 24. `game_new_releases_collect`
- **檔案**：`dags/game_new_releases_collect.py`（實作位於 `dags/game/new_releases.py`）
- **狀態**：啟用
- **排程**：`0 7 * * *`（naive datetime = UTC → **實際為每日 15:00 TPE**；註：程式碼註解寫「每天上午7點執行」未計入 UTC+8 時差）
- **任務拓撲**：`fetch_new_releases_details` → `write_new_releases_to_sql` → `notify_new_releases`
- **核心邏輯**：使用 Selenium 抓取 Google Play 新上架遊戲、巴哈姆特 GNN 首頁與 4Gamers 新聞頁，依 `game_id` 與 `game_url` 去重寫入並推播新增項目。
- **目的地**：`game.new_releases`、`game.new_releases_tmp` + Discord 新上架遊戲頻道（註：`crawler.new_releases_tmp` 為早期殘留空表，現行皆正確寫入 `game` DB）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：**發現並修復 5 項靜默錯誤**：
  1. 巴哈姆特 GNN 舊選擇器 `GN-lbox3B` 失效（0 筆），回退抓 201 個 `GN-lbox*` div 時誤抓外層 Google News 連結（`bahamut_source?q=gamer.com.tw`）。已改為精準解析 `div.GN-lbox2B` + `h1.GN-lbox2D a[href*="detail.php?sn="]`。
  2. 4Gamers 改版後誤抓分類標籤 `<span>遊戲資訊</span>` 與作者頭像。已改抓 `li a[href*="/news/detail/"]` 內之 `<h3>` 與非頭像封面圖。
  3. Google Play 繁中 alt 帶有 `「...」圖示圖片` 雜訊，已加入 `clean_google_play_title` 清理。
  4. 三個來源原本皆有 `except Exception: return []` 假通過；已改為任一來源失敗或 0 筆即拋出 `RuntimeError`。
  5. 當無新遊戲時原本跳過覆寫 `new_releases_tmp`（導致隔日重覆推播舊清單）且 `log_record.success` 永遠為 `0`；均已修正。

#### 25. `game_pre_registration_collect`
- **檔案**：`dags/game_pre_registration_collect.py`（實作位於 `dags/game/pre_registration.py`）
- **狀態**：啟用
- **排程**：`0 9 * * *`（naive datetime = UTC → **實際為每日 17:00 TPE**）
- **任務拓撲**：`fetch_game_details` → `write_to_sql` → `notify_new_games`
- **核心邏輯**：使用 Selenium 抓取 Google Play 事前登錄與 QooApp 事前登錄新聞，去重寫入並推播新項目。
- **目的地**：`game.pre_registration`、`game.pre_registration_tmp` + Discord 事前登錄遊戲頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：修復 Google Play 繁中標題清理、移除靜默 `except: return []` 假通過、設定 `log_record.success = 1` 並停止在通知失敗時靜默吞錯。

#### 26. `game_knowledge_collect`
- **檔案**：`dags/game_knowledge_collect.py`（實作位於 `dags/game/knowledge_*.py`）
- **狀態**：啟用
- **排程**：`*/10 * * * *`（`Asia/Taipei` → **每 10 分鐘**）
- **核心邏輯**：以合規節流預算（每次 ≤50 請求、間隔 5 秒）增量蒐集已授權之巴哈姆特哈啦區遊戲攻略與討論，寫入知識庫資料表與視圖。
- **目的地**：`game` DB（`game_knowledge_*` 資料表）；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：健康（持續增量掃描）。

#### 27. `money101_collect`
- **檔案**：`dags/money101.py`（實作位於 `dags/credit_cards/money101_crawler.py`）
- **狀態**：啟用
- **排程**：`0 18 */3 * *`（naive datetime = UTC → **實際為每 3 日 02:00 TPE**；註：程式碼註解寫「每天上午9點執行」已過時）
- **任務拓撲**：`fetch_card_data` → `write_to_sql` → `notify_new_cards`
- **核心邏輯**：使用 Selenium 抓取 Money101 全台信用卡比較頁，解析回饋比例、首刷禮、優惠詳情與申請連結。
- **目的地**：`crawler.money101_cards`（及 `_tmp`）+ Discord Money101 頻道；失敗告警 → Discord `程式執行狀態`。
- **稽核結果**：**發現並修復網站全面改版造成的假通過**：原本 Strategy 1（`data-module-id="results-page-product-card"`）回傳 0 張，降級至 Strategy 2 後寫入全空的 `rewards='{}'`、`signup_bonus=''`、`detail_info=''` 與相對路徑 `apply_url`，且 `log_record.success` 永遠為 `0`。已重寫解析器鎖定新版 `div[data-component="product-card"]`（實測 69/69 張皆具完整 `rewards`、`detail_info` 與完整 `apply_url`，43 張含首刷禮），並加上空欄位／0 卡片 fail-fast 與 `success = 1`。

#### 28. `taiwan_holiday_collect_process`
- **檔案**：`dags/collect_holiday_info.py`
- **狀態**：啟用
- **排程**：`0 1 18,1 * *`（UTC → **每月 1 日與 18 日 09:00 TPE**）
- **核心邏輯**：從中華民國政府行政機關辦公日曆表抓取年度國定假日與補班日，採交易式替換並保護既有紀錄（失敗自動回滾），供所有台股與訊號 DAG 判斷休市（註：表中含 19 筆週六補班日 `isholiday='否'`，因台股週六本就不開盤，`is_taiwan_stock_market_closed` 僅查日期存在屬刻意設計）。
- **目的地**：`holiday.taiwan`；失敗告警 → Discord `程式執行狀態`（**本次修復**：原本錯誤指向 `程式bug權杖`，已統一改為 `程式執行狀態` 以符合 repo 慣例）。

---

### 3.5 已暫停／除役 DAG（5 支 Paused DAG）

| # | `dag_id` | 檔案 | 排程 | 目的地 | 暫停原因與現況稽核 |
|---|---|---|---|---|---|
| 29 | `django_bug_notify` | `dags/django_bug_notify.py` | 依設定（暫停） | 讀 `logs.log` (`notify=0`) → Discord `程式bug權杖` | 配合外部 Django 專案使用，目前未啟用 |
| 30 | `figurine_notification` | `dags/figurine_notify.py` | 暫停（自 2023-08-03） | Discord 公仔通知 | Shopee API 已改版（`KeyError('data')`）且呼叫缺少 `session` 參數，已棄用 |
| 31 | `google_daily_trend` | `dags/google_trend.py` | 暫停（自 2025-02-25） | `google.daily_trend` | Google 已下線舊版 `/trends/api/dailytrends`；若未來重啟需改接官方 RSS `https://trends.google.com/trending/rss?geo=TW` |
| 32 | `google_daily_trend_notify` | `dags/google_trend_notify.py` | 暫停 | 讀 `google.daily_trend` → Discord | 隨上游暫停；另存在 0 或 1 筆時 SQL `IN ()` / `IN (1,)` 語法缺陷，重啟前須改參數化查詢 |
| 33 | `mojim_song_collection` | `dags/song.py` | 暫停（自 2024-06-16） | 歌詞資料表 | 魔鏡歌詞網 (`mojim.com`) 已於 2024 年 7 月永久關站，應保留停用或移除 |

> 另備註：Airflow Postgres 中繼資料庫仍保留 1 筆已標記 `is_active=f` 的舊名紀錄 `stock_major_holder_refresh_process`（已更名為 `stock_major_holder_monday_refresh_process`）。

---

## 4. 網頁格式漂移、靜默假通過與目的地稽核修復總表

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
| `taiwan_holiday_collect_process`<br>`dags/collect_holiday_info.py` | **目的地不一致**：失敗告警寄到 `程式bug權杖` 而非其他 Airflow DAG 統一的 `程式執行狀態` | 統一改為 `程式執行狀態` |
