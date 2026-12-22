# DataFlow

以 Apache Airflow 編排的資料管線系統，負責收集台股行情與官方擴展資料、計算並驗證市場訊號、抓取新聞與重磅輿情快訊，以及追蹤遊戲與信用卡情報，結果寫入 MySQL 並透過 Discord Webhook 推播。

## 系統總覽

```mermaid
flowchart LR
    subgraph SRC["外部資料來源"]
        S1["TWSE / TPEx / MOPS / Yahoo / 集保"]
        S2["80+ 官方擴展來源 (source_extension)"]
        S3["15+ 中文新聞站 / 10+ 國際與官方 RSS / PTT / YouTube"]
        S4["Google Play / 巴哈姆特 / 4Gamers / QooApp / Money101 / 政府行事曆"]
    end

    subgraph DAGS["Airflow 排程管線 (30+ DAGs)"]
        G1["台股核心、法說追蹤與週運算"]
        G2["官方擴展來源蒐集"]
        G3["市場訊號、週驗證與持股提醒"]
        G4["新聞、省錢、重磅快訊與社群"]
        G5["遊戲情報、信用卡與國定假日"]
    end

    subgraph DB["MySQL 資料庫"]
        DB1[("stock")]
        DB2[("crawler")]
        DB3[("news_ch")]
        DB4[("game")]
        DB5[("holiday")]
    end

    subgraph NOTIFY["Discord Webhook 通知"]
        N1["股市訊號 / 持股提醒 / 國際指數"]
        N2["新聞即時通 / 重磅快訊 / 省錢好康"]
        N3["遊戲新上架 / 事前登錄 / Money101"]
        N4["程式執行狀態 (DAG 失敗告警)"]
    end

    S1 --> G1 --> DB1
    G1 --> N1
    S2 --> G2 --> DB2
    G2 -- "TriggerDagRun" --> G3
    DB1 -. "行情與籌碼歷史" .-> G3
    DB2 --> G3 --> N1

    S3 --> G4
    G4 --> DB3
    G4 --> DB2
    G4 --> N2

    S4 --> G5
    G5 --> DB4
    G5 --> DB2
    G5 --> DB5
    G5 --> N3

    DB5 -. "開休市判斷" .-> G1
    DB5 -. "開休市判斷" .-> G2
    DAGS -. "on_failure_callback" .-> N4
```

各分域的詳細 DAG 排程、任務拓撲與目的地矩陣，見 [docs/dag_architecture.md](./docs/dag_architecture.md)。

### 核心模組一覽

| 領域 | 主要目錄 | 負責內容 | 寫入資料庫 / 通知 |
|---|---|---|---|
| 台股傳統蒐集與計算 | `dags/stock/` | 上市櫃行情、三大法人、券商分點、當沖、融資融券、大戶比、月營收、法說會（含每日首次得知日快照）、庫藏股、股票申購、國際指數 | `stock` DB、Discord |
| 官方擴展來源與訊號 | `dags/source_extension/`、`dags/portfolio_alerts.py` | 80+ 個核准的 TWSE / TPEx / MOPS / TAIFEX / 總經官方來源正規化入庫、無存活者偏差週驗證規則、盤後驗證訊號摘要、持股風險與事件提醒 | `crawler` DB、Discord |
| 重磅消息輿情快訊 | `dags/breaking_news/` | 每 5 分鐘掃描 Fed、Truth Social 與多家國際/國內財經 RSS，達門檻即時推播市場風險事件並每日結算 TAIEX 收盤反應 | `crawler.breaking_news_events`、Discord |
| 中文新聞與社群 | `dags/news_ch/`、`dags/ptt/`、`dags/youtube/` | 15+ 家中文新聞站（`news_crawler/` 一站一檔）、省錢情報（PTT Lifeismoney + TVBS 優惠）、PTT 看板、YouTube 頻道 | `news_ch` / `crawler` DB、Discord |
| 遊戲、信用卡與假日 | `dags/game/`、`dags/credit_cards/`、`dags/collect_holiday_info.py` | Google Play / 巴哈姆特 / 4Gamers / QooApp 遊戲上架與事前登錄、授權巴哈攻略知識庫、Money101 信用卡、台灣國定假日（開休市依據） | `game` / `crawler` / `holiday` DB、Discord |
| 離線回補與因子研究 | `tools/` | 三大法人與月營收歷史官方回補腳本、無存活者偏差（`active UNION ALL delete_*`）因子與投組回測工具 | 寫入 `stock` DB（回補）或唯讀匯出 Parquet（研究） |

## 專案目錄結構

```text
.
├── dags/                          # Airflow DAG 定義與各域實作模組（30+ DAGs）
│   ├── breaking_news/             # 重磅快訊 RSS 抓取、評分、決策、帳本與反應結算
│   ├── common/                    # 共用設定檔路徑與爬蟲設定（憑證 CSV 不入版控）
│   ├── credit_cards/              # Money101 信用卡爬蟲
│   ├── game/                      # 遊戲新上架、事前登錄、授權巴哈攻略與資料庫 schema
│   ├── lib/                       # 跨 DAG 共用元件（DB、Upsert、Discord 告警、開休市日曆）
│   ├── news_ch/                   # 中文新聞與省錢情報（news_crawler/ 採一站一檔並由 __init__.py 匯出）
│   ├── ptt/                       # PTT 看板爬蟲
│   ├── source_extension/          # 80+ 官方來源註冊表、正規化入庫、訊號規則與週驗證
│   ├── stock/                     # 台股蒐集、計算、通知與驗證碼辨識模型
│   └── youtube/                   # YouTube 頻道蒐集
├── docs/                          # 系統架構與量化研究報告
├── plugins/                       # Airflow 外掛與外部執行資產（chromedriver、法說會附件等）
├── tests/                         # 離線回歸與契約測試套件
├── tools/                         # 歷史回補腳本與無存活者偏差因子實驗室（factor_lab）
├── Dockerfile                     # 基於 apache/airflow:2.10.5-python3.12，含 Chrome 與 Python 套件
├── docker-compose.yaml            # Airflow CeleryExecutor 叢集（PostgreSQL 13 + Redis）
└── requirements.txt               # 額外 Python 依賴
```

## 執行環境與快速開始

### 技術棧與執行環境

- **排程叢集**：Apache Airflow 2.10.5（Python 3.12、`CeleryExecutor`），Metadata DB 使用 PostgreSQL 13，Broker 使用 Redis。
- **業務資料儲存**：外部 MySQL（`stock`、`crawler`、`news_ch`、`game`、`holiday` 等資料庫），連線透過 `SQLAlchemy` / `PyMySQL` / `mysqlclient` 管理。
- **爬蟲與解析**：`requests`、`BeautifulSoup`、`cloudscraper`，需要 JavaScript 渲染的來源（Money101、Google Play、QooApp 等）由容器內的 Chrome + `Selenium` 處理。
- **驗證碼辨識**：`TensorFlow/Keras` 搭配 `OpenCV`（`dags/stock/utilities_tf2.py`、`twse_cnn_model_tf2.keras`），用於證交所券商分點查詢頁的驗證碼 OCR。
- **通知管道**：全面走 Discord Webhook（`dags/lib/notify.py`）。

### 啟動與測試

1. 準備本地設定與憑證檔（已由 `.gitignore` 排除，不入版控）：
   - 根目錄 `.env`（設定 `AIRFLOW_UID` 等環境變數）
   - `dags/common/` 下的 `sql_config.csv`、`Discord.csv`、`youtube_token.csv` 等設定檔
   - `dags/stock/config/` 下的 `config.py`、`sql_config.txt`、`Discord.txt`
2. 啟動 Airflow 叢集（`airflow-init` 會自動執行 DB migration 並建立 `source_records_write` pool，將官方來源寫入併發上限設為 2）：

```bash
docker compose up -d --build
```

啟動後可於 `http://localhost:8921` 開啟 Airflow Webserver UI；如需 Celery 監控，可加上 `--profile flower`（port `5999`）。

3. 執行離線測試（不連外部資料庫或網站）：

```bash
# 本機執行純 Python 測試（指定 tests/，避免掃到 logs/ 與 tmp/）
pytest tests/<test_file>.py
```

依賴 `airflow`、`pendulum` 或 `/opt/airflow/` 路徑的完整測試，需在 Airflow worker 容器環境中對 `tests/` 執行 `pytest`。

## 營運操作與子系統說明

### 台股資料回補

#### 單日或少數交易日回補（`BACKFILL_DATE`）

需透過既有 DAG 補抓特定日期的台股資料時，修改 `dags/stock/config/config.py` 的 `BACKFILL_DATE`：

```python
BACKFILL_DATE = '2026-03-16'
```

操作步驟：

1. 將 `BACKFILL_DATE` 設為目標日期（格式 `YYYY-MM-DD`）。
2. 在 Airflow UI 手動觸發對應的台股收集 DAG。
3. 等待執行完成後，改為下一個日期並再次觸發。
4. 全部補完後，務必把 `BACKFILL_DATE` 改回空字串 `''` 恢復正常排程。

影響範圍與注意事項：

- 影響 `StockCollectLogic.now_time`（三大法人、個股成交等 API 的日期參數）、`is_taiwan_stock_close`（開休市判斷）、`is_weekend`（週六任務判斷），以及 `margin_daily_target_date`（每日融資融券目標日）。
- 若目標日為休市日，`is_taiwan_stock_close` 與 `margin_daily_is_trading_day` 會跳過該日。
- 依賴 `really_date`（從資料庫讀取最新三大法人日期）的下游任務，會在三大法人寫入後自動跟上正確日期。

#### 歷史區間批次回補（`tools/`）

補抓跨月或跨年的官方歷史資料時，改用 `tools/` 下的獨立腳本（於 Airflow worker 容器內執行，預設為 dry-run，不會直接寫庫）：

- `tools/backfill_institutional_trades.py`：從上市 T86 與上櫃官方歷史端點回補 `stock.三大法人買賣` 缺漏日，支援 `--verify` 逐欄比對與 `--apply` 寫入。
- `tools/backfill_month_revenue.py`：從 MOPS 靜態月報總表回補歷史月營收，並依現役／下市代碼分別寫入 `stock.月營收資訊` 與 `stock.delete_月營收資訊`。

### 重磅消息輿情快訊（`breaking_news`）

`dags/breaking_news/` 搭配 `dags/breaking_news_alert.py` 每 5 分鐘掃描官方、通訊社與美國總統貼文，達門檻即推播 Discord。推的是**市場風險事件**，不是選股名單，與 `market_signal_notify` 及 `INTRADAY_PUSH_ENABLED` 各自獨立。

- **流程**：`sources.py` 抓 RSS → `scoring.py` 純函式標題評分 → `policy.py` 門檻與限流決策 → `store.py` 寫入帳本 → `pipeline.py` 推播。
- **來源**：Fed 貨幣政策、川普 Truth Social（trumpstruth.org 存檔）、中央社財經、WSJ、CNBC、BBC、Al Jazeera，以及 Google News（慢速輪詢，不計入獨立印證）。
- **評分**：必須先命中觸發類別（貨幣政策、貿易/制裁、戰爭、黑天鵝、能源、總經數據，或關鍵人物異動 `leadership`）才可能推播；台灣／中國／半導體屬背景類別（只加分不單獨觸發，其中台灣搭配戰爭會額外觸發 `taiwan_conflict` 加權）。官方與總統貼文基礎分高，一般媒體需至少 2 家不同媒體印證才升級推播。
- **防噪音**：首次執行只建檔不推播（`seeded`）、超過 90 分鐘的舊聞不推（`stale`）、同一事件 12 小時內只推一次（`duplicate`，除非後續單則分數顯著提高才升級重推）、評論與解說稿降分、每小時最多 3 則且每日最多 10 則（僅 score ≥ 8 且至少 2 家不同媒體印證的極重大事件可繞過上限，單一來源連發不行）。
- **帳本與校準**：所有評分過的消息（含未推播者）皆記錄於 `crawler.breaking_news_events`。`breaking_news_reaction_settle` 每日回填事件後的 TAIEX 日收盤報酬反應，對照全交易日基準線做長期門檻檢驗（樣本不足時不採信短期結論）。
- **頻道與調整**：預設推往 `新聞即時通`，若需分流頻道，先在 `Discord.csv` 新增對應名稱，再設定環境變數 `BREAKING_NEWS_DISCORD_LABEL`。關鍵字與權重在 `scoring.py`，來源清單在 `sources.py`，上限規則在 `policy.py`。

### 遊戲情報蒐集（`game`）

- **新上架（`game_new_releases_collect`）**：抓取 Google Play、巴哈姆特 GNN 與 4Gamers，寫入 `game.new_releases` 後推播新增項目。
- **事前登錄（`game_pre_registration_collect`）**：抓取 Google Play（固定促銷頁 `promotion_3000000d51_pre_registration_games`，搜尋 API 為輔）與 QooApp 事前登錄標籤頁，寫入 `game.pre_registration` 後推播。
- **去重**：新上架與事前登錄皆於程式端依 `game_id` 與 `game_url` 去重，並比對資料庫既有清單後只寫入新遊戲。
- **攻略知識庫（`game_knowledge_collect`）**：採節流預算增量蒐集已授權之巴哈姆特哈啦區攻略，寫入 `game.game_knowledge_*` 資料表（schema 定義見 `dags/game/database/schema.sql`）。

## 開發慣例

- **優先共用 `dags/lib/`**：新 DAG 統一使用 `get_sql.py`（`get_sql_from_config`）、`db_upsert.py`（`replace_by_keys`）、`notify.py`（`discord_notifier` 與 `airflow_failure_callbacks`）及 `taiwan_market_calendar.py`，不要在個別 DAG 重寫設定檔讀取或休市判斷。
- **Airflow Log 前綴與錯誤回報**：任務內 `print` 盡量加上 `[模組或流程名]` 前綴（例如 `[中文新聞]`、`[stock DAG]`）方便檢索；失敗時同時標出 Python 例外型別（如 `KeyError`、`ConnectionError`），並避免靜默吞錯導致空結果假通過。
- **Cursor Skill**：`.cursor/skills/python-refactor/SKILL.md` 提供本專案的 Python 重構原則（測試先行、可維護優先、避免過度封裝與假測試）。

## 文件索引（`docs/`）

| 文件 | 說明 | 性質 |
|---|---|---|
| [docs/dag_architecture.md](./docs/dag_architecture.md) | 各域架構圖、實際台北時間排程、任務拓撲、MySQL / Discord 目的地與格式漂移修復紀錄 | 架構參考 |
| [docs/factor_lab_report.md](./docs/factor_lab_report.md) | 2026-12-20 無存活者偏差因子與投組回測報告（含 MOPS 月營收補齊前後對照） | 研究快照 |
| [docs/signal_deepdive_report.md](./docs/signal_deepdive_report.md) | 2026-12-17 推播指標分層深度回測（產業、季節、盤勢與法說會時點複核） | 研究快照 |
| [docs/stock_signal_gap_analysis.md](./docs/stock_signal_gap_analysis.md) | 2026-11-28 台股訊號缺口盤點與資料歷史深度記錄 | 階段盤點 |
| [docs/financial_services_adoption.md](./docs/financial_services_adoption.md) | 2026-12-22 `anthropics/financial-services` 評估、採用項目與季報品質因子驗證 | 研究快照 |
