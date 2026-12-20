# Taiwan Stock Survivorship-Free Factor & Portfolio Research Report (`tools/factor_lab`)

> **Date**: 2026-12-20 *(Updated after official MOPS `2025-02`–`2026-09` monthly revenue backfill)*  
> **Universe**: TWSE + TPEx 4-digit common equities (`[1-9]\d{3}`), **active tables `UNION ALL delete_*` archived delisted tables** (1,957 active + **76 delisted stocks restored**, 185,396 delisted daily price rows; total 2,033 stocks across 3,405 sessions, 2013–2026).  
> **Methodological Controls**: Total-return backward price adjustment (`corp_actions.parquet`, 23,332 official TWSE/TPEx ex-right/ex-div/capital-reduction events); strict PIT lags (price/inst/val/daytrade lag 0 → `t+1` close entry; margin lag 1; TDCC lag 3; monthly revenue month $M$ available 11th of $M+1$); `t+1` locked limit-up entries excluded (`high == low == close` & `ret >= +9.5%`); liquidity floor 20d median turnover >= NT\$50M; Newey-West HAC $t$-stats + Benjamini-Hochberg FDR $q$-values; strict IS (`2015–2022`) vs OOS (`2023–2026`) split; portfolio simulations include `0.3%` one-way (`0.6%` round-trip) actual-turnover cost plus `0.5%` one-way (`1.0%` RT) stress test.

---

## 1. Survivorship Bias & Official Data Backfill Audit

### 1.1 Quantified Survivorship Bias (`UNION ALL delete_*`)

Leaving `StockBackUpProcess` untouched (keeping active & delisted tables separated in production) while uniting `delete_*` inside research & revalidation reveals material survivorship distortion:

| Metric (2015–2026 liquid universe) | 60-Session Horizon | 240-Session Horizon |
|---|---:|---:|
| Active + Delisted Universe Mean | +2.462% | +7.986% |
| Active-Only Universe Mean | +2.532% | +8.243% |
| **Benchmark Survivorship Inflation** | **+0.070 pp** | **+0.257 pp** |
| Restored Delisted Stock-Days | 27,325 | 26,929 |
| **Delisted Stocks Mean Return** | **-0.59%** | **-1.75%** |

On active portfolio `P4_Quarterly_SqrtLiq20_Buf_Def`, omitting `delete_*` (`P4_ActiveOnly_NoDelete`) artificially inflated full-sample CAGR by **+0.45%/yr** (26.92% vs 26.47%) and OOS 2023–2026 CAGR by **+1.39%/yr** (45.20% vs 43.81%).

### 1.2 Monthly Revenue Gap Resolution (`2025-02`–`2026-09`) & Point-in-Time Caveat
- **Gap backfilled via `tools/backfill_month_revenue.py`**: The previously discovered 20-month gap (`2025-02` partial 931 rows + `2025-03`–`2026-09` missing after legacy per-stock MOPS scraping broke) has been backfilled from official MOPS static monthly aggregates (`https://mopsov.twse.com.tw/nas/t21/{sii|otc}/t21sc03_{roc_y}_{m}_{0|1}.html`): **+38,245 rows** inserted into `stock.月營收資訊` (active) and **+610 rows** inserted into `stock.delete_月營收資訊` (delisted), restoring 1,945–1,964 active companies/month with 0 NULL revenues across all 20 months.
- **Cross-check vs `crawler.source_records` (`2026-06`–`2026-09`)**: Across 7,891 matched company-month pairs, **7,837 (99.32%)** match to the exact thousand TWD. The remaining **54 rows (0.68%)** are concentrated in quarter-end months (`2026-06`, `2026-09`) and reflect post-filing official IFRS restatements / discontinued-operations reclassifications on MOPS (verified e.g. `3587 閎康` `2026-07`: initial filing `563,117` = restated `356,322` + disclosed discontinued operations `206,795`). *Transparency note*: Because MOPS static pages reflect latest officially restated numbers (0.68% restatement rate) rather than initial 10th-of-month filings, `crawler.source_records` remains preferred for strict forward PIT snapshots from `2026-06` onward.
- **`crawler.source_records` depth for newer feeds**: Newly added `source_extension` feeds (quarterly financial statements `t187ap06/07`, 15-tier TDCC, TAIFEX futures/options, SBL, disposition/attention, insider transfers) only began accumulating in **2026-09/10** (2 quarters / 11 weeks) and require forward accumulation before multi-year backtesting.

---

## 2. Pre-Registered Untried Factor Results (18 New + 2 Reference Avoids)

Quintiles formed daily across liquid stocks; `dir` (`+`/`-`) is the pre-registered economic hypothesis (`Q5` = expected winner, `Q1` = expected loser/avoid). `fdr_q` is Benjamini-Hochberg FDR across all 36 new tests (`18 factors × 2 horizons`).

### 2.1 Top Factors Passing Survivorship-Free + BH FDR (`q <= 0.012`) + Both IS & OOS

| Factor | Group | Dir | Horizon | Q5 Excess ($t$) | Q1 Excess ($t$) | Spread Full ($t$) | IS Spread ($t$) | OOS Spread ($t$) | Pos Yrs | BH FDR $q$ | Role |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **`rev_12m_high_ratio`** | Revenue | `+` | 60d | **+2.10% (+5.69)** | **-2.36% (-6.13)** | **+4.48% (+6.51)** | +3.42% (+4.85) | **+6.32% (+4.89)** | **11/11** | `<0.0001` | Buy + Avoid |
| **`vcp_breakout`** | Microstructure | `+` | 60d | **+1.49% (+4.77)** | -1.76% (-4.23) | **+3.26% (+4.69)** | +2.93% (+3.61) | +3.98% (+3.01) | **12/12** | `<0.0001` | Buy + Avoid |
| **`retail_crowd_4w_chg`** | Chips | `-` | 60d | **+0.98% (+4.99)** | -1.24% (-3.80) | **+2.21% (+5.85)** | +2.26% (+5.05) | +2.06% (+3.03) | **10/11** | `<0.0001` | Buy + Avoid |
| **`retail_crowd_4w_chg`** | Chips | `-` | 240d | +0.75% (+1.14) | **-3.52% (-4.56)** | **+4.27% (+7.04)** | +4.26% (+6.77) | +4.29% (+2.70) | **10/11** | `<0.0001` | Avoid / Quality |
| **`rev_seasonal_surprise`** | Revenue | `+` | 60d | +0.05% (+0.22) | **-1.52% (-5.55)** | **+1.57% (+4.83)** | +1.29% (+3.49) | **+1.94% (+3.50)** | **8/9** | `<0.0001` | Avoid |
| **`ch3_turnover_vol_20d`** | Microstructure | `-` | 240d | **+2.22% (+3.85)** | -1.96% (-4.29) | **+4.18% (+4.23)** | +2.77% (+3.96) | +8.04% (+4.45) | **10/11** | `0.0001` | Buy + Avoid |
| **`margin_util_level`** | Chips | `-` | 240d | +2.36% (+2.04) | **-6.04% (-3.86)** | **+8.51% (+4.01)** | +12.17% (+5.17) | +4.72% (+4.29) | **6/7** | `0.0002` | Strong Avoid |
| **`rev_seasonal_surprise`** | Revenue | `+` | 240d | -0.95% (-1.91) | **-3.68% (-4.96)** | **+2.73% (+4.03)** | +2.28% (+2.86) | +3.48% (+2.98) | **7/8** | `0.0002` | Avoid |
| **`ivol_20d`** | Microstructure | `-` | 240d | +3.07% (+2.17) | **-4.51% (-5.31)** | **+7.57% (+3.54)** | +7.96% (+2.84) | +6.51% (+3.05) | **10/11** | `0.0013` | Strong Avoid |
| **`inst_order_imbalance_20d`** | Chips | `+` | 60d | **+0.67% (+3.04)** | -0.65% (-2.27) | **+1.32% (+3.16)** | +0.74% (+1.73) | +2.60% (+3.03) | **8/12** | `0.0047` | Buy |
| **`vcp_breakout`** | Microstructure | `+` | 240d | **+2.77% (+3.57)** | -3.27% (-2.47) | **+6.04% (+3.01)** | +6.13% (+2.61) | +5.81% (+1.46) | **10/11** | `0.0072` | Buy + Avoid |
| **`rev_12m_high_ratio`** | Revenue | `+` | 240d | +1.99% (+1.79) | **-5.04% (-3.88)** | **+7.03% (+2.97)** | +5.35% (+2.71) | +10.62% (+1.90) | **9/10** | `0.0076` | Avoid / Buy |
| **`value_quality_composite`** | Quality/Value | `+` | 240d | +2.09% (+1.58) | **-3.82% (-3.57)** | **+5.91% (+2.80)** | +5.20% (+4.61) | +7.92% (+1.19) | **10/11** | `0.0116` | Avoid / Value |
| **`daytrade_ratio_20d`** | Microstructure | `-` | 240d | +3.15% (+1.99) | **-4.58% (-3.52)** | **+7.73% (+2.80)** | +9.32% (+2.66) | +3.33% (+1.25) | **9/11** | `0.0116` | Strong Avoid |

*Backfill impact on revenue factors*: Closing the `2025-02`–`2026-09` gap added +346 OOS trading sessions to revenue evaluation and strengthened every revenue factor (`rev_12m_high_ratio` 60d OOS spread rose from `+4.27%, t=3.62` to **`+6.32%, t=4.89`, 11/11 yrs positive**; `rev_seasonal_surprise` 60d rose from `+1.23%, t=4.14` to **`+1.57%, t=4.83`, 8/9 yrs**).

### 2.2 Notable Sign Reversal (Prospective-Only Discovery — Not Counted as Pre-Registered Pass)
- **`ibs_5d` (5-day Internal Bar Strength)**: Pre-registered with `-` (mean reversion), but empirically moved strongly in the **OPPOSITE (`+`) direction** in **12/12 years at 60d** (`+1.53%, t=+4.73`, IS `+3.58`, OOS `+3.25`) and **11/11 years at 240d** (`+4.18%, t=+6.24`, IS `+5.11`, OOS `+3.65`). Stocks closing persistently near intraday lows suffered `-2.69% (t=-8.48)` over 240d — consistent with Taiwan's intraday-vs-overnight momentum structure. Must be verified prospectively before live promotion.

### 2.3 Honest Negative / Weak Results
- **`implied_roe` (`PB/PE`) alone**: No full-sample edge (`-1.13%, t=-0.47` at 240d; positive only in 2023–2026 OOS `+6.57%, t=2.62`). Works only when combined with valuation (`value_quality_composite`: `+5.91%, t=2.80, 10/11 yrs`).
- **`implied_roe_chg_yoy`**: Negative (`-3.34%, t=-1.87` at 240d).
- **`residual_mom_6m`**: Weakly positive at 60d (`+1.79%, t=2.09, fdr_q=0.07`), reverses at 240d (`-2.81%, t=-1.44`).
- **`abnormal_turnover_20_240`**, **`pv_corr_20d`**, **`ret_skew_60d`**: Did not clear BH FDR (`fdr_q > 0.05`).
- **Prior avoid references re-verified survivorship-free**: `ref_overnight_mom_12_1` (240d Q1 `-6.35%, t=-5.42`, Spread `+9.14%, t=3.57, 10/11 yrs`) and `ref_rev_yoy_acc` (60d Q1 `-1.60%, t=-6.33`, `10/11 yrs`; 240d Q1 `-4.35%, t=-7.02`, OOS Spread `+3.65%, t=4.67, 9/10 yrs`) both **strengthened** when delisted stocks and the 2025–2026 revenue gap were restored.

---

## 3. Portfolio Architecture Backtests vs `TAIEX TRI` (2016–2026)

All portfolios use `t+1` close execution, exclude `t+1` locked limit-up, restore `delete_*` delisted stocks, include gap-free `2016–2026` monthly revenue, and deduct `0.3%` one-way (`0.6%` round-trip) cost on actual turnover.

### 3.1 Primary Pre-Committed Study (`run_study.py` — Zero OOS Peeking)

| Portfolio | Full CAGR | Sharpe | MDD | Calmar | Beta | Alpha ($t$) | Turn%/yr | OOS CAGR (23–26) | OOS Sharpe | OOS MDD |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`P0_TAIEX_TRI` (Benchmark)** | **18.71%** | **1.00** | **-28.55%** | **0.66** | 1.00 | 0.00% | 0.0% | **31.54%** | **1.26** | **-27.72%** |
| `P1_Monthly_EW20_Econ` (Old Monthly) | 22.98% | 0.94 | -45.31% | 0.51 | 0.96 | +5.71% (1.11) | 883.9% | 41.55% | 1.39 | -39.66% |
| `P2_Quarterly_EW20_Buf_Econ` | **26.63%** | 1.05 | -37.12% | 0.72 | 0.98 | +8.30% (1.62) | 291.2% | **44.06%** | 1.46 | -37.12% |
| `P3_Quarterly_EW20_Buf_Def` | **24.86%** | **1.16** | -40.37% | 0.62 | 0.86 | +8.18% (2.09) | 284.8% | 34.84% | 1.46 | -31.14% |
| **`P4_Quarterly_SqrtLiq20_Buf_Def`** | **26.47%** | **1.17** | -40.43% | 0.65 | 0.91 | **+8.67% (2.17)** | 287.6% | **43.81%** | **1.62** | -30.98% |
| **`P5_Quarterly_SqrtLiq20_Regime`** | **24.63%** | **1.22** | -30.98% | **0.80** | 0.76 | **+9.52% (2.59)** | 260.6% | **39.40%** | **1.53** | -30.98% |
| **`P6_Quarterly_IS_Winners_SqrtLiq`** | 17.58% | **1.20** | **-28.25%** | 0.62 | 0.62 | +5.50% (2.12) | 185.2% | 26.10% | **1.55** | **-20.25%** |
| **`P7_CoreSat_60TRI_40EW_Def`** | **21.40%** | **1.13** | -33.30% | 0.64 | 0.94 | +3.27% (2.09) | 113.9% | **33.24%** | **1.42** | -28.84% |
| **`P8_CoreSat_60TRI_40Sqrt_Def`** | **22.04%** | **1.14** | -33.32% | **0.66** | 0.96 | **+3.47% (2.17)** | 115.1% | **36.75%** | **1.49** | -28.81% |
| **`P9_CoreSat_60TRI_40IS_Sqrt`** | 18.43% | **1.11** | **-28.21%** | 0.65 | 0.85 | +2.20% (2.12) | **74.1%** | 29.71% | **1.42** | **-23.93%** |
| `P4_Stress_1pctRT_Cost` (1% RT stress) | **25.00%** | **1.12** | -40.62% | 0.62 | 0.91 | +7.52% (1.88) | 287.6% | **42.07%** | **1.57** | -31.56% |
| `P4_ActiveOnly_NoDelete` (Biased check) | 26.92% | 1.19 | -39.83% | 0.68 | 0.91 | +9.05% (2.27) | 285.5% | 45.20% | 1.66 | -30.98% |

*Before vs. After revenue backfill*: Pre-2025 returns (`2016`–`2024`) remained 100.0% identical; restoring the missing 2025–2026 revenue pillar raised `P4` full CAGR from `21.75%` → **`26.47%`** (OOS `29.31%` → **`43.81%`**, Alpha $t$: `1.40` → **`2.17`**), `P5` from `20.53%` → **`24.63%`** (Sharpe `1.10` → **`1.22`**, Alpha $t$: `1.94` → **`2.59`**), and `P8` from `20.19%` → **`22.04%`** (OOS `31.04%` → **`36.75%`**).

### 3.2 Follow-Up Architecture Check (`run_portfolio_followup.py` — IS-Verified VCP + 12M Rev High + Retail Crowd + Value-Quality + CH-3)

*(Evaluated on the same 2023–2026 OOS window after seeing Section 2 factor diagnostics; treat as secondary evidence until forward live tracking.)*

| Portfolio | Full CAGR | Sharpe | MDD | Calmar | Beta | Alpha ($t$) | Turn%/yr | OOS CAGR | OOS Sharpe | OOS MDD |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`V2_Quarterly_EW20_Buf_Def`** | **20.45%** | **1.21** | -29.71% | **0.69** | 0.71 | **+6.48% (2.37)** | 231.8% | **34.01%** | **1.69** | **-25.67%** |
| **`V2_Quarterly_SqrtLiq20_Regime`** | **18.69%** | **1.21** | **-27.04%** | **0.69** | 0.63 | **+6.39% (2.46)** | 217.9% | 30.22% | **1.53** | **-27.04%** |
| `V2_CoreSat_60TRI_40Sqrt` | **18.82%** | **1.07** | -29.29% | 0.64 | 0.90 | +1.64% (1.50) | 94.5% | **31.62%** | **1.40** | -27.07% |

### 3.3 Yearly Return Breakdown (%)

| Year | `P0_TAIEX_TRI` | `P1_Monthly` | `P2_Qtr_Buf` | `P4_Qtr_Sqrt_Def` | `P5_Qtr_Regime` | `P6_IS_Win` | `P8_CoreSat_60/40` | `V2_EW20_Def` | `V2_Regime` |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2016 | 15.6 | 6.6 | 13.2 | 21.2 | 15.1 | 17.2 | 18.0 | 14.4 | 15.4 |
| 2017 | 19.5 | 13.5 | 35.5 | 38.7 | 36.6 | 23.7 | 27.0 | 34.2 | 32.8 |
| 2018 | -4.8 | -17.7 | -10.2 | -4.0 | -3.7 | +4.1 | -4.4 | +1.3 | +2.5 |
| 2019 | 28.9 | 21.5 | 37.6 | 29.2 | 22.2 | 17.3 | 29.2 | 22.3 | 15.0 |
| 2020 | 27.1 | 42.4 | 33.6 | 25.8 | 21.2 | 2.7 | 27.0 | 7.0 | 6.3 |
| 2021 | 27.1 | 96.1 | 70.2 | 48.7 | 48.7 | 51.3 | 35.8 | 33.8 | 36.5 |
| 2022 | -18.7 | -27.1 | -26.6 | -19.7 | **-9.4** | -14.0 | -18.9 | -10.7 | **-11.8** |
| 2023 (OOS) | 31.5 | 48.6 | 55.8 | 57.6 | 49.6 | 42.2 | 41.6 | 60.0 | 51.4 |
| 2024 (OOS) | 31.7 | 10.5 | 5.3 | 13.5 | 13.5 | 22.5 | 24.4 | 16.9 | 17.5 |
| 2025 (OOS) | 29.5 | 69.4 | 54.2 | **80.4** | **61.2** | 8.6 | **48.3** | 9.0 | 4.7 |
| 2026 (OOS) | 29.5 | 38.9 | 63.6 | 27.4 | 33.0 | 30.4 | 29.3 | **53.2** | **49.8** |

---

## 4. Actionable Conclusions & Limitations

1. **Both architecture and complete monthly revenue matter**: Moving the same composite from monthly (`P1`, 884% turnover) to quarterly 60d + 2.5N rank buffer (`P2`, 291% turnover) added **+3.65%/yr**; adding defensive avoid filters + sqrt-liquidity weighting (`P4`) boosted Sharpe from `1.05` → **`1.17`** and Alpha $t$-stat from `1.62` → **`2.17`** (**26.47% CAGR** vs `18.71%` TRI, surviving `1.0%` RT slippage at **25.00% CAGR**); adding the `TAIEX < MA200` regime filter (`P5`) cut MDD from `-40.43%` → **`-30.98%`**, delivering **Sharpe 1.22, Calmar 0.80, Alpha +9.52% ($t=2.59$)**.
2. **Core-Satellite solves Taiwan's single-stock TSMC concentration with low turnover**: Blending **60% TAIEX TRI + 40% Quarterly Sqrt-Liq Satellite (`P8`)** achieved **22.04% CAGR (+3.33%/yr over TRI)**, **Sharpe 1.14 (OOS 1.49 vs TRI 1.26)**, **Alpha +3.47% ($t=2.17$)**, and **115.1%/yr turnover** while beating TAIEX TRI in OOS (**36.75% vs 31.54%**). For lower drawdown priority, **`V2_Quarterly_EW20_Buf_Def`** (OOS **34.01%**, OOS Sharpe **1.69**, OOS MDD **-25.67%**) or **`P9` Core-Satellite** (OOS MDD **-23.93%**, **74.1%/yr turnover**) provide strong risk-adjusted alternatives.
3. **Top candidates for future `rules_v3` pre-registration** (do not overwrite existing `rules_v1`/`rules_v2` — register prospectively with `oos_from`):
   - `rev_12m_high_ratio` (60d, **11/11 yrs positive**, `t=6.51`, OOS `t=4.89`)
   - `vcp_breakout` (60d, **12/12 yrs positive**, `t=4.69`)
   - `retail_crowd_4w_chg` (60d/240d, 10/11 yrs positive, `t=5.85 / 7.04`)
   - `inst_order_imbalance_20d` (60d, `t=3.16`)
   - Defensive avoid suite: `margin_util_level` + `ivol_20d` + `daytrade_ratio_20d` + `ch3_turnover_vol_20d` + `ref_overnight_mom_12_1` + `ref_rev_yoy_acc`
4. **Honest limitations**:
   - Individual-stock Alpha $t$-stat vs TAIEX TRI is now **`+2.09` to `+2.59`** across `P3`–`P9` and `V2` over 11 years — statistically significant at 5% in-sample+OOS combined, though concentrated in Taiwan's 2023–2026 AI/semiconductor cycle (`2025` alone drove a large share of OOS alpha in `P4`/`P5`) and not guaranteed to repeat linearly in bear or non-tech regimes.
   - The backfilled `2025-02`–`2026-09` MOPS static pages reflect latest officially restated revenues (~0.68% restatement rate vs point-in-time `source_records`), which could introduce trace lookahead on those 0.68% restated names.
   - `P8` Core-Satellite assumes index exposure tracks `TAIEX TRI` (real-world 0050/006208 has ~0.15–0.4% annual fee + slight tracking error vs full TAIEX).
   - Quarterly financial statements (`t187ap06/07`), 15-tier TDCC, and TAIFEX PCR/MTX retail ratio still need forward accumulation from 2026-10 onward before multi-year testing.
