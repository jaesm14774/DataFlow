import re
import time

import requests

from airflow.exceptions import AirflowSkipException

from stock.collect_logic import *
from lib.notify import discord_notifier


class TwseUnavailable(Exception):
    """TWSE 網站維護中、逾時或連不上（暫時性問題，不是程式或資料格式錯誤）。"""


class StockLotteryCollectProcess(StockCollectLogic):
    """
    收集股票申購資訊
    """
    table_name='股票申購'
    _diff_table_name='股票申購_diff'
    notify_table_name='股票申購_notification'
    _select_columns=['證券代號','抽籤日期']
    numeric_col=['承銷股數','申購股數','承銷價(元)','總承銷金額(元)','總合格件']
    republic_china_of_year_col=['抽籤日期','申購開始日','申購結束日','撥券日期(上市、上櫃日期)']
    column_rename_dict={
        '發行市場':'市場別',
        '申購開始日':'開始日期',
        '申購結束日':'截止日期',
        '承銷股數':'承銷股數(張)',
        '撥券日期(上市、上櫃日期)':'撥券日期',
        '申購股數':'可申購股數(張)',
        '總合格件':'申購筆數',
        '中籤率(%)':'中籤率',
        '收盤':'參考價格',
        '承銷價(元)':'申購價格'
    }
    app_name='stock_lottery'
    fetch_timeout=60
    fetch_max_attempts=3
    fetch_retry_wait=15

    def __init__(self):
        super().__init__()
        self.error = []

    def _target_years(self):
        """跨年邊界（12月/1月）一併查詢相鄰年度，避免年底公告隔年抽籤漏收。"""
        y = self.now_time.year
        if self.now_time.month == 12:
            return [y, y + 1]
        if self.now_time.month == 1:
            return [y - 1, y]
        return [y]

    def _query_reference_prices(self, df):
        """僅查詢候選證券代號的歷史收盤價，對尚未開跑的新申購改用最新收盤價作為參考價。"""
        codes = sorted({str(c).strip() for c in df['證券代號'].dropna() if str(c).strip()})
        if not codes:
            return pd.DataFrame(columns=['證券代號', '開始日期', '收盤']), {}

        placeholders = ', '.join(f':c{i}' for i in range(len(codes)))
        params = {f'c{i}': code for i, code in enumerate(codes)}
        from sqlalchemy import text

        exact_sql = text(
            f"SELECT CAST(資料日期 AS CHAR) AS 開始日期, 收盤, 證券代號 "
            f"FROM 個股成交資訊 WHERE 證券代號 IN ({placeholders})"
        )
        all_data = pd.read_sql_query(exact_sql, self.engine, params=params)
        latest_close = {}
        if not all_data.empty:
            all_data['開始日期'] = all_data['開始日期'].astype(str)
            all_data['證券代號'] = all_data['證券代號'].astype(str).str.strip()
            latest = (
                all_data.sort_values('開始日期')
                .drop_duplicates(subset=['證券代號'], keep='last')
            )
            latest_close = dict(zip(latest['證券代號'], latest['收盤']))
        return all_data, latest_close

    def republic_of_china_date_transform(self,dt):
        """
        時間處理函數
        """
        dt=dt.replace('/','-')
        dt=dt.split('-')
        dt[0]=str(int(dt[0])+1911)
        
        return '-'.join(dt)

    def _fetch_lottery_json(self,url):
        """
        TWSE 這個端點偶爾很慢（接近 20 秒）或回維護頁（HTML，HTTP 200），
        所以重試並確認回來的是 JSON，失敗時給出明確的錯誤訊息。
        """
        last_error=None
        for attempt in range(1,self.fetch_max_attempts+1):
            try:
                a=requests.post(url,headers=self.headers,timeout=self.fetch_timeout)
                a.raise_for_status()
                try:
                    data=a.json()
                except ValueError:
                    body=a.content.decode('utf-8',errors='replace')
                    title=re.search(r'<title>(.*?)</title>',body,flags=re.S)
                    title=title.group(1).strip() if title else body[:100]
                    raise ValueError(
                        f'TWSE 回傳非 JSON（Content-Type={a.headers.get("content-type")}，'
                        f'頁面標題={title}），可能網站維護中')
            except (requests.RequestException,ValueError) as e:
                # 4xx（429 除外）多半是端點改了或被擋，不是暫時性問題，直接當真正的錯誤
                if isinstance(e,requests.HTTPError) and e.response is not None \
                        and e.response.status_code<500 and e.response.status_code!=429:
                    raise
                last_error=e
                print(f'[樂透通知] 第 {attempt}/{self.fetch_max_attempts} 次取得失敗 | {type(e).__name__}: {e}')
                if attempt<self.fetch_max_attempts:
                    time.sleep(self.fetch_retry_wait*attempt)
                continue

            # 格式變了不是暫時性問題，重試沒用，直接當真正的錯誤
            if not isinstance(data,dict):
                raise ValueError(f'TWSE 回傳 JSON 不是物件：{type(data).__name__}')
            if 'data' not in data or 'fields' not in data:
                raise ValueError(f'TWSE 回傳 JSON 缺少 data/fields，stat={data.get("stat")}')
            return data

        raise TwseUnavailable(
            f'TWSE 重試 {self.fetch_max_attempts} 次仍無法取得資料：{type(last_error).__name__}: {last_error}')

    def collect_lottery(self,year):
        url=f'https://www.twse.com.tw/rwd/zh/announcement/publicForm?date={year}0101&response=json'
        df=self._fetch_lottery_json(url)
        rows = df.get('data') or []
        if not rows:
            return pd.DataFrame(columns=[col_name.strip() for col_name in df['fields']])
        df=pd.DataFrame(rows,columns=[col_name.strip() for col_name in df['fields']]).reset_index(drop=True)
        
        #deal error format
        t=df[df['取消公開抽籤'] != '']
        t=t[t.取消公開抽籤 != '取消申購']
        
        if len(t)>0:
            self.error.append(t)
            df=df.drop(t.index,axis=0)
        
        return df
     
    def collect(self):
        self.error = []
        frames = []
        years = self._target_years()
        for idx, year in enumerate(years):
            try:
                part = self.collect_lottery(year=year)
                if not part.empty:
                    frames.append(part)
            except (TwseUnavailable, ValueError) as exc:
                # 主年度失敗必須拋錯；跨年附帶年度（例如 12 月尚無隔年資料）則略過
                if idx == 0:
                    raise
                print(f'[樂透通知] 附帶年度 {year} 無資料或暫不可用（略過）| {exc}')

        if not frames:
            raise ValueError(f'[樂透通知] 年度 {years} 皆無申購資料')
        df = pd.concat(frames, ignore_index=True)
        df.drop(['序號'],axis=1,inplace=True)
        df=df.reset_index(drop=True)
        
        if len(self.error)>0:
            err_df=pd.concat(self.error, ignore_index=True)
            err_df.drop(['序號'],axis=1,inplace=True)
            err_df=err_df.reset_index(drop=True)
            err_df['證券名稱']+=err_df['證券代號']
            col_position=err_df.columns.tolist().index('證券代號')
            for i in range(len(err_df)):
                err_df.iloc[i,col_position:]=err_df.iloc[i,(col_position+1):].tolist()+[None]
        
            df=pd.concat([df,err_df], ignore_index=True)
        
        df=df.replace('---',None)
        
        for col_name in self.republic_china_of_year_col:
            df[col_name]=df[col_name].map(self.republic_of_china_date_transform)
            
        for col_name in self.numeric_col:
            df[col_name]=df[col_name].apply(self.clean_comma,output_not_string=True)
            
        df.drop(['實際承銷股數','實際承銷價(元)'],axis=1,inplace=True)
        df['承銷股數']=df['承銷股數']/1000
        df['申購股數']=df['申購股數']/1000
        df=df.rename(columns=self.column_rename_dict)
        df['證券代號']=df['證券代號'].astype(str).str.strip()
        df=df[~df.duplicated(subset=self._select_columns,keep='last')]

        #新增參考價格、申購獲利（只查候選代號，未到開始日者回退至最新收盤價）
        all_data, latest_close = self._query_reference_prices(df)
        df=pd.merge(left=df,right=all_data,
                    how='left',on=['證券代號','開始日期']).sort_values(['開始日期','證券代號'])
        df=df.rename(columns=self.column_rename_dict)
        missing_ref = df['參考價格'].isna()
        if missing_ref.any() and latest_close:
            df.loc[missing_ref, '參考價格'] = df.loc[missing_ref, '證券代號'].map(latest_close)
        df['抽中獲利']=(pd.to_numeric(df['參考價格'], errors='coerce')-pd.to_numeric(df['申購價格'], errors='coerce'))*df['可申購股數(張)']*1000
        df=df.reset_index(drop=True)
        
        #!!!
        #exception(Now not good method to handle error condition)
        df=df[df['總承銷金額(元)'] != '未訂出']
        df=df.replace('None', None)

        #!!!

        self.result=df
        
        old_df=pd.read_sql_query(f'select * from {self.notify_table_name}',self.engine)
        old_df['抽籤日期']=old_df['抽籤日期'].astype('str')
        old_df['證券代號']=old_df['證券代號'].astype('str').str.strip()
        
        notify_df=df[~(df.證券代號+'-'+df.抽籤日期).isin(old_df.證券代號+'-'+old_df.抽籤日期)]
        company_info=pd.read_sql_query('select 證券代號,主要經營業務 from 公司資訊',self.engine)
        self.notify_df=pd.merge(left=notify_df,right=company_info,how='left',on=['證券代號']).reset_index(drop=True)
    
    def save(self):
        if len(self.result)>0:
            print('[樂透通知] 寫入 DB…')
            self.delete_count,self.insert_count=self.replace_by_keys(self.result,self.table_name,self._diff_table_name,
                ['證券代號','抽籤日期'],self._select_columns)

            
    @staticmethod
    def _format_lottery_message(row):
        ref_price = pd.to_numeric(row.get('參考價格'), errors='coerce')
        sub_price = pd.to_numeric(row.get('申購價格'), errors='coerce')
        profit = pd.to_numeric(row.get('抽中獲利'), errors='coerce')
        if pd.notna(profit) and pd.notna(ref_price) and pd.notna(sub_price) and sub_price > 0:
            spread_pct = (ref_price - sub_price) / sub_price * 100.0
            profit_text = f"{profit:,.0f} 元（參考價 {ref_price:.2f}，價差 {spread_pct:+.1f}%）"
        else:
            profit_text = "尚無市價（興櫃／新股）"

        def _txt(val):
            return '' if val is None or (isinstance(val, float) and np.isnan(val)) else str(val)

        return (
            f"🎟️ **股票申購：{row['證券代號']} {_txt(row.get('證券名稱'))}**（{_txt(row.get('市場別'))}）\n"
            f"• 申購期間：{_txt(row.get('開始日期'))} ~ {_txt(row.get('截止日期'))}\n"
            f"• 抽籤／撥券：{_txt(row.get('抽籤日期'))} ／ {_txt(row.get('撥券日期'))}\n"
            f"• 申購價格：{_txt(row.get('申購價格'))}（可申購 {_txt(row.get('可申購股數(張)'))} 張）\n"
            f"• 預估抽中獲利：{profit_text}\n"
            f"• 中籤率：{_txt(row.get('中籤率'))}｜承銷張數：{_txt(row.get('承銷股數(張)'))}\n"
            f"• 主要業務：{_txt(row.get('主要經營業務'))}"
        )

    def notification(self):
        if self.notify_df.shape[0] == 0:
            return('股票申購順利執行')
        
        #Discord notify（修復迴圈內重複寫入 N^2 列：只記錄實際推播成功的列）
        notify=discord_notifier('新聞即時通', discord_token_path)
        sent_indices=[]
        
        for i in range(0, self.notify_df.shape[0]):
            row = self.notify_df.iloc[i]
            m1 = self._format_lottery_message(row)
            if notify.notify(msg=m1):
                sent_indices.append(i)

        if sent_indices:
            self.notify_df.iloc[sent_indices].loc[:,self._select_columns].to_sql(
                self.notify_table_name,self.engine,index=0,if_exists='append'
            )

    def process(self):
        """
        主要的資料流程
        """
        try:
            self.collect()
            self.save()
            self.notification()
            self.log_process_record()
            
            self.log_record.success = 1
            print('[樂透通知] 成功')
        except TwseUnavailable as e:
            # 證交所維護期間只留警告並跳過本次，不讓 DAG 變紅；下個交易日會重新抓整年資料補上
            print(f'[樂透通知] 警告：證交所暫時無法取得資料，本次跳過 | {e}')
            # success 維持 0，但在 process_execution_logs 留下原因，才分得出「跳過」和「程式當掉」
            self.log_record.raise_error(f'[跳過] {e}')
            raise AirflowSkipException(str(e))
        except Exception as e:
            self.log_record.raise_error(repr(e))
            print(f'[樂透通知] 失敗 | {type(e).__name__}: {e}')
            raise e
        finally:
            self.log_record.insert_to_log_record()
            self.end()


def lottery_collect(): 
    """
    收集庫藏股資訊
    """
    main_etl=StockLotteryCollectProcess()
    main_etl.process()
    
    print('[樂透通知] DAG 任務結束')