from stock.collect_logic import *
from stock.parsing import roc_to_gregorian_text, gregorian_to_roc_text
from lib.notify import discord_notifier
from dateutil.relativedelta import relativedelta
import time


class StockTreasuryHistoryInfoCollectProcess(StockCollectLogic):
    """
    收集庫藏股資訊
    """
    table_name='庫藏股_歷史'
    app_name='stock_treasury_history'
    numeric_col=['預定買回股數','買回價格區間最低','買回價格區間最高','本次已買回股數(空白為尚在執行中)',
                 '本次執行完畢已註銷或轉讓股數','本次已買回總金額(空白為尚在執行中)',
                 '本次平均每股買回價格(空白為尚在執行中)','本次買回股數佔公司已發行股份總數比例(%)(空白為尚在執行中)',
                 '買回股份總金額上限(依最新財報計算之法定上限)']
    tmp_table_name='庫藏股_歷史_temp'
    delete_table_name='delete_庫藏股'
    notify_table_name='庫藏股通知'
    incremental_lookback_years=2
    
    _select_columns=['證券代號','預定買回期間起']
    
    def __init__(self):
        super().__init__()
        self.full_backfill = self.table_row_count(self.table_name) == 0
        if self.full_backfill:
            self.start_date=datetime.datetime(2000,1,1)
        else:
            # 日常僅抓近 2 年區間（涵蓋所有執行中與新完工庫藏股），避免每天重抓 2000 年至今
            self.start_date=(self.now_time-relativedelta(years=self.incremental_lookback_years)).replace(
                hour=0, minute=0, second=0, microsecond=0
            )
        self.fetch_window_start = self.start_date
        
    revise_time_ch_to_en=staticmethod(roc_to_gregorian_text)
    revise_time_en_to_ch=staticmethod(gregorian_to_roc_text)
    
    def clean_time_format(self,t):
        return re.sub(string=t,pattern='/',repl='')
    
    def collect(self): 
        result=[]
        R=[]
        while self.start_date < self.now_time:  
            st=self.clean_time_format(self.revise_time_en_to_ch(self.start_date.strftime('%Y/%m/%d')))
            ed=self.clean_time_format(self.revise_time_en_to_ch((self.start_date+relativedelta(years=10)).strftime('%Y/%m/%d')))     
            #上市
            url='https://mopsov.twse.com.tw/mops/web/ajax_t35sc09'
            data={
                'encodeURIComponent':1,
                'step': 1,
                'firstin': 1,
                'off': 1,
                'TYPEK': 'sii',
                'd1': st,
                'd2': ed,
                'RD': 1
            }
            a=self.simulate_request(event={'url':url,'data':data,
                                    'method':'post'})
            print(f'[庫藏股] 已取證交所 HTML | 長度={len(a.get("text",""))} 字元')
            twse_soup=BeautifulSoup(a['text'],'lxml')
            
            #上櫃
            url='https://mopsov.twse.com.tw/mops/web/ajax_t35sc09'
            data={
                'encodeURIComponent':1,
                'step': 1,
                'firstin': 1,
                'off': 1,
                'TYPEK': 'otc',
                'd1': st,
                'd2': ed,
                'RD': 1
            }
            b=self.simulate_request(event={'url':url,'data':data,
                                    'method':'post'})
            tpex_soup=BeautifulSoup(b['text'],'lxml')
            
            col_name=['序號','證券代號','公司名稱','董事會決議日期','買回目的','買回股份總金額上限(依最新財報計算之法定上限)',
            '預定買回股數','買回價格區間最低','買回價格區間最高','預定買回期間起','預定買回期間迄','是否執行完畢',
            '買回達一定標準資料','本次已買回股數(空白為尚在執行中)','本次執行完畢已註銷或轉讓股數',
            '本次已買回股數佔預定買回股數比例(%)(空白為尚在執行中)','本次已買回總金額(空白為尚在執行中)',
            '本次平均每股買回價格(空白為尚在執行中)','本次買回股數佔公司已發行股份總數比例(%)(空白為尚在執行中)',
            '本次未執行完畢之原因']
            
            """
            買回目的統計件數：
            (1)轉讓股份予員工
            (2)股權轉換
            (3)維護公司信用及股東權益
            """
            def _parse_treasury_table(soup_obj):
                form = soup_obj.find('form', {'action': '/mops/web/ajax_t35sb01'})
                if form is None:
                    return []
                tb = form.find('table', class_='hasBorder')
                if tb is None:
                    return []
                rows = []
                for r in tb.find_all(class_=re.compile('even|odd')):
                    cells = [re.sub(string=s.text, pattern=r'^\s+|\s+$', repl='') for s in r.find_all('td')]
                    if len(cells) == len(col_name):
                        rows.append(cells)
                return rows

            dat = _parse_treasury_table(twse_soup)
            dat2 = _parse_treasury_table(tpex_soup)
            combined_rows = dat + dat2
            if combined_rows:
                result.append(pd.DataFrame(combined_rows, columns=col_name))
            self.start_date=self.start_date+relativedelta(years=10)
            print(f'[庫藏股] 年度區間進度 | 下一輪起={self.start_date.strftime("%Y/%m/%d")} | 目標迄={self.now_time.strftime("%Y/%m/%d")}')
            time.sleep(5)
        
        if not result:
            raise RuntimeError('[庫藏股] MOPS 未回傳任何庫藏股資料，拒絕靜默成功')
        result=pd.concat(result, ignore_index=True)
        #刪除還在執行的資料(對現有想要的數據沒有幫助，未來更新時，再加入)
        result['預定買回期間迄']=result.預定買回期間迄.map(self.revise_time_ch_to_en).astype('datetime64[ns]')
        result['預定買回期間起']=result.預定買回期間起.map(self.revise_time_ch_to_en).astype('datetime64[ns]')
        result=result.drop(['買回達一定標準資料'],axis=1) #不太好抓，且沒有好記的方式，忽略
        for s in self.numeric_col:
            result[s]=result[s].apply(self.clean_comma,output_not_string=True)
            
        result=result.replace('',np.nan)
        result=result.drop(['序號'],axis=1)
        result['證券代號']=result['證券代號'].astype(str).str.strip()
        result=result[~result.duplicated(subset=self._select_columns)].reset_index(drop=True)
        
        self.notify_result=result[result.是否執行完畢 == 'N'].copy()
        self.history_result=result[result.是否執行完畢 != 'N'].copy()
        
        self.cursor.execute(f'truncate table {self.tmp_table_name}')
        self.conn.commit()
        if not self.history_result.empty:
            self.history_result.loc[:,self._select_columns].to_sql(self.tmp_table_name,self.engine,index=0,
                                                                   if_exists='append')
        
        window_clause = (
            ""
            if getattr(self, 'full_backfill', True)
            else f"and tb.預定買回期間起 >= '{self.fetch_window_start.strftime('%Y-%m-%d')}'"
        )
        find_delete_record_sql=f"""
        select *
        from {self.table_name} tb
        where not exists (
            select *
            from {self.tmp_table_name} tb2
            where tb.證券代號=tb2.證券代號 and tb.預定買回期間起=tb2.預定買回期間起
        )
        {window_clause}
        """
        self.delete_df=pd.read_sql_query(find_delete_record_sql,self.engine)
    
    
    def calculate_old_record_mean(self,df):
        """
        計算庫藏股過往的 回收記錄
        """
        temp=pd.DataFrame({
            'n':df.shape[0],
            'confidence(%)':np.round(df['本次已買回股數佔預定買回股數比例(%)(空白為尚在執行中)'].mean(),decimals=2),
            'every_record':' ; '.join(df['本次已買回股數佔預定買回股數比例(%)(空白為尚在執行中)'].astype('str').tolist())
        },index=[1])  
        return temp
    
    @staticmethod
    def _build_notification_frame(notify_result, history_record, calc_fn):
        """以本次新公告的庫藏股為左表合併歷史執行率，確保首次實施庫藏股的公司不會被靜默丟棄。"""
        if history_record is not None and not history_record.empty:
            hist = history_record.copy()
            hist['證券代號'] = hist['證券代號'].astype(str).str.strip()
            summary = (
                hist.groupby(['證券代號'])
                .apply(calc_fn)
                .reset_index(drop=False)
                .drop(['level_1'], axis=1, errors='ignore')
            )
        else:
            summary = pd.DataFrame(columns=['證券代號', 'n', 'confidence(%)', 'every_record'])

        left = notify_result.copy()
        left['證券代號'] = left['證券代號'].astype(str).str.strip()
        merged = pd.merge(left=left, right=summary, on=['證券代號'], how='left').reset_index(drop=True)
        return merged

    @staticmethod
    def _format_buyback_message(row):
        def _fmt_date(val):
            if val is None or (isinstance(val, float) and np.isnan(val)):
                return ''
            return str(val)[:10]

        n_val = row.get('n')
        if n_val is None or (isinstance(n_val, float) and np.isnan(n_val)):
            history_block = "歷史紀錄：首次實施庫藏股（尚無歷史完工紀錄）"
        else:
            history_block = (
                f"歷史紀錄：過往 {int(n_val)} 次｜平均執行率 {row.get('confidence(%)')}%｜"
                f"歷次 {row.get('every_record')}"
            )
        return (
            f"🏦 **庫藏股公告：{row['公司名稱']}（{row['證券代號']}）**\n"
            f"• 買回價格區間：{row['買回價格區間最低']} ~ {row['買回價格區間最高']}\n"
            f"• 預定買回期間：{_fmt_date(row['預定買回期間起'])} ~ {_fmt_date(row['預定買回期間迄'])}\n"
            f"• {history_block}"
        )

    def notification(self):
        old_notify=pd.read_sql_query(f'select * from {self.notify_table_name}',self.engine).loc[:,self._select_columns]
        old_notify['預定買回期間起']=old_notify['預定買回期間起'].astype('str').str.slice(0, 10)
        old_notify['證券代號']=old_notify['證券代號'].astype('str').str.strip()

        self.notify_result=self.notify_result.copy()
        self.notify_result['證券代號']=self.notify_result['證券代號'].astype('str').str.strip()
        self.notify_result['預定買回期間起']=self.notify_result.預定買回期間起.astype('str').str.slice(0, 10)
        
        self.notify_result=self.notify_result[
            ~((self.notify_result.證券代號+self.notify_result.預定買回期間起).isin(
                old_notify.證券代號+old_notify.預定買回期間起
            ))
        ].reset_index(drop=True)
        
        if self.notify_result.shape[0] == 0:
            return('庫藏股順利執行')
        
        history_record=pd.read_sql_query(f'select * from {self.table_name}',self.engine)
        temp_info=self._build_notification_frame(
            self.notify_result, history_record, self.calculate_old_record_mean
        )
        
        #Discord notify（每檔合併為單則訊息，推播成功後才寫入已通知紀錄）
        notify=discord_notifier('新聞即時通', discord_token_path)
        sent_indices=[]
        for i in range(0, temp_info.shape[0]):
            msg = self._format_buyback_message(temp_info.iloc[i])
            if notify.notify(msg=msg):
                sent_indices.append(i)

        if sent_indices:
            self.notify_result.iloc[sent_indices].loc[:,['證券代號','公司名稱','預定買回期間起']].to_sql(
                self.notify_table_name, self.engine, index=0, if_exists='append'
            )
    
    def save(self):
        if len(self.delete_df)>0:
            self.delete_df=self.delete_df[~self.delete_df.duplicated(subset=['證券代號','預定買回期間起'])]
            
            self.replace_by_keys(self.delete_df.drop(['id'],axis=1,errors='ignore'),self.delete_table_name,
                                 self.delete_table_name+'_diff',['證券代號','預定買回期間起'])
            for row in self.delete_df.loc[:, self._select_columns].itertuples(index=False):
                self.cursor.execute(
                    f"DELETE FROM {self.table_name} WHERE 證券代號 = %s AND 預定買回期間起 = %s",
                    (row[0], row[1]),
                )
            self.conn.commit()
        
        if len(self.history_result)>0:
            # 改採增量比對寫入，只替換新增或異動的鍵，保留既有紀錄的 create_time（PIT）
            window_sql = (
                f"SELECT * FROM {self.table_name}"
                if getattr(self, 'full_backfill', True)
                else f"SELECT * FROM {self.table_name} WHERE 預定買回期間起 >= '{self.fetch_window_start.strftime('%Y-%m-%d')}'"
            )
            existing = pd.read_sql_query(window_sql, self.engine)
            to_upsert = self._select_changed_history_rows(self.history_result, existing)
            if to_upsert.empty:
                self.delete_count, self.insert_count = 0, 0
                return
            self.delete_count, self.insert_count = self.replace_by_keys(
                to_upsert, self.table_name, self.tmp_table_name,
                ['證券代號', '預定買回期間起'], self._select_columns
            )

    @staticmethod
    def _select_changed_history_rows(incoming, existing):
        """回傳相對既有資料屬於新增或欄位值有異動的列，不覆寫未變動的歷史紀錄。"""
        if existing is None or existing.empty:
            return incoming.reset_index(drop=True)

        compare_cols = [c for c in incoming.columns if c in existing.columns and c not in {'id', 'create_time'}]
        def _sig(frame):
            keys = (
                frame['證券代號'].astype(str).str.strip()
                + '|'
                + pd.to_datetime(frame['預定買回期間起'], errors='coerce').dt.strftime('%Y-%m-%d').fillna('')
            )
            payload = frame[compare_cols].copy()
            for col in compare_cols:
                if pd.api.types.is_datetime64_any_dtype(payload[col]):
                    payload[col] = payload[col].dt.strftime('%Y-%m-%d')
                elif pd.api.types.is_numeric_dtype(payload[col]):
                    payload[col] = pd.to_numeric(payload[col], errors='coerce').round(6)
                payload[col] = payload[col].fillna('__NA__').astype(str).str.strip()
            vals = payload.agg('\x1f'.join, axis=1)
            return dict(zip(keys, vals))

        old_map = _sig(existing)
        new_keys = (
            incoming['證券代號'].astype(str).str.strip()
            + '|'
            + pd.to_datetime(incoming['預定買回期間起'], errors='coerce').dt.strftime('%Y-%m-%d').fillna('')
        )
        new_map = _sig(incoming)
        changed_mask = [old_map.get(k) != new_map.get(k) for k in new_keys]
        return incoming.loc[changed_mask].reset_index(drop=True)
            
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
            print('[庫藏股] 成功')
        except Exception as e:
            self.log_record.raise_error(repr(e))
            print(f'[庫藏股] 失敗 | {type(e).__name__}: {e}')
            raise e
        finally:
            self.log_record.insert_to_log_record()
            self.end()

#收集庫藏股資訊
def treasury_history_collect(): 
    main_etl=StockTreasuryHistoryInfoCollectProcess()
    main_etl.process()
    
    print('[庫藏股] DAG 任務結束')