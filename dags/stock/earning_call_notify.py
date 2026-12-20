from stock.collect_logic import *
from stock.parsing import roc_to_gregorian_text, gregorian_to_roc_text
from lib.notify import discord_notifier
from dateutil.relativedelta import relativedelta
from io import StringIO

class StockEarningCallCollectProcess(StockCollectLogic):
    """
    法說會資訊收集
    """
    table_name='法說會'
    history_notify_table_name='法說會_歷史'
    _diff_table_name='法說會_diff'
    app_name='stock_earning_call'
    domain_url='https://mopsov.twse.com.tw/nas/STR/'
    market_typeks=('sii', 'otc')
    market_sleep_seconds=1

    revise_time_ch_to_en=staticmethod(roc_to_gregorian_text)
    revise_time_en_to_ch=staticmethod(gregorian_to_roc_text)

    def extract_correct_time_format(self,t):
        if '至' in t:
            return t.split('至')[0].strip()
        else:
            assert len(t) == 10
            return t

    @staticmethod
    def _normalize_file_url(url_value, domain_url):
        if url_value is None or (isinstance(url_value, float) and np.isnan(url_value)):
            return None
        text = str(url_value).strip()
        if not text or text == '內容檔案於當日會後公告於公開資訊觀測站':
            return None
        if 'http' in text or '當日會後' in text:
            return text
        return domain_url + text

    def _fetch_earnings_call_market(self, roc_year, roc_month, typek):
        url='https://mopsov.twse.com.tw/mops/web/t100sb02_1'
        data={
            'encodeURIComponent':'1',
            'step':'1',
            'firstin':'1',
            'off':'1',
            'TYPEK':typek,
            'year':roc_year,
            'month':roc_month,
            'co_id':''
        }
        a=self.simulate_request(event={'url':url,'headers':self.headers,
                                       'data':data,
                                       'method':'post'})
        raw_text=a.get('text','')
        soup=BeautifulSoup(raw_text,'lxml')
        no_data_markers=('查無符合條件資料','查無資料','無符合條件資料')
        try:
            tables=pd.read_html(StringIO(str(soup)),flavor='lxml')
        except ValueError:
            if any(marker in raw_text for marker in no_data_markers):
                return pd.DataFrame(columns=['證券代號','證券名稱','資料日期','file_url'])
            raise ValueError(
                f'[法說會] MOPS 回傳無表格且無查無資料提示（頁面可能改版或被擋）| '
                f'typek={typek} roc={roc_year}/{roc_month} len={len(raw_text)}'
            )

        expected_columns={'公司代號','公司名稱','召開法人說明會日期','中文檔案','英文檔案'}
        df=None
        for table in reversed(tables):
            columns=[s[1] if isinstance(s,tuple) and len(s)>1 else s
                     for s in table.columns]
            if expected_columns.issubset(columns):
                table.columns=columns
                df=table
                break

        if df is None:
            if any(marker in raw_text for marker in no_data_markers):
                return pd.DataFrame(columns=['證券代號','證券名稱','資料日期','file_url'])
            raise ValueError(
                f'[法說會] MOPS 表格缺少預期欄位（頁面結構可能變更）| '
                f'typek={typek} roc={roc_year}/{roc_month} expected={sorted(expected_columns)}'
            )

        df=df.loc[:,['公司代號','公司名稱','召開法人說明會日期','中文檔案','英文檔案']]
        df=df[df['公司代號'].notna()].copy()
        if df.empty:
            return pd.DataFrame(columns=['證券代號','證券名稱','資料日期','file_url'])

        df=df.rename(columns={
            '公司代號':'證券代號',
            '公司名稱':'證券名稱',
            '召開法人說明會日期':'資料日期',
            '中文檔案':'file_url'
        })
        df['證券代號']=df['證券代號'].astype(str).str.strip()
        df['資料日期']=df['資料日期'].map(self.revise_time_ch_to_en).str.replace('/','-')
        df['資料日期']=df['資料日期'].map(self.extract_correct_time_format)

        empty_zh=df['file_url'].isnull() | (df['file_url'].astype(str).str.strip() == '')
        df.loc[empty_zh,'file_url']=df.loc[empty_zh,'英文檔案']
        df['file_url']=[self._normalize_file_url(u, self.domain_url) for u in df['file_url']]
        df.drop(['英文檔案'],axis=1,inplace=True)
        
        return df

    def get_earnings_call(self,roc_year,roc_month,typeks=None):
        """抓取上市（sii）與上櫃（otc）單月法說會清單。"""
        markets=tuple(typeks) if typeks is not None else self.market_typeks
        frames=[]
        for idx, typek in enumerate(markets):
            if idx > 0 and self.market_sleep_seconds > 0:
                time.sleep(self.market_sleep_seconds)
            frame=self._fetch_earnings_call_market(roc_year, roc_month, typek)
            if frame is not None and not frame.empty:
                frames.append(frame)
        if not frames:
            return pd.DataFrame(columns=['證券代號','證券名稱','資料日期','file_url'])
        combined=pd.concat(frames, ignore_index=True)
        return combined.drop_duplicates(subset=['資料日期','證券代號']).reset_index(drop=True)
    
    def collect(self):
        all_code_info=pd.read_sql_query('select * from 全證券代碼相關資料表',self.engine)
        
        df=[]
        for i in range(0,3):
            temp_time=(self.now_time-relativedelta(months=i)).strftime('%Y/%m/%d')

            roc_time=self.revise_time_en_to_ch(temp_time)
            roc_year=re.search(string=roc_time,pattern=r'^(\d+)/').group(1)
            roc_month=re.search(string=roc_time,pattern=r'/(\d+)/').group(1)
            df.append(self.get_earnings_call(roc_year,roc_month))
            time.sleep(5)
            
            print(f'[法說會通知] 已收 {roc_time} 區間')
            
        result=pd.concat(df)
        if result.empty:
            raise RuntimeError('[法說會] 連續 3 個月皆未收集到任何法說會資料，拒絕靜默成功')
        result=result[~result.duplicated(subset=['資料日期','證券代號'])]
        result['證券代號']=result['證券代號'].astype('str')
        result=pd.merge(left=result,right=all_code_info.loc[:,['證券代號','市場別']],how='left',on=['證券代號'])
        
        self.result=result
        
    def save(self):
        if len(self.result)>0:
            self.delete_count,self.insert_count=self.replace_by_keys(self.result,self.table_name,self._diff_table_name,
                ['證券代號','資料日期'],self._select_columns)
            
    def notification(self):
        df=self.result
        
        old_notify=pd.read_sql_query(f'select * from {self.history_notify_table_name}',self.engine)
        
        df=df[~(df.資料日期+df.證券代號.astype('str')).isin(old_notify.資料日期.astype('str')+old_notify.證券代號.astype('str'))]
        
        #沒有法說會檔案，通知也沒有用，可能是還沒有更新
        df=df[~df.file_url.isnull()]

        if df.shape[0] == 0:
            return('法說會順利執行')
        
        df=df.reset_index(drop=True)

        #Discord notify：合併為分批摘要訊息（避免單週 20-40 檔洗版），並附上會後實證提醒
        notify=discord_notifier('新聞即時通', discord_token_path)
        chunks=self._format_notification_chunks(df)
        all_sent=True
        for chunk in chunks:
            if not notify.notify(msg=chunk):
                all_sent=False
        if all_sent:
            # 全部推播成功後才寫入已通知紀錄
            df.loc[:,self._select_columns].to_sql(self.history_notify_table_name,self.engine,index=0,
                                             if_exists='append')

    @staticmethod
    def _format_notification_chunks(df, max_chars=1800):
        header=(
            f"📢 **本週新增法說會簡報（上市＋上櫃共 {len(df)} 場）**\n"
            "⚠️ 歷史實證提醒：台股法說會後 20 日平均落後大盤，簡報供研究參考、勿因會後題材追價。"
        )
        chunks=[]
        current=header
        for row in df.itertuples(index=False):
            market=row.市場別 if pd.notna(row.市場別) else '未知'
            entry=f"\n• `{row.資料日期}` [{market}] **{row.證券代號} {row.證券名稱}**\n  {row.file_url}"
            if len(current) + len(entry) > max_chars and current != header:
                chunks.append(current)
                current="📢 **本週新增法說會簡報（續）**" + entry
            else:
                current += entry
        if current:
            chunks.append(current)
        return chunks
                        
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
            print('[法說會通知] 成功')
        except Exception as e:
            self.log_record.raise_error(repr(e))
            print(f'[法說會通知] 失敗 | {type(e).__name__}: {e}')
            raise e
        finally:
            self.log_record.insert_to_log_record()
            self.end()
        
def earning_call_collect(): 
    """
    法說會資料收集
    """
    main_etl=StockEarningCallCollectProcess()
    main_etl.process()
    
    print('[法說會通知] DAG 任務結束')
