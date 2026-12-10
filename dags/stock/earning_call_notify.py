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

    revise_time_ch_to_en=staticmethod(roc_to_gregorian_text)
    revise_time_en_to_ch=staticmethod(gregorian_to_roc_text)

    def extract_correct_time_format(self,t):
        if '至' in t:
            return t.split('至')[0].strip()
        else:
            assert len(t) == 10
            return t
        
    def get_earnings_call(self,roc_year,roc_month):
        url='https://mopsov.twse.com.tw/mops/web/t100sb02_1'
        data={
            'encodeURIComponent':'1',
            'step':'1',
            'firstin':'1',
            'off':'1',
            'TYPEK':'sii',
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
                f'roc={roc_year}/{roc_month} len={len(raw_text)}'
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
                f'roc={roc_year}/{roc_month} expected={sorted(expected_columns)}'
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
        df['資料日期']=df['資料日期'].map(self.revise_time_ch_to_en).str.replace('/','-')
        df['資料日期']=df['資料日期'].map(self.extract_correct_time_format)

        df.loc[df.file_url == '','file_url']=df['英文檔案'].tolist()
        df.loc[df.file_url.isnull(),'file_url']=df['英文檔案'].tolist()
        df['file_url']=[u if u.find('http') != -1 or u.find('當日會後') != -1 else self.domain_url+u for u in df['file_url']]
        df.loc[df.file_url == '內容檔案於當日會後公告於公開資訊觀測站','file_url']=None
        df.drop(['英文檔案'],axis=1,inplace=True)
        
        return df    
    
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
        #新增已通知紀錄
        df.loc[:,self._select_columns].to_sql(self.history_notify_table_name,self.engine,index=0,
                                         if_exists='append')
        
        #Discord notify
        notify=discord_notifier('新聞即時通', discord_token_path)
        
        for i in range(0,df.shape[0]):
            #法說會
            m1=(
                f'\n{df.資料日期.iloc[i]}\n{df.市場別.iloc[i]}\n{df.證券代號.iloc[i]}'
                f'\n{df.證券名稱.iloc[i]}\n\n{df.file_url.iloc[i]}\n'
            )
            
            notify.notify(msg='\n'+m1)
                        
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
