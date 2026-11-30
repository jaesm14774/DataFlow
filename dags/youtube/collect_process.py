import re
import requests
import pandas as pd
import numpy as np
import datetime
import random
import time
from lib.db_upsert import replace_by_keys
from lib.get_sql import get_sql_from_config
from lib.log_process_execution import BaseLogRecord
from common.config import *

app_name = 'youtube'
database_name = 'crawler'
table_name = 'youtube_video'

#初始化log
log_record=BaseLogRecord(app_name=app_name)

conn=cursor=engine=None

def _ensure_runtime():
    global conn,cursor,engine
    if conn is None or not getattr(conn,'open',False):
        conn,cursor,engine=get_sql_from_config(database_name)
        before_count=pd.read_sql_query(
            f'select count(id) as N from {table_name}',engine
        )['N'].iloc[0]
        log_record.set_before_count(before_count)
        print(f'[Youtube] DB 既有影片筆數={before_count}')
    return conn,cursor,engine

youtube_key_list=pd.read_csv(youtube_token_path)['token'].dropna().astype(str).str.strip().tolist()
youtube_key_list=[k for k in youtube_key_list if k]

class YoutubeCrawler():
    bool_comment_comment=True
    comment_max_page=1
    comment_comment_max_page = 1
    
    def __init__(self):
        self.youtube_key_list=youtube_key_list
        self.domain_url='https://youtube.googleapis.com/youtube/v3'
        self.n_query=0
        
        self.channel=pd.read_sql_query(f"""
            select id, channel_id, name, crawler_page 
            from youtube_channel where status=1
        """,engine)
        self.http_session = requests.Session()
        self.delete_count = 0
        self.insert_count = 0
        # Keys that hit a quota / invalid-key error during this run; skipped
        # for the rest of the run so we don't burn a request on them per call.
        self.dead_keys = set()

    def _get_json(self, url):
        response = self.http_session.get(url, timeout=20)
        payload = response.json()
        self.n_query += 1
        return payload

    # rateLimitExceeded is a transient per-second limit, handled separately
    # (short sleep + retry, key stays alive) in _get_json_rotating.
    _KEY_FAILURE_REASONS = {
        'quotaExceeded', 'dailyLimitExceeded',
        'keyInvalid', 'keyExpired', 'ipRefererBlocked', 'accessNotConfigured',
    }

    @classmethod
    def _is_key_failure(cls, payload):
        """True when the API error is about the key itself (quota / invalid),
        i.e. another key may succeed. Content errors (commentsDisabled,
        videoNotFound, ...) are not key failures."""
        error = payload.get('error') if isinstance(payload, dict) else None
        if not isinstance(error, dict):
            return False
        reasons = {e.get('reason') for e in error.get('errors', []) if isinstance(e, dict)}
        reasons.discard(None)
        if reasons:
            # An explicit reason is authoritative (rateLimitExceeded messages
            # also mention "quota" but the key is still healthy).
            return bool(reasons & cls._KEY_FAILURE_REASONS)
        message = str(error.get('message', '')).lower()
        return error.get('code') in (400, 403) and ('quota' in message or 'api key' in message)

    def _get_json_rotating(self, url_template):
        """GET a YouTube Data API URL, rotating through API keys.

        `url_template` carries a literal ``{key}`` placeholder. Keys that fail
        for quota/invalid-key reasons are marked dead for the rest of the run
        and the next live key is tried. Raises when every key is unusable so a
        quota outage fails loudly instead of looking like "no data".
        """
        live_keys = [k for k in self.youtube_key_list if k not in self.dead_keys]
        random.shuffle(live_keys)
        last_payload = None
        for youtube_key in live_keys:
            payload = self._get_json(url_template.replace('{key}', youtube_key))
            if 'rateLimitExceeded' in str(payload.get('error', '')) if isinstance(payload, dict) else False:
                time.sleep(2)
                payload = self._get_json(url_template.replace('{key}', youtube_key))
            if self._is_key_failure(payload):
                self.dead_keys.add(youtube_key)
                last_payload = payload
                print(f'[Youtube] API key 不可用（配額用盡或無效），剩餘可用 key='
                      f'{len(self.youtube_key_list) - len(self.dead_keys)}/{len(self.youtube_key_list)}')
                continue
            return payload
        error = (last_payload or {}).get('error', {}) if isinstance(last_payload, dict) else {}
        raise RuntimeError(
            'YouTube Data API: all API keys exhausted or invalid | '
            f'code={error.get("code", "unknown")} '
            f'message={str(error.get("message", "no live key"))[:200]}'
        )

    #抓取頻道資訊
    def get_channel_info(self,channel_id):
        self.channel_id=channel_id
        
        domain_url=self.domain_url

        # Each API key has its own daily quota; exhausted keys are skipped
        # (shared with the other endpoints via dead_keys) and the next key is
        # tried before failing the whole collection.
        if not self.youtube_key_list:
            raise RuntimeError('YouTube Data API key list is empty')
        a = self._get_json_rotating(
            f'{domain_url}/channels?part={"snippet,statistics"}&id={channel_id}&key={{key}}'
        )

        if not isinstance(a, dict):
            raise ValueError('YouTube Data API channels.list response must be a JSON object')

        if 'error' in a:
            error = a['error']
            error_code = error.get('code', 'unknown') if isinstance(error, dict) else 'unknown'
            error_message = error.get('message', 'unknown API error') if isinstance(error, dict) else 'unknown API error'
            raise RuntimeError(
                f'YouTube Data API channels.list failed | '
                f'code={error_code} message={error_message}'
            )
        page_info = a.get('pageInfo')
        if not isinstance(page_info, dict) or 'totalResults' not in page_info:
            raise ValueError('YouTube Data API channels.list response is missing pageInfo.totalResults')
        
        if page_info['totalResults'] == 0:
            print(f'[Youtube] API 查無頻道（ID 錯誤或已刪）| channel_id={channel_id}')
        elif page_info['totalResults'] == 1:
            #channel basic info

            a=a['items'][0]
            kind=a['kind']
            channel_name=a['snippet']['title']
            channel_description=a['snippet']['description']
            if 'customUrl' not in a['snippet'].keys():
                fake_id=channel_id
            else:
                fake_id=a['snippet']['customUrl']
                
            created_at=a['snippet']['publishedAt']
            #2020-02-20T08:41:41.734861Z
            created_at=re.sub(string=created_at,pattern=r'\.\d+Z$',repl='Z')
            created_at=format(datetime.datetime.strptime(created_at,'%Y-%m-%dT%H:%M:%SZ')+datetime.timedelta(hours=8),'%Y-%m-%d %H:%M:%S')

            image_url=a['snippet']['thumbnails']['medium']['url']
            
            if 'country' in a['snippet'].keys():
                country=a['snippet']['country']
            else:
                country=''

            #channel statistic info
            view_count=a['statistics']['viewCount']
            
            if 'subscriberCount' in a['statistics'].keys():
                subscriber_count=a['statistics']['subscriberCount']
            else:
                subscriber_count=np.nan
                
            hidden_subscriber_count=a['statistics']['hiddenSubscriberCount']
                
            video_count=a['statistics']['videoCount']

            return pd.DataFrame({
                'kind':kind,
                'channel_id':channel_id,
                'fake_id':fake_id,
                'name':channel_name,
                'description':channel_description,
                'created_at':created_at,
                'image_url':image_url,
                'country':country,
                'view_count':view_count,
                'subscriber_count':subscriber_count,
                'hidden_subscriber_count':hidden_subscriber_count,
                'video_count':video_count,
            },index=[0])
        else:
            raise RuntimeError(f'難道channel_id不是unique_id?請檢查:{channel_id}')
        
    #抓取channel的video id list
    def get_videolist(self,channel_id,max_page=1):
        """
        The propose of function is to get last videolist(video id) for 1 page.
        If max_page is None then to get all.

        channel_id: Unique channel id for youtube
        max_page: Get the last <max_page> th page for video id. If want all,then set max_page=None
        """
        domain_url=self.domain_url

        #首先須先拿到upload_id
        url=f'https://www.googleapis.com/youtube/v3/channels?part=contentDetails&id={channel_id}&key={{key}}'

        a=self._get_json_rotating(url)

        #沒有上傳任何影片
        if 'items' not in a.keys():
            return []
        
        upload_id=a['items'][0]['contentDetails']['relatedPlaylists']['uploads']

        #抓取全部的影片

        #google容忍一次最多可以收集資料的數量
        max_result=50

        url=f'{domain_url}/playlistItems?part=snippet&maxResults={max_result}&playlistId={upload_id}&key={{key}}'

        n_page=1

        if max_page is None:
            max_page=9999

        #判斷是否跳出迴圈
        deter=0

        v_id=[]
        #收集資訊皆忽略，只需要保留videoid，後來會用video api得到更詳細的資訊
        while n_page<= max_page:

            if n_page == 1:
                a=self._get_json_rotating(url)

                #假設發生錯誤
                if 'error' in a.keys():
                    return []

                total_n=a['pageInfo']['totalResults']

                #找到最終頁數，並更新max_page
                temp_n=int(np.ceil(total_n/max_result))

                if max_page<temp_n:
                    max_page=max_page
                else:
                    max_page=temp_n
            else:
                if nextPageToken is not None:
                    a=self._get_json_rotating(f'{url}&pageToken={nextPageToken}')
                else: #沒有下一頁
                    deter=1

            #沒有下一頁跳出迴圈
            if deter == 1 and n_page != 1:
                break

            if 'nextPageToken' in a.keys():
                nextPageToken=a['nextPageToken']
            else:
                nextPageToken=None

            v_id.extend([s['snippet']['resourceId']['videoId'] for s in a['items']])

            n_page=n_page+1

#             print(f'Done page:{n_page-1} and total(page,result)={(max_page,total_n)}. Now token is {nextPageToken}')       

        return v_id
    
    #抓取特定影片資訊(可以一次吃多個，最多50個，video id 必須要是list type)
    def get_videoinfo(self,video_id):
        domain_url=self.domain_url

        assert isinstance(video_id,list),'video_id must be list type.Ex:["7wvNwOPprBE"]'
        
        #整理成最多50個一組
        n_stage=int(np.ceil(len(video_id)/50))
        video_r=[','.join(video_id[(i*50):(i+1)*50]) for i in range(0,n_stage)]
        
        v=[]
        
        for vid_r in video_r:
            url=f'{domain_url}/videos?key={{key}}&part=snippet,statistics,contentDetails&id={vid_r}'

            a=self._get_json_rotating(url)

            if 'error' in a:
                error = a['error'] if isinstance(a['error'], dict) else {}
                raise RuntimeError(
                    f'YouTube Data API videos.list failed | '
                    f'code={error.get("code", "unknown")} message={error.get("message", "unknown API error")}'
                )

            for part in a.get('items', []):
                #video info
                kind=part['kind']
                created_at=part['snippet']['publishedAt']
                created_at=format(datetime.datetime.strptime(created_at,'%Y-%m-%dT%H:%M:%SZ')+datetime.timedelta(hours=8),'%Y-%m-%d %H:%M:%S')
                channel_id=part['snippet']['channelId']
                title=part['snippet']['title']
                description=part['snippet']['description']
                image_url=part['snippet']['thumbnails']['medium']['url']

                if 'tags' in part['snippet'].keys():
                    tags=';'.join(part['snippet']['tags'])
                else:
                    tags=''

                if 'defaultAudioLanguage' in part['snippet'].keys():
                    default_language=part['snippet']['defaultAudioLanguage']
                else:
                    default_language=''
                
                if 'liveBroadcastContent' in part['snippet'].keys():
                    live_broadcast_content=part['snippet']['liveBroadcastContent']
                else:
                    live_broadcast_content=None

                #video statistic info
                if 'viewCount' in part['statistics'].keys():
                    view_count=part['statistics']['viewCount']
                else:
                    view_count=np.nan 
  
                if 'dislikeCount' in part['statistics'].keys():
                    dislike_count=part['statistics']['dislikeCount']
                else:
                    dislike_count=np.nan               

                if 'likeCount' in part['statistics'].keys():
                    like_count=part['statistics']['likeCount']
                else:
                    like_count=np.nan

                if 'commentCount' in part['statistics'].keys():
                    comment_count=part['statistics']['commentCount']
                else:
                    comment_count=np.nan

                #補影片的長度
                if 'contentDetails' in part.keys():
                    duration=part['contentDetails'].get('duration', 0)
                else:
                    duration=None
                    
                v.append(pd.DataFrame({
                        'kind':kind,
                        'channel_id':channel_id,
                        'video_id':part['id'],
                        'created_at':created_at,
                        'title':title,
                        'description':description,
                        'image_url':image_url,
                        'tags':tags,
                        'default_language':default_language,
                        'live_broadcast_content':live_broadcast_content,
                        'view_count':view_count,
                        'like_count':like_count,
                        'dislike_count':dislike_count,
                        'comment_count':comment_count,
                        'duration':duration,
                    },index=[0]))
        
        if len(v) == 0:
            v=pd.DataFrame()
        else:
            v=pd.concat(v)
            v=v.reset_index(drop=True)
        
        return v
    
    #抓取影片留言資訊
    def get_commentinfo(self,video_id,max_page=1):
        domain_url=self.domain_url

        #google容忍一次最多可以收集資料的數量
        max_result=100

        url=f'{domain_url}/commentThreads?key={{key}}&part=snippet&videoId={video_id}&maxResults={max_result}&textFormat=plainText&order=time'

        if max_page is None:
            max_page=99999

        n_page=1

        #判斷是否跳出迴圈
        deter=0
        
        co=[]
        #依據頁數，收集留言
        while n_page<= max_page:
            if n_page == 1:
                a=self._get_json_rotating(url)
                # 註:youtube在commentthread沒有提供正確的result count，因此無法找到最終頁數，更新max_page
            else:
                if nextPageToken is not None:
                    a=self._get_json_rotating(f'{url}&pageToken={nextPageToken}')
                else: #沒有下一頁
                    deter=1

            if 'nextPageToken' in a.keys():
                nextPageToken=a['nextPageToken']
            else:
                nextPageToken=None

            #沒有下一頁跳出迴圈
            if deter == 1 and n_page != 1:
                break

            #假設此影片禁用留言，會產生error
            if 'error' in a.keys():
                return pd.DataFrame()

            for part in a.get('items', []):
                part=part['snippet']
                kind=part['topLevelComment']['kind']
                comment_id=part['topLevelComment']['id']
                content=part['topLevelComment']['snippet']['textOriginal']
                author=part['topLevelComment']['snippet']['authorDisplayName']
                author_image=part['topLevelComment']['snippet']['authorProfileImageUrl']
                author_channel=part['topLevelComment']['snippet']['authorChannelUrl']

                if 'authorChannelId' in part['topLevelComment']['snippet'].keys():
                    author_channel_id=part['topLevelComment']['snippet']['authorChannelId']['value']
                else:
                    author_channel_id=''

                like_count=part['topLevelComment']['snippet']['likeCount']

                created_at=part['topLevelComment']['snippet']['publishedAt']
                created_at=format(datetime.datetime.strptime(created_at,'%Y-%m-%dT%H:%M:%SZ')+datetime.timedelta(hours=8),'%Y-%m-%d %H:%M:%S')

                modified_time=part['topLevelComment']['snippet']['updatedAt']
                modified_time=format(datetime.datetime.strptime(modified_time,'%Y-%m-%dT%H:%M:%SZ')+datetime.timedelta(hours=8),'%Y-%m-%d %H:%M:%S')

                reply_count=part['totalReplyCount']

                co.append(pd.DataFrame({
                    'kind':kind,
                    'video_id':video_id,
                    'comment_id':comment_id,
                    'content':content,
                    'author':author,
                    'author_image':author_image,
                    'author_channel':author_channel,
                    'author_channel_id':author_channel_id,
                    'like_count':like_count,
                    'created_at':created_at,
                    'modified_time':modified_time,
                    'reply_count':reply_count
                },index=[0]))

            n_page=n_page+1

#             print(f'Done page:{n_page-1}. Now token is {nextPageToken}')
    

        if len(co)>0:
            co=pd.concat(co)
            co=co.reset_index(drop=True)
        else:
            co=pd.DataFrame()

        return co   
    
    #抓取留言的留言資訊
    def get_comment_comment(self,parent_id,max_page=1):
        domain_url=self.domain_url

        max_result=100
        url=f'{domain_url}/comments?key={{key}}&part=snippet&maxResults={max_result}&parentId={parent_id}&textFormat=plainText'

        if max_page is None:
            max_page=99999

        n_page=1

        #判斷是否跳出迴圈
        deter=0
        
        cc=[]
        #依據頁數，收集留言的留言
        while n_page<= max_page:
            if n_page == 1:
                a=self._get_json_rotating(url)
                # 註:youtube在commentthread沒有提供正確的result count，因此無法找到最終頁數，更新max_page
            else:
                if nextPageToken is not None:
                    a=self._get_json_rotating(f'{url}&pageToken={nextPageToken}')
                else: #沒有下一頁
                    deter=1

            #沒有下一頁跳出迴圈
            if deter == 1 and n_page != 1:
                break

            if 'nextPageToken' in a.keys():
                nextPageToken=a['nextPageToken']
            else:
                nextPageToken=None

            #留言的留言查詢出錯（例如父留言已刪除）就略過
            if 'error' in a.keys():
                print(f'[Youtube] 留言的留言查詢失敗，略過 | parent_id={parent_id} | '
                      f'{str(a.get("error"))[:200]}')
                return pd.DataFrame()

            for part in a.get('items', []):
                kind=part['kind']
                comment_id=part['id']
                content=part['snippet']['textOriginal']
                author=part['snippet']['authorDisplayName']
                author_image=part['snippet']['authorProfileImageUrl']
                author_channel=part['snippet']['authorChannelUrl']

                if 'authorChannelId' in part['snippet'].keys():
                    author_channel_id=part['snippet']['authorChannelId']['value']
                else:
                    author_channel_id=''

                like_count=part['snippet']['likeCount']

                created_at=part['snippet']['publishedAt']
                created_at=format(datetime.datetime.strptime(created_at,'%Y-%m-%dT%H:%M:%SZ')+datetime.timedelta(hours=8),'%Y-%m-%d %H:%M:%S')

                modified_time=part['snippet']['updatedAt']
                modified_time=format(datetime.datetime.strptime(modified_time,'%Y-%m-%dT%H:%M:%SZ')+datetime.timedelta(hours=8),'%Y-%m-%d %H:%M:%S')

                cc.append(pd.DataFrame({
                    'kind':kind,
                    'source_id':parent_id,
                    'comment_id':comment_id,
                    'content':content,
                    'author':author,
                    'author_image':author_image,
                    'author_channel':author_channel,
                    'author_channel_id':author_channel_id,
                    'like_count':like_count,
                    'created_at':created_at,
                    'modified_time':modified_time,
                },index=[0]))

            n_page=n_page+1

#             print(f'Done page:{n_page-1}. Now token is {nextPageToken}')

        if len(cc)>0:
            cc=pd.concat(cc)
            cc=cc.reset_index(drop=True)
        else:
            cc=pd.DataFrame()

        return cc      

    def update_table(self, df, table_name, diff_table_name, primary_keys, log_record=False):
        delete_count,insert_count=replace_by_keys(df,table_name,diff_table_name,primary_keys,
                                                  conn,cursor,engine)

        if log_record:
            self.delete_count+=delete_count
            self.insert_count+=insert_count

    def etl_process(self):
        try:
            for i in range(0,len(self.channel)):
                parent_id=self.channel['id'].iloc[i]
                self.channel_id=self.channel['channel_id'].iloc[i]
                name=self.channel['name'].iloc[i]
                max_page=self.channel['crawler_page'].iloc[i]
                            
                #得到頻道資訊
                channel_info=self.get_channel_info(channel_id=self.channel_id)

                #得到影片id
                video_list=self.get_videolist(channel_id=self.channel_id,
                                              max_page=max_page)
                
                if len(video_list)>5:
                    video_list=video_list[:10]

                #沒有任一影片時
                if len(video_list) == 0:
                    V=[]
                    co=[]
                    cc=[]
                else:
                    #收集影片資訊
                    V=self.get_videoinfo(video_id=video_list)
                    if V.shape[0]>0:
                        for s in ['view_count','like_count','dislike_count','comment_count']:
                            V[s]=V[s].astype('float')  
                    else:
                        V=[]

                    #收集有留言影片的資訊
                    if not isinstance(V,pd.DataFrame):
                        co=[]
                    else:
                        temp=V[V.comment_count != 0]
                        
                        if temp.shape[0]>0:
                            co=[]

                            for vid in temp.video_id:
                                co.append(self.get_commentinfo(video_id=vid,
                                                               max_page=1))
                                time.sleep(random.randint(3,10)/10)

                            co=pd.concat(co)
                        else:
                            co=[]
                    
                    #是否收集留言的留言
                    if self.bool_comment_comment:
                        #收集留言的留言
                        if not isinstance(co,pd.DataFrame) or len(co) == 0:
                            cc=[]
                        else:
                            temp=co[co.reply_count>0]

                            if temp.shape[0]>0:
                                cc=[]

                                for cid in temp.comment_id:
                                    cc.append(self.get_comment_comment(parent_id=cid,
                                                                       max_page=self.comment_comment_max_page))

                                cc=pd.concat(cc)    
                            else:
                                cc=[]
                    else:
                        cc=[]
                
                print(f'[Youtube] 頻道完成 | name={name} | 本輪 API 次數={self.n_query}')

                if len(channel_info)>0:
                    channel_info=channel_info.reset_index(drop=True)
                    channel_info['create_date']=format(datetime.datetime.now(),'%Y-%m-%d')
                    
                    channel_info=channel_info.where(~channel_info.isnull(),None)
                    channel_info['parent_id']=parent_id

                    self.update_table(
                        df= channel_info, table_name='youtube_infochannel',
                        diff_table_name='youtube_infochannel_diff',
                        primary_keys=['channel_id','create_date']
                    )

                if len(V)>0:
                    V=V.reset_index(drop=True)
                    V=V.astype('object').where(pd.notnull(V),None)
                    V=V.replace(np.nan,None)
                    V['parent_id']=parent_id

                    self.update_table(
                        df= V, table_name='youtube_video',
                        diff_table_name='youtube_video_diff',
                        primary_keys=['video_id','parent_id'],
                        log_record=True
                    )

                if len(co)>0:
                    co=co.reset_index(drop=True)
                    co=co.astype('object').where(pd.notnull(co),None)
                    co=co.replace(np.nan,None)

                    self.update_table(
                        df= co, table_name='youtube_comment',
                        diff_table_name='youtube_comment_diff',
                        primary_keys=['comment_id','video_id']
                    )
                    
                if len(cc)>0:
                    cc=cc.reset_index(drop=True)
                    cc=cc.astype('object').where(pd.notnull(cc),None)
                    cc=cc.replace(np.nan,None)

                    self.update_table(
                        df= cc, table_name='youtube_commentcomment',
                        diff_table_name='youtube_commentcomment_diff',
                        primary_keys=['comment_id','source_id']
                    )
                
                time.sleep(5)
            
            log_record.set_delete_count(self.delete_count)
            print(f'[Youtube] 刪除筆數={self.delete_count}')
            log_record.set_insert_count(self.insert_count)
            print(f'[Youtube] 新增筆數={self.insert_count}')
            after_count=pd.read_sql_query(f'select count(1) as N from {table_name}',engine)['N'].iloc[0]  
            log_record.set_after_count(after_count)
            log_record.success = 1
            
            print(f'[Youtube] 寫入後總筆數={after_count}')
            print('[Youtube] 成功')
        except Exception as e:
            log_record.raise_error(repr(e))
            print(f'[Youtube] 失敗 | {type(e).__name__}: {e}')
            raise e        
        finally:
            self.http_session.close()
            log_record.insert_to_log_record()
            conn.close()
            engine.dispose()

def collect_all_youtube():
    _ensure_runtime()
    process=YoutubeCrawler()
    process.etl_process()
