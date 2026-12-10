import datetime
import hashlib
import json
import re
import time
from functools import wraps
from urllib.parse import quote, urljoin

import pandas as pd
from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

from common.config import chrome_driver_path
from lib.get_sql import get_sql_from_config
from lib.log_process_execution import BaseLogRecord
from lib.notify import discord_notifier

app_name = 'credit_cards'
database_name = 'crawler'
table_name = 'credit_cards'
notification_table_name = 'credit_cards_notification'
source = 'Money101'
BASE_URL = 'https://www.money101.com.tw'

# 初始化 log
log_record = BaseLogRecord(app_name=app_name)

conn = cursor = engine = None


def _ensure_database_connection():
    global conn, cursor, engine
    if conn is None or not getattr(conn, 'open', False):
        conn, cursor, engine = get_sql_from_config(database_name)


def _close_database_connection():
    global conn, cursor, engine
    if conn is not None and getattr(conn, 'open', False):
        conn.close()
    if engine is not None:
        engine.dispose()
    conn = cursor = engine = None


def _with_database_connection(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        _ensure_database_connection()
        try:
            return function(*args, **kwargs)
        finally:
            _close_database_connection()
    return wrapped


# 設定 Discord token
notify = discord_notifier('信用卡')


def _get_chrome_driver():
    """初始化 Chrome WebDriver"""
    chrome_options = Options()
    chrome_options.add_argument('--headless')
    chrome_options.add_argument('--no-sandbox')
    chrome_options.add_argument('--disable-dev-shm-usage')
    chrome_options.add_argument('--disable-gpu')
    chrome_options.add_argument('--window-size=1920,1080')
    chrome_options.add_argument(
        '--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
        'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
    )
    service = Service(chrome_driver_path)
    return webdriver.Chrome(service=service, options=chrome_options)


def _clean_text(text):
    return re.sub(r'\s+', ' ', str(text or '').replace('\u200b', ' ').replace('\xa0', ' ')).strip()


def extract_card_info(part):
    """解析單張 Money101 信用卡的 HTML 區塊（支援新版 data-component='product-card' 與舊版結構）。"""
    header = part.find(attrs={'data-component': 'product-card-header'}) or part
    card_name_el = header.find('h3') or part.find('h3')
    if not card_name_el:
        return None
    card_name = _clean_text(card_name_el.get_text(' ', strip=True))
    if not card_name:
        return None

    # 1. 卡面圖片（優先取卡片 header 內圖片，避免誤抓贈品圖）
    img_el = header.find('img') or part.find('img')
    img_url = (img_el.get('src', '') or img_el.get('data-src', '')).strip() if img_el else ''
    if img_url.startswith('/'):
        img_url = urljoin(BASE_URL, img_url)

    # 2. 卡片關鍵字標籤（新版頂部 badge h2 + 倒數標籤；舊版 div.inline-flex p）
    about_tags = []
    for badge in part.find_all('h2'):
        txt = _clean_text(badge.get_text(' ', strip=True))
        if txt and txt not in about_tags:
            about_tags.append(txt)
    countdown = part.find(attrs={'data-component': 'offer-countdown'})
    if countdown:
        # 略過 material-symbols icon glyph span
        spans = [
            _clean_text(sp.get_text(' ', strip=True))
            for sp in countdown.find_all('span')
            if 'material-symbols' not in ' '.join(sp.get('class') or [])
        ]
        countdown_txt = ' '.join(s for s in spans if s)
        if countdown_txt and countdown_txt not in about_tags:
            about_tags.append(countdown_txt)
    if not about_tags:
        for tag in part.select('div.inline-flex p'):
            txt = _clean_text(tag.get_text(' ', strip=True))
            if txt and txt not in about_tags:
                about_tags.append(txt)
    about_tags_str = '; '.join(about_tags)

    # 3. 現金回饋 / 紅利屬性資訊（新版 grid 內 mhg-alpha-caption + alpha-bullet-2；舊版 productAttribute）
    reward_info = {}
    for caption in part.select('div.mhg-alpha-caption'):
        parent_col = caption.parent
        if parent_col is None:
            continue
        title = _clean_text(caption.get_text(' ', strip=True))
        val_el = parent_col.select_one('span.alpha-bullet-2') or parent_col.select_one('span.mhg-alpha-bullet-2')
        if title and val_el:
            value = _clean_text(val_el.get_text(' ', strip=True))
            if value:
                reward_info[title] = value
    if not reward_info:
        for element in part.find_all('div', {'data-selector-type': 'productAttribute'}):
            title_el = element.find('dt')
            value_el = element.find('span', {'data-property-name': 'attributeValue'})
            if title_el and value_el:
                title = _clean_text(title_el.get_text(' ', strip=True))
                value = _clean_text(value_el.get_text(' ', strip=True))
                if title and value:
                    reward_info[title] = value

    # 4. 首刷禮 / 獨家好禮 / 銀行優惠（新版 section-gifts；舊版 div.offer）
    signup_bonus_data = []
    for section in part.find_all(attrs={'data-component': 'section-gifts'}):
        section_heading_el = section.select_one('span.mhg-alpha-bullet-2')
        section_heading = _clean_text(section_heading_el.get_text(' ', strip=True)) if section_heading_el else '通路限定禮'
        gift_cards = section.find_all(attrs={'data-gift-uid': True})
        if gift_cards:
            for gift in gift_cards:
                gift_title_el = gift.find('p')
                gift_title = _clean_text(
                    gift_title_el.get_text(' ', strip=True) if gift_title_el else gift.get('data-gift-uid', '')
                )
                gift_img_el = gift.find('img')
                gift_img = (gift_img_el.get('src', '') if gift_img_el else '').strip()
                if gift_title:
                    signup_bonus_data.append(f'[{section_heading}] {gift_title}' + (f' ({gift_img})' if gift_img else ''))
        else:
            desc_el = section.select_one('.cms-rich-text')
            desc_txt = _clean_text(desc_el.get_text(' ', strip=True)) if desc_el else ''
            if desc_txt:
                signup_bonus_data.append(f'[{section_heading}] {desc_txt}')
    if not signup_bonus_data:
        for offer in part.select('div.offer, div[data-module-id*="offer"]'):
            title_node = offer.find('span', {'data-property-name': 'offer-gift-title'})
            bonus_title = _clean_text(title_node.get_text(strip=True)) if title_node else '通路限定禮'
            bonus_date = '詳見官網'
            date_label = offer.find('p', string=lambda x: x and '截止日' in x)
            if date_label:
                date_val = date_label.find_next('p')
                if date_val:
                    bonus_date = _clean_text(date_val.get_text(strip=True))
            offer_img_el = offer.find('img')
            offer_img = offer_img_el.get('src', '') if offer_img_el else ''
            signup_bonus_data.append(f'優惠: {bonus_title}, 截止日期: {bonus_date}, 圖片: {offer_img}')

    # 5. 產品連結 / 申請網址（將相對路徑補成完整 HTTPS URL）
    apply_url = ''
    apply_btn = part.find(attrs={'data-property-target': True})
    if apply_btn:
        apply_url = (apply_btn.get('data-property-target') or '').strip()
    if not apply_url:
        a_tag = card_name_el.find('a', href=True) or header.find('a', href=True) or part.find('a', href=True)
        if a_tag:
            apply_url = (a_tag.get('href') or '').strip()
    if apply_url.startswith('/'):
        apply_url = urljoin(BASE_URL, apply_url)

    # Keep the historical name-based ID when it fits the schema. For
    # long titles, use a deterministic compact ID instead of overflowing
    # credit_cards.card_id (varchar(256)).
    card_id = quote(card_name)
    if len(card_id) > 256:
        card_identity = apply_url or card_name
        card_id = hashlib.sha256(card_identity.encode('utf-8')).hexdigest()

    # 6. 產品分析與信用卡詳情（新版 ul li span.cms-rich-text + div.mhg-alpha-body-2；舊版 ul.list-disc）
    detail_parts = []
    for li in part.select('ul li span.cms-rich-text'):
        txt = _clean_text(li.get_text(' ', strip=True))
        if txt and txt not in detail_parts:
            detail_parts.append(txt)
    for body_item in part.select('div.mhg-alpha-body-2'):
        txt = _clean_text(body_item.get_text(' ', strip=True))
        if txt and txt not in detail_parts:
            detail_parts.append(txt)
    if not detail_parts:
        detail_el = part.find('ul', class_=lambda x: x and 'list-disc' in x)
        if detail_el:
            txt = _clean_text(detail_el.get_text(separator=' | ', strip=True))
            if txt:
                detail_parts.append(txt)
    detail_text = ' | '.join(detail_parts)

    return {
        'card_id': card_id,
        'card_name': card_name[:64],
        'keyword': about_tags_str[:256],
        'rewards': json.dumps(reward_info, ensure_ascii=False),
        'signup_bonus': '\n'.join(signup_bonus_data)[:4096],
        'detail_info': detail_text,
        'img': img_url[:1024],
        'apply_url': apply_url[:1024],
    }


def parse_money101_cards(page_source):
    """從 Money101 信用卡列表頁 HTML 解析所有產品卡片，結構失效時明確拋錯。"""
    soup = BeautifulSoup(page_source, 'lxml')
    card_containers = soup.select('div[data-component="product-card"]')
    print(f'[Money101] 新版選擇器找到 {len(card_containers)} 個產品卡片 (data-component="product-card")')

    if not card_containers:
        card_containers = soup.find_all('div', {'data-module-id': 'results-page-product-card'})
        print(f'[Money101] 舊版選擇器找到 {len(card_containers)} 個產品卡片 (data-module-id="results-page-product-card")')

    if not card_containers:
        raise ValueError(
            'Money101 網頁結構已變更：找不到任何 product-card 卡片容器'
        )

    data = []
    for idx, container in enumerate(card_containers, start=1):
        card_dict = extract_card_info(container)
        if card_dict:
            data.append(card_dict)
        else:
            print(f'[Money101] 警告：第 {idx} 個卡片容器缺少卡片名稱，略過')

    if not data:
        raise ValueError('Money101 卡片容器解析後為空（0 張信用卡）')

    populated_rewards = sum(1 for item in data if item['rewards'] not in ('', '{}'))
    populated_details = sum(1 for item in data if item['detail_info'])
    if populated_rewards == 0 and populated_details == 0:
        raise ValueError(
            f'Money101 卡片內文選擇器可能已失效：共 {len(data)} 張卡，'
            f'但 rewards 與 detail_info 全部為空'
        )

    return data


def fetch_card_data(**kwargs):
    """主進入點：爬取網頁並推送到 Airflow XCom；失敗時明確拋錯，不再靜默回傳空陣列。"""
    url = f'{BASE_URL}/%E4%BF%A1%E7%94%A8%E5%8D%A1/%E5%85%A8%E9%83%A8'
    driver = None

    try:
        print(f'[Money101] 開始抓取信用卡資料: {url}')
        driver = _get_chrome_driver()
        driver.get(url)

        wait = WebDriverWait(driver, 30)
        wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, 'div[data-component="product-card"]')))
        time.sleep(3)

        # 滾動頁面以觸發懶加載
        for _ in range(3):
            driver.execute_script('window.scrollTo(0, document.body.scrollHeight);')
            time.sleep(2)
            driver.execute_script('window.scrollTo(0, 0);')
            time.sleep(1)
        driver.execute_script('window.scrollTo(0, document.body.scrollHeight);')
        time.sleep(2)

        print(f'[Money101] 頁面標題: {driver.title}')
        data = parse_money101_cards(driver.page_source)
        print(f'[Money101] 成功解析 {len(data)} 張信用卡資訊')

        if 'ti' in kwargs:
            kwargs['ti'].xcom_push(key='credit_card_data', value=data)
        return data
    except Exception as e:
        print(f'[Money101] 抓取失敗 | {type(e).__name__}: {e}')
        raise
    finally:
        if driver:
            driver.quit()


@_with_database_connection
def write_to_sql(**kwargs):
    data = kwargs['ti'].xcom_pull(key='credit_card_data', task_ids='fetch_card_data')
    if not data:
        raise ValueError('Money101 returned no credit-card records')

    df = pd.DataFrame(data)
    df = df.drop_duplicates(['card_id'])
    df['source'] = source

    try:
        existing_ids = pd.read_sql(f'SELECT card_id, create_time FROM {table_name}', con=engine)
        before_count = len(existing_ids)
        log_record.set_before_count(before_count)
        existing_ids['create_time'] = pd.to_datetime(existing_ids['create_time']).dt.date

        six_months_ago = (datetime.datetime.now() - datetime.timedelta(days=180)).date()

        old_card_id = existing_ids[existing_ids['create_time'] <= six_months_ago]['card_id']
        old_data = df[df['card_id'].isin(old_card_id)]
        new_df = df[~df['card_id'].isin(existing_ids['card_id'])]
        new_df = pd.concat([new_df, old_data], ignore_index=True)

        new_df = new_df.drop_duplicates(['card_id'])
        new_df.loc[:, ['card_id', 'source']].to_sql(f'{table_name}_diff', engine, index=False, if_exists='replace')

        delete_sql = f"""
        delete target from {table_name} as target
        where exists (
        select *
        from {table_name}_diff source
        where source.card_id=target.card_id and source.source=target.source
        )
        """
        delete_count = cursor.execute(delete_sql)
        conn.commit()

        if not new_df.empty:
            new_df.to_sql(table_name, engine, index=False, if_exists='append')

        log_record.set_insert_count(len(new_df))
        log_record.set_delete_count(delete_count)
        log_record.set_after_count(before_count + len(new_df) - delete_count)
        log_record.set_update_count(0)
        log_record.success = 1
        print(f'[Money101] DB 寫入完成 | insert={len(new_df)} delete={delete_count}')
    except Exception as e:
        log_record.raise_error(f'信用卡，寫入資料庫失敗 : {e}')
        raise
    finally:
        log_record.insert_to_log_record()


@_with_database_connection
def notify_new_card(**kwargs):
    already_notified = pd.read_sql(
        f'SELECT card_id, source, notification_time FROM {notification_table_name}', con=engine
    )
    df = pd.read_sql(f'SELECT * FROM {table_name}', con=engine)

    six_months_ago = (datetime.datetime.now() - datetime.timedelta(days=180)).date()

    merged_df = df.merge(already_notified, on=['card_id', 'source'], how='left', indicator=True)
    new_cards = merged_df[merged_df['_merge'] == 'left_only']

    insert_data = []
    for _, row in new_cards.iterrows():
        create_time = row['create_time'].date()
        if create_time <= six_months_ago:
            continue

        message = f"卡片名稱: {row['card_name']}\t {row['img']}\n"
        message += "\n關於這張卡片的標籤:\n"
        message += f"\t- {row['keyword']}\n"
        message += "\n回饋資訊:\n"

        for k, v in json.loads(row['rewards'] or '{}').items():
            message += f"\t{k}: {v}\n"

        if row['signup_bonus']:
            message += f"優惠活動詳情:\n{row['signup_bonus']}\n\n"

        message += f"\n產品特色:\n\t{row['detail_info']}\n\n"

        if row['apply_url']:
            message += f"\n申請網址: {row['apply_url']}\n\n\n\n"

        notify.notify(message)
        insert_data.append((row['card_id'], row['source'], create_time, datetime.datetime.now()))

    if insert_data:
        insert_sql = (
            f"INSERT INTO {notification_table_name} "
            f"(card_id, source, create_time, notification_time) VALUES (%s, %s, %s, %s)"
        )
        cursor.executemany(insert_sql, insert_data)
        conn.commit()
