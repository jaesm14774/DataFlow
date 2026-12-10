import re
from urllib.parse import urljoin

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

database_name = 'game'
_NEW_RELEASES_COLUMNS = ['title', 'game_url', 'img', 'game_id', 'source']


def _get_chrome_driver():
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


def clean_google_play_title(raw_alt):
    """清理 Google Play 圖示 alt 文字（英文 'Icon image ...' 與繁中 '「...」圖示圖片'）。"""
    title = str(raw_alt or '').replace('Icon image ', '').strip()
    match = re.fullmatch(r'「(.+)」圖示圖片', title)
    if match:
        title = match.group(1).strip()
    return title


def parse_google_play_new_releases(html):
    soup = BeautifulSoup(html, 'lxml')
    domain_url = 'https://play.google.com'
    games = []

    for part in soup.find_all('div', {'role': 'listitem'}):
        img_tag = part.find('img')
        link_tag = part.find('a')
        if not img_tag or not link_tag:
            continue

        title = clean_google_play_title(img_tag.get('alt', ''))
        href = link_tag.get('href', '').strip()
        game_url = urljoin(domain_url, href)
        img = (img_tag.get('srcset', '') or img_tag.get('src', '')).strip()
        game_id = game_url.split('id=')[-1].split('&')[0] if 'id=' in game_url else ''

        if title and game_url and img and game_id:
            games.append({
                'title': title[:255],
                'game_url': game_url[:1024],
                'img': img[:1024],
                'game_id': game_id[:128],
                'source': 'google_play',
            })

    if not games:
        raise ValueError('Google Play 新上架遊戲頁未解析到任何遊戲（網頁結構可能變更）')
    return games


def fetch_google_play_new_releases():
    url = 'https://play.google.com/store/apps/collection/promotion_3000791_new_releases_games?hl=zh_TW'
    driver = _get_chrome_driver()
    try:
        driver.get(url)
        WebDriverWait(driver, 20).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, 'div[role="listitem"]'))
        )
        return parse_google_play_new_releases(driver.page_source)
    finally:
        driver.quit()


def parse_bahamut_new_releases(html):
    soup = BeautifulSoup(html, 'lxml')
    domain_url = 'https://gnn.gamer.com.tw'
    detail_href_re = re.compile(r'detail\.php\?sn=(\d+)|/gnn/detail/(\d+)')
    games = []
    seen_ids = set()

    # 新版巴哈姆特 GNN 列表項目為 div.GN-lbox2B（舊版為 GN-lbox3B）；
    # 必須精準鎖定新聞卡片，避免誤抓外層容器 GN-lbox2 的 Google News 訂閱連結。
    news_items = soup.select('div.GN-lbox2B, div.GN-lbox3B')
    print(f'[新上架遊戲] 巴哈姆特：找到 {len(news_items)} 個新聞卡片元素')

    for item in news_items:
        if len(games) >= 30:
            break
        title_heading = (
            item.find('h1', class_='GN-lbox2D')
            or item.find('p', class_='GN-lbox3B_title')
            or item.find(['h1', 'h2', 'h3'])
        )
        link_tag = (
            title_heading.find('a', href=detail_href_re) if title_heading else None
        ) or item.find('a', href=detail_href_re)
        if not link_tag:
            continue

        raw_href = (link_tag.get('href') or '').strip()
        sn_match = detail_href_re.search(raw_href)
        if not sn_match:
            continue
        sn = sn_match.group(1) or sn_match.group(2)
        if sn in seen_ids:
            continue

        game_url = 'https:' + raw_href if raw_href.startswith('//') else urljoin(domain_url, raw_href)

        title = link_tag.get_text(' ', strip=True)
        if not title and title_heading:
            title = title_heading.get_text(' ', strip=True)
        if not title:
            continue

        img_tag = item.select_one('div.GN-lbox2E img') or item.find('img')
        img = ''
        if img_tag:
            candidate = (img_tag.get('src', '') or img_tag.get('data-src', '')).strip()
            if candidate and not candidate.endswith('bit.gif'):
                if candidate.startswith('//'):
                    img = 'https:' + candidate
                elif not candidate.startswith('http'):
                    img = urljoin(domain_url, candidate)
                else:
                    img = candidate

        seen_ids.add(sn)
        games.append({
            'title': title[:255],
            'game_url': game_url[:1024],
            'img': img[:1024],
            'game_id': f'bahamut_{sn}'[:128],
            'source': 'bahamut',
        })

    if not games:
        raise ValueError('巴哈姆特 GNN 頁未解析到任何新聞（網頁結構可能變更）')
    return games


def fetch_bahamut_new_releases():
    url = 'https://gnn.gamer.com.tw/'
    driver = _get_chrome_driver()
    try:
        driver.get(url)
        WebDriverWait(driver, 20).until(
            EC.presence_of_element_located((By.TAG_NAME, 'body'))
        )
        return parse_bahamut_new_releases(driver.page_source)
    finally:
        driver.quit()


def parse_4gamers_new_releases(html):
    soup = BeautifulSoup(html, 'lxml')
    domain_url = 'https://www.4gamers.com.tw'
    games = []
    seen_ids = set()

    # 新版 4Gamers 以 <li><a href="/news/detail/..."><h3>標題</h3>...</a></li> 呈現；
    # 優先取主新聞列表（排除輪播 swiper），避免第一個 <span> 被誤抓成「遊戲資訊」分類標籤。
    all_links = soup.select('a[href*="/news/detail/"]')
    list_links = [
        a for a in all_links
        if a.find_parent('li') is not None and not a.find_parent(class_=re.compile('swiper'))
    ]
    if not list_links:
        list_links = all_links
    print(f'[新上架遊戲] 4Gamers：找到 {len(list_links)} 個 /news/detail/ 列表連結')

    for link_tag in list_links:
        if len(games) >= 30:
            break
        raw_href = (link_tag.get('href') or '').strip()
        if not raw_href:
            continue
        game_url = urljoin(domain_url, raw_href)

        id_match = re.search(r'/news/detail/(\d+)', game_url)
        if not id_match:
            continue
        raw_id = id_match.group(1)
        if raw_id in seen_ids:
            continue

        container = link_tag.find_parent('li') or link_tag.parent or link_tag
        title_tag = (
            link_tag.find('h3')
            or link_tag.find('h2')
            or link_tag.find('h1')
            or container.find('h3')
            or container.find('h2')
        )
        title = title_tag.get_text(' ', strip=True) if title_tag else ''
        if not title:
            continue

        img = ''
        for img_tag in container.find_all('img'):
            candidate = (
                img_tag.get('src', '') or img_tag.get('data-src', '') or img_tag.get('data-lazy-src', '')
            ).strip()
            if not candidate or 'avatar-picture' in candidate:
                continue
            img = urljoin(domain_url, candidate)
            break

        seen_ids.add(raw_id)
        games.append({
            'title': title[:255],
            'game_url': game_url[:1024],
            'img': img[:1024],
            'game_id': f'4gamers_{raw_id}'[:128],
            'source': '4gamers',
        })

    if not games:
        raise ValueError('4Gamers 新聞頁未解析到任何文章（網頁結構可能變更）')
    return games


def fetch_4gamers_new_releases():
    url = 'https://www.4gamers.com.tw/news'
    driver = _get_chrome_driver()
    try:
        driver.get(url)
        WebDriverWait(driver, 20).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, 'a[href*="/news/detail/"]'))
        )
        return parse_4gamers_new_releases(driver.page_source)
    finally:
        driver.quit()


def fetch_new_releases_details(**kwargs):
    all_games = []
    source_errors = {}

    for label, fetcher in (
        ('google_play', fetch_google_play_new_releases),
        ('bahamut', fetch_bahamut_new_releases),
        ('4gamers', fetch_4gamers_new_releases),
    ):
        try:
            items = fetcher()
            print(f'[新上架遊戲] {label} 收集到 {len(items)} 筆')
            all_games.extend(items)
        except Exception as exc:
            source_errors[label] = f'{type(exc).__name__}: {exc}'
            print(f'[新上架遊戲] {label} 收集失敗 | {source_errors[label]}')

    if source_errors:
        raise RuntimeError(f'新上架遊戲來源收集失敗（拒絕靜默假通過）: {source_errors}')

    df = pd.DataFrame(all_games)
    df = df.drop_duplicates(subset=['game_id'], keep='first')
    df = df.drop_duplicates(subset=['game_url'], keep='first')
    all_games = df.to_dict('records')
    print(f'[新上架遊戲] 去重後總共 {len(all_games)} 筆')

    kwargs['ti'].xcom_push(key='new_releases_details', value=all_games)


def write_new_releases_to_sql(**kwargs):
    games = kwargs['ti'].xcom_pull(key='new_releases_details', task_ids='fetch_new_releases_details')
    if not games:
        raise ValueError('新上架遊戲 XCom 資料為空，拒絕寫入 0 筆並標記成功')

    df = pd.DataFrame(games)
    app_name = 'game_new_releases'
    table_name = 'new_releases'

    conn, cursor, engine = get_sql_from_config(database_name)
    log_record = BaseLogRecord(app_name=app_name)
    new_df = pd.DataFrame(columns=_NEW_RELEASES_COLUMNS)
    try:
        before_count = pd.read_sql_query(f'SELECT COUNT(id) AS N FROM {table_name}', engine)['N'].iloc[0]
        log_record.set_before_count(before_count)
        print(f'[新上架遊戲] 處理前總數={before_count}')

        df = df.drop_duplicates(subset=['game_id'], keep='first')
        df = df.drop_duplicates(subset=['game_url'], keep='first')
        df['title'] = df['title'].astype(str).str[:255]

        existing_ids = pd.read_sql(f'SELECT game_id FROM {table_name}', con=engine)
        new_df = df[~df['game_id'].isin(existing_ids['game_id'])]

        if not new_df.empty:
            new_df.to_sql(table_name, con=engine, if_exists='append', index=False)
        # 無論是否有新遊戲都覆寫 tmp 表，避免無新資料時重覆推播前一天舊清單
        new_df.to_sql(f'{table_name}_tmp', con=engine, if_exists='replace', index=False)

        log_record.set_insert_count(len(new_df))
        log_record.set_delete_count(0)
        log_record.set_after_count(before_count + len(new_df))
        log_record.set_update_count(0)
        log_record.success = 1
        print(f'[新上架遊戲] DB 寫入完成 | insert={len(new_df)}')
    except Exception as e:
        log_record.raise_error(f'新上架遊戲，寫入資料庫失敗 : {e}')
        raise
    finally:
        log_record.insert_to_log_record()
        conn.close()
        engine.dispose()
        kwargs['ti'].xcom_push(key='new_releases_count', value=len(new_df))


def notify_new_releases(**kwargs):
    conn, cursor, engine = get_sql_from_config(database_name)
    notify = discord_notifier('遊戲')
    try:
        new_games_df = pd.read_sql('SELECT * FROM new_releases_tmp', con=engine)
        if new_games_df.empty:
            print('[新上架遊戲] 本輪無新上架遊戲，略過通知')
            return
        for _, game in new_games_df.iterrows():
            source_name = (
                '巴哈姆特' if game.get('source') == 'bahamut'
                else '4Gamers' if game.get('source') == '4gamers'
                else '新上架遊戲'
            )
            message = f"【{source_name}】\n標題: {game['title']}\n連結: {game['game_url']}\n"
            notify.notify(message)
        print(f'[新上架遊戲] 已推播 {len(new_games_df)} 則通知')
    finally:
        conn.close()
        engine.dispose()
