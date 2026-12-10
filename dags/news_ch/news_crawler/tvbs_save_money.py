import json
import re
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from sqlalchemy import text

from news_ch.news_crawler.base_process import *
from news_ch.news_crawler.tvbs import _news_article_nodes, _published_time


class TVBS_SaveMoney(NewsLogic):
    _source = 'tvbs_優惠好康情報'
    _domain_url = 'https://news.tvbs.com.tw'
    _topic_url = 'https://news.tvbs.com.tw/topics/life/841'
    _page = 1
    _article_href_re = re.compile(r'^(?:https://news\.tvbs\.com\.tw)?/([a-z]+)/(\d{5,9})(?:$|\?)')

    def parse_json(self, soup_format_str):
        json_str = soup_format_str.text.strip()
        json_str = re.sub(string=json_str, pattern=r'\n\s+|\s+\n', repl='')
        return json.loads(json_str)

    @classmethod
    def _parse_topic_cards(cls, html_text):
        """Parse article cards from TVBS topic SSR page (/topics/life/841)."""
        soup = BeautifulSoup(html_text, 'lxml')
        cards = []
        seen_ids = set()

        # Topic cards are direct flex-row containers holding the thumbnail link and text link
        # for a single article; sidebar "hot news" sits in a flex-col list and must be excluded.
        for card in soup.select('div.flex-row'):
            card_links = []
            card_ids = set()
            for link in card.find_all('a', href=True):
                href = (link.get('href') or '').strip()
                match = cls._article_href_re.match(href)
                if match:
                    card_links.append((link, href, match.group(2)))
                    card_ids.add(match.group(2))

            if len(card_ids) != 1:
                continue

            article_id = next(iter(card_ids))
            if article_id in seen_ids:
                continue

            href = card_links[0][1]
            paragraphs = [
                p.get_text(' ', strip=True)
                for p in card.find_all('p')
                if p.get_text(' ', strip=True)
            ]
            if paragraphs:
                title = paragraphs[0]
                brief_content = paragraphs[1] if len(paragraphs) > 1 else title
            else:
                text_candidates = [
                    lnk.get_text(' ', strip=True)
                    for lnk, _, _ in card_links
                    if lnk.get_text(' ', strip=True)
                ]
                title = text_candidates[0] if text_candidates else ''
                brief_content = title
            if not title:
                continue

            img_el = card.find('img')
            img_url = ''
            if img_el:
                img_url = (
                    img_el.get('data-original')
                    or img_el.get('data-src')
                    or img_el.get('src')
                    or ''
                ).strip()

            seen_ids.add(article_id)
            cards.append({
                'article_id': article_id,
                'title': title[:512],
                'brief_content': brief_content[:1024],
                'img_url': img_url[:1024],
                'article_url': urljoin(cls._domain_url, href),
            })

        return cards

    def _fetch_article_metadata(self, article_url):
        """Fetch author and published timestamp from a TVBS article page JSON-LD."""
        response = requests.get(article_url, headers=self._headers, timeout=self._timeout)
        response.raise_for_status()
        soup = BeautifulSoup(response.content, 'lxml')
        json_data = None
        for script in soup.find_all('script', {'type': 'application/ld+json'}):
            try:
                payload = json.loads(script.string or script.get_text())
            except (TypeError, ValueError):
                continue
            json_data = next(_news_article_nodes(payload), None)
            if json_data:
                break
        json_data = json_data or {}

        created_at = _published_time(
            json_data.get('datePublished') or json_data.get('dateCreated')
        )
        author_value = json_data.get('author')
        if isinstance(author_value, list):
            author_value = author_value[0] if author_value else None
        author = (
            author_value.get('name', '')
            if isinstance(author_value, dict)
            else str(author_value or '')
        ).strip()
        return author, created_at

    def get_article_url_from(self):
        from lib.get_sql import get_sql_from_config

        response = requests.get(self._topic_url, headers=self._headers, timeout=self._timeout)
        response.raise_for_status()

        cards = self._parse_topic_cards(response.content)
        if not cards:
            raise ValueError(
                f'[中文新聞-TVBS] 優惠好康專題頁未找到任何文章卡片（頁面結構可能變更）| url={self._topic_url}'
            )

        article_ids = [card['article_id'] for card in cards]
        existing_meta = {}
        conn = engine = None
        try:
            conn, _, engine = get_sql_from_config('news_ch')
            placeholders = ', '.join(f':id_{i}' for i in range(len(article_ids)))
            params = {f'id_{i}': aid for i, aid in enumerate(article_ids)}
            query = text(
                f"""
                select article_id, author, created_at, title, substring(content, 1, 100) as brief_content,
                       img as img_url, article_url
                from news
                where source = 'TVBS' and article_id in ({placeholders})
                order by created_at desc
                """
            )
            existing_df = pd.read_sql_query(query, engine, params=params)
            for _, row in existing_df.iterrows():
                aid = str(row['article_id'])
                if aid not in existing_meta:
                    existing_meta[aid] = row.to_dict()
        finally:
            if conn is not None:
                conn.close()
            if engine is not None:
                engine.dispose()

        rows = []
        for card in cards:
            aid = card['article_id']
            meta_row = existing_meta.get(aid)
            if meta_row:
                author = str(meta_row.get('author') or '').strip()
                created_at = meta_row.get('created_at')
                brief = card['brief_content'] or str(meta_row.get('brief_content') or '')
                img_url = card['img_url'] or str(meta_row.get('img_url') or '')
            else:
                try:
                    author, created_at = self._fetch_article_metadata(card['article_url'])
                except Exception as exc:
                    print(
                        f'[中文新聞-TVBS] 單篇優惠文章中繼資料抓取失敗 | '
                        f'url={card["article_url"]} | {type(exc).__name__}: {exc}'
                    )
                    continue
                brief = card['brief_content']
                img_url = card['img_url']

            if created_at is None or pd.isna(created_at):
                continue

            rows.append({
                'article_id': aid,
                'author': author[:128],
                'created_at': created_at,
                'title': card['title'][:512],
                'brief_content': brief[:1024],
                'views': None,
                'img_url': img_url[:1024],
                'article_url': card['article_url'][:1024],
                'create_time': self._now_time,
                'source': self._source,
            })

        if not rows:
            raise ValueError(
                f'[中文新聞-TVBS] 優惠好康專題頁卡片均無法取得有效時間 | '
                f'cards={len(cards)} url={self._topic_url}'
            )

        df = pd.DataFrame(rows)
        df['created_at'] = pd.to_datetime(df['created_at'])
        df = df.sort_values(['created_at'], ascending=False).reset_index(drop=True)
        return df
