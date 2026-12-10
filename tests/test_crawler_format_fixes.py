"""Offline regression tests for crawler format drift and silent fake-pass fixes."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

import common.config as config

config.user_agent_path = str(Path(__file__).resolve().parents[1] / "dags/common/user_agent.csv")

from news_ch.news_crawler import NewTalk, Reporter, TVBS, TVBS_SaveMoney
from source_extension import adapters, registry


def _html_response(html: str, url: str = "https://example.test", status: int = 200) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp._content = html.encode("utf-8")
    resp.encoding = "utf-8"
    resp.url = url
    return resp


def test_reporter_uses_public_rss_host_and_keeps_article_allowlist(monkeypatch):
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <item>
        <title>報導者測試</title>
        <link>https://www.twreporter.org/a/sample-story-slug</link>
        <pubDate>Tue, 08 Dec 2026 16:00:00 GMT</pubDate>
        <category>國際</category>
      </item>
      <item>
        <title>不合規格外連</title>
        <link>https://evil.example/a/sample-story-slug</link>
        <pubDate>Tue, 08 Dec 2026 16:00:00 GMT</pubDate>
      </item>
    </channel></rss>
    """
    requested = []

    def fake_get(url, **kwargs):
        requested.append(url)
        return _html_response(rss_xml, url=url)

    monkeypatch.setattr(requests, "get", fake_get)
    df = Reporter().get_article_url_from()
    assert requested == ["https://public.twreporter.org/rss/twreporter-rss.xml"]
    assert list(df["article_url"]) == ["https://www.twreporter.org/a/sample-story-slug"]


def test_newtalk_extracts_author_from_meta_jsonld_and_new_dom(monkeypatch):
    url = "https://newtalk.tw/news/view/2026-12-09/1076230"
    html = (
        '<meta property="article:author" content="張柏源">'
        "<h1>標題</h1>"
        '<time datetime="2026-12-09T10:00:00+08:00"></time>'
        '<div itemprop="articleBody"><p>內文第一段。</p></div>'
    )
    monkeypatch.setattr(requests, "get", lambda *a, **kw: _html_response(html, url=url))
    row = NewTalk().get_article_info(url, "", "", "", "").iloc[0]
    assert row["author"] == "張柏源"

    html_dom = (
        "<h1>標題</h1>"
        '<time datetime="2026-12-09T10:00:00+08:00"></time>'
        '<address class="news-article-meta__author">'
        '<a class="author news-article-meta__author-link">林記者</a> 綜合報導</address>'
        '<div itemprop="articleBody"><p>內文。</p></div>'
    )
    monkeypatch.setattr(requests, "get", lambda *a, **kw: _html_response(html_dom, url=url))
    row2 = NewTalk().get_article_info(url, "", "", "", "").iloc[0]
    assert row2["author"] == "林記者"


def test_tvbs_falls_back_to_article_tag_meta_for_keywords(monkeypatch):
    url = "https://news.tvbs.com.tw/life/2846432"
    ld = {
        "@type": "NewsArticle",
        "headline": "霜淇淋買一送一│TVBS新聞網",
        "datePublished": "2026-12-09T12:00:00+08:00",
        "articleBody": "完整中文正文",
        "author": {"name": "記者甲"},
    }
    html = (
        '<meta property="article:tag" content="全家霜淇淋">'
        '<meta property="article:tag" content="買一送一">'
        '<meta property="article:tag" content="全家霜淇淋">'
        '<script type="application/ld+json">' + json.dumps(ld, ensure_ascii=False) + "</script>"
    )
    monkeypatch.setattr(requests, "get", lambda *a, **kw: _html_response(html, url=url))
    row = TVBS().get_article_info(url, "", "", "", "life").iloc[0]
    assert row["keyword"] == "全家霜淇淋;買一送一"


def test_tvbs_save_money_parses_topic_cards_and_rejects_empty_dom():
    html = """
    <div class="page-wrapper flex flex-row">
      <main>
        <div class="flex w-full flex-row gap-3">
          <a href="/life/2846432"><img src="https://news-images.tvbs.com.tw/a.jpg"/></a>
          <a href="/life/2846432">
            <p>全家霜淇淋買一送一</p>
            <p>限時三天咖啡牛乳口味買一送一</p>
          </a>
        </div>
        <div class="flex w-full flex-row gap-3">
          <a href="/life/2926954"><img src="https://news-images.tvbs.com.tw/b.jpg"/></a>
          <a href="/life/2926954">
            <p>12月優惠懶人包</p>
            <p>外送平台與速食折扣整理</p>
          </a>
        </div>
      </main>
      <aside class="flex flex-1 flex-col gap-3">
        <a href="/life/4055456"><p>最嘴硬4星座曝光</p></a>
        <a href="/life/4063198"><p>4生肖健康長壽</p></a>
      </aside>
    </div>
    """
    cards = TVBS_SaveMoney._parse_topic_cards(html)
    assert len(cards) == 2
    assert [c["article_id"] for c in cards] == ["2846432", "2926954"]
    assert cards[0]["article_url"] == "https://news.tvbs.com.tw/life/2846432"
    assert cards[0]["title"] == "全家霜淇淋買一送一"
    assert "限時三天" in cards[0]["brief_content"]
    assert cards[1]["title"] == "12月優惠懶人包"

    assert TVBS_SaveMoney._parse_topic_cards("<html><body><p>Access Denied</p></body></html>") == []


def test_twse_trading_attention_rwd_contract_and_parser():
    source = next(
        s for s in registry.SOURCE_DEFINITIONS if s["source_key"] == "twse_trading_attention_daily"
    )
    assert adapters.validate_source_contract(source)
    assert source["endpoint_url"] == "https://www.twse.com.tw/rwd/zh/announcement/notice?response=json"

    payload = {
        "stat": "OK",
        "fields": ["編號", "證券代號", "證券名稱", "累計次數", "注意交易資訊", "日期", "收盤價", "本益比"],
        "data": [
            [1, "2330", "台積電", "1", "最近六個營業日累積收盤價漲幅達30%", "115.12.09", "1050.00", "25.30"],
        ],
    }
    rows = adapters._twse_trading_attention_rwd_rows(payload)
    assert len(rows) == 1
    record = adapters._normalize_market_record(source, rows[0])
    assert record is not None
    assert record["entity_id"] == "2330"
    assert record["event_type"] == "trading_attention_notice"
    assert record["effective_date"] == dt.date(2026, 12, 9)
    assert record["quality_status"] == "ok"

    # Layout drift or non-OK stat must fail loudly
    with pytest.raises(ValueError, match="field layout changed"):
        adapters._twse_trading_attention_rwd_rows({**payload, "fields": ["改版欄位"]})
    with pytest.raises(ValueError, match="not OK"):
        adapters._twse_trading_attention_rwd_rows({**payload, "stat": "ERROR"})


def test_money101_parser_handles_new_product_card_and_fails_on_drift(monkeypatch):
    # Prevent Discord token file lookup on import in offline environment
    import lib.notify as notify_mod

    monkeypatch.setattr(notify_mod, "discord_notifier", lambda *a, **kw: MagicMock())
    import importlib
    import credit_cards.money101_crawler as m101

    importlib.reload(m101)

    card_html = """
    <div data-component="product-card" data-product-uid="TW.CC.TEST">
      <h2>🌟共享通路最高10%</h2>
      <div data-component="product-card-header">
        <a href="/信用卡/產品/測試卡"><img src="https://img.test/card.webp" alt="測試銀行 測試卡"/></a>
        <h3><a href="/信用卡/產品/測試卡">測試銀行 測試卡</a></h3>
      </div>
      <p data-component="offer-countdown"><span class="material-symbols-outlined">x</span><span>快閃倒數 3 週</span></p>
      <div class="my-6 grid">
        <div><div class="mhg-alpha-caption">國內消費回饋</div><span class="alpha-bullet-2">最高 10 %</span></div>
        <div><div class="mhg-alpha-caption">海外消費回饋</div><span class="alpha-bullet-2">3.3 %</span></div>
      </div>
      <div data-component="section-gifts">
        <span class="mhg-alpha-bullet-2">Money101 獨家好禮</span>
        <div data-gift-uid="gift1"><img src="https://img.test/gift.webp"/><p>宜睿即享券 NT$1200</p></div>
      </div>
      <ul><li><span class="cms-rich-text">一般消費 0.3% 回饋無上限</span></li></ul>
      <div class="mhg-alpha-body-2">年費: NT$1,500起</div>
    </div>
    """
    cards = m101.parse_money101_cards(card_html)
    assert len(cards) == 1
    card = cards[0]
    assert card["card_name"] == "測試銀行 測試卡"
    assert card["apply_url"] == "https://www.money101.com.tw/信用卡/產品/測試卡"
    assert json.loads(card["rewards"]) == {"國內消費回饋": "最高 10 %", "海外消費回饋": "3.3 %"}
    assert "宜睿即享券 NT$1200" in card["signup_bonus"]
    assert "一般消費 0.3% 回饋無上限" in card["detail_info"]
    assert "快閃倒數 3 週" in card["keyword"]

    with pytest.raises(ValueError, match="找不到任何 product-card"):
        m101.parse_money101_cards("<html><body>empty</body></html>")

    empty_attrs_html = '<div data-component="product-card"><h3>測試卡</h3></div>'
    with pytest.raises(ValueError, match="rewards 與 detail_info 全部為空"):
        m101.parse_money101_cards(empty_attrs_html)


def test_game_parsers_clean_titles_and_reject_empty_dom(monkeypatch):
    from game import new_releases, pre_registration

    assert new_releases.clean_google_play_title("「REPLACED」圖示圖片") == "REPLACED"
    assert new_releases.clean_google_play_title("Icon image Planet of Lana") == "Planet of Lana"

    fg_html = """
    <ul>
      <li>
        <a href="/news/detail/83842/call-of-juarez">
          <span>遊戲資訊</span>
          <img src="https://img.4gamers.com.tw/news-image/cover.jpg"/>
          <h3>Steam限免：西部射擊《Call of Juarez》</h3>
          <img src="https://img.4gamers.com.tw/avatar-picture/author.jpg"/>
        </a>
      </li>
    </ul>
    """
    fg_items = new_releases.parse_4gamers_new_releases(fg_html)
    assert len(fg_items) == 1
    assert fg_items[0]["title"] == "Steam限免：西部射擊《Call of Juarez》"
    assert fg_items[0]["game_id"] == "4gamers_83842"
    assert "news-image/cover.jpg" in fg_items[0]["img"]

    # Bahamut GN-lbox2B must ignore outer GN-lbox2 Google News links
    bh_html = """
    <div class="BH-lbox GN-lbox2">
      <a href="https://news.google.com/source?q=gamer.com.tw">訂閱 Google News</a>
      <div class="GN-lbox2B">
        <div class="GN-lbox2E">
          <a href="//gnn.gamer.com.tw/detail.php?sn=316437">
            <img src="https://p2.bahamut.com.tw/cover.jpg"/>
          </a>
        </div>
        <div>
          <h1 class="GN-lbox2D">
            <div class="platform-tag_list">多平台</div>
            <a href="//gnn.gamer.com.tw/detail.php?sn=316437">《阿索拉：星之祈願》專訪</a>
            <img src="https://i2.bahamut.com.tw/bit.gif"/>
            <span>51 人推！</span>
          </h1>
        </div>
      </div>
    </div>
    """
    bh_items = new_releases.parse_bahamut_new_releases(bh_html)
    assert len(bh_items) == 1
    assert bh_items[0]["game_id"] == "bahamut_316437"
    assert bh_items[0]["title"] == "《阿索拉：星之祈願》專訪"
    assert bh_items[0]["game_url"] == "https://gnn.gamer.com.tw/detail.php?sn=316437"
    assert bh_items[0]["img"] == "https://p2.bahamut.com.tw/cover.jpg"

    with pytest.raises(ValueError):
        new_releases.parse_google_play_new_releases("<html></html>")
    with pytest.raises(ValueError):
        new_releases.parse_bahamut_new_releases("<html></html>")
    with pytest.raises(ValueError):
        new_releases.parse_4gamers_new_releases("<html></html>")
    with pytest.raises(ValueError):
        pre_registration.parse_qooapp_pre_registration("<html></html>")

    # Partial source failure must raise RuntimeError instead of fake-passing
    monkeypatch.setattr(new_releases, "fetch_google_play_new_releases", lambda: [{"game_id": "1", "game_url": "https://a"}])
    monkeypatch.setattr(new_releases, "fetch_bahamut_new_releases", lambda: (_ for _ in ()).throw(ValueError("DOM changed")))
    monkeypatch.setattr(new_releases, "fetch_4gamers_new_releases", lambda: [{"game_id": "2", "game_url": "https://b"}])
    with pytest.raises(RuntimeError, match="bahamut"):
        new_releases.fetch_new_releases_details(ti=MagicMock())


def test_stock_empty_and_earning_call_guardrails(monkeypatch):
    from stock import collect_logic, earning_call_notify

    # Empty deal info / margin trade must raise RuntimeError instead of fake-passing
    deal = collect_logic.StockAllCodeDailyDealInfoCollectProcess.__new__(
        collect_logic.StockAllCodeDailyDealInfoCollectProcess
    )
    deal._type = "twse"
    deal.result = []
    with pytest.raises(RuntimeError, match="未收集到任何股票資料"):
        deal.save()

    margin = collect_logic.StockMarginTradeCollectProcess.__new__(
        collect_logic.StockMarginTradeCollectProcess
    )
    margin.result = []
    with pytest.raises(RuntimeError, match="未收集到任何融資融券資料"):
        margin.save()

    # Earning call: explicit no-data marker returns empty DF, format drift raises ValueError
    ec = earning_call_notify.StockEarningCallCollectProcess.__new__(
        earning_call_notify.StockEarningCallCollectProcess
    )
    ec.simulate_request = lambda event: {"text": "<html><body>查無符合條件資料</body></html>"}
    empty_df = ec.get_earnings_call("2026", "12")
    assert empty_df.empty

    ec.simulate_request = lambda event: {"text": "<html><body><div>Unexpected Redesign</div></body></html>"}
    with pytest.raises(ValueError, match="MOPS 回傳無表格"):
        ec.get_earnings_call("2026", "12")


def test_write_new_releases_always_clears_tmp_and_marks_success(monkeypatch):
    from game import new_releases

    replaced_tables = {}
    fake_conn = MagicMock()
    fake_cursor = MagicMock()
    fake_engine = MagicMock()
    monkeypatch.setattr(
        new_releases,
        "get_sql_from_config",
        lambda db: (fake_conn, fake_cursor, fake_engine),
    )

    monkeypatch.setattr(pd, "read_sql_query", lambda *a, **kw: pd.DataFrame([{"N": 10}]))
    existing = pd.DataFrame([{"game_id": "g1", "game_url": "https://a"}])
    monkeypatch.setattr(pd, "read_sql", lambda *a, **kw: existing)

    def fake_to_sql(self, name, con, if_exists="fail", index=True):
        replaced_tables[name] = (if_exists, len(self))

    monkeypatch.setattr(pd.DataFrame, "to_sql", fake_to_sql)

    recorded_success = []

    class FakeLogRecord:
        def __init__(self, *a, **kw):
            self.success = 0

        def set_before_count(self, v): pass
        def set_insert_count(self, v): pass
        def set_delete_count(self, v): pass
        def set_after_count(self, v): pass
        def set_update_count(self, v): pass
        def raise_error(self, msg): pass

        def insert_to_log_record(self):
            recorded_success.append(self.success)

    monkeypatch.setattr(new_releases, "BaseLogRecord", FakeLogRecord)

    ti = MagicMock()
    ti.xcom_pull.return_value = [
        {"title": "A", "game_url": "https://a", "img": "https://i", "game_id": "g1", "source": "google_play"}
    ]
    new_releases.write_new_releases_to_sql(ti=ti)

    assert replaced_tables["new_releases_tmp"] == ("replace", 0)
    assert recorded_success == [1]
    fake_conn.close.assert_called_once()
    fake_engine.dispose.assert_called_once()
