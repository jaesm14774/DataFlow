"""Thread page parser: removed floors are a real empty page, markup drift still fails loudly."""

import pytest

from game.bahamut_collector import parse_thread_page

BOARD_ID = "74934"
ARTICLE_ID = "6231"
TITLE = "<title>【攻略】鳴潮 寶箱探索 @鳴潮 哈啦板 - 巴哈姆特</title>"

# Mirrors a real last page: floors 21-22 deleted by the author, no live article body.
REMOVED_ONLY_HTML = f"""
<html><head>{TITLE}</head><body>
<div class="c-section__main page"><p class="BH-pagebtnA">
  <a href="?page=1&amp;bsn=74934&amp;snA=6231">1</a><a class="pagenow" href="?page=2&amp;bsn=74934&amp;snA=6231">2</a>
</p></div>
<div class="c-section__main c-disable nocontent">
  <div class="c-post__header"><a class="floor tippy-gpbp" data-floor="21">21 樓</a></div>
  <div class="c-article">此文章已由原作者(someone)刪除</div>
</div>
<div class="c-section__main c-disable nocontent">
  <a class="floor tippy-gpbp" data-floor="22">22 樓</a>
  <div>此文章已由板主刪除</div>
</div>
<div class="c-section__main c-editor c-quick-reply">未登入的勇者，要加入 23 樓的討論嗎？</div>
</body></html>
"""

LIVE_AND_REMOVED_HTML = f"""
<html><head>{TITLE}</head><body>
<div class="c-section__main c-post">
  <div class="c-post__header"><a class="floor">樓主</a></div>
  <article class="c-article" id="cf1"><div class="c-article__content">寶箱位置整理</div></article>
</div>
<div class="c-section__main c-disable nocontent"><a class="floor">2 樓</a>已被刪除</div>
</body></html>
"""

# Neither live posts nor removed-floor placeholders: this is what markup drift looks like.
DRIFTED_HTML = f"""
<html><head>{TITLE}</head><body>
<div class="c-section__main page"><p class="BH-pagebtnA"><a href="?page=1&amp;bsn=74934&amp;snA=6231">1</a></p></div>
<div class="c-section__main c-editor c-quick-reply">未登入的勇者，要加入討論嗎？</div>
</body></html>
"""


def test_page_of_only_removed_floors_is_empty_not_drift():
    posts, last_page, removed = parse_thread_page(REMOVED_ONLY_HTML, BOARD_ID, ARTICLE_ID, 2)
    assert posts == []
    assert removed == 2
    assert last_page == 2


def test_removed_floors_do_not_hide_live_posts():
    posts, _, removed = parse_thread_page(LIVE_AND_REMOVED_HTML, BOARD_ID, ARTICLE_ID, 1)
    assert [post.post_id for post in posts] == ["cf1"]
    assert posts[0].post_number == 1
    assert removed == 1


def test_page_with_no_posts_and_no_removed_floors_reports_nothing_found():
    posts, _, removed = parse_thread_page(DRIFTED_HTML, BOARD_ID, ARTICLE_ID, 1)
    assert posts == []
    assert removed == 0


def test_unrecognizable_page_still_raises():
    with pytest.raises(ValueError, match="recognizable"):
        parse_thread_page("<html><head><title>Error</title></head></html>", BOARD_ID, ARTICLE_ID, 1)
