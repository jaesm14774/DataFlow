"""Board listing parser: both row layouts, and pagination that ignores in-thread page links."""

import pytest

from game.bahamut_collector import parse_board_threads

BOARD_ID = "23805"

# Hand-written to mirror the two row layouts Bahamut serves on B.php.
LISTING_HTML = """
<html><head><title>神魔之塔 哈啦板 - 巴哈姆特</title></head><body>
<table>
  <tr class="b-list__row b-list-item b-imglist-item">
    <td class="b-list__summary"><p class="b-list__summary__sort">攻略心得</p></td>
    <td class="b-list__main">
      <a href="C.php?bsn=23805&amp;snA=732485&amp;tnum=4">
        <div class="imglist-text"><div class="b-list__tile">
          <div class="b-list__summary__mark">達人</div>
          <p class="b-list__main__title" href="C.php?bsn=23805&amp;snA=732485&amp;tnum=4">【攻略】十二月挑戰任務</p>
        </div>
        <p class="b-list__brief">影片攻略請參考</p></div>
      </a>
    </td>
  </tr>
  <tr class="b-list__row">
    <td class="b-list__summary"><p class="b-list__summary__sort">攻略心得</p></td>
    <td class="b-list__main">
      <a class="b-list__main__title" href="C.php?bsn=23805&amp;snA=594573&amp;tnum=629">【心得】長篇整理</a>
      <span class="b-list__main__pages">
        <a href="C.php?bsn=23805&amp;snA=594573&amp;tnum=629&amp;page=30">30</a>
        <a href="C.php?bsn=23805&amp;snA=594573&amp;tnum=629&amp;page=31">31</a>
      </span>
    </td>
  </tr>
  <tr class="b-list__row b-list-item b-imglist-item">
    <td class="b-list__summary"><p class="b-list__summary__sort">綜合討論</p></td>
    <td class="b-list__main">
      <a href="C.php?bsn=23805&amp;snA=700001&amp;tnum=3">
        <p class="b-list__main__title">【閒聊】今天抽卡</p>
      </a>
    </td>
  </tr>
</table>
<p class="BH-pagebtnA">
  <a href="?page=2&amp;bsn=23805">2</a><a href="?page=3&amp;bsn=23805">3</a>
  <a href="?page=499&amp;bsn=23805">499</a>
</p>
<a href="C.php?bsn=23805&amp;snA=7202&amp;tnum=47013&amp;page=2351">2351</a>
</body></html>
"""


def test_parses_thumbnail_and_plain_guide_rows():
    entries, _ = parse_board_threads(LISTING_HTML, BOARD_ID)
    by_id = {entry.article_id: entry for entry in entries}

    assert set(by_id) == {"732485", "594573"}

    thumb = by_id["732485"]
    assert thumb.article_url == "https://forum.gamer.com.tw/C.php?bsn=23805&snA=732485&tnum=4"
    assert thumb.title == "【攻略】十二月挑戰任務"
    assert thumb.article_type == "guide"

    plain = by_id["594573"]
    # The title link, not one of the row's in-thread page jump links.
    assert plain.article_url == "https://forum.gamer.com.tw/C.php?bsn=23805&snA=594573&tnum=629"
    assert plain.title == "【心得】長篇整理"


def test_last_page_ignores_in_thread_page_links():
    _, last_page = parse_board_threads(LISTING_HTML, BOARD_ID)
    assert last_page == 499


def test_rows_without_any_thread_link_fail_loudly():
    drifted = """
    <html><head><title>神魔之塔 哈啦板 - 巴哈姆特</title></head><body><table>
      <tr class="b-list__row"><td class="b-list__summary__sort">攻略心得</td>
        <td><span class="b-list__main__title">【攻略】改版後的標題</span></td></tr>
    </table></body></html>
    """
    with pytest.raises(ValueError, match="no thread title link"):
        parse_board_threads(drifted, BOARD_ID)


def test_empty_board_is_not_an_error():
    empty = "<html><head><title>新板 哈啦板 - 巴哈姆特</title></head><body></body></html>"
    assert parse_board_threads(empty, BOARD_ID) == ([], 1)
