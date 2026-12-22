"""Threads or pages deleted at the source must not block the crawl queue."""

import pytest
import requests

from game import bahamut_collector as collector

TITLE = "<title>【攻略】測試 哈啦板 - 巴哈姆特</title>"
LIVE_HTML = f"""
<html><head>{TITLE}</head><body><div class="c-section__main c-post">
  <a class="floor">樓主</a><article class="c-article" id="cf1">內文</article>
</div></body></html>
"""


def _article(article_id, next_page=1, page_count=None):
    return (
        "game-x", "X", "100", "X 哈啦板", f"{collector.BASE_URL}/B.php?bsn=100",
        article_id, f"{collector.BASE_URL}/C.php?bsn=100&snA={article_id}",
        "標題", "guide", "[]", next_page, page_count,
    )


class FakeDatabase:
    """Serves the queue once, then empty, and records UPDATE statements."""

    def __init__(self, articles):
        self.batches = [articles]
        self.queue_sql = ""
        self.updates = []

    def execute(self, sql, params=()):
        if "SELECT a.game_key" in sql:
            self.queue_sql = sql
        elif "UPDATE game_knowledge_articles" in sql:
            self.updates.append((" ".join(sql.split()), params))

    def fetchall(self):
        return self.batches.pop(0) if self.batches else []

    def commit(self):
        pass


class FakeClient:
    request_count = 0

    def __init__(self, statuses):
        self.statuses = statuses

    def get_text(self, url):
        for marker, status in self.statuses.items():
            if marker in url:
                response = requests.Response()
                response.status_code = status
                raise requests.HTTPError(f"{status} for {url}", response=response)
        return LIVE_HTML


@pytest.fixture
def stored(monkeypatch):
    records = []
    monkeypatch.setattr(collector, "_thread_grant", lambda *args: (1, 1, 1, 1, 0))
    monkeypatch.setattr(collector, "_upsert_record", lambda conn, cur, rec: records.append(rec))
    return records


@pytest.mark.parametrize("status", [404, 410])
def test_gone_first_page_marks_thread_removed_and_continues(stored, status):
    db = FakeDatabase([_article("1"), _article("2")])
    pages = collector._collect_thread_pages(db, db, FakeClient({"snA=1&": status}))

    assert pages == 2
    sql, params = db.updates[0]
    assert "content_status = 'source_removed'" in sql
    assert "posts_complete" not in sql
    assert params[-1] == "1"
    assert [record["article_external_id"] for record in stored] == ["2"]
    assert "a.content_status <> 'source_removed'" in db.queue_sql


@pytest.mark.parametrize("page_count, next_page, final", [(2, 2, 1), (3, 3, 0)])
def test_gone_later_page_is_skipped_but_thread_is_kept(stored, page_count, next_page, final):
    db = FakeDatabase([_article("1", next_page=2, page_count=page_count), _article("2")])
    collector._collect_thread_pages(db, db, FakeClient({"snA=1&page=2": 410}))

    sql, params = db.updates[0]
    assert "source_removed" not in sql
    assert params[:3] == (next_page, page_count, final)
    assert [record["article_external_id"] for record in stored] == ["2"]


def test_other_http_errors_still_fail_the_run(stored):
    db = FakeDatabase([_article("1"), _article("2")])
    with pytest.raises(requests.HTTPError):
        collector._collect_thread_pages(db, db, FakeClient({"snA=1&": 500}))
    assert db.updates == [] and stored == []
