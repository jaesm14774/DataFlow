import datetime as dt
import json

import pytest

from source_extension import registry

KEY = "twse_quarterly_forecast_variance"


class _Cursor:
    def __init__(self, previous):
        # Newest first. A bare status is its own DAG run; a (status, run) pair
        # lets a test put two attempts in the same run.
        self.previous = previous
        self.writes = []
        self.registry_updates = []

    def execute(self, sql, params=None):
        if sql.lstrip().startswith("SELECT status"):
            self._rows = [
                (item, f"run{i}", i) if isinstance(item, str) else (item[0], item[1], i)
                for i, item in enumerate(self.previous)
            ]
        elif "INSERT INTO source_runs" in sql:
            self.writes.append(params)
        elif "UPDATE source_registry" in sql:
            self.registry_updates.append(params)

    def fetchall(self):
        return self._rows


class _Conn:
    def __init__(self):
        self.commits = 0
        self.rollbacks = 0

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def _csv_error(content_type="text/csv"):
    exc = json.JSONDecodeError("Expecting value", "", 0)
    exc.http_status = 200
    exc.response_content_type = content_type
    exc.response_bytes_received = 686
    return exc


def _defer(previous, exc=None, key=KEY):
    cursor, conn = _Cursor(previous), _Conn()
    result = registry._defer_if_upstream_refreshing(
        cursor, conn, {"source_key": key}, exc or _csv_error(),
        dt.datetime(2026, 12, 9, 7, 30),
    )
    return result, cursor, conn


def test_first_csv_response_is_recorded_as_deferred_not_failed():
    result, cursor, conn = _defer(["success", "success", "success"])

    assert result["status"] == "deferred"
    assert conn.commits == 1
    (written,) = cursor.writes
    assert written[0] == KEY and written[3] == "deferred" and written[4] == 200
    assert "UpstreamRefreshing" in written[14]


def test_deferral_refreshes_last_error():
    _, cursor, _ = _defer(["success"] * 3)

    assert len(cursor.registry_updates) == 1
    assert "UpstreamRefreshing" in cursor.registry_updates[0][0]


def test_airflow_retry_rows_count_once_per_dag_run():
    # run B: retry deferred after a failed try; run A: deferred. Only two runs.
    result, _, _ = _defer([("deferred", "B"), ("failed", "B"), ("deferred", "A")])

    assert result["status"] == "deferred"


def test_current_runs_own_earlier_try_is_not_history(monkeypatch):
    monkeypatch.setattr(registry, "_airflow_lineage", lambda: {"dag_run_id": "R"})
    # Without excluding R, [failed(R), deferred, deferred] would trip the guard.
    result, _, _ = _defer([("failed", "R"), ("deferred", "A"), ("deferred", "B")])

    assert result["status"] == "deferred"


def test_short_history_still_defers():
    result, _, _ = _defer(["deferred"])

    assert result["status"] == "deferred"


def test_persistent_non_success_falls_through_to_a_real_failure():
    result, cursor, conn = _defer(["deferred", "deferred", "failed"])

    assert result is None
    assert cursor.writes == [] and conn.commits == 0


def test_a_recent_success_resets_the_guard():
    result, _, _ = _defer(["deferred", "success", "deferred"])

    assert result["status"] == "deferred"


@pytest.mark.parametrize(
    "key,exc",
    [
        ("twse_company_events", None),  # source not opted in
        (KEY, _csv_error("text/html")),  # HTML block page keeps failing loudly
        (KEY, _csv_error("application/json")),  # truncated JSON is a real fault
        (KEY, ValueError("boom")),  # unrelated exception
    ],
)
def test_anything_else_fails_normally(key, exc):
    result, cursor, _ = _defer(["success"] * 3, exc, key)

    assert result is None
    assert cursor.writes == []


def test_deferred_run_gets_its_own_notice_label():
    pytest.importorskip("pendulum")  # market_signals needs the Airflow image deps
    from source_extension import market_signals

    class Cur:
        def execute(self, sql, params=None):
            pass

        def fetchall(self):
            # source_key, task_id, map_index, status, http_status, source_name,
            # try_number, started_at, id, error_message, row/accepted/rejected/dup,
            # finished_at
            return [(KEY, "ingest_approved_source", 4, "deferred", 200, "TWSE 財測差異",
                     1, None, 1, "UpstreamRefreshing: non-JSON", 0, 0, 0, 0, None)]

    issues = market_signals._source_collection_issues(Cur(), "run", None, "dag")

    assert issues[0].startswith("TWSE 財測差異｜上游暫時回傳非 JSON")
    assert "後處理失敗" not in issues[0]
