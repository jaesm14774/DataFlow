"""三大法人 collector: a trading day without rows from either market must fail, never write nothing.

Production symptom: whole sessions are missing from 三大法人買賣. The silent paths covered here are an
empty 上櫃 table (上市 alone was written and the task succeeded) and a save() that skipped 0 rows.
"""
import datetime as dt
import importlib.util
import os

import pytest

from stock import collect_logic as cl
from stock import institutional

DAY = dt.date(2026, 11, 25)
ROC = "115/11/25"
TWSE_FIELDS = [
    "證券代號", "證券名稱",
    "外陸資買進股數(不含外資自營商)", "外陸資賣出股數(不含外資自營商)", "外陸資買賣超股數(不含外資自營商)",
    "外資自營商買進股數", "外資自營商賣出股數", "外資自營商買賣超股數",
    "投信買進股數", "投信賣出股數", "投信買賣超股數", "自營商買賣超股數",
    "自營商買進股數(自行買賣)", "自營商賣出股數(自行買賣)", "自營商買賣超股數(自行買賣)",
    "自營商買進股數(避險)", "自營商賣出股數(避險)", "自營商買賣超股數(避險)", "三大法人買賣超股數",
]


def twse_payload(**changes):
    row = ["2330 ", "台積電", "1,000", "400", "600", "10", "0", "10", "50", "20", "30", "5",
           "7", "4", "3", "3", "1", "2", "645"]
    payload = {"stat": "OK", "date": "20261125", "fields": TWSE_FIELDS, "data": [row]}
    payload.update(changes)
    return payload


def tpex_payload(rows=None, date=ROC, fields=None):
    # 外陸資, 外資自營商, 外資及陸資合計, 投信, 自營自行, 自營避險, 自營合計, 三大合計
    row = ["6488", "環球晶", "100", "40", "60", "1", "0", "1", "101", "40", "61",
           "20", "5", "15", "8", "2", "6", "4", "1", "3", "12", "3", "9", "85"]
    table = {"date": date, "fields": fields or institutional._TPEX_FIELDS,
             "data": [row] if rows is None else rows}
    return {"stat": "ok", "date": "20261125", "tables": [table, {}]}


def legacy_tpex_payload():
    row = ["6488", "環球晶", "100", "40", "60", "20", "5", "15", "9",
           "8", "2", "6", "4", "1", "3", "84"]
    table = {"date": "106/01/06", "fields": institutional._TPEX_LEGACY_FIELDS, "data": [row]}
    return {"stat": "ok", "tables": [{}, table]}


class Response:
    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


def collector(monkeypatch, twse, tpex, day=DAY):
    obj = object.__new__(cl.StockThreeMainInvestorCollectProcess)
    obj.now_time = dt.datetime.combine(day, dt.time(16, 10))
    monkeypatch.setattr(cl.requests, "get", lambda *args, **kwargs: Response(twse))
    monkeypatch.setattr(cl.requests, "post", lambda *args, **kwargs: Response(tpex))
    return obj


def test_both_markets_are_converted_and_combined(monkeypatch):
    obj = collector(monkeypatch, twse_payload(), tpex_payload())
    obj.collect()
    rows = obj.result.set_index("證券代號")
    assert list(rows.index) == ["2330", "6488"]
    assert set(rows["資料日期"]) == {"2026-11-25"}
    assert rows.loc["2330", "外資買賣超股數"] == 610
    assert rows.loc["6488", "外資買進股數"] == 101  # the 外資及陸資 subtotal is not added twice
    assert rows.loc["6488", "投信買賣超股數"] == 15
    assert rows.loc["6488", "三大法人買賣超股數"] == 85


@pytest.mark.parametrize(
    "twse, tpex, message",
    [
        ({"stat": "很抱歉，沒有符合條件的資料!", "total": 0}, tpex_payload(), "上市三大法人沒有資料.*沒有符合條件"),
        (twse_payload(data=[]), tpex_payload(), "上市三大法人沒有資料"),
        (twse_payload(date="20261124"), tpex_payload(), "上市三大法人回應日期不符"),
        (twse_payload(), tpex_payload(rows=[]), "上櫃三大法人沒有資料"),
        (twse_payload(), {"stat": "ok", "tables": []}, "上櫃三大法人沒有資料"),
        (twse_payload(), tpex_payload(date="115/11/24"), "上櫃三大法人回應日期不符"),
        (twse_payload(), tpex_payload(fields=["代號", "名稱"]), "上櫃三大法人欄位版面改變"),
    ],
)
def test_a_session_missing_either_market_fails_the_task(monkeypatch, twse, tpex, message):
    obj = collector(monkeypatch, twse, tpex)
    with pytest.raises(institutional.InstitutionalSourceError, match=message):
        obj.collect()


@pytest.mark.parametrize("market", ["twse", "tpex"])
@pytest.mark.parametrize("bad", ["--", "", None])
def test_a_non_numeric_cell_fails_instead_of_being_summed_as_zero(monkeypatch, market, bad):
    twse, tpex = twse_payload(), tpex_payload()
    if market == "twse":
        twse["data"][0][8] = bad                # 投信買進股數
    else:
        tpex["tables"][0]["data"][0][-1] = bad  # 三大法人買賣超股數
    obj = collector(monkeypatch, twse, tpex)
    with pytest.raises(institutional.InstitutionalSourceError, match="非數字格.*2026-11-25"):
        obj.collect()


def test_a_failed_session_writes_nothing_and_logs_the_source_status(monkeypatch):
    obj = collector(monkeypatch, twse_payload(), tpex_payload(rows=[]))
    errors, writes = [], []

    class Log:
        success = 0

        def raise_error(self, message):
            errors.append(message)

        def insert_to_log_record(self):
            pass

    obj.log_record, obj.app_name = Log(), "stock_three_main_investor"
    obj.replace_by_keys = lambda *args, **kwargs: writes.append(args)
    obj.end = lambda: None
    with pytest.raises(institutional.InstitutionalSourceError):
        obj.process()
    assert not writes and obj.log_record.success == 0
    assert "上櫃三大法人沒有資料" in errors[0]


def test_saving_zero_rows_is_an_error(monkeypatch):
    obj = collector(monkeypatch, twse_payload(), tpex_payload())
    obj.collect()
    obj.result = obj.result.iloc[0:0]
    with pytest.raises(institutional.InstitutionalSourceError, match="寫入 0 筆"):
        obj.save()


def test_the_2017_tpex_layout_keeps_every_investor_group(monkeypatch):
    day = dt.date(2017, 1, 6)
    twse = twse_payload(date="20170106")
    obj = collector(monkeypatch, twse, legacy_tpex_payload(), day=day)
    obj.collect()
    row = obj.result.set_index("證券代號").loc["6488"]
    assert (row["外資買進股數"], row["外資賣出股數"], row["外資買賣超股數"]) == (100, 40, 60)
    assert (row["投信買進股數"], row["投信買賣超股數"]) == (20, 15)
    assert (row["自營商買進股數"], row["自營商賣出股數"], row["自營商買賣超股數"]) == (12, 3, 9)
    assert row["三大法人買賣超股數"] == 84
    assert row["資料日期"] == "2017-01-06"


def test_backfill_uses_the_official_tpex_dealer_totals(monkeypatch):
    path = os.path.join(os.path.dirname(__file__), "..", "tools", "backfill_institutional_trades.py")
    spec = importlib.util.spec_from_file_location("backfill_institutional_trades", path)
    backfill = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(backfill)

    obj = collector(monkeypatch, twse_payload(), tpex_payload())
    obj.collect()
    frame = obj.result.copy()
    backfill.use_official_dealer_totals(frame, institutional.tpex_frame(tpex_payload(), DAY))
    rows = frame.set_index("證券代號")
    assert (rows.loc["6488", "自營商買進股數"], rows.loc["6488", "自營商賣出股數"]) == (12, 3)
    assert (rows.loc["2330", "自營商買進股數"], rows.loc["2330", "自營商賣出股數"]) == (10, 5)


def load_backfill():
    path = os.path.join(os.path.dirname(__file__), "..", "tools", "backfill_institutional_trades.py")
    spec = importlib.util.spec_from_file_location("backfill_institutional_trades", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def repair_fixture(monkeypatch, tmp_path):
    """官方有 2330、6488 兩列；庫內 2330 的投信與合計壞掉、6488 的自營買賣是翻倍值。"""
    from sqlalchemy import create_engine, text

    backfill = load_backfill()
    monkeypatch.setattr(backfill, "BACKUP_DIR", str(tmp_path / "backup"))
    obj = collector(monkeypatch, twse_payload(), tpex_payload())
    obj.collect()
    fresh = obj.result.copy()
    backfill.use_official_dealer_totals(fresh, institutional.tpex_frame(tpex_payload(), DAY))

    engine = create_engine(f"sqlite:///{tmp_path / 'db.sqlite'}")
    numeric = ", ".join(f"{column} INTEGER" for column in backfill.NUMERIC_COLUMNS)
    with engine.begin() as connection:
        connection.execute(text(
            f"CREATE TABLE {backfill.TABLE} (id INTEGER PRIMARY KEY, 資料日期 TEXT, 證券代號 TEXT, "
            f"證券名稱 TEXT, {numeric})"))
    old = fresh.copy().astype(object)
    old.loc[old["證券代號"] == "2330", "投信買進股數"] = 0
    old.loc[old["證券代號"] == "2330", "三大法人買賣超股數"] = None
    for column in backfill.DOUBLED_COLUMNS:
        old.loc[old["證券代號"] == "6488", column] *= 2
    with engine.begin() as connection:
        old.to_sql(backfill.TABLE, connection, index=False, if_exists="append")
    db = type("Db", (), {"engine": engine})()

    def stored():
        with engine.connect() as connection:
            return backfill.read_stored(connection, DAY)

    return backfill, db, fresh, stored


def test_diff_separates_broken_values_from_the_known_dealer_doubling(monkeypatch, tmp_path):
    backfill, _, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    summary, _ = backfill.diff_day(fresh, stored(), {"6488"})
    assert summary["null_to_value"] == {"三大法人買賣超股數": 1}
    assert summary["changed"] == {"投信買進股數": 1}
    assert (summary["broken_rows"], summary["expected_doubled_rows"], summary["verdict"]) == (1, 1, "需修正")


def test_replace_day_backs_up_the_old_rows_and_writes_the_official_ones(monkeypatch, tmp_path):
    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    before = stored()
    row = backfill.replace_day(db, DAY, fresh, before)
    assert (row["deleted_rows"], row["inserted_rows"]) == (2, 2)
    assert backfill.diff_day(fresh, stored(), set())[0]["verdict"] == "一致"
    with open(row["backup"], encoding="utf-8-sig") as handle:
        assert len(handle.read().splitlines()) == 3


def test_replace_day_rolls_back_when_the_written_rows_do_not_match(monkeypatch, tmp_path):
    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    before = stored()

    def mismatch(*_):
        raise RuntimeError("寫入後核對不符")

    monkeypatch.setattr(backfill, "check_written", mismatch)
    with pytest.raises(RuntimeError, match="核對不符"):
        backfill.replace_day(db, DAY, fresh, before)
    assert stored().equals(before)


def test_replace_day_refuses_a_shorter_response(monkeypatch, tmp_path):
    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    before = stored()
    with pytest.raises(RuntimeError, match="少於庫內"):
        backfill.replace_day(db, DAY, fresh.iloc[:1], before)
    assert stored().equals(before)


def test_insert_missing_day_only_adds_absent_codes(monkeypatch, tmp_path):
    from sqlalchemy import text

    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    backfill.replace_day(db, DAY, fresh, stored())
    with db.engine.begin() as connection:
        connection.execute(text(f"DELETE FROM {backfill.TABLE} WHERE 證券代號 = '6488'"))
    kept = stored()
    row = backfill.insert_missing_day(db, DAY, fresh, kept)
    assert row["inserted_rows"] == 1
    after = stored()
    assert after[after["證券代號"] == "2330"].reset_index(drop=True).equals(kept)


def test_insert_missing_day_keeps_rows_that_carry_the_known_dealer_doubling(monkeypatch, tmp_path):
    from sqlalchemy import text

    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    backfill.replace_day(db, DAY, fresh, stored())
    with db.engine.begin() as connection:
        connection.execute(text(
            f"UPDATE {backfill.TABLE} SET 自營商買進股數 = 自營商買進股數 * 2 WHERE 證券代號 = '6488'"))
        connection.execute(text(f"DELETE FROM {backfill.TABLE} WHERE 證券代號 = '2330'"))
    kept = stored()
    row = backfill.insert_missing_day(db, DAY, fresh, kept, {"6488"})
    assert row["inserted_rows"] == 1
    after = stored()
    assert after[after["證券代號"] == "6488"].reset_index(drop=True).equals(kept)


def test_replace_day_does_not_drop_stored_only_codes_unless_told_to(monkeypatch, tmp_path):
    from sqlalchemy import text

    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    with db.engine.begin() as connection:
        connection.execute(text(f"UPDATE {backfill.TABLE} SET 證券代號 = '9999' WHERE 證券代號 = '6488'"))
    before = stored()
    with pytest.raises(RuntimeError, match="只在庫內"):
        backfill.replace_day(db, DAY, fresh, before)
    assert stored().equals(before)
    backfill.replace_day(db, DAY, fresh, before, drop_stored_only=True)
    assert set(stored()["證券代號"]) == {"2330", "6488"}


def test_stored_codes_only_replace_fixes_values_without_adding_codes(monkeypatch, tmp_path):
    from sqlalchemy import text

    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    with db.engine.begin() as connection:
        connection.execute(text(f"DELETE FROM {backfill.TABLE} WHERE 證券代號 = '6488'"))
    before = stored()
    limited = backfill.limit_to_stored_codes(fresh, before)
    backfill.replace_day(db, DAY, limited, before)
    after = stored()
    assert list(after["證券代號"]) == ["2330"]
    assert backfill.diff_day(limited, after, set())[0]["verdict"] == "一致"


def test_archived_codes_are_not_added_back_but_stored_ones_are_still_updated(monkeypatch, tmp_path):
    from sqlalchemy import text

    backfill, db, fresh, stored = repair_fixture(monkeypatch, tmp_path)
    with db.engine.begin() as connection:
        connection.execute(text(f"DELETE FROM {backfill.TABLE} WHERE 證券代號 = '6488'"))
    kept = backfill.leave_out_archived(fresh, stored(), {"6488", "2330"})
    assert list(kept["證券代號"].str.strip()) == ["2330"]


def test_only_an_explicit_no_data_answer_from_both_markets_marks_a_phantom_day():
    backfill = load_backfill()
    twse = {"stat": "很抱歉，沒有符合條件的資料!"}
    tpex = {"stat": "ok", "date": "20261125", "tables": [{"date": ROC, "data": []}, {}]}
    assert backfill.official_says_no_data(twse, tpex, DAY)
    assert not backfill.official_says_no_data(twse_payload(), tpex, DAY)
    assert not backfill.official_says_no_data(twse, tpex_payload(), DAY)
    assert not backfill.official_says_no_data({"stat": "請稍後再試"}, tpex, DAY)
    assert not backfill.official_says_no_data(twse, {"stat": "ok", "date": "20261125", "tables": []}, DAY)


def test_delete_day_backs_up_before_removing_every_row(monkeypatch, tmp_path):
    backfill, db, _, stored = repair_fixture(monkeypatch, tmp_path)
    row = backfill.delete_day(db, DAY, stored())
    assert row["deleted_rows"] == 2 and stored().empty
    with open(row["backup"], encoding="utf-8-sig") as handle:
        assert len(handle.read().splitlines()) == 3
