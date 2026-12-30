"""Re-polling an unchanged source row must not make it look newly updated."""

import inspect
import re

from source_extension import registry


def _update_clause(table):
    source = inspect.getsource(registry.ingest_source)
    statement = source[source.index(f"INSERT INTO {table} ("):]
    statement = statement[:statement.index('"""')]
    return statement.split("ON DUPLICATE KEY UPDATE", 1)[1]


def _assigned_columns(clause):
    # Drop the comparison inside IF(...) so only real assignments remain.
    clause = re.sub(r"updated_at=IF\(.*?updated_at\s*\n\s*\)", "updated_at=IF", clause, flags=re.S)
    return re.findall(r"(\w+)=(?:VALUES\(|IF)", clause)


def test_updated_at_is_assigned_once_and_before_the_columns_it_compares():
    for table in ("source_records", "source_record_fields"):
        columns = _assigned_columns(_update_clause(table))
        assert columns[0] == "updated_at", table
        assert columns.count("updated_at") == 1, table


def test_every_overwritten_column_takes_part_in_the_change_check():
    clause = _update_clause("source_records")
    compared = set(re.findall(r"NOT \((?:BINARY )?(\w+) <=>", clause))
    overwritten = set(_assigned_columns(clause)) - {"updated_at", "observed_at"}
    assert compared == overwritten
    # record_key and record_hash identify the row, so they never change on update.
    assert compared == set(registry.SOURCE_RECORD_VERSION_COLUMNS) - {
        "source_key", "record_key", "record_hash",
    }
