from __future__ import annotations

from tests.suites.test_view_data.test_view_data import _options

from pg_anon import PgAnonApp
from pg_anon.cli import build_run_options
from pg_anon.modes.view_data import ViewDataMode

FIRST_FILE = {
    "dictionary": [
        {"schema": "billing", "table": "customer", "fields": {"name": "'A'"}, "sql_condition": "id < 10"},
    ]
}
SECOND_FILE = {"dictionary": [{"schema": "billing", "table": "customer", "fields": {}, "sql_condition": "id < 20"}]}


async def test_condition_of_later_file_is_used_and_fields_of_earlier_file_stay(source_db, db_params, tmp_path):
    first = tmp_path / "a.py"
    second = tmp_path / "b.py"
    first.write_text(repr(FIRST_FILE))
    second.write_text(repr(SECOND_FILE))
    options = build_run_options(
        _options(
            db_params,
            source_db,
            f"{first},{second}",
            ["--schema-name=billing", "--table-name=customer", "--limit=100"],
        )
    )
    executor = ViewDataMode(PgAnonApp(options).context)

    await executor.run()

    assert executor.table_rule["sql_condition"] == "id < 20"
    assert executor.table_rule["fields"] == {"name": "'A'"}
    id_idx = executor.field_names.index("id")
    assert sorted(row[id_idx] for row in executor.data) == list(range(1, 20))
