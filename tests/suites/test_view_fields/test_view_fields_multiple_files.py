from __future__ import annotations

from tests.suites.test_view_fields.test_view_fields import _options

from pg_anon import PgAnonApp
from pg_anon.cli import build_run_options
from pg_anon.modes.view_fields import ViewFieldsMode

FIRST_FILE = {"dictionary": [{"schema": "hr", "table": "employee", "fields": {"email": "'A'", "phone": "'P'"}}]}
SECOND_FILE = {"dictionary": [{"schema": "hr", "table": "employee", "fields": {"email": "'B'", "ssn": "'S'"}}]}


async def test_rule_of_later_file_wins_and_fields_of_both_files_are_shown(source_db, db_params, tmp_path):
    first = tmp_path / "a.py"
    second = tmp_path / "b.py"
    first.write_text(repr(FIRST_FILE))
    second.write_text(repr(SECOND_FILE))
    options = build_run_options(_options(db_params, source_db, f"{first},{second}", ["--schema-name=hr"]))
    executor = ViewFieldsMode(PgAnonApp(options).context)

    await executor.run()

    rules = {
        field.column_name: field.rule
        for field in executor.fields
        if field.relname == "employee" and field.rule != "---"
    }
    assert rules == {"email": "'B'", "phone": "'P'", "ssn": "'S'"}
