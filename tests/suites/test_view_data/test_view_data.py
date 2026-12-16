from __future__ import annotations

import json
import logging

from asyncpg.exceptions import PostgresSyntaxError

from .conftest import input_dict
from pg_anon import PgAnonApp
from pg_anon.cli import build_run_options
from pg_anon.common.enums import ResultCode
from pg_anon.modes.view_data import ViewDataMode


def _options(db_params, source_db, dict_file: str, extra: list[str]) -> list[str]:
    base = [
        "view-data",
        f"--db-host={db_params.test_db_host}",
        f"--db-name={source_db}",
        f"--db-user={db_params.test_db_user}",
        f"--db-port={db_params.test_db_port}",
        f"--db-user-password={db_params.test_db_user_password}",
        f"--config={db_params.test_config}",
        f"--prepared-sens-dict-file={dict_file}",
        "--debug",
    ]
    base.extend(extra)
    return base


async def test_view_data_print_hr_employee(source_db, db_params):
    options = build_run_options(
        _options(
            db_params,
            source_db,
            input_dict("view_data.py"),
            [
                "--schema-name=hr",
                "--table-name=employee",
                "--limit=10",
                "--offset=0",
            ],
        )
    )
    executor = ViewDataMode(PgAnonApp(options).context)
    await executor.run()

    email = executor.field_names.index("* email")
    assert executor.data, "hr.employee must have rows to show"
    assert {row[email] for row in executor.data} == {"redacted@example.com"}, "view-data must show masked values"
    assert executor.table is not None


async def test_view_data_json_has_uniform_row_length(source_db, db_params):
    options = build_run_options(
        _options(
            db_params,
            source_db,
            input_dict("view_data.py"),
            [
                "--json",
                "--schema-name=billing",
                "--table-name=payment_card",
                "--limit=10",
                "--offset=0",
            ],
        )
    )
    executor = ViewDataMode(PgAnonApp(options).context)
    await executor.run()

    lengths = {len(col) for col in json.loads(executor.json).values()}
    assert len(lengths) == 1


async def test_view_data_offset_past_end_still_succeeds(source_db, db_params):
    base = [
        "--schema-name=hr",
        "--table-name=employee",
        "--limit=10",
        "--offset=999999",
    ]
    for extra in ([], ["--json"]):
        options = build_run_options(_options(db_params, source_db, input_dict("view_data.py"), base + extra))
        res = await PgAnonApp(options).run()
        assert res.result_code == ResultCode.DONE


async def test_view_data_dict_without_matching_rule_still_shows_rows(source_db, db_params):
    options = build_run_options(
        _options(
            db_params,
            source_db,
            input_dict("unrelated.py"),
            [
                "--schema-name=hr",
                "--table-name=employee",
                "--limit=10",
                "--offset=0",
            ],
        )
    )
    executor = ViewDataMode(PgAnonApp(options).context)
    await executor.run()
    assert len(executor.table.rows) > 0


def _employee_options(db_params, source_db, tmp_path, condition: str | None, extra: list[str]) -> list[str]:
    employee_rule = {"schema": "hr", "table": "employee", "fields": {"email": "'masked@example.com'"}}
    if condition:
        employee_rule["sql_condition"] = condition
    dict_file = tmp_path / "sens_dict.py"
    dict_file.write_text(repr({"dictionary": [employee_rule]}))
    return _options(
        db_params, source_db, str(dict_file), ["--schema-name=hr", "--table-name=employee", "--limit=100", *extra]
    )


async def test_view_data_shows_only_the_rows_of_the_dump(source_db, db_params, tmp_path, caplog):
    condition = "id % 3 = 0"
    rows = 16
    for extra in ([], ["--json"]):
        options = build_run_options(_employee_options(db_params, source_db, tmp_path, condition, extra))
        executor = ViewDataMode(PgAnonApp(options).context)
        with caplog.at_level(logging.INFO):
            await executor.run()

        if extra:
            assert {len(values) for values in json.loads(executor.json).values()} == {rows}
        else:
            assert len(executor.table.rows) == rows
        # the row counts are shown in the table, not written to the log
        assert set(caplog.messages) == {
            "-------------> Started view_data mode",
            "<------------- Finished view_data mode",
        }


async def test_view_data_with_a_broken_condition_fails(source_db, db_params, tmp_path):
    options = build_run_options(_employee_options(db_params, source_db, tmp_path, "nope =", []))

    res = await PgAnonApp(options).run()

    assert res.result_code == ResultCode.FAIL
    assert isinstance(res.exception, PostgresSyntaxError)
