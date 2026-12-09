"""View modes show a result or fail with a clear error: they never write warnings about dictionary rules."""

from __future__ import annotations

import json
import logging

import pytest

from pg_anon import PgAnonApp
from pg_anon.cli import build_run_options
from pg_anon.common.enums import ResultCode

MASK = "'masked'"
NO_TABLE = {"dictionary": [{"schema": "hr", "table": "employeez", "fields": {"email": MASK}}]}
NO_FIELD = {"dictionary": [{"schema": "hr", "table": "employee", "fields": {"emial": MASK}}]}
BAD_EXCLUDE_MASK = {
    "dictionary": [{"schema": "hr", "table": "employee", "fields": {"email": MASK}}],
    "dictionary_exclude": [{"schema": "audit", "table_mask": "log_["}],
}
WARNING_WORDS = ("WARNING", "matches no table", "is not in the table", "leaves no table", "dumped as is")


def db_args(mode: str, db_params, db_name: str) -> list[str]:
    return [
        mode,
        f"--db-host={db_params.test_db_host}",
        f"--db-name={db_name}",
        f"--db-user={db_params.test_db_user}",
        f"--db-port={db_params.test_db_port}",
        f"--db-user-password={db_params.test_db_user_password}",
        f"--config={db_params.test_config}",
    ]


def mode_args(mode: str, db_params, db_name: str, dict_file: str, *extra: str) -> list[str]:
    scope = ["--schema-name=hr"]
    if mode == "view-data":
        scope += ["--table-name=employee", "--limit=2", "--offset=0"]
    return [*db_args(mode, db_params, db_name), f"--prepared-sens-dict-file={dict_file}", *scope, *extra]


def write_dict(tmp_path, content: dict) -> str:
    path = tmp_path / "sens.py"
    path.write_text(repr(content), encoding="utf-8")
    return str(path)


@pytest.mark.parametrize("flags", [["--schema-mask=dwh_["], ["--table-mask=log_["]])
def test_view_fields_rejects_a_broken_regular_expression_in_a_filter(flags, db_params, tmp_path, capsys):
    args = [*db_args("view-fields", db_params, "no_such_database"), "--prepared-sens-dict-file=x.py", *flags]

    with pytest.raises(SystemExit) as exit_info:
        build_run_options(args)

    assert exit_info.value.code == 2
    assert "invalid regular expression" in capsys.readouterr().err.lower()


async def test_view_fields_accepts_a_star_in_a_filter(source_db, db_params, tmp_path, capsys):
    options = build_run_options(
        mode_args("view-fields", db_params, source_db, write_dict(tmp_path, NO_FIELD), "--table-mask=*")
    )

    res = await PgAnonApp(options).run()

    assert res.result_code == ResultCode.DONE, res.error_message
    assert "employee" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("mode", "as_json", "sens"),
    [
        pytest.param("view-fields", False, NO_TABLE, id="view-fields-text-no-table"),
        pytest.param("view-fields", True, NO_TABLE, id="view-fields-json-no-table"),
        pytest.param("view-data", False, NO_FIELD, id="view-data-text-no-field"),
    ],
)
async def test_view_mode_does_not_warn_about_rules_that_fit_nothing(
    mode, as_json, sens, source_db, db_params, tmp_path, capsys, caplog
):
    extra = ["--json"] if as_json else []
    options = build_run_options(mode_args(mode, db_params, source_db, write_dict(tmp_path, sens), *extra))

    with caplog.at_level(logging.WARNING):
        res = await PgAnonApp(options).run()

    assert res.result_code == ResultCode.DONE, res.error_message
    captured = capsys.readouterr()
    if as_json:
        json.loads(captured.out)
    for word in WARNING_WORDS:
        assert word not in captured.out + captured.err
        assert not [m for m in caplog.messages if word in m], word


@pytest.mark.parametrize("mode", ["view-fields", "view-data"])
async def test_view_mode_fails_on_a_broken_regular_expression_in_the_exclude_list(
    mode, source_db, db_params, tmp_path, caplog
):
    options = build_run_options(mode_args(mode, db_params, source_db, write_dict(tmp_path, BAD_EXCLUDE_MASK)))

    with caplog.at_level(logging.WARNING):
        res = await PgAnonApp(options).run()

    assert res.result_code == ResultCode.FAIL
    assert str(res.exception.code) == "INVALID_DICT_FILE"
    assert "dictionary_exclude[0].table_mask" in str(res.exception.message)
