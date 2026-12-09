"""Dump modes warn about dictionary rules that fit nothing in the database, and never fail because of them."""

from __future__ import annotations

import logging

import pytest

from tests.infrastructure.assertions import list_tables

from .conftest import input_dict, output_path
from pg_anon.common.enums import ResultCode

MASK = "'masked'"
EMAIL_RULE = {"schema": "hr", "table": "employee", "fields": {"email": MASK}}
# a rule that fits: keeps the "no fields" warning away from the cases about other messages
CUSTOMER_RULE = {"schema": "billing", "table": "customer", "fields": {"name": MASK}}
# the dump is limited to small tables, the rules are checked against the whole database anyway
TABLES_TO_DUMP = {"tables": [{"schema": "hr", "table": "employee"}, {"schema": "billing", "table": "customer"}]}
KEYWORDS = (
    "matches no table",
    "rules match no table",
    "is not in the table",
    "leaves no table",
    "dumped as is",
)

SECTIONS = ("sp.orders_2024", "sp.orders_2024_ru", "sp.orders_2024_def", "sp_archive.orders_2023")


def section_rule(name: str) -> dict:
    schema, table = name.split(".")
    return {"schema": schema, "table": table, "fields": {"email": MASK}}


def rule_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.WARNING and any(word in record.getMessage() for word in KEYWORDS)
    ]


def write_file(tmp_path, name: str, content: dict) -> str:
    (tmp_path / name).write_text(repr(content), encoding="utf-8")
    return str(tmp_path / name)


async def run_dump(
    pg_anon_runner, db_params, source_db, tmp_path, caplog, sens_files: dict, *, mode="dump", extra=(), tables=True
):
    """Run a dump mode with the dictionaries given as {file name: content}."""
    paths = [write_file(tmp_path, name, content) for name, content in sens_files.items()]
    args = [
        f"--prepared-sens-dict-file={','.join(paths)}",
        f"--output-dir={output_path(f'warn_{mode}_{tmp_path.name}')}",
        f"--db-connections-per-process={db_params.db_connections_per_process}",
        "--clear-output-dir",
        *extra,
    ]
    if tables:
        args.append(f"--partial-tables-dict-file={write_file(tmp_path, 'whitelist.py', TABLES_TO_DUMP)}")
    with caplog.at_level(logging.WARNING):
        res = await pg_anon_runner.run(mode, source_db, args)
    assert res.result_code == ResultCode.DONE, f"{mode} failed: {res.error_message}"
    return rule_warnings(caplog)


async def restore_dump(pg_anon_runner, db_params, target_db, tmp_path, mode="dump") -> None:
    """Restore the dump that run_dump made in the same test."""
    args = [
        f"--db-connections-per-process={db_params.db_connections_per_process}",
        f"--input-dir={output_path(f'warn_{mode}_{tmp_path.name}')}",
        "--drop-custom-check-constr",
    ]
    res = await pg_anon_runner.run("restore", target_db, args)
    assert res.result_code == ResultCode.DONE, res.error_message


MISSING_TABLE_RULE = {"dictionary": [CUSTOMER_RULE, {"schema": "hr", "table": "employeez", "fields": {"email": MASK}}]}
MISSING_TABLE_EXCLUDE = {"dictionary": [CUSTOMER_RULE], "dictionary_exclude": [{"schema": "nope", "table_mask": "*"}]}


@pytest.mark.parametrize(
    ("mode", "sens", "parts"),
    [
        pytest.param(
            "dump",
            MISSING_TABLE_RULE,
            ("sens.py", "dictionary[1]", "hr", "employeez", "matches no table in the database"),
            id="dump-rule",
        ),
        pytest.param(
            "sync-data-dump",
            MISSING_TABLE_RULE,
            ("sens.py", "dictionary[1]", "hr", "employeez", "matches no table in the database"),
            id="sync-data-dump-rule",
        ),
        pytest.param(
            "dump",
            MISSING_TABLE_EXCLUDE,
            ("sens.py", "dictionary_exclude[0]", "matches no table in the database"),
            id="dump-exclude-rule",
        ),
    ],
)
async def test_dump_warns_about_a_rule_for_a_missing_table(
    mode, sens, parts, source_db, db_params, pg_anon_runner, tmp_path, caplog
):
    lines = await run_dump(pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens}, mode=mode)

    assert len(lines) == 1, lines
    for part in parts:
        assert part in lines[0], lines[0]


async def test_dump_warns_about_a_missing_field_and_dumps_the_table(
    source_db, target_db, db_manager, db_params, pg_anon_runner, tmp_path, caplog
):
    rule = {"schema": "hr", "table": "employee", "fields": {"emial": MASK}}

    lines = await run_dump(
        pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": {"dictionary": [CUSTOMER_RULE, rule]}}
    )

    assert len(lines) == 1, lines
    for part in ("sens.py", "dictionary[1].fields.emial", '"emial"', '"hr.employee"', "is not in the table"):
        assert part in lines[0], lines[0]
    await restore_dump(pg_anon_runner, db_params, target_db, tmp_path)
    query = "SELECT id, email::text FROM hr.employee ORDER BY id"
    restored = await db_manager.fetch(target_db, query)
    assert restored
    assert restored == await db_manager.fetch(source_db, query)


async def test_dump_names_the_file_of_the_field_in_a_merged_rule(
    source_db, db_params, pg_anon_runner, tmp_path, caplog
):
    files = {
        "a.py": {"dictionary": [CUSTOMER_RULE, EMAIL_RULE]},
        "b.py": {"dictionary": [{"schema": "hr", "table": "employee", "fields": {"emial": MASK}}]},
    }

    lines = await run_dump(pg_anon_runner, db_params, source_db, tmp_path, caplog, files)

    assert len(lines) == 1, lines
    assert "b.py" in lines[0]
    assert "dictionary[0].fields.emial" in lines[0]
    assert "a.py" not in lines[0]


async def test_dump_warns_about_an_exclude_rule_that_leaves_no_table_without_data(
    source_db, target_db, db_manager, db_params, pg_anon_runner, tmp_path, caplog
):
    masked_rule = {"schema": "hr", "table": "employee", "fields": {"email": "md5(email::text)::citext"}}
    sens = {"dictionary": [masked_rule], "dictionary_exclude": [{"schema": "hr", "table": "employee"}]}

    lines = await run_dump(pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens})

    assert len(lines) == 1, lines
    assert "sens.py" in lines[0]
    assert "dictionary_exclude[0]" in lines[0]
    assert "leaves no table without data" in lines[0]
    await restore_dump(pg_anon_runner, db_params, target_db, tmp_path)
    restored = await db_manager.fetch(target_db, "SELECT id, email::text FROM hr.employee ORDER BY id")
    assert restored
    assert restored == await db_manager.fetch(
        source_db, "SELECT id, md5(email::text) AS email FROM hr.employee ORDER BY id"
    )


async def test_dump_warns_when_there_are_no_masking_functions(source_db, db_params, pg_anon_runner, tmp_path, caplog):
    sens = {"dictionary": [{"schema": "hr", "table": "employee", "fields": {}, "sql_condition": "id < 10"}]}

    lines = await run_dump(pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens})

    assert len(lines) == 1, lines
    assert lines[0].endswith(
        'No rule of the sensitive dictionaries has functions in "fields": the data is dumped as is.'
    )


async def test_dump_sums_up_many_rules_without_tables(source_db, db_params, pg_anon_runner, tmp_path, caplog):
    missing = [{"schema": "nope", "table": f"t{number}", "fields": {"a": MASK}} for number in range(4)]
    exclude = [{"schema": "nope", "table": f"e{number}"} for number in range(2)]
    sens = {"dictionary": [CUSTOMER_RULE, *missing], "dictionary_exclude": exclude}

    lines = await run_dump(pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens})

    assert len(lines) == 1, lines
    assert "6 rules match no table in the database" in lines[0]
    assert lines[0].count("sens.py") == 2
    assert lines[0].endswith("and 4 more.")


async def test_sync_struct_dump_does_not_warn_about_rules(source_db, db_params, pg_anon_runner, tmp_path, caplog):
    sens = {"dictionary": [{"schema": "hr", "table": "employeez", "fields": {"email": MASK}}]}

    lines = await run_dump(
        pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens}, mode="sync-struct-dump", tables=False
    )

    assert lines == []


@pytest.mark.parametrize(
    "sens",
    [
        pytest.param({"dictionary": [CUSTOMER_RULE, EMAIL_RULE]}, id="rule"),
        pytest.param(
            {"dictionary": [CUSTOMER_RULE], "dictionary_exclude": [{"schema": "hr", "table": "employee"}]},
            id="exclude-rule",
        ),
    ],
)
async def test_dump_does_not_warn_about_rules_of_tables_left_out_of_the_dump(
    sens, source_db, db_params, pg_anon_runner, tmp_path, caplog
):
    lines = await run_dump(
        pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens}, extra=["--exclude-schema-name=hr"]
    )

    assert lines == []


@pytest.mark.min_pg(100000)
@pytest.mark.parametrize(
    ("sens", "warns"),
    [
        pytest.param(
            {
                "dictionary": [CUSTOMER_RULE, *map(section_rule, SECTIONS)],
                "dictionary_exclude": [{"schema": "sp", "table": "orders"}],
            },
            True,
            id="exclude-root-every-section-has-a-rule",
        ),
        pytest.param(
            {
                "dictionary": [CUSTOMER_RULE, section_rule("sp.orders_2024_ru")],
                "dictionary_exclude": [{"schema": "sp", "table": "orders"}],
            },
            False,
            id="exclude-root-one-section-has-a-rule",
        ),
    ],
)
async def test_dump_warns_about_an_exclude_rule_of_a_root_table_only_when_all_sections_are_dumped(
    sens, warns, source_db, db_params, pg_anon_runner, tmp_path, caplog
):
    lines = await run_dump(pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens})

    if warns:
        assert len(lines) == 1, lines
        assert "dictionary_exclude[0]" in lines[0]
        assert "leaves no table without data" in lines[0]
    else:
        assert lines == []


@pytest.mark.min_pg(100000)
async def test_dump_does_not_warn_about_an_exclude_rule_of_a_parent_with_inheriting_tables(
    source_db, target_db, db_manager, db_params, pg_anon_runner, tmp_path, caplog
):
    sens = {"dictionary": [CUSTOMER_RULE], "dictionary_exclude": [{"schema": "sp_crm", "table": "contact"}]}
    contacts = {"tables": [{"schema": "sp_crm", "table_mask": "*"}, {"schema": "billing", "table": "customer"}]}
    whitelist = f"--partial-tables-dict-file={write_file(tmp_path, 'contacts.py', contacts)}"

    lines = await run_dump(
        pg_anon_runner, db_params, source_db, tmp_path, caplog, {"sens.py": sens}, extra=(whitelist,), tables=False
    )

    assert lines == []
    await restore_dump(pg_anon_runner, db_params, target_db, tmp_path)
    assert await db_manager.fetch(target_db, "SELECT id FROM ONLY sp_crm.contact") == []
    for child in ("person", "company"):
        query = f"SELECT * FROM ONLY sp_crm.{child} ORDER BY id"
        restored = await db_manager.fetch(target_db, query)
        assert restored
        assert restored == await db_manager.fetch(source_db, query)


@pytest.fixture
def empty_whitelist(tmp_path) -> str:
    return write_file(tmp_path, "empty_tables.py", {"tables": []})


async def test_dump_and_restore_take_all_tables_and_warn_about_an_empty_list_of_tables_to_include(
    empty_whitelist, source_db, target_db, db_manager, db_params, pg_anon_runner, tmp_path, caplog
):
    out = output_path("warn_empty_whitelist")
    common = [f"--db-connections-per-process={db_params.db_connections_per_process}"]

    with caplog.at_level(logging.WARNING):
        res = await pg_anon_runner.run(
            "dump",
            source_db,
            [
                f"--prepared-sens-dict-file={input_dict('empty.py')}",
                f"--output-dir={out}",
                "--clear-output-dir",
                f"--partial-tables-dict-file={empty_whitelist}",
                *common,
            ],
        )
        assert res.result_code == ResultCode.DONE, res.error_message
        dump_lines = [m for m in caplog.messages if "list of tables to include is empty" in m]
        caplog.clear()
        res = await pg_anon_runner.run(
            "restore",
            target_db,
            [
                f"--input-dir={out}",
                f"--partial-tables-dict-file={empty_whitelist}",
                "--drop-custom-check-constr",
                *common,
            ],
        )
        assert res.result_code == ResultCode.DONE, res.error_message
        restore_lines = [m for m in caplog.messages if "list of tables to include is empty" in m]

    assert dump_lines == ["The list of tables to include is empty: all tables are dumped."]
    assert restore_lines == ["The list of tables to include is empty: all tables are restored."]
    assert await _rows_by_table(db_manager, target_db) == await _rows_by_table(db_manager, source_db)


async def _rows_by_table(db_manager, db_name: str) -> dict[tuple[str, str], int]:
    """Return the number of rows of every user table of the database."""
    rows = {}
    for schema, table in await list_tables(db_manager, db_name):
        result = await db_manager.fetch(db_name, f'SELECT count(1) FROM "{schema}"."{table}"')
        rows[(schema, table)] = result[0][0]
    return rows


async def test_dump_does_not_warn_about_an_empty_list_of_tables_to_exclude(
    source_db, db_params, pg_anon_runner, tmp_path, caplog
):
    empty = write_file(tmp_path, "empty_exclude.py", {"tables": []})

    with caplog.at_level(logging.WARNING):
        res = await pg_anon_runner.run(
            "dump",
            source_db,
            [
                f"--prepared-sens-dict-file={input_dict('empty.py')}",
                f"--output-dir={output_path('warn_empty_blacklist')}",
                "--clear-output-dir",
                f"--partial-tables-dict-file={write_file(tmp_path, 'whitelist.py', TABLES_TO_DUMP)}",
                f"--partial-tables-exclude-dict-file={empty}",
                f"--db-connections-per-process={db_params.db_connections_per_process}",
            ],
        )

    assert res.result_code == ResultCode.DONE, res.error_message
    assert [m for m in caplog.messages if "is empty" in m] == []
