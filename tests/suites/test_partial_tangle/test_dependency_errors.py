"""Kept tables that depend on excluded tables or schemas: stop with a clear error, pg_dump never starts."""

from __future__ import annotations

import pytest

from .conftest import backup_files, input_dict, run_dump
from pg_anon.common.enums import ResultCode

# (case, exclusion option, error code, name of the kept table that must be named in the message, message)
STOP_CASES = {
    "column_with_row_of_excluded_table": (
        "row_column",
        f"--partial-tables-exclude-dict-file={input_dict('exclude_rowed.py')}",
        "EXCLUDED_TABLE_DEPENDENCY",
        "dep.holder",
        "Excluded tables are still needed by 1 table (dep.holder). Exclude these tables too or keep the excluded ones.",
    ),
}


@pytest.mark.parametrize("case", STOP_CASES)
async def test_dump_stops_before_pg_dump_when_a_kept_table_needs_an_excluded_one(
    case, db_manager, pg_anon_runner, fixtures, db_params
):
    db_case, option, error_code, dependent, message = STOP_CASES[case]
    source = f"pg_anon_tangle_dep_{db_case}"
    await db_manager.create_db(source)
    try:
        assert (await pg_anon_runner.run("init", source)).result_code == ResultCode.DONE
        await fixtures.build_partial_dependency_case(source, db_case)

        dump = await run_dump(pg_anon_runner, db_params, source, f"dep_{case}", [option])

        assert dump.result.result_code == ResultCode.FAIL
        assert str(dump.result.exception.code) == error_code
        assert dependent in str(dump.result.exception), "the message must name the kept table"
        assert str(dump.result.exception) == message
        assert not backup_files(dump.out_dir), "pg_dump must not start when the dependency is not resolved"
    finally:
        await db_manager.drop_db(source)
