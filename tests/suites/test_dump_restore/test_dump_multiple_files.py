from __future__ import annotations

import pytest

from .conftest import output_path
from pg_anon.common.enums import ResultCode

TABLE = "sp.orders_2024_ru"
FIRST_FILE = {
    "dictionary": [
        {
            "schema": "sp",
            "table": "orders_2024_ru",
            "fields": {"email": "'A'", "note": "'N'"},
            "sql_condition": "created < DATE '2024-02-03'",
        }
    ]
}
SECOND_FILE = {
    "dictionary": [
        {
            "schema": "sp",
            "table": "orders_2024_ru",
            "fields": {"email": "'B'", "tag": "'T'"},
            "sql_condition": "created < DATE '2024-02-04'",
        }
    ]
}


@pytest.mark.min_pg(100000)
async def test_dump_takes_rule_of_later_file_and_fields_of_both_files(
    pg_anon_runner, db_manager, db_params, source_db, target_db, tmp_path
):
    first = tmp_path / "a.py"
    second = tmp_path / "b.py"
    first.write_text(repr(FIRST_FILE))
    second.write_text(repr(SECOND_FILE))
    out = output_path("dump_multiple_files")
    connections = f"--db-connections-per-process={db_params.db_connections_per_process}"

    res = await pg_anon_runner.run(
        "dump",
        source_db,
        [f"--prepared-sens-dict-file={first},{second}", f"--output-dir={out}", connections, "--clear-output-dir"],
    )
    assert res.result_code == ResultCode.DONE
    res = await pg_anon_runner.run(
        "restore", target_db, [connections, f"--input-dir={out}", "--drop-custom-check-constr"]
    )
    assert res.result_code == ResultCode.DONE

    expected_ids = await db_manager.fetch(
        source_db, f"SELECT id FROM ONLY {TABLE} WHERE created < DATE '2024-02-04' ORDER BY id"
    )
    rows = await db_manager.fetch(target_db, f"SELECT id, email, note, tag FROM ONLY {TABLE} ORDER BY id")
    assert [row["id"] for row in rows] == [row["id"] for row in expected_ids]
    assert len(rows) == 2
    assert {(row["email"], row["note"], row["tag"]) for row in rows} == {("B", "N", "T")}
