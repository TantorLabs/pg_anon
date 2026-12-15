"""Restore tables with similar names over a local copy of the database."""

import json
import shutil

import pytest

from .conftest import input_dict, run_dump, run_restore, SUITE
from pg_anon.common.enums import ResultCode

# The 1.12.0 archive was made on PG 15 from source.sql with empty.py.
DEV = SUITE / "legacy_1_12" / "dev_selection"


async def demo_oids(db_manager, target_db):
    rows = await db_manager.fetch(
        target_db,
        """
        SELECT relname, oid FROM pg_class WHERE relnamespace = 'demo'::regnamespace
        UNION ALL SELECT nspname, oid FROM pg_namespace WHERE nspname = 'demo'
        """,
    )
    return {row["relname"]: row["oid"] for row in rows}


dump_format = pytest.mark.parametrize(
    "legacy",
    [
        pytest.param(True, marks=[pytest.mark.min_pg(150000), pytest.mark.max_pg(160000)], id="1.12"),
        pytest.param(False, id="current"),
    ],
)


@dump_format
@pytest.mark.parametrize(
    ("option", "table", "restore_history"),
    [
        ("--partial-tables-dict-file", "masking_check", False),
        ("--partial-tables-exclude-dict-file", "masking_check_history", False),
        ("--partial-tables-exclude-dict-file", "masking_check", True),
    ],
)
async def test_clean_db_replaces_only_selected_table(
    legacy, option, table, restore_history, tmp_path, target_db, db_manager, db_params, pg_anon_runner
):
    if legacy:
        dump_dir = str(shutil.copytree(DEV, tmp_path / "dump"))
        initial = await run_restore(pg_anon_runner, db_params, target_db, dump_dir)
        assert initial.result.result_code == ResultCode.DONE, initial.result.error_message
    else:
        init = await pg_anon_runner.run("init", target_db)
        assert init.result_code == ResultCode.DONE
        await db_manager.execute(target_db, (DEV / "source.sql").read_text())
        dump = await run_dump(pg_anon_runner, db_params, target_db, "dev_selection")
        assert dump.result.result_code == ResultCode.DONE, dump.result.error_message
        dump_dir = dump.out_dir

    await db_manager.execute(
        target_db,
        """
        TRUNCATE demo.masking_check, demo.masking_check_history;
        ALTER TABLE demo.masking_check_history RENAME COLUMN payload TO old_payload;
        ALTER TABLE demo.masking_check_history ADD COLUMN sentinel boolean;
        INSERT INTO demo.masking_check VALUES (3, 'local');
        INSERT INTO demo.masking_check_history VALUES (4, 'keep', true);
        SELECT setval('demo.counter', 73), setval('demo.counter_history', 74);
        """,
    )
    # The legacy case also reproduces the prefix bug without any extra tables.
    if not legacy:
        await db_manager.execute(
            target_db, "CREATE TABLE demo.extra_after_dump (id int); INSERT INTO demo.extra_after_dump VALUES (777)"
        )
    selection = tmp_path / "selection.py"
    selection.write_text(json.dumps({"tables": [{"schema": "demo", "table": table}]}))
    before = await demo_oids(db_manager, target_db)
    restore = await run_restore(pg_anon_runner, db_params, target_db, dump_dir, ["--clean-db", f"{option}={selection}"])
    assert restore.result.result_code == ResultCode.DONE, restore.result.error_message

    after = await demo_oids(db_manager, target_db)
    assert after.keys() == before.keys()
    suffix = "_history" if restore_history else ""
    assert {name for name in before if before[name] != after[name]} == {
        f"masking_check{suffix}",
        f"masking_check{suffix}_pkey",
        f"counter{suffix}",
        f"demo_idx{suffix}",
        f"report{suffix}",
    }
    rows = await db_manager.fetch(target_db, "SELECT * FROM demo.masking_check ORDER BY id")
    assert [tuple(row) for row in rows] == ([(3, "local")] if restore_history else [(1, "one"), (2, "two")])
    history = await db_manager.fetch(target_db, "TABLE demo.masking_check_history")
    assert [dict(row) for row in history] == (
        [{"id": 40, "payload": "archive"}] if restore_history else [{"id": 4, "old_payload": "keep", "sentinel": True}]
    )
    counter = "TABLE demo.counter" if restore_history else "TABLE demo.counter_history"
    rows = await db_manager.fetch(target_db, counter)
    assert rows[0]["last_value"] == (73 if restore_history else 74)
    if not legacy:
        extra = await db_manager.fetch(target_db, "TABLE demo.extra_after_dump")
        assert [row["id"] for row in extra] == [777]


@dump_format
@pytest.mark.parametrize("with_list", [True, False])
async def test_clean_db_partial_dump_keeps_local_table(
    legacy, with_list, tmp_path, source_db, target_db, db_manager, db_params, pg_anon_runner
):
    options = [f"--partial-tables-dict-file={input_dict('include_kept.py')}"]
    if legacy:
        dump_dir = str(shutil.copytree(SUITE / "legacy_1_12" / "whitelist", tmp_path / "dump"))
    else:
        dump = await run_dump(pg_anon_runner, db_params, source_db, "partial_clean", extra=options)
        assert dump.result.result_code == ResultCode.DONE, dump.result.error_message
        dump_dir = dump.out_dir

    await db_manager.execute(
        target_db,
        "CREATE SCHEMA tg_core; CREATE TABLE tg_core.extra (id int); INSERT INTO tg_core.extra VALUES (777)",
    )
    snapshot = "SELECT 'tg_core'::regnamespace::oid, 'tg_core.extra'::regclass::oid, id FROM tg_core.extra"
    before = await db_manager.fetch(target_db, snapshot)
    extra = ["--clean-db", *options] if with_list else ["--clean-db"]
    restore = await run_restore(pg_anon_runner, db_params, target_db, dump_dir, extra)
    assert restore.result.result_code == ResultCode.DONE, restore.result.error_message
    assert await db_manager.fetch(target_db, snapshot) == before
    rows = await db_manager.fetch(target_db, "SELECT count(*) FROM tg_core.customers")
    assert rows[0][0] == 5
