"""Dictionary errors in the work modes: they stop the run before any connection or output."""

from __future__ import annotations

import json
import re
import socket
from pathlib import Path

import pytest

from tests.infrastructure import params as test_params

import pg_anon.common.utils as pg_anon_utils
from pg_anon import PgAnonApp
from pg_anon.cli import build_run_options
from pg_anon.common.dto import PgAnonResult, ResultCode

BAD_META = "{'skip_rule': []}"
BAD_SENS = "{'dictionary': [{'schema': 's', 'table': 't', 'feilds': {}}]}"
BAD_TABLES = "{'tables': [{'schema': 's'}]}"
SENS_WITH_MASK = "{'dictionary': [{'schema_mask': 's', 'table': 't', 'fields': {}}]}"
FIELD_AS_OBJECT = "{'skip_rules': [{'schema': 's', 'table': 't', 'fields': [{'a': 1}]}]}"
FEILDS_TYPO = "{'include_rules': [{'schema': 's', 'feilds': ['a']}]}"
GOOD_META = "{'field': {'rules': ['^email$']}}"


@pytest.fixture(autouse=True)
def runs_in_tmp_dir(tmp_path, monkeypatch) -> None:
    """Keep the run folders and relative paths inside the temporary folder."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(pg_anon_utils, "RUNS_BASE_DIR", tmp_path / "pg_anon_runs")


@pytest.fixture
def closed_port() -> int:
    """A port nobody listens on: a connection to it is refused at once."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def write(tmp_path):
    def _write(name: str, content: str | bytes) -> str:
        data = content if isinstance(content, bytes) else content.encode("utf-8")
        (tmp_path / name).write_bytes(data)
        return name

    return _write


@pytest.fixture
def run_mode(closed_port):
    """Run a mode against a closed port and return the result and the run options."""

    async def _run(mode: str, *extra: str) -> tuple[PgAnonResult, object]:
        args = [
            mode,
            "--db-host=127.0.0.1",
            f"--db-port={closed_port}",
            "--db-name=any_db",
            "--db-user=any_user",
            "--db-user-password=any_password",
            f"--config={test_params.TestParams().test_config}",
            *extra,
        ]
        options = build_run_options(args)
        return await PgAnonApp(options).run(), options

    return _run


def error_code(res: PgAnonResult) -> str:
    """Code of the error of the run, or the class name when the run failed with a plain exception."""
    code = getattr(res.exception, "code", None)
    return str(code) if code is not None else type(res.exception).__name__


def mode_args(mode: str, dict_file: str) -> list[str]:
    """Arguments of the mode with the dictionary file given to the option that the mode reads."""
    if mode == "create-dict":
        return [f"--meta-dict-file={dict_file}", "--output-sens-dict-file=out_sens.py"]
    if mode in ("dump", "sync-data-dump", "sync-struct-dump"):
        return [f"--prepared-sens-dict-file={dict_file}", "--output-dir=out_dump"]
    if mode in ("restore", "sync-data-restore", "sync-struct-restore"):
        return ["--input-dir=in_dump", f"--partial-tables-dict-file={dict_file}"]
    if mode == "view-fields":
        return [f"--prepared-sens-dict-file={dict_file}", "--schema-name=s"]
    return [f"--prepared-sens-dict-file={dict_file}", "--schema-name=s", "--table-name=t", "--limit=1", "--offset=0"]


@pytest.mark.parametrize(
    ("mode", "content", "code"),
    [
        ("create-dict", BAD_META, "INVALID_META_DICT"),
        ("dump", BAD_SENS, "INVALID_DICT_FILE"),
        ("restore", BAD_TABLES, "INVALID_DICT_FILE"),
        ("view-fields", SENS_WITH_MASK, "INVALID_DICT_FILE"),
        ("view-data", SENS_WITH_MASK, "INVALID_DICT_FILE"),
    ],
    ids=["create-dict", "dump", "restore", "view-fields", "view-data"],
)
async def test_bad_dictionary_is_reported_before_database_connection(run_mode, write, mode, content, code):
    dict_file = write("bad.py", content)

    res, _ = await run_mode(mode, *mode_args(mode, dict_file))

    assert res.result_code == ResultCode.FAIL
    assert error_code(res) == code
    assert f"ERROR {dict_file}:" in str(res.exception)


@pytest.mark.parametrize("bad", ["directory", "not-utf8", "name-too-long"])
async def test_save_dicts_skips_files_that_cannot_be_read(run_mode, write, tmp_path, bad):
    good = write("good.py", "{'dictionary': [{'schema': 's', 'table': 't', 'fields': {}}]}")
    if bad == "directory":
        (tmp_path / "dicts").mkdir()
        bad_file = "dicts"
    elif bad == "not-utf8":
        bad_file = write("bad.py", b"{'dictionary': ['\xff']}")
    else:
        bad_file = "a" * 300 + ".py"

    res, options = await run_mode(
        "dump", f"--prepared-sens-dict-file={good},{bad_file}", "--output-dir=out_dump", "--save-dicts"
    )

    run_dir = Path(options.run_dir)
    log_text = (run_dir / "logs" / "logs.log").read_text()
    assert res.result_code == ResultCode.FAIL
    assert error_code(res) == "INVALID_DICT_FILE"
    assert "Traceback" not in log_text
    assert "Finished pg_anon in mode: dump" in log_text
    assert json.loads((run_dir / "run_status.json").read_text())["result_code"] == "fail"
    saved = json.loads((run_dir / "saved_dicts_info.json").read_text())["prepared_sens_dict_files"]
    assert saved == [{"name": "good.py", "content": (tmp_path / good).read_text().strip()}, None]


async def test_file_list_drops_spaces_and_empty_items(run_mode, write):
    good = write("a.py", "{'dictionary': [{'schema': 's', 'table': 't', 'fields': {}}]}")
    bad = write("b.py", "{'dictionary': [{'schema_mask': 's', 'table': 't', 'fields': {}}]}")

    res, _ = await run_mode("dump", f"--prepared-sens-dict-file= {good}, ,{bad},", "--output-dir=out_dump")

    assert error_code(res) == "INVALID_DICT_FILE"
    assert str(res.exception).count("ERROR ") == 1
    assert "ERROR b.py:1:18 dictionary[0].schema_mask: " in str(res.exception)


async def test_empty_file_list_is_an_option_error(run_mode, capsys):
    with pytest.raises(SystemExit) as exc:
        await run_mode("dump", "--prepared-sens-dict-file=,,,", "--output-dir=out_dump")

    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "argument --prepared-sens-dict-file: the list of files is empty" in err
    assert "Traceback" not in err


@pytest.mark.parametrize(
    ("mode", "save_dicts"),
    [("dump", False), ("create-dict", False), ("dump", True)],
    ids=["dump", "create-dict", "dump-with-save-dicts"],
)
async def test_bad_dictionary_creates_no_output(run_mode, write, tmp_path, mode, save_dicts):
    dict_file = write("bad.py", BAD_META if mode == "create-dict" else BAD_SENS)
    args = [*mode_args(mode, dict_file), *(["--save-dicts"] if save_dicts else [])]

    res, options = await run_mode(mode, *args)

    assert res.result_code == ResultCode.FAIL
    assert error_code(res) == ("INVALID_META_DICT" if mode == "create-dict" else "INVALID_DICT_FILE")
    assert not (tmp_path / "out_dump").exists()
    assert not (tmp_path / "out_sens.py").exists()
    if save_dicts:
        run_dir = Path(options.run_dir)
        assert (run_dir / "input" / "bad.py").read_text() == (tmp_path / "bad.py").read_text()
        assert (run_dir / "saved_dicts_info.json").is_file()


async def test_missing_dictionary_file_is_reported_as_not_found(run_mode):
    res, _ = await run_mode("dump", *mode_args("dump", "missing.py"))

    assert error_code(res) == "INVALID_DICT_FILE"
    assert "File not found: missing.py." in str(res.exception)
    assert "FileNotFoundError" not in str(res.exception)


async def test_scan_with_problem_only_in_sens_dictionary_uses_dictionary_code(run_mode, write):
    meta = write("meta.py", GOOD_META)
    sens = write("sens.py", BAD_SENS)

    res, _ = await run_mode(
        "create-dict", f"--meta-dict-file={meta}", f"--prepared-sens-dict-file={sens}", "--output-sens-dict-file=out.py"
    )

    assert error_code(res) == "INVALID_DICT_FILE"
    assert "Dictionaries have 1 error:" in str(res.exception)


async def test_scan_with_two_meta_files_and_empty_no_sens_dictionary_gives_one_error_with_all_problems(run_mode, write):
    first = write("first.py", FIELD_AS_OBJECT)
    second = write("second.py", FEILDS_TYPO)
    no_sens = write("no_sens.py", "{}")

    res, _ = await run_mode(
        "create-dict",
        f"--meta-dict-file={first},{second}",
        f"--prepared-no-sens-dict-file={no_sens}",
        "--output-sens-dict-file=out.py",
    )

    lines = str(res.exception).splitlines()
    assert error_code(res) == "INVALID_META_DICT"
    assert lines[0] == "Dictionaries have 3 errors:"
    assert lines[1].startswith("ERROR first.py:1:") and " skip_rules[0].fields[0]: " in lines[1]
    assert lines[2].startswith("ERROR second.py:1:") and " include_rules[0].feilds: " in lines[2]
    assert lines[3].startswith("ERROR no_sens.py:1:1: ") and "non-empty object" in lines[3]
    assert len(lines) == 4


async def test_scan_reports_meta_and_sens_problems_together_with_meta_code(run_mode, write):
    meta = write("meta.py", BAD_META)
    sens = write("sens.py", BAD_SENS)

    res, _ = await run_mode(
        "create-dict", f"--meta-dict-file={meta}", f"--prepared-sens-dict-file={sens}", "--output-sens-dict-file=out.py"
    )

    assert error_code(res) == "INVALID_META_DICT"
    assert "Dictionaries have 2 errors:" in str(res.exception)
    assert "ERROR meta.py:1:2 skip_rule:" in str(res.exception)
    assert "ERROR sens.py:" in str(res.exception)


async def test_problems_follow_the_order_of_files_in_the_run(run_mode, write):
    sens = write("a_sens.py", BAD_SENS)
    include = write("z_include.py", BAD_TABLES)
    exclude = write("m_exclude.py", BAD_TABLES)

    res, _ = await run_mode(
        "dump",
        f"--prepared-sens-dict-file={sens}",
        f"--partial-tables-dict-file={include}",
        f"--partial-tables-exclude-dict-file={exclude}",
        "--output-dir=out_dump",
    )

    errors = [line for line in str(res.exception).splitlines() if line.startswith("ERROR ")]
    assert [line.split(":")[0] for line in errors] == ["ERROR a_sens.py", "ERROR z_include.py", "ERROR m_exclude.py"]
    assert all('One of "table" and "table_mask" is required.' in line for line in errors[1:])


async def test_meta_dictionary_problems_are_ordered_by_place_in_file(run_mode, write):
    text = (
        "{'data_sql_condition': [\n"
        "    {'schema': 's', 'table': 't', 'sql_condition': 'a'},\n"
        "    {'schema': 's', 'table': 't', 'sql_condition': 'b'},\n"
        "], 'skip_rules': [\n"
        "    {'schema_mask': 'dwh_[', 'table': 't'},\n"
        "    {'schema': 'x', 'table': 5},\n"
        "]}\n"
    )
    meta = write("meta.py", text)

    res, _ = await run_mode("create-dict", f"--meta-dict-file={meta}", "--output-sens-dict-file=out.py")

    errors = [line for line in str(res.exception).splitlines() if line.startswith("ERROR ")]
    assert error_code(res) == "INVALID_META_DICT"
    assert [line.split(" ")[1].split(":")[1] for line in errors] == ["3", "5", "6"]


async def test_dictionary_error_is_logged_as_problem_lines_without_traceback(run_mode, write):
    dict_file = write(
        "a.py",
        "{'dictionary': [\n    {'schema': 's', 'table': 't', 'fields': {}},\n    {'schema': 's',\n    'table_mask': 'x', 'fields': {}},\n]}\n",
    )

    res, options = await run_mode("dump", *mode_args("dump", dict_file))

    assert res.result_code == ResultCode.FAIL
    log_text = (Path(options.run_dir) / "logs" / "logs.log").read_text()
    log_line = r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+ - +ERROR - "
    assert re.search(log_line + r"<=+ dump failed: Dictionaries have 1 error$", log_text, re.MULTILINE)
    assert re.search(log_line + r"a\.py:4:5 dictionary\[1\]\.table_mask: Masks are not allowed", log_text, re.MULTILINE)
    assert all(re.match(log_line[: -len("ERROR - ")], line) for line in log_text.splitlines())
    assert "Traceback" not in log_text
    assert json.loads((Path(options.run_dir) / "run_status.json").read_text())["result_code"] == "fail"


@pytest.mark.parametrize(
    ("option", "content", "section", "code"),
    [
        pytest.param(
            "--meta-dict-file",
            "{'field': {'rules': ['^email$']}, 'dictionary': []}",
            "dictionary",
            "INVALID_META_DICT",
            id="sens-section-in-meta-file",
        ),
        pytest.param(
            "--prepared-no-sens-dict-file",
            "{'no_sens_dictionary': [], 'field': {'rules': ['^email$']}}",
            "field",
            "INVALID_DICT_FILE",
            id="meta-section-in-no-sens-file",
        ),
    ],
)
async def test_section_of_another_kind_is_an_unknown_section(run_mode, write, option, content, section, code):
    meta = write("meta.py", GOOD_META)
    name = write("d.py", content)
    files = [f"{option}={name}"] if option == "--meta-dict-file" else [f"--meta-dict-file={meta}", f"{option}={name}"]

    res, _ = await run_mode("create-dict", *files, "--output-sens-dict-file=out.py")

    assert error_code(res) == code
    assert "ERROR d.py:1:" in str(res.exception)
    assert f'Unknown section "{section}".' in str(res.exception)


@pytest.mark.parametrize(
    ("option", "content", "expected"),
    [
        pytest.param("--meta-dict-file", "{'field': }", "ERROR d.py", id="meta-not-a-literal"),
        pytest.param("--meta-dict-file", "{}", "ERROR d.py", id="meta-empty-object"),
        pytest.param(
            "--meta-dict-file", b"{'field': '\xff'}", "ERROR d.py:1:12: The file is not in UTF-8.", id="meta-not-utf8"
        ),
        pytest.param(
            "--prepared-no-sens-dict-file", "{'no_sens_dictionary': {}}", "ERROR d.py", id="no-sens-wrong-form"
        ),
    ],
)
async def test_file_that_cannot_be_read_or_wrong_non_meta_form_has_dictionary_file_code(
    run_mode, write, option, content, expected
):
    meta = write("meta.py", GOOD_META)
    name = write("d.py", content)
    files = [f"{option}={name}"] if option == "--meta-dict-file" else [f"--meta-dict-file={meta}", f"{option}={name}"]

    res, _ = await run_mode("create-dict", *files, "--output-sens-dict-file=out.py")

    assert error_code(res) == "INVALID_DICT_FILE"
    assert expected in str(res.exception)


async def test_mistyped_section_is_reported_once(run_mode, write):
    dict_file = write("d.py", "{'dictionery': []}")

    res, _ = await run_mode("dump", *mode_args("dump", dict_file))

    assert error_code(res) == "INVALID_DICT_FILE"
    assert str(res.exception).startswith("Dictionaries have 1 error:")
    assert 'Unknown section "dictionery".' in str(res.exception)
