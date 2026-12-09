from __future__ import annotations

import pytest

import pg_anon.common.utils as pg_anon_utils
from pg_anon.cli import main

GOOD_META = "{'field': {'rules': ['^email$']}}"
GOOD_SENS = "{'dictionary': [{'schema': 's', 'table': 't', 'fields': {'email': 'md5(email)'}}]}"
GOOD_TABLES = "{'tables': [{'schema': 's', 'table_mask': '*'}]}"
GOOD_NO_SENS = "{'no_sens_dictionary': [{'schema': 's', 'table': 't', 'fields': ['id']}]}"
MASK_IN_SENS = (
    "{'dictionary': [\n"
    "    {'schema': 's', 'table': 't', 'fields': {}},\n"
    "    {'schema': 's', 'table_mask': 'x', 'fields': {}},\n"
    "]}\n"
)


@pytest.fixture
def run_text(capsys):
    """Run "pg_anon dict check" without --json and return the exit code and stdout."""

    def _run(*args: str) -> tuple[int, str]:
        code = 0
        try:
            main(["dict", "check", *args])
        except SystemExit as exc:
            code = exc.code if exc.code is not None else 0
        return code, capsys.readouterr().out

    return _run


@pytest.fixture
def good_files(write_dict) -> list[str]:
    return [
        write_dict("meta.py", GOOD_META),
        write_dict("sens.py", GOOD_SENS),
        write_dict("out_no_sens.py", GOOD_NO_SENS),
        write_dict("white.py", GOOD_TABLES),
    ]


def test_valid_files_of_all_kinds_print_nothing(run_text, good_files):
    assert run_text(*good_files) == (0, "")


def test_valid_files_of_all_kinds_give_empty_json_list(run_check, good_files):
    assert run_check(*good_files) == (0, [])


def test_valid_file_creates_no_run_folder(run_text, write_dict, tmp_path, monkeypatch):
    runs_dir = tmp_path / "pg_anon_runs"
    monkeypatch.setattr(pg_anon_utils, "RUNS_BASE_DIR", runs_dir)

    code, _ = run_text(write_dict("meta.py", GOOD_META))

    assert code == 0
    assert not runs_dir.exists()
    assert sorted(path.name for path in tmp_path.iterdir()) == ["meta.py"]


def test_only_problems_of_bad_file_are_printed_with_total(run_text, good_files, write_dict):
    bad = write_dict(
        "bad_sens.py",
        "{'dictionary': [\n"
        "    {'schema': 's', 'table_mask': 'x', 'fields': {}},\n"
        "    {'schema': 's', 'table': 't', 'fields': []},\n"
        "]}\n",
    )

    code, out = run_text(*good_files, bad)

    assert code == 1
    assert out.splitlines() == [
        'ERROR bad_sens.py:2:21 dictionary[0].table_mask: Masks are not allowed in "dictionary": use "schema" and "table".',
        "ERROR bad_sens.py:3:45 dictionary[1].fields: Expected an object, got a list.",
        "2 errors.",
    ]


def test_problem_without_path_has_no_path_in_text(run_text, write_dict):
    code, out = run_text(write_dict("bad.py", '{"a": }'))

    assert code == 1
    assert out.splitlines()[0].startswith("ERROR bad.py:1:5: The file is not a Python literal: ")


def test_problem_without_place_has_only_file_in_text(run_text):
    code, out = run_text("missing.py")

    assert code == 1
    assert out.splitlines() == ["ERROR missing.py: File not found: missing.py.", "1 error."]


def test_json_problem_has_exactly_the_contract_fields(run_check, write_dict):
    code, problems = run_check(write_dict("bad.py", MASK_IN_SENS), write_dict("bad2.py", "{}"))

    assert code == 1
    assert [sorted(problem) for problem in problems] == [["column", "error", "file", "line", "path"]] * 2


def test_files_can_be_given_with_commas_as_in_options_of_modes(run_text, write_dict):
    first = write_dict("a.py", MASK_IN_SENS)
    second = write_dict("b.py", MASK_IN_SENS)
    third = write_dict("c.py", MASK_IN_SENS)

    code, out = run_text(f"{first}, {second},", third)

    lines = out.splitlines()
    assert code == 1
    assert [line.split(":")[0].removeprefix("ERROR ") for line in lines[:3]] == [first, second, third]
    assert lines[3] == "3 errors."


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(["dict", "check"], id="no_files"),
        pytest.param(["--mode=dict", "check", "ok.py"], id="mode_option"),
        pytest.param(["dict", "check", ",,,"], id="empty_file_list"),
    ],
)
def test_wrong_command_exits_with_code_2(write_dict, capsys, argv):
    write_dict("ok.py", GOOD_SENS)

    with pytest.raises(SystemExit) as exc:
        main(argv)

    assert exc.value.code == 2
    assert "error:" in capsys.readouterr().err
