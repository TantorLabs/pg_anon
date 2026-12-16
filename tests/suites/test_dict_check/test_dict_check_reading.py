from __future__ import annotations

import ast

import pytest

from .helpers import assert_one_problem, position

NOT_LITERAL = "The file is not a Python literal: "
NOT_OBJECT = "The dictionary must be a non-empty object {...}."


def problem(file, error, path=None, line=None, column=None) -> dict:
    return {"file": file, "path": path, "line": line, "column": column, "error": error}


def test_missing_file_is_reported(run_check):
    code, problems = run_check("missing.py")

    assert code == 1
    assert problems == [problem("missing.py", "File not found: missing.py.")]


def test_too_long_file_name_is_reported(run_check):
    name = "a" * 300 + ".py"

    code, problems = run_check(name)

    assert code == 1
    assert problems == [problem(name, "Cannot read the file: File name too long.")]


def test_file_not_in_utf8_is_reported(run_check, write_dict):
    # the column counts characters: the Cyrillic letters before the byte take two bytes each
    name = write_dict("bad.py", '{"skip_rules": [\n{"а": "я'.encode() + b'\xff"}]}')

    code, problems = run_check(name)

    assert code == 1
    assert problems == [problem(name, "The file is not in UTF-8.", line=2, column=9)]


def test_directory_is_reported(run_check, tmp_path):
    (tmp_path / "dicts").mkdir()

    code, problems = run_check("dicts")

    assert code == 1
    assert problems == [problem("dicts", "This is a directory. Give files, for example dicts/*.py.")]


@pytest.mark.parametrize(
    ("text", "line", "column"),
    [
        pytest.param('{"a": 1', 1, 1, id="unclosed_brace"),
        pytest.param('\n\n   {"a": 1', 3, 4, id="unclosed_brace_after_indent"),
    ],
)
def test_unclosed_brace_points_to_source_position(run_check, write_dict, text, line, column):
    name = write_dict("d.py", text)

    code, problems = run_check(name)

    assert code == 1
    assert len(problems) == 1
    assert problems[0]["error"].startswith(NOT_LITERAL)
    assert "'{' was never closed" in problems[0]["error"]
    assert (problems[0]["path"], problems[0]["line"], problems[0]["column"]) == (None, line, column)


@pytest.mark.parametrize(
    ("text", "line"),
    [
        pytest.param('{"a": }', 1, id="no_value"),
        pytest.param('{"a": 1\n "b": 2}', 1, id="missing_comma"),
    ],
)
def test_syntax_error_is_reported_with_line(run_check, write_dict, text, line):
    name = write_dict("d.py", text)

    code, problems = run_check(name)

    assert code == 1
    assert len(problems) == 1
    error = problems[0]["error"]
    assert error.startswith(NOT_LITERAL)
    assert not error.endswith(("?.", "..", "!."))
    assert problems[0]["path"] is None
    assert problems[0]["line"] == line


@pytest.mark.parametrize(
    ("text", "path", "key"),
    [
        pytest.param(
            '{"dictionary": [{"schema": "s", "table": "a", "fields": {"email": "md5(email)"}}],\n'
            ' "dictionary": [{"schema": "s", "table": "b", "fields": {}}]}',
            ["dictionary"],
            "dictionary",
            id="section_twice",
        ),
        pytest.param(
            '{"dictionary": [{"schema": "s", "table": "a",\n  "fields": {"email": "md5(email)", "email": "email"}}]}',
            ["dictionary", 0, "fields", "email"],
            "email",
            id="field_twice",
        ),
    ],
)
def test_repeated_key_is_reported_at_the_second_key(run_check, write_dict, text, path, key):
    name = write_dict("s.py", text)
    line, column = position(text, f'"{key}"', nth=1)

    assert_one_problem(run_check(name), path, error=f'The key "{key}" is given twice.', line=line, column=column)


@pytest.mark.parametrize(
    ("text", "path", "key_text", "shown"),
    [
        pytest.param(
            '{"dictionary": [{"schema": "s", "table": "t", "fields": {None: "md5(x)"}}]}',
            ["dictionary", 0, "fields"],
            "None",
            "None",
            id="none",
        ),
        pytest.param('{"skip_rules": [{("s", "t"): 1}]}', ["skip_rules", 0], '("s"', "('s', 't')", id="tuple"),
    ],
)
def test_key_that_is_not_a_string_is_reported(run_check, write_dict, text, path, key_text, shown):
    name = write_dict("d.py", text)
    line, column = position(text, key_text)

    assert_one_problem(run_check(name), path, error=f"A key must be a string, got {shown}.", line=line, column=column)


@pytest.mark.parametrize(
    ("text", "column"),
    [
        pytest.param('{"field": {"rules": [true]}}', 22, id="json_word_true"),
        pytest.param('{"skip_rules": 1 + 1}', 16, id="expression"),
        pytest.param('{"skip_rules": [' + "+".join(["1"] * 1000) + "]}", 17, id="very_long_expression"),
    ],
)
def test_not_a_literal_points_to_the_value(run_check, write_dict, text, column):
    name = write_dict("d.py", text)

    code, problems = run_check(name)

    assert code == 1
    assert len(problems) == 1
    assert problems[0]["error"].startswith(NOT_LITERAL)
    assert (problems[0]["path"], problems[0]["line"], problems[0]["column"]) == (None, 1, column)


def test_too_deep_expression_is_reported_as_a_problem(run_check, write_dict, monkeypatch):
    def raise_recursion_error(*_args: object, **_kwargs: object) -> None:
        raise RecursionError

    name = write_dict("d.py", '{"skip_rules": [1 + 1]}')
    with monkeypatch.context() as patch:
        patch.setattr(ast, "parse", raise_recursion_error)
        result = run_check(name)

    assert_one_problem(
        result,
        None,
        error="The file is not a Python literal: the expression is too deep.",
        line=1,
        column=1,
    )


@pytest.mark.parametrize(
    ("text", "line", "column"),
    [
        pytest.param("# one\n# two\n", 1, 1, id="only_comments"),
        pytest.param("{}", 1, 1, id="empty_object"),
        pytest.param("\n\n  {}", 3, 3, id="empty_object_after_indent"),
        pytest.param("[]", 1, 1, id="list"),
    ],
)
def test_not_a_non_empty_object_is_reported(run_check, write_dict, text, line, column):
    name = write_dict("d.py", text)

    code, problems = run_check(name)

    assert code == 1
    assert problems == [problem(name, NOT_OBJECT, path=[], line=line, column=column)]


def test_valid_dictionary_has_no_problems(run_check, write_dict):
    name = write_dict("d.py", b'{"data_const": {"constants": set()}}')

    assert run_check(name) == (0, [])


def test_problems_follow_command_order(run_check, write_dict):
    write_dict("a.py", '{"skip_rules": [{"schema": "s"}]}')
    write_dict("b.py", "{}")

    code, problems = run_check("a.py", "missing.py", "b.py")

    assert code == 1
    assert [p["file"] for p in problems] == ["missing.py", "b.py"]
