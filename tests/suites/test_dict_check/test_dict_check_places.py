from __future__ import annotations

import pytest

from .helpers import assert_one_problem

NOT_A_FIELD_NAME = "Expected a field name (string), got an object."


def test_place_counts_empty_lines_and_comment_before_the_object(run_check, write_dict):
    text = (
        "\n"
        "\n"
        "# rules\n"
        "{\n"
        '    "skip_rules": [\n'
        '        {"schema": "s", "fields": [\n'
        '            {"field_name": "x"}\n'
        "        ]}\n"
        "    ]\n"
        "}\n"
    )
    name = write_dict("m.py", text)

    assert_one_problem(run_check(name), ["skip_rules", 0, "fields", 0], error=NOT_A_FIELD_NAME, line=7, column=13)


def test_column_counts_characters_not_bytes(run_check, write_dict):
    name = write_dict("m.py", '{"skip_rules": [{"schema": "схема", "fields": [{"a": 1}]}]}')

    assert_one_problem(run_check(name), ["skip_rules", 0, "fields", 0], error=NOT_A_FIELD_NAME, line=1, column=48)


def test_invalid_regular_expression_in_multiline_string_points_to_string_start(run_check, write_dict):
    text = '{\n    "include_rules": [{"schema_mask": """ok\n(abc"""}]\n}'
    name = write_dict("m.py", text)

    found = assert_one_problem(run_check(name), ["include_rules", 0, "schema_mask"], line=2, column=39)

    assert found["error"].startswith('Invalid regular expression "')


@pytest.mark.parametrize(
    ("text", "column"),
    [
        pytest.param('{\n"skip_rules": [\n{"schema": 1}\n]\n}  # end', 12, id="comment_after_object"),
        pytest.param('  {\n  "skip_rules": [\n  {"schema": 1}\n  ]\n  }\n', 14, id="indent_before_object"),
        pytest.param('{\r\n"skip_rules": [\r\n{"schema": 1}\r\n]\r\n}\r\n', 12, id="crlf_line_breaks"),
        pytest.param('\r\r{"skip_rules": [{"schema": 1}]}', 28, id="cr_line_breaks_before_object"),
        pytest.param('\ufeff{\n"skip_rules": [\n{"schema": 1}\n]\n}', 12, id="bom_at_start"),
    ],
)
def test_place_is_right_in_files_with_comment_indent_or_crlf(run_check, write_dict, text, column):
    name = write_dict("m.py", text.encode("utf-8"))

    assert_one_problem(run_check(name), ["skip_rules", 0, "schema"], line=3, column=column)


def test_problems_in_one_file_come_in_order_of_place(run_check, write_dict):
    text = (
        "{\n"
        '    "data_sql_condition": [\n'
        '        {"schema": "s", "table": "t", "sql_condition": "a"},\n'
        '        {"schema": "s", "table": "t", "sql_condition": "b"},\n'
        "    ],\n"
        '    "include_rules": [\n'
        '        {"schema": "s"},\n'
        '        {"schema_mask": "(abc"},\n'
        '        {"schema": "t"},\n'
        '        {"schema": "s", "x": 1},\n'
        "    ],\n"
        '    "skip_rules": [\n'
        '        {"schema": 1},\n'
        "    ],\n"
        "}\n"
    )
    name = write_dict("m.py", text)

    code, problems = run_check(name)

    assert code == 1
    assert [(p["line"], p["column"]) for p in problems] == [(4, 9), (8, 25), (10, 25), (13, 20)]
    assert [p["path"] for p in problems] == [
        ["data_sql_condition", 1],
        ["include_rules", 1, "schema_mask"],
        ["include_rules", 3, "x"],
        ["skip_rules", 0, "schema"],
    ]
