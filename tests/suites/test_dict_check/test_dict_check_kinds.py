from __future__ import annotations

import pytest

from .helpers import assert_one_problem, fill, position

META_PART = '"field": {"rules": ["^a$"]}'
NO_SENS_PART = '"no_sens_dictionary": [{"schema": "s", "table": "t", "fields": ["a"]}]'


def test_file_with_no_known_section_has_no_kind(run_check, write_dict):
    name = write_dict("d.py", '{"dictionery": []}')

    found = assert_one_problem(run_check(name), [], line=1, column=1)

    assert found["error"].startswith('Cannot tell the kind of the dictionary: no known sections ("dictionery").')
    for section in ("skip_rules", "dictionary", "no_sens_dictionary", "tables"):
        assert f'"{section}"' in found["error"]


@pytest.mark.parametrize(
    ("text", "unknown", "column", "allowed"),
    [
        pytest.param(
            '{"skip_rules": [{"schema": "s"}], "skip_rule": []}',
            "skip_rule",
            35,
            '"skip_rules", "include_rules", "field", "sens_pg_types", "data_sql_condition", "data_func", '
            '"data_const", "data_regex", "funcs"',
            id="meta",
        ),
        pytest.param(
            '{"dictionary": [], "dictionary_exclud": []}',
            "dictionary_exclud",
            20,
            '"dictionary", "dictionary_exclude"',
            id="sens",
        ),
        pytest.param(
            '{"no_sens_dictionary": [], "no_sens_dictionar": []}',
            "no_sens_dictionar",
            28,
            '"no_sens_dictionary"',
            id="no_sens",
        ),
        pytest.param('{"tables": [], "tabels": []}', "tabels", 16, '"tables"', id="tables"),
    ],
)
def test_unknown_section_is_reported_with_sections_of_the_file_kind(
    run_check, write_dict, text, unknown, column, allowed
):
    name = write_dict("d.py", text)

    assert_one_problem(
        run_check(name),
        [unknown],
        error=f'Unknown section "{unknown}". Allowed sections: {allowed}.',
        line=1,
        column=column,
    )


@pytest.mark.parametrize(
    ("text", "second", "kinds"),
    [
        pytest.param(
            '{"dictionary": [], "skip_rules": []}',
            "skip_rules",
            '"dictionary" (sens), "skip_rules" (meta)',
            id="sens_and_meta",
        ),
        pytest.param(
            fill("{%s, %s}", NO_SENS_PART, META_PART),
            "field",
            '"no_sens_dictionary" (no-sens), "field" (meta)',
            id="no_sens_and_meta",
        ),
    ],
)
def test_sections_of_two_kinds_are_reported_at_the_second_section(run_check, write_dict, text, second, kinds):
    name = write_dict("d.py", text)
    line, column = position(text, f'"{second}"')

    assert_one_problem(
        run_check(name),
        [second],
        error=f"Sections of two kinds in one file: {kinds}.",
        line=line,
        column=column,
    )
