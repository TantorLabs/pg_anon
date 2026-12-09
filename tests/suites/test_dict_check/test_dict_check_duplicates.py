from __future__ import annotations

import pytest

from .helpers import assert_accepted, assert_one_problem, fill

NEVER_MATCHES = "The same rule is given twice: %s and %s. The second rule never matches."


@pytest.mark.parametrize(
    ("section", "first_fields", "second_fields"),
    [
        pytest.param("dictionary", '{"a": "f"}', '{"b": "f"}', id="dictionary"),
        pytest.param("no_sens_dictionary", '["a"]', '["b"]', id="no_sens_dictionary"),
    ],
)
def test_table_given_twice_in_a_table_section_is_reported(run_check, write_dict, section, first_fields, second_fields):
    rule = '    {"schema": "s", "table": "t", "fields": %s},\n'
    text = fill('{"%s": [\n', section) + fill(rule, first_fields) + fill(rule, second_fields) + "]}"
    name = write_dict("s.py", text)

    assert_one_problem(
        run_check(name),
        [section, 1],
        error=f'The rule for table "s.t" is given twice: {section}[0] and {section}[1].',
        line=3,
        column=5,
    )


@pytest.mark.parametrize(
    ("text", "section", "path_1", "path_2"),
    [
        pytest.param(
            '{"field": {"rules": ["^email$", {"rule": "^email$", "anon_func": "f"}]}}',
            "field",
            "field.rules[0]",
            "field.rules[1]",
            id="field_rules_string_and_object",
        ),
        pytest.param(
            '{"data_const": {"constants": ["Moscow", {"rule": " moscow", "anon_func": "f"}]}}',
            "data_const",
            "data_const.constants[0]",
            "data_const.constants[1]",
            id="constants_string_and_object",
        ),
    ],
)
def test_search_rule_given_twice_is_reported(run_check, write_dict, text, section, path_1, path_2):
    name = write_dict("m.py", text)

    code, problems = run_check(name)

    assert code == 1
    assert len(problems) == 1
    assert problems[0]["error"] == NEVER_MATCHES % (path_1, path_2)
    assert problems[0]["path"][0] == section
    assert problems[0]["path"][-1] == 1


def test_data_func_with_same_scan_function_is_reported(run_check, write_dict):
    first = '{"scan_func": "f", "anon_func": "a"}'
    second = '{"scan_func": "f", "anon_func": "b"}'
    name = write_dict("m.py", fill('{"data_func": {"text": [%s, %s]}}', first, second))

    assert_one_problem(
        run_check(name),
        ["data_func", "text", 1],
        error=NEVER_MATCHES % ("data_func.text[0]", "data_func.text[1]"),
    )


@pytest.mark.parametrize(
    "rules",
    [
        pytest.param('{"scan_func": "f", "anon_func": "a"}, {"scan_func": "g", "anon_func": "a"}', id="other_name"),
        pytest.param(
            '{"scan_func": "f", "anon_func": "a"}, {"scan_func_per_field": "f", "anon_func": "a"}', id="other_kind"
        ),
    ],
)
def test_data_func_with_different_scan_functions_is_accepted(run_check, write_dict, rules):
    name = write_dict("m.py", fill('{"data_func": {"text": [%s]}}', rules))

    assert_accepted(run_check(name))


@pytest.mark.parametrize(
    ("text", "path"),
    [
        pytest.param(
            '{"funcs": {"varchar": "f", "character varying": "g"}}', ["funcs", "character varying"], id="funcs"
        ),
        pytest.param(
            '{"data_func": {"varchar": [{"scan_func": "f", "anon_func": "a"}],'
            ' "character varying": [{"scan_func": "g", "anon_func": "a"}]}}',
            ["data_func", "character varying"],
            id="data_func",
        ),
    ],
)
def test_same_type_twice_after_normalization_is_reported(run_check, write_dict, text, path):
    name = write_dict("m.py", text)

    found = assert_one_problem(run_check(name), path)

    assert found["error"] == f'The same type is given twice: {path[0]}.varchar and {path[0]}["character varying"].'


@pytest.mark.parametrize(
    "rules",
    [
        pytest.param(
            '{"schema": "s", "table": "t", "sql_condition": "a"}, {"schema": "s", "table": "t", "sql_condition": "b"}',
            id="same_table_different_conditions",
        ),
        pytest.param(
            '{"schema_mask": "*", "table": "t", "sql_condition": "a"},'
            ' {"schema_mask": "*", "table": "t", "sql_condition": "b"}',
            id="same_schema_mask_different_conditions",
        ),
    ],
)
def test_data_sql_condition_with_same_target_is_reported(run_check, write_dict, rules):
    name = write_dict("m.py", fill('{"data_sql_condition": [%s]}', rules))

    code, problems = run_check(name)

    assert code == 1
    assert len(problems) == 1
    assert problems[0]["path"] == ["data_sql_condition", 1]
    assert "given twice" in problems[0]["error"]
    assert "data_sql_condition[0]" in problems[0]["error"]
    assert "data_sql_condition[1]" in problems[0]["error"]


@pytest.mark.parametrize(
    "text",
    [
        pytest.param('{"field": {"rules": ["^email$", "^email$"]}}', id="field_rules"),
        pytest.param(
            '{"field": {"rules": [{"rule": "^email$", "anon_func": "f"}, {"rule": "^email$", "anon_func": "f"}]}}',
            id="field_rules_object",
        ),
        pytest.param('{"data_const": {"constants": ["Moscow", " moscow"]}}', id="constants_after_trim_and_lower"),
        pytest.param('{"data_const": {"partial_constants": ["Ivan", "ivan"]}}', id="partial_constants_after_lower"),
        pytest.param(
            '{"data_func": {"text": [{"scan_func": "f", "anon_func": "a"}, {"scan_func": "f", "anon_func": "a"}]}}',
            id="data_func",
        ),
        pytest.param(
            '{"data_func": {"text": [{"scan_func": "f", "anon_func": "a"},'
            ' {"scan_func": "f", "anon_func": "a", "n_count": 1}]}}',
            id="data_func_default_n_count",
        ),
        pytest.param(
            '{"data_func": {"varchar": [{"scan_func": "f", "anon_func": "a"}],'
            ' "character varying": [{"scan_func": "f", "anon_func": "a"}, {"scan_func": "f", "anon_func": "a"}]}}',
            id="data_func_type_alias",
        ),
        pytest.param('{"funcs": {"varchar": "f", "character varying": "f"}}', id="funcs_type_alias"),
        pytest.param('{"sens_pg_types": ["varchar", "character varying"]}', id="sens_pg_types_alias"),
        pytest.param(
            '{"data_sql_condition": [{"schema": "s", "table_mask": "^t", "sql_condition": "a"},'
            ' {"schema": "s", "table_mask": "^t", "sql_condition": "a"}]}',
            id="data_sql_condition",
        ),
        pytest.param(
            '{"skip_rules": [{"schema": "s", "table": "t", "fields": ["a", "b"]},'
            ' {"schema": "s", "table": "t", "fields": ["b", "a"]}]}',
            id="skip_rules_fields_in_other_order",
        ),
        pytest.param(
            '{"dictionary": [], "dictionary_exclude": [{"schema": "s", "table": "t"}, {"schema": "s", "table": "t"}]}',
            id="dictionary_exclude",
        ),
        pytest.param(
            '{"dictionary": [{"schema": "s", "table": "t", "fields": {"a": "f"}},'
            ' {"schema": "s", "table": "t", "fields": {"a": "f"}}]}',
            id="dictionary",
        ),
        pytest.param(
            '{"no_sens_dictionary": [{"schema": "s", "table": "t", "fields": ["a", "b"]},'
            ' {"schema": "s", "table": "t", "fields": ["b", "a"]}]}',
            id="no_sens_dictionary_fields_in_other_order",
        ),
    ],
)
def test_exact_repeat_is_accepted(run_check, write_dict, text):
    assert_accepted(run_check(write_dict("d.py", text)))


@pytest.mark.parametrize(
    ("section", "rules"),
    [
        pytest.param(
            "data_sql_condition",
            '{"schema": "s", "table": "t", "sql_condition": "a"},'
            ' {"schema_mask": "*", "table": "t", "sql_condition": "a"}',
            id="data_sql_condition_exact_and_star_schema",
        ),
        pytest.param(
            "data_sql_condition",
            '{"schema": "s", "table_mask": "*", "sql_condition": "a"},'
            ' {"schema": "s", "table_mask": "2023", "sql_condition": "a"}',
            id="data_sql_condition_star_and_other_mask",
        ),
        pytest.param(
            "dictionary_exclude",
            '{"schema": "s", "table": "t"}, {"schema_mask": "*", "table": "t"}',
            id="exclude_exact_and_star_schema",
        ),
        pytest.param(
            "skip_rules",
            '{"schema": "s", "table": "t", "fields": ["a"]}, {"schema": "s", "table": "t", "fields": ["a", "b"]}',
            id="skip_different_field_sets",
        ),
    ],
)
def test_rules_with_different_targets_are_accepted(run_check, write_dict, section, rules):
    name = write_dict("d.py", fill('{"%s": [%s]}', section, rules))

    assert_accepted(run_check(name))


def test_same_rules_in_two_files_are_accepted(run_check, write_dict):
    rule = '{"dictionary": [{"schema": "s", "table": "t", "fields": {"a": "f"}}]}'
    meta = '{"field": {"rules": ["^a$"]}}'
    names = [write_dict("a.py", rule), write_dict("b.py", rule), write_dict("c.py", meta), write_dict("d.py", meta)]

    assert_accepted(run_check(*names))


@pytest.mark.parametrize(
    ("text", "path", "start"),
    [
        pytest.param(
            '{"dictionary": [{"schema": ["s"], "table": "t", "fields": {"a": "f"}}]}',
            ["dictionary", 0, "schema"],
            "Expected a string, got a list.",
            id="dictionary_schema_as_list",
        ),
        pytest.param(
            '{"field": {"rules": [{"rule": ["^a$"], "anon_func": "f"}]}}',
            ["field", "rules", 0],
            "A rule must be a string or an object",
            id="field_rule_as_list",
        ),
        pytest.param(
            '{"data_func": {"text": [{"scan_func": ["f"], "anon_func": "g"}]}}',
            ["data_func", "text", 0, "scan_func"],
            "Expected a string, got a list.",
            id="data_func_scan_func_as_list",
        ),
    ],
)
def test_target_of_wrong_type_is_reported_as_wrong_type(run_check, write_dict, text, path, start):
    name = write_dict("d.py", text)

    found = assert_one_problem(run_check(name), path)
    assert found["error"].startswith(start)
