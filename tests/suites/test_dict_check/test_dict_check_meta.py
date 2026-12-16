from __future__ import annotations

import pytest

from .helpers import assert_accepted, assert_one_problem, fill, position

INT_ONE_OR_MORE = "Expected an integer of 1 or more, got"


@pytest.mark.parametrize(
    ("text", "path", "key"),
    [
        pytest.param('{"skip_rules": [{"shema": "s"}]}', ["skip_rules", 0, "shema"], "shema", id="skip_rules"),
        pytest.param(
            '{"data_func": {"text": [{"scan_fun": "f", "scan_func": "g", "anon_func": "a"}]}}',
            ["data_func", "text", 0, "scan_fun"],
            "scan_fun",
            id="data_func_rule",
        ),
        pytest.param(
            '{"data_func": {"text": [{"scan_funk": "f", "anon_func": "g"}]}}',
            ["data_func", "text", 0, "scan_funk"],
            "scan_funk",
            id="data_func_rule_mistyped_required_key",
        ),
        pytest.param(
            '{"data_const": {"constantz": ["a"]}}',
            ["data_const", "constantz"],
            "constantz",
            id="data_const_mistyped_required_key",
        ),
    ],
)
def test_unknown_key_is_reported_at_the_key(run_check, write_dict, text, path, key):
    name = write_dict("m.py", text)

    assert_one_problem(run_check(name), path, f'Unknown key "{key}". Allowed keys: ')


def test_string_instead_of_fields_list_is_reported(run_check, write_dict):
    name = write_dict("m.py", '{"skip_rules": [{"schema": "s", "fields": "unq_id_x"}]}')

    assert_one_problem(run_check(name), ["skip_rules", 0, "fields"], "Expected a list, got")


@pytest.mark.parametrize(
    ("text", "path", "start"),
    [
        pytest.param('{"sens_pg_types": "text"}', ["sens_pg_types"], "Expected a list, got", id="sens_pg_types_string"),
        pytest.param('{"funcs": ["text"]}', ["funcs"], "Expected an object, got", id="funcs_list"),
        pytest.param('{"funcs": {"text": 5}}', ["funcs", "text"], "Expected ", id="funcs_value_number"),
        pytest.param(
            '{"data_func": {"text": [{"scan_func": "f", "anon_func": "a", "n_count": "3"}]}}',
            ["data_func", "text", 0, "n_count"],
            INT_ONE_OR_MORE,
            id="n_count_string",
        ),
        pytest.param(
            '{"data_func": {"text": [{"scan_func": "f", "anon_func": "a", "n_count": 0}]}}',
            ["data_func", "text", 0, "n_count"],
            "Expected an integer of 1 or more, got 0.",
            id="n_count_zero",
        ),
        pytest.param(
            '{"data_sql_condition": [{"schema": "s", "table": "t", "sql_condition": b"x"}]}',
            ["data_sql_condition", 0, "sql_condition"],
            "Expected a string, got bytes.",
            id="sql_condition_bytes",
        ),
    ],
)
def test_wrong_value_type_is_reported_at_the_value(run_check, write_dict, text, path, start):
    name = write_dict("m.py", text)

    assert assert_one_problem(run_check(name), path)["error"].startswith(start)


@pytest.mark.parametrize(
    "text",
    [
        pytest.param('{"data_const": {"constants": ("a", "b")}}', id="constants_tuple"),
        pytest.param('{"data_const": {"partial_constants": ("a", "b")}}', id="partial_constants_tuple"),
    ],
)
def test_constants_as_set_or_tuple_are_accepted(run_check, write_dict, text):
    assert_accepted(run_check(write_dict("m.py", text)))


def test_wrong_item_of_a_set_is_reported_at_the_set(run_check, write_dict):
    text = '{"data_const": {"constants": {"aaa", 5, "bbb", 6}}}'
    name = write_dict("m.py", text)
    line, column = position(text, '{"aaa"')

    assert_one_problem(
        run_check(name),
        ["data_const", "constants"],
        error='A rule must be a string or an object {"rule": "<string>", "anon_func": "<non-empty string>"}.',
        line=line,
        column=column,
    )


@pytest.mark.parametrize(
    ("rule", "message"),
    [
        pytest.param('{"scan_func": "f"}', 'Required key "anon_func" is missing.', id="no_anon_func"),
        pytest.param(
            '{"anon_func": "a"}',
            'One of "scan_func" and "scan_func_per_field" is required.',
            id="no_scan_func",
        ),
        pytest.param(
            '{"scan_func": "f", "scan_func_per_field": "g", "anon_func": "a"}',
            'Use only one of "scan_func" and "scan_func_per_field".',
            id="both_scan_funcs",
        ),
    ],
)
def test_data_func_rule_keys_are_checked(run_check, write_dict, rule, message):
    name = write_dict("m.py", fill('{"data_func": {"text": [%s]}}', rule))

    assert_one_problem(run_check(name), ["data_func", "text", 0], error=message)


def test_n_count_with_scan_func_per_field_is_reported(run_check, write_dict):
    rule = '{"scan_func_per_field": "f", "anon_func": "a", "n_count": 5}'
    name = write_dict("m.py", fill('{"data_func": {"text": [%s]}}', rule))

    assert_one_problem(
        run_check(name),
        ["data_func", "text", 0, "n_count"],
        line=1,
        column=72,
        error='"n_count" is used only with "scan_func".',
    )


def test_data_const_needs_one_of_two_keys(run_check, write_dict):
    name = write_dict("m.py", '{"data_const": {}}')

    assert_one_problem(
        run_check(name),
        ["data_const"],
        error='One of "constants" and "partial_constants" is required.',
    )


@pytest.mark.parametrize(
    "rule",
    [
        pytest.param('{"rule": "a", "anon_func": ""}', id="empty_anon_func"),
        pytest.param('{"rule": "a", "anon_func": "f", "extra": 1}', id="extra_key"),
    ],
)
def test_search_rule_object_must_have_rule_and_anon_func(run_check, write_dict, rule):
    name = write_dict("m.py", fill('{"field": {"rules": [%s]}}', rule))

    assert_one_problem(
        run_check(name),
        ["field", "rules", 0],
        'A rule must be a string or an object {"rule": "<string>", "anon_func": "<non-empty string>"}.',
    )


def test_search_rules_as_tuple_are_reported(run_check, write_dict):
    name = write_dict("m.py", '{"field": {"rules": ("^a$",)}}')

    assert_one_problem(run_check(name), ["field", "rules"], "Expected a list, got")


@pytest.mark.parametrize(
    ("rule", "message"),
    [
        pytest.param(
            '{"table": "t"}',
            'One of "schema" and "schema_mask" is required.',
            id="no_schema",
        ),
        pytest.param(
            '{"schema": "s", "schema_mask": "^s"}',
            'Use only one of "schema" and "schema_mask".',
            id="schema_and_mask",
        ),
        pytest.param(
            '{"schema": "s", "table": "t", "table_mask": "^t"}',
            'Use only one of "table" and "table_mask".',
            id="table_and_mask",
        ),
    ],
)
def test_schema_and_table_choice_is_checked(run_check, write_dict, rule, message):
    name = write_dict("m.py", fill('{"skip_rules": [%s]}', rule))

    assert_one_problem(run_check(name), ["skip_rules", 0], error=message)


@pytest.mark.parametrize(
    "text",
    [
        pytest.param('{"skip_rules": [{"schema": "s"}]}', id="skip_whole_schema"),
        pytest.param('{"skip_rules": [{"schema_mask": "*", "table_mask": "*"}]}', id="star_masks"),
    ],
)
def test_rules_without_table_and_star_masks_are_accepted(run_check, write_dict, text):
    assert_accepted(run_check(write_dict("m.py", text)))


@pytest.mark.parametrize(
    ("text", "path", "value"),
    [
        pytest.param(
            '{"include_rules": [{"schema_mask": "dwh_["}]}',
            ["include_rules", 0, "schema_mask"],
            "dwh_[",
            id="include_rules_mask",
        ),
        pytest.param('{"field": {"rules": ["(abc"]}}', ["field", "rules", 0], "(abc", id="field_rules"),
        pytest.param(
            '{"field": {"rules": ["a{9999999999999999999}"]}}',
            ["field", "rules", 0],
            "a{9999999999999999999}",
            id="repeat_overflow",
        ),
        pytest.param('{"data_regex": {"rules": ["[x"]}}', ["data_regex", "rules", 0], "[x", id="data_regex_rules"),
        pytest.param(
            '{"dictionary_exclude": [{"schema": "s", "table_mask": "t_["}]}',
            ["dictionary_exclude", 0, "table_mask"],
            "t_[",
            id="dictionary_exclude_mask",
        ),
    ],
)
def test_invalid_regular_expression_is_reported(run_check, write_dict, caplog, text, path, value):
    name = write_dict("m.py", text)

    assert assert_one_problem(run_check(name), path)["error"].startswith(f'Invalid regular expression "{value}": ')
    assert not [message for message in caplog.messages if "will be ignored" in message]


NO_SENS_FIELDS = '"fields": ["a"]'


@pytest.mark.parametrize(
    ("rule", "message"),
    [
        pytest.param(
            fill('{"table": "t", %s}', NO_SENS_FIELDS),
            'Required key "schema" is missing.',
            id="no_schema",
        ),
        pytest.param(fill('{"schema": "s", %s}', NO_SENS_FIELDS), 'Required key "table" is missing.', id="no_table"),
        pytest.param('{"schema": "s", "table": "t"}', 'Required key "fields" is missing.', id="no_fields"),
    ],
)
def test_no_sens_rule_requires_schema_table_and_fields(run_check, write_dict, rule, message):
    name = write_dict("n.py", fill('{"no_sens_dictionary": [%s]}', rule))

    assert_one_problem(run_check(name), ["no_sens_dictionary", 0], error=message)


def test_no_sens_mask_is_an_unknown_key(run_check, write_dict):
    name = write_dict("n.py", '{"no_sens_dictionary": [{"schema": "s", "table_mask": "^t", "fields": ["a"]}]}')

    found = assert_one_problem(run_check(name), ["no_sens_dictionary", 0, "table_mask"])
    assert found["error"].startswith('Unknown key "table_mask".')
