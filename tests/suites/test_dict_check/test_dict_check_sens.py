from __future__ import annotations

import pytest

from .helpers import assert_accepted, assert_one_problem, fill

MASK_IN_DICTIONARY = 'Masks are not allowed in "dictionary": use "schema" and "table".'
TABLE_OR_MASK = 'One of "table" and "table_mask" is required.'


def test_mask_in_dictionary_is_reported_at_the_key(run_check, write_dict):
    name = write_dict("s.py", '{"dictionary": [{"schema": "public", "table_mask": "^orders", "fields": {}}]}')

    assert_one_problem(run_check(name), ["dictionary", 0, "table_mask"], error=MASK_IN_DICTIONARY)


@pytest.mark.parametrize(
    ("rule", "message"),
    [
        pytest.param('{"schema": "s", "fields": {}}', 'Required key "table" is missing.', id="no_table"),
        pytest.param('{"schema": "s", "table": "t"}', 'Required key "fields" is missing.', id="no_fields"),
    ],
)
def test_dictionary_rule_requires_table_and_fields(run_check, write_dict, rule, message):
    name = write_dict("s.py", fill('{"dictionary": [%s]}', rule))

    assert_one_problem(run_check(name), ["dictionary", 0], error=message)


def test_dictionary_fields_must_map_names_to_functions(run_check, write_dict):
    name = write_dict("s.py", '{"dictionary": [{"schema": "s", "table": "t", "fields": ["email"]}]}')

    assert assert_one_problem(run_check(name), ["dictionary", 0, "fields"])["error"].startswith(
        "Expected an object, got"
    )


EMPTY_FUNCTION = "The masking function is empty."
KEEP_AS_IS = " To keep the value as is, remove the field or write its name."


@pytest.mark.parametrize(
    ("file_name", "text", "path", "error"),
    [
        pytest.param(
            "s.py",
            '{"dictionary": [{"schema": "s", "table": "t", "fields": {"email": "  "}}]}',
            ["dictionary", 0, "fields", "email"],
            EMPTY_FUNCTION + KEEP_AS_IS,
            id="field_spaces",
        ),
        pytest.param("m.py", '{"funcs": {"text": ""}}', ["funcs", "text"], EMPTY_FUNCTION, id="meta_funcs_empty"),
    ],
)
def test_empty_masking_function_is_reported(run_check, write_dict, file_name, text, path, error):
    name = write_dict(file_name, text)

    assert_one_problem(run_check(name), path, error=error)


def test_field_name_as_function_keeps_the_value_and_is_accepted(run_check, write_dict):
    name = write_dict("s.py", '{"dictionary": [{"schema": "s", "table": "t", "fields": {"email": "email"}}]}')

    assert_accepted(run_check(name))


def test_empty_fields_with_sql_condition_are_accepted(run_check, write_dict):
    name = write_dict(
        "s.py", '{"dictionary": [{"schema": "s", "table": "t", "fields": {}, "sql_condition": "id < 10"}]}'
    )

    assert_accepted(run_check(name))


def test_raw_sql_is_reported(run_check, write_dict):
    name = write_dict("s.py", '{"dictionary": [{"schema": "s", "table": "t", "fields": {}, "raw_sql": "select 1"}]}')

    assert_one_problem(
        run_check(name),
        ["dictionary", 0, "raw_sql"],
        error='"raw_sql" is no longer supported: use "fields" and "sql_condition" instead.',
    )


def test_internal_key_in_dictionary_is_unknown(run_check, write_dict):
    name = write_dict("s.py", '{"dictionary": [{"schema": "s", "table": "t", "fields": {}, "dict_file_name": "a"}]}')

    assert_one_problem(
        run_check(name),
        ["dictionary", 0, "dict_file_name"],
        error='Unknown key "dict_file_name". Allowed keys: "schema", "table", "fields", "sql_condition".',
    )


def test_exclude_rule_without_table_is_reported(run_check, write_dict):
    name = write_dict("s.py", '{"dictionary_exclude": [{"schema": "tenant_a"}]}')

    assert_one_problem(run_check(name), ["dictionary_exclude", 0], error=TABLE_OR_MASK)


@pytest.mark.parametrize(
    "text",
    [
        pytest.param('{"dictionary_exclude": [{"schema": "audit", "table_mask": "*"}]}', id="exclude_star_mask"),
        pytest.param('{"dictionary": []}', id="only_empty_dictionary"),
    ],
)
def test_valid_sens_dictionary_is_accepted(run_check, write_dict, text):
    assert_accepted(run_check(write_dict("s.py", text)))
