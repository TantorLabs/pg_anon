from __future__ import annotations

import pytest

from .helpers import assert_accepted, assert_one_problem, fill

TABLE_OR_MASK = 'One of "table" and "table_mask" is required.'


def test_table_list_rule_without_table_is_reported(run_check, write_dict):
    name = write_dict("t.py", '{"tables": [{"schema": "s"}]}')

    assert_one_problem(run_check(name), ["tables", 0], error=TABLE_OR_MASK)


def test_table_list_rule_with_fields_has_unknown_key(run_check, write_dict):
    name = write_dict("t.py", '{"tables": [{"schema": "s", "table": "t", "fields": ["a"]}]}')

    assert_one_problem(run_check(name), ["tables", 0, "fields"], 'Unknown key "fields". Allowed keys: ')


def test_empty_table_list_is_accepted(run_check, write_dict):
    assert_accepted(run_check(write_dict("t.py", '{"tables": []}')))


@pytest.mark.parametrize(
    ("rule", "message"),
    [
        pytest.param('{"schema": "s", "sql_condition": "id < 10"}', TABLE_OR_MASK, id="no_table"),
        pytest.param('{"schema": "s", "table": "t"}', 'Required key "sql_condition" is missing.', id="no_condition"),
    ],
)
def test_data_sql_condition_rule_is_checked(run_check, write_dict, rule, message):
    name = write_dict("m.py", fill('{"data_sql_condition": [%s]}', rule))

    assert_one_problem(run_check(name), ["data_sql_condition", 0], error=message)
