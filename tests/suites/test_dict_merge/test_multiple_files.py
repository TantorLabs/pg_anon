from __future__ import annotations

import pytest

from pg_anon.common.utils import find_table_rule


def _table_rule(table: str) -> dict:
    return {"schema": "s", "table": table}


def _meta_section(content):
    """Meta dictionary reader: returns a function that extracts one value list from the context."""

    def read(ctx):
        ctx.read_dicts()
        return content(ctx.meta_dictionary_obj)

    return read


def _read_sens_exclude(ctx):
    ctx.read_dicts()
    return [r["table"] for r in ctx.sens_dict.excludes]


def _read_included_tables(ctx):
    ctx.read_dicts()
    return [r["table"] for r in ctx.included_tables_rules]


# section: (builder of file content from two names, option of the context, reader, expected order of names)
SECTIONS = {
    "field.rules": (
        lambda names: {"meta_dict_files": {"field": {"rules": [f"^{n}$" for n in names]}}},
        _meta_section(lambda meta: [r.rule.pattern for r in meta["field"]["rules"]]),
        lambda names: [f"^{n}$" for n in names],
    ),
    "field.constants": (
        lambda names: {"meta_dict_files": {"field": {"constants": list(names)}}},
        _meta_section(lambda meta: [r.rule for r in meta["field"]["constants"]]),
        list,
    ),
    "data_const.constants": (
        lambda names: {"meta_dict_files": {"data_const": {"constants": list(names)}}},
        _meta_section(lambda meta: list(meta["data_const"]["constant_rules"])),
        list,
    ),
    "data_const.partial_constants": (
        lambda names: {"meta_dict_files": {"data_const": {"partial_constants": list(names)}}},
        _meta_section(lambda meta: list(meta["data_const"]["partial_constant_rules"])),
        list,
    ),
    "data_regex.rules": (
        lambda names: {"meta_dict_files": {"data_regex": {"rules": [f"re_{n}" for n in names]}}},
        _meta_section(lambda meta: [r.rule.pattern for r in meta["data_regex"]["rules"]]),
        lambda names: [f"re_{n}" for n in names],
    ),
    "data_sql_condition": (
        lambda names: {
            "meta_dict_files": {"data_sql_condition": [{**_table_rule(n), "sql_condition": "true"} for n in names]}
        },
        _meta_section(lambda meta: [r["table"] for r in meta["data_sql_condition"]]),
        list,
    ),
    "skip_rules": (
        lambda names: {"meta_dict_files": {"skip_rules": [_table_rule(n) for n in names]}},
        _meta_section(lambda meta: [r["table"] for r in meta["skip_rules"]]),
        list,
    ),
    "include_rules": (
        lambda names: {"meta_dict_files": {"include_rules": [_table_rule(n) for n in names]}},
        _meta_section(lambda meta: [r["table"] for r in meta["include_rules"]]),
        list,
    ),
    "sens_pg_types": (
        lambda names: {"meta_dict_files": {"sens_pg_types": [f"type_{n}" for n in names]}},
        _meta_section(lambda meta: meta["sens_pg_types"]),
        lambda names: [f"type_{n}" for n in names],
    ),
    "data_func": (
        lambda names: {"meta_dict_files": {"data_func": {"text": [{"scan_func": n, "anon_func": "A"} for n in names]}}},
        _meta_section(lambda meta: [r["scan_func"] for r in meta["data_func"]["text"]]),
        list,
    ),
    "dictionary_exclude": (
        lambda names: {"prepared_sens_dict_files": {"dictionary_exclude": [_table_rule(n) for n in names]}},
        _read_sens_exclude,
        list,
    ),
    "no_sens_dictionary": (
        lambda names: {
            "prepared_no_sens_dict_files": {"no_sens_dictionary": [{**_table_rule(n), "fields": ["id"]} for n in names]}
        },
        _meta_section(lambda meta: [r["table"] for r in meta["no_sens_dictionary"]]),
        list,
    ),
    "tables": (
        lambda names: {"partial_tables_dict_files": {"tables": [_table_rule(n) for n in names]}},
        _read_included_tables,
        list,
    ),
}


def _meta(write_dict, make_context, *contents: dict):
    return make_context(meta_dict_files=[write_dict(c) for c in contents])


class TestRulesOfSeveralFiles:
    @pytest.mark.parametrize("section", SECTIONS)
    def test_rules_of_later_file_go_before_rules_of_earlier_file(self, write_dict, make_context, section):
        build, read, expected = SECTIONS[section]
        option = next(iter(build(["a1"])))
        files = [write_dict(build(["a1", "a2"])[option]), write_dict(build(["b1", "b2"])[option])]

        ctx = make_context(**{option: files})

        assert read(ctx) == expected(["b1", "b2", "a1", "a2"])

    def test_data_func_rule_with_same_scan_function_is_replaced_by_later_file(self, write_dict, make_context):
        ctx = _meta(
            write_dict,
            make_context,
            {"data_func": {"text": [{"scan_func": "f", "n_count": 1, "anon_func": "A1"}]}},
            {"data_func": {"text": [{"scan_func": "f", "n_count": 3, "anon_func": "A2"}]}},
        )
        ctx.read_dicts()

        assert ctx.meta_dictionary_obj["data_func"]["text"] == [{"scan_func": "f", "n_count": 3, "anon_func": "A2"}]

    def test_data_func_rules_of_both_files_stay_when_scan_functions_differ(self, write_dict, make_context):
        ctx = _meta(
            write_dict,
            make_context,
            {"data_func": {"text": [{"scan_func": "g", "anon_func": "B"}, {"scan_func": "f", "anon_func": "A1"}]}},
            {"data_func": {"text": [{"scan_func": "f", "anon_func": "A2"}]}},
        )
        ctx.read_dicts()

        assert ctx.meta_dictionary_obj["data_func"]["text"] == [
            {"scan_func": "f", "anon_func": "A2"},
            {"scan_func": "g", "anon_func": "B"},
        ]

    def test_data_func_rules_of_both_files_stay_when_kinds_of_scan_function_differ(self, write_dict, make_context):
        ctx = _meta(
            write_dict,
            make_context,
            {"data_func": {"text": [{"scan_func": "f", "anon_func": "A1"}]}},
            {"data_func": {"text": [{"scan_func_per_field": "f", "anon_func": "A2"}]}},
        )
        ctx.read_dicts()

        assert ctx.meta_dictionary_obj["data_func"]["text"] == [
            {"scan_func_per_field": "f", "anon_func": "A2"},
            {"scan_func": "f", "anon_func": "A1"},
        ]

    def test_exact_repeat_in_one_file_is_read_once(self, write_dict, make_context):
        rule = {"scan_func": "f", "anon_func": "A"}
        condition = {"schema": "s", "table": "t", "sql_condition": "id < 10"}
        ctx = _meta(
            write_dict,
            make_context,
            {
                "field": {"rules": ["^a$", "^a$"]},
                "skip_rules": [{"schema": "s"}, {"schema": "s"}],
                "data_func": {"varchar": [rule, rule], "character varying": [rule]},
                "data_sql_condition": [condition, condition],
                "sens_pg_types": ["varchar", "character varying"],
            },
        )
        ctx.read_dicts()
        meta = ctx.meta_dictionary_obj

        assert [r.rule.pattern for r in meta["field"]["rules"]] == ["^a$"]
        assert meta["skip_rules"] == [{"schema": "s"}]
        assert meta["data_func"] == {"character varying": [rule]}
        assert meta["data_sql_condition"] == [condition]
        assert meta["sens_pg_types"] == ["character varying"]

    @pytest.mark.parametrize(
        ("rule_a", "rule_b"),
        [
            pytest.param(
                {"schema": "s", "table": "t", "sql_condition": "id < 10"},
                {"schema": "s", "table": "t", "sql_condition": "id < 20"},
                id="same_exact_table",
            ),
        ],
    )
    def test_sql_condition_of_same_target_is_taken_from_later_file_only(self, write_dict, make_context, rule_a, rule_b):
        ctx = _meta(write_dict, make_context, {"data_sql_condition": [rule_a]}, {"data_sql_condition": [rule_b]})
        ctx.read_dicts()

        assert ctx.meta_dictionary_obj["data_sql_condition"] == [rule_b]

    @pytest.mark.parametrize(
        ("rule_a", "rule_b", "expected"),
        [
            pytest.param(
                {"schema": "s", "table_mask": "^t", "sql_condition": "id < 10"},
                {"schema": "s", "table_mask": "^ta", "sql_condition": "id < 20"},
                "id < 20",
                id="mask_of_later_file",
            ),
            pytest.param(
                {"schema": "s", "table": "tab", "sql_condition": "id < 10"},
                {"schema": "s", "table_mask": "^ta", "sql_condition": "id < 20"},
                "id < 10",
                id="exact_name_of_earlier_file",
            ),
        ],
    )
    def test_table_takes_sql_condition_of_exact_name_then_of_later_file(
        self, write_dict, make_context, rule_a, rule_b, expected
    ):
        ctx = _meta(write_dict, make_context, {"data_sql_condition": [rule_a]}, {"data_sql_condition": [rule_b]})
        ctx.read_dicts()

        rule, _ = find_table_rule(("s", "tab"), ctx.meta_dictionary_obj["data_sql_condition"])
        assert rule["sql_condition"] == expected

    @pytest.mark.parametrize(
        "rule_in_earlier_file",
        [
            pytest.param({"rule": "^email$", "anon_func": "f1"}, id="rule_object"),
            pytest.param("^email$", id="plain_string"),
        ],
    )
    def test_field_rule_with_same_pattern_is_taken_from_later_file_only(
        self, write_dict, make_context, rule_in_earlier_file
    ):
        ctx = _meta(
            write_dict,
            make_context,
            {"field": {"rules": [rule_in_earlier_file]}},
            {"field": {"rules": [{"rule": "^email$", "anon_func": "f2"}]}},
        )
        ctx.read_dicts()

        assert [(r.rule.pattern, r.anon_func) for r in ctx.meta_dictionary_obj["field"]["rules"]] == [("^email$", "f2")]


class TestSensRuleOfOneTableInSeveralFiles:
    @pytest.mark.parametrize(
        ("rule_a", "rule_b", "expected_fields", "expected_condition"),
        [
            pytest.param(
                {"fields": {}, "sql_condition": "id < 10"},
                {"fields": {"email": "'B'"}},
                {"email": "'B'"},
                "id < 10",
                id="condition_only_in_earlier_file",
            ),
            pytest.param(
                {"fields": {"email": "'A'"}, "sql_condition": "id < 10"},
                {"fields": {}, "sql_condition": "id < 20"},
                {"email": "'A'"},
                "id < 20",
                id="condition_overwritten_by_file_without_fields",
            ),
        ],
    )
    def test_fields_and_condition_are_merged_with_later_file_on_top(
        self, write_dict, make_context, rule_a, rule_b, expected_fields, expected_condition
    ):
        file_a = write_dict({"dictionary": [{"schema": "s", "table": "t", **rule_a}]})
        file_b = write_dict({"dictionary": [{"schema": "s", "table": "t", **rule_b}]})

        ctx = make_context(prepared_sens_dict_files=[file_a, file_b])
        ctx.read_dicts()

        (rule,) = ctx.sens_dict.rules
        assert rule["fields"] == expected_fields
        assert rule["sql_condition"] == expected_condition

    def test_fields_of_three_files_are_merged_with_last_file_on_top(self, write_dict, make_context):
        files = [
            write_dict({"dictionary": [{"schema": "public", "table": "users", "fields": fields}]})
            for fields in ({"email": "'A'", "phone": "'P'"}, {"email": "'B'", "ssn": "'S'"}, {"email": "'C'"})
        ]

        ctx = make_context(prepared_sens_dict_files=files)
        ctx.read_dicts()

        (rule,) = ctx.sens_dict.rules
        assert rule["fields"] == {"email": "'C'", "phone": "'P'", "ssn": "'S'"}
