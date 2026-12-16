from __future__ import annotations

import pytest

from pg_anon.common.errors import ErrorCode, PgAnonError


def _rule_by_table(dictionary: list[dict], schema: str, table: str) -> dict:
    matches = [r for r in dictionary if r.get("schema") == schema and r.get("table") == table]
    assert len(matches) == 1, f"expected exactly one rule for {schema}.{table}, got {len(matches)}"
    return matches[0]


class TestPreparedSensMerge:
    def test_no_sql_condition_on_either_side_does_not_crash(self, write_dict, make_context):
        file_a = write_dict(
            {"dictionary": [{"schema": "public", "table": "customers", "fields": {"phone": "A_phone"}}]}
        )
        file_b = write_dict({"dictionary": [{"schema": "public", "table": "customers", "fields": {"name": "B_name"}}]})

        ctx = make_context(prepared_sens_dict_files=[file_a, file_b])
        ctx.read_dicts()

        rule = _rule_by_table(ctx.sens_dict.rules, "public", "customers")
        assert rule["fields"] == {"phone": "A_phone", "name": "B_name"}
        assert rule.get("sql_condition") is None


class TestMetaDictMerge:
    def test_funcs_same_type_overwritten_other_types_kept(self, write_dict, make_context):
        file_a = write_dict({"funcs": {"text": "FUNC_TEXT_A", "integer": "FUNC_INT_A"}})
        file_b = write_dict({"funcs": {"text": "FUNC_TEXT_B", "bigint": "FUNC_BIGINT_B"}})

        ctx = make_context(meta_dict_files=[file_a, file_b])
        ctx.read_dicts()
        funcs = ctx.meta_dictionary_obj["funcs"]

        assert funcs["text"] == "FUNC_TEXT_B"  # last file wins on clash
        assert funcs["integer"] == "FUNC_INT_A"
        assert funcs["bigint"] == "FUNC_BIGINT_B"

    def test_no_sens_same_table_is_merged_into_one_rule_by_fields(self, write_dict, make_context):
        file_a = write_dict({"no_sens_dictionary": [{"schema": "public", "table": "customers", "fields": ["phone"]}]})
        file_b = write_dict({"no_sens_dictionary": [{"schema": "public", "table": "customers", "fields": ["name"]}]})

        ctx = make_context(prepared_no_sens_dict_files=[file_a, file_b])
        ctx.read_dicts()

        no_sens = ctx.meta_dictionary_obj["no_sens_dictionary"]
        assert len(no_sens) == 1
        assert (no_sens[0]["schema"], no_sens[0]["table"]) == ("public", "customers")
        assert set(no_sens[0]["fields"]) == {"phone", "name"}


class TestPartialTablesMerge:
    def test_include_and_exclude_merged_independently(self, write_dict, make_context):
        inc_a = write_dict({"tables": [{"schema": "public", "table": "a"}]})
        inc_b = write_dict({"tables": [{"schema": "public", "table": "b"}]})
        exc_a = write_dict({"tables": [{"schema_mask": "tenant_.*", "table_mask": "*"}]})
        exc_b = write_dict({"tables": [{"schema": "public", "table": "c"}]})

        ctx = make_context(
            partial_tables_dict_files=[inc_a, inc_b],
            partial_tables_exclude_dict_files=[exc_a, exc_b],
        )
        ctx.read_dicts()

        assert ctx.included_tables_rules == [
            {"schema": "public", "table": "b"},
            {"schema": "public", "table": "a"},
        ]
        assert ctx.excluded_tables_rules == [
            {"schema": "public", "table": "c"},
            {"schema_mask": "tenant_.*", "table_mask": "*"},
        ]


RAW_SQL = "SELECT id, 'N' || id AS name, md5(email) AS email, city FROM rs.client WHERE city = 'Moscow'"


def raw_sql_lines(error: PgAnonError) -> list[str]:
    """Paths of the problems about raw_sql, in the order of the error text."""
    lines = [line for line in str(error).splitlines() if '"raw_sql" is no longer supported' in line]
    return [line.split(" ")[2] for line in lines]


class TestRawSqlIsRejected:
    @pytest.mark.parametrize(
        ("rules", "raw_sql_rules"),
        [
            pytest.param(
                [
                    {
                        "schema": "rs",
                        "table": "client",
                        "fields": {"email": "md5(email)"},
                        "sql_condition": "city = 'Moscow'",
                        "raw_sql": RAW_SQL,
                    }
                ],
                [0],
                id="with_fields_and_sql_condition",
            ),
            pytest.param(
                [{"schema": "rs", "table": "client", "raw_sql": ""}],
                [0],
                id="empty_value",
            ),
            pytest.param(
                [
                    {"schema": "rs", "table": "client", "raw_sql": RAW_SQL},
                    {"schema": "rs", "table": "payment", "fields": {"amount": "0"}},
                    {"schema": "rs", "table": "contact", "raw_sql": "SELECT * FROM rs.contact"},
                ],
                [0, 2],
                id="all_rules_with_raw_sql_are_named",
            ),
        ],
    )
    def test_sens_dict_with_raw_sql_is_rejected_when_read(self, write_dict, make_context, rules, raw_sql_rules):
        dict_file = write_dict({"dictionary": rules})

        ctx = make_context(prepared_sens_dict_files=[dict_file])
        with pytest.raises(PgAnonError) as err:
            ctx.read_dicts()

        assert err.value.code == ErrorCode.INVALID_DICT_FILE
        assert raw_sql_lines(err.value) == [f"dictionary[{index}].raw_sql:" for index in raw_sql_rules]

    def test_error_names_the_file_with_raw_sql_when_it_is_not_first(self, write_dict, make_context):
        file_a = write_dict({"dictionary": [{"schema": "rs", "table": "client", "fields": {"email": "md5(email)"}}]})
        file_b = write_dict({"dictionary": [{"schema": "rs", "table": "client", "raw_sql": RAW_SQL}]})

        ctx = make_context(prepared_sens_dict_files=[file_a, file_b])
        with pytest.raises(PgAnonError) as err:
            ctx.read_dicts()

        assert err.value.code == ErrorCode.INVALID_DICT_FILE
        assert f"ERROR {file_b}:" in str(err.value)
        assert raw_sql_lines(err.value) == ["dictionary[0].raw_sql:"]
