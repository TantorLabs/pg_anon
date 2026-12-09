from __future__ import annotations

import pytest

from pg_anon.common.utils import find_table_rule, resolve_table_rule

E = 'md5("email")'
N = 'md5("note")'

ROOT = ("sp", "orders")
MIDDLE = ("sp", "orders_2024")
RU = ("sp", "orders_2024_ru")
DEF = ("sp", "orders_2024_def")
ARCHIVE = ("sp_archive", "orders_2023")

ANCESTORS = {
    MIDDLE: [ROOT],
    RU: [MIDDLE, ROOT],
    DEF: [MIDDLE, ROOT],
    ARCHIVE: [ROOT],
}


def exact(table: tuple[str, str], **rule: object) -> dict:
    return {"schema": table[0], "table": table[1], **rule}


def mask(schema: str, table_mask: str, **rule: object) -> dict:
    return {"schema": schema, "table_mask": table_mask, **rule}


def resolve(table, rules, excludes, ancestors=ANCESTORS):
    return resolve_table_rule(table, rules, excludes, ancestors)


def fields_of(table, rules, excludes, ancestors=ANCESTORS):
    """Return the fields of the resolved rule, or "excluded" when the table is dumped without data."""
    rule, excluded = resolve(table, rules, excludes, ancestors)
    if excluded:
        assert rule is None
        return "excluded"
    return None if rule is None else rule["fields"]


@pytest.mark.parametrize(
    ("rules", "excludes", "expected"),
    [
        pytest.param(
            [exact(ROOT, fields={"email": E, "note": N}), exact(MIDDLE, fields={"note": "'Y'"})],
            [],
            {RU: {"email": E, "note": "'Y'"}, ARCHIVE: {"email": E, "note": N}},
            id="closest-ancestor-wins-per-field",
        ),
        pytest.param(
            [],
            [mask("sp", "^orders$")],
            {RU: "excluded", ARCHIVE: "excluded"},
            id="exclude-mask-on-root-covers-partitions-in-other-schema",
        ),
        pytest.param(
            [],
            [mask("sp_archive", "*"), mask("sp_archive", "2023")],
            {ARCHIVE: "excluded", ROOT: None},
            id="two-exclude-masks-of-one-table",
        ),
        pytest.param(
            [],
            [mask("sp_archive", "2023"), mask("sp_archive", "*")],
            {ARCHIVE: "excluded", ROOT: None},
            id="two-exclude-masks-of-one-table-other-order",
        ),
        pytest.param([], [], {RU: None, ROOT: None}, id="no-rules"),
        pytest.param(
            [exact(ROOT, fields={"email": E})],
            [exact(DEF)],
            {RU: {"email": E}, DEF: "excluded", ARCHIVE: {"email": E}},
            id="own-exclude-beats-rule-of-root",
        ),
        pytest.param(
            [exact(ROOT, fields={"email": E})],
            [exact(ROOT)],
            {RU: {"email": E}, DEF: {"email": E}, ARCHIVE: {"email": E}},
            id="rule-beats-exclude-of-the-same-table",
        ),
        pytest.param(
            [exact(ROOT, fields={"email": E})],
            [mask("sp", "_ru$")],
            {RU: {"email": E}, DEF: {"email": E}, ARCHIVE: {"email": E}},
            id="exact-rule-of-root-beats-exclude-mask-of-partition",
        ),
        pytest.param(
            [exact(ROOT, fields={"email": E})],
            [mask("sp", "^orders$")],
            {RU: {"email": E}, DEF: {"email": E}, ARCHIVE: {"email": E}},
            id="exact-rule-of-root-beats-exclude-mask-of-root",
        ),
        pytest.param(
            [exact(RU, fields={"email": E})],
            [],
            {RU: {"email": E}, DEF: None, ARCHIVE: None, ROOT: None},
            id="rule-of-one-partition-does-not-reach-others",
        ),
    ],
)
def test_partition_takes_rule_by_precision_then_level(rules, excludes, expected):
    assert {table: fields_of(table, rules, excludes) for table in expected} == expected


def test_root_takes_only_its_own_rule():
    rules = [exact(ROOT, fields={"email": E}), exact(RU, fields={"note": "'RU'"})]
    assert fields_of(ROOT, rules, []) == {"email": E}


def test_sql_condition_comes_from_the_first_rule_that_has_it():
    root = exact(ROOT, fields={"email": E}, sql_condition="region = 'ru'")
    rule, _ = resolve(RU, [root, exact(RU, fields={"note": "'RU'"})], [])
    assert rule["sql_condition"] == "region = 'ru'"

    rule, _ = resolve(RU, [root, exact(RU, fields={"note": "'RU'"}, sql_condition="true")], [])
    assert rule["sql_condition"] == "true"


def test_empty_sql_condition_of_partition_keeps_condition_of_root():
    root = exact(ROOT, fields={"email": E}, sql_condition="region = 'ru'")
    rule, _ = resolve(RU, [root, exact(RU, fields={"note": "'RU'"}, sql_condition=None)], [])
    assert rule["sql_condition"] == "region = 'ru'"


def test_resolved_rule_does_not_change_the_dictionary():
    root = exact(ROOT, fields={"email": E})
    own = exact(RU, fields={"note": "'RU'"})
    resolve(RU, [root, own], [])
    assert root == exact(ROOT, fields={"email": E})
    assert own == exact(RU, fields={"note": "'RU'"})


@pytest.mark.parametrize(
    ("rules", "expected"),
    [
        pytest.param(
            [mask("sp_archive", "*", sql_condition="false"), mask("sp_archive", "2023", sql_condition="true")],
            "false",
            id="first-of-two-masks",
        ),
        pytest.param(
            [mask("sp_archive", "*", sql_condition="true"), exact(ARCHIVE, sql_condition="false")],
            "false",
            id="exact-name-before-mask",
        ),
        pytest.param(
            [mask("sp", "^orders$", sql_condition="true"), mask("sp_archive", "*", sql_condition="false")],
            "false",
            id="mask-of-own-table-before-mask-of-root",
        ),
    ],
)
def test_condition_is_taken_from_the_first_matching_rule_of_the_most_precise_step(rules, expected):
    rule, _ = find_table_rule(ARCHIVE, rules, ANCESTORS)
    assert rule["sql_condition"] == expected
