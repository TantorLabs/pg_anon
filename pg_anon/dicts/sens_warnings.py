"""Warnings of the dump about rules of the sensitive dictionary that do nothing in the database.

The rules are checked against all tables of the database, not only the dumped ones: one dictionary can serve
different runs.
"""

import json
from typing import NamedTuple

from pg_anon.common.utils import resolve_table_rule
from pg_anon.dicts.base import TABLE_KEYS, table_target, whole_rule_target
from pg_anon.dicts.problems import format_path
from pg_anon.dicts.rules import rule_matches, Table
from pg_anon.dicts.sens import FilePlace, SensDict

# with more rules that match no table, they are written as one line
MAX_RULES_IN_LINES = 2


class UnmatchedRule(NamedTuple):
    """A rule that matches no table: where it is written and what table it names."""

    place: str
    rule_text: str


def find_rule_warnings(
    sens: SensDict,
    tables_columns: dict[Table, set[str]],
    partition_ancestors: dict[Table, list[Table]],
) -> list[str]:
    """Return the warnings about rules that match no table, fields that are not in the table, and useless excludes."""
    warnings = []
    no_table: list[UnmatchedRule] = []

    for rule in sens.rules:
        target = table_target(rule)
        place = _place_text(sens.places.rules[target])
        table = (rule["schema"], rule["table"])
        if table not in tables_columns:
            no_table.append(UnmatchedRule(place, _rule_text(rule)))
            continue
        for field in rule.get("fields", {}):
            if field not in tables_columns[table]:
                field_place = _place_text(sens.places.fields[(target, field)])
                warnings.append(
                    f'{field_place}: the field "{field}" of the rule for "{table[0]}.{table[1]}" is not in the table.'
                )

    for rule in sens.excludes:
        place = _place_text(sens.places.excludes[whole_rule_target(rule)])
        if not any(rule_matches(rule, *table) for table in tables_columns):
            no_table.append(UnmatchedRule(place, _rule_text(rule)))
        elif not _leaves_table_without_data(rule, sens.rules, sens.excludes, tables_columns, partition_ancestors):
            warnings.append(f"{place}: the rule {_rule_text(rule)} leaves no table without data.")

    if not any(rule.get("fields") for rule in sens.rules):
        warnings.append('No rule of the sensitive dictionaries has functions in "fields": the data is dumped as is.')

    return _no_table_lines(no_table) + warnings


def _leaves_table_without_data(
    exclude: dict,
    rules: list[dict],
    excludes: list[dict],
    tables_columns: dict[Table, set[str]],
    partition_ancestors: dict[Table, list[Table]],
) -> bool:
    """Check that some table with data, which the exclude rule covers, is dumped without data."""
    partitioned = {ancestor for ancestors in partition_ancestors.values() for ancestor in ancestors}
    for table in tables_columns:
        if table in partitioned:
            continue  # a partitioned table has no data of its own
        covered = [table, *partition_ancestors.get(table, [])]
        if not any(rule_matches(exclude, *name) for name in covered):
            continue
        _, excluded = resolve_table_rule(table, rules, excludes, partition_ancestors)
        if excluded:
            return True
    return False


def _place_text(place: FilePlace) -> str:
    return f"{place.file} {format_path(place.path)}"


def _rule_text(rule: dict) -> str:
    """The rule without its fields and condition: what table it names."""
    names = {key: rule[key] for key in TABLE_KEYS if key in rule}
    return json.dumps(names, ensure_ascii=False)


def _no_table_lines(no_table: list[UnmatchedRule]) -> list[str]:
    if len(no_table) <= MAX_RULES_IN_LINES:
        return [f"{place}: the rule {rule_text} matches no table in the database." for place, rule_text in no_table]

    shown = ", ".join(f"{place} ({rule_text})" for place, rule_text in no_table[:MAX_RULES_IN_LINES])
    rest = len(no_table) - MAX_RULES_IN_LINES
    return [f"{len(no_table)} rules match no table in the database: {shown}, and {rest} more."]
