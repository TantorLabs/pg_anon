"""Choosing the rule of a table: one way to match a rule with a table for all modes.

A rule names the schema by "schema" or "schema_mask" and the table by "table" or "table_mask". A mask is a regular
expression that matches any part of the name; "*" matches all names. A rule without a table part matches all tables.
"""

import re

Table = tuple[str, str]


def _name_matches(rule: dict, key: str, name: str) -> bool:
    """Check one part of the rule: the exact name, the mask, or no such part at all."""
    if key in rule:
        return rule[key] == name
    mask = rule.get(f"{key}_mask")
    if mask is None:
        return True
    return mask == "*" or re.search(mask, name) is not None


def regex_error(pattern: str) -> str | None:
    """Return the error of a regular expression, or None for a valid one."""
    try:
        re.compile(pattern)
    except (re.error, OverflowError) as exc:
        return f'Invalid regular expression "{pattern}": {exc}.'
    return None


def mask_error(mask: str) -> str | None:
    """Return the error of a mask, or None for a valid regular expression and for "*"."""
    if mask == "*":
        return None
    return regex_error(mask)


def rule_matches(rule: dict, schema: str, table: str) -> bool:
    """Check that the rule names the table."""
    return _name_matches(rule, "schema", schema) and _name_matches(rule, "table", table)


def is_exact(rule: dict) -> bool:
    """Check that the rule names the table by its exact schema and table names."""
    return "schema" in rule and "table" in rule


def find_exact_and_mask_rule(table: Table, rules: list[dict]) -> tuple[dict | None, dict | None]:
    """Find the exact rule of the table and the first mask rule that matches it."""
    exact = None
    masked = None
    for rule in rules:
        if is_exact(rule):
            if exact is None and (rule["schema"], rule["table"]) == table:
                exact = rule
        elif masked is None and rule_matches(rule, *table):
            masked = rule
    return exact, masked
