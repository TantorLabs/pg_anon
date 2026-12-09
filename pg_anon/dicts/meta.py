"""The meta dictionary: checking, merging and preparing it for the scan.

The scan gets search rules with positions, compiled expressions, words and phrases of constants.
"""

import re
from collections.abc import Callable
from typing import Any

from pg_anon.common.constants import SENS_PG_TYPES
from pg_anon.common.dto import SearchRule
from pg_anon.common.errors import ErrorCode
from pg_anon.common.utils import normalize_data_type, safe_compile, split_constants_to_words_and_phrases
from pg_anon.dicts.base import (
    Checker,
    merge_nested,
    merge_rule_lists,
    merge_section,
    table_target,
    Target,
    whole_rule_target,
)
from pg_anon.dicts.kinds import DictKind
from pg_anon.dicts.problems import format_path

SEARCH_RULE_KEYS = ("rule", "anon_func")
DATA_FUNC_KEYS = ("scan_func", "scan_func_per_field", "anon_func", "n_count")
SEARCH_RULE_ERROR = 'A rule must be a string or an object {"rule": "<string>", "anon_func": "<non-empty string>"}.'


class MetaChecker(Checker):
    KIND = DictKind.META
    CODE = ErrorCode.INVALID_META_DICT
    TABLE_SECTIONS = ("data_sql_condition",)

    def _check_section(self, section: str, value: Any, path: tuple) -> None:  # noqa: ANN401
        match section:
            case "skip_rules" | "include_rules":
                self._list_of(value, path, self._check_skip_or_include_rule)
            case "field":
                self._check_field_section(value, path)
            case "sens_pg_types":
                self._list_of(value, path, self._expect_string)
            case "data_sql_condition":
                self._list_of(value, path, self._check_condition_rule)
            case "data_func":
                self._check_data_func_section(value, path)
            case "data_const":
                self._check_data_const_section(value, path)
            case "data_regex":
                self._check_data_regex_section(value, path)
            case "funcs":
                self._check_funcs_section(value, path)

    def _check_search_rules(self, value: Any, path: tuple, *, regex: bool, any_collection: bool = False) -> None:  # noqa: ANN401
        if not self._expect_list(value, path, any_collection=any_collection):
            return
        if isinstance(value, set):
            # a set has no order in the file, so a wrong item is reported once, at the set itself
            if not all(isinstance(item, str) for item in value):
                self._add(path, SEARCH_RULE_ERROR)
            return
        for index, item in enumerate(value):
            item_path = (*path, index)
            if isinstance(item, str):
                rule = item
            elif self._is_search_rule_object(item):
                rule, item_path = item["rule"], (*item_path, "rule")
            else:
                self._add(item_path, SEARCH_RULE_ERROR)
                continue
            if regex:
                self._check_regex(rule, item_path)

    def _check_skip_or_include_rule(self, rule: Any, path: tuple) -> None:  # noqa: ANN401
        if self._check_table_rule(rule, path, extra_keys=("fields",), table_required=False) and "fields" in rule:
            self._check_field_names(rule["fields"], (*path, "fields"))

    def _check_field_section(self, value: Any, path: tuple) -> None:  # noqa: ANN401
        if not self._expect_object(value, path):
            return
        if not self._check_keys(value, path, ("rules", "constants")):
            return
        if "rules" in value:
            self._check_search_rules(value["rules"], (*path, "rules"), regex=True)
        if "constants" in value:
            self._check_search_rules(value["constants"], (*path, "constants"), regex=False)

    def _check_condition_rule(self, rule: Any, path: tuple) -> None:  # noqa: ANN401
        checked = self._check_table_rule(rule, path, extra_keys=("sql_condition",), required=("sql_condition",))
        if checked and "sql_condition" in rule:
            self._expect_string(rule["sql_condition"], (*path, "sql_condition"))

    def _check_data_func_section(self, value: Any, path: tuple) -> None:  # noqa: ANN401
        if not self._expect_object(value, path):
            return
        for field_type, rules in value.items():
            self._list_of(rules, (*path, field_type), self._check_data_func_rule)

    def _check_data_func_rule(self, rule: Any, path: tuple) -> None:  # noqa: ANN401
        if not self._expect_object(rule, path):
            return
        if not self._check_keys(rule, path, DATA_FUNC_KEYS, ("anon_func",)):
            return
        self._one_of(rule, path, "scan_func", "scan_func_per_field", required=True)
        for key in ("scan_func", "scan_func_per_field", "anon_func"):
            if key in rule:
                self._expect_string(rule[key], (*path, key))
        if "n_count" not in rule:
            return
        n_count = rule["n_count"]
        if isinstance(n_count, bool) or not isinstance(n_count, int):
            self._expected((*path, "n_count"), "an integer of 1 or more", n_count)
        elif n_count < 1:
            self._add((*path, "n_count"), f"Expected an integer of 1 or more, got {n_count}.")
        if "scan_func_per_field" in rule and "scan_func" not in rule:
            self._add((*path, "n_count"), '"n_count" is used only with "scan_func".', at_key=True)

    def _check_data_const_section(self, value: Any, path: tuple) -> None:  # noqa: ANN401
        if not self._expect_object(value, path):
            return
        if not self._check_keys(value, path, ("constants", "partial_constants")):
            return
        if "constants" not in value and "partial_constants" not in value:
            self._add(path, 'One of "constants" and "partial_constants" is required.')
        for key in ("constants", "partial_constants"):
            if key in value:
                # constants may be a tuple or a set, as in 1.12.0
                self._check_search_rules(value[key], (*path, key), regex=False, any_collection=True)

    def _check_data_regex_section(self, value: Any, path: tuple) -> None:  # noqa: ANN401
        if not self._expect_object(value, path):
            return
        if not self._check_keys(value, path, ("rules",)):
            return
        if "rules" in value:
            self._check_search_rules(value["rules"], (*path, "rules"), regex=True)

    def _check_funcs_section(self, value: Any, path: tuple) -> None:  # noqa: ANN401
        if not self._expect_object(value, path):
            return
        for field_type, function in value.items():
            self._check_masking_function(function, (*path, field_type))

    def find_duplicates(self) -> None:
        """Find repeated rules in the table sections, search rules, constants and types."""
        super().find_duplicates()
        value = self.parsed.value
        for section, key in (("field", "rules"), ("field", "constants"), ("data_regex", "rules")):
            if isinstance(value.get(section), dict) and key in value[section]:
                self._search_rule_duplicates((section, key), value[section][key], search_rule_value)
        data_const = value.get("data_const")
        if isinstance(data_const, dict):
            for key, target in (("constants", constant_target), ("partial_constants", partial_constant_target)):
                if isinstance(data_const.get(key), list | tuple | set):
                    self._search_rule_duplicates(("data_const", key), list(data_const[key]), target)
        self._type_duplicates(value)

    def _type_duplicates(self, value: dict) -> None:
        for section in ("funcs", "data_func"):
            if section in value:
                self._type_keys((section,), value[section])
        data_func = value.get("data_func")
        if not isinstance(data_func, dict):
            return
        for field_type, rules in data_func.items():
            self._add_duplicates(("data_func", field_type), rules, data_func_target, self._data_func_content)

    def _search_rule_duplicates(self, path: tuple, rules: list | tuple, target: Target) -> None:
        # a string rule takes the function from funcs, so it differs from an object with anon_func
        def content(rule: Any) -> tuple:  # noqa: ANN401
            return target(rule), rule.get("anon_func") if isinstance(rule, dict) else None

        self._add_duplicates(path, rules, target, content)

    def _type_keys(self, path: tuple, value: Any) -> None:  # noqa: ANN401
        if not isinstance(value, dict):
            return
        keys = list(value)
        for first, second in self._conflicts(keys, normalize_data_type, lambda key: self._type_content(value[key])):
            first_path, second_path = (*path, keys[first]), (*path, keys[second])
            error = (
                f"The same type is given twice: {format_path(list(first_path))} and {format_path(list(second_path))}."
            )
            self._add(second_path, error, at_key=True)

    @staticmethod
    def _is_search_rule_object(item: Any) -> bool:  # noqa: ANN401
        return (
            isinstance(item, dict)
            and item.keys() == set(SEARCH_RULE_KEYS)
            and isinstance(item["rule"], str)
            and isinstance(item["anon_func"], str)
            and bool(item["anon_func"].strip())
        )

    @staticmethod
    def _data_func_content(rule: Any) -> Any:  # noqa: ANN401
        """What a data_func rule says; "n_count" is 1 when it is not given."""
        return {"n_count": 1, **rule} if isinstance(rule, dict) else rule

    def _type_content(self, rules: Any) -> Any:  # noqa: ANN401
        """What a type of funcs or data_func says: its function, or its rules without exact repeats."""
        if not isinstance(rules, list | tuple):
            return rules
        unique: list = []
        for rule in rules:
            content = self._data_func_content(rule)
            if content not in unique:
                unique.append(content)
        return unique


def search_rule_value(rule: str | dict) -> str:
    """The value of a search rule: a string or the "rule" of an object."""
    return rule if isinstance(rule, str) else rule["rule"]


def normalize_constant(value: str) -> str:
    """A constant as the scan compares it: without spaces around and in lower case."""
    return value.strip().lower()


def normalize_partial_constant(value: str) -> str:
    """A partial constant as the scan compares it: in lower case, spaces count."""
    return value.lower()


def constant_target(rule: str | dict) -> str:
    """Target of a rule of data_const.constants."""
    return normalize_constant(search_rule_value(rule))


def partial_constant_target(rule: str | dict) -> str:
    """Target of a rule of data_const.partial_constants."""
    return normalize_partial_constant(search_rule_value(rule))


def data_func_target(rule: dict) -> tuple[str, str]:
    """Target of a data_func rule inside its type: the kind of the scan function and its name."""
    if "scan_func" in rule:
        return "scan_func", rule["scan_func"]
    return "scan_func_per_field", rule["scan_func_per_field"]


def merge_meta(dicts: list[dict]) -> dict:
    """Merge meta dictionaries."""
    return {
        "field": {
            "rules": merge_nested(dicts, "field", "rules", search_rule_value),
            "constants": merge_nested(dicts, "field", "constants", search_rule_value),
        },
        "skip_rules": merge_section(dicts, "skip_rules", whole_rule_target),
        "include_rules": merge_section(dicts, "include_rules", whole_rule_target),
        "data_regex": {"rules": merge_nested(dicts, "data_regex", "rules", search_rule_value)},
        "data_const": {
            "constants": merge_nested(dicts, "data_const", "constants", constant_target),
            "partial_constants": merge_nested(dicts, "data_const", "partial_constants", partial_constant_target),
        },
        "data_func": _merge_data_func(dicts),
        "data_sql_condition": merge_section(dicts, "data_sql_condition", table_target),
        "sens_pg_types": merge_section(dicts, "sens_pg_types", normalize_data_type),
        "funcs": _merge_funcs(dicts),
    }


def _merge_funcs(dicts: list[dict]) -> dict[str, str]:
    """Merge the functions of types: a type of the earlier file is replaced by the same type of the later file."""
    funcs = {}
    for data in dicts:
        for field_type, function in data.get("funcs", {}).items():
            funcs[normalize_data_type(field_type)] = function
    return funcs


def _merge_data_func(dicts: list[dict]) -> dict[str, list[dict]]:
    """Merge data_func: a list of rules for each type, the type is compared after normalization."""
    lists_by_type: dict[str, list[list[dict]]] = {}
    for data in dicts:
        for field_type, rules in data.get("data_func", {}).items():
            lists_by_type.setdefault(normalize_data_type(field_type), []).append(list(rules))
    return {field_type: merge_rule_lists(lists, data_func_target) for field_type, lists in lists_by_type.items()}


def next_rule(previous: SearchRule | None, rule: object, anon_func: str | None) -> SearchRule:
    """Make a rule that goes right after the previous rule of the same list."""
    if previous is None:
        return SearchRule(rule, anon_func)

    other_func_above = previous.position if previous.anon_func != anon_func else previous.other_func_above
    return SearchRule(rule, anon_func, previous.position + 1, other_func_above)


def _rule_and_function(item: str | dict) -> tuple[str, str | None]:
    """A search rule is a string or an object with "rule" and "anon_func"."""
    anon_func = None if isinstance(item, str) else item["anon_func"]
    return search_rule_value(item), anon_func


def _make_search_rules(items: list, compile_flags: int | None = None) -> list[SearchRule]:
    """Make search rules in their order; compile them as regular expressions when flags are given."""
    rules: list[SearchRule] = []
    last = None
    for item in items:
        value, anon_func = _rule_and_function(item)
        rule = value if compile_flags is None else safe_compile(value, compile_flags)
        last = next_rule(last, rule, anon_func)
        rules.append(last)
    return rules


def _make_constant_rules(items: list, normalize: Callable[[str], str]) -> dict[str, SearchRule]:
    """Map normalized constants to their rules in their order; the first place of a constant wins."""
    result: dict[str, SearchRule] = {}
    last = None
    for item in items:
        value, anon_func = _rule_and_function(item)
        key = normalize(value)
        if key not in result:
            last = next_rule(last, key, anon_func)
            result[key] = last
    return result


def make_scan_meta(merged: dict, no_sens_rules: list[dict]) -> dict:
    """Make the meta dictionary of the scan from the merged meta dictionary and the merged no-sens rules."""
    data_const = merged["data_const"]
    constant_rules = _make_constant_rules(data_const["constants"], normalize_constant)
    partial_constant_rules = _make_constant_rules(data_const["partial_constants"], normalize_partial_constant)
    constants_words, constants_phrases = split_constants_to_words_and_phrases(list(constant_rules))
    sens_pg_types = [normalize_data_type(pg_type) for pg_type in merged["sens_pg_types"]]

    return {
        "field": {
            "rules": _make_search_rules(merged["field"]["rules"], compile_flags=0),
            "constants": _make_search_rules(merged["field"]["constants"]),
        },
        "skip_rules": merged["skip_rules"],
        "include_rules": merged["include_rules"],
        # re.DOTALL: values of a field may have line breaks
        "data_regex": {"rules": _make_search_rules(merged["data_regex"]["rules"], compile_flags=re.DOTALL)},
        "data_const": {
            "constants": {"words": constants_words, "phrases": constants_phrases},
            # Order of constants for the search: constant -> rule with its position and anon_func
            "constant_rules": constant_rules,
            "partial_constant_rules": partial_constant_rules,
        },
        "data_func": merged["data_func"],
        "data_sql_condition": merged["data_sql_condition"],
        "sens_pg_types": sens_pg_types or list(SENS_PG_TYPES),
        "funcs": merged["funcs"],
        "no_sens_dictionary": no_sens_rules,
    }
