"""The sensitive dictionary: checking, merging and the places of its rules."""

import dataclasses
from collections.abc import Hashable
from typing import Any

from pg_anon.dicts.base import Checker, merge_section, merge_table_fields, table_target, whole_rule_target
from pg_anon.dicts.kinds import DictKind
from pg_anon.dicts.literal import ParsedDict

RAW_SQL_ERROR = '"raw_sql" is no longer supported: use "fields" and "sql_condition" instead.'
KEEP_FIELD_AS_IS = " To keep the value as is, remove the field or write its name."


class SensChecker(Checker):
    KIND = DictKind.SENS
    TABLE_SECTIONS = ("dictionary",)

    def _check_section(self, section: str, value: Any, path: tuple) -> None:  # noqa: ANN401
        match section:
            case "dictionary":
                self._list_of(value, path, self._check_sens_rule)
            case "dictionary_exclude":
                self._list_of(value, path, self._check_table_rule)

    def _check_sens_rule(self, rule: Any, path: tuple) -> None:  # noqa: ANN401
        if not self._expect_object(rule, path):
            return
        if "raw_sql" in rule:
            self._add((*path, "raw_sql"), RAW_SQL_ERROR, at_key=True)
        for key in ("schema_mask", "table_mask"):
            if key in rule:
                self._add((*path, key), 'Masks are not allowed in "dictionary": use "schema" and "table".', at_key=True)
        # raw_sql and masks have their own errors above, so the hint does not offer them
        allowed = ("schema", "table", "fields", "sql_condition", "raw_sql", "schema_mask", "table_mask")
        hint = ("schema", "table", "fields", "sql_condition")
        # a mask has its own error above, so its name is not reported as missing too
        required = tuple(key for key in ("schema", "table") if f"{key}_mask" not in rule) + ("fields",)
        self._check_keys(rule, path, allowed, required, hint)
        for key in ("schema", "table", "sql_condition"):
            if key in rule:
                self._expect_string(rule[key], (*path, key))
        if "fields" in rule and self._expect_object(rule["fields"], (*path, "fields")):
            for field, function in rule["fields"].items():
                self._check_masking_function(function, (*path, "fields", field), KEEP_FIELD_AS_IS)


def _merge_sens_rule(later: dict, earlier: dict) -> None:
    """Add to the rule of the later file the fields and the condition that only the earlier file gives."""
    for field, function in earlier.get("fields", {}).items():
        later["fields"].setdefault(field, function)
    if "sql_condition" in earlier:
        later.setdefault("sql_condition", earlier["sql_condition"])


@dataclasses.dataclass
class FilePlace:
    """The file name and the path of a rule in the file."""

    file: str
    path: list


@dataclasses.dataclass
class SensPlaces:
    """Where the rules of the merged sensitive dictionary come from; the later file wins."""

    rules: dict[tuple, FilePlace] = dataclasses.field(default_factory=dict)  # table of a "dictionary" rule
    fields: dict[tuple, FilePlace] = dataclasses.field(default_factory=dict)  # (table, field)
    excludes: dict[Hashable, FilePlace] = dataclasses.field(default_factory=dict)  # "dictionary_exclude" rule


def sens_places(parsed_dicts: list[ParsedDict]) -> SensPlaces:
    """Find the file and the path of each rule and field in the dictionaries."""
    places = SensPlaces()
    for parsed in reversed(parsed_dicts):
        name, data = parsed.name, parsed.value
        for index, rule in enumerate(data.get("dictionary", [])):
            table = table_target(rule)
            places.rules.setdefault(table, FilePlace(name, ["dictionary", index]))
            for field in rule.get("fields", {}):
                places.fields.setdefault((table, field), FilePlace(name, ["dictionary", index, "fields", field]))
        for index, rule in enumerate(data.get("dictionary_exclude", [])):
            places.excludes.setdefault(whole_rule_target(rule), FilePlace(name, ["dictionary_exclude", index]))
    return places


@dataclasses.dataclass
class SensDict:
    """The merged sensitive dictionary of a run: its rules, its excludes and the files they come from."""

    rules: list[dict] = dataclasses.field(default_factory=list)
    excludes: list[dict] = dataclasses.field(default_factory=list)
    places: SensPlaces = dataclasses.field(default_factory=SensPlaces)

    @classmethod
    def from_parsed(cls, parsed_dicts: list[ParsedDict]) -> "SensDict":
        """Merge the dictionaries in the order of the options; rules of one table are merged by fields."""
        dicts = [parsed.value for parsed in parsed_dicts]
        rules = merge_table_fields(dicts, "dictionary", _merge_sens_rule)
        excludes = merge_section(dicts, "dictionary_exclude", whole_rule_target)
        return cls(rules, excludes, sens_places(parsed_dicts))

    def field_file(self, rule: dict, field: str) -> str:
        """The file of the rule that gives the function of the field."""
        return self.places.fields[(table_target(rule), field)].file
