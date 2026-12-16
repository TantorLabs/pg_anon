"""The dictionary of not sensitive fields: checking and merging."""

from typing import Any

from pg_anon.dicts.base import Checker, merge_table_fields
from pg_anon.dicts.kinds import DictKind


class NoSensChecker(Checker):
    KIND = DictKind.NO_SENS
    TABLE_SECTIONS = ("no_sens_dictionary",)

    def _check_section(self, section: str, value: Any, path: tuple) -> None:  # noqa: ANN401
        match section:
            case "no_sens_dictionary":
                self._list_of(value, path, self._check_no_sens_rule)

    def _check_no_sens_rule(self, rule: Any, path: tuple) -> None:  # noqa: ANN401
        required = ("schema", "table", "fields")
        if (
            self._check_table_rule(rule, path, extra_keys=("fields",), required=required, masks=False)
            and "fields" in rule
        ):
            self._check_field_names(rule["fields"], (*path, "fields"))


def merge_no_sens(dicts: list[dict]) -> list[dict]:
    """Merge dictionaries of not sensitive fields; rules of one table are merged by fields."""
    return merge_table_fields(dicts, "no_sens_dictionary", _merge_no_sens_rule)


def _merge_no_sens_rule(later: dict, earlier: dict) -> None:
    """A field is not sensitive if any rule of the table names it."""
    for field in earlier.get("fields", []):
        if field not in later["fields"]:
            later["fields"].append(field)
