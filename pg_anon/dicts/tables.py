"""The dictionary of tables: checking and merging."""

from typing import Any

from pg_anon.dicts.base import Checker, merge_section, whole_rule_target
from pg_anon.dicts.kinds import DictKind


class TablesChecker(Checker):
    KIND = DictKind.TABLES

    def _check_section(self, section: str, value: Any, path: tuple) -> None:  # noqa: ANN401
        match section:
            case "tables":
                self._list_of(value, path, self._check_table_rule)


def merge_tables(dicts: list[dict]) -> list[dict]:
    """Merge lists of tables."""
    return merge_section(dicts, "tables", whole_rule_target)
