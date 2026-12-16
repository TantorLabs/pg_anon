"""Tools shared by the kinds of dictionaries: checking the form, finding repeated rules, merging files.

Two rules with the same target and different content in one file are a duplicate; an exact repeat is not a problem,
it is read once. In different files the rule of the later file replaces the rule of the earlier file.
"""

from collections.abc import Callable, Hashable, Iterator
from typing import Any, ClassVar

from pg_anon.common.errors import ErrorCode
from pg_anon.dicts.kinds import DictKind, quoted_list, SECTIONS, sections_text
from pg_anon.dicts.literal import ParsedDict
from pg_anon.dicts.problems import DictProblem, format_path
from pg_anon.dicts.rules import mask_error, regex_error

TABLE_KEYS = ("schema", "schema_mask", "table", "table_mask")
EMPTY_FUNCTION = "The masking function is empty."

Target = Callable[[Any], Hashable]


class Checker:
    """Checks the form of a dictionary of one kind; a kind is a subclass with its sections."""

    KIND: DictKind
    CODE = ErrorCode.INVALID_DICT_FILE
    # sections where a rule names a table and a repeat of the table with other content is a duplicate
    TABLE_SECTIONS: tuple[str, ...] = ()
    # the order matters: the first type that fits gives the name
    TYPE_NAMES: ClassVar[dict[type, str]] = {
        dict: "an object",
        list: "a list",
        tuple: "a tuple",
        set: "a set",
        str: "a string",
        bytes: "bytes",
        int: "an integer",
    }

    def __init__(self, parsed: ParsedDict) -> None:
        self.parsed = parsed
        self.problems: list[DictProblem] = []

    def check(self) -> list[DictProblem]:
        """Check the sections; return all problems: unknown sections, then the sections, then the duplicates."""
        sections = self.parsed.value
        for section in sections:
            if section not in SECTIONS[self.KIND]:
                error = f'Unknown section "{section}". Allowed sections: {sections_text(self.KIND)}.'
                self._add((section,), error, at_key=True)

        for section, value in sections.items():
            if section in SECTIONS[self.KIND]:
                self._check_section(section, value, (section,))

        self.find_duplicates()
        return self.problems

    def _check_section(self, section: str, value: Any, path: tuple) -> None:  # noqa: ANN401
        """Check one known section; each kind of dictionary checks its own sections."""
        raise NotImplementedError

    def find_duplicates(self) -> None:
        """Find rules with the same target and different content in one section of one file."""
        for section in self.TABLE_SECTIONS:
            if section in self.parsed.value:
                self._add_duplicates((section,), self.parsed.value[section], table_target, self._rule_content)

    def _add(self, path: tuple, error: str, *, at_key: bool = False) -> None:
        self.problems.append(self.parsed.problem(path, error, self.CODE, at_key=at_key))

    def _expected(self, path: tuple, what: str, value: Any) -> None:  # noqa: ANN401
        self._add(path, f"Expected {what}, got {self._type_name(value)}.")

    def _expect_object(self, value: Any, path: tuple) -> bool:  # noqa: ANN401
        if isinstance(value, dict):
            return True
        self._expected(path, "an object", value)
        return False

    def _expect_list(self, value: Any, path: tuple, *, any_collection: bool = False) -> bool:  # noqa: ANN401
        if isinstance(value, list) or (any_collection and isinstance(value, tuple | set)):
            return True
        self._expected(path, "a list", value)
        return False

    def _expect_string(self, value: Any, path: tuple, what: str = "a string") -> bool:  # noqa: ANN401
        if isinstance(value, str):
            return True
        self._expected(path, what, value)
        return False

    def _check_masking_function(self, value: Any, path: tuple, hint: str = "") -> None:  # noqa: ANN401
        """A masking function is a non-empty string: an empty one would leave the value as is."""
        if self._expect_string(value, path) and not value.strip():
            self._add(path, EMPTY_FUNCTION + hint)

    def _check_keys(
        self,
        rule: dict,
        path: tuple,
        allowed: tuple[str, ...],
        required: tuple[str, ...] = (),
        hint: tuple[str, ...] | None = None,
    ) -> bool:
        """Check unknown and missing keys of an object; return False if a key is unknown."""
        unknown = [key for key in rule if key not in allowed]
        for key in unknown:
            keys = quoted_list(hint or allowed)
            self._add((*path, key), f'Unknown key "{key}". Allowed keys: {keys}.', at_key=True)
        # a mistyped key is not reported once more as a missing key
        if unknown:
            return False
        for key in required:
            if key not in rule:
                self._add(path, f'Required key "{key}" is missing.')
        return True

    def _one_of(self, rule: dict, path: tuple, first: str, second: str, *, required: bool) -> None:
        if first in rule and second in rule:
            self._add(path, f'Use only one of "{first}" and "{second}".')
        elif required and first not in rule and second not in rule:
            self._add(path, f'One of "{first}" and "{second}" is required.')

    def _check_regex(self, value: Any, path: tuple, *, mask: bool = False) -> None:  # noqa: ANN401
        if not self._expect_string(value, path):
            return
        error = mask_error(value) if mask else regex_error(value)
        if error is not None:
            self._add(path, error)

    def _check_field_names(self, value: Any, path: tuple) -> None:  # noqa: ANN401
        if self._expect_list(value, path):
            for index, name in enumerate(value):
                self._expect_string(name, (*path, index), "a field name (string)")

    def _check_table_rule(  # noqa: PLR0913
        self,
        rule: Any,  # noqa: ANN401
        path: tuple,
        *,
        extra_keys: tuple[str, ...] = (),
        required: tuple[str, ...] = (),
        table_required: bool = True,
        masks: bool = True,
    ) -> bool:
        """Check a rule that names tables by schema and table, or by masks; return False if the rule is not an object."""
        if not self._expect_object(rule, path):
            return False
        allowed = (TABLE_KEYS if masks else ("schema", "table")) + extra_keys
        if self._check_keys(rule, path, allowed, required) and masks:
            self._one_of(rule, path, "schema", "schema_mask", required=True)
            self._one_of(rule, path, "table", "table_mask", required=table_required)
        for key in TABLE_KEYS:
            if key in rule:
                if key.endswith("_mask"):
                    self._check_regex(rule[key], (*path, key), mask=True)
                else:
                    self._expect_string(rule[key], (*path, key))
        return True

    def _list_of(self, value: Any, path: tuple, check_item: Callable[[Any, tuple], Any]) -> None:  # noqa: ANN401
        if self._expect_list(value, path):
            for index, item in enumerate(value):
                check_item(item, (*path, index))

    def _add_duplicates(self, path: tuple, items: Any, target: Target, content: Callable[[Any], Any]) -> None:  # noqa: ANN401
        """Add a problem for each item that repeats an earlier item with the same target and other content."""
        if not isinstance(items, list | tuple):
            return
        for first, second in self._conflicts(items, target, content):
            first_path, second_path = (*path, first), (*path, second)
            self._add(second_path, self._message(path, items[second], first_path, second_path))

    def _message(self, path: tuple, rule: Any, first_path: tuple, second_path: tuple) -> str:  # noqa: ANN401
        places = f"{format_path(list(first_path))} and {format_path(list(second_path))}"
        if path[0] in self.TABLE_SECTIONS and "schema" in rule and "table" in rule:
            return f'The rule for table "{rule["schema"]}.{rule["table"]}" is given twice: {places}.'
        return f"The same rule is given twice: {places}. The second rule never matches."

    @staticmethod
    def _type_name(value: Any) -> str:  # noqa: ANN401
        """Name the type of a value for a message."""
        if isinstance(value, bool):
            return "true or false"
        for value_type, name in Checker.TYPE_NAMES.items():
            if isinstance(value, value_type):
                return name
        if value is None:
            return "None"
        return "a number"

    @staticmethod
    def _rule_content(rule: Any) -> Any:  # noqa: ANN401
        """What a rule says, to compare two rules; a list of fields is compared as a set."""
        if isinstance(rule, dict) and isinstance(rule.get("fields"), list):
            return {**rule, "fields": set(map(str, rule["fields"]))}
        return rule

    @staticmethod
    def _conflicts(items: list | tuple, target: Target, content: Callable[[Any], Any]) -> Iterator[tuple[int, int]]:
        """Yield (index of the first, index of the repeat) for each repeated target with other content."""
        first_of: dict[Hashable, int] = {}
        for index, key in enumerate(Checker._safe_targets(items, target)):
            if key not in first_of:
                first_of[key] = index
            elif content(items[first_of[key]]) != content(items[index]):
                yield first_of[key], index

    @staticmethod
    def _safe_targets(items: list | tuple, target: Target) -> Iterator[Hashable]:
        """Targets of the items; an item with a wrong form gets its own target and never repeats."""
        for item in items:
            try:
                value = target(item)
                hash(value)
            except (KeyError, TypeError, AttributeError):
                yield object()
            else:
                yield value


def table_target(rule: dict) -> tuple:
    """Target of a rule that names a table: schema or its mask, table or its mask."""
    schema = ("schema", rule["schema"]) if "schema" in rule else ("schema_mask", rule.get("schema_mask"))
    table = ("table", rule["table"]) if "table" in rule else ("table_mask", rule.get("table_mask"))
    return schema, table


def whole_rule_target(rule: dict) -> Hashable:
    """Target of a rule that is all its target; fields are compared as a set."""
    return frozenset((key, frozenset(value) if key == "fields" else value) for key, value in rule.items())


def merge_rule_lists(lists: list[list], target: Target) -> list:
    """Merge lists of rules of several files: later file first, a repeated target is skipped."""
    result = []
    seen = set()
    for rules in reversed(lists):
        for rule in rules:
            key = target(rule)
            if key not in seen:
                seen.add(key)
                result.append(rule)
    return result


def merge_section(dicts: list[dict], section: str, target: Target) -> list:
    """Merge the rules of a section of several files."""
    return merge_rule_lists([list(data.get(section, [])) for data in dicts], target)


def merge_nested(dicts: list[dict], section: str, key: str, target: Target) -> list:
    """Merge the rules of a key inside a section of several files."""
    return merge_rule_lists([list(data.get(section, {}).get(key, [])) for data in dicts], target)


def merge_table_fields(dicts: list[dict], section: str, merge_rule: Callable[[dict, dict], None]) -> list[dict]:
    """Merge rules of one table from several files by fields, starting from the later file."""
    merged: dict[Hashable, dict] = {}
    for data in reversed(dicts):
        for rule in data.get(section, []):
            key = table_target(rule)
            if key in merged:
                merge_rule(merged[key], rule)
            else:
                merged[key] = copy_rule(rule)
    return list(merged.values())


def copy_rule(rule: dict) -> dict:
    """Copy a rule with its fields, so merging does not change the rule of the file."""
    copy = dict(rule)
    if "fields" in copy:
        fields = copy["fields"]
        copy["fields"] = dict(fields) if isinstance(fields, dict) else list(fields)
    return copy
