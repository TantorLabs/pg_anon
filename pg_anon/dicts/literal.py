"""Reading a dictionary as a Python literal, with the line and column of each element."""

import ast
import re
from dataclasses import dataclass, field
from typing import Any

from pg_anon.common.errors import ErrorCode
from pg_anon.dicts.problems import DictProblem
from pg_anon.dicts.source import DictSource

NOT_OBJECT = "The dictionary must be a non-empty object {...}."
JSON_WORDS = {"true": "True", "false": "False", "null": "None"}
SHOWN_VALUE_LENGTH = 40
LINE_BREAK = re.compile(r"\r\n|\r|\n")
LITERAL_ERRORS = (ValueError, TypeError, SyntaxError, RecursionError)


@dataclass(frozen=True)
class Place:
    """Line and column in the source text, both from 1; the column counts characters."""

    line: int
    column: int


@dataclass
class ParsedDict:
    """A dictionary and the places of its elements: of values and of keys, by path."""

    name: str
    value: dict
    places: dict[tuple, Place] = field(default_factory=dict)
    key_places: dict[tuple, Place] = field(default_factory=dict)

    def place(self, path: tuple) -> Place:
        """Place of the value at the path; for a path that is not in the file, the place of the closest parent."""
        while path not in self.places:
            path = path[:-1]
        return self.places[path]

    def problem(
        self, path: tuple, error: str, code: ErrorCode = ErrorCode.INVALID_DICT_FILE, *, at_key: bool = False
    ) -> DictProblem:
        """Make a problem for the value at the path, or for its key."""
        place = self.key_places[path] if at_key else self.place(path)
        return DictProblem.at(self.name, list(path), place, error, code)


def not_literal_text(reason: str) -> str:
    """The message about a text that is not a literal; the reason may end with its own punctuation."""
    end = "" if reason.endswith((".", "?", "!")) else "."
    return f"The file is not a Python literal: {reason}{end}"


def parse_dict(source: DictSource) -> tuple[ParsedDict | None, list[DictProblem]]:
    """Parse the text of a dictionary; return the dictionary or the problems that stop reading it."""
    return _Parser(source).parse()


class _Parser:
    def __init__(self, source: DictSource) -> None:
        self.name = source.name
        # editors on Windows save UTF-8 with a BOM mark; it is not part of the text
        text = (source.text or "").removeprefix("\ufeff")
        # the text is read from its first element, as in 1.12.0, but places count from the start of the file
        self.body = text.lstrip()
        skipped = text[: len(text) - len(self.body)]
        skipped_lines = LINE_BREAK.split(skipped)
        self.skipped_lines = len(skipped_lines) - 1
        self.first_line_indent = len(skipped_lines[-1])
        self.lines = LINE_BREAK.split(self.body)
        self.problems: list[DictProblem] = []
        self.places: dict[tuple, Place] = {}
        self.key_places: dict[tuple, Place] = {}

    def parse(self) -> tuple[ParsedDict | None, list[DictProblem]]:
        if self._has_no_value():
            return None, [self._problem([], Place(1, 1), NOT_OBJECT)]

        try:
            tree = ast.parse(self.body, mode="eval")
        except SyntaxError as exc:
            place = self._shift(exc.lineno or 1, exc.offset or 1)
            return None, [self._problem(None, place, not_literal_text(exc.msg))]
        except (RecursionError, MemoryError):
            return None, [self._problem(None, Place(1, 1), not_literal_text("the expression is too deep"))]

        value = self._convert(tree.body, ())
        if self.problems:
            return None, self.problems
        if not isinstance(value, dict) or not value:
            return None, [self._problem([], self._place(tree.body), NOT_OBJECT)]

        return ParsedDict(self.name, value, self.places, self.key_places), []

    def _has_no_value(self) -> bool:
        """The text is empty or has only comments."""
        return all(not line.strip() or line.strip().startswith("#") for line in self.lines)

    def _convert(self, node: ast.expr, path: tuple) -> Any:  # noqa: ANN401
        self.places[path] = self._place(node)

        if isinstance(node, ast.Dict):
            return self._convert_dict(node, path)

        if isinstance(node, ast.List | ast.Tuple | ast.Set):
            items = [self._convert(item, (*path, index)) for index, item in enumerate(node.elts)]
            if isinstance(node, ast.List):
                return items
            if isinstance(node, ast.Tuple):
                return tuple(items)
            try:
                return set(items)
            except TypeError:
                self._not_literal(node, "a set can have only strings, numbers and other simple values")
                return None

        return self._convert_leaf(node)

    def _convert_dict(self, node: ast.Dict, path: tuple) -> dict:
        result: dict[str, Any] = {}
        for key_node, value_node in zip(node.keys, node.values, strict=True):
            if key_node is None:
                self._not_literal(value_node, "** is not allowed in a dictionary")
                continue
            key = self._dict_key(key_node, path, result)
            if key is None:
                continue
            self.key_places[(*path, key)] = self._place(key_node)
            result[key] = self._convert(value_node, (*path, key))
        return result

    def _dict_key(self, key_node: ast.expr, path: tuple, result: dict) -> str | None:
        """Return the key of an object, or None with a problem: the key is not a string or is given twice."""
        if not (isinstance(key_node, ast.Constant) and isinstance(key_node.value, str)):
            self._wrong_key(key_node, path)
            return None
        key = key_node.value
        if key in result:
            error = f'The key "{key}" is given twice.'
            self.problems.append(self._problem([*path, key], self._place(key_node), error))
            return None
        return key

    def _wrong_key(self, key_node: ast.expr, path: tuple) -> None:
        """Record the problem of a key that is not a string: not a literal at all, or a literal of another type."""
        try:
            ast.literal_eval(key_node)
        except LITERAL_ERRORS:
            self._not_literal(key_node, self._describe(key_node))
            return
        # the key is a literal, so it is short and not deep: unparse is safe and shows it in a normal form
        error = f"A key must be a string, got {ast.unparse(key_node)}."
        self.problems.append(self._problem(list(path), self._place(key_node), error))

    def _convert_leaf(self, node: ast.expr) -> Any:  # noqa: ANN401
        try:
            return ast.literal_eval(node)
        except LITERAL_ERRORS:
            self._not_literal(node, self._describe(node))
            # the value is not used: a dictionary with problems is not returned
            return None

    def _describe(self, node: ast.expr) -> str:
        text = self._source_text(node)
        if text in JSON_WORDS:
            return f'"{text}" is not a literal value, use {JSON_WORDS[text]}'
        if len(text) > SHOWN_VALUE_LENGTH:
            text = text[:SHOWN_VALUE_LENGTH] + "..."
        return f'"{text}" is not a literal value'

    def _source_text(self, node: ast.expr) -> str:
        """The text of the node as it is written in the file."""
        return ast.get_source_segment(self.body, node) or ""

    def _not_literal(self, node: ast.expr, error: str) -> None:
        self.problems.append(self._problem(None, self._place(node), not_literal_text(error)))

    def _place(self, node: ast.expr) -> Place:
        # col_offset of the parser counts bytes of UTF-8, the place counts characters
        line_text = self.lines[node.lineno - 1]
        column = len(line_text.encode()[: node.col_offset].decode(errors="ignore"))
        return self._shift(node.lineno, column + 1)

    def _shift(self, line: int, column: int) -> Place:
        if line == 1:
            column += self.first_line_indent
        return Place(line + self.skipped_lines, column)

    def _problem(self, path: list | None, place: Place, error: str) -> DictProblem:
        return DictProblem.at(self.name, path, place, error)
