"""Problems found in dictionary files."""

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pg_anon.common.errors import ErrorCode, PgAnonError

if TYPE_CHECKING:
    from pg_anon.dicts.literal import Place

DictPath = list[str | int]


@dataclass
class DictProblem:
    """One problem of a dictionary file: where it is and what is wrong."""

    file: str
    path: DictPath | None
    line: int | None
    column: int | None
    error: str
    code: ErrorCode = ErrorCode.INVALID_DICT_FILE

    @classmethod
    def at(
        cls, file: str, path: DictPath | None, place: "Place", error: str, code: ErrorCode = ErrorCode.INVALID_DICT_FILE
    ) -> "DictProblem":
        """Make a problem that points to the place in the file; the place has the line and the column."""
        return cls(file, path, place.line, place.column, error, code)

    def to_dict(self) -> dict:
        """Return the problem as it is shown in JSON."""
        return {
            "file": self.file,
            "path": self.path,
            "line": self.line,
            "column": self.column,
            "error": self.error,
        }

    def to_text(self) -> str:
        """Return the problem as one line of text."""
        return f"ERROR {self.to_log_text()}"

    def to_log_text(self) -> str:
        """Return the problem as one line of a log, where the level already says ERROR."""
        place = self.file
        if self.line is not None:
            place += f":{self.line}:{self.column}"
        if self.path:
            return f"{place} {format_path(self.path)}: {self.error}"
        return f"{place}: {self.error}"


def format_path(path: DictPath) -> str:
    """Write a path as text: dictionary[0].fields.email, fields["e-mail"]."""
    text = ""
    for key in path:
        if isinstance(key, int):
            text += f"[{key}]"
        elif key.isidentifier():
            text += f".{key}" if text else key
        else:
            text += f'["{key}"]'
    return text


def sort_by_place(problems: list[DictProblem]) -> list[DictProblem]:
    """Sort the problems of one file by line, then by column."""
    return sorted(problems, key=lambda p: (p.line or 0, p.column or 0))


def count_errors(count: int) -> str:
    """Write the number of errors: 1 error, 2 errors."""
    return "1 error" if count == 1 else f"{count} errors"


class DictError(PgAnonError):
    """Errors of input dictionaries: the code of the first problem and all problems in the text."""

    def __init__(self, problems: list[DictProblem]) -> None:
        self.problems = problems
        lines = [problem.to_text() for problem in self.problems]
        message = f"Dictionaries have {count_errors(len(lines))}:\n" + "\n".join(lines)
        super().__init__(self.problems[0].code, message)

    def log_to(self, logger: logging.Logger, failed: str) -> None:
        """Log the failure as records: the number of errors, then one record per problem."""
        logger.error("%s: Dictionaries have %s", failed, count_errors(len(self.problems)))
        for problem in self.problems:
            logger.error(problem.to_log_text())

    def __reduce__(self) -> tuple:
        # the error goes from the mode subprocess to the REST callback through pickle
        return DictError, (self.problems,)
