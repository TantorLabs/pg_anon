"""Text of a dictionary: from a file or from the content of a REST request."""

from dataclasses import dataclass
from pathlib import Path

from pg_anon.dicts.problems import DictProblem


@dataclass
class DictSource:
    """A dictionary to read: its name for messages and its text, or the problem that stops reading it."""

    name: str
    text: str | None = None
    problem: DictProblem | None = None


def source_from_file(file_name: str) -> DictSource:
    """Read the text of a dictionary file; a file that cannot be read gives a problem."""
    path = Path(file_name)
    try:
        if path.is_dir():
            directory = file_name.rstrip("/")
            return _failed(file_name, f"This is a directory. Give files, for example {directory}/*.py.")
        data = path.read_bytes()
    except FileNotFoundError:
        return _failed(file_name, f"File not found: {file_name}.")
    except OSError as exc:
        return _failed(file_name, f"Cannot read the file: {exc.strerror or exc}.")

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        return _not_utf8(file_name, data[: exc.start].decode("utf-8"))

    return DictSource(file_name, text)


def source_from_content(name: str, content: str) -> DictSource:
    """Take the text of a dictionary sent in a REST request."""
    return DictSource(name, content)


def _not_utf8(file_name: str, text_before: str) -> DictSource:
    """The file is not in UTF-8: the problem points to the first wrong byte, the column counts characters."""
    text_before = text_before.removeprefix("\ufeff")
    line = text_before.count("\n") + 1
    column = len(text_before) - (text_before.rfind("\n") + 1) + 1
    return DictSource(file_name, problem=DictProblem(file_name, None, line, column, "The file is not in UTF-8."))


def _failed(file_name: str, error: str) -> DictSource:
    return DictSource(file_name, problem=DictProblem(file_name, None, None, None, error))
