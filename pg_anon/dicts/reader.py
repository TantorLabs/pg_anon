"""Reading dictionary files: checking for "pg_anon dict check" and reading for the modes."""

from pg_anon.dicts.kinds import DictKind, find_kind
from pg_anon.dicts.literal import parse_dict, ParsedDict
from pg_anon.dicts.meta import MetaChecker
from pg_anon.dicts.no_sens import NoSensChecker
from pg_anon.dicts.problems import DictError, DictProblem, sort_by_place
from pg_anon.dicts.sens import SensChecker
from pg_anon.dicts.source import DictSource, source_from_file
from pg_anon.dicts.tables import TablesChecker

CHECKERS = {
    DictKind.META: MetaChecker,
    DictKind.SENS: SensChecker,
    DictKind.NO_SENS: NoSensChecker,
    DictKind.TABLES: TablesChecker,
}


def check_form(parsed: ParsedDict, kind: DictKind) -> list[DictProblem]:
    """Check the sections of a dictionary of the given kind; return all problems."""
    return CHECKERS[kind](parsed).check()


def check_sources(sources: list[DictSource]) -> list[DictProblem]:
    """Check each dictionary on its own and return all problems, file by file."""
    problems = []
    for source in sources:
        parsed, source_problems = _parse_source(source)
        if parsed is not None:
            kind, source_problems = find_kind(parsed)
            if kind is not None:
                source_problems = check_form(parsed, kind)
        problems.extend(sort_by_place(source_problems))
    return problems


def _parse_source(source: DictSource) -> tuple[ParsedDict | None, list[DictProblem]]:
    """Parse a source; return the dictionary, or the problems that stop reading it."""
    if source.problem is not None:
        return None, [source.problem]
    return parse_dict(source)


def dict_values(parsed_dicts: list[ParsedDict]) -> list[dict]:
    """Take the dictionaries themselves, without their names and places."""
    return [parsed.value for parsed in parsed_dicts]


class DictReader:
    """Reads the dictionaries of several options and keeps the problems of all of them."""

    def __init__(self) -> None:
        self.problems: list[DictProblem] = []

    def read(self, kind: DictKind, sources: list[DictSource]) -> list[ParsedDict]:
        """Read the dictionaries of one option with the kind of the option; problems are kept, not raised."""
        dicts = []
        for source in sources:
            parsed, problems = _parse_source(source)
            if parsed is not None:
                problems = check_form(parsed, kind)
                dicts.append(parsed)
            self.problems.extend(sort_by_place(problems))
        return dicts

    def read_files(self, kind: DictKind, file_names: list[str] | None) -> list[ParsedDict]:
        """Read the dictionary files of one option with the kind of the option."""
        return self.read(kind, [source_from_file(name) for name in file_names or []])

    def raise_problems(self) -> None:
        """Raise DictError with the problems of all dictionaries read so far, if there are any."""
        if self.problems:
            raise DictError(self.problems)
