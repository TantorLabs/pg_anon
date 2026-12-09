"""Kinds of dictionaries and their sections."""

from collections.abc import Iterable
from enum import StrEnum

from pg_anon.dicts.literal import ParsedDict
from pg_anon.dicts.problems import DictProblem


class DictKind(StrEnum):
    META = "meta"
    SENS = "sens"
    NO_SENS = "no-sens"
    TABLES = "tables"


# Section names do not repeat between kinds, so any known section tells the kind of the file
SECTIONS: dict[DictKind, tuple[str, ...]] = {
    DictKind.META: (
        "skip_rules",
        "include_rules",
        "field",
        "sens_pg_types",
        "data_sql_condition",
        "data_func",
        "data_const",
        "data_regex",
        "funcs",
    ),
    DictKind.SENS: ("dictionary", "dictionary_exclude"),
    DictKind.NO_SENS: ("no_sens_dictionary",),
    DictKind.TABLES: ("tables",),
}

KIND_OF_SECTION = {section: kind for kind, sections in SECTIONS.items() for section in sections}


def quoted_list(names: Iterable[str]) -> str:
    """List names in quotes for a message: "a", "b"."""
    return ", ".join(f'"{name}"' for name in names)


def sections_text(kind: DictKind) -> str:
    """List the sections of a kind for a message."""
    return quoted_list(SECTIONS[kind])


def all_sections_text() -> str:
    """List the sections of every kind for a message."""
    return "; ".join(f"{kind.value} - {sections_text(kind)}" for kind in SECTIONS)


def find_kind(parsed: ParsedDict) -> tuple[DictKind | None, list[DictProblem]]:
    """Find the kind of a dictionary by its known sections."""
    kinds: dict[DictKind, str] = {}
    for section in parsed.value:
        kind = KIND_OF_SECTION.get(section)
        if kind is not None and kind not in kinds:
            kinds[kind] = section

    if not kinds:
        names = quoted_list(str(section) for section in parsed.value)
        error = f"Cannot tell the kind of the dictionary: no known sections ({names}). Known sections: {all_sections_text()}."
        return None, [parsed.problem((), error)]

    if len(kinds) > 1:
        (first_kind, first_section), (second_kind, second_section) = list(kinds.items())[:2]
        error = (
            f'Sections of two kinds in one file: "{first_section}" ({first_kind}), "{second_section}" ({second_kind}).'
        )
        return None, [parsed.problem((second_section,), error, at_key=True)]

    return next(iter(kinds)), []
