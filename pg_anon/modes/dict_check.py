import json

from pg_anon.dicts.problems import count_errors
from pg_anon.dicts.reader import check_sources
from pg_anon.dicts.source import source_from_file


def run_dict_check(files: list[str], *, as_json: bool) -> int:
    """Check dictionary files, print the problems and return the exit code."""
    problems = check_sources([source_from_file(file_name) for file_name in files])

    if as_json:
        print(json.dumps([problem.to_dict() for problem in problems], ensure_ascii=False, indent=2))
    elif problems:
        for problem in problems:
            print(problem.to_text())
        print(f"{count_errors(len(problems))}.")

    return 1 if problems else 0
