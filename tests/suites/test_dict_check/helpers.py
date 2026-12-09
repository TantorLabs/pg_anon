from __future__ import annotations


def position(text: str, needle: str, nth: int = 0) -> tuple[int, int]:
    """Return the 1-based line and column (in characters) of the nth occurrence of needle."""
    index = -1
    for _ in range(nth + 1):
        index = text.index(needle, index + 1)
    before = text[:index]
    line = before.count("\n") + 1
    column = index - (before.rfind("\n") + 1) + 1
    return line, column


def assert_one_problem(result, path, *words: str, line=None, column=None, error=None) -> dict:
    """Check that the run failed with exactly one problem at the given path."""
    code, problems = result
    assert code == 1
    assert len(problems) == 1, problems
    found = problems[0]
    assert found["path"] == path
    if error is not None:
        assert found["error"] == error
    for word in words:
        assert word in found["error"], found["error"]
    if line is not None:
        assert found["line"] == line
    if column is not None:
        assert found["column"] == column
    return found


def assert_accepted(result) -> None:
    assert result == (0, [])


def fill(template: str, *values: str) -> str:
    """Put the values into the %s marks of the template one by one."""
    for value in values:
        template = template.replace("%s", value, 1)
    return template
