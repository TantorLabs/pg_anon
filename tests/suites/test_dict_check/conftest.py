from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from pg_anon.cli import main

if TYPE_CHECKING:
    from collections.abc import Callable


@pytest.fixture(autouse=True)
def in_tmp_dir(tmp_path, monkeypatch) -> None:
    """Run every check from the temporary folder so file names stay relative."""
    monkeypatch.chdir(tmp_path)


@pytest.fixture
def write_dict(tmp_path) -> Callable[[str, str | bytes], str]:
    def _write(name: str, content: str | bytes) -> str:
        data = content if isinstance(content, bytes) else content.encode("utf-8")
        (tmp_path / name).write_bytes(data)
        return name

    return _write


@pytest.fixture
def run_check(capsys) -> Callable[..., tuple[int, list[dict]]]:
    def _run(*files: str) -> tuple[int, list[dict]]:
        code = 0
        try:
            main(["dict", "check", *files, "--json"])
        except SystemExit as exc:
            code = exc.code if exc.code is not None else 0
        return code, json.loads(capsys.readouterr().out)

    return _run
