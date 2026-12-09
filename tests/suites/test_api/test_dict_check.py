"""REST method that checks dictionaries without a database."""

from __future__ import annotations

import json
import tempfile

import pytest

import pg_anon.common.utils as pg_anon_utils
from .conftest import input_dict_text
from .helpers import dict_entry, SENS_WITH_MASK, SENS_WITH_MASK_PLACE
from pg_anon.cli import main
from pg_anon.common.errors import ErrorCode
from pg_anon.rest_api.api import app

URL = "/api/stateless/dict/check"
PROBLEM_KEYS = {"file", "path", "line", "column", "error"}

META_WITH_FIELD_OBJECT = "{'skip_rules': [{'schema': 's', 'table': 't', 'fields': [{'a': 1}]}]}"
SENS_KEY_TWICE = "{'dictionary': [{'schema': 's', 'table': 't', 'fields': {'a': 'md5(a)', 'a': 'a'}}]}"


def cli_problems(tmp_path, monkeypatch, capsys, name: str, content: str) -> list[dict]:
    """Return the problems that the command line prints for the same file."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / name).write_text(content, encoding="utf-8")
    capsys.readouterr()
    with pytest.raises(SystemExit) as exit_info:
        main(["dict", "check", name, "--json"])
    assert exit_info.value.code == 1
    return json.loads(capsys.readouterr().out)


async def test_mask_in_dictionary_is_rejected_with_problems_of_command_line(api_client, tmp_path, monkeypatch, capsys):
    expected = cli_problems(tmp_path, monkeypatch, capsys, "editor.py", SENS_WITH_MASK)
    temp_dir = tmp_path / "temp"
    runs_dir = tmp_path / "pg_anon_runs"
    temp_dir.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_dir))
    monkeypatch.setattr(pg_anon_utils, "RUNS_BASE_DIR", runs_dir)
    files_before = sorted(tmp_path.iterdir())

    resp = await api_client.post(URL, json={"dict_contents": [dict_entry("editor.py", SENS_WITH_MASK)]})

    assert resp.status == 400
    payload = await resp.json()
    assert payload["error_code"] == ErrorCode.INVALID_DICT_FILE.value
    assert payload["details"] == expected
    assert [set(problem) for problem in payload["details"]] == [PROBLEM_KEYS]
    assert payload["details"][0]["file"] == "editor.py"
    assert payload["message"].startswith("Dictionaries have 1 error:\n")
    assert payload["message"].count("editor.py:{}:{} ".format(*SENS_WITH_MASK_PLACE)) == 1
    assert list(temp_dir.iterdir()) == []
    assert not runs_dir.exists()
    assert sorted(tmp_path.iterdir()) == files_before


@pytest.mark.parametrize(
    ("dict_contents", "error_code"),
    [
        pytest.param(
            [
                dict_entry("meta.py", META_WITH_FIELD_OBJECT),
                dict_entry("sens.py", input_dict_text("sens_dict.py")),
            ],
            ErrorCode.INVALID_META_DICT.value,
            id="meta_with_error_and_valid_sens",
        ),
        pytest.param(
            [dict_entry("sens.py", SENS_KEY_TWICE)],
            ErrorCode.INVALID_DICT_FILE.value,
            id="sens_with_key_twice",
        ),
    ],
)
async def test_dictionary_error_gives_code_of_its_kind(api_client, dict_contents, error_code):
    resp = await api_client.post(URL, json={"dict_contents": dict_contents})

    assert resp.status == 400
    payload = await resp.json()
    assert payload["error_code"] == error_code
    assert len(payload["details"]) == 1
    assert payload["details"][0]["file"] == dict_contents[0]["name"]


async def test_valid_meta_and_sens_dictionaries_give_ok(api_client):
    dict_contents = [
        dict_entry("meta.py", input_dict_text("meta_dict.py")),
        dict_entry("sens.py", input_dict_text("sens_dict.py")),
    ]

    resp = await api_client.post(URL, json={"dict_contents": dict_contents})

    assert resp.status == 200
    assert await resp.json() == {"status": "ok"}


async def test_request_without_dictionaries_returns_422(api_client):
    resp = await api_client.post(URL, json={"dict_contents": []})

    assert resp.status == 422


def test_openapi_gives_one_error_format_with_details_to_all_methods():
    schema = app.openapi()

    error_schemas = {
        method["responses"][status]["content"]["application/json"]["schema"]["$ref"].rsplit("/", 1)[1]
        for item in schema["paths"].values()
        for method in item.values()
        for status in ("400", "500")
        if status in method["responses"]
    }
    assert error_schemas == {"ErrorResponse"}
    details_items = schema["components"]["schemas"]["ErrorResponse"]["properties"]["details"]["items"]
    problem_schema = schema["components"]["schemas"][details_items["$ref"].rsplit("/", 1)[1]]
    assert set(problem_schema["properties"]) == PROBLEM_KEYS
