from __future__ import annotations

import os
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from .conftest import input_dict_text
from .helpers import (
    build_dump_request,
    build_preview_tables_request,
    build_restore_request,
    build_scan_request,
    build_view_data_request,
    build_view_fields_request,
    dict_entry,
    SENS_WITH_MASK,
    SENS_WITH_MASK_PLACE,
    TEMP_PATH_MARKS,
    uuid_short,
)
from pg_anon.common.errors import ErrorCode
from pg_anon.rest_api.api import app


async def test_pganon_error_maps_to_400(api_client, api_source_db, db_params):
    body = build_view_fields_request(
        db_params=db_params,
        db_name=api_source_db,
        sens_dict="this is not valid python dict",
    )
    resp = await api_client.post("/api/stateless/view-fields", json=body)
    assert resp.status == 400
    payload = await resp.json()
    assert payload["error_code"]
    assert payload["message"]


async def test_pydantic_validation_returns_422(api_client):
    resp = await api_client.post("/api/stateless/view-fields", json={"foo": "bar"})
    assert resp.status == 422


def test_global_exception_handler_maps_to_500_with_internal_error_code():
    original_routes = list(app.router.routes)

    @app.get("/_test_only/raise_generic")
    async def _raise():
        raise RuntimeError("test_error")

    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            resp = client.get("/_test_only/raise_generic")
            assert resp.status_code == 500
            body = resp.json()
            assert body["error_code"] == ErrorCode.INTERNAL_ERROR.value
            assert "test_error" in body["message"]
            assert body["details"] == []
    finally:
        # `app` is shared across the whole suite: probe routes left behind would
        # leak into the OpenAPI schema that test_packaging asserts on.
        app.router.routes = original_routes
        app.openapi_schema = None


NAME = "editor.py"

RAW_SQL_DICT = repr(
    {
        "dictionary": [
            {
                "schema": "billing",
                "table": "customer",
                "raw_sql": "SELECT id, 'N' || id AS name FROM billing.customer",
            }
        ]
    }
)
RAW_SQL_ERROR = re.compile(
    rf"ERROR {re.escape(NAME)}:\d+:\d+ dictionary\[0\]\.raw_sql: "
    r'"raw_sql" is no longer supported: use "fields" and "sql_condition" instead\.'
)
KEY_TYPO_DICT = "{'dictionary': [{'schema': 'hr', 'table': 'employee', 'feilds': {}}]}"
KEY_TYPO_PLACE = f"ERROR {NAME}:1:{KEY_TYPO_DICT.index(chr(39) + 'feilds' + chr(39)) + 1} "


def build_direct_request(endpoint: str, db_params, db_name: str, sens_dict: str) -> dict:
    """Build the body of a view-fields, view-data or preview request with the dictionary named NAME."""
    if endpoint == "view-fields":
        body = build_view_fields_request(db_params=db_params, db_name=db_name, sens_dict=sens_dict)
    elif endpoint == "view-data":
        body = build_view_data_request(
            db_params=db_params, db_name=db_name, sens_dict=sens_dict, schema_name="billing", table_name="customer"
        )
    else:
        body = build_preview_tables_request(db_params=db_params, db_name=db_name, sens_dict=sens_dict)
    body["sens_dict_contents"] = [dict_entry(NAME, sens_dict)]
    return body


@pytest.mark.parametrize(
    ("endpoint", "sens_dict", "message_pattern", "path", "error"),
    [
        pytest.param(
            "preview/hr",
            SENS_WITH_MASK,
            re.escape(f"{NAME}:{SENS_WITH_MASK_PLACE[0]}:{SENS_WITH_MASK_PLACE[1]} dictionary[1].table_mask: "),
            ["dictionary", 1, "table_mask"],
            'Masks are not allowed in "dictionary": use "schema" and "table".',
            id="preview-mask",
        ),
        pytest.param(
            "view-fields",
            SENS_WITH_MASK,
            re.escape(f"{NAME}:{SENS_WITH_MASK_PLACE[0]}:{SENS_WITH_MASK_PLACE[1]} dictionary[1].table_mask: "),
            ["dictionary", 1, "table_mask"],
            'Masks are not allowed in "dictionary": use "schema" and "table".',
            id="view-fields-mask",
        ),
        pytest.param(
            "view-data",
            SENS_WITH_MASK,
            re.escape(f"{NAME}:{SENS_WITH_MASK_PLACE[0]}:{SENS_WITH_MASK_PLACE[1]} dictionary[1].table_mask: "),
            ["dictionary", 1, "table_mask"],
            'Masks are not allowed in "dictionary": use "schema" and "table".',
            id="view-data-mask",
        ),
        pytest.param(
            "view-fields",
            RAW_SQL_DICT,
            RAW_SQL_ERROR.pattern,
            ["dictionary", 0, "raw_sql"],
            '"raw_sql" is no longer supported: use "fields" and "sql_condition" instead.',
            id="view-fields-raw-sql",
        ),
    ],
)
async def test_sens_dict_with_removed_form_is_rejected_with_name_from_request(
    api_client, api_source_db, db_params, endpoint, sens_dict, message_pattern, path, error
):
    body = build_direct_request(endpoint, db_params, api_source_db, sens_dict)

    resp = await api_client.post(f"/api/stateless/{endpoint}", json=body)

    assert resp.status == 400
    payload = await resp.json()
    assert payload["error_code"] == ErrorCode.INVALID_DICT_FILE.value
    assert re.search(message_pattern, payload["message"]), payload["message"]
    problems = [(problem["file"], problem["path"], problem["error"]) for problem in payload["details"]]
    assert (NAME, path, error) in problems
    for mark in TEMP_PATH_MARKS:
        assert mark not in payload["message"]


@pytest.mark.parametrize("endpoint", ["scan", "dump"])
async def test_sens_dict_with_wrong_form_is_reported_in_webhook_and_operation_log(
    api_client, api_source_db, db_params, webhook_recorder, dump_storage_base_dir, endpoint
):
    output_path = f"/typo_{uuid_short()}"
    body = build_background_request(endpoint, db_params, api_source_db, webhook_recorder, KEY_TYPO_DICT, output_path)

    resp = await api_client.post(f"/api/stateless/{endpoint}", json=body)
    assert resp.status == 201
    terminal = await webhook_recorder.wait_for_terminal(max_wait=180)

    assert terminal["status"] == "error", terminal
    assert terminal["error_code"] == ErrorCode.INVALID_DICT_FILE.value
    assert KEY_TYPO_PLACE in terminal["error"]
    for mark in TEMP_PATH_MARKS:
        assert mark not in terminal["error"]
    if endpoint == "scan":
        assert not terminal.get("sens_dict_content")
        assert not terminal.get("no_sens_dict_content")
    else:
        assert not (dump_storage_base_dir / output_path.lstrip("/")).exists()
    [problem] = terminal["error_details"]
    assert (problem["file"], problem["path"], problem["line"]) == (NAME, ["dictionary", 0, "feilds"], 1)
    assert f"{problem['file']}:{problem['line']}:{problem['column']} " in KEY_TYPO_PLACE

    operation_id = terminal["internal_operation_id"]
    logs = list(Path(os.environ["PG_ANON_HOME"]).glob(f"pg_anon_runs/**/{operation_id}/logs/logs.log"))
    assert len(logs) == 1, logs
    log_text = logs[0].read_text()
    log_line = rf"^\d{{4}}-\d\d-\d\d \d\d:\d\d:\d\d,\d+ - +[A-Z]+ - \[id={operation_id}\] - "
    assert all(re.match(log_line, line) for line in log_text.splitlines()), log_text
    error_line = log_line.replace("[A-Z]+", "ERROR")
    assert re.search(error_line + rf"{endpoint.upper()} failed: Dictionaries have 1 error$", log_text, re.MULTILINE)
    assert re.search(error_line + re.escape(KEY_TYPO_PLACE.removeprefix("ERROR ")), log_text, re.MULTILINE)
    assert "Traceback" not in log_text


TABLES_TYPO_DICT = "{'tables': [{'schema': 'hr', 'tabel': 'employee'}]}"


@pytest.mark.parametrize("endpoint", ["dump", "restore"])
async def test_wrong_tables_dict_is_reported_in_webhook(
    api_client, api_source_db, api_target_db, db_params, webhook_recorder, endpoint
):
    if endpoint == "dump":
        body = build_dump_request(
            db_params=db_params,
            db_name=api_source_db,
            sens_dict="{'dictionary': []}",
            output_path=f"/tables_typo_{uuid_short()}",
            webhook_url=webhook_recorder.url,
        )
    else:
        body = build_restore_request(
            db_params=db_params,
            db_name=api_target_db,
            input_path=f"/tables_typo_{uuid_short()}",
            webhook_url=webhook_recorder.url,
        )
    body["partial_tables_dict_contents"] = [dict_entry(NAME, TABLES_TYPO_DICT)]

    resp = await api_client.post(f"/api/stateless/{endpoint}", json=body)
    assert resp.status == 201
    terminal = await webhook_recorder.wait_for_terminal(max_wait=180)

    assert terminal["status"] == "error", terminal
    assert terminal["error_code"] == ErrorCode.INVALID_DICT_FILE.value
    [problem] = terminal["error_details"]
    assert (problem["file"], problem["path"]) == (NAME, ["tables", 0, "tabel"])
    assert f"ERROR {NAME}:1:" in terminal["error"]


def build_background_request(endpoint: str, db_params, db_name: str, webhook_recorder, sens_dict, output_path) -> dict:
    """Build the body of a scan or dump request with the sensitive dictionary named NAME."""
    if endpoint == "scan":
        body = build_scan_request(
            db_params=db_params,
            db_name=db_name,
            meta_dict=input_dict_text("meta_dict.py"),
            webhook_url=webhook_recorder.url,
            need_no_sens_dict=True,
        )
    else:
        body = build_dump_request(
            db_params=db_params,
            db_name=db_name,
            sens_dict=sens_dict,
            output_path=output_path,
            webhook_url=webhook_recorder.url,
        )
    body["sens_dict_contents"] = [dict_entry(NAME, sens_dict)]
    return body
