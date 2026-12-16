from __future__ import annotations

import json
import logging

import pytest

from .conftest import input_dict_text
from .helpers import build_preview_tables_request, build_view_fields_request

MASK = "'masked'"
NO_TABLE = {"dictionary": [{"schema": "hr", "table": "employeez", "fields": {"email": MASK}}]}
NO_FIELD = {"dictionary": [{"schema": "hr", "table": "employee", "fields": {"emial": MASK}}]}
BAD_EXCLUDE_MASK = {
    "dictionary": [{"schema": "hr", "table": "employee", "fields": {"email": MASK}}],
    "dictionary_exclude": [{"schema": "audit", "table_mask": "log_["}],
}


def request_for(kind: str, db_params, db_name: str, sens: dict) -> tuple[str, dict]:
    """Return the URL and the body of a view-fields or preview request that uses the dictionary."""
    text = repr(sens)
    if kind == "view-fields":
        return "/api/stateless/view-fields", build_view_fields_request(
            db_params=db_params, db_name=db_name, sens_dict=text, schema_name="hr"
        )
    body = build_preview_tables_request(db_params=db_params, db_name=db_name, sens_dict=text)
    return "/api/stateless/preview/hr", body


async def test_view_fields_rejects_a_broken_regular_expression_in_a_filter(api_client, api_source_db, db_params):
    field = "schema_mask"
    body = build_view_fields_request(
        db_params=db_params, db_name=api_source_db, sens_dict=input_dict_text("sens_dict.py"), **{field: "dwh_["}
    )

    resp = await api_client.post("/api/stateless/view-fields", json=body)

    assert resp.status == 422
    assert field in json.dumps(await resp.json())


async def test_view_fields_accepts_a_star_in_a_filter(api_client, api_source_db, db_params):
    field = "schema_mask"
    body = build_view_fields_request(
        db_params=db_params, db_name=api_source_db, sens_dict=input_dict_text("sens_dict.py"), **{field: "*"}
    )

    resp = await api_client.post("/api/stateless/view-fields", json=body)

    assert resp.status == 200
    assert (await resp.json())["content"]


@pytest.mark.parametrize(
    ("kind", "sens"),
    [
        pytest.param("view-fields", NO_TABLE, id="view-fields-no-table"),
        pytest.param("preview", NO_FIELD, id="preview-no-field"),
    ],
)
async def test_view_requests_do_not_log_warnings_about_rules_that_fit_nothing(
    kind, sens, api_client, api_source_db, db_params, caplog
):
    url, body = request_for(kind, db_params, api_source_db, sens)

    with caplog.at_level(logging.WARNING):
        resp = await api_client.post(url, json=body)

    assert resp.status == 200, await resp.text()
    assert not [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]


@pytest.mark.parametrize("kind", ["view-fields", "preview"])
async def test_view_requests_fail_on_a_broken_regular_expression_in_the_exclude_list(
    kind, api_client, api_source_db, db_params
):
    url, body = request_for(kind, db_params, api_source_db, BAD_EXCLUDE_MASK)

    resp = await api_client.post(url, json=body)

    assert resp.status == 400
    data = await resp.json()
    assert data["error_code"] == "INVALID_DICT_FILE"
    assert "dictionary_exclude[0].table_mask" in data["message"]
