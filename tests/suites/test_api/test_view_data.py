from __future__ import annotations

from .conftest import input_dict_text
from .helpers import build_view_data_request


async def test_view_data_offset_past_end_is_empty(api_client, api_source_db, db_params):
    body = build_view_data_request(
        db_params=db_params,
        db_name=api_source_db,
        sens_dict=input_dict_text("sens_dict.py"),
        schema_name="hr",
        table_name="employee",
        limit=5,
        offset=10**6,
    )
    resp = await api_client.post("/api/stateless/view-data", json=body)
    assert resp.status == 200
    content = (await resp.json())["content"]
    assert content["rows_before"] == []
    assert content["rows_after"] == []


async def test_view_data_rows_same_width(api_client, api_source_db, db_params):
    body = build_view_data_request(
        db_params=db_params,
        db_name=api_source_db,
        sens_dict=input_dict_text("sens_dict.py"),
        schema_name="billing",
        table_name="payment_card",
        limit=3,
    )
    resp = await api_client.post("/api/stateless/view-data", json=body)
    content = (await resp.json())["content"]
    widths = {len(row) for row in content["rows_before"] + content["rows_after"]}
    assert widths == {len(content["field_names"])}


EMPLOYEE_ROWS = 30
EVERY_THIRD = {
    "dictionary": [
        {
            "schema": "hr",
            "table": "employee",
            "fields": {"email": "'masked@example.com'"},
            "sql_condition": "id % 3 = 0",
        }
    ]
}
ALL_ROWS = {"dictionary": [{"schema": "hr", "table": "employee", "fields": {"email": "'masked@example.com'"}}]}


async def _view_employee(api_client, db_params, db_name: str, sens_dict: dict, *, limit: int, offset: int = 0) -> dict:
    body = build_view_data_request(
        db_params=db_params,
        db_name=db_name,
        sens_dict=repr(sens_dict),
        schema_name="hr",
        table_name="employee",
        limit=limit,
        offset=offset,
    )
    resp = await api_client.post("/api/stateless/view-data", json=body)
    assert resp.status == 200, await resp.text()
    return (await resp.json())["content"]


async def test_view_data_shows_the_rows_of_the_dump_before_and_after_masking(api_client, api_source_db, db_params):
    content = await _view_employee(api_client, db_params, api_source_db, EVERY_THIRD, limit=50)

    names = content["field_names"]
    assert "full_name" not in names
    assert {len(row) for row in content["rows_before"] + content["rows_after"]} == {len(names)}
    before = [dict(zip(names, row, strict=True)) for row in content["rows_before"]]
    after = [dict(zip(names, row, strict=True)) for row in content["rows_after"]]
    assert [row["id"] for row in before] == [row["id"] for row in after]
    assert sorted(int(row["id"]) for row in before) == list(range(3, EMPLOYEE_ROWS + 1, 3))
    for source, masked in zip(before, after, strict=True):
        assert masked["email"] == "masked@example.com"
        assert source["email"] != masked["email"]
        assert source["first_name"] == masked["first_name"]
    assert content["total_rows_count"] == EMPLOYEE_ROWS // 3
    assert content["table_rows_count"] == EMPLOYEE_ROWS

    past_the_rows = await _view_employee(
        api_client, db_params, api_source_db, EVERY_THIRD, limit=5, offset=EMPLOYEE_ROWS // 3
    )
    assert past_the_rows["rows_before"] == []
    assert past_the_rows["rows_after"] == []

    without_condition = await _view_employee(api_client, db_params, api_source_db, ALL_ROWS, limit=5)
    assert len(without_condition["rows_before"]) == len(without_condition["rows_after"]) == 5
    assert without_condition["total_rows_count"] == without_condition["table_rows_count"] == EMPLOYEE_ROWS


async def test_view_data_condition_without_rows_gives_empty_lists(api_client, api_source_db, db_params):
    no_rows = {"dictionary": [{"schema": "hr", "table": "employee", "fields": {}, "sql_condition": "id < 0"}]}

    content = await _view_employee(api_client, db_params, api_source_db, no_rows, limit=5)

    assert content["rows_before"] == []
    assert content["rows_after"] == []
    assert content["total_rows_count"] == 0
    assert content["table_rows_count"] == EMPLOYEE_ROWS
