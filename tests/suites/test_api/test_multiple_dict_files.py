"""The same rule is chosen from several sensitive dictionaries in the REST methods that show rules."""

from __future__ import annotations

from .helpers import build_preview_tables_request, build_view_fields_request, dict_entry

FIRST_FILE = repr({"dictionary": [{"schema": "hr", "table": "employee", "fields": {"email": "'A'", "phone": "'P'"}}]})
SECOND_FILE = repr({"dictionary": [{"schema": "hr", "table": "employee", "fields": {"email": "'B'", "ssn": "'S'"}}]})
EXPECTED_RULES = {"email": "'B'", "phone": "'P'", "ssn": "'S'"}


def two_files(first: str, second: str) -> list[dict]:
    return [dict_entry("a.py", first), dict_entry("b.py", second)]


async def test_preview_takes_rule_of_later_file_and_fields_of_both_files(api_client, api_source_db, db_params):
    body = build_preview_tables_request(db_params=db_params, db_name=api_source_db, sens_dict="{}")
    body["sens_dict_contents"] = two_files(FIRST_FILE, SECOND_FILE)

    resp = await api_client.post("/api/stateless/preview/hr", json=body)

    assert resp.status == 200
    tables = {table["table_name"]: table for table in (await resp.json())["content"]}
    rules = {field["field_name"]: field["rule"] for field in tables["employee"]["fields"] if field["rule"]}
    assert rules == EXPECTED_RULES


async def test_view_fields_uses_all_dictionaries_with_one_file_name(api_client, api_source_db, db_params):
    # both names give the same file name when the dictionaries are written to files
    body = build_view_fields_request(
        db_params=db_params, db_name=api_source_db, sens_dict="{}", schema_name="hr", table_name="employee"
    )
    body["sens_dict_contents"] = [dict_entry("Sens A", FIRST_FILE), dict_entry("sens.a", SECOND_FILE)]

    resp = await api_client.post("/api/stateless/view-fields", json=body)

    assert resp.status == 200
    fields = (await resp.json())["content"]
    rules = {field["field_name"]: field["rule"] for field in fields if field["rule"]}
    assert rules == EXPECTED_RULES
