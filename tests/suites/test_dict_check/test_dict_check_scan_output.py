"""Dictionaries made by pg_anon itself, now and in version 1.12.0, against the dictionary check."""

from __future__ import annotations

import json
from pathlib import Path

from .helpers import assert_accepted

DEMO_DIR = Path(__file__).resolve().parents[3] / "demo"
# Sens dictionary saved from a scan of version 1.12.0 in the tests of the scan
SAVED_SCAN_1_12 = Path(__file__).resolve().parents[1] / "test_create_dict" / "input_dict" / "sens_partitions_1_12.json"

# Shape of the sens dictionary that a scan of version 1.12.0 wrote: only "dictionary", masks never given.
SCAN_1_12_SENS = {
    "dictionary": [
        {"schema": "public", "table": "users", "fields": {"email": 'md5("email")', "note": "'secret'"}},
        {"schema": "public", "table": "orders", "fields": {"card": 'md5("card")'}, "sql_condition": "id > 0"},
    ]
}
SCAN_1_12_NO_SENS = {"no_sens_dictionary": [{"schema": "public", "table": "users", "fields": ["id", "name"]}]}


def test_sens_and_no_sens_dictionaries_of_scan_1_12_are_accepted(run_check, write_dict):
    sens = write_dict("sens.json", json.dumps(SCAN_1_12_SENS, indent=4))
    no_sens = write_dict("no_sens.json", json.dumps(SCAN_1_12_NO_SENS, indent=4))

    assert_accepted(run_check(sens, no_sens))
    assert_accepted(run_check(str(SAVED_SCAN_1_12)))


def test_demo_dictionaries_are_accepted(run_check):
    paths = sorted(DEMO_DIR.glob("*.py"))

    # lower bound: the demo has one dictionary now; if the folder moves, the test fails
    assert len(paths) >= 1
    for path in paths:
        assert_accepted(run_check(str(path)))
