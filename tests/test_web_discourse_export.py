"""CSV export of the forum activity table."""

from __future__ import annotations

import csv
import io
from datetime import UTC, datetime

from app.web_discourse_export import (
    CSV_COLUMNS,
    build_discourse_activity_csv,
    build_discourse_activity_filename,
)

PAYLOAD = {
    "ok": True,
    "days": 90,
    "activity": [
        {"username": "AdamK", "posts": 64, "topics": 40, "handled": 31},
        {"username": "charles2", "posts": 12, "topics": 9, "handled": 0},
    ],
    "responses": [
        {"username": "AdamK", "handled": 31, "mean_seconds": 5400},
    ],
}


def _rows(data: bytes) -> list[list[str]]:
    return list(csv.reader(io.StringIO(data.decode("utf-8"))))


def test_header_matches_the_documented_columns():
    rows = _rows(build_discourse_activity_csv(PAYLOAD))
    assert rows[0] == list(CSV_COLUMNS)


def test_one_row_per_staff_member_in_payload_order():
    rows = _rows(build_discourse_activity_csv(PAYLOAD))
    assert len(rows) == 3
    assert rows[1] == ["1", "AdamK", "64", "40", "31", "5400"]
    # charles2 has no responses row, so the mean reply is 0 rather than blank.
    assert rows[2] == ["2", "charles2", "12", "9", "0", "0"]


def test_empty_payload_is_a_header_only_file():
    rows = _rows(build_discourse_activity_csv({"ok": True, "activity": []}))
    assert rows == [list(CSV_COLUMNS)]


def test_negative_and_missing_numbers_are_clamped():
    rows = _rows(
        build_discourse_activity_csv(
            {
                "activity": [{"username": "odd", "posts": -5, "topics": None, "handled": -1}],
                "responses": [{"username": "odd", "mean_seconds": -30}],
            }
        )
    )
    assert rows[1] == ["1", "odd", "0", "0", "0", "0"]


def test_missing_payload_does_not_raise():
    assert _rows(build_discourse_activity_csv(None)) == [list(CSV_COLUMNS)]


def test_username_is_csv_sanitised():
    """A name that looks like a formula must not become one in a spreadsheet."""
    rows = _rows(build_discourse_activity_csv({"activity": [{"username": "=cmd|' /C calc'!A0"}]}))
    assert rows[1][1] == "'=cmd|' /C calc'!A0"


def test_filename_carries_the_window_and_utc_timestamp():
    stamp = datetime(2026, 12, 11, 4, 30, 0, tzinfo=UTC)
    assert (
        build_discourse_activity_filename(90, now=stamp)
        == "discourse-activity-90d-20261211-043000.csv"
    )
    assert build_discourse_activity_filename(0, now=stamp).startswith("discourse-activity-1d-")
