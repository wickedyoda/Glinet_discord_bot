"""CSV export for the forum activity table.

The Discord activity export is a ZIP of one CSV per window; the forum page shows one
window at a time, so its export is one CSV with the same conventions: `rank` first,
plain integers, and seconds rather than a formatted duration so a spreadsheet can
average them. The page's own table is prettier; this is the machine-readable copy.

Pure functions: the payload comes from `build_discourse_activity_payload`, so this
module can be tested without a database or a request.
"""

from __future__ import annotations

from datetime import UTC, datetime

from app.csv_utils import build_csv_bytes

CSV_COLUMNS = ("rank", "username", "posts", "topics", "handled", "mean_reply_seconds")


def build_discourse_activity_csv(payload: dict) -> bytes:
    """One row per staff member, ordered as the page orders them.

    `mean_reply_seconds` comes from the responses rows keyed by username; a member
    with no answered thread gets 0, which is what the page renders as `0m`. Handled
    and posts are never negative even if a caller hands over junk.
    """
    payload = payload or {}
    responses = {
        str(row.get("username") or ""): row for row in payload.get("responses") or []
    }
    rows = []
    for index, row in enumerate(payload.get("activity") or [], start=1):
        username = str(row.get("username") or "")
        seconds = responses.get(username, {}).get("mean_seconds")
        # Numbers are rendered as text before they reach build_csv_bytes: its
        # sanitizer maps a falsy value to an empty cell, so a genuine 0 would arrive
        # in the spreadsheet as a blank and stop summing or averaging.
        rows.append(
            [
                str(index),
                username,
                str(max(0, int(row.get("posts") or 0))),
                str(max(0, int(row.get("topics") or 0))),
                str(max(0, int(row.get("handled") or 0))),
                str(max(0, int(seconds or 0))),
            ]
        )
    return build_csv_bytes(list(CSV_COLUMNS), rows)


def build_discourse_activity_filename(days: int, *, now: datetime | None = None) -> str:
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%d-%H%M%S")
    return f"discourse-activity-{max(1, int(days))}d-{stamp}.csv"


__all__ = ["CSV_COLUMNS", "build_discourse_activity_csv", "build_discourse_activity_filename"]
