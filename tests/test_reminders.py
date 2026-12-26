import sqlite3
from datetime import UTC, datetime, timedelta

import pytest

from app import command_permissions
from app.db_schema import initialize_database
from app.reminders import (
    cancel_reminder,
    create_reminder,
    deactivate_reminder,
    due_reminders,
    format_utc,
    list_reminders,
    mark_reminder_delivered,
    next_repeat_due,
    parse_reminder_when,
)


def make_conn():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    initialize_database(conn, 0)
    return conn


def test_parse_relative_and_absolute_reminder_times():
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)

    assert parse_reminder_when("10m", now=now) == now + timedelta(minutes=10)
    assert parse_reminder_when("in 2 hours", now=now) == now + timedelta(hours=2)
    assert parse_reminder_when("1d", now=now) == now + timedelta(days=1)
    assert parse_reminder_when("1w", now=now) == now + timedelta(weeks=1)
    assert parse_reminder_when("2026-12-31 18:00", now=now) == datetime(
        2026, 12, 31, 18, 0, tzinfo=UTC
    )
    assert parse_reminder_when("2026-12-31T18:00:00Z", now=now) == datetime(
        2026, 12, 31, 18, 0, tzinfo=UTC
    )


@pytest.mark.parametrize(
    "value",
    ["", "soon", "0m", "2026-12-25 11:59", "400d", "999999999999999999999999999999999999999999s"],
)
def test_parse_reminder_when_rejects_bad_or_past_values(value):
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    with pytest.raises(ValueError):
        parse_reminder_when(value, now=now)


def test_reminder_store_create_list_due_and_cancel():
    conn = make_conn()
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    due = now + timedelta(minutes=5)

    reminder_id = create_reminder(
        conn,
        guild_id=123,
        channel_id=456,
        user_id=789,
        message="Check backups",
        due_at=format_utc(due),
        repeat="once",
        created_at=format_utc(now),
    )
    assert reminder_id > 0
    assert len(list_reminders(conn, 123, 789)) == 1
    assert list_reminders(conn, 123, 790) == []
    assert due_reminders(conn, now=now) == []
    due_rows = due_reminders(conn, now=due + timedelta(seconds=1))
    assert [row["id"] for row in due_rows] == [reminder_id]

    assert cancel_reminder(conn, reminder_id, 123, 789) is True
    assert cancel_reminder(conn, reminder_id, 123, 789) is False
    assert list_reminders(conn, 123, 789) == []
    assert due_reminders(conn, now=due + timedelta(seconds=1)) == []


def test_reminder_once_delivery_deactivates_and_repeat_advances():
    conn = make_conn()
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    due = now + timedelta(minutes=5)

    once_id = create_reminder(
        conn,
        guild_id=123,
        channel_id=456,
        user_id=789,
        message="One-off",
        due_at=format_utc(due),
    )
    repeating_id = create_reminder(
        conn,
        guild_id=123,
        channel_id=456,
        user_id=789,
        message="Daily",
        due_at=format_utc(due),
        repeat="daily",
    )

    mark_reminder_delivered(conn, once_id, sent_at=due + timedelta(seconds=1))
    assert [row["id"] for row in list_reminders(conn, 123, 789)] == [repeating_id]
    assert due_reminders(conn, now=due + timedelta(seconds=1))[0]["id"] == repeating_id

    next_due = next_repeat_due(format_utc(due), "daily", now=due + timedelta(seconds=1))
    assert next_due == format_utc(due + timedelta(days=1))
    mark_reminder_delivered(conn, repeating_id, sent_at=due + timedelta(seconds=1), next_due_at=next_due)
    rows = list_reminders(conn, 123, 789)
    assert len(rows) == 1
    assert rows[0]["due_at"] == next_due
    assert rows[0]["active"] == 1


def test_mark_delivery_does_not_reactivate_a_cancelled_reminder():
    conn = make_conn()
    due = datetime(2026, 12, 25, 12, 5, tzinfo=UTC)
    reminder_id = create_reminder(
        conn,
        guild_id=123,
        channel_id=456,
        user_id=789,
        message="Cancelled before send update",
        due_at=format_utc(due),
        repeat="daily",
    )
    assert cancel_reminder(conn, reminder_id, 123, 789) is True
    assert mark_reminder_delivered(
        conn,
        reminder_id,
        sent_at=due,
        next_due_at=format_utc(due + timedelta(days=1)),
    ) is False
    assert list_reminders(conn, 123, 789) == []


def test_repeat_schedule_skips_missed_intervals():
    due = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    assert next_repeat_due(format_utc(due), "daily", now=now) == format_utc(
        datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    )
    assert next_repeat_due(format_utc(due), "weekly", now=now) == format_utc(
        datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    )
    assert next_repeat_due(format_utc(due), "once", now=now) is None


def test_reminder_deactivate_helper():
    conn = make_conn()
    due = datetime(2026, 12, 25, 12, 5, tzinfo=UTC)
    reminder_id = create_reminder(
        conn,
        guild_id=123,
        channel_id=0,
        user_id=789,
        message="DM",
        due_at=format_utc(due),
        deliver_dm=True,
    )
    deactivate_reminder(conn, reminder_id)
    assert list_reminders(conn, 123, 789) == []


def test_reminder_command_permission_metadata():
    assert command_permissions.COMMAND_PERMISSION_DEFAULTS["reminder"] == (
        command_permissions.COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC
    )
    assert command_permissions.COMMAND_PERMISSION_METADATA["reminder"]["label"] == "/reminder"
