"""Personal reminders: time parsing, storage helpers, and repeat scheduling."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta

REMINDER_REPEATS = ("once", "daily", "weekly")
MAX_REMINDER_AHEAD = timedelta(days=365)
MIN_REMINDER_AHEAD = timedelta(seconds=1)

_UNIT_SECONDS = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
    "w": 604800,
}

_DURATION_RE = re.compile(
    r"^\s*(?:in\s+)?(\d+)\s*"
    r"(s|sec|secs|second|seconds|m|min|mins|minute|minutes|"
    r"h|hr|hrs|hour|hours|d|day|days|w|wk|wks|week|weeks)\s*$",
    re.IGNORECASE,
)
_UNIT_ALIASES = {
    "s": "s",
    "sec": "s",
    "secs": "s",
    "second": "s",
    "seconds": "s",
    "m": "m",
    "min": "m",
    "mins": "m",
    "minute": "m",
    "minutes": "m",
    "h": "h",
    "hr": "h",
    "hrs": "h",
    "hour": "h",
    "hours": "h",
    "d": "d",
    "day": "d",
    "days": "d",
    "w": "w",
    "wk": "w",
    "wks": "w",
    "week": "w",
    "weeks": "w",
}
_REPEAT_STEP = {
    "daily": timedelta(days=1),
    "weekly": timedelta(days=7),
}


def utc_now() -> datetime:
    return datetime.now(UTC)


def format_utc(value: datetime) -> str:
    """Return the canonical UTC storage format used by reminder queries."""
    moment = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return moment.astimezone(UTC).isoformat(timespec="seconds")


def parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(str(value).strip().replace("Z", "+00:00")).astimezone(UTC)


def parse_reminder_when(raw_value: str, *, now: datetime | None = None) -> datetime:
    """Parse a relative duration or an absolute UTC date/time.

    Supported examples: ``10m``, ``in 2 hours``, ``1d``, ``1w``,
    ``2026-12-31 18:00`` and ``2026-12-31T18:00:00Z``.
    """
    text = str(raw_value or "").strip()
    if not text:
        raise ValueError("Tell me when, for example `10m`, `2h`, `1d`, or a UTC date/time.")
    current = now or utc_now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    current = current.astimezone(UTC)

    match = _DURATION_RE.match(text)
    if match:
        amount = int(match.group(1))
        unit = _UNIT_ALIASES[match.group(2).lower()]
        try:
            delta = timedelta(seconds=amount * _UNIT_SECONDS[unit])
        except OverflowError as exc:
            raise ValueError("Reminders can be at most 1 year ahead.") from exc
        if delta < MIN_REMINDER_AHEAD:
            raise ValueError("The reminder time must be in the future.")
        if delta > MAX_REMINDER_AHEAD:
            raise ValueError("Reminders can be at most 1 year ahead.")
        return current + delta

    cleaned = text.replace("Z", "+00:00")
    parsed = None
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        parsed = None
    if parsed is None:
        for pattern in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
            try:
                parsed = datetime.strptime(text, pattern)
                break
            except ValueError:
                continue
    if parsed is None:
        raise ValueError(
            "I could not read that time. Use `10m`, `2h`, `1d`, `1w`, or a UTC date/time like `2026-12-31 18:00`."
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    parsed = parsed.astimezone(UTC)
    if parsed <= current:
        raise ValueError("The reminder time must be in the future.")
    if parsed - current > MAX_REMINDER_AHEAD:
        raise ValueError("Reminders can be at most 1 year ahead.")
    return parsed


def next_repeat_due(due_at: str, repeat: str, *, now: datetime | None = None) -> str | None:
    """Return the next UTC timestamp for a repeating reminder, or None."""
    normalized = str(repeat or "once").strip().lower()
    step = _REPEAT_STEP.get(normalized)
    if step is None:
        return None
    moment = parse_utc(due_at)
    current = now or utc_now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    current = current.astimezone(UTC)
    next_due = moment + step
    while next_due <= current:
        next_due += step
    return format_utc(next_due)


def create_reminder(
    conn,
    *,
    guild_id: int,
    channel_id: int,
    user_id: int,
    message: str,
    due_at: str,
    repeat: str = "once",
    deliver_dm: bool = False,
    created_at: str | None = None,
) -> int:
    normalized_repeat = str(repeat or "once").strip().lower()
    if normalized_repeat not in REMINDER_REPEATS:
        raise ValueError(f"Unsupported repeat interval: {repeat}")
    text = str(message or "").strip()
    if not text:
        raise ValueError("A reminder message cannot be empty.")
    due_iso = format_utc(parse_utc(due_at))
    created_iso = format_utc(parse_utc(created_at)) if created_at else format_utc(utc_now())
    cursor = conn.execute(
        """
        INSERT INTO reminders (
            guild_id, channel_id, user_id, message, due_at, repeat_interval,
            deliver_dm, created_at, active
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
        """,
        (
            int(guild_id or 0),
            int(channel_id or 0),
            int(user_id),
            text,
            due_iso,
            normalized_repeat,
            1 if deliver_dm else 0,
            created_iso,
        ),
    )
    return int(cursor.lastrowid)


def get_reminder(conn, reminder_id: int):
    row = conn.execute("SELECT * FROM reminders WHERE id = ?", (int(reminder_id),)).fetchone()
    return dict(row) if row is not None else None


def list_reminders(conn, guild_id: int, user_id: int, *, active_only: bool = True):
    query = "SELECT * FROM reminders WHERE guild_id = ? AND user_id = ?"
    params: list[object] = [int(guild_id or 0), int(user_id)]
    if active_only:
        query += " AND active = 1"
    query += " ORDER BY due_at ASC, id ASC"
    return [dict(row) for row in conn.execute(query, params).fetchall()]


def cancel_reminder(conn, reminder_id: int, guild_id: int, user_id: int) -> bool:
    cursor = conn.execute(
        """
        UPDATE reminders SET active = 0
        WHERE id = ? AND guild_id = ? AND user_id = ? AND active = 1
        """,
        (int(reminder_id), int(guild_id or 0), int(user_id)),
    )
    return cursor.rowcount > 0


def due_reminders(conn, *, now: datetime | None = None, limit: int = 50):
    current = now or utc_now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    now_iso = format_utc(current)
    return [
        dict(row)
        for row in conn.execute(
            """
            SELECT * FROM reminders
            WHERE active = 1 AND due_at <= ?
            ORDER BY due_at ASC, id ASC
            LIMIT ?
            """,
            (now_iso, int(limit)),
        ).fetchall()
    ]


def mark_reminder_delivered(
    conn,
    reminder_id: int,
    *,
    sent_at: datetime | None = None,
    next_due_at: str | None = None,
) -> bool:
    current = sent_at or utc_now()
    sent_iso = format_utc(current)
    if next_due_at:
        cursor = conn.execute(
            """
            UPDATE reminders
            SET due_at = ?, sent_at = ?, active = 1
            WHERE id = ? AND active = 1
            """,
            (format_utc(parse_utc(next_due_at)), sent_iso, int(reminder_id)),
        )
    else:
        cursor = conn.execute(
            "UPDATE reminders SET sent_at = ?, active = 0 WHERE id = ? AND active = 1",
            (sent_iso, int(reminder_id)),
        )
    return cursor.rowcount > 0


def deactivate_reminder(conn, reminder_id: int) -> None:
    conn.execute("UPDATE reminders SET active = 0 WHERE id = ?", (int(reminder_id),))
