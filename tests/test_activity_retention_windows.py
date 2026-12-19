"""Retention must bound which activity windows are shown.

The privacy notice discloses a rolling activity history of up to roughly 90 days.
If a deployment keeps less than that, the longer windows must disappear rather
than report against pruned rows, and the shipped default must not exceed the
disclosed period.
"""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

from app.member_activity import MemberActivityManager

REPO_ROOT = Path(__file__).resolve().parents[1]

FULL_WINDOWS = [
    ("last_180_days", "Last 180 Days", timedelta(days=180)),
    ("last_90_days", "Last 90 Days", timedelta(days=90)),
    ("last_30_days", "Last 30 Days", timedelta(days=30)),
    ("last_7_days", "Last 7 Days", timedelta(days=7)),
    ("last_24_hours", "Last 24 Hours", timedelta(hours=24)),
]


class DummyLock:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def build_manager(*, retention_days: int) -> MemberActivityManager:
    return MemberActivityManager(
        get_db_connection=lambda: None,
        db_lock=DummyLock(),
        require_managed_guild_id=lambda guild_id, context="": int(guild_id or 1),
        is_managed_guild_id=lambda guild_id: True,
        normalize_activity_timestamp=lambda value=None: None,
        encrypt_member_activity_identity=lambda value: f"enc:{value}",
        decrypt_member_activity_identity=lambda value: value.removeprefix("enc:"),
        clip_text=lambda value, max_chars=120: str(value)[:max_chars],
        logger=SimpleNamespace(
            warning=lambda *a, **k: None,
            exception=lambda *a, **k: None,
            debug=lambda *a, **k: None,
        ),
        bot=None,
        enable_members_intent=False,
        member_activity_window_specs=FULL_WINDOWS,
        member_activity_web_top_limit=20,
        member_activity_recent_retention_days=retention_days,
    )


def test_windows_longer_than_retention_are_dropped():
    manager = build_manager(retention_days=90)
    keys = [key for key, _label, _duration in manager.member_activity_window_specs]

    assert "last_180_days" not in keys
    assert keys == ["last_90_days", "last_30_days", "last_7_days", "last_24_hours"]


def test_short_retention_keeps_only_supported_windows():
    manager = build_manager(retention_days=7)
    keys = [key for key, _label, _duration in manager.member_activity_window_specs]

    assert keys == ["last_7_days", "last_24_hours"]


def test_long_retention_keeps_every_window():
    manager = build_manager(retention_days=365)
    keys = [key for key, _label, _duration in manager.member_activity_window_specs]

    assert keys == [key for key, _label, _duration in FULL_WINDOWS]


def _shipped_default(pattern: str) -> int:
    source = (REPO_ROOT / "bot.py").read_text(encoding="utf-8")
    match = re.search(pattern, source, re.S)
    assert match, f"pattern not found: {pattern}"
    return int(match.group(1))


def test_shipped_retention_default_matches_the_disclosed_period():
    retention = _shipped_default(
        r'"MEMBER_ACTIVITY_RECENT_RETENTION_DAYS",\s*(\d+)'
    )
    log_retention = _shipped_default(r'"LOG_RETENTION_DAYS",\s*(\d+)')

    assert retention == 90
    assert log_retention == 30


def test_env_example_ships_no_working_credentials():
    text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    values = {}
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        values[key.strip()] = value.split("#")[0].strip()

    assert values.get("WEB_ADMIN_DEFAULT_PASSWORD", "") == ""
    assert values.get("WEB_ADMIN_SESSION_SECRET", "") == ""
    assert values.get("MEMBER_ACTIVITY_RECENT_RETENTION_DAYS", "") == "90"


def test_docker_compose_ships_no_default_credentials_or_stale_retention():
    text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "${WEB_ADMIN_DEFAULT_PASSWORD:-}" in text
    assert "${WEB_ADMIN_SESSION_SECRET:-}" in text
    assert "${LOG_RETENTION_DAYS:-30}" in text
    assert "Ab!12xy" not in text
