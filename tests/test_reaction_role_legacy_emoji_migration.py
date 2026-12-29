"""Legacy reaction-role emoji keys and deleted-message cleanup.

Mappings saved before shortcode resolution stored the typed shortcode as the key
(``unicode::thumbsup:``). A real 👍 reaction arrives as ``unicode:👍``, so those
rows never matched and the role was never granted. Schema init must resolve them
in place, and a deleted message must take its mappings with it.
"""

from __future__ import annotations

import asyncio
import sqlite3
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import bot as bot_module
from app.reaction_roles import (
    delete_reaction_role_mappings_for_messages,
    load_reaction_roles,
    migrate_legacy_reaction_role_emoji_keys,
    reaction_role_emoji_key_from_payload,
)
from app.reaction_roles_schema import ensure_reaction_roles_schema_locked

GUILD_ID = 1136164306522751017
MESSAGE_ID = 1569096289705009193
ROLE_ID = 1569058864995893512


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    ensure_reaction_roles_schema_locked(conn)
    return conn


def _insert(conn, *, emoji_key: str, emoji_text: str, role_id: int = ROLE_ID, message_id: int = MESSAGE_ID):
    conn.execute(
        """
        INSERT INTO reaction_roles (
            guild_id, channel_id, message_id, emoji_key, emoji_text, role_id, status, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, 'active', '2026-11-08T21:08:27+00:00', '2026-11-08T21:08:27+00:00')
        """,
        (GUILD_ID, 1569068538780586196, message_id, emoji_key, emoji_text, role_id),
    )
    conn.commit()


def _keys(conn) -> list[str]:
    return [str(row["emoji_key"]) for row in conn.execute("SELECT emoji_key FROM reaction_roles ORDER BY emoji_key")]


def test_schema_init_migrates_legacy_shortcode_keys():
    conn = _conn()
    _insert(conn, emoji_key="unicode::thumbsup:", emoji_text=":thumbsup:")

    ensure_reaction_roles_schema_locked(conn)

    row = conn.execute("SELECT emoji_key, emoji_text FROM reaction_roles").fetchone()
    assert row["emoji_key"] == "unicode:\U0001f44d"
    assert row["emoji_text"] == "\U0001f44d"


def test_migrated_mapping_matches_a_real_reaction_payload():
    conn = _conn()
    _insert(conn, emoji_key="unicode::thumbsup:", emoji_text=":thumbsup:")

    ensure_reaction_roles_schema_locked(conn)
    cache = load_reaction_roles(lambda: conn, threading.Lock())

    payload_key = reaction_role_emoji_key_from_payload(SimpleNamespace(id=None, name="\U0001f44d"))
    assert payload_key == "unicode:\U0001f44d"
    assert cache[GUILD_ID][MESSAGE_ID][payload_key] == ROLE_ID


def test_migration_drops_the_legacy_row_when_the_resolved_row_exists():
    conn = _conn()
    _insert(conn, emoji_key="unicode::thumbsup:", emoji_text=":thumbsup:")
    _insert(conn, emoji_key="unicode:\U0001f44d", emoji_text="\U0001f44d")

    migrated = migrate_legacy_reaction_role_emoji_keys(conn)

    assert migrated == 1
    assert _keys(conn) == ["unicode:\U0001f44d"]


def test_migration_leaves_an_unresolvable_shortcode_alone():
    conn = _conn()
    _insert(conn, emoji_key="unicode::not_a_real_emoji:", emoji_text=":not_a_real_emoji:")

    migrated = migrate_legacy_reaction_role_emoji_keys(conn)

    assert migrated == 0
    assert _keys(conn) == ["unicode::not_a_real_emoji:"]


def test_delete_mappings_for_messages_only_touches_the_given_messages():
    conn = _conn()
    _insert(conn, emoji_key="unicode:\U0001f44d", emoji_text="\U0001f44d", message_id=MESSAGE_ID)
    _insert(conn, emoji_key="unicode:\U0001f44d", emoji_text="\U0001f44d", message_id=MESSAGE_ID + 1)

    deleted = delete_reaction_role_mappings_for_messages(lambda: conn, threading.Lock(), GUILD_ID, [MESSAGE_ID])

    assert deleted == 1
    remaining = [int(row["message_id"]) for row in conn.execute("SELECT message_id FROM reaction_roles")]
    assert remaining == [MESSAGE_ID + 1]


def test_raw_message_delete_prunes_reaction_role_mappings(monkeypatch):
    prune = MagicMock(return_value=1)
    monkeypatch.setattr(bot_module, "delete_reaction_role_mappings_for_messages", prune)
    monkeypatch.setattr(bot_module, "is_managed_guild_id", lambda gid: True)

    payload = SimpleNamespace(guild_id=GUILD_ID, message_id=MESSAGE_ID)
    asyncio.run(bot_module.on_raw_message_delete(payload))

    prune.assert_called_once_with(GUILD_ID, [MESSAGE_ID])


def test_raw_bulk_message_delete_prunes_reaction_role_mappings(monkeypatch):
    prune = MagicMock(return_value=2)
    monkeypatch.setattr(bot_module, "delete_reaction_role_mappings_for_messages", prune)
    monkeypatch.setattr(bot_module, "is_managed_guild_id", lambda gid: True)

    payload = SimpleNamespace(guild_id=GUILD_ID, message_ids={MESSAGE_ID, MESSAGE_ID + 1})
    asyncio.run(bot_module.on_raw_bulk_message_delete(payload))

    assert prune.call_count == 1
    assert sorted(prune.call_args.args[1]) == [MESSAGE_ID, MESSAGE_ID + 1]


def test_raw_delete_events_are_ignored_for_unmanaged_guilds(monkeypatch):
    prune = MagicMock(return_value=0)
    monkeypatch.setattr(bot_module, "delete_reaction_role_mappings_for_messages", prune)
    monkeypatch.setattr(bot_module, "is_managed_guild_id", lambda gid: False)

    asyncio.run(bot_module.on_raw_message_delete(SimpleNamespace(guild_id=1, message_id=2)))

    prune.assert_not_called()
