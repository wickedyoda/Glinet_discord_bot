"""Associate a Discord member with their GL.iNet forum account.

A Discord user and a forum account are two records for one person, and nothing else
in the bot can join them: `member_activity` is keyed by Discord user ID, `discourse_posts`
by forum username. This table is the single place that link lives, and it only exists
because a member ran `/register` and claimed the forum name themselves.

Two rules are enforced in the schema rather than trusted to callers:

* one forum account per Discord member per guild (primary key);
* one Discord member per forum account per guild (unique index on the lower-cased
  username, because Discourse usernames are case-insensitive but store their own case).

Pure module: no Discord imports, no logging, so it can be tested against an in-memory
database the way `reaction_roles_schema` is.
"""

from __future__ import annotations

import re
import sqlite3
from datetime import UTC, datetime

__all__ = [
    "ForumLinkConflict",
    "bio_confirms_discord_id",
    "ensure_member_links_schema",
    "get_link_by_forum_username",
    "get_member_link",
    "link_member",
    "list_member_links",
    "normalize_forum_username",
    "unlink_member",
]

# Discourse allows letters, digits, underscore, dash and dot, 2-60 characters, and
# never starts with punctuation. Leading '@' is accepted because people copy handles
# that way.
_FORUM_USERNAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{1,59}$")
_MAX_USERNAME_LENGTH = 60

_COLUMNS = (
    "guild_id",
    "user_id",
    "forum_username",
    "forum_username_lower",
    "forum_user_id",
    "forum_display_name",
    "discord_name",
    "verified_at",
    "created_at",
    "updated_at",
)

# Statements are written out rather than assembled from `_COLUMNS`: bandit flags
# string-built SQL (B608) whether or not a caller could actually reach the column
# names, and an exemption comment would hide a real one later.
_GET_LINK_SQL = (
    "SELECT guild_id, user_id, forum_username, forum_username_lower, forum_user_id,"
    " forum_display_name, discord_name, verified_at, created_at, updated_at"
    " FROM member_links WHERE guild_id = ? AND user_id = ?"
)
_GET_BY_FORUM_SQL = (
    "SELECT guild_id, user_id, forum_username, forum_username_lower, forum_user_id,"
    " forum_display_name, discord_name, verified_at, created_at, updated_at"
    " FROM member_links WHERE guild_id = ? AND forum_username_lower = ?"
)
_LIST_LINKS_SQL = (
    "SELECT guild_id, user_id, forum_username, forum_username_lower, forum_user_id,"
    " forum_display_name, discord_name, verified_at, created_at, updated_at"
    " FROM member_links WHERE guild_id = ? ORDER BY forum_username_lower LIMIT ?"
)
_LIST_GUILD_LINKS_SQL = (
    "SELECT forum_username_lower, user_id FROM member_links WHERE guild_id = ?"
)


class ForumLinkConflict(Exception):
    """The forum account is already claimed by a different Discord member."""

    def __init__(self, forum_username: str, user_id: int):
        super().__init__(f"{forum_username} is already linked to Discord user {user_id}")
        self.forum_username = forum_username
        self.user_id = user_id


def utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()


def bio_confirms_discord_id(bio_raw: str | None, user_id: int) -> bool:
    """True when the forum profile's About Me carries this Discord user ID.

    The bio is the only field on a forum account that its owner — and nobody else —
    can edit, so its presence there is the ownership proof `/register` needs. An exact
    digit-string match is used rather than scanning all digits in the text: the latter
    could stitch an ID together out of two unrelated numbers.
    """
    return str(int(user_id)) in str(bio_raw or "")


def normalize_forum_username(raw: str | None) -> str:
    """Return the username as it should be stored, or '' when it cannot be one.

    Case is preserved for display; comparisons always use the lower-cased copy.
    """
    value = str(raw or "").strip()
    if value.startswith("@"):
        value = value[1:].strip()
    if not value or len(value) > _MAX_USERNAME_LENGTH:
        return ""
    if not _FORUM_USERNAME_RE.match(value):
        return ""
    return value


def _row_dict(row) -> dict | None:
    if row is None:
        return None
    if isinstance(row, sqlite3.Row):
        return {key: row[key] for key in row.keys()}
    return dict(zip(_COLUMNS, row, strict=False))


def ensure_member_links_schema(conn) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS member_links (
            guild_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            forum_username TEXT NOT NULL,
            forum_username_lower TEXT NOT NULL,
            forum_user_id INTEGER,
            forum_display_name TEXT NOT NULL DEFAULT '',
            discord_name TEXT NOT NULL DEFAULT '',
            verified_at TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (guild_id, user_id)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_member_links_forum_unique
            ON member_links(guild_id, forum_username_lower);
        CREATE INDEX IF NOT EXISTS idx_member_links_forum_user_id
            ON member_links(forum_user_id);
        """
    )


def get_member_link(conn, *, guild_id: int, user_id: int) -> dict | None:
    row = conn.execute(_GET_LINK_SQL, (int(guild_id), int(user_id))).fetchone()
    return _row_dict(row)


def get_link_by_forum_username(conn, *, guild_id: int, forum_username: str) -> dict | None:
    row = conn.execute(
        _GET_BY_FORUM_SQL,
        (int(guild_id), str(forum_username or "").strip().lower()),
    ).fetchone()
    return _row_dict(row)


def link_member(
    conn,
    *,
    guild_id: int,
    user_id: int,
    forum_username: str,
    forum_user_id: int | None = None,
    forum_display_name: str = "",
    discord_name: str = "",
    verified_at: str | None = None,
) -> dict:
    """Create or re-point a member's forum link.

    Re-running with the same username is idempotent and refreshes the profile fields.
    Pointing the link at a username another member already holds raises
    ``ForumLinkConflict`` rather than silently stealing it.
    """
    username = normalize_forum_username(forum_username)
    if not username:
        raise ValueError(f"invalid forum username: {forum_username!r}")
    username_lower = username.lower()
    now = utc_now_iso()
    verified = str(verified_at or now)

    owner = get_link_by_forum_username(conn, guild_id=guild_id, forum_username=username)
    if owner is not None and int(owner["user_id"]) != int(user_id):
        raise ForumLinkConflict(username, int(owner["user_id"]))

    existing = get_member_link(conn, guild_id=guild_id, user_id=user_id)
    if existing is None:
        conn.execute(
            "INSERT INTO member_links (guild_id, user_id, forum_username, forum_username_lower,"
            " forum_user_id, forum_display_name, discord_name, verified_at, created_at, updated_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                int(guild_id),
                int(user_id),
                username,
                username_lower,
                int(forum_user_id) if forum_user_id else None,
                str(forum_display_name or ""),
                str(discord_name or ""),
                verified,
                now,
                now,
            ),
        )
    else:
        conn.execute(
            "UPDATE member_links SET forum_username = ?, forum_username_lower = ?, forum_user_id = ?,"
            " forum_display_name = ?, discord_name = ?, verified_at = ?, updated_at = ?"
            " WHERE guild_id = ? AND user_id = ?",
            (
                username,
                username_lower,
                int(forum_user_id) if forum_user_id else None,
                str(forum_display_name or ""),
                str(discord_name or ""),
                verified,
                now,
                int(guild_id),
                int(user_id),
            ),
        )
    return get_member_link(conn, guild_id=guild_id, user_id=user_id) or {}


def unlink_member(conn, *, guild_id: int, user_id: int) -> bool:
    """Remove the link. False when there was nothing to remove."""
    cursor = conn.execute(
        "DELETE FROM member_links WHERE guild_id = ? AND user_id = ?",
        (int(guild_id), int(user_id)),
    )
    return int(getattr(cursor, "rowcount", 0) or 0) > 0


def list_member_links(conn, *, guild_id: int, limit: int = 500) -> list[dict]:
    rows = conn.execute(_LIST_LINKS_SQL, (int(guild_id), max(1, int(limit)))).fetchall()
    return [_row_dict(row) or {} for row in rows]


def discord_user_ids_for_forum_usernames(conn, *, guild_id: int, usernames) -> dict[str, int]:
    """Map lower-cased forum usernames to Discord user IDs for one guild.

    Used to fold forum activity into a Discord member's record; unknown names are
    simply absent from the result.
    """
    wanted = {str(name or "").strip().lower() for name in usernames or [] if str(name or "").strip()}
    if not wanted:
        return {}
    # One guild's links are a few hundred rows at most, so filtering here beats
    # building an IN (...) list by string interpolation (B608).
    rows = conn.execute(_LIST_GUILD_LINKS_SQL, (int(guild_id),)).fetchall()
    result = {}
    for row in rows:
        if isinstance(row, sqlite3.Row):
            name, user_id = str(row["forum_username_lower"]), int(row["user_id"])
        else:
            name, user_id = str(row[0]), int(row[1])
        if name in wanted:
            result[name] = user_id
    return result
