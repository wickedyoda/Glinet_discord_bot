"""Associate a Discord member with their GL.iNet forum account.

A Discord user and a forum account are two records for one person, and nothing else
in the bot can join them: `member_activity` is keyed by Discord user ID, `discourse_posts`
by forum username. This table is the single place that link lives.

A link is made in two steps. A member runs `/register`, proves ownership by putting
their Discord ID in the forum profile's About Me, and the row arrives as `pending`.
A moderator approves it — from the web panel or with `/link approve` — and only then
does it count anywhere. `rejected` rows are deleted rather than kept, so a member can
correct a mistake and ask again; the audit trail for who approved what lives in the
web audit log and in `member_links.reviewed_by`.

Three rules are enforced in the schema rather than trusted to callers:

* one forum account per Discord member per guild (primary key);
* one Discord member per forum account per guild (unique index on the lower-cased
  username, because Discourse usernames are case-insensitive but store their own case);
* a status outside pending/approved is rejected by a CHECK constraint.

Pure module: no Discord imports, no logging, so it can be tested against an in-memory
database the way `reaction_roles_schema` is.
"""

from __future__ import annotations

import re
import sqlite3
from datetime import UTC, datetime

__all__ = [
    "ForumLinkConflict",
    "approve_link",
    "bio_confirms_discord_id",
    "discord_user_ids_for_forum_usernames",
    "ensure_member_links_schema",
    "get_link_by_forum_username",
    "get_member_link",
    "link_member",
    "list_member_links",
    "normalize_forum_username",
    "pending_links",
    "reject_link",
    "request_link",
    "suggest_links",
    "unlink_member",
]

# Discourse allows letters, digits, underscore, dash and dot, 2-60 characters, and
# never starts with punctuation. Leading '@' is accepted because people copy handles
# that way.
_FORUM_USERNAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{1,59}$")
_MAX_USERNAME_LENGTH = 60

STATUS_PENDING = "pending"
STATUS_APPROVED = "approved"

_COLUMNS = (
    "guild_id",
    "user_id",
    "forum_username",
    "forum_username_lower",
    "forum_user_id",
    "forum_display_name",
    "discord_name",
    "status",
    "verified_at",
    "reviewed_by",
    "reviewed_at",
    "created_at",
    "updated_at",
)

# Statements are written out rather than assembled from `_COLUMNS`: bandit flags
# string-built SQL (B608) whether or not a caller could actually reach the column
# names, and an exemption comment would hide a real one later.
_SELECT_COLUMNS = (
    "SELECT guild_id, user_id, forum_username, forum_username_lower, forum_user_id,"
    " forum_display_name, discord_name, status, verified_at, reviewed_by, reviewed_at,"
    " created_at, updated_at FROM member_links"
)
_GET_LINK_SQL = _SELECT_COLUMNS + " WHERE guild_id = ? AND user_id = ?"
_GET_BY_FORUM_SQL = _SELECT_COLUMNS + " WHERE guild_id = ? AND forum_username_lower = ?"
_LIST_LINKS_SQL = _SELECT_COLUMNS + " WHERE guild_id = ? ORDER BY forum_username_lower LIMIT ?"
_LIST_APPROVED_SQL = (
    _SELECT_COLUMNS + " WHERE guild_id = ? AND status = 'approved' ORDER BY forum_username_lower LIMIT ?"
)
_LIST_PENDING_SQL = (
    _SELECT_COLUMNS + " WHERE guild_id = ? AND status = 'pending' ORDER BY created_at LIMIT ?"
)
_LIST_GUILD_LINKS_SQL = (
    "SELECT forum_username_lower, user_id FROM member_links WHERE guild_id = ? AND status = 'approved'"
)

_INSERT_SQL = (
    "INSERT INTO member_links (guild_id, user_id, forum_username, forum_username_lower,"
    " forum_user_id, forum_display_name, discord_name, status, verified_at, reviewed_by,"
    " reviewed_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
_UPDATE_LINK_SQL = (
    "UPDATE member_links SET forum_username = ?, forum_username_lower = ?, forum_user_id = ?,"
    " forum_display_name = ?, discord_name = ?, status = ?, verified_at = ?, reviewed_by = ?,"
    " reviewed_at = ?, updated_at = ? WHERE guild_id = ? AND user_id = ?"
)
_APPROVE_SQL = (
    "UPDATE member_links SET status = 'approved', reviewed_by = ?, reviewed_at = ?, updated_at = ?"
    " WHERE guild_id = ? AND user_id = ?"
)
_DELETE_SQL = "DELETE FROM member_links WHERE guild_id = ? AND user_id = ?"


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
    can edit, so its presence there is the ownership proof `/register` needs. The ID
    must be a standalone digit sequence: a match inside a longer number is not the
    member's ID, so both sides are bounded by a non-digit (or the string edge).
    """
    target = str(int(user_id))
    return bool(re.search(rf"(?<!\d){re.escape(target)}(?!\d)", str(bio_raw or "")))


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


def _table_columns(conn) -> set[str]:
    return {str(row[1]) for row in conn.execute("PRAGMA table_info(member_links)").fetchall()}


def ensure_member_links_schema(conn) -> None:
    """Create the table, then add the review columns to any older copy in place.

    `status` defaults to 'approved' on purpose: rows written before review existed
    were links members had already proven with the bio check, and silently demoting
    them to pending would drop working joins on upgrade.
    """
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
            status TEXT NOT NULL DEFAULT 'approved'
                CHECK (status IN ('pending', 'approved')),
            verified_at TEXT NOT NULL DEFAULT '',
            reviewed_by TEXT NOT NULL DEFAULT '',
            reviewed_at TEXT NOT NULL DEFAULT '',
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
    columns = _table_columns(conn)
    migrations = (
        ("status", "ALTER TABLE member_links ADD COLUMN status TEXT NOT NULL DEFAULT 'approved'"),
        ("reviewed_by", "ALTER TABLE member_links ADD COLUMN reviewed_by TEXT NOT NULL DEFAULT ''"),
        ("reviewed_at", "ALTER TABLE member_links ADD COLUMN reviewed_at TEXT NOT NULL DEFAULT ''"),
    )
    for column_name, statement in migrations:
        if column_name in columns:
            continue
        conn.execute(statement)
    # After the ALTERs above: an older table has no `status` column yet, and an index
    # naming it in the same script would fail before the migration ran.
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_member_links_status ON member_links(guild_id, status)"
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


def _write_link(
    conn,
    *,
    guild_id: int,
    user_id: int,
    forum_username: str,
    forum_user_id: int | None,
    forum_display_name: str,
    discord_name: str,
    status: str,
    reviewed_by: str,
) -> dict:
    username = normalize_forum_username(forum_username)
    if not username:
        raise ValueError(f"invalid forum username: {forum_username!r}")
    username_lower = username.lower()
    now = utc_now_iso()
    reviewed_at = now if status == STATUS_APPROVED else ""

    owner = get_link_by_forum_username(conn, guild_id=guild_id, forum_username=username)
    if owner is not None and int(owner["user_id"]) != int(user_id):
        raise ForumLinkConflict(username, int(owner["user_id"]))

    existing = get_member_link(conn, guild_id=guild_id, user_id=user_id)
    if existing is None:
        conn.execute(
            _INSERT_SQL,
            (
                int(guild_id),
                int(user_id),
                username,
                username_lower,
                int(forum_user_id) if forum_user_id else None,
                str(forum_display_name or ""),
                str(discord_name or ""),
                status,
                now,
                str(reviewed_by or ""),
                reviewed_at,
                now,
                now,
            ),
        )
    else:
        conn.execute(
            _UPDATE_LINK_SQL,
            (
                username,
                username_lower,
                int(forum_user_id) if forum_user_id else None,
                str(forum_display_name or ""),
                str(discord_name or ""),
                status,
                now,
                str(reviewed_by or ""),
                reviewed_at,
                now,
                int(guild_id),
                int(user_id),
            ),
        )
    return get_member_link(conn, guild_id=guild_id, user_id=user_id) or {}


def link_member(
    conn,
    *,
    guild_id: int,
    user_id: int,
    forum_username: str,
    forum_user_id: int | None = None,
    forum_display_name: str = "",
    discord_name: str = "",
    status: str = STATUS_APPROVED,
    reviewed_by: str = "",
) -> dict:
    """Create or re-point a member's forum link.

    Re-running with the same username is idempotent and refreshes the profile fields.
    Pointing the link at a username another member already holds raises
    ``ForumLinkConflict`` rather than silently stealing it.
    """
    return _write_link(
        conn,
        guild_id=guild_id,
        user_id=user_id,
        forum_username=forum_username,
        forum_user_id=forum_user_id,
        forum_display_name=forum_display_name,
        discord_name=discord_name,
        status=status,
        reviewed_by=reviewed_by,
    )


def request_link(
    conn,
    *,
    guild_id: int,
    user_id: int,
    forum_username: str,
    forum_user_id: int | None = None,
    forum_display_name: str = "",
    discord_name: str = "",
) -> dict:
    """Store a claim that is waiting for a moderator. Ownership is already proven."""
    return _write_link(
        conn,
        guild_id=guild_id,
        user_id=user_id,
        forum_username=forum_username,
        forum_user_id=forum_user_id,
        forum_display_name=forum_display_name,
        discord_name=discord_name,
        status=STATUS_PENDING,
        reviewed_by="",
    )


def approve_link(conn, *, guild_id: int, user_id: int, reviewed_by: str) -> dict | None:
    """Mark a pending claim approved. None when the member has no link at all."""
    now = utc_now_iso()
    cursor = conn.execute(
        _APPROVE_SQL,
        (str(reviewed_by or ""), now, now, int(guild_id), int(user_id)),
    )
    if int(getattr(cursor, "rowcount", 0) or 0) == 0:
        return None
    return get_member_link(conn, guild_id=guild_id, user_id=user_id)


def reject_link(conn, *, guild_id: int, user_id: int) -> dict | None:
    """Delete a claim so the member — or someone else — can claim that name again.

    The row is not kept as a tombstone: the unique index covers every status, so a
    leftover row would lock the forum name out of ever being linked correctly.
    """
    existing = get_member_link(conn, guild_id=guild_id, user_id=user_id)
    if existing is None:
        return None
    conn.execute(_DELETE_SQL, (int(guild_id), int(user_id)))
    return existing


def unlink_member(conn, *, guild_id: int, user_id: int) -> bool:
    """Remove the link. False when there was nothing to remove."""
    cursor = conn.execute(_DELETE_SQL, (int(guild_id), int(user_id)))
    return int(getattr(cursor, "rowcount", 0) or 0) > 0


def list_member_links(conn, *, guild_id: int, status: str | None = None, limit: int = 500) -> list[dict]:
    capped = max(1, int(limit))
    if status == STATUS_PENDING:
        rows = conn.execute(_LIST_PENDING_SQL, (int(guild_id), capped)).fetchall()
    elif status == STATUS_APPROVED:
        rows = conn.execute(_LIST_APPROVED_SQL, (int(guild_id), capped)).fetchall()
    else:
        rows = conn.execute(_LIST_LINKS_SQL, (int(guild_id), capped)).fetchall()
    return [_row_dict(row) or {} for row in rows]


def pending_links(conn, *, guild_id: int, limit: int = 200) -> list[dict]:
    return list_member_links(conn, guild_id=guild_id, status=STATUS_PENDING, limit=limit)


def discord_user_ids_for_forum_usernames(conn, *, guild_id: int, usernames) -> dict[str, int]:
    """Map lower-cased forum usernames to Discord user IDs for one guild.

    Approved links only: a pending or rejected claim must not fold forum activity
    into a member's record. Unknown names are simply absent from the result.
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


def suggest_links(
    discord_members,
    forum_accounts,
    *,
    linked_usernames=(),
    linked_user_ids=(),
    limit: int = 200,
) -> list[dict]:
    """Propose pairs where a Discord member's name and a forum handle look alike.

    Matching is exact on the case-folded name, or on the case-folded name with spaces,
    underscores and dashes removed — `John Smith`, `john_smith` and `JohnSmith` are the
    same guess. A guess is never a link: a moderator still approves each pair, because
    two people genuinely can share a name.

    `discord_members` are mappings with `user_id` and a `display_name`/`name`;
    `forum_accounts` are mappings with `username` (and optionally `name`). Already
    linked names and IDs are skipped so the list shrinks as it is worked through.
    """
    linked_names = {str(name or "").strip().lower() for name in linked_usernames or []}
    linked_ids = {int(value) for value in linked_user_ids or [] if str(value).strip()}

    def _squash(value: str) -> str:
        return re.sub(r"[\s_.-]+", "", str(value or "").casefold())

    by_squashed: dict[str, dict] = {}
    for account in forum_accounts or []:
        username = str((account or {}).get("username") or "").strip()
        if not username:
            continue
        key = _squash(username)
        if not key:
            continue
        by_squashed.setdefault(key, account)

    suggestions: list[dict] = []
    seen_usernames: set[str] = set()
    for member in discord_members or []:
        user_id_raw = (member or {}).get("user_id")
        try:
            user_id = int(user_id_raw)
        except (TypeError, ValueError):
            continue
        if user_id in linked_ids:
            continue
        display_name = str((member or {}).get("display_name") or (member or {}).get("name") or "").strip()
        if not display_name:
            continue
        account = by_squashed.get(_squash(display_name))
        if account is None:
            continue
        username = str(account.get("username") or "").strip()
        username_lower = username.lower()
        if not username or username_lower in linked_names or username_lower in seen_usernames:
            continue
        seen_usernames.add(username_lower)
        suggestions.append(
            {
                "user_id": user_id,
                "discord_name": display_name,
                "forum_username": username,
                "forum_user_id": account.get("id") or account.get("forum_user_id"),
                "exact": display_name.casefold() == username.casefold(),
            }
        )
        if len(suggestions) >= max(1, int(limit)):
            break
    return suggestions
