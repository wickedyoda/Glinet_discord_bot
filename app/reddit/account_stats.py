"""Persist Reddit account counts in SQLite.

Only aggregate counts live here: posts, replies (comments), the latest activity
timestamp, and when the snapshot was collected. This is deliberately not a
post/comment archive, so there are no bodies, FTS tables, or per-thread rows.

Two collection paths feed the same table:

* :func:`refresh_tracked_account_stats` uses the per-account report (cheap, for
  named accounts);
* :func:`refresh_subreddit_account_stats` scans the whole subreddit window and
  is the source for the overall top-25 query.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from datetime import UTC, datetime

from app.reddit.activity import (
    DEFAULT_SUBREDDIT,
    DEFAULT_WINDOW_DAYS,
    MAX_SUBREDDIT_PAGES,
    build_report,
    count_subreddit_activity,
    normalize_reddit_subreddit,
    normalize_reddit_username,
)

DEFAULT_SOURCE = "arctic_shift"


def _now_iso() -> str:
    return datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _to_epoch(value: object) -> int:
    if value is None or value == "":
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        return 0
    try:
        return int(text)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return 0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return int(parsed.timestamp())


def _normalise_rows(rows: Iterable[dict] | None) -> list[dict]:
    normalized: list[dict] = []
    if rows is None:
        return normalized
    for raw in rows:
        if not isinstance(raw, dict):
            continue
        author_raw = raw.get("author", raw.get("username", ""))
        if not str(author_raw or "").strip():
            continue
        author = normalize_reddit_username(author_raw)
        normalized.append(
            {
                "author": author,
                "post_count": max(0, int(raw.get("post_count", raw.get("posts", 0)) or 0)),
                "reply_count": max(0, int(raw.get("reply_count", raw.get("comments", 0)) or 0)),
                "last_activity_at": _to_epoch(
                    raw.get("last_activity_at", raw.get("last_activity_utc", 0))
                ),
            }
        )
    return normalized


def upsert_account_stats(
    conn,
    subreddit: str,
    rows: Iterable[dict] | None,
    *,
    collected_at: str | None = None,
    source: str = DEFAULT_SOURCE,
) -> int:
    """Insert or refresh aggregate rows; older snapshots do not clobber newer ones."""
    clean_subreddit = normalize_reddit_subreddit(subreddit)
    clean_rows = _normalise_rows(rows)
    if not clean_rows:
        return 0
    snapshot_at = str(collected_at or _now_iso())
    for row in clean_rows:
        conn.execute(
            """
            INSERT INTO reddit_account_stats (
                subreddit, author, post_count, reply_count,
                last_activity_at, collected_at, source
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(subreddit, author) DO UPDATE SET
                post_count = excluded.post_count,
                reply_count = excluded.reply_count,
                last_activity_at = CASE
                    WHEN excluded.last_activity_at > reddit_account_stats.last_activity_at
                    THEN excluded.last_activity_at
                    ELSE reddit_account_stats.last_activity_at
                END,
                collected_at = excluded.collected_at,
                source = excluded.source
            WHERE excluded.collected_at >= reddit_account_stats.collected_at
            """,
            (
                clean_subreddit,
                row["author"],
                row["post_count"],
                row["reply_count"],
                row["last_activity_at"],
                snapshot_at,
                str(source or DEFAULT_SOURCE),
            ),
        )
    return len(clean_rows)


def get_account_stats(conn, subreddit: str, username: str) -> dict | None:
    """Return one account's stored aggregate, or ``None`` if not collected yet."""
    clean_subreddit = normalize_reddit_subreddit(subreddit)
    clean_username = normalize_reddit_username(username)
    row = conn.execute(
        """
        SELECT author, post_count, reply_count,
               post_count + reply_count AS total_count,
               last_activity_at, collected_at, source
        FROM reddit_account_stats
        WHERE subreddit = ? AND author = ?
        """,
        (clean_subreddit, clean_username),
    ).fetchone()
    if row is None:
        return None
    return {
        "author": str(row["author"]),
        "subreddit": clean_subreddit,
        "post_count": int(row["post_count"] or 0),
        "reply_count": int(row["reply_count"] or 0),
        "total_count": int(row["total_count"] or 0),
        "last_activity_at": int(row["last_activity_at"] or 0),
        "collected_at": str(row["collected_at"] or ""),
        "source": str(row["source"] or ""),
    }


def get_top_accounts(
    conn,
    subreddit: str = DEFAULT_SUBREDDIT,
    limit: int = 25,
) -> list[dict]:
    """Return the overall leaderboard, ranked by posts + replies."""
    clean_subreddit = normalize_reddit_subreddit(subreddit)
    try:
        clean_limit = int(limit)
    except (TypeError, ValueError):
        raise ValueError("limit must be an integer") from None
    if clean_limit < 1 or clean_limit > 500:
        raise ValueError("limit must be between 1 and 500")
    rows = conn.execute(
        """
        SELECT author, post_count, reply_count,
               post_count + reply_count AS total_count,
               last_activity_at, collected_at, source
        FROM reddit_account_stats
        WHERE subreddit = ?
        ORDER BY total_count DESC, author ASC
        LIMIT ?
        """,
        (clean_subreddit, clean_limit),
    ).fetchall()
    return [
        {
            "author": str(row["author"]),
            "subreddit": clean_subreddit,
            "post_count": int(row["post_count"] or 0),
            "reply_count": int(row["reply_count"] or 0),
            "total_count": int(row["total_count"] or 0),
            "last_activity_at": int(row["last_activity_at"] or 0),
            "collected_at": str(row["collected_at"] or ""),
            "source": str(row["source"] or ""),
        }
        for row in rows
    ]


def refresh_tracked_account_stats(
    conn,
    usernames: object,
    subreddit: str = DEFAULT_SUBREDDIT,
    days: int = DEFAULT_WINDOW_DAYS,
    *,
    now_utc: int | None = None,
    sleep=time.sleep,
) -> dict:
    """Refresh named accounts from the existing activity report and persist counts."""
    payload = build_report(
        usernames,
        subreddit,
        days,
        now_utc=now_utc,
        sleep=sleep,
    )
    stored = upsert_account_stats(conn, payload["subreddit"], payload.get("users", []))
    return {"payload": payload, "stored": stored}


def refresh_subreddit_account_stats(
    conn,
    subreddit: str = DEFAULT_SUBREDDIT,
    days: int = DEFAULT_WINDOW_DAYS,
    *,
    now_utc: int | None = None,
    sleep=time.sleep,
    max_pages: int = MAX_SUBREDDIT_PAGES,
) -> dict:
    """Count the whole subreddit window and persist every author's totals."""
    payload = count_subreddit_activity(
        subreddit,
        days,
        now_utc=now_utc,
        sleep=sleep,
        max_pages=max_pages,
    )
    stored = upsert_account_stats(conn, payload["subreddit"], payload.get("accounts", []))
    return {"payload": payload, "stored": stored}
