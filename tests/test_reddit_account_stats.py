from __future__ import annotations

import sqlite3

import pytest

from app.db_schema import initialize_database
from app.reddit import account_stats as reddit_account_stats


def _conn():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    initialize_database(conn, 0)
    return conn


def test_schema_has_reddit_account_stats_table():
    conn = _conn()
    columns = {
        str(row["name"])
        for row in conn.execute("PRAGMA table_info(reddit_account_stats)").fetchall()
    }
    assert {"subreddit", "author", "post_count", "reply_count", "last_activity_at", "collected_at", "source"} <= columns
    indexes = {
        str(row["name"])
        for row in conn.execute("PRAGMA index_list(reddit_account_stats)").fetchall()
    }
    assert "idx_reddit_account_stats_posts" in indexes
    assert "idx_reddit_account_stats_replies" in indexes


def test_upsert_specific_account_is_case_insensitive_and_top_is_ranked():
    conn = _conn()
    stored = reddit_account_stats.upsert_account_stats(
        conn,
        "GlInet",
        [
            {"author": "Alice", "post_count": 2, "reply_count": 5, "last_activity_at": 100},
            {"author": "Bob", "post_count": 4, "reply_count": 1, "last_activity_at": 200},
            {"author": "Cara", "post_count": 0, "reply_count": 6, "last_activity_at": 150},
        ],
        collected_at="2026-12-24T00:00:00Z",
    )
    assert stored == 3

    alice = reddit_account_stats.get_account_stats(conn, "r/GlInet", "u/alice")
    assert alice is not None
    assert alice["post_count"] == 2 and alice["reply_count"] == 5
    assert alice["total_count"] == 7

    top = reddit_account_stats.get_top_accounts(conn, "GlInet", limit=2)
    assert [row["author"] for row in top] == ["Alice", "Cara"]
    assert [row["total_count"] for row in top] == [7, 6]


def test_older_snapshot_does_not_clobber_newer_counts():
    conn = _conn()
    reddit_account_stats.upsert_account_stats(
        conn,
        "GlInet",
        [{"author": "Alice", "post_count": 5, "reply_count": 5}],
        collected_at="2026-12-24T00:00:00Z",
    )
    reddit_account_stats.upsert_account_stats(
        conn,
        "GlInet",
        [{"author": "Alice", "post_count": 1, "reply_count": 1}],
        collected_at="2026-12-23T00:00:00Z",
    )
    row = reddit_account_stats.get_account_stats(conn, "GlInet", "Alice")
    assert row is not None
    assert row["post_count"] == 5 and row["reply_count"] == 5
    assert row["collected_at"] == "2026-12-24T00:00:00Z"


def test_tracked_refresh_persists_report_users(monkeypatch):
    conn = _conn()

    def fake_report(usernames, subreddit, days, *, now_utc=None, sleep=None):
        assert usernames == ["Alice"]
        assert subreddit == "GlInet"
        return {
            "subreddit": "GlInet",
            "users": [
                {
                    "username": "Alice",
                    "comments": 3,
                    "posts": 1,
                    "last_activity_utc": "2026-12-24T00:00:00Z",
                }
            ],
        }

    monkeypatch.setattr(reddit_account_stats, "build_report", fake_report)
    result = reddit_account_stats.refresh_tracked_account_stats(
        conn, ["Alice"], "GlInet", 30, now_utc=1000
    )
    assert result["stored"] == 1
    row = reddit_account_stats.get_account_stats(conn, "GlInet", "Alice")
    assert row is not None
    assert row["post_count"] == 1 and row["reply_count"] == 3
    assert row["last_activity_at"] == 1798070400


def test_subreddit_refresh_persists_overall_accounts(monkeypatch):
    conn = _conn()

    def fake_counts(subreddit, days, *, now_utc=None, sleep=None, max_pages=1):
        assert subreddit == "GlInet"
        return {
            "subreddit": "GlInet",
            "accounts": [
                {"author": "Bob", "post_count": 2, "reply_count": 2, "last_activity_at": 10},
                {"author": "Alice", "post_count": 1, "reply_count": 1, "last_activity_at": 20},
            ],
        }

    monkeypatch.setattr(reddit_account_stats, "count_subreddit_activity", fake_counts)
    result = reddit_account_stats.refresh_subreddit_account_stats(conn, "GlInet", 30)
    assert result["stored"] == 2
    assert [row["author"] for row in reddit_account_stats.get_top_accounts(conn, "GlInet")] == ["Bob", "Alice"]


def test_invalid_limit_and_missing_account():
    conn = _conn()
    assert reddit_account_stats.get_account_stats(conn, "GlInet", "nobody") is None
    with pytest.raises(ValueError):
        reddit_account_stats.get_top_accounts(conn, "GlInet", limit=0)
    with pytest.raises(ValueError):
        reddit_account_stats.upsert_account_stats(conn, "GlInet", [{"author": "bad name"}])
