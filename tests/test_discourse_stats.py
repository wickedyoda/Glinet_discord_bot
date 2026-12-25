"""Discourse statistics: ingest and the aggregate queries.

The HTTP layer is a fake fetch_json, so these run offline and assert the SQL, which
is where the mistakes live (category scoping, the handled/first-response windows).
"""
from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime, timedelta

import pytest

import bot
from app.discourse import stats as discourse_stats

NOW = datetime(2026, 11, 13, 12, 0, tzinfo=UTC)




@pytest.fixture()
def db(tmp_path, monkeypatch):
    conn = sqlite3.connect(str(tmp_path / "discourse.db"))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    monkeypatch.setattr(bot, "db_connection", conn)
    monkeypatch.setattr(bot, "db_lock", threading.RLock())
    bot.ensure_db_schema()
    yield conn
    conn.close()


def _iso(days_ago: float = 0) -> str:
    return (NOW - timedelta(days=days_ago)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _after(days_ago: float, plus_hours: float) -> str:
    """A timestamp `plus_hours` LATER than the `days_ago` mark.

    `_iso(days_ago=n, hours=h)` subtracted both, which silently put replies before
    the opening post and made every response-time assertion meaningless.
    """
    return (NOW - timedelta(days=days_ago) + timedelta(hours=plus_hours)).strftime(
        "%Y-%m-%dT%H:%M:%S.000Z"
    )


def test_schema_creates_the_discourse_tables(db):
    tables = {
        row["name"]
        for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    assert {"discourse_posts", "discourse_topics", "discourse_staff"} <= tables


def test_staff_roster_is_upserted_not_duplicated(db):
    def fetch(_path):
        return {"members": [{"username": "Alice"}, {"username": "bob"}]}

    first = discourse_stats.refresh_staff_roster(db, group="G", fetch_json=fetch)
    second = discourse_stats.refresh_staff_roster(db, group="G", fetch_json=fetch)

    assert first["members"] == 2
    assert second["members"] == 2
    rows = db.execute("SELECT username FROM discourse_staff ORDER BY username").fetchall()
    assert [r["username"] for r in rows] == ["alice", "bob"]


def test_topic_ingest_maps_categories(db):
    def fetch(path):
        if "page=0" not in path:
            return {"topic_list": {"topics": []}}
        if "/c/glrouter/" in path:
            return {"topic_list": {"topics": [
                {"id": 1, "created_at": _iso(days_ago=1)},
                {"id": 2, "created_at": _iso(days_ago=200)},
            ]}}
        if "/c/glkvm/" in path:
            return {"topic_list": {"topics": [{"id": 3, "created_at": _iso(days_ago=5)}]}}
        return {"topic_list": {"topics": []}}

    result = discourse_stats.ingest_topics(
        db, categories=("glrouter", "glkvm"), fetch_json=fetch,
        backfill_days=90, now=NOW, pace=None,
    )
    assert result["topics"] == 2  # the 200-day-old topic is outside the window
    rows = {r["topic_id"]: r["category_slug"]
            for r in db.execute("SELECT topic_id, category_slug FROM discourse_topics")}
    assert rows == {1: "glrouter", 3: "glkvm"}


def test_post_ingest_is_idempotent(db):
    def fetch(_path):
        return {"latest_posts": [
            {"id": 10, "topic_id": 1, "username": "alice", "post_number": 1,
             "created_at": _iso(days_ago=2)},
            {"id": 11, "topic_id": 1, "username": "bob", "post_number": 2,
             "created_at": _iso(days_ago=1)},
        ]}

    first = discourse_stats.ingest_posts(db, fetch_json=fetch, backfill_days=90, now=NOW, pace=None)
    second = discourse_stats.ingest_posts(db, fetch_json=fetch, backfill_days=90, now=NOW, pace=None)

    assert first["new_rows"] == 2
    assert second["new_rows"] == 0, "re-running the same window must not duplicate"
    assert db.execute("SELECT COUNT(*) c FROM discourse_posts").fetchone()["c"] == 2


def _seed(db, *, category="glrouter"):
    db.execute("INSERT INTO discourse_staff VALUES ('alice', '', '')")
    db.execute("INSERT INTO discourse_staff VALUES ('bob', '', '')")
    db.execute("INSERT INTO discourse_topics VALUES (1, ?, ?)", (category, _iso(days_ago=3)))
    db.execute("INSERT INTO discourse_topics VALUES (2, ?, ?)", (category, _iso(days_ago=2)))
    rows = [
        # topic 1: member opens, alice answers 2h later, bob replies 5h after the OP
        (100, 1, "someone", 1, _iso(days_ago=3)),
        (101, 1, "alice", 2, _after(3, 2)),
        (102, 1, "bob", 3, _after(3, 5)),
        # topic 2: member opens, bob answers 30h later
        (103, 2, "someone", 1, _iso(days_ago=2)),
        (104, 2, "bob", 2, _after(2, 30)),
    ]
    db.executemany(
        "INSERT INTO discourse_posts (post_id, topic_id, username, post_number, created_at, ingested_at)"
        " VALUES (?,?,?,?,?,'')", rows,
    )
    db.commit()


def test_staff_activity_counts_posts_topics_and_handled(db):
    _seed(db)
    rows = {r["username"]: r for r in
            discourse_stats.staff_activity(db, days=90, now=NOW)}
    assert rows["alice"]["posts"] == 1
    assert rows["alice"]["handled"] == 1  # first staff reply in topic 1
    assert rows["bob"]["posts"] == 2
    assert rows["bob"]["handled"] == 1    # first staff reply in topic 2
    assert rows["bob"]["topics"] == 2


def test_category_scope_excludes_other_categories(db):
    _seed(db, category="feedback")  # same data, but filed under a category not queried
    rows = discourse_stats.staff_activity(
        db, days=90, categories=("glrouter",), now=NOW
    )
    assert rows == []

    unfiltered = discourse_stats.staff_activity(db, days=90, now=NOW)
    assert unfiltered, "the same rows must be visible when no scope is applied"


def test_first_response_is_measured_from_the_opening_post(db):
    _seed(db)
    gaps = sorted(discourse_stats.response_gaps(db, days=90, now=NOW))
    # topic 1: 2h = 7200s (alice). topic 2: 30h = 108000s (bob).
    assert gaps == [7200, 108000]

    per_user = {r["username"]: r for r in
                discourse_stats.first_response_seconds(db, days=90, now=NOW)}
    assert per_user["alice"]["handled"] == 1
    assert per_user["alice"]["mean_seconds"] == 7200


def test_daily_hourly_weekly_buckets(db):
    _seed(db)
    daily = {r["bucket"]: r["posts"] for r in discourse_stats.daily_counts(db, days=90, now=NOW)}
    # alice + bob reply on the day the first topic was opened; bob's second reply is
    # 30h later and may fall on the following day, so assert the total and spread.
    assert sum(daily.values()) == 3
    assert daily[_iso(days_ago=3)[:10]] == 2

    hourly = {int(r["bucket"]): r["posts"] for r in
              discourse_stats.hourly_counts(db, days=90, now=NOW)}
    assert sum(hourly.values()) == 3

    weekly = discourse_stats.weekly_counts(db, days=90, now=NOW)
    assert sum(r["posts"] for r in weekly) == 3


# --------------------------------------------------------------------------- #
#  Review follow-ups: roster completeness, lock scope, bucket correctness
# --------------------------------------------------------------------------- #


def test_roster_paginates_past_the_first_page(db):
    """A group larger than the API page size must not look like a mass departure."""
    calls = []
    first_page = [{"username": f"user{i}"} for i in range(100)]

    def fetch(path):
        calls.append(path)
        if "offset=0" in path:
            return {"members": first_page, "meta": {"total": 101}}
        return {"members": [{"username": "last-one"}], "meta": {"total": 101}}

    result = discourse_stats.refresh_staff_roster(db, group="GL.iNet_Staff", fetch_json=fetch)

    assert result["members"] == 101
    assert any("offset=100" in path for path in calls)
    assert db.execute("SELECT COUNT(*) c FROM discourse_staff").fetchone()["c"] == 101


def test_roster_drops_departed_members_and_their_posts(db):
    _seed(db)

    result = discourse_stats.refresh_staff_roster(
        db, group="GL.iNet_Staff", fetch_json=lambda _p: {"members": [{"username": "alice"}]}
    )

    assert result["removed"] == 1
    assert {
        row["username"] for row in db.execute("SELECT username FROM discourse_staff")
    } == {"alice"}
    ranking = discourse_stats.staff_activity(db, days=90, now=NOW)
    assert [row["username"] for row in ranking] == ["alice"]


def test_roster_is_not_pruned_on_an_empty_response(db):
    """An API hiccup returning no members must not be read as 'everyone left'."""
    _seed(db)

    discourse_stats.refresh_staff_roster(
        db, group="GL.iNet_Staff", fetch_json=lambda _p: {}
    )

    assert db.execute("SELECT COUNT(*) c FROM discourse_staff").fetchone()["c"] == 2


class _TrackingLock:
    """Records whether the ingest held the lock while fetching or sleeping."""

    def __init__(self):
        self.depth = 0
        self.violations = []

    def __enter__(self):
        self.depth += 1
        return self

    def __exit__(self, *exc_info):
        self.depth -= 1
        return False


def test_ingest_never_holds_the_lock_across_a_fetch_or_sleep(db):
    lock = _TrackingLock()
    batches = [
        {"latest_posts": [
            {"id": 1, "topic_id": 1, "username": "alice", "post_number": 1,
             "created_at": _iso(days_ago=1)},
        ]},
        {"latest_posts": []},
    ]

    def fetch(_path):
        if lock.depth:
            lock.violations.append("fetch")
        return batches.pop(0)

    def pace(_seconds):
        if lock.depth:
            lock.violations.append("sleep")

    discourse_stats.ingest_posts(
        db, fetch_json=fetch, backfill_days=90, now=NOW, pace=pace, lock=lock
    )

    assert lock.violations == []
    assert lock.depth == 0


def test_roster_fetch_runs_outside_the_lock(db):
    lock = _TrackingLock()

    def fetch(_path):
        if lock.depth:
            lock.violations.append("fetch")
        return {"members": [{"username": "alice"}]}

    discourse_stats.refresh_staff_roster(
        db, group="GL.iNet_Staff", fetch_json=fetch, lock=lock
    )

    assert lock.violations == []
    assert lock.depth == 0


def test_weekly_buckets_use_the_iso_week_year(db):
    """%Y-W%W splits an ISO week across the new year; %G-W%V keeps it whole."""
    db.execute("INSERT INTO discourse_staff VALUES ('alice', '', '')")
    db.execute(
        "INSERT INTO discourse_topics VALUES (5, 'glrouter', '2025-12-30T00:00:00.000Z')"
    )
    db.executemany(
        "INSERT INTO discourse_posts (post_id, topic_id, username, post_number, created_at, ingested_at)"
        " VALUES (?, 5, 'alice', ?, ?, '')",
        [
            (50, 1, "2025-12-30T00:00:00.000Z"),
            (51, 2, "2026-01-01T00:00:00.000Z"),
        ],
    )
    db.commit()

    buckets = {
        row["bucket"]: row["posts"]
        for row in discourse_stats.weekly_counts(
            db, days=90, now=datetime(2026, 1, 5, 12, 0, tzinfo=UTC)
        )
    }

    assert buckets == {"2026-W01": 2}


def test_posts_in_unmapped_topics_count_when_no_scope_is_requested(db):
    """The view must not silently drop posts whose topic was never mapped."""
    db.execute("INSERT INTO discourse_staff VALUES ('alice', '', '')")
    db.execute(
        "INSERT INTO discourse_posts (post_id, topic_id, username, post_number, created_at, ingested_at)"
        " VALUES (90, 9, 'alice', 1, ?, '')",
        (_iso(days_ago=1),),
    )
    db.commit()

    unscoped = discourse_stats.staff_activity(db, days=90, now=NOW)
    assert [row["username"] for row in unscoped] == ["alice"]

    scoped = discourse_stats.staff_activity(db, days=90, categories=("glrouter",), now=NOW)
    assert scoped == []


def test_handled_credit_is_not_given_to_a_follow_up_inside_the_window(db):
    """A window is a report range, not a redefinition of who answered first."""
    db.execute("INSERT INTO discourse_staff VALUES ('alice', '', '')")
    db.execute("INSERT INTO discourse_staff VALUES ('bob', '', '')")
    db.execute(
        "INSERT INTO discourse_topics VALUES (7, 'glrouter', ?)", (_iso(days_ago=40),)
    )
    db.executemany(
        "INSERT INTO discourse_posts (post_id, topic_id, username, post_number, created_at, ingested_at)"
        " VALUES (?, 7, ?, ?, ?, '')",
        [
            (70, "someone", 1, _iso(days_ago=40)),
            (71, "alice", 2, _after(40, 2)),
            (72, "bob", 3, _iso(days_ago=1)),
        ],
    )
    db.commit()

    week = {row["username"]: row for row in
            discourse_stats.staff_activity(db, days=7, now=NOW)}
    assert week["bob"]["posts"] == 1
    assert week["bob"]["handled"] == 0, "bob followed up; alice answered the thread"
    assert "alice" not in week, "her reply is outside the seven-day window"

    full = {row["username"]: row for row in
            discourse_stats.staff_activity(db, days=90, now=NOW)}
    assert full["alice"]["handled"] == 1
    assert full["bob"]["handled"] == 0


# --------------------------------------------------------------------------- #
#  Incremental ingest: stop at the watermark, full walk once a day
# --------------------------------------------------------------------------- #


def _seed_two_posts(db):
    db.execute("INSERT INTO discourse_staff VALUES ('alice', '', '')")
    db.execute("INSERT INTO discourse_topics VALUES (1, 'glrouter', ?)", (_iso(days_ago=2),))
    db.executemany(
        "INSERT INTO discourse_posts (post_id, topic_id, username, post_number, created_at, ingested_at)"
        " VALUES (?, 1, 'alice', ?, ?, '')",
        [(10, 1, _iso(days_ago=2)), (11, 2, _iso(days_ago=1))],
    )
    db.commit()


def _post(post_id, days_ago, post_number=2):
    return {
        "id": post_id,
        "topic_id": 1,
        "username": "alice",
        "post_number": post_number,
        "created_at": _iso(days_ago=days_ago),
    }


def test_posts_stop_at_the_watermark(db):
    """A quiet run should cost one request, not the whole 90-day walk."""
    _seed_two_posts(db)
    calls = []

    def fetch(path):
        calls.append(path)
        return {"latest_posts": [_post(11, 1), _post(10, 2)]}

    result = discourse_stats.ingest_posts(
        db, fetch_json=fetch, backfill_days=90, now=NOW, pace=None
    )

    assert result["mode"] == "incremental"
    assert result["pages"] == 1
    assert len(calls) == 1, "the second page must never be requested"
    assert result["new_rows"] == 0


def test_posts_follow_a_new_page_before_stopping(db):
    _seed_two_posts(db)
    pages = [
        {"latest_posts": [_post(13, 0.2, 4), _post(12, 0.5, 3)]},
        {"latest_posts": [_post(11, 1), _post(10, 2)]},
    ]

    result = discourse_stats.ingest_posts(
        db, fetch_json=lambda _p: pages.pop(0), backfill_days=90, now=NOW, pace=None
    )

    assert result["pages"] == 2
    assert result["new_rows"] == 2


def test_full_walk_ignores_the_watermark(db):
    _seed_two_posts(db)
    calls = []
    pages = [
        {"latest_posts": [_post(11, 1), _post(10, 2)]},
        {"latest_posts": []},
    ]

    def fetch(path):
        calls.append(path)
        return pages.pop(0)

    result = discourse_stats.ingest_posts(
        db, fetch_json=fetch, backfill_days=90, now=NOW, pace=None, full=True,
    )

    assert result["mode"] == "full"
    assert len(calls) == 2, "full mode must request the page after the watermark"
    assert result["pages"] == 1, "the empty page does not count as walked"


def test_topics_incremental_walks_a_bounded_number_of_pages(db):
    """Activity order makes a topic-id watermark unsound, so the walk is capped."""
    calls = []

    def fetch(path):
        calls.append(path)
        return {"topic_list": {"topics": [
            {"id": 21, "created_at": _iso(days_ago=1)},
            {"id": 20, "created_at": _iso(days_ago=2)},
        ]}}

    result = discourse_stats.ingest_topics(
        db, categories=("glrouter",), fetch_json=fetch, backfill_days=90, now=NOW, pace=None
    )

    assert result["mode"] == "incremental"
    assert len(calls) == discourse_stats.INCREMENTAL_TOPIC_PAGES
    assert result["pages"] == discourse_stats.INCREMENTAL_TOPIC_PAGES


def test_topics_full_walk_reads_until_the_feed_ends(db):
    calls = []
    pages = [
        {"topic_list": {"topics": [{"id": 20, "created_at": _iso(days_ago=2)}]}},
        {"topic_list": {"topics": []}},
    ]

    def fetch(path):
        calls.append(path)
        return pages.pop(0)

    result = discourse_stats.ingest_topics(
        db, categories=("glrouter",), fetch_json=fetch,
        backfill_days=90, now=NOW, pace=None, full=True,
    )

    assert result["mode"] == "full"
    assert len(calls) == 2, "full mode must not be capped"
    assert result["pages"] == 1


def test_full_reconcile_is_due_once_a_day(monkeypatch):
    import bot as bot_module

    monkeypatch.setattr(bot_module, "db_kv_get", lambda _key: None)
    assert bot_module._discourse_stats_full_ingest_due() is True, "first run must backfill"

    fresh = datetime.now(UTC).isoformat()
    monkeypatch.setattr(bot_module, "db_kv_get", lambda _key: fresh)
    assert bot_module._discourse_stats_full_ingest_due() is False

    stale = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
    monkeypatch.setattr(bot_module, "db_kv_get", lambda _key: stale)
    assert bot_module._discourse_stats_full_ingest_due() is True

    monkeypatch.setattr(bot_module, "db_kv_get", lambda _key: "not-a-date")
    assert bot_module._discourse_stats_full_ingest_due() is True


def test_activity_payload_is_cached_until_invalidated(monkeypatch):
    """The page is a set of scans over every post; a short cache keeps repeat loads cheap."""
    import sqlite3
    import threading

    import bot as bot_module

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE discourse_staff (username TEXT)")
    conn.execute("CREATE TABLE discourse_posts (post_id INTEGER)")

    calls = {"activity": 0}

    def counting_activity(*args, **kwargs):
        calls["activity"] += 1
        return []

    monkeypatch.setattr(bot_module, "get_db_connection", lambda: conn)
    monkeypatch.setattr(bot_module, "db_lock", threading.Lock())
    monkeypatch.setattr(bot_module.discourse_stats, "staff_activity", counting_activity)
    for name in (
        "first_response_seconds",
        "daily_counts",
        "hourly_counts",
        "weekly_counts",
        "response_gaps",
    ):
        monkeypatch.setattr(bot_module.discourse_stats, name, lambda *a, **k: [])

    bot_module.invalidate_discourse_payload_cache()
    scope = ("glrouter",)
    first = bot_module.build_discourse_activity_payload(90, scope)
    second = bot_module.build_discourse_activity_payload(90, scope)
    assert first is second
    assert calls["activity"] == 1, "the second identical load must come from cache"

    bot_module.invalidate_discourse_payload_cache()
    bot_module.build_discourse_activity_payload(90, scope)
    assert calls["activity"] == 2, "an ingest must force a rebuild"
