"""The Reddit activity report must not turn throttling into "no activity".

Arctic Shift answers an overloaded query with HTTP 422 and the body
``{"error": "Timeout. Maybe slow down a bit"}``; it also returns
``{"data": null}`` when it drops a response. Both are retried. Only an
exhausted retry budget is an error, never an empty table.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from app.reddit import activity as reddit_activity
from app.reddit.activity import (
    RedditActivityError,
    build_report,
    build_threads_csv,
    build_users_csv,
    count_subreddit_activity,
    parse_usernames,
)


def _response(status_code: int, payload):
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = payload
    return response


def _comment_row(comment_id: str, created_utc: int, *, link_id: str = "t3_abc", parent_id: str = "t3_abc"):
    return {
        "id": comment_id,
        "author": "Alice",
        "created_utc": created_utc,
        "permalink": f"/r/GlInet/comments/abc/title/{comment_id}/",
        "link_id": link_id,
        "parent_id": parent_id,
        "body": "hello",
    }


def _post_row(post_id: str, created_utc: int):
    return {
        "id": post_id,
        "author": "Someone",
        "created_utc": created_utc,
        "permalink": f"/r/GlInet/comments/{post_id}/title/",
        "title": f"Thread {post_id}",
        "selftext": "",
        "num_comments": 2,
        "score": 1,
        "link_flair_text": "",
    }


def test_usernames_accept_a_u_prefix_and_reject_impossible_names():
    assert reddit_activity.normalize_reddit_username("u/WillQiu") == "WillQiu"
    assert parse_usernames("WillQiu, gl-miles willqiu") == ["WillQiu", "gl-miles"]
    with pytest.raises(ValueError):
        reddit_activity.normalize_reddit_username("bad name")
    with pytest.raises(ValueError):
        reddit_activity.normalize_reddit_username("")


def test_comments_are_paged_with_an_after_cursor():
    page_one = [_comment_row(f"c{index}", 1000 + index) for index in range(reddit_activity.PAGE_LIMIT)]
    page_two = [_comment_row("c-last", 5000)]
    responses = [_response(200, {"data": page_one}), _response(200, {"data": page_two}), _response(200, {"data": []})]
    calls = []

    def fake_get(url, **kwargs):
        calls.append(kwargs["params"])
        return responses.pop(0)

    with patch.object(reddit_activity.requests, "get", side_effect=fake_get):
        comments = reddit_activity.fetch_user_comments("Alice", "GlInet", since_utc=900, until_utc=6000, sleep=lambda _s: None)

    assert len(comments) == reddit_activity.PAGE_LIMIT + 1
    assert len(calls) == 2
    assert calls[0]["after"] == 900
    assert calls[1]["after"] == 1000 + reddit_activity.PAGE_LIMIT - 1
    assert comments[0]["is_top_level"] is True


def test_hitting_the_page_ceiling_raises_instead_of_truncating(monkeypatch):
    monkeypatch.setattr(reddit_activity, "MAX_PAGES_PER_QUERY", 2)
    counter = {"n": 0}

    def fake_get(url, **kwargs):
        start = counter["n"] * 1000
        counter["n"] += 1
        rows = [_comment_row(f"c{start + i}", 1000 + start + i) for i in range(reddit_activity.PAGE_LIMIT)]
        return _response(200, {"data": rows})

    with patch.object(reddit_activity.requests, "get", side_effect=fake_get):
        with pytest.raises(RedditActivityError):
            reddit_activity.fetch_user_comments("Alice", "GlInet", since_utc=900, until_utc=999999, sleep=lambda _s: None)
    assert counter["n"] == 2


def test_throttle_answer_is_retried_not_reported_as_empty():
    responses = [
        _response(422, {"data": None, "error": "Timeout. Maybe slow down a bit"}),
        _response(200, {"data": [_comment_row("c1", 1500)]}),
    ]
    with patch.object(reddit_activity.requests, "get", side_effect=responses):
        rows = reddit_activity._request_json("/api/comments/search", {"limit": 1}, sleep=lambda _s: None)
    assert [row["id"] for row in rows] == ["c1"]


def test_exhausted_retries_raise_instead_of_returning_no_activity():
    throttle = _response(422, {"data": None, "error": "Timeout. Maybe slow down a bit"})
    with patch.object(reddit_activity.requests, "get", return_value=throttle) as fake_get:
        with pytest.raises(RedditActivityError):
            reddit_activity._request_json("/api/comments/search", {"limit": 1}, sleep=lambda _s: None)
    assert fake_get.call_count == reddit_activity.MAX_ATTEMPTS


def _patched_report(monkeypatch):
    comments = {
        "Alice": [
            {**_comment_row("c1", 1000), "thread_id": "t1", "is_top_level": True},
            {**_comment_row("c2", 2000), "thread_id": "t1", "is_top_level": False},
            {**_comment_row("c3", 5060), "thread_id": "t2", "is_top_level": True},
        ],
        "Bob": [],
    }
    posts = {"Alice": [{**_post_row("t1", 400), "thread_id": "t1"}], "Bob": []}
    threads = {
        "t1": {**_post_row("t1", 400), "thread_id": "t1"},
        "t2": {**_post_row("t2", 4100), "thread_id": "t2"},
    }
    monkeypatch.setattr(reddit_activity, "fetch_user_comments", lambda name, *_a, **_k: comments[name])
    monkeypatch.setattr(reddit_activity, "fetch_user_posts", lambda name, *_a, **_k: posts[name])
    monkeypatch.setattr(reddit_activity, "fetch_posts_by_ids", lambda ids, **_k: {key: threads[key] for key in ids})
    return build_report(["Alice", "Bob"], "GlInet", 30, now_utc=10_000, sleep=lambda _s: None)


def test_report_counts_direct_replies_and_response_minutes(monkeypatch):
    payload = _patched_report(monkeypatch)
    alice = payload["users"][0]
    assert alice["username"] == "Alice"
    assert alice["comments"] == 3
    assert alice["posts"] == 1
    assert alice["threads_engaged"] == 2
    assert alice["top_level_replies"] == 2
    assert alice["median_reply_minutes"] == 13
    bob = payload["users"][1]
    assert bob["comments"] == 0 and bob["median_reply_minutes"] == 0 and bob["first_activity_utc"] == ""
    assert payload["totals"]["threads_engaged"] == 2
    assert [row["thread_id"] for row in payload["threads"]] == ["t1", "t2"]
    assert payload["threads"][0]["response_minutes"] == 10
    assert payload["threads"][0]["tracked_replies"] == 2
    assert payload["threads"][1]["response_minutes"] == 16


def test_users_csv_header_and_zero_cells_are_visible(monkeypatch):
    payload = _patched_report(monkeypatch)
    lines = build_users_csv(payload).decode("utf-8").splitlines()
    assert lines[0].split(",") == [
        "username",
        "comments",
        "posts",
        "threads_engaged",
        "top_level_replies",
        "median_reply_minutes",
        "first_activity_utc",
        "last_activity_utc",
    ]
    assert lines[1].split(",")[:6] == ["Alice", "3", "1", "2", "2", "13"]
    assert lines[2].split(",")[:6] == ["Bob", "0", "0", "0", "0", "0"]


def test_threads_csv_is_ordered_by_response_time(monkeypatch):
    payload = _patched_report(monkeypatch)
    lines = build_threads_csv(payload).decode("utf-8").splitlines()
    assert lines[0].split(",") == [
        "thread_id",
        "title",
        "thread_author",
        "created_utc",
        "permalink",
        "answered_by",
        "first_reply_utc",
        "response_minutes",
        "tracked_replies",
    ]
    assert lines[1].split(",")[0] == "t1"
    assert lines[2].split(",")[0] == "t2"


def test_missing_thread_metadata_leaves_response_time_blank(monkeypatch):
    comment = {**_comment_row("c1", 1000, link_id="t3_t9"), "thread_id": "t9", "is_top_level": True}
    monkeypatch.setattr(reddit_activity, "fetch_user_comments", lambda *_a, **_k: [comment])
    monkeypatch.setattr(reddit_activity, "fetch_user_posts", lambda *_a, **_k: [])
    monkeypatch.setattr(reddit_activity, "fetch_posts_by_ids", lambda *_a, **_k: {})
    payload = build_report(["Alice"], "GlInet", 30, now_utc=10_000, sleep=lambda _s: None)
    assert payload["threads"][0]["response_minutes"] is None
    assert payload["totals"]["threads_missing_metadata"] == 1
    assert payload["totals"]["median_response_minutes"] == 0
    line = build_threads_csv(payload).decode("utf-8").splitlines()[1]
    assert line.split(",")[7] == ""


def test_a_refused_batch_falls_back_to_single_id_lookups():
    attempts = []

    def fake_request(path, params, **_kwargs):
        attempts.append(params["ids"])
        if "," in params["ids"]:
            raise RedditActivityError("HTTP 422 Timeout. Maybe slow down a bit")
        return [_post_row(params["ids"], 400)]

    with patch.object(reddit_activity, "_request_json", side_effect=fake_request):
        posts = reddit_activity.fetch_posts_by_ids(["a1", "b2"], sleep=lambda _s: None)
    assert sorted(posts) == ["a1", "b2"]
    assert attempts[0] == "a1,b2"


def test_subreddit_counts_group_posts_and_comments(monkeypatch):
    calls = []

    def fake_request(path, params, **_kwargs):
        calls.append((path, params))
        if path == "/api/posts/search":
            return [
                {"id": "p1", "author": "Alice", "created_utc": 1000},
                {"id": "p2", "author": "Bob", "created_utc": 1100},
                {"id": "p3", "author": "[deleted]", "created_utc": 1200},
            ]
        return [
            {"id": "c1", "author": "alice", "created_utc": 1300},
            {"id": "c2", "author": "Bob", "created_utc": 1400},
            {"id": "c3", "author": "Bob", "created_utc": 1500},
        ]

    monkeypatch.setattr(reddit_activity, "_request_json", fake_request)
    payload = count_subreddit_activity("GlInet", 30, now_utc=10_000, sleep=lambda _s: None)

    assert [row["author"] for row in payload["accounts"]] == ["Bob", "Alice"]
    assert payload["accounts"][0] == {
        "author": "Bob",
        "post_count": 1,
        "reply_count": 2,
        "last_activity_at": 1500,
    }
    assert payload["accounts"][1] == {
        "author": "Alice",
        "post_count": 1,
        "reply_count": 1,
        "last_activity_at": 1300,
    }
    assert payload["totals"]["accounts"] == 2
    assert payload["totals"]["posts"] == 2
    assert payload["totals"]["replies"] == 3
    assert [path for path, _params in calls] == ["/api/posts/search", "/api/comments/search"]


def test_subreddit_counts_fail_when_page_ceiling_is_hit(monkeypatch):
    def fake_request(path, params, **_kwargs):
        return [
            {"id": f"{path}-{index}", "author": "Alice", "created_utc": 1000 + index}
            for index in range(reddit_activity.PAGE_LIMIT)
        ]

    monkeypatch.setattr(reddit_activity, "_request_json", fake_request)
    with pytest.raises(RedditActivityError):
        count_subreddit_activity("GlInet", 30, now_utc=100_000, sleep=lambda _s: None, max_pages=1)
