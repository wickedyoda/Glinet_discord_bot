"""Find what named Reddit accounts have been doing in a subreddit.

Reddit's own endpoints refuse this host (403 by IP), so the data comes from the
public Arctic Shift archive: no credentials, no OAuth, and it wants a browser
User-Agent. The archive throttles hard — an overloaded query answers HTTP 422
with ``{"error": "Timeout. Maybe slow down a bit"}`` and a dropped response
carries ``{"data": null}`` — so both are retried with backoff rather than
reported as "no activity". A slow report is correct; an empty one is a lie.

Two questions are answered:

* per account — how many comments and posts in the window, how many distinct
  threads they touched, how many comments were direct replies to the thread
  (the "responded" count), and how long after the thread was posted their first
  reply landed;
* per thread — which threads the accounts engaged, who answered first, and the
  response time in minutes.

Read-only. Nothing here writes to Reddit.
"""

from __future__ import annotations

import statistics
import time
from datetime import UTC, datetime

import requests

from app.csv_utils import build_csv_bytes

ARCTIC_SHIFT_BASE_URL = "https://arctic-shift.photon-reddit.com"
REDDIT_WEB_BASE_URL = "https://www.reddit.com"
REQUEST_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

DEFAULT_SUBREDDIT = "GlInet"
DEFAULT_WINDOW_DAYS = 30

# The accounts the subreddit's AutoModerator treats as GL.iNet staff, plus the
# two legacy names still approved to carry the employee flair.
DEFAULT_TRACKED_USERS = (
    "WillQiu",
    "Inevitable-Yak1688",
    "Lumpy-Account-485",
    "ThaliaTan",
    "OkResolution3937",
    "GL-Miles",
    "GLiNet_WiFi",
    "SpecialistForever275",
)

PAGE_LIMIT = 100
MAX_PAGES_PER_QUERY = 20
MAX_SUBREDDIT_PAGES = 200
REQUEST_TIMEOUT_SECONDS = 40
REQUEST_PACE_SECONDS = 3.0
MAX_ATTEMPTS = 5
RETRY_BACKOFF_SECONDS = 10.0
POST_ID_BATCH_SIZE = 20

USER_CSV_COLUMNS = (
    "username",
    "comments",
    "posts",
    "threads_engaged",
    "top_level_replies",
    "median_reply_minutes",
    "first_activity_utc",
    "last_activity_utc",
)

THREAD_CSV_COLUMNS = (
    "thread_id",
    "title",
    "thread_author",
    "created_utc",
    "permalink",
    "answered_by",
    "first_reply_utc",
    "response_minutes",
    "tracked_replies",
)


class RedditActivityError(RuntimeError):
    """Arctic Shift could not be read; the report is incomplete."""


def normalize_reddit_username(value: object) -> str:
    """Strip a u/ prefix and surrounding space; reject anything Reddit cannot name."""
    name = str(value or "").strip()
    if name.lower().startswith("u/"):
        name = name[2:]
    name = name.strip()
    if not name or len(name) > 20:
        raise ValueError(f"not a Reddit username: {value!r}")
    if not all(char.isalnum() or char in "_-" for char in name):
        raise ValueError(f"not a Reddit username: {value!r}")
    return name


def normalize_reddit_subreddit(value: object) -> str:
    """Strip an r/ prefix and surrounding space; keep the case Reddit shows."""
    name = str(value or "").strip()
    if name.lower().startswith("r/"):
        name = name[2:]
    name = name.strip()
    if not name or len(name) > 21 or not all(char.isalnum() or char == "_" for char in name):
        raise ValueError(f"not a subreddit name: {value!r}")
    return name


def parse_usernames(raw: object) -> list[str]:
    """Accept a comma/space separated string or an iterable; de-duplicate by case."""
    if isinstance(raw, str):
        candidates = raw.replace(",", " ").split()
    else:
        candidates = [str(item) for item in (raw or [])]
    seen: set[str] = set()
    names: list[str] = []
    for candidate in candidates:
        if not str(candidate).strip():
            continue
        name = normalize_reddit_username(candidate)
        key = name.casefold()
        if key in seen:
            continue
        seen.add(key)
        names.append(name)
    return names


def _utc_iso(epoch: int | None) -> str:
    if not epoch:
        return ""
    return datetime.fromtimestamp(int(epoch), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _now_utc() -> int:
    return int(datetime.now(tz=UTC).timestamp())


def _request_json(path: str, params: dict, *, sleep=time.sleep) -> list[dict]:
    """GET one Arctic Shift page, retrying the archive's throttle answers."""
    url = f"{ARCTIC_SHIFT_BASE_URL}{path}"
    last_error = ""
    for attempt in range(MAX_ATTEMPTS):
        try:
            response = requests.get(
                url,
                params=params,
                headers={"User-Agent": REQUEST_USER_AGENT, "Accept": "application/json"},
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
        except requests.RequestException as exc:
            last_error = f"network error: {exc}"
            sleep(RETRY_BACKOFF_SECONDS * (attempt + 1))
            continue

        status_code = int(getattr(response, "status_code", 0) or 0)
        payload: object = None
        try:
            payload = response.json()
        except ValueError:
            payload = None

        if status_code == 200 and isinstance(payload, dict):
            data = payload.get("data")
            if isinstance(data, list):
                return data
            last_error = str(payload.get("error") or "archive returned no data")
        else:
            error_text = ""
            if isinstance(payload, dict):
                error_text = str(payload.get("error") or "")
            last_error = f"HTTP {status_code} {error_text}".strip()

        # 422 is the archive's "Timeout. Maybe slow down a bit"; 429 and 5xx are
        # the same class of answer. Retry them, but a 400/404 will not improve.
        if status_code not in (0, 422, 429, 500, 502, 503, 504):
            raise RedditActivityError(f"{path}: {last_error}")
        sleep(RETRY_BACKOFF_SECONDS * (attempt + 1))

    raise RedditActivityError(f"{path}: gave up after {MAX_ATTEMPTS} attempts ({last_error})")


def _search_pages(path: str, params: dict, *, sleep=time.sleep) -> list[dict]:
    """Walk an ascending search with ``after`` until the archive runs dry.

    A query that hits the page ceiling raises instead of returning a silently
    truncated list: a count that stops at 2000 rows with no warning is worse
    than an error naming the window to narrow.
    """
    collected: list[dict] = []
    seen_ids: set[str] = set()
    cursor = params.get("after")
    for page in range(MAX_PAGES_PER_QUERY):
        page_params = dict(params)
        if cursor:
            page_params["after"] = cursor
        rows = _request_json(path, page_params, sleep=sleep)
        if not rows:
            return collected
        added = 0
        for row in rows:
            row_id = str(row.get("id") or "")
            if row_id and row_id in seen_ids:
                continue
            if row_id:
                seen_ids.add(row_id)
            collected.append(row)
            added += 1
        if added == 0 or len(rows) < int(params.get("limit", PAGE_LIMIT)):
            return collected
        # `after` is exclusive: after=T returns created_utc > T. Advancing by one
        # would drop every row in the next second, so the cursor is the last
        # timestamp itself. (Rows sharing the boundary second can still be split
        # across a page; with subreddit traffic of a few comments a minute that
        # is a rounding error, not a lost thread.)
        cursor = max(int(row.get("created_utc") or 0) for row in rows)
        if page < MAX_PAGES_PER_QUERY - 1:
            sleep(REQUEST_PACE_SECONDS)
    raise RedditActivityError(
        f"{path}: more than {MAX_PAGES_PER_QUERY * PAGE_LIMIT} rows in the window; narrow the date range"
    )


def _normalize_comment(raw: dict) -> dict:
    permalink = str(raw.get("permalink") or "")
    if permalink and not permalink.startswith("http"):
        permalink = f"{REDDIT_WEB_BASE_URL}{permalink}"
    link_id = str(raw.get("link_id") or "")
    thread_id = link_id[3:] if link_id.startswith("t3_") else link_id
    parent_id = str(raw.get("parent_id") or "")
    return {
        "id": str(raw.get("id") or ""),
        "kind": "comment",
        "author": str(raw.get("author") or ""),
        "created_utc": int(raw.get("created_utc") or 0),
        "permalink": permalink,
        "thread_id": thread_id,
        "parent_id": parent_id,
        "is_top_level": parent_id == link_id and bool(link_id),
        "body": str(raw.get("body") or ""),
    }


def _normalize_post(raw: dict) -> dict:
    permalink = str(raw.get("permalink") or "")
    if permalink and not permalink.startswith("http"):
        permalink = f"{REDDIT_WEB_BASE_URL}{permalink}"
    return {
        "id": str(raw.get("id") or ""),
        "kind": "post",
        "author": str(raw.get("author") or ""),
        "created_utc": int(raw.get("created_utc") or 0),
        "permalink": permalink,
        "thread_id": str(raw.get("id") or ""),
        "title": str(raw.get("title") or ""),
        "body": str(raw.get("selftext") or ""),
        "num_comments": int(raw.get("num_comments") or 0),
        "score": int(raw.get("score") or 0),
        "flair": str(raw.get("link_flair_text") or ""),
    }


def fetch_user_comments(
    username: str,
    subreddit: str = DEFAULT_SUBREDDIT,
    *,
    since_utc: int,
    until_utc: int,
    sleep=time.sleep,
) -> list[dict]:
    """Every comment this account left in the subreddit inside the window."""
    rows = _search_pages(
        "/api/comments/search",
        {
            "subreddit": normalize_reddit_subreddit(subreddit),
            "author": normalize_reddit_username(username),
            "after": int(since_utc),
            "before": int(until_utc),
            "sort": "asc",
            "limit": PAGE_LIMIT,
        },
        sleep=sleep,
    )
    return [_normalize_comment(row) for row in rows]


def fetch_user_posts(
    username: str,
    subreddit: str = DEFAULT_SUBREDDIT,
    *,
    since_utc: int,
    until_utc: int,
    sleep=time.sleep,
) -> list[dict]:
    """Every thread this account opened in the subreddit inside the window."""
    rows = _search_pages(
        "/api/posts/search",
        {
            "subreddit": normalize_reddit_subreddit(subreddit),
            "author": normalize_reddit_username(username),
            "after": int(since_utc),
            "before": int(until_utc),
            "sort": "asc",
            "limit": PAGE_LIMIT,
        },
        sleep=sleep,
    )
    return [_normalize_post(row) for row in rows]


def fetch_posts_by_ids(post_ids: list[str], *, sleep=time.sleep) -> dict[str, dict]:
    """Thread metadata for the threads the accounts replied to, keyed by id.

    A batch that the archive refuses is retried one id at a time: a single-id
    lookup is cheap where a fifty-id batch times out. An id that still fails is
    left out, so the report can say the metadata is missing rather than invent a
    response time for it.
    """
    wanted = [str(post_id) for post_id in dict.fromkeys(post_ids) if str(post_id)]
    posts: dict[str, dict] = {}
    for start in range(0, len(wanted), POST_ID_BATCH_SIZE):
        batch = wanted[start : start + POST_ID_BATCH_SIZE]
        try:
            rows = _request_json("/api/posts/ids", {"ids": ",".join(batch)}, sleep=sleep)
        except RedditActivityError:
            rows = []
            for post_id in batch:
                try:
                    rows.extend(_request_json("/api/posts/ids", {"ids": post_id}, sleep=sleep))
                except RedditActivityError:
                    continue
                sleep(REQUEST_PACE_SECONDS)
        for row in rows:
            normalized = _normalize_post(row)
            if normalized["id"]:
                posts[normalized["id"]] = normalized
        if start + POST_ID_BATCH_SIZE < len(wanted):
            sleep(REQUEST_PACE_SECONDS)
    return posts


def _median(values: list[int]) -> int:
    return int(round(statistics.median(values))) if values else 0


def count_subreddit_activity(
    subreddit: str = DEFAULT_SUBREDDIT,
    days: int = DEFAULT_WINDOW_DAYS,
    *,
    now_utc: int | None = None,
    sleep=time.sleep,
    max_pages: int = MAX_SUBREDDIT_PAGES,
) -> dict:
    """Count every author's posts and comments in the whole subreddit window.

    This is the expensive path behind the overall top-25 table: Arctic Shift
    has no leaderboard endpoint, so both searches are paged with a timestamp
    cursor and folded straight into counters. Only counts and the latest
    activity timestamp are kept; row bodies are discarded page by page.
    """
    subreddit = normalize_reddit_subreddit(subreddit)
    if days < 1 or days > 3650:
        raise ValueError("days must be between 1 and 3650")
    if max_pages < 1:
        raise ValueError("max_pages must be at least 1")
    until_utc = int(now_utc if now_utc is not None else _now_utc())
    since_utc = until_utc - int(days) * 86400

    counts: dict[str, dict] = {}

    def _add_rows(rows: list[dict], field: str) -> None:
        for row in rows:
            author = str(row.get("author") or "").strip()
            if not author or author.casefold() == "[deleted]":
                continue
            key = author.casefold()
            entry = counts.setdefault(
                key,
                {
                    "author": author,
                    "post_count": 0,
                    "reply_count": 0,
                    "last_activity_at": 0,
                },
            )
            entry[field] += 1
            created_utc = int(row.get("created_utc") or 0)
            if created_utc > entry["last_activity_at"]:
                entry["last_activity_at"] = created_utc

    for path, field in (
        ("/api/posts/search", "post_count"),
        ("/api/comments/search", "reply_count"),
    ):
        cursor: int | None = None
        pages = 0
        while True:
            if pages >= max_pages:
                raise RedditActivityError(
                    f"{path}: more than {max_pages * PAGE_LIMIT} rows in the window; narrow the date range"
                )
            params = {
                "subreddit": subreddit,
                "after": int(since_utc),
                "before": int(until_utc),
                "sort": "asc",
                "limit": PAGE_LIMIT,
            }
            if cursor is not None:
                params["after"] = cursor
            rows = _request_json(path, params, sleep=sleep)
            if not rows:
                break
            _add_rows(rows, field)
            if len(rows) < PAGE_LIMIT:
                break
            next_cursor = max(int(row.get("created_utc") or 0) for row in rows)
            if cursor is not None and next_cursor <= cursor:
                raise RedditActivityError(
                    f"{path}: timestamp cursor did not advance at {next_cursor}; narrow the date range"
                )
            cursor = next_cursor
            pages += 1
            if pages < max_pages:
                sleep(REQUEST_PACE_SECONDS)

    accounts = sorted(
        counts.values(),
        key=lambda row: (-(int(row["post_count"]) + int(row["reply_count"])), row["author"].casefold()),
    )
    return {
        "ok": True,
        "subreddit": subreddit,
        "days": int(days),
        "since_utc": _utc_iso(since_utc),
        "generated_at": _utc_iso(until_utc),
        "accounts": accounts,
        "totals": {
            "accounts": len(accounts),
            "posts": sum(int(row["post_count"]) for row in accounts),
            "replies": sum(int(row["reply_count"]) for row in accounts),
        },
    }


def build_report(
    usernames: object,
    subreddit: str = DEFAULT_SUBREDDIT,
    days: int = DEFAULT_WINDOW_DAYS,
    *,
    now_utc: int | None = None,
    sleep=time.sleep,
) -> dict:
    """Fetch the window and fold it into per-account and per-thread rows."""
    names = parse_usernames(usernames)
    if not names:
        raise ValueError("at least one Reddit username is required")
    if days < 1 or days > 3650:
        raise ValueError("days must be between 1 and 3650")
    subreddit = normalize_reddit_subreddit(subreddit)
    until_utc = int(now_utc if now_utc is not None else _now_utc())
    since_utc = until_utc - int(days) * 86400

    comments_by_user: dict[str, list[dict]] = {}
    posts_by_user: dict[str, list[dict]] = {}
    thread_ids: list[str] = []
    for index, name in enumerate(names):
        if index:
            sleep(REQUEST_PACE_SECONDS)
        comments = fetch_user_comments(name, subreddit, since_utc=since_utc, until_utc=until_utc, sleep=sleep)
        sleep(REQUEST_PACE_SECONDS)
        posts = fetch_user_posts(name, subreddit, since_utc=since_utc, until_utc=until_utc, sleep=sleep)
        comments_by_user[name] = comments
        posts_by_user[name] = posts
        thread_ids.extend(comment["thread_id"] for comment in comments if comment["thread_id"])

    threads_meta = fetch_posts_by_ids(thread_ids, sleep=sleep) if thread_ids else {}

    users: list[dict] = []
    threads: dict[str, dict] = {}
    for name in names:
        comments = comments_by_user.get(name, [])
        posts = posts_by_user.get(name, [])
        top_level = [comment for comment in comments if comment["is_top_level"]]
        reply_minutes: list[int] = []
        for comment in top_level:
            meta = threads_meta.get(comment["thread_id"])
            if meta and meta["created_utc"]:
                reply_minutes.append(max(0, (comment["created_utc"] - meta["created_utc"]) // 60))
        activity_times = [item["created_utc"] for item in (*comments, *posts) if item["created_utc"]]
        users.append(
            {
                "username": name,
                "comments": len(comments),
                "posts": len(posts),
                "threads_engaged": len({comment["thread_id"] for comment in comments if comment["thread_id"]}),
                "top_level_replies": len(top_level),
                "median_reply_minutes": _median(reply_minutes),
                "first_activity_utc": _utc_iso(min(activity_times)) if activity_times else "",
                "last_activity_utc": _utc_iso(max(activity_times)) if activity_times else "",
            }
        )

        for comment in comments:
            thread_id = comment["thread_id"]
            if not thread_id:
                continue
            meta = threads_meta.get(thread_id, {})
            entry = threads.setdefault(
                thread_id,
                {
                    "thread_id": thread_id,
                    "title": meta.get("title", ""),
                    "thread_author": meta.get("author", ""),
                    "created_utc": meta.get("created_utc", 0),
                    "permalink": meta.get("permalink", "") or comment["permalink"],
                    "answered_by": name,
                    "first_reply_utc": comment["created_utc"],
                    "response_minutes": 0,
                    "tracked_replies": 0,
                },
            )
            entry["tracked_replies"] += 1
            if comment["created_utc"] < entry["first_reply_utc"]:
                entry["first_reply_utc"] = comment["created_utc"]
                entry["answered_by"] = name
            if not entry["title"] and meta.get("title"):
                entry["title"] = meta["title"]

    thread_rows: list[dict] = []
    missing_metadata = 0
    for entry in threads.values():
        created = int(entry.get("created_utc") or 0)
        if created:
            entry["response_minutes"] = max(0, (entry["first_reply_utc"] - created) // 60)
        else:
            # The thread's own record could not be read; leave the response time
            # blank rather than claim it was zero minutes.
            entry["response_minutes"] = None
            missing_metadata += 1
        thread_rows.append(
            {
                "thread_id": entry["thread_id"],
                "title": entry["title"],
                "thread_author": entry["thread_author"],
                "created_utc": _utc_iso(created) if created else "",
                "permalink": entry["permalink"],
                "answered_by": entry["answered_by"],
                "first_reply_utc": _utc_iso(entry["first_reply_utc"]),
                "response_minutes": entry["response_minutes"],
                "tracked_replies": entry["tracked_replies"],
            }
        )
    thread_rows.sort(key=lambda row: (row["response_minutes"] is None, row["response_minutes"] or 0))

    all_comments = sum(user["comments"] for user in users)
    all_posts = sum(user["posts"] for user in users)
    known_minutes = [row["response_minutes"] for row in thread_rows if row["response_minutes"] is not None]
    return {
        "ok": True,
        "subreddit": subreddit,
        "days": int(days),
        "since_utc": _utc_iso(since_utc),
        "generated_at": _utc_iso(until_utc),
        "users": users,
        "threads": thread_rows,
        "totals": {
            "users": len(users),
            "comments": all_comments,
            "posts": all_posts,
            "threads_engaged": len(thread_rows),
            "threads_missing_metadata": missing_metadata,
            "median_response_minutes": _median(known_minutes),
        },
    }


def build_users_csv(payload: dict) -> bytes:
    """One row per tracked account; counts stay numbers, zeros stay visible."""
    rows = []
    for user in payload.get("users", []):
        rows.append(
            [
                str(user.get("username", "")),
                str(int(user.get("comments", 0))),
                str(int(user.get("posts", 0))),
                str(int(user.get("threads_engaged", 0))),
                str(int(user.get("top_level_replies", 0))),
                str(int(user.get("median_reply_minutes", 0))),
                str(user.get("first_activity_utc", "")),
                str(user.get("last_activity_utc", "")),
            ]
        )
    return build_csv_bytes(list(USER_CSV_COLUMNS), rows)


def build_threads_csv(payload: dict) -> bytes:
    """One row per thread a tracked account touched, fastest response first."""
    rows = []
    for thread in payload.get("threads", []):
        minutes = thread.get("response_minutes")
        rows.append(
            [
                str(thread.get("thread_id", "")),
                str(thread.get("title", "")),
                str(thread.get("thread_author", "")),
                str(thread.get("created_utc", "")),
                str(thread.get("permalink", "")),
                str(thread.get("answered_by", "")),
                str(thread.get("first_reply_utc", "")),
                str(int(minutes)) if minutes is not None else "",
                str(int(thread.get("tracked_replies", 0))),
            ]
        )
    return build_csv_bytes(list(THREAD_CSV_COLUMNS), rows)
