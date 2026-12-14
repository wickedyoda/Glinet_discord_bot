"""Report what named Reddit accounts have been doing in a subreddit.

Defaults to the eight GL.iNet staff accounts the subreddit's AutoModerator
recognises, the last 30 days and r/GlInet — enough to answer "how many times did
they respond" without arguments:

    python scripts/reddit_activity.py
    python scripts/reddit_activity.py --users WillQiu,GL-Miles --days 7
    python scripts/reddit_activity.py --csv users.csv --threads-csv threads.csv

Read-only, and it uses the Arctic Shift archive rather than Reddit's API (this
host is refused by IP). The archive throttles, so a run with many accounts takes
a minute or two; the script paces itself and retries rather than reporting an
empty window as truth.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from app.reddit_activity import (  # noqa: E402
    DEFAULT_SUBREDDIT,
    DEFAULT_TRACKED_USERS,
    DEFAULT_WINDOW_DAYS,
    RedditActivityError,
    build_report,
    build_threads_csv,
    build_users_csv,
    parse_usernames,
)


def _default_users() -> list[str]:
    configured = os.getenv("REDDIT_TRACKED_USERS", "").strip()
    if configured:
        try:
            names = parse_usernames(configured)
            if names:
                return names
        except ValueError as exc:
            print(f"warning: ignoring REDDIT_TRACKED_USERS: {exc}", file=sys.stderr)
    return list(DEFAULT_TRACKED_USERS)


def _print_report(payload: dict) -> None:
    print(f"r/{payload['subreddit']} — last {payload['days']} days (since {payload['since_utc']})")
    print(f"{'username':22} {'comments':>8} {'posts':>6} {'threads':>8} {'direct':>7} {'median min':>11}")
    for user in payload["users"]:
        print(
            f"{user['username']:22} {user['comments']:>8} {user['posts']:>6} "
            f"{user['threads_engaged']:>8} {user['top_level_replies']:>7} {user['median_reply_minutes']:>11}"
        )
    totals = payload["totals"]
    print(
        f"\ntotals: {totals['comments']} comments, {totals['posts']} posts, "
        f"{totals['threads_engaged']} threads engaged, median response {totals['median_response_minutes']} min"
    )
    threads = payload.get("threads", [])
    known = [thread for thread in threads if thread.get("response_minutes") is not None]
    missing = len(threads) - len(known)
    if known:
        print("\nfastest responses:")
        for thread in known[:5]:
            title = thread["title"][:70] or "(title unavailable)"
            print(f"  {thread['response_minutes']:>5} min  u/{thread['answered_by']}  {title}")
        if len(known) > 5:
            print("\nslowest responses:")
            for thread in known[-3:]:
                title = thread["title"][:70] or "(title unavailable)"
                print(f"  {thread['response_minutes']:>5} min  u/{thread['answered_by']}  {title}")
    if missing:
        print(f"\n{missing} thread(s) had no metadata (response time left blank).")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Activity report for named Reddit accounts in a subreddit.")
    parser.add_argument("--users", default="", help="Comma-separated Reddit usernames (default: staff list or REDDIT_TRACKED_USERS).")
    parser.add_argument("--subreddit", default=DEFAULT_SUBREDDIT, help="Subreddit without r/ (default: GlInet).")
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS, help="Window in days (default: 30).")
    parser.add_argument("--csv", default="", help="Write the per-account table to this CSV path.")
    parser.add_argument("--threads-csv", default="", help="Write the per-thread table to this CSV path.")
    parser.add_argument("--json", default="", help="Write the full report payload to this JSON path.")
    args = parser.parse_args(argv)

    try:
        names = parse_usernames(args.users) if args.users.strip() else _default_users()
        payload = build_report(names, args.subreddit, args.days)
    except (ValueError, RedditActivityError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    _print_report(payload)

    if args.csv:
        path = pathlib.Path(args.csv)
        path.write_bytes(build_users_csv(payload))
        print(f"\nusers CSV: {path} ({len(payload['users'])} rows)")
    if args.threads_csv:
        path = pathlib.Path(args.threads_csv)
        path.write_bytes(build_threads_csv(payload))
        print(f"threads CSV: {path} ({len(payload['threads'])} rows)")
    if args.json:
        path = pathlib.Path(args.json)
        path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
        print(f"JSON: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
