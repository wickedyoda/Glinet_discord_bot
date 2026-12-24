"""Refresh and read the Reddit account count aggregates.

Examples:
    python scripts/reddit_account_stats.py --tracked
    python scripts/reddit_account_stats.py --top-scan --days 30
    python scripts/reddit_account_stats.py --account WillQiu --top 25

The top scan pages the whole r/GlInet window and can take several minutes at
Arctic Shift's request pace; tracked mode only queries the named accounts.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sqlite3
import sys

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from app.db_schema import initialize_database  # noqa: E402
from app.reddit.account_stats import (  # noqa: E402
    get_account_stats,
    get_top_accounts,
    refresh_subreddit_account_stats,
    refresh_tracked_account_stats,
)
from app.reddit.activity import (  # noqa: E402
    DEFAULT_SUBREDDIT,
    DEFAULT_TRACKED_USERS,
    DEFAULT_WINDOW_DAYS,
    RedditActivityError,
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


def _open_db(path: str) -> sqlite3.Connection:
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    initialize_database(conn, 0)
    return conn


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect Reddit account post/reply counts in SQLite.")
    parser.add_argument(
        "--db",
        default=os.path.join(os.getenv("DATA_DIR", "data"), "bot_data.db"),
        help="SQLite database path (default: DATA_DIR/bot_data.db).",
    )
    parser.add_argument("--subreddit", default=DEFAULT_SUBREDDIT, help="Subreddit without r/ (default: GlInet).")
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS, help="Window in days (default: 30).")
    parser.add_argument("--users", default="", help="Comma-separated tracked usernames (u/ accepted).")
    parser.add_argument("--tracked", action="store_true", help="Refresh the named accounts.")
    parser.add_argument(
        "--top-scan",
        action="store_true",
        help="Scan the whole subreddit window and refresh every author (expensive).",
    )
    parser.add_argument("--top", type=int, default=25, help="Show top N accounts (default: 25).")
    parser.add_argument("--account", default="", help="Show one account's stored counts.")
    parser.add_argument("--json", action="store_true", help="Print JSON instead of text.")
    args = parser.parse_args(argv)

    try:
        with _open_db(args.db) as conn:
            if args.tracked:
                names = parse_usernames(args.users) if args.users.strip() else _default_users()
                result = refresh_tracked_account_stats(conn, names, args.subreddit, args.days)
                if not args.json:
                    print(f"tracked stored: {result['stored']}")
            if args.top_scan:
                result = refresh_subreddit_account_stats(conn, args.subreddit, args.days)
                if not args.json:
                    print(f"top-scan stored: {result['stored']}")

            top_rows = get_top_accounts(conn, args.subreddit, limit=args.top)
            account_row = (
                get_account_stats(conn, args.subreddit, args.account) if args.account.strip() else None
            )

            if args.json:
                print(
                    json.dumps(
                        {"subreddit": args.subreddit, "top": top_rows, "account": account_row},
                        indent=1,
                    )
                )
                return 0

            print(f"r/{args.subreddit} — top {len(top_rows)} accounts")
            print(f"{'author':24} {'posts':>6} {'replies':>8} {'total':>7}")
            for row in top_rows:
                print(
                    f"{row['author']:24} {row['post_count']:>6} {row['reply_count']:>8} "
                    f"{row['total_count']:>7}"
                )
            if args.account.strip():
                if account_row is None:
                    print(f"\nno stored row for u/{args.account}")
                else:
                    print(
                        f"\nu/{account_row['author']}: {account_row['post_count']} posts, "
                        f"{account_row['reply_count']} replies, collected {account_row['collected_at']}"
                    )
    except (ValueError, sqlite3.Error, RedditActivityError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
