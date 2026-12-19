"""Bulk-map Discord members to forum accounts from a CSV file.

Daily approvals are one at a time — `/link approve` in Discord or the panel queue. This
is the other half: the first pass over existing staff and long-standing members, where
somebody already knows the mapping and typing it eighty-five times helps nobody.

The file has two columns, `discord_id,forum_username`; a header row is optional. Rows
are all-or-nothing per line: one bad line is reported and skipped, it does not stop the
run. Dry-run is the default — pass `--apply` to write.

    python scripts/member_links_bulk.py --csv links.csv --guild-id 1311109480548794418
    python scripts/member_links_bulk.py --csv links.csv --guild-id 1311… --apply

Verification of each forum account is on by default and needs `FORUM_API_KEY`; with
`--no-verify` the script trusts the file (useful when the forum is unreachable), and it
says so in the summary so nobody mistakes trust for proof.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import pathlib
import sqlite3
import sys
import urllib.error
import urllib.parse
import urllib.request

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from app.member_links import (  # noqa: E402
    STATUS_APPROVED,
    ForumLinkConflict,
    ensure_member_links_schema,
    get_link_by_forum_username,
    get_member_link,
    link_member,
    normalize_forum_username,
)

DEFAULT_DB = pathlib.Path(os.getenv("DATA_DIR", "data")) / "bot_data.db"
DEFAULT_FORUM = "https://forum.gl-inet.com"
REVIEWER = "bulk import"


def _read_rows(path: pathlib.Path):
    with path.open(newline="", encoding="utf-8-sig") as handle:
        for line_number, row in enumerate(csv.reader(handle), start=1):
            cells = [cell.strip() for cell in row if cell.strip()]
            if not cells:
                continue
            if len(cells) < 2:
                yield line_number, "", "", "expected two columns: discord_id,forum_username"
                continue
            user_id_text, username_text = cells[0], cells[1]
            if line_number == 1 and not user_id_text.isdigit():
                continue  # header row
            yield line_number, user_id_text, username_text, ""


def _fetch_forum_profile(base_url: str, username: str, api_key: str, timeout: int = 15):
    """Return the canonical username, or raise ValueError with the reason."""
    url = f"{base_url.rstrip('/')}/u/{urllib.parse.quote(username, safe='')}.json"
    headers = {"User-Agent": "GLiNetDiscordBot/1.0 (+bulk link import)"}
    if api_key:
        headers["Api-Key"] = api_key
        headers["Api-Username"] = "system"
    request = urllib.request.Request(url, headers=headers)
    if not url.startswith("https://"):
        raise ValueError(f"refusing non-HTTPS forum URL: {url}")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # nosec B310
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            raise ValueError(f"no forum account named {username}") from exc
        raise ValueError(f"forum returned HTTP {exc.code}") from exc
    user = (payload or {}).get("user") or {}
    canonical = str(user.get("username") or "").strip()
    if not canonical:
        raise ValueError(f"forum response for {username} had no user object")
    return canonical, user.get("id")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Bulk-map Discord members to forum accounts.")
    parser.add_argument("--csv", required=True, type=pathlib.Path, help="discord_id,forum_username")
    parser.add_argument("--guild-id", required=True, type=int, help="Discord server ID")
    parser.add_argument("--db", type=pathlib.Path, default=DEFAULT_DB, help=f"bot database (default {DEFAULT_DB})")
    parser.add_argument("--forum-base", default=os.getenv("FORUM_BASE_URL", DEFAULT_FORUM))
    parser.add_argument("--apply", action="store_true", help="write the links (default: dry run)")
    parser.add_argument("--no-verify", action="store_true", help="do not check each account on the forum")
    args = parser.parse_args(argv)

    if not args.csv.exists():
        print(f"error: {args.csv} does not exist", file=sys.stderr)
        return 2
    if not args.db.exists():
        print(f"error: {args.db} does not exist", file=sys.stderr)
        return 2

    api_key = os.getenv("FORUM_API_KEY", "")
    if not args.no_verify and not api_key:
        print("note: FORUM_API_KEY is not set; lookups will be anonymous", file=sys.stderr)

    conn = sqlite3.connect(args.db)
    conn.row_factory = sqlite3.Row
    ensure_member_links_schema(conn)

    applied: list[str] = []
    unchanged: list[str] = []
    conflicts: list[str] = []
    problems: list[str] = []
    # Names claimed earlier in this same file, so a dry run predicts the conflict the
    # apply run would hit instead of promising two links to one forum account.
    claimed: dict[str, int] = {}

    for line_number, user_id_text, username_text, row_error in _read_rows(args.csv):
        where = f"line {line_number}"
        if row_error:
            problems.append(f"{where}: {row_error}")
            continue
        if not user_id_text.isdigit():
            problems.append(f"{where}: discord id {user_id_text!r} is not numeric")
            continue
        user_id = int(user_id_text)
        username = normalize_forum_username(username_text)
        if not username:
            problems.append(f"{where}: {username_text!r} is not a forum username")
            continue

        canonical = username
        forum_user_id = None
        if not args.no_verify:
            try:
                canonical, forum_user_id = _fetch_forum_profile(args.forum_base, username, api_key)
            except ValueError as exc:
                problems.append(f"{where}: {exc}")
                continue
            except Exception as exc:  # noqa: BLE001 - reported, not raised
                problems.append(f"{where}: forum lookup failed ({exc.__class__.__name__})")
                continue

        existing = get_member_link(conn, guild_id=args.guild_id, user_id=user_id)
        if existing and str(existing["forum_username_lower"]) == canonical.lower():
            unchanged.append(f"{user_id} = {canonical}")
            continue

        earlier = claimed.get(canonical.lower())
        if earlier is not None and earlier != user_id:
            conflicts.append(f"{canonical} appears twice in the file ({earlier} and {user_id})")
            continue
        claimed[canonical.lower()] = user_id

        owner = get_link_by_forum_username(conn, guild_id=args.guild_id, forum_username=canonical)
        if owner is not None and int(owner["user_id"]) != user_id:
            conflicts.append(f"{canonical} already belongs to {owner['user_id']}")
            continue

        if not args.apply:
            applied.append(f"{user_id} = {canonical} (dry run)")
            continue

        try:
            link_member(
                conn,
                guild_id=args.guild_id,
                user_id=user_id,
                forum_username=canonical,
                forum_user_id=forum_user_id,
                discord_name="",
                status=STATUS_APPROVED,
                reviewed_by=REVIEWER,
            )
        except ForumLinkConflict as exc:
            conflicts.append(f"{exc.forum_username} already belongs to {exc.user_id}")
            continue
        applied.append(f"{user_id} = {canonical}")

    if args.apply:
        conn.commit()
    conn.close()

    print(f"applied: {len(applied)} | unchanged: {len(unchanged)} | "
          f"conflicts: {len(conflicts)} | problems: {len(problems)}")
    for label, items in (("applied", applied), ("unchanged", unchanged),
                         ("conflict", conflicts), ("problem", problems)):
        for item in items:
            print(f"  {label:9} {item}")
    if not args.apply:
        print("\ndry run: nothing written. Re-run with --apply to store these links.")
    if args.no_verify:
        print("note: forum verification was off — usernames were taken from the file unchecked.")
    return 1 if (conflicts or problems) else 0


if __name__ == "__main__":
    raise SystemExit(main())
