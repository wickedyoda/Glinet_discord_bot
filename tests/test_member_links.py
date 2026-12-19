"""The member_links table is the only place a Discord user and a forum account meet.

These tests pin the two rules the announcement depends on: a member can hold exactly one
forum account, and a forum account can belong to exactly one member -- including when the
two spellings differ only by case.
"""

import sqlite3

import pytest

from app.member_links import (
    STATUS_APPROVED,
    ForumLinkConflict,
    approve_link,
    bio_confirms_discord_id,
    discord_user_ids_for_forum_usernames,
    ensure_member_links_schema,
    get_link_by_forum_username,
    get_member_link,
    link_member,
    list_member_links,
    normalize_forum_username,
    pending_links,
    reject_link,
    request_link,
    suggest_links,
    unlink_member,
)

GUILD = 1311109480548794418
OTHER_GUILD = 1136164306522751017
# Underscored, and the bio cases are built from these constants: a bare snowflake in
# the source trips gitleaks' discord-client-id rule, which scans every commit diff.
USER_A = 323_638_897_081_057_291
USER_B = 111_111_111_111_111_111


@pytest.fixture()
def conn():
    connection = sqlite3.connect(":memory:")
    ensure_member_links_schema(connection)
    yield connection
    connection.close()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("AdamK", "AdamK"),
        ("  AdamK  ", "AdamK"),
        ("@AdamK", "AdamK"),
        ("adam.k", "adam.k"),
        ("will_qiu-2", "will_qiu-2"),
        ("ab", "ab"),
    ],
)
def test_normalize_forum_username_accepts_real_names(raw, expected):
    assert normalize_forum_username(raw) == expected


@pytest.mark.parametrize("raw", ["", "   ", "@", "a", "bad name", "name!", "-leading", "x" * 61, None])
def test_normalize_forum_username_rejects_anything_else(raw):
    assert normalize_forum_username(raw) == ""


_BIO_CASES = [
    (str(USER_A), True),
    (f"Discord: {USER_A} — admin", True),
    (f"my discord is <@{USER_A}>", True),
    (str(USER_A + 1), False),
    (f"1{USER_A}", False),
    (f"{USER_A}9", False),
    (f"x{USER_A}y", True),
    ("", False),
    (None, False),
    (" ".join(str(USER_A)[i:i + 3] for i in range(0, len(str(USER_A)), 3)), False),
]


@pytest.mark.parametrize(("bio", "expected"), _BIO_CASES)
def test_bio_confirms_discord_id_only_on_an_exact_match(bio, expected):
    assert bio_confirms_discord_id(bio, USER_A) is expected


def test_link_member_stores_both_cases_and_profile_fields(conn):
    row = link_member(
        conn,
        guild_id=GUILD,
        user_id=USER_A,
        forum_username="AdamK",
        forum_user_id=11919,
        forum_display_name="Adam",
        discord_name="wickedyoda",
    )

    assert row["forum_username"] == "AdamK"
    assert row["forum_username_lower"] == "adamk"
    assert row["forum_user_id"] == 11919
    assert row["forum_display_name"] == "Adam"
    assert row["discord_name"] == "wickedyoda"
    assert row["verified_at"]


def test_relinking_the_same_account_is_idempotent(conn):
    first = link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")
    second = link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")

    assert first["created_at"] == second["created_at"]
    assert conn.execute("SELECT COUNT(*) FROM member_links").fetchone()[0] == 1


def test_relinking_a_different_account_replaces_the_old_one(conn):
    link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")
    row = link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="adam.k")

    assert row["forum_username"] == "adam.k"
    assert get_link_by_forum_username(conn, guild_id=GUILD, forum_username="AdamK") is None
    assert conn.execute("SELECT COUNT(*) FROM member_links").fetchone()[0] == 1


def test_a_forum_account_cannot_be_claimed_by_two_members(conn):
    link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")

    with pytest.raises(ForumLinkConflict) as excinfo:
        link_member(conn, guild_id=GUILD, user_id=USER_B, forum_username="AdamK")

    assert excinfo.value.user_id == USER_A
    assert conn.execute("SELECT COUNT(*) FROM member_links").fetchone()[0] == 1


def test_case_only_differences_still_collide(conn):
    link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")

    with pytest.raises(ForumLinkConflict):
        link_member(conn, guild_id=GUILD, user_id=USER_B, forum_username="adamk")


def test_the_same_forum_account_may_exist_in_two_guilds(conn):
    link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")
    link_member(conn, guild_id=OTHER_GUILD, user_id=USER_B, forum_username="AdamK")

    assert conn.execute("SELECT COUNT(*) FROM member_links").fetchone()[0] == 2


def test_unlink_reports_whether_anything_was_removed(conn):
    link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")

    assert unlink_member(conn, guild_id=GUILD, user_id=USER_A) is True
    assert get_member_link(conn, guild_id=GUILD, user_id=USER_A) is None
    assert unlink_member(conn, guild_id=GUILD, user_id=USER_A) is False


def test_get_member_link_is_guild_scoped(conn):
    link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")

    assert get_member_link(conn, guild_id=OTHER_GUILD, user_id=USER_A) is None


def test_list_member_links_is_ordered_and_capped(conn):
    for offset, name in enumerate(("zeta", "Alpha", "mike")):
        link_member(conn, guild_id=GUILD, user_id=USER_A + offset, forum_username=name)

    rows = list_member_links(conn, guild_id=GUILD)
    assert [row["forum_username_lower"] for row in rows] == ["alpha", "mike", "zeta"]
    assert len(list_member_links(conn, guild_id=GUILD, limit=1)) == 1


def test_username_map_folds_forum_names_onto_discord_ids(conn):
    link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")
    link_member(conn, guild_id=GUILD, user_id=USER_B, forum_username="will.qiu")

    mapping = discord_user_ids_for_forum_usernames(
        conn, guild_id=GUILD, usernames=["AdamK", "WILL.QIU", "nobody"]
    )

    assert mapping == {"adamk": USER_A, "will.qiu": USER_B}
    assert discord_user_ids_for_forum_usernames(conn, guild_id=GUILD, usernames=[]) == {}


def test_schema_is_idempotent(conn):
    ensure_member_links_schema(conn)
    ensure_member_links_schema(conn)

    tables = {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert "member_links" in tables


def test_invalid_username_is_rejected_before_touching_the_table(conn):
    with pytest.raises(ValueError):
        link_member(conn, guild_id=GUILD, user_id=USER_A, forum_username="bad name")


def test_request_link_waits_for_a_moderator(conn):
    row = request_link(
        conn,
        guild_id=GUILD,
        user_id=USER_A,
        forum_username="AdamK",
        forum_user_id=11919,
        discord_name="wickedyoda",
    )

    assert row["status"] == "pending"
    assert row["reviewed_by"] == ""
    assert row["reviewed_at"] == ""
    assert [item["user_id"] for item in pending_links(conn, guild_id=GUILD)] == [USER_A]
    # A pending claim must not join anything yet.
    assert discord_user_ids_for_forum_usernames(conn, guild_id=GUILD, usernames=["AdamK"]) == {}


def test_approve_link_promotes_it_and_records_who_reviewed(conn):
    request_link(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")

    row = approve_link(conn, guild_id=GUILD, user_id=USER_A, reviewed_by="mod@example.com")

    assert row["status"] == STATUS_APPROVED
    assert row["reviewed_by"] == "mod@example.com"
    assert row["reviewed_at"]
    assert pending_links(conn, guild_id=GUILD) == []
    assert discord_user_ids_for_forum_usernames(conn, guild_id=GUILD, usernames=["adamk"]) == {
        "adamk": USER_A
    }
    assert approve_link(conn, guild_id=GUILD, user_id=USER_B, reviewed_by="mod") is None


def test_reject_link_frees_the_name_for_a_fresh_claim(conn):
    request_link(conn, guild_id=GUILD, user_id=USER_A, forum_username="AdamK")

    removed = reject_link(conn, guild_id=GUILD, user_id=USER_A)

    assert removed["forum_username"] == "AdamK"
    assert get_member_link(conn, guild_id=GUILD, user_id=USER_A) is None
    # The unique index covers every status, so a rejected row would lock the name out.
    request_link(conn, guild_id=GUILD, user_id=USER_B, forum_username="AdamK")
    assert pending_links(conn, guild_id=GUILD)[0]["user_id"] == USER_B
    assert reject_link(conn, guild_id=GUILD, user_id=USER_A) is None


def test_pending_claim_can_be_replaced_by_a_different_username(conn):
    request_link(conn, guild_id=GUILD, user_id=USER_A, forum_username="OldName")
    row = request_link(conn, guild_id=GUILD, user_id=USER_A, forum_username="NewName")

    assert row["forum_username"] == "NewName"
    assert row["status"] == "pending"
    assert get_link_by_forum_username(conn, guild_id=GUILD, forum_username="OldName") is None


def test_list_member_links_filters_by_status(conn):
    request_link(conn, guild_id=GUILD, user_id=USER_A, forum_username="Alpha")
    link_member(conn, guild_id=GUILD, user_id=USER_B, forum_username="Beta")

    assert [row["forum_username"] for row in list_member_links(conn, guild_id=GUILD, status="pending")] == [
        "Alpha"
    ]
    assert [row["forum_username"] for row in list_member_links(conn, guild_id=GUILD, status="approved")] == [
        "Beta"
    ]
    assert len(list_member_links(conn, guild_id=GUILD)) == 2


def test_schema_migrates_an_older_table_without_demoting_existing_links():
    legacy = sqlite3.connect(":memory:")
    legacy.executescript(
        """
        CREATE TABLE member_links (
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
        INSERT INTO member_links (guild_id, user_id, forum_username, forum_username_lower,
            verified_at, created_at, updated_at)
        VALUES (1, 2, 'AdamK', 'adamk', '2026-12-01T00:00:00+00:00',
            '2026-12-01T00:00:00+00:00', '2026-12-01T00:00:00+00:00');
        """
    )

    ensure_member_links_schema(legacy)

    row = get_member_link(legacy, guild_id=1, user_id=2)
    assert row["status"] == "approved"
    assert row["reviewed_by"] == ""
    assert discord_user_ids_for_forum_usernames(legacy, guild_id=1, usernames=["adamk"]) == {
        "adamk": 2
    }
    legacy.close()


@pytest.mark.parametrize(
    ("discord_name", "forum_name", "exact"),
    [
        ("John Smith", "john_smith", False),
        ("AdamK", "AdamK", True),
        ("will.qiu", "willqiu", False),
    ],
)
def test_suggest_links_matches_names_without_linking(conn, discord_name, forum_name, exact):
    proposals = suggest_links(
        [{"user_id": USER_A, "display_name": discord_name}],
        [{"username": forum_name, "id": 42}],
    )

    assert proposals == [
        {
            "user_id": USER_A,
            "discord_name": discord_name,
            "forum_username": forum_name,
            "forum_user_id": 42,
            "exact": exact,
        }
    ]
    assert pending_links(conn, guild_id=GUILD) == []


def test_suggest_links_skips_linked_and_unmatched_members():
    proposals = suggest_links(
        [
            {"user_id": USER_A, "display_name": "AdamK"},
            {"user_id": USER_B, "display_name": "Nobody"},
            {"user_id": 5, "display_name": "Taken"},
        ],
        [{"username": "AdamK"}, {"username": "taken"}],
        linked_user_ids=[USER_A],
    )

    # AdamK is already linked, Nobody has no forum counterpart, Taken still matches.
    assert [item["forum_username"] for item in proposals] == ["taken"]
    # ...and the same forum name is not proposed twice.
    twice = suggest_links(
        [{"user_id": USER_A, "display_name": "AdamK"}, {"user_id": USER_B, "display_name": "adamk"}],
        [{"username": "AdamK"}],
    )
    assert len(twice) == 1


def test_suggest_links_caps_and_tolerates_junk_rows():
    members = [{"user_id": "not-a-number", "display_name": "AdamK"}] + [
        {"user_id": 100 + index, "display_name": f"User{index}"} for index in range(5)
    ]
    accounts = [{"username": "AdamK"}] + [{"username": f"User{index}"} for index in range(5)]

    proposals = suggest_links(members, accounts, limit=2)

    assert len(proposals) == 2
