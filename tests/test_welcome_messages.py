import asyncio
import random
from datetime import UTC, datetime

import discord

from app import welcome_messages
from app.welcome_messages import (
    DEFAULT_WELCOME_CHANNEL_MESSAGES,
    build_welcome_message,
    resolve_welcome_channel_messages,
    select_welcome_channel_message,
    send_configured_welcome_messages,
    split_welcome_channel_messages,
)


class _Logger:
    def __init__(self):
        self.warnings = []
        self.exceptions = []
        self.infos = []

    def warning(self, message, *args):
        self.warnings.append(message % args if args else message)

    def exception(self, message, *args):
        self.exceptions.append(message % args if args else message)

    def info(self, message, *args):
        self.infos.append(message % args if args else message)


class _FakeGuild:
    def __init__(self, guild_id=42, name="Test Guild", member_count=7):
        self.id = guild_id
        self.name = name
        self.member_count = member_count
        self.channels = {}

    def get_channel(self, channel_id):
        return self.channels.get(channel_id)


class _FakeChannel:
    def __init__(self):
        self.sent = []

    async def send(self, content, file=None):
        self.sent.append(content)


class _FakeMember:
    def __init__(self, guild):
        self.id = 1234
        self.guild = guild
        self.mention = "@alice"
        self.name = "alice"
        self.display_name = "Alice"
        self.created_at = datetime(2025, 1, 1, tzinfo=UTC)
        self.dms = []

    async def send(self, content, file=None):
        self.dms.append(content)


def _base_settings(**overrides):
    settings = {
        "welcome_channel_id": 0,
        "welcome_channel_message": "",
        "welcome_channel_messages": "",
        "welcome_dm_enabled": 0,
        "welcome_dm_message": "",
        "welcome_channel_image_enabled": 0,
        "welcome_dm_image_enabled": 0,
        "welcome_image_filename": "",
        "welcome_image_base64": "",
    }
    settings.update(overrides)
    return settings


def _sample_mapping():
    return {
        "member_mention": "@alice",
        "member_name": "alice",
        "display_name": "Alice",
        "guild_name": "Test Guild",
        "member_count": "7",
        "account_created_at": "<t:1735689600:f>",
    }


class _ReverseRng:
    def shuffle(self, items):
        items.reverse()

    def randrange(self, start, stop):
        return start


def test_split_welcome_channel_messages_skips_blank_lines():
    assert split_welcome_channel_messages(" One \n\n  Two  \r\n") == ["One", "Two"]
    assert split_welcome_channel_messages("") == []
    assert split_welcome_channel_messages(None) == []


def test_resolve_prefers_rotation_list_then_legacy_then_defaults():
    configured = _base_settings(
        welcome_channel_messages="First\nSecond",
        welcome_channel_message="Legacy single",
    )
    assert resolve_welcome_channel_messages(configured) == ["First", "Second"]

    legacy_only = _base_settings(welcome_channel_message="Legacy single")
    assert resolve_welcome_channel_messages(legacy_only) == ["Legacy single"]

    assert resolve_welcome_channel_messages(_base_settings()) == list(DEFAULT_WELCOME_CHANNEL_MESSAGES)


def test_default_channel_series_is_safe_and_fully_formattable():
    mapping = _sample_mapping()
    assert len(DEFAULT_WELCOME_CHANNEL_MESSAGES) >= 10
    for template in DEFAULT_WELCOME_CHANNEL_MESSAGES:
        assert len(template) <= 2000
        rendered = template.format(**mapping)
        assert "{" not in rendered and "}" not in rendered
        assert "@alice" in rendered


def test_build_welcome_message_replaces_placeholders_and_keeps_unknown_braces():
    guild = _FakeGuild()
    member = _FakeMember(guild)
    logger = _Logger()

    rendered = build_welcome_message(
        "Hi {member_mention} in {guild_name} — {not_a_placeholder}",
        member,
        default_template="fallback",
        logger=logger,
    )

    assert rendered == "Hi @alice in Test Guild — {not_a_placeholder}"
    assert logger.warnings == []


def test_build_welcome_message_uses_default_for_blank_template():
    guild = _FakeGuild()
    member = _FakeMember(guild)
    rendered = build_welcome_message("   ", member, default_template="Welcome {member_mention}", logger=_Logger())
    assert rendered == "Welcome @alice"


def test_single_message_returns_without_touching_rotation_state():
    calls = []
    selected = select_welcome_channel_message(
        _base_settings(welcome_channel_message="Only one"),
        load_rotation_state=lambda: calls.append("load"),
        save_rotation_state=lambda state: calls.append("save"),
    )
    assert selected == "Only one"
    assert calls == []


def test_rotation_uses_every_message_once_per_shuffled_cycle():
    settings = _base_settings(welcome_channel_messages="A\nB\nC\nD")
    state = {}
    rng = random.Random(5)
    picked = [
        select_welcome_channel_message(
            settings,
            load_rotation_state=lambda: state,
            save_rotation_state=state.update,
            rng=rng,
        )
        for _ in range(8)
    ]
    first_cycle, second_cycle = picked[:4], picked[4:]
    assert sorted(first_cycle) == ["A", "B", "C", "D"]
    assert sorted(second_cycle) == ["A", "B", "C", "D"]
    assert first_cycle[-1] != second_cycle[0]
    assert state["queue"] == []


def test_rotation_reshuffle_is_shuffled_and_persisted():
    settings = _base_settings(welcome_channel_messages="1\n2\n3\n4")
    state = {}
    picked = select_welcome_channel_message(
        settings,
        load_rotation_state=lambda: state,
        save_rotation_state=state.update,
        rng=_ReverseRng(),
    )
    assert picked == "4"
    assert state["queue"] == [2, 1, 0]


def test_rotation_reshuffles_when_previous_cycle_ends():
    settings = _base_settings(welcome_channel_messages="A\nB")
    state = {}

    def pick():
        return select_welcome_channel_message(
            settings,
            load_rotation_state=lambda: state,
            save_rotation_state=state.update,
            rng=_ReverseRng(),
        )

    assert pick() == "B"
    assert pick() == "A"
    assert pick() == "B"


def test_rotation_ignores_stale_or_corrupt_state():
    settings = _base_settings(welcome_channel_messages="A\nB\nC")
    state = {"signature": "stale", "queue": [99, -1], "last": 0}

    selected = select_welcome_channel_message(
        settings,
        load_rotation_state=lambda: state,
        save_rotation_state=state.update,
        rng=_ReverseRng(),
    )

    assert selected in {"A", "B", "C"}
    assert state["signature"] != "stale"
    assert sorted(state["queue"] + [state["last"]]) == [0, 1, 2]


def test_rotation_survives_state_storage_errors():
    settings = _base_settings(welcome_channel_messages="A\nB")
    logger = _Logger()

    def broken_save(state):
        raise RuntimeError("db unavailable")

    selected = select_welcome_channel_message(
        settings,
        load_rotation_state=lambda: None,
        save_rotation_state=broken_save,
        rng=_ReverseRng(),
        logger=logger,
    )
    assert selected in {"A", "B"}
    assert logger.exceptions


def test_send_configured_welcome_messages_rotates_channel_and_keeps_dm_single(monkeypatch):
    guild = _FakeGuild()
    channel = _FakeChannel()
    guild.channels[777] = channel
    member = _FakeMember(guild)
    monkeypatch.setattr(discord, "TextChannel", _FakeChannel)
    settings = _base_settings(
        welcome_channel_id=777,
        welcome_channel_messages="First {member_mention}\nSecond {member_mention}",
        welcome_channel_message="Unused legacy",
        welcome_dm_enabled=1,
        welcome_dm_message="DM for {member_name}",
    )
    state = {}

    for _ in range(2):
        asyncio.run(
            send_configured_welcome_messages(
                member,
                load_guild_settings=lambda guild_id: settings,
                logger=_Logger(),
                load_rotation_state=lambda: state,
                save_rotation_state=state.update,
                rng=_ReverseRng(),
            )
        )

    assert channel.sent == ["Second @alice", "First @alice"]
    assert member.dms == ["DM for alice", "DM for alice"]
    assert state["queue"] == []
    assert state["last"] == 0


def test_send_configured_welcome_messages_uses_default_series_when_nothing_is_configured(monkeypatch):
    guild = _FakeGuild()
    channel = _FakeChannel()
    guild.channels[777] = channel
    member = _FakeMember(guild)
    monkeypatch.setattr(discord, "TextChannel", _FakeChannel)
    settings = _base_settings(welcome_channel_id=777)
    state = {}

    asyncio.run(
        send_configured_welcome_messages(
            member,
            load_guild_settings=lambda guild_id: settings,
            logger=_Logger(),
            load_rotation_state=lambda: state,
            save_rotation_state=state.update,
            rng=random.Random(11),
        )
    )

    assert len(channel.sent) == 1
    rendered_defaults = [
        template.replace("{member_mention}", "@alice").replace("{guild_name}", "Test Guild").replace("{member_count}", "7")
        for template in DEFAULT_WELCOME_CHANNEL_MESSAGES
    ]
    assert channel.sent[0] in rendered_defaults
    assert len(state["queue"]) == len(DEFAULT_WELCOME_CHANNEL_MESSAGES) - 1


def test_module_exports_default_channel_message_for_backwards_compat():
    assert welcome_messages.DEFAULT_WELCOME_CHANNEL_MESSAGE == "Welcome to {guild_name}, {member_mention}."
