"""The audit mirror must not repeat what a dedicated handler already posted.

Each covered action used to appear twice in the log channel — once as a
"Server Event" from the gateway handler and once as an "Audit" line from the
mirror. The mirror is also scoped to the entry's own guild.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot import AUDIT_MIRROR_DEDICATED_ACTIONS, audit_action_has_dedicated_handler  # noqa: E402


class FakeAction:
    def __init__(self, name: str):
        self.name = name


def test_actions_with_dedicated_handlers_are_skipped():
    for name in ("invite_create", "channel_create", "role_create"):
        assert audit_action_has_dedicated_handler(FakeAction(name)), name


def test_uncovered_actions_still_mirror():
    # message_delete stays mirrored: the gateway handler depends on the message
    # cache, so an uncached delete would otherwise leave no log at all.
    for name in ("member_ban", "webhook_update", "guild_update", "message_delete"):
        assert not audit_action_has_dedicated_handler(FakeAction(name)), name


def test_the_skip_list_matches_the_dedicated_handlers():
    assert AUDIT_MIRROR_DEDICATED_ACTIONS == {
        "invite_create",
        "channel_create",
        "role_create",
    }


def test_action_name_matching_is_case_insensitive():
    assert audit_action_has_dedicated_handler("INVITE_CREATE")
    assert audit_action_has_dedicated_handler(None) is False
