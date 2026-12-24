from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.web_members import (  # noqa: E402
    process_member_action_submission,
    render_member_history_card,
    render_members_body,
)


def _payload():
    return {
        "ok": True,
        "members": [
            {
                "id": "123",
                "display_name": "Example",
                "account_name": "example",
                "joined_at_label": "2026-01-01",
                "roles_label": "Member",
            }
        ],
        "page": 1,
        "total_count": 1,
        "page_size": 50,
        "total_pages": 1,
        "start_index": 1,
        "end_index": 1,
    }


def test_members_page_renders_web_moderation_actions():
    html = render_members_body(
        guild_name="Example Guild",
        members_payload=_payload(),
        role_options=[],
        catalog_error="",
        current_query="",
        current_role_id="",
    )

    for action in ("warn", "note", "clearwarnings", "softban", "unban"):
        assert f"value='{action}'" in html, action
    assert "Unban a user" in html
    assert "history_member_id=123" in html


def test_member_history_card_renders_warnings_notes_and_actions():
    html = render_member_history_card(
        {
            "ok": True,
            "history": {
                "active_warnings": 1,
                "warnings": [
                    {
                        "case_id": 7,
                        "created_at": "2026-01-02T03:04:05+00:00",
                        "reason": "Rule reminder",
                        "cleared_at": "",
                    }
                ],
                "notes": [
                    {
                        "id": 2,
                        "created_at": "2026-01-03T03:04:05+00:00",
                        "note": "Talked to member",
                        "author": "moderator",
                    }
                ],
                "actions": [
                    {
                        "created_at": "2026-01-04T03:04:05+00:00",
                        "action": "warn",
                        "reason": "Rule reminder",
                        "moderator": "moderator",
                    }
                ],
            },
        },
        "123",
    )

    assert "Member History — 123" in html
    assert "#7" in html
    assert "Rule reminder" in html
    assert "Talked to member" in html


def test_process_member_action_submission_forwards_warn_payload():
    captured = {}

    def manage(payload, actor_email, guild_id):
        captured.update(payload=payload, actor_email=actor_email, guild_id=guild_id)
        return {"ok": True, "message": "Warning recorded."}

    form = {
        "action": "warn",
        "member_id": "123",
        "reason": "Rule reminder",
    }
    response, messages = process_member_action_submission(
        form=form,
        on_manage_member=manage,
        actor_email="mod@example.com",
        selected_guild_id="456",
    )

    assert response and response["ok"] is True
    assert captured["payload"]["action"] == "warn"
    assert captured["payload"]["member_id"] == "123"
    assert captured["payload"]["reason"] == "Rule reminder"
    assert messages == [("Warning recorded.", "success")]
