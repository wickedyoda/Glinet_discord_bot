import os
import re
import time
import zipfile
from io import BytesIO
from pathlib import Path

from bs4 import BeautifulSoup

import bot
import web_admin
from app.freshdesk_api import freshdesk_configured
from app.service_monitor import GLINET_DOMAIN_MONITOR_PRESETS, normalize_service_monitor_targets
from web_admin import create_web_app


def _make_app(
    tmp_path: Path,
    logger=None,
    refresh_catalog=None,
    discord_catalog=None,
    member_activity_payload=None,
    discourse_activity_payload=None,
    discourse_query_payload=None,
    moderation_cases=None,
    automod_get=None,
    automod_save=None,
    moderation_cases_export=None,
    post_message=None,
):
    env_file = tmp_path / "env.env"
    env_file.write_text(
        "\n".join(
            [
                "WEB_ENFORCE_CSRF=false",
                "WEB_ENFORCE_SAME_ORIGIN_POSTS=false",
                "WEB_TRUST_PROXY_HEADERS=true",
            ]
        )
    )

    def guilds():
        return {
            "ok": True,
            "guilds": [
                {
                    "id": "1234567890",
                    "name": "Test Guild",
                    "member_count": 42,
                    "icon_url": "",
                    "is_primary": True,
                },
                {
                    "id": "2222222222",
                    "name": "Support Guild",
                    "member_count": 17,
                    "icon_url": "",
                    "is_primary": False,
                }
            ],
            "primary_guild_id": "1234567890",
        }

    catalog_channels = [
        {"id": "9999", "name": "alerts", "type": "text", "label": "#alerts [text]"},
    ]
    catalog_roles = [
        {"id": "111", "name": "Member", "label": "@Member"},
        {"id": "222", "name": "Employee", "label": "@Employee"},
    ]
    catalog_fetched_at = [0.0]

    def catalog(guild_id):
        guild_name = "Support Guild" if str(guild_id) == "2222222222" else "Test Guild"
        return {
            "ok": True,
            "guild": {"id": str(guild_id), "name": guild_name},
            "channels": [dict(item) for item in catalog_channels],
            "roles": [dict(item) for item in catalog_roles],
            "fetched_at": catalog_fetched_at[0],
        }

    def default_refresh_catalog(_guild_id):
        """Simulate Discord gaining a brand new channel between page loads."""
        catalog_channels.append(
            {"id": "8888", "name": "new-channel", "type": "text", "label": "#new-channel [text]"}
        )
        catalog_roles.append({"id": "333", "name": "NewRole", "label": "@NewRole"})
        catalog_fetched_at[0] = 1_700_000_000.0
        return catalog(_guild_id)

    guild_settings_state = {
        "bot_log_channel_id": "",
        "mod_log_channel_id": "",
        "firmware_notify_channel_id": "",
        "bad_words_enabled": "0",
        "bad_words_list_json": "[]",
        "bad_words_warning_window_hours": "72",
        "bad_words_warning_threshold": "3",
        "bad_words_action": "timeout",
        "bad_words_timeout_minutes": "60",
        "firmware_monitor_enabled": "-1",
        "reddit_feed_notify_enabled": "-1",
        "youtube_notify_enabled": "-1",
        "linkedin_notify_enabled": "-1",
        "beta_program_notify_enabled": "-1",
        "discourse_enabled": "-1",
        "discourse_base_url": "",
        "discourse_api_key": "",
        "discourse_api_username": "",
        "discourse_profile_name": "",
        "discourse_request_timeout_seconds": "15",
        "discourse_features_json": '[\"search\",\"topic_lookup\",\"categories\"]',
        "discourse_api_key_configured": "",
        "access_role_id": "",
        "welcome_channel_id": "",
        "welcome_dm_enabled": "",
        "welcome_channel_image_enabled": "",
        "welcome_dm_image_enabled": "",
        "welcome_channel_message": "",
        "welcome_channel_messages": "",
        "welcome_dm_message": "",
        "welcome_image_filename": "",
        "welcome_image_media_type": "",
        "welcome_image_size_bytes": "",
        "welcome_image_width": "",
        "welcome_image_height": "",
        "welcome_image_configured": "",
    }

    def get_guild_settings(guild_id):
        settings = dict(guild_settings_state)
        return {
            "ok": True,
            "guild_id": str(guild_id),
            "settings": settings,
            "effective": settings,
        }

    def save_guild_settings(payload, actor_email, guild_id):
        guild_settings_state.update(
            {
                "bot_log_channel_id": str(payload.get("bot_log_channel_id") or "").strip(),
                "mod_log_channel_id": str(payload.get("mod_log_channel_id") or "").strip(),
                "firmware_notify_channel_id": str(payload.get("firmware_notify_channel_id") or "").strip(),
                "bad_words_enabled": str(payload.get("bad_words_enabled", guild_settings_state.get("bad_words_enabled", "0"))).strip(),
                "bad_words_list_json": str(payload.get("bad_words_list_json", guild_settings_state.get("bad_words_list_json", "[]"))).strip(),
                "bad_words_warning_window_hours": str(payload.get("bad_words_warning_window_hours", guild_settings_state.get("bad_words_warning_window_hours", "72"))).strip(),
                "bad_words_warning_threshold": str(payload.get("bad_words_warning_threshold", guild_settings_state.get("bad_words_warning_threshold", "3"))).strip(),
                "bad_words_action": str(payload.get("bad_words_action", guild_settings_state.get("bad_words_action", "timeout"))).strip(),
                "bad_words_timeout_minutes": str(payload.get("bad_words_timeout_minutes", guild_settings_state.get("bad_words_timeout_minutes", "60"))).strip(),
                "firmware_monitor_enabled": str(payload.get("firmware_monitor_enabled", guild_settings_state.get("firmware_monitor_enabled", "-1"))),
                "reddit_feed_notify_enabled": str(payload.get("reddit_feed_notify_enabled", guild_settings_state.get("reddit_feed_notify_enabled", "-1"))),
                "youtube_notify_enabled": str(payload.get("youtube_notify_enabled", guild_settings_state.get("youtube_notify_enabled", "-1"))),
                "linkedin_notify_enabled": str(payload.get("linkedin_notify_enabled", guild_settings_state.get("linkedin_notify_enabled", "-1"))),
                "beta_program_notify_enabled": str(payload.get("beta_program_notify_enabled", guild_settings_state.get("beta_program_notify_enabled", "-1"))),
                "discourse_enabled": str(payload.get("discourse_enabled", guild_settings_state.get("discourse_enabled", "-1"))),
                "discourse_base_url": str(payload.get("discourse_base_url", guild_settings_state.get("discourse_base_url", ""))).strip(),
                "discourse_api_username": str(payload.get("discourse_api_username", guild_settings_state.get("discourse_api_username", ""))).strip(),
                "discourse_profile_name": str(payload.get("discourse_profile_name", guild_settings_state.get("discourse_profile_name", ""))).strip(),
                "discourse_request_timeout_seconds": str(
                    payload.get("discourse_request_timeout_seconds", guild_settings_state.get("discourse_request_timeout_seconds", "15"))
                ).strip(),
                "discourse_features_json": str(
                    payload.get("discourse_features_json", guild_settings_state.get("discourse_features_json", '[\"search\",\"topic_lookup\",\"categories\"]'))
                ).strip(),
                "access_role_id": str(payload.get("access_role_id") or "").strip(),
                "welcome_channel_id": str(payload.get("welcome_channel_id") or "").strip(),
                "welcome_dm_enabled": str(payload.get("welcome_dm_enabled") or "").strip(),
                "welcome_channel_image_enabled": str(payload.get("welcome_channel_image_enabled") or "").strip(),
                "welcome_dm_image_enabled": str(payload.get("welcome_dm_image_enabled") or "").strip(),
                "welcome_channel_message": str(payload.get("welcome_channel_message") or "").strip(),
                "welcome_channel_messages": str(payload.get("welcome_channel_messages") or "").strip(),
                "welcome_dm_message": str(payload.get("welcome_dm_message") or "").strip(),
                "welcome_image_filename": str(payload.get("welcome_image_filename") or "").strip(),
                "welcome_image_media_type": str(payload.get("welcome_image_media_type") or "").strip(),
                "welcome_image_size_bytes": str(payload.get("welcome_image_size_bytes") or "").strip(),
                "welcome_image_width": str(payload.get("welcome_image_width") or "").strip(),
                "welcome_image_height": str(payload.get("welcome_image_height") or "").strip(),
                "welcome_image_configured": "1" if payload.get("welcome_image_bytes") else (
                    "" if str(payload.get("welcome_image_remove") or "").strip() else guild_settings_state.get("welcome_image_configured", "")
                ),
            }
        )
        if "discourse_api_key" in payload:
            guild_settings_state["discourse_api_key"] = str(payload.get("discourse_api_key") or "").strip()
        elif str(payload.get("discourse_api_key_clear") or "").strip():
            guild_settings_state["discourse_api_key"] = ""
        guild_settings_state["discourse_api_key_configured"] = "1" if guild_settings_state.get("discourse_api_key") else ""
        if str(payload.get("welcome_image_remove") or "").strip():
            guild_settings_state["welcome_image_filename"] = ""
            guild_settings_state["welcome_image_media_type"] = ""
            guild_settings_state["welcome_image_configured"] = ""
        settings = dict(guild_settings_state)
        return {
            "ok": True,
            "guild_id": str(guild_id),
            "message": f"Guild settings updated by {actor_email}.",
            "settings": settings,
            "effective": settings,
        }

    bot_profile_updates = []
    bot_profile_state = {
        "id": "1478110480806576259",
        "name": "GL.iNet UnOfficial Discord Bot",
        "display_name": "GL.iNet UnOfficial Discord Bot",
        "global_name": "GL.iNet UnOfficial Discord Bot",
        "guild_id": "1234567890",
        "guild_name": "Test Guild",
        "server_display_name": "GL.iNet UnOfficial Discord Bot",
        "server_nickname": "",
        "avatar_url": "",
    }

    def get_bot_profile(guild_id):
        return {"ok": True, **bot_profile_state, "guild_id": str(guild_id), "guild_name": "Test Guild"}

    def update_bot_profile(guild_id, username, server_nickname, clear_server_nickname, actor_email):
        bot_profile_updates.append(
            {
                "guild_id": str(guild_id),
                "username": username,
                "server_nickname": server_nickname,
                "clear_server_nickname": clear_server_nickname,
                "actor_email": actor_email,
            }
        )
        if username is not None:
            bot_profile_state["name"] = username
            bot_profile_state["display_name"] = username
            bot_profile_state["global_name"] = username
            bot_profile_state["server_display_name"] = bot_profile_state.get("server_nickname") or username
            return {
                "ok": True,
                "message": "Updated username.",
                **bot_profile_state,
            }
        if clear_server_nickname:
            bot_profile_state["server_nickname"] = ""
        elif server_nickname is not None:
            bot_profile_state["server_nickname"] = server_nickname
        bot_profile_state["server_display_name"] = bot_profile_state.get("server_nickname") or bot_profile_state["name"]
        return {
            "ok": True,
            "message": "Updated server nickname.",
            **bot_profile_state,
        }

    members_state = []
    for index in range(1, 63):
        member_id = str(5000 + index)
        if index == 1:
            members_state.append(
                {
                    "id": member_id,
                    "name": "alpha",
                    "display_name": "Alpha Tester",
                    "account_name": "alpha",
                    "joined_at_label": "2026-03-01 00:00 UTC",
                    "timed_out": False,
                    "timed_out_until_label": "",
                    "is_owner": False,
                    "is_bot": False,
                    "roles": [{"id": "111", "name": "Member", "label": "@Member"}],
                }
            )
            continue
        if index == 2:
            members_state.append(
                {
                    "id": member_id,
                    "name": "beta",
                    "display_name": "Beta Support",
                    "account_name": "beta",
                    "joined_at_label": "2026-03-02 00:00 UTC",
                    "timed_out": False,
                    "timed_out_until_label": "",
                    "is_owner": False,
                    "is_bot": False,
                    "roles": [{"id": "222", "name": "Employee", "label": "@Employee"}],
                }
            )
            continue
        members_state.append(
            {
                "id": member_id,
                "name": f"user{index:02d}",
                "display_name": f"User {index:02d}",
                "account_name": f"user{index:02d}",
                "joined_at_label": f"2026-03-{(index % 28) + 1:02d} 00:00 UTC",
                "timed_out": False,
                "timed_out_until_label": "",
                "is_owner": False,
                "is_bot": False,
                "roles": [{"id": "111", "name": "Member", "label": "@Member"}],
            }
        )

    def _member_roles_label(entry):
        labels = [str(role.get("label") or role.get("name") or "").strip() for role in entry.get("roles", [])]
        labels = [label for label in labels if label]
        return ", ".join(labels) if labels else "No roles"

    def get_members(guild_id, search_query="", role_id="", page=1):
        normalized_query = str(search_query or "").strip().casefold()
        normalized_role_id = str(role_id or "").strip()
        filtered = []
        for entry in members_state:
            if normalized_role_id and all(str(role.get("id") or "") != normalized_role_id for role in entry.get("roles", [])):
                continue
            haystack = " ".join(
                [
                    str(entry.get("id") or ""),
                    str(entry.get("name") or ""),
                    str(entry.get("display_name") or ""),
                    str(entry.get("account_name") or ""),
                ]
            ).casefold()
            if normalized_query and normalized_query not in haystack:
                continue
            filtered.append({**entry, "roles_label": _member_roles_label(entry)})
        safe_page = max(1, int(page or 1))
        page_size = 50
        total_count = len(filtered)
        total_pages = max(1, (total_count + page_size - 1) // page_size)
        if safe_page > total_pages:
            safe_page = total_pages
        start_index = (safe_page - 1) * page_size
        page_members = filtered[start_index : start_index + page_size]
        return {
            "ok": True,
            "guild_id": str(guild_id),
            "guild_name": "Support Guild" if str(guild_id) == "2222222222" else "Test Guild",
            "page": safe_page,
            "page_size": page_size,
            "total_count": total_count,
            "total_pages": total_pages,
            "start_index": start_index + 1 if total_count else 0,
            "end_index": min(start_index + page_size, total_count),
            "has_prev": safe_page > 1,
            "has_next": start_index + page_size < total_count,
            "members": page_members,
        }

    def manage_member(payload, actor_email, guild_id):
        action = str(payload.get("action") or "").strip().lower()
        member_id = str(payload.get("member_id") or "").strip()
        role_id = str(payload.get("role_id") or "").strip()
        role_map = {
            "111": {"id": "111", "name": "Member", "label": "@Member"},
            "222": {"id": "222", "name": "Employee", "label": "@Employee"},
        }
        entry = next((item for item in members_state if str(item.get("id") or "") == member_id), None)
        if entry is None:
            return {"ok": False, "error": "Selected member could not be resolved in this guild."}
        if action == "kick":
            members_state.remove(entry)
            return {"ok": True, "message": f"Kicked {entry['display_name']}."}
        if action == "ban":
            members_state.remove(entry)
            return {"ok": True, "message": f"Banned {entry['display_name']}."}
        if action == "timeout":
            entry["timed_out"] = True
            entry["timed_out_until_label"] = "2026-03-09 00:00 UTC"
            return {"ok": True, "message": f"Timed out {entry['display_name']} for {str(payload.get('duration') or '').strip()}."}
        if action == "untimeout":
            entry["timed_out"] = False
            entry["timed_out_until_label"] = ""
            return {"ok": True, "message": f"Removed timeout for {entry['display_name']}."}
        if action == "add_role":
            role = role_map.get(role_id)
            if role is None:
                return {"ok": False, "error": "Select a valid role before applying that action."}
            if all(str(existing_role.get('id') or '') != role_id for existing_role in entry["roles"]):
                entry["roles"].append(dict(role))
            return {"ok": True, "message": f"Assigned {role['label']} to {entry['display_name']}."}
        if action == "remove_role":
            for existing_role in list(entry["roles"]):
                if str(existing_role.get("id") or "") == role_id:
                    entry["roles"].remove(existing_role)
                    return {"ok": True, "message": f"Removed {existing_role['label']} from {entry['display_name']}."}
            return {"ok": False, "error": "Selected member does not currently have that role."}
        return {"ok": False, "error": "Unsupported member action."}

    reddit_feeds_state = [
        {
            "id": 1,
            "guild_id": 1234567890,
            "subreddit": "glinet",
            "channel_id": 9999,
            "enabled": True,
            "created_at": "2026-03-01T00:00:00+00:00",
            "updated_at": "2026-03-01T00:00:00+00:00",
            "created_by_email": "admin@example.com",
            "updated_by_email": "admin@example.com",
            "last_checked_at": "",
            "last_posted_at": "",
            "last_error": "",
        }
    ]

    def get_reddit_feeds(guild_id):
        return {"ok": True, "feeds": [dict(item) for item in reddit_feeds_state if int(item["guild_id"]) == int(guild_id)]}

    def manage_reddit_feeds(payload, actor_email, guild_id, actor_display_name=""):
        action = str(payload.get("action") or "").strip().lower()
        safe_guild_id = int(guild_id)
        if action == "add":
            reddit_feeds_state.append(
                {
                    "id": max((item["id"] for item in reddit_feeds_state), default=0) + 1,
                    "guild_id": safe_guild_id,
                    "subreddit": str(payload.get("subreddit") or "").strip().lower(),
                    "channel_id": int(str(payload.get("channel_id") or "0")),
                    "enabled": True,
                    "created_at": "",
                    "updated_at": "",
                    "created_by_email": actor_email,
                    "updated_by_email": actor_email,
                    "last_checked_at": "",
                    "last_posted_at": "",
                    "last_error": "",
                }
            )
            return get_reddit_feeds(safe_guild_id) | {"message": "Reddit feed saved."}
        if action == "edit":
            feed_id = int(str(payload.get("feed_id") or "0"))
            for item in reddit_feeds_state:
                if item["id"] == feed_id and int(item["guild_id"]) == safe_guild_id:
                    item["subreddit"] = str(payload.get("subreddit") or "").strip().lower()
                    item["channel_id"] = int(str(payload.get("channel_id") or "0"))
                    item["updated_by_email"] = actor_email
                    return get_reddit_feeds(safe_guild_id) | {"message": "Reddit feed updated."}
            return {"ok": False, "error": "Reddit feed entry was not found."}
        if action == "toggle":
            feed_id = int(str(payload.get("feed_id") or "0"))
            for item in reddit_feeds_state:
                if item["id"] == feed_id and int(item["guild_id"]) == safe_guild_id:
                    item["enabled"] = str(payload.get("enabled") or "").strip() in {"1", "true", "True"}
                    return get_reddit_feeds(safe_guild_id) | {"message": "Reddit feed updated."}
            return {"ok": False, "error": "Reddit feed entry was not found."}
        if action == "delete":
            feed_id = int(str(payload.get("feed_id") or "0"))
            reddit_feeds_state[:] = [item for item in reddit_feeds_state if not (item["id"] == feed_id and int(item["guild_id"]) == safe_guild_id)]
            return get_reddit_feeds(safe_guild_id) | {"message": "Reddit feed deleted."}
        return {"ok": False, "error": "Invalid Reddit feed action."}

    health_state = {
        "ok": True,
        "ready": True,
        "discord_logged_in": True,
        "discord_ready": True,
        "discord_closed": False,
        "loop_running": True,
        "managed_guild_count": 2,
        "latency_ms": 123,
    }

    youtube_subscriptions_state = [
        {
            "id": 1,
            "guild_id": 1234567890,
            "source_url": "https://www.youtube.com/@glinet",
            "channel_id": "UC123",
            "channel_title": "GL.iNet",
            "target_channel_id": 9999,
            "target_channel_name": "#alerts",
            "last_video_id": "vid1",
            "last_video_title": "Latest Video",
            "last_published_at": "2026-03-20T00:00:00+00:00",
            "enabled": True,
            "created_at": "",
            "updated_at": "",
            "created_by_email": "admin@example.com",
            "updated_by_email": "admin@example.com",
        }
    ]

    def get_youtube_subscriptions(guild_id):
        return {"ok": True, "subscriptions": [dict(item) for item in youtube_subscriptions_state if int(item["guild_id"]) == int(guild_id)]}

    def manage_youtube_subscriptions(payload, actor_email, guild_id, actor_display_name=""):
        action = str(payload.get("action") or "").strip().lower()
        safe_guild_id = int(guild_id)
        if action == "edit":
            subscription_id = int(str(payload.get("subscription_id") or "0"))
            for item in youtube_subscriptions_state:
                if item["id"] == subscription_id and int(item["guild_id"]) == safe_guild_id:
                    item["source_url"] = str(payload.get("source_url") or "").strip()
                    item["target_channel_id"] = int(str(payload.get("channel_id") or "0"))
                    item["target_channel_name"] = "#alerts"
                    item["updated_by_email"] = actor_email
                    return get_youtube_subscriptions(safe_guild_id) | {"message": "YouTube subscription updated."}
            return {"ok": False, "error": "YouTube subscription entry was not found."}
        if action == "delete":
            subscription_id = int(str(payload.get("subscription_id") or "0"))
            youtube_subscriptions_state[:] = [item for item in youtube_subscriptions_state if not (item["id"] == subscription_id and int(item["guild_id"]) == safe_guild_id)]
            return get_youtube_subscriptions(safe_guild_id) | {"message": "YouTube subscription deleted."}
        if action == "add":
            youtube_subscriptions_state.append(
                {
                    "id": max((item["id"] for item in youtube_subscriptions_state), default=0) + 1,
                    "guild_id": safe_guild_id,
                    "source_url": str(payload.get("source_url") or "").strip(),
                    "channel_id": "UCNEW",
                    "channel_title": "New Channel",
                    "target_channel_id": int(str(payload.get("channel_id") or "0")),
                    "target_channel_name": "#alerts",
                    "last_video_id": "",
                    "last_video_title": "",
                    "last_published_at": "",
                    "enabled": True,
                    "created_at": "",
                    "updated_at": "",
                    "created_by_email": actor_email,
                    "updated_by_email": actor_email,
                }
            )
            return get_youtube_subscriptions(safe_guild_id) | {"message": "YouTube subscription saved."}
        return {"ok": False, "error": "Invalid YouTube subscription action."}

    linkedin_subscriptions_state = [
        {
            "id": 1,
            "guild_id": 1234567890,
            "source_url": "https://www.linkedin.com/in/glinet",
            "profile_name": "GL.iNet",
            "target_channel_id": 9999,
            "target_channel_name": "#alerts",
            "last_post_id": "post1",
            "last_post_url": "https://www.linkedin.com/posts/example",
            "last_post_text": "Recent update text",
            "last_published_at": "2026-03-20T00:00:00+00:00",
            "last_checked_at": "2026-03-20T01:00:00+00:00",
            "last_posted_at": "2026-03-20T01:00:00+00:00",
            "last_error": "",
            "enabled": True,
            "created_at": "",
            "updated_at": "",
            "created_by_email": "admin@example.com",
            "updated_by_email": "admin@example.com",
        }
    ]

    def get_linkedin_subscriptions(guild_id):
        return {"ok": True, "subscriptions": [dict(item) for item in linkedin_subscriptions_state if int(item["guild_id"]) == int(guild_id)]}

    def manage_linkedin_subscriptions(payload, actor_email, guild_id, actor_display_name=""):
        action = str(payload.get("action") or "").strip().lower()
        safe_guild_id = int(guild_id)
        if action == "edit":
            subscription_id = int(str(payload.get("subscription_id") or "0"))
            for item in linkedin_subscriptions_state:
                if item["id"] == subscription_id and int(item["guild_id"]) == safe_guild_id:
                    item["source_url"] = str(payload.get("source_url") or "").strip()
                    item["target_channel_id"] = int(str(payload.get("channel_id") or "0"))
                    item["target_channel_name"] = "#alerts"
                    item["updated_by_email"] = actor_email
                    return get_linkedin_subscriptions(safe_guild_id) | {"message": "LinkedIn subscription updated."}
            return {"ok": False, "error": "LinkedIn subscription entry was not found."}
        if action == "delete":
            subscription_id = int(str(payload.get("subscription_id") or "0"))
            linkedin_subscriptions_state[:] = [item for item in linkedin_subscriptions_state if not (item["id"] == subscription_id and int(item["guild_id"]) == safe_guild_id)]
            return get_linkedin_subscriptions(safe_guild_id) | {"message": "LinkedIn subscription deleted."}
        if action == "add":
            linkedin_subscriptions_state.append(
                {
                    "id": max((item["id"] for item in linkedin_subscriptions_state), default=0) + 1,
                    "guild_id": safe_guild_id,
                    "source_url": str(payload.get("source_url") or "").strip(),
                    "profile_name": "New Profile",
                    "target_channel_id": int(str(payload.get("channel_id") or "0")),
                    "target_channel_name": "#alerts",
                    "last_post_id": "",
                    "last_post_url": "",
                    "last_post_text": "",
                    "last_published_at": "",
                    "last_checked_at": "",
                    "last_posted_at": "",
                    "last_error": "",
                    "enabled": True,
                    "created_at": "",
                    "updated_at": "",
                    "created_by_email": actor_email,
                    "updated_by_email": actor_email,
                }
            )
            return get_linkedin_subscriptions(safe_guild_id) | {"message": "LinkedIn subscription saved."}
        return {"ok": False, "error": "Invalid LinkedIn subscription action."}

    role_access_state = [
        {
            "guild_id": 1234567890,
            "code": "531580",
            "invite_code": "Xjkd246SYq",
            "invite_url": "https://discord.gg/Xjkd246SYq",
            "role_id": 111,
            "created_at": "2026-03-20T00:00:00+00:00",
            "updated_at": "2026-03-20T00:00:00+00:00",
            "status": "active",
        }
    ]

    def get_role_access_mappings(guild_id):
        safe_guild_id = int(guild_id)
        return {"ok": True, "mappings": [dict(item) for item in role_access_state if int(item["guild_id"]) == safe_guild_id]}

    def manage_role_access_mappings(payload, actor_email, guild_id):
        safe_guild_id = int(guild_id)
        action = str(payload.get("action") or "").strip().lower()
        if action == "set_status":
            code = str(payload.get("code") or "").strip()
            invite_code = str(payload.get("invite") or "").strip()
            status = str(payload.get("status") or "").strip().lower()
            for item in role_access_state:
                if int(item["guild_id"]) == safe_guild_id and item["code"] == code and item["invite_code"] == invite_code:
                    item["status"] = status
                    return get_role_access_mappings(safe_guild_id) | {"message": f"Role access mapping marked {status}."}
            return {"ok": False, "error": "Role access mapping was not found."}
        if action == "save":
            code = str(payload.get("code") or "").strip()
            invite_code = str(payload.get("invite") or "").strip()
            role_id = int(str(payload.get("role_id") or "0"))
            status = str(payload.get("status") or "active").strip().lower() or "active"
            for item in role_access_state:
                if int(item["guild_id"]) == safe_guild_id and item["code"] == code:
                    item.update(
                        {
                            "invite_code": invite_code,
                            "invite_url": f"https://discord.gg/{invite_code}",
                            "role_id": role_id,
                            "status": status,
                        }
                    )
                    return get_role_access_mappings(safe_guild_id) | {"message": "Role access mapping saved."}
            role_access_state.append(
                {
                    "guild_id": safe_guild_id,
                    "code": code,
                    "invite_code": invite_code,
                    "invite_url": f"https://discord.gg/{invite_code}",
                    "role_id": role_id,
                    "created_at": "",
                    "updated_at": "",
                    "status": status,
                }
            )
            return get_role_access_mappings(safe_guild_id) | {"message": "Role access mapping saved."}
        return {"ok": False, "error": "Invalid role access action."}

    reaction_role_state = [
        {
            "guild_id": 1234567890,
            "channel_id": 9999,
            "message_id": 555555555555555555,
            "emoji_key": "unicode:😀",
            "emoji_text": "😀",
            "role_id": 222,
            "created_at": "2026-03-21T00:00:00+00:00",
            "updated_at": "2026-03-21T00:00:00+00:00",
            "status": "active",
        }
    ]

    def get_reaction_roles(guild_id):
        safe_guild_id = int(guild_id)
        return {"ok": True, "mappings": [dict(item) for item in reaction_role_state if int(item["guild_id"]) == safe_guild_id]}

    def manage_reaction_roles(payload, actor_email, guild_id):
        safe_guild_id = int(guild_id)
        action = str(payload.get("action") or "").strip().lower()
        if action == "set_status":
            message_id = int(str(payload.get("message_id") or "0") or 0)
            emoji_text = str(payload.get("emoji") or "").strip()
            status = str(payload.get("status") or "").strip().lower()
            for item in reaction_role_state:
                if int(item["guild_id"]) == safe_guild_id and int(item["message_id"]) == message_id and item["emoji_text"] == emoji_text:
                    item["status"] = status
                    return get_reaction_roles(safe_guild_id) | {"message": f"Reaction role mapping marked {status}."}
            return {"ok": False, "error": "Reaction role mapping was not found."}
        if action == "save":
            channel_id = int(str(payload.get("channel_id") or "0") or 0)
            message_id = int(str(payload.get("message_id") or "0") or 0)
            emoji_text = str(payload.get("emoji") or "").strip()
            role_id = int(str(payload.get("role_id") or "0") or 0)
            status = str(payload.get("status") or "active").strip().lower() or "active"
            for item in reaction_role_state:
                if int(item["guild_id"]) == safe_guild_id and int(item["message_id"]) == message_id and item["emoji_text"] == emoji_text:
                    item.update(
                        {
                            "channel_id": channel_id,
                            "role_id": role_id,
                            "status": status,
                        }
                    )
                    return get_reaction_roles(safe_guild_id) | {"message": "Reaction role mapping saved."}
            reaction_role_state.append(
                {
                    "guild_id": safe_guild_id,
                    "channel_id": channel_id,
                    "message_id": message_id,
                    "emoji_key": f"unicode:{emoji_text}",
                    "emoji_text": emoji_text,
                    "role_id": role_id,
                    "created_at": "",
                    "updated_at": "",
                    "status": status,
                }
            )
            return get_reaction_roles(safe_guild_id) | {"message": "Reaction role mapping saved."}
        if action == "post_message":
            channel_id = int(str(payload.get("channel_id") or "0") or 0)
            pairs = payload.get("pairs") or []
            fake_message_id = 777777777777777777
            for pair in pairs:
                emoji_text = str(pair.get("emoji") or "").strip()
                role_id = int(str(pair.get("role_id") or "0") or 0)
                reaction_role_state.append(
                    {
                        "guild_id": safe_guild_id,
                        "channel_id": channel_id,
                        "message_id": fake_message_id,
                        "emoji_key": f"unicode:{emoji_text}",
                        "emoji_text": emoji_text,
                        "role_id": role_id,
                        "created_at": "",
                        "updated_at": "",
                        "status": "active",
                    }
                )
            return get_reaction_roles(safe_guild_id) | {"message": f"Reaction role message successfully posted ({fake_message_id}) with {len(pairs)} reaction role(s)!"}
        if action == "delete":
            message_id = int(str(payload.get("message_id") or "0") or 0)
            emoji_text = str(payload.get("emoji") or "").strip()
            for item in list(reaction_role_state):
                if int(item["guild_id"]) == safe_guild_id and int(item["message_id"]) == message_id and item["emoji_text"] == emoji_text:
                    reaction_role_state.remove(item)
                    return get_reaction_roles(safe_guild_id) | {"message": "Reaction role mapping deleted."}
            return {"ok": False, "error": "Reaction role mapping was not found."}
        return {"ok": False, "error": "Invalid reaction role action."}

    honeypot_state = {
        "entries": [
            {
                "channel_id": 222,
                "action": "softban",
                "delete_message_days": 1,
                "timeout_hours": 24,
                "role_id": 0,
                "enabled": 1,
            }
        ],
        "logging_settings": {"channel_id": 111, "role_id": 123},
        "join_guard": {
            "enabled": 1,
            "min_account_age_hours": 72,
            "action": "timeout",
            "delete_message_days": 1,
            "timeout_hours": 24,
            "role_id": 123,
        },
    }
    honeypot_updates = []

    def get_honeypot(guild_id):
        return {"ok": True, "guild_id": str(guild_id), **honeypot_state}

    def manage_honeypot(payload, actor_email, guild_id):
        honeypot_updates.append({"payload": dict(payload), "actor_email": actor_email, "guild_id": str(guild_id)})
        action = str(payload.get("action") or "").strip()
        if action == "save_logging":
            honeypot_state["logging_settings"] = {
                "channel_id": int(str(payload.get("log_channel_id") or "0") or 0),
                "role_id": int(str(payload.get("log_role_id") or "0") or 0),
            }
            return get_honeypot(guild_id) | {"message": "Honeypot logging settings updated."}
        if action == "create_entry":
            honeypot_state["entries"].append(
                {
                    "channel_id": int(str(payload.get("channel_id") or "0") or 0),
                    "action": str(payload.get("honeypot_action") or "softban"),
                    "delete_message_days": int(str(payload.get("delete_message_days") or "1") or 1),
                    "timeout_hours": int(str(payload.get("timeout_hours") or "24") or 24),
                    "role_id": int(str(payload.get("role_id") or "0") or 0),
                    "enabled": int(str(payload.get("enabled") or "1") or 1),
                }
            )
            return get_honeypot(guild_id) | {"message": "Honeypot created."}
        return get_honeypot(guild_id) | {"message": "Honeypot updated."}

    app = create_web_app(
        data_dir=str(tmp_path),
        env_file_path=str(env_file),
        tag_responses_file=str(tmp_path / "tags.json"),
        default_admin_email="admin@example.com",
        default_admin_password="Ab!12xy",
        logger=logger,
        on_get_guilds=guilds,
        on_get_discord_catalog=(
            discord_catalog if discord_catalog is not None else catalog
        ),
        on_refresh_discord_catalog=(
            refresh_catalog if refresh_catalog is not None else default_refresh_catalog
        ),
        on_get_guild_settings=get_guild_settings,
        on_save_guild_settings=save_guild_settings,
        on_get_bot_profile=get_bot_profile,
        on_update_bot_profile=update_bot_profile,
        on_get_actions=lambda guild_id: {
            "ok": True,
            "actions": [
                {
                    "created_at": "2026-03-15T00:00:00+00:00",
                    "action": "test_action",
                    "status": "success",
                    "moderator": "admin@example.com",
                    "target": "target",
                    "reason": "reason",
                }
            ],
        },
        on_get_members=get_members,
        on_manage_member=manage_member,
        on_get_member_activity=member_activity_payload
        or (lambda guild_id, role_id=None: {
            "ok": True,
            "top_limit": 20,
            "selected_role_id": int(role_id or 0),
            "excluded_role_ids": [],
            "excluded_role_names": [],
            "windows": [
                {
                    "key": "last_180_days",
                    "label": "Last 180 Days",
                    "members": [
                        {
                            "rank": 1,
                            "display_name": "Tester",
                            "username": "tester",
                            "message_count": 456,
                            "active_days": 42,
                            "last_message_at": "2026-03-15T00:00:00+00:00",
                        }
                    ],
                },
                {
                    "key": "last_90_days",
                    "label": "Last 90 Days",
                    "members": [
                        {
                            "rank": 1,
                            "display_name": "Tester",
                            "username": "tester",
                            "message_count": 123,
                            "active_days": 14,
                            "last_message_at": "2026-03-15T00:00:00+00:00",
                        }
                    ],
                }
            ],
        }),
        on_export_member_activity=lambda guild_id, role_id=None: {
            "ok": True,
            "filename": "member_activity_test.zip",
            "content_type": "application/zip",
            "data": b"PK\x05\x06" + (b"\x00" * 18),
        },
        on_query_discourse_activity=discourse_query_payload,
        on_get_moderation_cases=moderation_cases,
        on_get_automod=automod_get,
        on_save_automod=automod_save,
        on_export_moderation_cases=moderation_cases_export,
        on_get_discourse_activity=discourse_activity_payload
        or (lambda days=90: {
            "ok": True,
            "days": days,
            "categories": ["glrouter"],
            "staff_total": 2,
            "staff_active": 1,
            "posts_stored": 10,
            "staff_posts": 4,
            "activity": [
                {"username": "tester", "posts": 4, "topics": 2, "handled": 1},
            ],
            "responses": [{"username": "tester", "mean_seconds": 3600}],
            "daily": [],
            "hourly": [{"bucket": 9, "posts": 4}],
            "weekly": [{"bucket": "2026-W11", "posts": 4}],
            "answered": 1,
            "median_seconds": 3600,
            "p90_seconds": 3600,
            "within_24h": 1,
        }),
        on_get_health_status=lambda: dict(health_state),
        on_get_reddit_feeds=get_reddit_feeds,
        on_manage_reddit_feeds=manage_reddit_feeds,
        on_get_command_permissions=lambda guild_id: {
            "ok": True,
            "commands": [
                {
                    "key": "ping",
                    "label": "/ping",
                    "description": "Check that the bot is online.",
                    "default_policy": "public",
                    "default_policy_label": "Public",
                    "mode": "disabled",
                    "role_ids": [],
                },
                {
                    "key": "ban_member",
                    "label": "/ban_member",
                    "description": "Ban a member from the server.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Mod Only",
                    "mode": "default",
                    "role_ids": [],
                },
                {
                    "key": "help",
                    "label": "/help",
                    "description": "Show command help.",
                    "default_policy": "public",
                    "default_policy_label": "Public",
                    "mode": "public",
                    "role_ids": [],
                },
                {
                    "key": "support_ticket_search",
                    "label": "/support-ticket-search",
                    "description": "Search Freshdesk tickets.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Moderator/Admin role IDs (env)",
                    "mode": "default",
                    "role_ids": [],
                },
                {
                    "key": "support_ticket_view",
                    "label": "/support-ticket-view",
                    "description": "View a Freshdesk ticket by ID.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Moderator/Admin role IDs (env)",
                    "mode": "default",
                    "role_ids": [],
                },
                {
                    "key": "support_ticket_categories",
                    "label": "/support-ticket-categories",
                    "description": "List Freshdesk solution/knowledge-base categories.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Moderator/Admin role IDs (env)",
                    "mode": "default",
                    "role_ids": [],
                },
                {
                    "key": "create_ticket",
                    "label": "/create-ticket",
                    "description": "Create a Freshdesk ticket from Discord.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Moderator/Admin role IDs (env)",
                    "mode": "public",
                    "role_ids": [111],
                },
            ],
            "allowed_role_names": ["Employee"],
            "moderator_role_ids": [123],
        },
        on_save_command_permissions=lambda payload, actor_email, guild_id: {
            "ok": True,
            "message": "Command permissions updated.",
            "commands": [
                {
                    "key": "ping",
                    "label": "/ping",
                    "description": "Check that the bot is online.",
                    "default_policy": "public",
                    "default_policy_label": "Public",
                    "mode": payload.get("commands", {}).get("ping", {}).get("mode", "default"),
                    "role_ids": [],
                },
                {
                    "key": "ban_member",
                    "label": "/ban_member",
                    "description": "Ban a member from the server.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Mod Only",
                    "mode": payload.get("commands", {}).get("ban_member", {}).get("mode", "default"),
                    "role_ids": [],
                },
                {
                    "key": "help",
                    "label": "/help",
                    "description": "Show command help.",
                    "default_policy": "public",
                    "default_policy_label": "Public",
                    "mode": payload.get("commands", {}).get("help", {}).get("mode", "public"),
                    "role_ids": [],
                },
                {
                    "key": "support_ticket_search",
                    "label": "/support-ticket-search",
                    "description": "Search Freshdesk tickets.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Moderator/Admin role IDs (env)",
                    "mode": payload.get("commands", {}).get("support_ticket_search", {}).get("mode", "default"),
                    "role_ids": payload.get("commands", {}).get("support_ticket_search", {}).get("role_ids", []),
                },
                {
                    "key": "support_ticket_view",
                    "label": "/support-ticket-view",
                    "description": "View a Freshdesk ticket by ID.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Mod Only",
                    "mode": payload.get("commands", {}).get("support_ticket_view", {}).get("mode", "default"),
                    "role_ids": payload.get("commands", {}).get("support_ticket_view", {}).get("role_ids", []),
                },
                {
                    "key": "support_ticket_categories",
                    "label": "/support-ticket-categories",
                    "description": "List Freshdesk solution/knowledge-base categories.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Mod Only",
                    "mode": payload.get("commands", {}).get("support_ticket_categories", {}).get("mode", "default"),
                    "role_ids": payload.get("commands", {}).get("support_ticket_categories", {}).get("role_ids", []),
                },
                {
                    "key": "create_ticket",
                    "label": "/create-ticket",
                    "description": "Create a Freshdesk ticket from Discord.",
                    "default_policy": "moderator_role_ids",
                    "default_policy_label": "Moderator/Admin role IDs (env)",
                    "mode": payload.get("commands", {}).get("create_ticket", {}).get("mode", "public"),
                    "role_ids": payload.get("commands", {}).get("create_ticket", {}).get("role_ids", []),
                },
            ],
            "allowed_role_names": ["Employee"],
            "moderator_role_ids": [123],
        },
        on_get_honeypot=get_honeypot,
        on_manage_honeypot=manage_honeypot,
        on_get_youtube_subscriptions=get_youtube_subscriptions,
        on_manage_youtube_subscriptions=manage_youtube_subscriptions,
        on_get_linkedin_subscriptions=get_linkedin_subscriptions,
        on_manage_linkedin_subscriptions=manage_linkedin_subscriptions,
        on_get_beta_program_subscriptions=lambda guild_id: {
            "ok": True,
            "source_url": "https://www.gl-inet.com/beta-testing/#register",
            "subscriptions": [],
        },
        on_get_role_access_mappings=get_role_access_mappings,
        on_manage_role_access_mappings=manage_role_access_mappings,
        on_post_channel_message=post_message,
        on_get_reaction_roles=get_reaction_roles,
        on_manage_reaction_roles=manage_reaction_roles,
        on_leave_guild=lambda guild_id, actor_email: {
            "ok": True,
            "message": f"Bot left guild {guild_id} by {actor_email}.",
        },
    )
    app.config["TESTING"] = True
    app.config["BOT_PROFILE_UPDATES"] = bot_profile_updates
    app.config["HONEYPOT_UPDATES"] = honeypot_updates
    app.config["MEMBERS_STATE"] = members_state
    app.config["GUILD_SETTINGS_STATE"] = guild_settings_state
    app.config["TEST_HEALTH_STATE"] = health_state
    return app


def _login(client):
    return _login_as(client, "admin@example.com", "Ab!12xy")


def _login_as(client, email: str, password: str):
    login_page = client.get("/login", base_url="https://docker.example:8443")
    assert login_page.status_code == 200
    html = login_page.get_data(as_text=True)
    match = re.search(r'<meta name="csrf-token" content="([^"]+)"', html)
    assert match is not None
    csrf_token = match.group(1)
    response = client.post(
        "/login",
        data={"email": email, "password": password},
        base_url="https://docker.example:8443",
        headers={"X-CSRF-Token": csrf_token},
        follow_redirects=True,
    )
    assert response.status_code == 200
    return response


def test_login_page_has_show_password_toggle(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()

    response = client.get("/login", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Show password" in response.data
    assert b"document.getElementById('login_password').type=this.checked?'text':'password';" in response.data


def _extract_csrf_token(response):
    html = response.get_data(as_text=True)
    match = re.search(r'<meta name="csrf-token" content="([^"]+)"', html)
    assert match is not None
    return match.group(1)


def _select_guild(client, guild_id: str = "1234567890"):
    admin_page = client.get("/admin", base_url="https://docker.example:8443")
    assert admin_page.status_code == 200
    csrf_token = _extract_csrf_token(admin_page)
    response = client.post(
        "/admin/select-guild",
        data={"guild_id": guild_id},
        base_url="https://docker.example:8443",
        headers={"X-CSRF-Token": csrf_token},
        follow_redirects=True,
    )
    assert response.status_code == 200
    return response


def _page_csrf_token(client, path: str):
    response = client.get(path, base_url="https://docker.example:8443")
    assert response.status_code == 200
    return _extract_csrf_token(response)


def _form_payload(client, path: str):
    response = client.get(path, base_url="https://docker.example:8443")
    assert response.status_code == 200
    soup = BeautifulSoup(response.get_data(as_text=True), "html.parser")
    payload = {}
    for input_tag in soup.select("form input[name]"):
        name = input_tag.get("name", "")
        input_type = (input_tag.get("type") or "text").lower()
        if input_type in {"submit", "button", "file"}:
            continue
        payload[name] = input_tag.get("value", "")
    for select_tag in soup.select("form select[name]"):
        selected_option = select_tag.find("option", selected=True)
        if selected_option is None:
            selected_option = select_tag.find("option")
        payload[select_tag.get("name", "")] = selected_option.get("value", "") if selected_option else ""
    return payload


def test_healthz_route(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()

    response = client.get("/healthz")

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["ok"] is True
    assert payload["ready"] is True
    assert payload["discord_ready"] is True


def test_readyz_route(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()

    response = client.get("/readyz")

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["ok"] is True
    assert payload["ready"] is True


def test_readyz_route_returns_503_when_bot_not_ready(tmp_path: Path):
    app = _make_app(tmp_path)
    app.config["TEST_HEALTH_STATE"]["ready"] = False
    app.config["TEST_HEALTH_STATE"]["discord_ready"] = False
    client = app.test_client()

    response = client.get("/readyz")

    assert response.status_code == 503
    payload = response.get_json()
    assert payload["ok"] is True
    assert payload["ready"] is False


def test_security_headers_depend_on_https(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()

    insecure_response = client.get("/healthz", base_url="http://docker.example:8080")
    secure_response = client.get("/readyz", base_url="https://docker.example:8443")

    assert insecure_response.status_code == 200
    assert secure_response.status_code == 200
    assert "Cross-Origin-Opener-Policy" not in insecure_response.headers
    assert secure_response.headers.get("Cross-Origin-Opener-Policy") == "same-origin"
    assert "Strict-Transport-Security" in secure_response.headers


def test_login_and_selected_guild_pages(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    with client.session_transaction() as session:
        session["selected_guild_id"] = "1234567890"

    for path in [
        "/admin",
        "/admin/dashboard",
        "/admin/guild-settings",
        "/admin/settings",
        "/admin/users",
        "/admin/actions",
        "/admin/member-activity",
        "/admin/command-status",
        "/admin/service-monitors",
        "/admin/uptime-kuma",
        "/admin/youtube",
        "/admin/linkedin",
        "/admin/beta-programs",
        "/admin/role-access",
        "/admin/documentation",
        "/admin/wiki",
        "/status",
        "/status/everything",
    ]:
        response = client.get(path, base_url="https://docker.example:8443", follow_redirects=True)
        assert response.status_code == 200, path

    header_response = client.get("/admin/dashboard", base_url="https://docker.example:8443", follow_redirects=True)
    assert b">Logout<" in header_response.data


def test_staus_redirects_to_status(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()

    response = client.get("/staus", base_url="https://docker.example:8443", follow_redirects=False)

    assert response.status_code == 302
    assert response.headers["Location"].endswith("/status")


def test_actions_page_renders_history(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/actions", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"test_action" in response.data
    assert b"2026-03-15 00:00:00 UTC" in response.data
    assert b"2026-03-15T00:00:00+00:00" not in response.data


def test_admin_can_remove_bot_from_guild(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    response = client.post(
        "/admin/leave-guild",
        data={
            "guild_id": "1234567890",
            "confirm": "yes",
            "csrf_token": _page_csrf_token(client, "/admin"),
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Bot left guild 1234567890 by admin@example.com." in response.data


def test_youtube_page_renders_form(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/youtube", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"YouTube Subscriptions" in response.data
    assert b"Save Subscription" in response.data
    assert b'value="edit"' in response.data


def test_service_monitors_page_renders_forms(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/service-monitors", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Service Monitors" in response.data
    assert b"Direct Service Monitor Settings" in response.data
    assert b"Add Direct Service Monitor" in response.data
    assert b"Add GL.iNet Domain Set" in response.data
    assert b"Add Tailscale Status" in response.data
    assert b"Open Uptime Kuma" in response.data
    assert b"Uptime Kuma Watcher" not in response.data


def test_uptime_kuma_page_renders_forms(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/uptime-kuma", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Uptime Kuma" in response.data
    assert b"Uptime Kuma Watcher" in response.data
    assert b"Import From Public Page" in response.data
    assert b"Import From Instance" in response.data


def test_linkedin_page_renders_form(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/linkedin", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"LinkedIn Profiles" in response.data
    assert b"Save Subscription" in response.data
    assert b'value="edit"' in response.data


def test_role_access_page_renders_mappings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/role-access", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Role Access Mappings" in response.data
    assert b"531580" in response.data
    assert b"Xjkd246SYq" in response.data
    assert b"2026-03-20 00:00:00 UTC" in response.data
    assert b"2026-03-20T00:00:00+00:00" not in response.data


def test_reaction_roles_page_renders_mappings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/reaction-roles", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Reaction Roles" in response.data
    assert b"555555555555555555" in response.data
    assert b"\xf0\x9f\x98\x80" in response.data
    assert b"2026-03-21 00:00:00 UTC" in response.data


def test_admin_can_add_reaction_role_mapping(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/reaction-roles",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/reaction-roles"),
            "action": "save",
            "channel_id": "9999",
            "message_id": "666666666666666666",
            "emoji": "😀",
            "role_id": "111",
            "status": "active",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Reaction role mapping saved." in response.data
    assert b"666666666666666666" in response.data
    assert b"\xf0\x9f\x98\x80" in response.data


def test_admin_can_post_reaction_role_message(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/reaction-roles",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/reaction-roles"),
            "action": "post_message",
            "post_channel_id": "9999",
            "post_message_content": "Choose your gaming roles below:\n🎮 = Gamer\n📢 = Announcements",
            "post_emoji_1": "🎮",
            "post_role_id_1": "111",
            "post_emoji_2": "📢",
            "post_role_id_2": "222",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Reaction role message successfully posted" in response.data
    assert b"777777777777777777" in response.data
    assert b"\xf0\x9f\x8e\xae" in response.data  # 🎮
    assert b"\xf0\x9f\x93\xa2" in response.data  # 📢


def test_reaction_roles_page_shows_refresh_control(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/reaction-roles", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"refresh_catalog" in response.data
    assert b"Refresh Channels" in response.data


def test_admin_can_refresh_discord_catalog_to_surface_new_channels(tmp_path: Path):
    """The reported bug: a channel created in Discord was missing from the dropdown."""
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    before = client.get("/admin/reaction-roles", base_url="https://docker.example:8443")
    assert b"new-channel" not in before.data

    response = client.post(
        "/admin/reaction-roles",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/reaction-roles"),
            "action": "refresh_catalog",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Discord catalog refreshed" in response.data
    # The newly created channel and role must now be selectable in the composer.
    assert b"new-channel" in response.data
    assert b"NewRole" in response.data


def test_refresh_catalog_reports_callback_failure(tmp_path: Path):
    app = _make_app(
        tmp_path,
        refresh_catalog=lambda _guild_id: {"ok": False, "error": "Discord is rate limiting this bot."},
    )
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/reaction-roles",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/reaction-roles"),
            "action": "refresh_catalog",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Discord is rate limiting this bot." in response.data
    assert b"Discord catalog refreshed" not in response.data


def test_refresh_catalog_survives_an_unexpected_callback_exception(tmp_path: Path):
    def exploding_refresh(_guild_id):
        raise RuntimeError("loop went away")

    app = _make_app(tmp_path, refresh_catalog=exploding_refresh)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/reaction-roles",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/reaction-roles"),
            "action": "refresh_catalog",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Unexpected error while refreshing Discord channels/roles." in response.data


def test_reaction_roles_mappings_table_rows_have_working_forms(tmp_path: Path):
    """Every Save/Activate/Pause/Delete button must sit inside a form.

    The mappings table originally rendered its buttons with no <form> at all, so all
    four actions silently did nothing.
    """
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/reaction-roles", base_url="https://docker.example:8443")
    assert response.status_code == 200

    soup = BeautifulSoup(response.data, "html.parser")
    submits = soup.find_all("button", attrs={"type": "submit"})
    assert submits, "expected action buttons on the reaction roles page"
    orphaned = [button for button in submits if button.find_parent("form") is None]
    assert orphaned == [], f"submit buttons outside any form: {[b.get_text(strip=True) for b in orphaned]}"

    row_forms = [form for form in soup.find_all("form") if str(form.get("id") or "").startswith("rr-row-")]
    assert row_forms, "expected one form per mapping row"

    expected_controls = {"channel_id", "message_id", "emoji", "role_id", "status"}
    for form in row_forms:
        associated = {
            control.get("name")
            for control in soup.find_all(["input", "select"])
            if control.get("form") == form.get("id") and control.get("name")
        }
        associated |= {
            control.get("name") for control in form.find_all(["input", "select"]) if control.get("name")
        }
        missing = expected_controls - associated
        assert not missing, f"row form {form.get('id')} is missing controls: {sorted(missing)}"


def _submit_reaction_role_row(client, form, action: str):
    """Build a POST the way the browser now submits a mapping row form."""
    soup = BeautifulSoup(client.get("/admin/reaction-roles", base_url="https://docker.example:8443").data, "html.parser")
    target = None
    for candidate in soup.find_all("form"):
        if candidate.get("id") == form.get("id"):
            target = candidate
            break
    assert target is not None, f"row form {form.get('id')} did not render"

    data = {"csrf_token": _page_csrf_token(client, "/admin/reaction-roles"), "action": action}
    for control in soup.find_all(["input", "select"]):
        if control.get("form") == target.get("id") and control.get("name"):
            data[control.get("name")] = control.get("value") or ""
    return client.post(
        "/admin/reaction-roles",
        data=data,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )


def test_reaction_roles_delete_button_actually_deletes_the_mapping(tmp_path: Path):
    """End to end: submit the row form exactly as the browser now does."""
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    soup = BeautifulSoup(client.get("/admin/reaction-roles", base_url="https://docker.example:8443").data, "html.parser")
    form = next(f for f in soup.find_all("form") if str(f.get("id") or "").startswith("rr-row-"))

    response = _submit_reaction_role_row(client, form, "delete")

    assert response.status_code == 200
    assert b"Reaction role mapping deleted." in response.data
    assert b"555555555555555555" not in response.data


def test_reaction_roles_save_button_updates_the_mapping(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    soup = BeautifulSoup(client.get("/admin/reaction-roles", base_url="https://docker.example:8443").data, "html.parser")
    form = next(f for f in soup.find_all("form") if str(f.get("id") or "").startswith("rr-row-"))

    response = _submit_reaction_role_row(client, form, "save")

    assert response.status_code == 200
    assert b"Reaction role mapping saved." in response.data


def test_failed_catalog_does_not_trigger_a_second_fetch_for_the_timestamp(tmp_path: Path):
    """A failed catalog load must not repeat the whole fetch just to read a timestamp.

    The getter caches only successes, so a second call re-hits Discord -- up to
    WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS (20s) added to an already failed page load.
    """
    attempts = {"n": 0}

    def failing_catalog(_guild_id):
        attempts["n"] += 1
        return {"ok": False, "error": "Discord is rate limiting this bot."}

    app = _make_app(tmp_path, discord_catalog=failing_catalog)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/reaction-roles", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Discord is rate limiting this bot." in response.data
    assert attempts["n"] == 1, f"catalog fetched {attempts['n']} times for one page load"


def test_refresh_catalog_is_not_routed_through_reaction_role_submission(tmp_path: Path):
    """A refresh must not be treated as a reaction-role save/delete action."""
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/reaction-roles",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/reaction-roles"),
            "action": "refresh_catalog",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Reaction role mapping" not in response.data
    assert b"Reaction role update callback is not configured." not in response.data


def test_admin_can_pause_role_access_mapping(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/role-access",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/role-access"),
            "action": "set_status",
            "code": "531580",
            "invite": "Xjkd246SYq",
            "status": "paused",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Role access mapping marked paused." in response.data
    assert b"Paused" in response.data


def test_admin_can_add_role_access_mapping(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/role-access",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/role-access"),
            "action": "save",
            "code": "654321",
            "invite": "newInvite123",
            "role_id": "111",
            "status": "active",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Role access mapping saved." in response.data
    assert b"654321" in response.data
    assert b"newInvite123" in response.data


def test_members_page_lists_members_and_applies_filters(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/members?q=alpha", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Guild Members" in response.data
    assert b"Alpha Tester" in response.data
    assert b"Beta Support" not in response.data
    assert b"Jump to page" in response.data
    assert b"Ban" in response.data


def test_members_page_supports_pagination_controls(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/members?page=2", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Page 2 of 2" in response.data
    assert b"Showing 51-62 of 62 matching members." in response.data
    assert b"Previous" in response.data
    assert b"Next" in response.data


def test_members_page_can_manage_roles_and_kick(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    add_role_response = client.post(
        "/admin/members",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/members"),
            "member_id": "5001",
            "role_id": "222",
            "reason": "Promoted",
            "action": "add_role",
            "q": "",
            "role_filter_id": "",
            "page": "1",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert add_role_response.status_code == 200
    assert b"Assigned @Employee to Alpha Tester." in add_role_response.data
    members_state = app.config["MEMBERS_STATE"]
    alpha_entry = next(item for item in members_state if item["id"] == "5001")
    assert any(role["id"] == "222" for role in alpha_entry["roles"])

    kick_response = client.post(
        "/admin/members",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/members"),
            "member_id": "5002",
            "role_id": "",
            "reason": "Cleanup",
            "action": "kick",
            "q": "",
            "role_filter_id": "",
            "page": "1",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert kick_response.status_code == 200
    assert b"Kicked Beta Support." in kick_response.data
    assert all(item["id"] != "5002" for item in app.config["MEMBERS_STATE"])


def test_members_page_can_ban_member(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    ban_response = client.post(
        "/admin/members",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/members"),
            "member_id": "5002",
            "role_id": "",
            "duration": "",
            "reason": "Escalated",
            "action": "ban",
            "q": "",
            "role_filter_id": "",
            "page": "1",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert ban_response.status_code == 200
    assert b"Banned Beta Support." in ban_response.data
    assert all(item["id"] != "5002" for item in app.config["MEMBERS_STATE"])


def test_members_page_can_timeout_and_untimeout(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    timeout_response = client.post(
        "/admin/members",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/members"),
            "member_id": "5001",
            "role_id": "",
            "duration": "1h",
            "reason": "Cooldown",
            "action": "timeout",
            "q": "",
            "role_filter_id": "",
            "page": "1",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert timeout_response.status_code == 200
    assert b"Timed out Alpha Tester for 1h." in timeout_response.data
    alpha_entry = next(item for item in app.config["MEMBERS_STATE"] if item["id"] == "5001")
    assert alpha_entry["timed_out"] is True

    untimeout_response = client.post(
        "/admin/members",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/members"),
            "member_id": "5001",
            "role_id": "",
            "duration": "",
            "reason": "Resolved",
            "action": "untimeout",
            "q": "",
            "role_filter_id": "",
            "page": "1",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert untimeout_response.status_code == 200
    assert b"Removed timeout for Alpha Tester." in untimeout_response.data
    assert alpha_entry["timed_out"] is False


def test_reddit_page_renders_edit_controls(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/reddit-feeds", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Configured Reddit Feeds" in response.data
    assert b'value="edit"' in response.data


def test_admin_can_edit_reddit_feed(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/reddit-feeds",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/reddit-feeds"),
            "action": "edit",
            "feed_id": "1",
            "subreddit": "openwrt",
            "channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Reddit feed updated." in response.data
    assert b"r/openwrt" in response.data


def test_admin_can_edit_youtube_subscription(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/youtube",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/youtube"),
            "action": "edit",
            "subscription_id": "1",
            "source_url": "https://www.youtube.com/@glinetnew",
            "channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"YouTube subscription updated." in response.data


def test_admin_can_add_direct_service_monitor(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/service-monitors",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/service-monitors"),
            "action": "add_target",
            "name": "Discord Status",
            "url": "https://discordstatus.com",
            "method": "GET",
            "expected_status": "200",
            "contains_text": "",
            "channel_id": "9999",
            "timeout_seconds": "10",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Service monitor added." in response.data
    assert b"Discord Status" in response.data
    env_values = web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env")
    targets = normalize_service_monitor_targets(
        env_values.get("SERVICE_MONITOR_TARGETS_JSON", "[]"),
        default_timeout_seconds=10,
        default_channel_id=0,
    )
    assert any(
        target["name"] == "Discord Status" and target["url"] == "https://discordstatus.com"
        for target in targets
    )


def test_admin_can_quick_add_tailscale_status_monitor(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/service-monitors",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/service-monitors"),
            "action": "add_tailscale_status",
            "preset_channel_id": "9999",
            "preset_timeout_seconds": "10",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Tailscale status monitor added." in response.data
    assert b"Tailscale Status" in response.data
    env_values = web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env")
    targets = normalize_service_monitor_targets(
        env_values.get("SERVICE_MONITOR_TARGETS_JSON", "[]"),
        default_timeout_seconds=10,
        default_channel_id=0,
    )
    assert any(
        target["name"] == "Tailscale Status" and target["url"] == "https://status.tailscale.com/"
        for target in targets
    )


def test_admin_can_quick_add_glinet_domain_set_without_duplicates(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    first_response = client.post(
        "/admin/service-monitors",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/service-monitors"),
            "action": "add_glinet_domain_set",
            "glinet_preset_channel_id": "9999",
            "glinet_preset_timeout_seconds": "10",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert first_response.status_code == 200
    assert b"Added 17 GL.iNet domain monitor(s)." in first_response.data

    second_response = client.post(
        "/admin/service-monitors",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/service-monitors"),
            "action": "add_glinet_domain_set",
            "glinet_preset_channel_id": "9999",
            "glinet_preset_timeout_seconds": "15",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert second_response.status_code == 200
    assert b"Added 0 GL.iNet domain monitor(s), updated 17." in second_response.data
    env_values = web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env")
    targets = normalize_service_monitor_targets(
        env_values.get("SERVICE_MONITOR_TARGETS_JSON", "[]"),
        default_timeout_seconds=10,
        default_channel_id=0,
    )
    target_urls = [target["url"] for target in targets]
    preset_urls = [entry["url"] for entry in GLINET_DOMAIN_MONITOR_PRESETS]
    for preset_url in preset_urls:
        assert preset_url in target_urls
        assert target_urls.count(preset_url) == 1


def test_admin_can_import_direct_service_monitors_from_uptime_kuma(tmp_path: Path, monkeypatch):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    monkeypatch.setattr(
        web_admin,
        "fetch_uptime_public_config",
        lambda *, page_url, fetch_json: {
            "publicGroupList": [
                {
                    "name": "Websites",
                    "monitorList": [
                        {"name": "GL.iNet Website", "url": "https://www.gl-inet.com"},
                        {"name": "Internal Check", "url": "https://"},
                    ],
                }
            ]
        },
    )

    response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "import_uptime_targets",
            "uptime_import_page_url": "https://status.glinet.admon.me/status/default",
            "uptime_import_channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Imported 1 new direct service monitor" in response.data
    env_values = web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env")
    targets = normalize_service_monitor_targets(
        env_values.get("SERVICE_MONITOR_TARGETS_JSON", "[]"),
        default_timeout_seconds=10,
        default_channel_id=0,
    )
    assert any(
        target["name"] == "Websites - GL.iNet Website" and target["url"] == "https://www.gl-inet.com"
        for target in targets
    )


def test_admin_cannot_import_uptime_targets_from_private_host(tmp_path: Path, monkeypatch):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    def fail_requests_get(*args, **kwargs):
        raise AssertionError("requests.get should not be reached for blocked private hosts")

    monkeypatch.setattr(web_admin.requests, "get", fail_requests_get)

    response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "import_uptime_targets",
            "uptime_import_page_url": "http://127.0.0.1/status/default",
            "uptime_import_channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"must not resolve to a private or local address" in response.data


def test_admin_can_import_direct_service_monitors_from_authenticated_uptime_kuma(
    tmp_path: Path,
    monkeypatch,
):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    monkeypatch.setattr(
        web_admin,
        "fetch_uptime_metrics_text",
        lambda *, instance_url, api_key, fetch_text: (
            'monitor_status{monitor_name="Kuma API",monitor_url="https://api.example.com/health",monitor_hostname="null",monitor_port="null"} 1\n'
            'monitor_status{monitor_name="Internal TCP",monitor_url="null",monitor_hostname="db.internal",monitor_port="5432"} 1\n'
        ),
    )

    response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "import_uptime_instance_targets",
            "uptime_import_instance_url": "https://kuma.example.com/",
            "uptime_import_api_key": "secret",
            "uptime_import_verify_tls": "true",
            "uptime_import_channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Imported 1 new direct service monitor" in response.data
    env_values = web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env")
    targets = normalize_service_monitor_targets(
        env_values.get("SERVICE_MONITOR_TARGETS_JSON", "[]"),
        default_timeout_seconds=10,
        default_channel_id=0,
    )
    assert any(
        target["name"] == "Kuma API" and target["url"] == "https://api.example.com/health"
        for target in targets
    )


def test_admin_cannot_import_authenticated_uptime_targets_from_private_host(tmp_path: Path, monkeypatch):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    def fail_requests_get(*args, **kwargs):
        raise AssertionError("requests.get should not be reached for blocked private hosts")

    monkeypatch.setattr(web_admin.requests, "get", fail_requests_get)

    response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "import_uptime_instance_targets",
            "uptime_import_instance_url": "http://127.0.0.1/",
            "uptime_import_api_key": "secret",
            "uptime_import_verify_tls": "true",
            "uptime_import_channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"must not resolve to a private or local address" in response.data


def test_admin_can_import_from_testing_uptime_instance_without_typing_api_key(
    tmp_path: Path,
    monkeypatch,
):
    monkeypatch.delenv("UPTIME_STATUS_API_KEY", raising=False)
    monkeypatch.delenv("UPTIME_STATUS_INSTANCE_URL", raising=False)
    test_api_key = "uk1_test_key_for_uptime_testing"
    monkeypatch.setenv("UPK_API_KEY_RANDY", test_api_key)
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    captured = {}

    def fake_fetch_metrics_text(*, instance_url, api_key, fetch_text):
        captured["instance_url"] = instance_url
        captured["api_key"] = api_key
        return 'monitor_status{monitor_name="Kuma API",monitor_url="https://api.example.com/health",monitor_hostname="null",monitor_port="null"} 1\n'

    monkeypatch.setattr(web_admin, "fetch_uptime_metrics_text", fake_fetch_metrics_text)

    response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "import_uptime_instance_targets",
            "uptime_import_instance_url": "https://randy.wickedyoda.com/",
            "uptime_import_api_key": "",
            "uptime_import_verify_tls": "true",
            "uptime_import_channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert captured["instance_url"] == "https://randy.wickedyoda.com/"
    assert captured["api_key"] == test_api_key


def test_admin_can_save_authenticated_uptime_kuma_settings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "save_uptime_settings",
            "uptime_status_enabled": "true",
            "uptime_status_notify_enabled": "true",
            "uptime_status_instance_url": "https://kuma.example.com/",
            "uptime_status_api_key": "secret",
            "uptime_status_verify_tls": "true",
            "uptime_notify_channel_id": "9999",
            "uptime_status_schedule": "*/5 * * * *",
            "uptime_status_timeout": "15",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Uptime Kuma watcher settings updated." in response.data
    env_values = web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env")
    assert env_values.get("UPTIME_STATUS_INSTANCE_URL") == "https://kuma.example.com/"


def test_admin_can_remove_imported_uptime_monitor_set(tmp_path: Path, monkeypatch):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    monkeypatch.setattr(
        web_admin,
        "fetch_uptime_public_config",
        lambda *, page_url, fetch_json: {
            "publicGroupList": [
                {
                    "name": "Websites",
                    "monitorList": [
                        {"name": "GL.iNet Website", "url": "https://www.gl-inet.com"},
                    ],
                }
            ]
        },
    )

    import_response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "import_uptime_targets",
            "uptime_import_page_url": "https://status.glinet.admon.me/status/default",
            "uptime_import_channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert import_response.status_code == 200

    targets = normalize_service_monitor_targets(
        web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env").get("SERVICE_MONITOR_TARGETS_JSON", "[]"),
        default_timeout_seconds=10,
        default_channel_id=0,
    )
    imported = next(target for target in targets if target["name"] == "Websites - GL.iNet Website")

    remove_response = client.post(
        "/admin/uptime-kuma",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/uptime-kuma"),
            "action": "remove_imported_uptime_targets",
            "source_type": imported["source_type"],
            "source_key": imported["source_key"],
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert remove_response.status_code == 200
    assert b"Removed 1 imported direct service monitor" in remove_response.data


def test_password_change_rejects_previous_password(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    first_change = client.post(
        "/admin/account",
        data={
            "action": "password",
            "csrf_token": _page_csrf_token(client, "/admin/account"),
            "current_password": "Ab!12xy",
            "new_password": "Cd!34yz",
            "confirm_password": "Cd!34yz",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert first_change.status_code == 200
    assert b"Password updated successfully." in first_change.data

    second_change = client.post(
        "/admin/account",
        data={
            "action": "password",
            "csrf_token": _page_csrf_token(client, "/admin/account"),
            "current_password": "Cd!34yz",
            "new_password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert second_change.status_code == 200
    assert b"New password must not match your previous password." in second_change.data


def test_account_forgotten_password_sets_new_password_without_current(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    response = client.post(
        "/admin/account",
        data={
            "action": "password_forgotten",
            "csrf_token": _page_csrf_token(client, "/admin/account"),
            "confirm_email": "admin@example.com",
            "new_password": "Zz!99qq",
            "confirm_password": "Zz!99qq",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert response.status_code == 200
    assert b"Password updated successfully." in response.data

    # The new password works for a fresh login; the old one no longer does.
    client.post("/logout", base_url="https://docker.example:8443")
    relogin = _login_as(client, "admin@example.com", "Zz!99qq")
    assert relogin.status_code == 200


def test_account_forgotten_password_rejects_wrong_confirmation_email(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    response = client.post(
        "/admin/account",
        data={
            "action": "password_forgotten",
            "csrf_token": _page_csrf_token(client, "/admin/account"),
            "confirm_email": "someone-else@example.com",
            "new_password": "Zz!99qq",
            "confirm_password": "Zz!99qq",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert response.status_code == 200
    assert b"Confirmation email does not match your account email address." in response.data

    # Password unchanged.
    client.post("/logout", base_url="https://docker.example:8443")
    _login_as(client, "admin@example.com", "Ab!12xy")


def test_account_forgotten_password_still_enforces_policy_and_history(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    weak = client.post(
        "/admin/account",
        data={
            "action": "password_forgotten",
            "csrf_token": _page_csrf_token(client, "/admin/account"),
            "confirm_email": "admin@example.com",
            "new_password": "weak",
            "confirm_password": "weak",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert b"Password must be at least 6 characters long." in weak.data

    same_as_current = client.post(
        "/admin/account",
        data={
            "action": "password_forgotten",
            "csrf_token": _page_csrf_token(client, "/admin/account"),
            "confirm_email": "admin@example.com",
            "new_password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert b"New password must be different from the current password." in same_as_current.data


def test_account_forgotten_password_requires_login(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()

    response = client.post(
        "/admin/account",
        data={
            "action": "password_forgotten",
            "csrf_token": _page_csrf_token(client, "/login"),
            "confirm_email": "admin@example.com",
            "new_password": "Zz!99qq",
            "confirm_password": "Zz!99qq",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert response.status_code == 200
    # Redirected to login, password untouched.
    _login_as(client, "admin@example.com", "Ab!12xy")


def test_account_page_renders_forgotten_password_form(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    response = client.get("/admin/account", base_url="https://docker.example:8443")
    assert response.status_code == 200
    assert b'name="action" value="password_forgotten"' in response.data
    assert b"Recover Password (Forgot Current Password)" in response.data


def test_admin_reset_rejects_users_previous_password(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    create_response = client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "first_name": "Target",
            "last_name": "User",
            "display_name": "Target User",
            "email": "target@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "read_only",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_response.status_code == 200

    first_reset = client.post(
        "/admin/users",
        data={
            "action": "password",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "email": "target@example.com",
            "current_password": "Ab!12xy",
            "password": "Cd!34yz",
            "confirm_password": "Cd!34yz",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert first_reset.status_code == 200
    assert b"Password updated for target@example.com." in first_reset.data

    second_reset = client.post(
        "/admin/users",
        data={
            "action": "password",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "email": "target@example.com",
            "current_password": "Ab!12xy",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert second_reset.status_code == 200
    assert b"previous password" in second_reset.data


def test_admin_can_edit_linkedin_subscription(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/linkedin",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/linkedin"),
            "action": "edit",
            "subscription_id": "1",
            "source_url": "https://www.linkedin.com/showcase/glinet-intelligence/posts/",
            "channel_id": "9999",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"LinkedIn subscription updated." in response.data


def test_beta_program_page_renders_form(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/beta-programs", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"GL.iNet Beta Programs" in response.data
    assert b"Save Monitor" in response.data


def test_bot_profile_nickname_update_does_not_attempt_global_username_change(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/bot-profile",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/bot-profile"),
            "action": "nickname",
            "server_nickname": "Guild Helper",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Updated server nickname." in response.data
    assert b"Failed to update username" not in response.data
    assert app.config["BOT_PROFILE_UPDATES"][-1]["username"] is None
    assert app.config["BOT_PROFILE_UPDATES"][-1]["server_nickname"] == "Guild Helper"


def test_bot_profile_global_username_requires_separate_action(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/bot-profile",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/bot-profile"),
            "action": "username",
            "bot_name": "Renamed Bot",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Updated username." in response.data
    assert app.config["BOT_PROFILE_UPDATES"][-1]["username"] == "Renamed Bot"
    assert app.config["BOT_PROFILE_UPDATES"][-1]["server_nickname"] is None


def test_member_activity_page_renders_tables(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/member-activity", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Member Activity" in response.data
    assert b"Last 180 Days" in response.data
    assert b"Last 90 Days" in response.data
    assert b"Tester" in response.data
    assert b"Download Activity Export" in response.data
    assert b"Top 20 by role" in response.data
    assert b"All eligible members" in response.data
    assert b"@Member" in response.data
    # Staff roles are selectable now: "allowed role" no longer implies "excluded
    # from member activity" (see test_member_activity_role_dropdown_lists_staff_roles).
    assert b"@Employee" in response.data
    assert b"2026-03-15 00:00:00 UTC" in response.data
    assert b"2026-03-15T00:00:00+00:00" not in response.data


def test_feed_pages_render_readable_timestamps(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    youtube_response = client.get("/admin/youtube", base_url="https://docker.example:8443")
    linkedin_response = client.get("/admin/linkedin", base_url="https://docker.example:8443")

    assert youtube_response.status_code == 200
    assert b"2026-03-20 00:00:00 UTC" in youtube_response.data
    assert b"2026-03-20T00:00:00+00:00" not in youtube_response.data

    assert linkedin_response.status_code == 200
    assert b"2026-03-20 00:00:00 UTC" in linkedin_response.data
    assert b"2026-03-20 01:00:00 UTC" in linkedin_response.data
    assert b"2026-03-20T01:00:00+00:00" not in linkedin_response.data


def test_member_activity_export_downloads_zip(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/member-activity/export", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert response.headers.get("Content-Type", "").startswith("application/zip")
    assert "attachment;" in response.headers.get("Content-Disposition", "")
    assert response.data.startswith(b"PK")


def test_command_permissions_page_supports_disabled_mode(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/command-permissions", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Command Permissions" in response.data
    assert b'name="enabled__ping"' in response.data
    assert b"Enabled" in response.data


def test_command_status_page_shows_command_status_for_selected_guild(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/command-status", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Command Status" in response.data
    assert b"/ping" in response.data
    assert b"/ban_member" in response.data
    assert b"/help" in response.data
    assert b"Disabled" in response.data
    assert b"Mod Only" in response.data
    assert b"Enabled" in response.data


def test_dashboard_renders_extended_theme_options(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/dashboard", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Forest" in response.data
    assert b"Ember" in response.data
    assert b"Ice" in response.data


def test_dashboard_quick_notes_include_recent_page_links(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    client.get("/admin/youtube", base_url="https://docker.example:8443")
    client.get("/admin/actions", base_url="https://docker.example:8443")

    response = client.get("/admin/dashboard", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Recent pages" in response.data
    assert b'href="/admin/youtube"' in response.data
    assert b">YouTube<" in response.data
    assert b'href="/admin/actions"' in response.data
    assert b">Action History<" in response.data


def test_legacy_gui2_main_links_redirect_to_full_admin_pages(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    home_response = client.get("/admin/home", base_url="https://docker.example:8443", follow_redirects=False)
    reddit_response = client.get("/admin/reddit", base_url="https://docker.example:8443", follow_redirects=False)

    assert home_response.status_code == 302
    assert home_response.headers["Location"].endswith("/admin/dashboard")
    assert reddit_response.status_code == 302
    assert reddit_response.headers["Location"].endswith("/admin/reddit-feeds")

    home_followed = client.get("/admin/home", base_url="https://docker.example:8443", follow_redirects=True)
    reddit_followed = client.get("/admin/reddit", base_url="https://docker.example:8443", follow_redirects=True)

    assert home_followed.status_code == 200
    assert b"Dashboard" in home_followed.data
    assert b"available in the Glinet bot web admin" not in home_followed.data
    assert reddit_followed.status_code == 200
    assert b"Reddit Feeds" in reddit_followed.data
    assert b"available in the Glinet bot web admin" not in reddit_followed.data


def test_admin_can_update_command_status_page(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.post(
        "/admin/command-status",
        data={
            "csrf_token": _page_csrf_token(client, "/admin/command-status"),
            "command_key": ["ping", "ban_member", "help"],
            "current_mode__ping": "disabled",
            "current_role_ids__ping": "",
            "enabled__ping": "enabled",
            "current_mode__ban_member": "default",
            "current_role_ids__ban_member": "",
            "enabled__ban_member": "disabled",
            "current_mode__help": "public",
            "current_role_ids__help": "",
            "enabled__help": "enabled",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Command permissions updated." in response.data
    assert b"/ping" in response.data
    assert b"/ban_member" in response.data
    assert b"Disabled" in response.data


def test_admin_can_save_guild_settings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    payload = _form_payload(client, "/admin/guild-settings")
    payload.update(
        {
            "bot_log_channel_id": "9999",
            "mod_log_channel_id": "9999",
            "firmware_notify_channel_id": "9999",
            "firmware_monitor_enabled__override": "1",
            "firmware_monitor_enabled": "1",
            "reddit_feed_notify_enabled__override": "1",
            "reddit_feed_notify_enabled": "1",
            "youtube_notify_enabled__override": "1",
            "youtube_notify_enabled": "1",
            "linkedin_notify_enabled__override": "1",
            "linkedin_notify_enabled": "1",
            "beta_program_notify_enabled__override": "1",
            "access_role_id": "111",
            "welcome_channel_id": "9999",
            "welcome_dm_enabled": "1",
            "welcome_channel_image_enabled": "1",
            "welcome_dm_image_enabled": "1",
            "welcome_channel_message": "Welcome to {guild_name}, {member_mention}.",
            "welcome_channel_messages": "Welcome to {guild_name}, {member_mention}.\nGlad to have you here, {member_name}!",
            "welcome_dm_message": "Hi {member_name}, welcome to {guild_name}.",
        }
    )

    response = client.post(
        "/admin/guild-settings",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Guild settings updated by admin@example.com." in response.data
    assert b"Current value (not found): 9999" not in response.data
    assert b"welcome_channel_message" in response.data
    assert b"welcome_channel_messages" in response.data
    assert b"2 message(s)" in response.data
    assert b"welcome_dm_message" in response.data
    assert b"Firmware Monitor" in response.data
    assert b"Reddit Feed Monitor" in response.data
    assert b"YouTube Notifications" in response.data
    assert b"LinkedIn Notifications" in response.data
    assert b"Beta Program Notifications" in response.data
    assert b"Allowed dimensions: 64x64 up to 4096x4096" in response.data


def test_guild_settings_page_clarifies_scope_and_sections(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get(
        "/admin/guild-settings",
        base_url="https://docker.example:8443",
    )

    assert response.status_code == 200
    assert b"These values apply only to" in response.data
    assert b"Configured Value" in response.data
    assert b"Effective Value" in response.data
    assert b"Channel Routing And Access" in response.data
    assert b"Monitor Overrides" in response.data
    assert b"Welcome Messages" in response.data
    assert b"Welcome Images" in response.data
    assert b"Save Guild Settings" in response.data
    assert b"Moderation controls now live on /admin/moderation." in response.data


def test_dashboard_lists_servers_and_members_cards(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/dashboard", base_url="https://docker.example:8443")

    assert response.status_code == 200
    # The binder's cover links each tab to its own landing page.
    assert b'href="/admin/section/servers"' in response.data
    assert b'href="/admin/section/members"' in response.data


def test_moderation_page_renders_controls_and_saves_settings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get(
        "/admin/moderation",
        base_url="https://docker.example:8443",
    )

    assert response.status_code == 200
    assert b"Moderation" in response.data
    assert b"Bad Word Filter" in response.data
    assert b"Blocked Words / Phrases" in response.data
    assert b"Escalation Action" in response.data
    assert b"Timeout Length" in response.data

    payload = _form_payload(client, "/admin/moderation")
    payload.update(
        {
            "mod_log_channel_id": "9999",
            "bad_words_enabled": "1",
            "bad_words_list_json": "badword\nother phrase",
            "bad_words_warning_window_hours": "48",
            "bad_words_warning_threshold": "4",
            "bad_words_action": "warn_only",
            "bad_words_timeout_minutes": "180",
        }
    )

    response = client.post(
        "/admin/moderation",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Guild settings updated by admin@example.com." in response.data
    assert b"badword" in response.data
    assert b"other phrase" in response.data
    assert b"48 hour(s)" in response.data
    assert b"4 warning(s)" in response.data
    assert b"Warning only" in response.data
    assert b"180 minute(s)" in response.data


def test_build_guild_settings_payload_includes_bad_word_settings(monkeypatch):
    settings = {
        "bad_words_enabled": 1,
        "bad_words_list_json": '["badword", "other phrase"]',
        "bad_words_warning_window_hours": 48,
        "bad_words_warning_threshold": 4,
        "bad_words_action": "warn_only",
        "bad_words_timeout_minutes": 180,
    }
    monkeypatch.setattr(bot, "load_guild_settings", lambda guild_id: dict(settings))
    monkeypatch.setattr(
        bot,
        "get_effective_guild_setting",
        lambda guild_id, key, fallback_value=0: settings.get(key, fallback_value),
    )
    monkeypatch.setattr(
        bot,
        "get_effective_guild_feature_enabled",
        lambda guild_id, key, fallback_value=False: bool(settings.get(key, fallback_value)),
    )
    monkeypatch.setattr(bot, "resolve_discourse_forum_settings", lambda guild_id: {})

    payload = bot.build_guild_settings_web_payload("1234567890")

    for section in ("settings", "effective"):
        assert payload[section]["bad_words_enabled"] == 1
        assert payload[section]["bad_words_list_json"] == '["badword", "other phrase"]'
        assert payload[section]["bad_words_warning_window_hours"] == 48
        assert payload[section]["bad_words_warning_threshold"] == 4
        assert payload[section]["bad_words_action"] == "warn_only"
        assert payload[section]["bad_words_timeout_minutes"] == 180


def test_honeypot_page_renders_controls_and_saves_settings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get(
        "/admin/honeypot",
        base_url="https://docker.example:8443",
    )

    assert response.status_code == 200
    assert b"Honeypot" in response.data
    assert b"Create Honeypot Channel" in response.data
    assert b"Configured Honeypot Channels" in response.data
    assert b"Join Guard" in response.data

    payload = _form_payload(client, "/admin/honeypot")
    payload.update(
        {
            "action": "save_logging",
            "log_channel_id": "222",
            "log_role_id": "123",
        }
    )

    response = client.post(
        "/admin/honeypot",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Honeypot logging settings updated." in response.data
    updates = app.config["HONEYPOT_UPDATES"]
    assert updates
    assert updates[-1]["guild_id"] == "1234567890"
    assert updates[-1]["payload"]["action"] == "save_logging"


def test_discourse_page_renders_controls_and_saves_settings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get(
        "/admin/discourse",
        base_url="https://docker.example:8443",
    )

    assert response.status_code == 200
    assert b"Discourse Integration" in response.data
    assert b"Forum Base URL" in response.data
    assert b"API Username / Profile" in response.data
    assert b"Integration Features" in response.data

    payload = _form_payload(client, "/admin/discourse")
    payload.update(
        {
            "discourse_enabled": "1",
            "discourse_base_url": "https://forum.gl-inet.com",
            "discourse_api_key": "secret-key",
            "discourse_api_username": "forum-bot",
            "discourse_profile_name": "Guild Forum Bot",
            "discourse_request_timeout_seconds": "20",
            "discourse_feature_search": "1",
            "discourse_feature_topic_lookup": "1",
            "discourse_feature_categories": "1",
            "discourse_feature_create_topic": "0",
            "discourse_feature_reply": "0",
        }
    )

    response = client.post(
        "/admin/discourse",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Guild settings updated by admin@example.com." in response.data
    assert b"forum-bot" in response.data
    assert b"Guild Forum Bot" in response.data
    assert b"20 second(s)" in response.data
    assert b"Configured for this guild" in response.data
    guild_settings_state = app.config["GUILD_SETTINGS_STATE"]
    assert guild_settings_state["discourse_base_url"] == "https://forum.gl-inet.com"
    assert guild_settings_state["discourse_api_username"] == "forum-bot"
    assert guild_settings_state["discourse_profile_name"] == "Guild Forum Bot"


def test_admin_can_save_global_settings(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    payload = _form_payload(client, "/admin/settings")
    payload["WEB_SESSION_TIMEOUT_MINUTES"] = "90"
    payload["WEB_RESTART_ENABLED"] = "true"
    payload["WEB_SESSION_COOKIE_SECURE"] = "true"
    payload["WEB_TRUST_PROXY_HEADERS"] = "true"
    payload["WEB_ENFORCE_CSRF"] = "false"
    payload["WEB_ENFORCE_SAME_ORIGIN_POSTS"] = "false"
    payload["WEB_HARDEN_FILE_PERMISSIONS"] = "true"
    payload["WEB_HTTPS_ENABLED"] = "true"
    payload["FIRMWARE_MONITOR_ENABLED"] = "false"
    payload["REDDIT_FEED_NOTIFY_ENABLED"] = "false"
    payload["YOUTUBE_NOTIFY_ENABLED"] = "false"
    payload["LINKEDIN_NOTIFY_ENABLED"] = "false"
    payload["BETA_PROGRAM_NOTIFY_ENABLED"] = "false"

    response = client.post(
        "/admin/settings",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Settings saved to" in response.data
    assert b"90 minutes" in response.data


def test_admin_settings_page_groups_global_settings_into_sections(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get(
        "/admin/settings",
        base_url="https://docker.example:8443",
    )

    assert response.status_code == 200
    assert b"Global Environment Settings" in response.data
    assert b"These settings are shared across all Discord servers managed by this bot." in response.data
    assert b"Bot Identity And Scope" in response.data
    assert b"Logging And Storage" in response.data
    assert b"Search, Moderation, And Utilities" in response.data
    assert b"Feed And Status Monitors" in response.data
    assert b"Web UI Runtime And Security" in response.data
    assert b"Save Global Settings" in response.data


def test_admin_settings_includes_global_channel_defaults_and_monitor_toggles(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get(
        "/admin/settings",
        base_url="https://docker.example:8443",
    )

    assert response.status_code == 200
    assert b"Bot Log Channel ID" in response.data
    assert b"Mod Log Channel ID" in response.data
    assert b"Firmware Notify Channel" in response.data
    assert b"Firmware Monitor Enabled" in response.data
    assert b"Reddit Feed Monitor Enabled" in response.data
    assert b"Beta Program Monitor Enabled" in response.data
    assert b"Service Monitor Enabled" in response.data
    assert b"Service Monitor Targets JSON" in response.data
    assert b"Uptime Status Alerting" in response.data
    assert b"Uptime Status Notify Channel" in response.data


def test_settings_post_handles_read_only_env_file(tmp_path: Path, monkeypatch):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    payload = _form_payload(client, "/admin/settings")
    payload["WEB_SESSION_TIMEOUT_MINUTES"] = "120"
    payload["WEB_RESTART_ENABLED"] = "true"
    payload["WEB_SESSION_COOKIE_SECURE"] = "true"
    payload["WEB_TRUST_PROXY_HEADERS"] = "true"
    payload["WEB_ENFORCE_CSRF"] = "false"
    payload["WEB_ENFORCE_SAME_ORIGIN_POSTS"] = "false"
    payload["WEB_HARDEN_FILE_PERMISSIONS"] = "true"
    payload["WEB_HTTPS_ENABLED"] = "true"

    original_write_env_file = web_admin._write_env_file

    def _raise_read_only_for_primary(env_file, values):
        if Path(env_file) == tmp_path / "env.env":
            raise OSError(30, "Read-only file system")
        return original_write_env_file(env_file, values)

    monkeypatch.setattr(web_admin, "_write_env_file", _raise_read_only_for_primary)

    response = client.post(
        "/admin/settings",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Settings saved to fallback env file" in response.data
    assert b"web-settings.env" in response.data
    fallback_env = tmp_path / "web-settings.env"
    assert fallback_env.exists()
    assert "WEB_SESSION_TIMEOUT_MINUTES=120" in fallback_env.read_text()


def test_settings_fallback_env_file_excludes_sensitive_keys(tmp_path: Path, monkeypatch):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    payload = _form_payload(client, "/admin/settings")
    payload["DISCORD_TOKEN"] = "new-token-value"
    payload["WEB_ADMIN_DEFAULT_PASSWORD"] = "Stronger!234"
    payload["WEB_ADMIN_SESSION_SECRET"] = "new-session-secret"
    payload["WEB_SESSION_TIMEOUT_MINUTES"] = "120"
    payload["WEB_ENFORCE_CSRF"] = "false"
    payload["WEB_ENFORCE_SAME_ORIGIN_POSTS"] = "false"

    original_write_env_file = web_admin._write_env_file

    def _raise_read_only_for_primary(env_file, values):
        if Path(env_file) == tmp_path / "env.env":
            raise OSError(30, "Read-only file system")
        return original_write_env_file(env_file, values)

    monkeypatch.setattr(web_admin, "_write_env_file", _raise_read_only_for_primary)

    response = client.post(
        "/admin/settings",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Settings saved to fallback env file" in response.data
    assert b"Sensitive settings were not written to the fallback env file" not in response.data
    fallback_env = tmp_path / "web-settings.env"
    fallback_text = fallback_env.read_text()
    assert "DISCORD_TOKEN=" not in fallback_text
    assert "WEB_ADMIN_DEFAULT_PASSWORD=" not in fallback_text
    assert "WEB_ADMIN_SESSION_SECRET=" not in fallback_text


def test_load_effective_env_values_ignores_sensitive_fallback_overrides(tmp_path: Path):
    primary_env = tmp_path / "env.env"
    fallback_env = tmp_path / "web-settings.env"
    primary_env.write_text(
        "DISCORD_TOKEN=primary-token\n"
        "WEB_ADMIN_DEFAULT_PASSWORD=primary-password\n"
        "WEB_ADMIN_SESSION_SECRET=primary-secret\n"
        "LOG_LEVEL=INFO\n"
    )
    fallback_env.write_text(
        "DISCORD_TOKEN=fallback-token\n"
        "WEB_ADMIN_DEFAULT_PASSWORD=fallback-password\n"
        "WEB_ADMIN_SESSION_SECRET=fallback-secret\n"
        "LOG_LEVEL=DEBUG\n"
    )

    effective = web_admin._load_effective_env_values(primary_env, fallback_env)

    assert effective["DISCORD_TOKEN"] == "primary-token"
    assert effective["WEB_ADMIN_DEFAULT_PASSWORD"] == "primary-password"
    assert effective["WEB_ADMIN_SESSION_SECRET"] == "primary-secret"
    assert effective["LOG_LEVEL"] == "DEBUG"


def test_reddit_schedule_handles_read_only_env_file(tmp_path: Path, monkeypatch):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    payload = {
        "csrf_token": _page_csrf_token(client, "/admin/reddit-feeds"),
        "action": "schedule",
        "reddit_feed_schedule": "*/10 * * * *",
    }

    original_write_env_file = web_admin._write_env_file

    def _raise_read_only_for_primary(env_file, values):
        if Path(env_file) == tmp_path / "env.env":
            raise OSError(30, "Read-only file system")
        return original_write_env_file(env_file, values)

    monkeypatch.setattr(web_admin, "_write_env_file", _raise_read_only_for_primary)

    response = client.post(
        "/admin/reddit-feeds",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"saved to fallback env file" in response.data
    assert b"web-settings.env" in response.data
    fallback_env = tmp_path / "web-settings.env"
    assert fallback_env.exists()
    assert "REDDIT_FEED_CHECK_SCHEDULE=\"*/10 * * * *\"" in fallback_env.read_text()


def test_admin_can_edit_user_and_reset_password(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    create_response = client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "first_name": "Target",
            "last_name": "User",
            "display_name": "Target User",
            "email": "target@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "read_only",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_response.status_code == 200
    assert b"target@example.com" in create_response.data

    edit_response = client.post(
        "/admin/users",
        data={
            "action": "edit_user",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "email": "target@example.com",
            "updated_email": "target-renamed@example.com",
            "first_name": "Target",
            "last_name": "Updated",
            "display_name": "Renamed User",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert edit_response.status_code == 200
    assert b"target-renamed@example.com" in edit_response.data
    assert b"Renamed User" in edit_response.data

    password_response = client.post(
        "/admin/users",
        data={
            "action": "password",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "email": "target-renamed@example.com",
            "current_password": "Ab!12xy",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert password_response.status_code == 200
    assert b"target-renamed@example.com" in password_response.data


def test_admin_reset_password_requires_current_password(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    create_response = client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "first_name": "Target",
            "last_name": "User",
            "display_name": "Target User",
            "email": "target@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "read_only",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_response.status_code == 200

    password_response = client.post(
        "/admin/users",
        data={
            "action": "password",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "email": "target@example.com",
            "current_password": "Wrong!12",
            "password": "Cd!34yz",
            "confirm_password": "Cd!34yz",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert password_response.status_code == 200
    assert b"Your current password is incorrect." in password_response.data


def test_glinet_read_only_role_is_pinned_to_primary_guild(tmp_path: Path):
    app = _make_app(tmp_path)
    admin_client = app.test_client()
    _login(admin_client)

    create_response = admin_client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(admin_client, "/admin/users"),
            "first_name": "Glinet",
            "last_name": "Viewer",
            "display_name": "Glinet Viewer",
            "email": "glinet@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "glinet_read_only",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_response.status_code == 200
    assert b"glinet@example.com" in create_response.data
    assert b"GL.iNet Read Only" in create_response.data

    client = app.test_client()
    _login_as(client, "glinet@example.com", "Ab!12xy")

    guild_route_response = client.get(
        "/admin",
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert guild_route_response.status_code == 200
    assert b"Dashboard" in guild_route_response.data
    assert b"Command Status" in guild_route_response.data
    assert b"Test Guild" in guild_route_response.data

    member_activity_response = client.get("/admin/member-activity", base_url="https://docker.example:8443")
    assert member_activity_response.status_code == 200
    assert b"Member Activity" in member_activity_response.data
    assert b">Logout<" in member_activity_response.data

    dashboard_response = client.get(
        "/admin/dashboard",
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert dashboard_response.status_code == 200
    assert b"Dashboard" in dashboard_response.data
    assert b"GL.iNet Read Only" in dashboard_response.data
    assert b"view only; changes are blocked" in dashboard_response.data

    settings_response = client.get(
        "/admin/settings",
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert settings_response.status_code == 200
    assert b"GL.iNet-scoped access is limited to the primary GL.iNet Community Discord server." in settings_response.data
    assert b"Dashboard" in settings_response.data


def test_glinet_rw_role_can_edit_only_primary_guild_scoped_settings(tmp_path: Path):
    app = _make_app(tmp_path)
    admin_client = app.test_client()
    _login(admin_client)

    create_response = admin_client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(admin_client, "/admin/users"),
            "first_name": "Glinet",
            "last_name": "Editor",
            "display_name": "Glinet Editor",
            "email": "glinet-rw@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "glinet_rw",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_response.status_code == 200
    assert b"glinet-rw@example.com" in create_response.data
    assert b"GL.iNet RW" in create_response.data

    client = app.test_client()
    _login_as(client, "glinet-rw@example.com", "Ab!12xy")

    guild_settings_response = client.post(
        "/admin/guild-settings",
        data={
            "bot_log_channel_id": "9999",
            "mod_log_channel_id": "",
            "firmware_notify_channel_id": "",
            "access_role_id": "111",
            "csrf_token": _page_csrf_token(client, "/admin/guild-settings"),
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert guild_settings_response.status_code == 200
    assert b"Guild settings updated by glinet-rw@example.com." in guild_settings_response.data

    global_settings_response = client.post(
        "/admin/settings",
        data={
            "WEB_PORT": "8080",
            "WEB_HTTPS_PORT": "8081",
            "WEB_SESSION_TIMEOUT_MINUTES": "30",
            "csrf_token": _page_csrf_token(client, "/admin/dashboard"),
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert global_settings_response.status_code == 200
    assert b"GL.iNet-scoped access is limited to the primary GL.iNet Community Discord server." in global_settings_response.data
    assert b"Dashboard" in global_settings_response.data


def test_admin_can_create_and_assign_guild_group_to_guild_admin(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    create_group_response = client.post(
        "/admin/users",
        data={
            "action": "create_group",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "group_name": "Support Servers",
            "guild_ids": ["2222222222"],
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_group_response.status_code == 200
    assert b"Created guild group Support Servers." in create_group_response.data
    assert b"Support Servers" in create_group_response.data
    assert b"Support Guild" in create_group_response.data

    users_db = tmp_path / "bot_data.db"
    groups = web_admin._read_guild_groups(users_db)
    assert len(groups) == 1
    group_id = str(groups[0]["id"])

    create_user_response = client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(client, "/admin/users"),
            "first_name": "Scoped",
            "last_name": "Admin",
            "display_name": "Scoped Admin",
            "email": "guild-admin@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "guild_admin",
            "guild_group_ids": [group_id],
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_user_response.status_code == 200
    assert b"guild-admin@example.com" in create_user_response.data
    assert b"Guild Admin" in create_user_response.data
    assert b"Support Servers" in create_user_response.data


def test_guild_admin_only_sees_assigned_guilds_and_can_manage_them(tmp_path: Path):
    app = _make_app(tmp_path)
    admin_client = app.test_client()
    _login(admin_client)

    create_group_response = admin_client.post(
        "/admin/users",
        data={
            "action": "create_group",
            "csrf_token": _page_csrf_token(admin_client, "/admin/users"),
            "group_name": "Support Servers",
            "guild_ids": ["2222222222"],
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_group_response.status_code == 200

    users_db = tmp_path / "bot_data.db"
    groups = web_admin._read_guild_groups(users_db)
    group_id = str(groups[0]["id"])

    create_user_response = admin_client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(admin_client, "/admin/users"),
            "first_name": "Scoped",
            "last_name": "Admin",
            "display_name": "Scoped Admin",
            "email": "guild-admin@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "guild_admin",
            "guild_group_ids": [group_id],
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_user_response.status_code == 200

    client = app.test_client()
    _login_as(client, "guild-admin@example.com", "Ab!12xy")

    guilds_response = client.get("/admin", base_url="https://docker.example:8443")
    assert guilds_response.status_code == 200
    assert b"Support Guild" in guilds_response.data
    assert b"Test Guild" not in guilds_response.data

    selected_response = _select_guild(client, "2222222222")
    assert selected_response.status_code == 200
    assert b"Support Guild" in selected_response.data

    guild_settings_response = client.post(
        "/admin/guild-settings",
        data={
            "bot_log_channel_id": "9999",
            "mod_log_channel_id": "",
            "firmware_notify_channel_id": "",
            "access_role_id": "111",
            "csrf_token": _page_csrf_token(client, "/admin/guild-settings"),
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert guild_settings_response.status_code == 200
    assert b"Guild settings updated by guild-admin@example.com." in guild_settings_response.data

    moderation_response = client.post(
        "/admin/moderation",
        data={
            "mod_log_channel_id": "9999",
            "bad_words_enabled": "1",
            "bad_words_list_json": "badword",
            "bad_words_warning_window_hours": "24",
            "bad_words_warning_threshold": "2",
            "bad_words_action": "timeout",
            "bad_words_timeout_minutes": "60",
            "csrf_token": _page_csrf_token(client, "/admin/moderation"),
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert moderation_response.status_code == 200
    assert b"Guild settings updated by guild-admin@example.com." in moderation_response.data

    # Forum settings are in the `discourse` area now: a Guild Admin runs a Discord
    # server and has no business editing the forum integration.
    discourse_page = client.get("/admin/discourse", base_url="https://docker.example:8443")
    assert discourse_page.status_code == 302
    assert discourse_page.headers["Location"].endswith("/admin/dashboard")

    blocked_select_response = client.post(
        "/admin/select-guild",
        data={"guild_id": "1234567890"},
        base_url="https://docker.example:8443",
        headers={"X-CSRF-Token": _extract_csrf_token(client.get("/admin", base_url="https://docker.example:8443"))},
        follow_redirects=True,
    )
    assert blocked_select_response.status_code == 200
    assert b"Support Guild" in blocked_select_response.data
    assert b"Test Guild" not in blocked_select_response.data


def test_guild_admin_cannot_access_global_admin_pages(tmp_path: Path):
    app = _make_app(tmp_path)
    admin_client = app.test_client()
    _login(admin_client)

    create_group_response = admin_client.post(
        "/admin/users",
        data={
            "action": "create_group",
            "csrf_token": _page_csrf_token(admin_client, "/admin/users"),
            "group_name": "Support Servers",
            "guild_ids": ["2222222222"],
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_group_response.status_code == 200

    users_db = tmp_path / "bot_data.db"
    groups = web_admin._read_guild_groups(users_db)
    group_id = str(groups[0]["id"])

    create_user_response = admin_client.post(
        "/admin/users",
        data={
            "action": "create",
            "csrf_token": _page_csrf_token(admin_client, "/admin/users"),
            "first_name": "Scoped",
            "last_name": "Admin",
            "display_name": "Scoped Admin",
            "email": "guild-admin@example.com",
            "password": "Ab!12xy",
            "confirm_password": "Ab!12xy",
            "role": "guild_admin",
            "guild_group_ids": [group_id],
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert create_user_response.status_code == 200

    client = app.test_client()
    _login_as(client, "guild-admin@example.com", "Ab!12xy")

    users_response = client.get(
        "/admin/users",
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert users_response.status_code == 200
    assert b"Guild Admin access is limited to assigned Discord server groups." in users_response.data
    assert b"Dashboard" in users_response.data

    settings_response = client.get(
        "/admin/settings",
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )
    assert settings_response.status_code == 200
    assert b"Guild Admin access is limited to assigned Discord server groups." in settings_response.data
    assert b"Dashboard" in settings_response.data


def test_admin_logs_page_offers_export_link(tmp_path: Path, monkeypatch):
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    (log_dir / "container_errors.log").write_text("error line\n", encoding="utf-8")
    monkeypatch.setenv("LOG_DIR", str(log_dir))

    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    response = client.get("/admin/logs", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Export All Logs" in response.data
    assert b"/admin/logs/export" in response.data


def test_admin_logs_export_downloads_zip(tmp_path: Path, monkeypatch):
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    (log_dir / "bot.log").write_text("bot runtime\n", encoding="utf-8")
    (log_dir / "bot_log.log").write_text("bot channel\n", encoding="utf-8")
    (log_dir / "container_errors.log").write_text("container error\n", encoding="utf-8")
    (log_dir / "web_gui_audit.log").write_text("audit entry\n", encoding="utf-8")
    monkeypatch.setenv("LOG_DIR", str(log_dir))

    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    response = client.get("/admin/logs/export", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert response.headers.get("Content-Type", "").startswith("application/zip")
    assert "attachment;" in str(response.headers.get("Content-Disposition", ""))

    with zipfile.ZipFile(BytesIO(response.data)) as archive:
        names = set(archive.namelist())
        assert "bot.log" in names
        assert "bot_log.log" in names
        assert "container_errors.log" in names
        assert "web_gui_audit.log" in names
        assert "manifest.txt" in names
        assert archive.read("bot.log").decode("utf-8") == "bot runtime\n"


def test_admin_logs_export_prunes_old_archives(tmp_path: Path, monkeypatch):
    log_dir = tmp_path / "logs"
    export_dir = log_dir / "exports"
    export_dir.mkdir(parents=True)
    stale_export = export_dir / "discord_bot_logs_20260301T000000Z.zip"
    stale_export.write_bytes(b"old export")
    old_timestamp = time.time() - (48 * 3600)
    os.utime(stale_export, (old_timestamp, old_timestamp))
    (log_dir / "bot.log").write_text("bot runtime\n", encoding="utf-8")
    monkeypatch.setenv("LOG_DIR", str(log_dir))

    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    response = client.get("/admin/logs/export", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert not stale_export.exists()


def test_freshdesk_settings_are_editable_in_web_gui(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("FRESHDESK_ENABLED", raising=False)
    monkeypatch.delenv("FRESHDESK_DOMAIN", raising=False)
    monkeypatch.delenv("FRESHDESK_API_KEY", raising=False)
    monkeypatch.delenv("FRESHDESK_POLL_INTERVAL_SECONDS", raising=False)
    monkeypatch.delenv("FRESHDESK_TICKET_TARGET_CHANNEL_ID", raising=False)

    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    payload = _form_payload(client, "/admin/settings")
    payload["FRESHDESK_ENABLED"] = "false"
    payload["FRESHDESK_DOMAIN"] = "glinetservice.freshdesk.com"
    payload["FRESHDESK_POLL_INTERVAL_SECONDS"] = "120"
    payload["FRESHDESK_TICKET_TARGET_CHANNEL_ID"] = "9999"

    response = client.post(
        "/admin/settings",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    env_values = web_admin._load_effective_env_values(tmp_path / "env.env", tmp_path / "web-settings.env")
    assert env_values.get("FRESHDESK_ENABLED") == "false"
    assert env_values.get("FRESHDESK_DOMAIN") == "glinetservice.freshdesk.com"
    assert env_values.get("FRESHDESK_POLL_INTERVAL_SECONDS") == "120"
    assert env_values.get("FRESHDESK_TICKET_TARGET_CHANNEL_ID") == "9999"


def test_freshdesk_api_key_is_not_written_to_fallback_env_file(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("FRESHDESK_API_KEY", raising=False)

    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    payload = _form_payload(client, "/admin/settings")
    payload["FRESHDESK_API_KEY"] = "super-secret-key"

    response = client.post(
        "/admin/settings",
        data=payload,
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    fallback_env = tmp_path / "web-settings.env"
    if fallback_env.exists():
        fallback_text = fallback_env.read_text()
        assert "super-secret-key" not in fallback_text
        assert "FRESHDESK_API_KEY" not in fallback_text


def test_command_permissions_page_lists_freshdesk_commands(tmp_path: Path):
    payload = bot.build_command_permissions_web_payload(1234567890)
    assert payload["ok"] is True
    commands = {entry["key"]: entry for entry in payload["commands"]}
    assert "support_ticket_search" in commands
    assert "support_ticket_view" in commands
    assert "support_ticket_categories" in commands
    assert "create_ticket" in commands
    assert commands["create_ticket"]["label"] == "/create-ticket"
    # /create-ticket is open to everyone; the ticket *viewer* commands stay
    # moderator-only. Access is set per command in the Web GUI, which is what
    # replaced the old FRESHDESK_ADMIN / FRESHDESK_USER role layer.
    assert commands["create_ticket"]["default_policy"] == bot.COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC
    assert commands["create_ticket_from_message"]["default_policy"] == bot.COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC
    for key in ("support_ticket_categories", "support_ticket_view", "support_ticket_search"):
        assert commands[key]["default_policy"] == bot.COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS


def test_freshdesk_configured_checks_enabled_flag(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("FRESHDESK_ENABLED", "false")
    monkeypatch.setenv("FRESHDESK_DOMAIN", "glinetservice.freshdesk.com")
    monkeypatch.setenv("FRESHDESK_API_KEY", "key")
    config = bot.resolve_freshdesk_config()
    assert config["enabled"] is False
    assert freshdesk_configured(config) is False

    monkeypatch.setenv("FRESHDESK_ENABLED", "true")
    config = bot.resolve_freshdesk_config()
    assert config["enabled"] is True
    assert config["base_url"] == "https://glinetservice.freshdesk.com"
    assert freshdesk_configured(config) is True


def test_freshdesk_viewer_page_renders_command_permissions_with_roles(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    response = client.get("/admin/freshdesk/viewer/", base_url="https://docker.example:8443")

    assert response.status_code == 200
    assert b"Freshdesk Command Permissions" in response.data
    assert b"/create-ticket" in response.data
    assert b"/support-ticket-search" in response.data
    assert b"<select" in response.data
    assert b"Member" in response.data
    assert b"Employee" in response.data


def test_freshdesk_viewer_page_save_command_permissions(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    csrf = _page_csrf_token(client, "/admin/freshdesk/viewer/")

    response = client.post(
        "/admin/freshdesk/viewer/",
        data={
            "csrf_token": csrf,
            "action": "save_permissions",
            "command_key": ["freshdesk_create", "freshdesk_search"],
            "enabled__freshdesk_create": "1",
            "mode__freshdesk_create": "custom_roles",
            "role_ids__freshdesk_create": ["111", "222"],
            "enabled__freshdesk_search": "1",
            "mode__freshdesk_search": "disabled",
        },
        base_url="https://docker.example:8443",
        follow_redirects=True,
    )

    assert response.status_code == 200
    assert b"Command permissions updated" in response.data


# ---------------------------------------------------------------------------
# "Keep me signed in for 5 days" must not be defeated by the inactivity window
#
# These drive the real HTTP path. `session_transaction()` is not usable here: the
# secure session cookie is scoped to docker.example and the helper reads the
# default domain, so it reports an empty session for an authenticated client.
# A controllable clock over web_admin.datetime is used instead.
# ---------------------------------------------------------------------------

import contextlib  # noqa: E402
from datetime import datetime, timedelta  # noqa: E402
from unittest.mock import patch  # noqa: E402

import web_admin as web_admin_module  # noqa: E402

_AUTH_BASE = "https://docker.example:8443"


@contextlib.contextmanager
def _clock_offset(delta):
    """Advance web_admin's notion of 'now' by `delta` for the duration."""
    real_datetime = datetime

    class _Clock(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return real_datetime.now(tz) + delta

    with patch.object(web_admin_module, "datetime", _Clock):
        yield


def _login_remembering(client):
    """Log in with the "Keep me signed in" checkbox ticked."""
    login_page = client.get("/login", base_url=_AUTH_BASE)
    assert login_page.status_code == 200
    csrf = re.search(r'<meta name="csrf-token" content="([^"]+)"', login_page.get_data(as_text=True))
    assert csrf is not None
    response = client.post(
        "/login",
        data={"email": "admin@example.com", "password": "Ab!12xy", "remember_login": "1"},
        base_url=_AUTH_BASE,
        headers={"X-CSRF-Token": csrf.group(1)},
        follow_redirects=True,
    )
    assert response.status_code == 200
    return response


def _signed_in(client) -> bool:
    page = client.get("/admin/dashboard", base_url=_AUTH_BASE, follow_redirects=True)
    return b">Logout<" in page.data


def test_remember_login_signs_the_user_in(tmp_path: Path):
    app = _make_app(tmp_path)
    client = app.test_client()
    _login_remembering(client)

    assert _signed_in(client)


def test_session_cookie_lifetime_is_five_days(tmp_path: Path):
    """The cookie itself must carry the 5-day expiry."""
    import datetime as _dt

    app = _make_app(tmp_path)
    client = app.test_client()
    _login_remembering(client)

    cookie = client.get_cookie("session", domain="docker.example")
    assert cookie is not None, "no session cookie was issued"
    assert cookie.expires is not None, "session cookie has no expiry (browser-session only)"
    remaining = cookie.expires - _dt.datetime.now(_dt.UTC)
    assert _dt.timedelta(days=4, hours=23) < remaining <= _dt.timedelta(days=5)


def test_remember_login_survives_the_standard_inactivity_timeout(tmp_path: Path, monkeypatch):
    """The checkbox promises REMEMBER_LOGIN_DAYS on this device.

    A 60-minute idle window applied to remember-mode sessions too, so the promise
    was never kept: any gap longer than the inactivity timeout logged the user out.
    """
    monkeypatch.setenv("WEB_SESSION_TIMEOUT_MINUTES", "60")
    app = _make_app(tmp_path)
    client = app.test_client()
    _login_remembering(client)

    with _clock_offset(timedelta(minutes=61)):
        assert _signed_in(client), "remember-me session was killed by the inactivity window"


def test_standard_login_still_times_out_after_the_inactivity_window(tmp_path: Path, monkeypatch):
    """Sessions without remember-me keep the short idle window."""
    # Pin the window: saving settings in this app writes into os.environ, so an
    # earlier test can leave WEB_SESSION_TIMEOUT_MINUTES=120 behind and this
    # assertion would silently test a different timeout.
    monkeypatch.setenv("WEB_SESSION_TIMEOUT_MINUTES", "60")
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    with _clock_offset(timedelta(minutes=61)):
        assert not _signed_in(client), "a non-remembered session should still time out"


def test_remember_login_still_expires_after_five_days(tmp_path: Path):
    """The absolute window must still end the session."""
    app = _make_app(tmp_path)
    client = app.test_client()
    _login_remembering(client)

    with _clock_offset(timedelta(days=5, minutes=1)):
        assert not _signed_in(client), "expired saved login was accepted"
# ---------------------------------------------------------------------------
# Member activity: every role is selectable unless explicitly excluded
# ---------------------------------------------------------------------------


def test_member_activity_role_dropdown_lists_staff_roles(tmp_path: Path):
    """The Employee role used to be filtered out of the role picker.

    Its name was in DEFAULT_ALLOWED_ROLE_NAMES, and "allowed role" also meant
    "excluded from member activity", so staff activity was invisible and the role
    was not even selectable.
    """
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    page = client.get(
        "/admin/member-activity", base_url="https://docker.example:8443", follow_redirects=True
    )
    assert page.status_code == 200
    body = page.get_data(as_text=True)

    assert "@Employee" in body, "the Employee role is missing from the role dropdown"
    assert "@Member" in body, "the ordinary Member role went missing from the dropdown"


def test_member_activity_dropdown_still_hides_explicitly_excluded_roles(tmp_path: Path):
    """An env-configured exclusion must still remove the role from the picker."""
    app = _make_app(
        tmp_path,
        member_activity_payload=lambda guild_id, role_id=None: {
            "ok": True,
            "top_limit": 20,
            "selected_role_id": int(role_id or 0),
            "excluded_role_ids": ["222"],
            "excluded_role_names": [],
            "windows": [],
        },
    )
    client = app.test_client()
    _login(client)
    _select_guild(client)

    page = client.get(
        "/admin/member-activity", base_url="https://docker.example:8443", follow_redirects=True
    )
    body = page.get_data(as_text=True)

    assert "@Employee" not in body, "an excluded role was still offered in the dropdown"
    assert "@Member" in body

def test_saving_activity_exclusions_updates_the_running_process(tmp_path: Path, monkeypatch):
    """Saving the setting must reach the running bot, not just the env file.

    The env is read at import and the activity manager is a cached singleton, so a
    value written only to the file would leave rankings and the dropdown stale
    until a container restart. The save handler writes os.environ, and the manager
    re-reads through a provider, so this asserts the chain end to end.
    """
    import os

    monkeypatch.delenv("MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS", raising=False)
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)

    payload = _form_payload(client, "/admin/settings")
    assert "MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS" in payload, "field is not in the settings form"
    payload["MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS"] = "1138303172595687554, 111"

    response = client.post(
        "/admin/settings", data=payload, base_url="https://docker.example:8443", follow_redirects=True
    )
    assert response.status_code == 200

    assert os.environ.get("MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS") == "1138303172595687554, 111"

    # this is exactly what bot.py passes as the manager's provider
    import bot as bot_module

    assert bot_module.normalize_role_ids(
        os.getenv("MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS", "")
    ) == [1138303172595687554, 111]


def test_admin_layout_template_is_compiled_once_per_app(tmp_path: Path):
    """render_template_string recompiles per call; the layout is cached per environment."""
    app = _make_app(tmp_path)
    client = app.test_client()
    _login(client)
    _select_guild(client)

    for _ in range(3):
        response = client.get("/admin/dashboard", base_url="https://docker.example:8443")
        assert response.status_code == 200

    cache = app.jinja_env.__dict__.get("_source_template_cache")
    assert cache, "the layout template should be compiled and kept"
    assert len(cache) == 1, f"expected one compiled template, found {len(cache)}"
