from __future__ import annotations

import asyncio
import base64
import binascii
import concurrent.futures
import contextlib
import hashlib
import http.client
import io
import json
import logging
import os
import re
import secrets
import sqlite3
import sys
import threading
import time
import urllib.parse
import warnings
from collections import deque
from datetime import UTC, datetime, timedelta
from difflib import SequenceMatcher
from html import unescape
from logging.handlers import TimedRotatingFileHandler
from typing import TYPE_CHECKING
from urllib.parse import urljoin

import discord
import requests
import urllib3

# bs4 is imported lazily at each call site: it costs ~80ms and every user of
# it is a scrape that runs on a schedule, never during startup.
from croniter import croniter
from cryptography.fernet import Fernet, InvalidToken
from defusedxml import ElementTree as ET
from discord import app_commands
from discord.ext import commands
from dotenv import dotenv_values, load_dotenv

from app.http_client import get

if TYPE_CHECKING:
    from app.tickets import TicketStore

from app import discourse_stats
from app.activity_options import parse_int_set as parse_member_activity_excluded_role_ids
from app.automod import (
    AutomodConfig,
    MessageTracker,
    RegexRule,
)
from app.automod import evaluate as evaluate_automod
from app.automod import is_exempt as automod_is_exempt
from app.automod import normalise_text as normalise_automod_text
from app.automod_settings import normalize_automod, normalize_ladder, normalize_raid
from app.beta_programs import (
    fetch_beta_testing_programs as fetch_beta_testing_programs_impl,
)
from app.beta_programs import (
    parse_beta_program_snapshot_json as parse_beta_program_snapshot_json_impl,
)
from app.beta_programs import (
    serialize_beta_program_snapshot as serialize_beta_program_snapshot_impl,
)
from app.discourse_announcements import (
    DEFAULT_FORUM_ANNOUNCEMENT_CATEGORY_PATH,
    fetch_announcement_category_html,
    load_announcement_seen_topic_ids,
    mark_announcement_topic_posted,
    parse_announcement_topics,
)
from app.discourse_api import (
    DiscourseApiError,
    DiscourseNotFoundError,
    DiscourseRateLimitError,
    _raise_for_discourse_status,
    build_discourse_headers,
    clean_discourse_text,
    fetch_discourse_categories,
    fetch_discourse_category_topics,
    fetch_discourse_tag_topics,
    fetch_discourse_tags,
    fetch_discourse_topic,
    fetch_discourse_user,
    search_discourse_topics,
)
from app.discourse_integration import (
    DISCOURSE_DEFAULT_FEATURES,
    DISCOURSE_FEATURE_SEARCH,
    normalize_discourse_override,
    parse_discourse_features,
)
from app.discourse_query import build_discourse_query
from app.escalation import ACTION_BAN, ACTION_KICK, ACTION_TIMEOUT, parse_ladder
from app.escalation import decide as decide_escalation
from app.feed_web_callbacks import FeedWebCallbacks
from app.forum_monitor import (
    FORUM_MONITOR_CATEGORIES,
    search_forum,
)
from app.forum_tag_web_callbacks import ForumTagWebCallbacks
from app.freshdesk_api import (
    FreshdeskApiError,
    FreshdeskRateLimitError,
    create_freshdesk_ticket,
    fetch_freshdesk_ticket,
    find_freshdesk_group_by_name,
    list_freshdesk_solution_categories,
    search_freshdesk_tickets,
)
from app.guild_archive import GuildArchiveManager
from app.guild_state import GuildStateManager
from app.help_content import build_help_message_for_command as build_help_content_message_for_command
from app.honeypot import (
    HONEYPOT_ACTION_BAN,
    HONEYPOT_ACTION_ROLE,
    HONEYPOT_ACTION_SOFTBAN,
    HONEYPOT_ACTION_TIMEOUT,
    HONEYPOT_DEFAULT_ACTION,
    HONEYPOT_DEFAULT_DELETE_MESSAGE_DAYS,
    HONEYPOT_DEFAULT_JOIN_ACCOUNT_AGE_HOURS,
    HONEYPOT_DEFAULT_TIMEOUT_HOURS,
    clamp_honeypot_delete_message_days,
    clamp_honeypot_join_account_age_hours,
    clamp_honeypot_timeout_hours,
    format_honeypot_join_guard_summary,
    format_honeypot_summary,
    normalize_honeypot_action,
)
from app.image_metadata import (
    detect_image_metadata,
)
from app.irc_bridge_service import IRCBridgeService
from app.irc_bridge_types import IRCChannelMapping, IRCServerConfig
from app.member_activity import MemberActivityManager
from app.member_activity_backfill import (
    compute_missing_ranges as compute_member_activity_backfill_missing_ranges,
)
from app.member_activity_backfill import (
    extract_completed_ranges as extract_member_activity_backfill_completed_ranges,
)
from app.member_activity_backfill import (
    parse_backfill_since as parse_member_activity_backfill_since,
)
from app.member_activity_backfill import (
    state_key as member_activity_backfill_state_key,
)
from app.member_links import (
    STATUS_APPROVED,
    ForumLinkConflict,
    approve_link,
    bio_confirms_discord_id,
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
from app.moderation_cases import cases_to_csv, query_cases
from app.moderation_runtime import apply_bad_word_moderation as apply_bad_word_moderation_impl
from app.moderation_tools import (
    add_note,
    add_warning,
    build_history,
    clear_warnings,
    delete_note,
    format_history_text,
    get_case,
    list_notes,
    list_warnings,
    update_case_reason,
)
from app.raid_guard import RAID, JoinTracker, RaidConfig, evaluate_join
from app.reaction_role_web_callbacks import ReactionRolesWebCallbacks
from app.reaction_roles import (
    delete_reaction_role_mapping as delete_reaction_role_mapping_impl,
)
from app.reaction_roles import (
    find_reaction_role_mapping as find_reaction_role_mapping_impl,
)
from app.reaction_roles import (
    is_usable_reaction_emoji,
    normalize_reaction_role_emoji,
    normalize_reaction_role_message_id,
    reaction_role_emoji_key_from_payload,
)
from app.reaction_roles import (
    list_reaction_role_mappings as list_reaction_role_mappings_impl,
)
from app.reaction_roles import (
    load_reaction_roles as load_reaction_roles_impl,
)
from app.reaction_roles import (
    save_reaction_role_mapping as save_reaction_role_mapping_impl,
)
from app.reaction_roles import (
    set_reaction_role_mapping_status as set_reaction_role_mapping_status_impl,
)
from app.reaction_roles_schema import ensure_reaction_roles_schema_locked
from app.reddit_api_client import (
    RedditApiError,
    RedditAuthError,
    RedditRateLimitError,
    is_reddit_oauth_configured,
    post_reddit_comment,
)
from app.role_access_schema import ensure_role_access_schema_locked
from app.role_access_web_callbacks import RoleAccessWebCallbacks
from app.service_monitor import (
    format_service_monitor_transition_message,
    normalize_service_monitor_targets,
    run_service_monitor_check,
)
from app.shared_bans import add_ban as add_shared_ban
from app.shared_bans import get_ban as get_shared_ban
from app.shared_bans import list_bans as list_shared_bans
from app.shared_bans import remove_ban as remove_shared_ban
from app.translate import get_lang_for_flag, translate_text
from app.translate_channels import AutoTranslateChannelStore
from app.uptime_status import (
    UptimeStatusAuthError,
    build_uptime_source_config,
    default_uptime_api_key,
    raise_uptime_http_error,
)
from app.uptime_status import (
    fetch_uptime_snapshot as fetch_uptime_snapshot_impl,
)
from app.uptime_status import (
    format_uptime_summary as format_uptime_summary_impl,
)
from app.welcome_messages import send_configured_welcome_messages as send_configured_welcome_messages_impl
from app.youtube_monitor import YouTubeFeedError, build_youtube_feed_error
from web_admin import start_web_admin_interface


def ensure_process_utc_timezone():
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()


ensure_process_utc_timezone()
load_dotenv()
BOOTSTRAP_WEB_ENV_FILE = str(os.getenv("WEB_ENV_FILE", ".env") or ".env").strip() or ".env"
load_dotenv(BOOTSTRAP_WEB_ENV_FILE, override=True)

# Directory to persist data files. This folder is mounted as a Docker volume
# so codes and invites survive container rebuilds.
DATA_DIR = os.getenv("DATA_DIR", "data")
os.makedirs(DATA_DIR, exist_ok=True)
BOOTSTRAP_WEB_ENV_FALLBACK_FILE = os.path.join(DATA_DIR, "web-settings.env")
PROTECTED_FALLBACK_ENV_KEYS = {
    "DISCORD_TOKEN",
    "WEB_ADMIN_DEFAULT_PASSWORD",
    "WEB_ADMIN_SESSION_SECRET",
    "WEB_ENV_FILE",
}


def _load_filtered_env_file(env_file_path: str, *, override: bool, blocked_keys: set[str] | None = None):
    blocked = blocked_keys or set()
    for key, value in dotenv_values(env_file_path).items():
        if not key or value is None or key in blocked:
            continue
        if override or key not in os.environ:
            os.environ[key] = value


if os.path.abspath(BOOTSTRAP_WEB_ENV_FALLBACK_FILE) != os.path.abspath(BOOTSTRAP_WEB_ENV_FILE):
    _load_filtered_env_file(
        BOOTSTRAP_WEB_ENV_FALLBACK_FILE,
        override=True,
        blocked_keys=PROTECTED_FALLBACK_ENV_KEYS,
    )

VALID_LOG_LEVELS = {"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "NOTSET"}
SENSITIVE_LOG_VALUE_PATTERN = re.compile(r"(?i)\b(password|token|secret|authorization|cookie)\b\s*[:=]\s*([^\s,;]+)")
REDDIT_SUBREDDIT_PATTERN = re.compile(r"^[A-Za-z0-9_]{2,21}$")
REDDIT_USERNAME_PATTERN = re.compile(r"^[A-Za-z0-9_]{3,20}$")
TRUTHY_ENV_VALUES = {"1", "true", "yes", "on"}
FALSY_ENV_VALUES = {"0", "false", "no", "off"}
SHORT_CODE_REGEX = re.compile(r"/(\d+)(?:/)?$")
STATUS_PAGE_PATH_REGEX = re.compile(r"^/status/([A-Za-z0-9_-]+)$")
YOUTUBE_CHANNEL_ID_PATTERN = re.compile(r"^UC[a-zA-Z0-9_-]{22}$")
YOUTUBE_CHANNEL_ID_META_PATTERNS = (
    re.compile(r'"externalId":"(UC[a-zA-Z0-9_-]{22})"'),
    re.compile(r'"channelId":"(UC[a-zA-Z0-9_-]{22})"'),
    re.compile(r'"browseId":"(UC[a-zA-Z0-9_-]{22})"'),
    re.compile(r'"https://www\.youtube\.com/channel/(UC[a-zA-Z0-9_-]{22})"'),
)
LINKEDIN_PROFILE_PATH_PATTERN = re.compile(r"^/(?:in|company|school|showcase)/[^/]+(?:/posts)?/?$")
LINKEDIN_POST_URL_PATTERN = re.compile(r"^https://www\.linkedin\.com/(?:posts/[^/?#]+|feed/update/[^?#]+)$")
REDDIT_REQUEST_USER_AGENT = "GlinetDiscordBot/1.0 (+https://github.com/wickedyoda/Glinet_discord_bot)"
DEFAULT_REDDIT_FEED_CHECK_SCHEDULE = "*/30 * * * *"
REDDIT_FEED_FETCH_LIMIT = 10
REDDIT_FEED_REQUEST_TIMEOUT_SECONDS = 20
REDDIT_FEED_SEEN_POST_RETENTION_LIMIT = 500
REDDIT_FEED_MAX_POSTS_PER_RUN = 5
# Anonymous Reddit polling is rate-limited (429) and blocked (403), so without OAuth
# a feed check cannot succeed. The skip is reported once, not on every cycle.
REDDIT_OAUTH_MISSING_WARNED = {"logged": False}
# Every 12 hours; override with FORUM_TAG_CHECK_SCHEDULE.
DEFAULT_FORUM_TAG_CHECK_SCHEDULE = "0 */12 * * *"
# One Discourse page. A 12-hour cadence can accumulate more than ten new topics,
# and anything not delivered in a run stays pending -- if it then falls outside the
# fetch window it is lost for good. Fetching a full page and delivering everything
# fetched keeps the pending set inside the next window.
FORUM_TAG_FETCH_LIMIT = 30
FORUM_TAG_REQUEST_TIMEOUT_SECONDS = 20
FORUM_TAG_SEEN_POST_RETENTION_LIMIT = 500
# Must stay >= FORUM_TAG_FETCH_LIMIT, or undelivered topics start ageing out.
FORUM_TAG_MAX_POSTS_PER_RUN = FORUM_TAG_FETCH_LIMIT
# Topic bodies are independent HTTP round-trips; fetch a few at once. Kept low
# enough that a burst is not mistaken for scraping by the forum.
FORUM_TAG_FETCH_CONCURRENCY = 5
FORUM_TAG_POST_MAX_CHARS = 1500
# Matches the default ceiling in trim_discord_message, so the body can be budgeted
# against the same limit the assembler enforces.
FORUM_TAG_MESSAGE_LIMIT = 1900
# Forum text is untrusted: never let it ping @everyone, @here, or any role.
FORUM_TAG_ALLOWED_MENTIONS = discord.AllowedMentions(
    everyone=False, users=False, roles=False, replied_user=False
)
DISCOURSE_USER_AGENT = "GLiNetDiscordBot/1.0 (+https://github.com/wickedyoda/Glinet_discord_bot)"
# Discourse renders uploaded images as "image 400x300 31.7 KB" in the plain-text
# field. That is meaningless in Discord, so drop it from the cross-post body.
DISCOURSE_IMAGE_PLACEHOLDER = re.compile(
    r"\bimage\s+\d+\s*[\u00d7x]\s*\d+\s+[\d.,]+\s*[KMGTP]?B\b", re.IGNORECASE
)
LINKEDIN_REQUEST_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/137.0.0.0 Safari/537.36"
)
LINKEDIN_MAX_POSTS_PER_RUN = 5
BETA_PROGRAM_REQUEST_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/137.0.0.0 Safari/537.36"
)
BETA_PROGRAM_MAX_NOTIFICATIONS_PER_RUN = 10
MEMBER_ACTIVITY_WINDOW_SPECS = (
    ("last_180_days", "Last 180 Days", timedelta(days=180)),
    ("last_90_days", "Last 90 Days", timedelta(days=90)),
    ("last_30_days", "Last 30 Days", timedelta(days=30)),
    ("last_7_days", "Last 7 Days", timedelta(days=7)),
    ("last_24_hours", "Last 24 Hours", timedelta(hours=24)),
)
MEMBER_ACTIVITY_BACKFILL_PROGRESS_LOG_INTERVAL = 500
MEMBER_ACTIVITY_ENCRYPTION_PREFIX = "enc:"
GUILD_DATA_ARCHIVE_RETENTION_DAYS = 14
RANDOM_CHOICE_COOLDOWN_DAYS = 7
RANDOM_CHOICE_HISTORY_RETENTION_DAYS = 30
BOT_PUBLIC_NAME = "GL.iNet UnOfficial Discord Bot"


def normalize_log_level(raw_value: str, fallback: str = "INFO"):
    candidate = str(raw_value or "").strip().upper()
    fallback_level = str(fallback or "INFO").strip().upper()
    if fallback_level not in VALID_LOG_LEVELS:
        fallback_level = "INFO"
    if candidate in VALID_LOG_LEVELS:
        return candidate
    return fallback_level


def to_logging_level(level_name: str):
    return getattr(logging, str(level_name or "INFO").upper(), logging.INFO)


def is_truthy_env_value(raw_value, default_value: bool = True):
    value = str(raw_value or "").strip().lower()
    if not value:
        return bool(default_value)
    if value in TRUTHY_ENV_VALUES:
        return True
    if value in FALSY_ENV_VALUES:
        return False
    return bool(default_value)


def parse_positive_int_env(name: str, default_value: int, minimum: int = 1):
    raw_value = os.getenv(name, str(default_value))
    try:
        parsed = int(str(raw_value).strip())
    except (TypeError, ValueError):
        return int(default_value)
    if parsed < int(minimum):
        return int(default_value)
    return parsed


# Reddit auto-responder configuration (requires is_truthy_env_value above)
REDDIT_AUTO_REPLY_ENABLED = is_truthy_env_value(
    os.getenv("REDDIT_AUTO_REPLY_ENABLED", "false"),
    default_value=False,
)
REDDIT_AUTO_REPLY_SEEN_REPLY_RETENTION_LIMIT = 500
REDDIT_AUTO_REPLY_MAX_REPLIES_PER_RUN = 5
REDDIT_AUTO_REPLY_RATE_LIMIT_BACKOFF_SECONDS = 30


def normalize_http_url_setting(raw_value: str, fallback_value: str, setting_name: str):
    candidate = str(raw_value or "").strip()
    fallback = str(fallback_value or "").strip()
    if not candidate:
        return fallback
    if candidate.startswith(("http://", "https://")):
        return candidate
    normalized = f"https://{candidate.lstrip('/')}"
    logger.warning("%s is missing URL scheme; normalizing to %s", setting_name, normalized)
    return normalized


def normalize_reddit_source(raw_value: str) -> tuple[str, str]:
    """Parse a Reddit source into (type, name).

    Returns:
        (source_type, normalized_name) — source_type is 'subreddit' or 'user'.
        Returns ('', '') on invalid input.

    Accepts:
        - r/subreddit or /r/subreddit
        - https://reddit.com/r/subreddit
        - u/username or /u/username
        - https://reddit.com/user/username or https://reddit.com/u/username
    """
    candidate = str(raw_value or "").strip()
    if not candidate:
        return "", ""

    lower_candidate = candidate.lower()

    if lower_candidate.startswith(("http://", "https://")):
        # Try r/ URL
        match = re.search(r"/r/([A-Za-z0-9_]{2,21})(?:/|$)", candidate)
        if match:
            return "subreddit", match.group(1)
        # Try u/ URL
        match = re.search(r"/u(?:ser)?/([A-Za-z0-9_]{3,20})(?:/|$)", candidate)
        if match:
            return "user", match.group(1)
        return "", ""

    if lower_candidate.startswith("r/"):
        name = candidate[2:].strip().strip("/")
        if REDDIT_SUBREDDIT_PATTERN.fullmatch(name):
            return "subreddit", name
        return "", ""

    if lower_candidate.startswith("/r/"):
        name = candidate[3:].strip().strip("/")
        if REDDIT_SUBREDDIT_PATTERN.fullmatch(name):
            return "subreddit", name
        return "", ""

    if lower_candidate.startswith("u/"):
        name = candidate[2:].strip().strip("/")
        if REDDIT_USERNAME_PATTERN.fullmatch(name):
            return "user", name
        return "", ""

    if lower_candidate.startswith("/u/"):
        name = candidate[3:].strip().strip("/")
        if REDDIT_USERNAME_PATTERN.fullmatch(name):
            return "user", name
        return "", ""

    # Bare name — could be either subreddit or user; default to subreddit
    candidate = candidate.strip().strip("/")
    if REDDIT_SUBREDDIT_PATTERN.fullmatch(candidate):
        return "subreddit", candidate
    return "", ""


def normalize_reddit_subreddit_name(raw_value: str):
    source_type, name = normalize_reddit_source(raw_value)
    return name if source_type == "subreddit" else ""


def normalize_reddit_subreddit_setting(raw_value: str, fallback_value: str = "GlInet", setting_name: str = "REDDIT_SUBREDDIT"):
    fallback = str(fallback_value or "GlInet").strip() or "GlInet"
    candidate = normalize_reddit_subreddit_name(raw_value)
    if not candidate:
        if not str(raw_value or "").strip():
            return fallback
        logger.warning(
            "Invalid %s value '%s'; using fallback subreddit '%s'",
            setting_name,
            raw_value,
            fallback,
        )
        return fallback
    return candidate


def resolve_log_dir(preferred_value: str):
    preferred = str(preferred_value or "").strip()
    candidates = ["/logs", preferred, os.path.join(DATA_DIR, "logs"), DATA_DIR]
    seen = set()
    for candidate in candidates:
        if not candidate:
            continue
        if candidate in seen:
            continue
        seen.add(candidate)
        try:
            os.makedirs(candidate, exist_ok=True)
            return candidate
        except OSError:
            continue
    return DATA_DIR


def _chmod_if_possible(path: str, mode: int):
    try:
        os.chmod(path, mode)
        return True
    except (PermissionError, OSError):
        return False


def ensure_log_storage_security(log_dir: str, log_files, enabled: bool):
    notices = []
    if not enabled:
        return notices
    if not log_dir:
        notices.append("LOG_DIR is empty; skipped secure log permission hardening.")
        return notices
    try:
        os.makedirs(log_dir, exist_ok=True)
    except OSError as exc:
        notices.append(f"Unable to create LOG_DIR '{log_dir}': {exc}")
        return notices
    if not _chmod_if_possible(log_dir, 0o700):
        notices.append(f"Unable to set secure directory mode on LOG_DIR '{log_dir}' (expected 0700).")
    for file_path in log_files:
        if not file_path:
            continue
        if not os.path.exists(file_path):
            continue
        if not _chmod_if_possible(file_path, 0o600):
            notices.append(f"Unable to set secure file mode on log file '{file_path}' (expected 0600).")
    return notices


class SecureTimedRotatingFileHandler(TimedRotatingFileHandler):
    def __init__(self, filename: str, *, retention_days: int, interval_days: int, **kwargs):
        safe_interval_days = max(1, int(interval_days))
        safe_retention_days = max(safe_interval_days, int(retention_days))
        backup_count = max(1, safe_retention_days // safe_interval_days)
        super().__init__(
            filename=filename,
            when="D",
            interval=safe_interval_days,
            backupCount=backup_count,
            utc=True,
            **kwargs,
        )
        _chmod_if_possible(self.baseFilename, 0o600)

    def _open(self):
        stream = super()._open()
        _chmod_if_possible(self.baseFilename, 0o600)
        return stream

    def doRollover(self):
        super().doRollover()
        _chmod_if_possible(self.baseFilename, 0o600)


# Set up logging to console and persistent file
LOG_LEVEL = normalize_log_level(os.getenv("LOG_LEVEL", "INFO"))
CONTAINER_LOG_LEVEL = normalize_log_level(os.getenv("CONTAINER_LOG_LEVEL", "ERROR"), fallback="ERROR")
DISCORD_LOG_LEVEL = normalize_log_level(os.getenv("DISCORD_LOG_LEVEL", "INFO"), fallback="INFO")
LOG_HARDEN_FILE_PERMISSIONS = is_truthy_env_value(
    os.getenv("LOG_HARDEN_FILE_PERMISSIONS", "true"),
    default_value=True,
)
LOG_RETENTION_DAYS = parse_positive_int_env("LOG_RETENTION_DAYS", 30, minimum=1)
LOG_ROTATION_INTERVAL_DAYS = parse_positive_int_env("LOG_ROTATION_INTERVAL_DAYS", 1, minimum=1)
LOG_DIR = resolve_log_dir(os.getenv("LOG_DIR", "/logs"))
BOT_LOG_FILE = os.path.join(LOG_DIR, "bot.log")
BOT_CHANNEL_LOG_FILE = os.path.join(LOG_DIR, "bot_log.log")
CONTAINER_ERROR_LOG_FILE = os.path.join(LOG_DIR, "container_errors.log")
WEB_GUI_AUDIT_LOG_FILE = os.path.join(LOG_DIR, "web_gui_audit.log")
log_permission_notices = ensure_log_storage_security(
    LOG_DIR,
    [],
    LOG_HARDEN_FILE_PERMISSIONS,
)
logger = logging.getLogger("invite_bot")


def _env_int_setting(name: str, default: int, minimum: int = 1, maximum: int | None = None) -> int:
    """Read an integer setting, keeping the default when the value is unusable.

    These are values an operator can save from the GUI. A typo must not stop the bot
    starting, and it must not silently become 0 either -- an out-of-range value falls
    back to the default and says so in the log.
    """
    raw = str(os.getenv(name, "") or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Ignoring non-numeric %s=%r; using %s", name, raw, default)
        return default
    if value < minimum or (maximum is not None and value > maximum):
        logger.warning("Ignoring out-of-range %s=%s; using %s", name, value, default)
        return default
    return value

logger.setLevel(to_logging_level(LOG_LEVEL))
logging.Formatter.converter = time.gmtime
formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

console_handler = logging.StreamHandler()
console_handler.setLevel(to_logging_level(LOG_LEVEL))
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

file_handler = SecureTimedRotatingFileHandler(
    BOT_LOG_FILE,
    retention_days=LOG_RETENTION_DAYS,
    interval_days=LOG_ROTATION_INTERVAL_DAYS,
    encoding="utf-8",
)
file_handler.setLevel(to_logging_level(LOG_LEVEL))
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

bot_channel_logger = logging.getLogger("invite_bot.channel")
bot_channel_logger.setLevel(logging.INFO)
bot_channel_logger.propagate = False
bot_channel_handler = SecureTimedRotatingFileHandler(
    BOT_CHANNEL_LOG_FILE,
    retention_days=LOG_RETENTION_DAYS,
    interval_days=LOG_ROTATION_INTERVAL_DAYS,
    encoding="utf-8",
)
bot_channel_handler.setLevel(logging.INFO)
bot_channel_handler.setFormatter(formatter)
bot_channel_logger.addHandler(bot_channel_handler)


class WebGuiAuditFilter(logging.Filter):
    def filter(self, record: logging.LogRecord):
        try:
            message = str(record.getMessage() or "")
        except Exception:
            return False
        return message.startswith("WEB_AUDIT ")


class DiscordVoiceWarningFilter(logging.Filter):
    SUPPRESSED_MESSAGE = "PyNaCl is not installed, voice will NOT be supported"

    def filter(self, record: logging.LogRecord):
        try:
            message = str(record.getMessage() or "")
        except Exception:
            return True
        return self.SUPPRESSED_MESSAGE not in message


web_gui_audit_handler = SecureTimedRotatingFileHandler(
    WEB_GUI_AUDIT_LOG_FILE,
    retention_days=LOG_RETENTION_DAYS,
    interval_days=LOG_ROTATION_INTERVAL_DAYS,
    encoding="utf-8",
)
web_gui_audit_handler.setLevel(logging.INFO)
web_gui_audit_handler.setFormatter(formatter)
web_gui_audit_handler.addFilter(WebGuiAuditFilter())
logger.addHandler(web_gui_audit_handler)

container_error_handler = SecureTimedRotatingFileHandler(
    CONTAINER_ERROR_LOG_FILE,
    retention_days=LOG_RETENTION_DAYS,
    interval_days=LOG_ROTATION_INTERVAL_DAYS,
    encoding="utf-8",
)
container_error_handler.setLevel(to_logging_level(CONTAINER_LOG_LEVEL))
container_error_handler.setFormatter(formatter)
root_logger = logging.getLogger()
root_logger.addHandler(container_error_handler)
log_permission_notices.extend(
    ensure_log_storage_security(
        LOG_DIR,
        [
            BOT_LOG_FILE,
            BOT_CHANNEL_LOG_FILE,
            CONTAINER_ERROR_LOG_FILE,
            WEB_GUI_AUDIT_LOG_FILE,
        ],
        LOG_HARDEN_FILE_PERMISSIONS,
    )
)


def apply_external_logger_levels():
    logging.getLogger("discord").setLevel(to_logging_level(DISCORD_LOG_LEVEL))
    discord_client_logger = logging.getLogger("discord.client")
    if not any(isinstance(existing, DiscordVoiceWarningFilter) for existing in discord_client_logger.filters):
        discord_client_logger.addFilter(DiscordVoiceWarningFilter())
    logging.getLogger("werkzeug").setLevel(to_logging_level(DISCORD_LOG_LEVEL))


apply_external_logger_levels()
logger.info(
    "Runtime log files: %s | %s | %s | %s",
    BOT_LOG_FILE,
    BOT_CHANNEL_LOG_FILE,
    CONTAINER_ERROR_LOG_FILE,
    WEB_GUI_AUDIT_LOG_FILE,
)
if LOG_DIR != "/logs":
    logger.warning(
        "LOG_DIR resolved to %s (not /logs). Set LOG_DIR=/logs to keep logs in /logs.",
        LOG_DIR,
    )
if LOG_HARDEN_FILE_PERMISSIONS:
    logger.info(
        "Log permission hardening enabled for LOG_DIR=%s (expected modes: dir 0700, files 0600).",
        LOG_DIR,
    )
else:
    logger.warning("Log permission hardening is disabled via LOG_HARDEN_FILE_PERMISSIONS=false.")
for notice in log_permission_notices:
    logger.warning("Log storage security: %s", notice)
logger.info(
    "Log rotation enabled: interval=%s day(s), retention=%s day(s).",
    LOG_ROTATION_INTERVAL_DAYS,
    LOG_RETENTION_DAYS,
)

member_activity_encryption_fernet: Fernet | None = None
member_activity_encryption_migration_checked = False


def _normalize_member_activity_fernet_key(raw_value: str):
    candidate = str(raw_value or "").strip()
    if not candidate:
        raise RuntimeError("Member activity encryption key is empty.")
    decoded = b""
    try:
        decoded = base64.urlsafe_b64decode(candidate.encode("ascii"))
    except (binascii.Error, ValueError, UnicodeEncodeError):
        decoded = b""
    if len(decoded) == 32:
        return candidate.encode("ascii")
    return base64.urlsafe_b64encode(hashlib.sha256(candidate.encode("utf-8")).digest())


def _load_or_create_member_activity_encryption_secret():
    if MEMBER_ACTIVITY_ENCRYPTION_KEY_RAW:
        return MEMBER_ACTIVITY_ENCRYPTION_KEY_RAW, "environment", False
    try:
        os.makedirs(os.path.dirname(MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE) or DATA_DIR, exist_ok=True)
    except OSError as exc:
        raise RuntimeError(f"Unable to create member activity key directory: {exc}") from exc
    if os.path.exists(MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE):
        try:
            stored = open(MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE, encoding="utf-8").read().strip()
        except OSError as exc:
            raise RuntimeError(f"Unable to read member activity key file: {exc}") from exc
        if not stored:
            raise RuntimeError("Member activity key file is empty.")
        return stored, MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE, False
    generated_key = Fernet.generate_key().decode("ascii")
    try:
        with open(MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE, "w", encoding="utf-8") as handle:
            handle.write(generated_key)
            handle.write("\n")
        _chmod_if_possible(MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE, 0o600)
    except OSError as exc:
        raise RuntimeError(
            f"Unable to persist generated member activity encryption key to {MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE}: {exc}"
        ) from exc
    return generated_key, MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE, True


def initialize_member_activity_encryption():
    global member_activity_encryption_fernet
    secret, source, generated = _load_or_create_member_activity_encryption_secret()
    member_activity_encryption_fernet = Fernet(_normalize_member_activity_fernet_key(secret))
    if generated:
        logger.warning(
            "Generated member activity encryption key at %s. Set MEMBER_ACTIVITY_ENCRYPTION_KEY explicitly if you want external key management.",
            source,
        )
    else:
        logger.info("Member activity encryption enabled using key source: %s", source)


def encrypt_member_activity_identity(value: str):
    text = str(value or "")
    if not text:
        return ""
    if member_activity_encryption_fernet is None:
        return text
    if text.startswith(MEMBER_ACTIVITY_ENCRYPTION_PREFIX):
        return text
    token = member_activity_encryption_fernet.encrypt(text.encode("utf-8")).decode("ascii")
    return f"{MEMBER_ACTIVITY_ENCRYPTION_PREFIX}{token}"


def decrypt_member_activity_identity(value: str):
    text = str(value or "")
    if not text:
        return ""
    if member_activity_encryption_fernet is None:
        return text
    if not text.startswith(MEMBER_ACTIVITY_ENCRYPTION_PREFIX):
        return text
    token = text[len(MEMBER_ACTIVITY_ENCRYPTION_PREFIX) :]
    try:
        return member_activity_encryption_fernet.decrypt(token.encode("ascii")).decode("utf-8")
    except InvalidToken:
        logger.warning("Unable to decrypt member activity identity field; verify MEMBER_ACTIVITY_ENCRYPTION_KEY or key file.")
        return ""

def install_global_exception_logging():
    def _sys_excepthook(exc_type, exc_value, exc_traceback):
        if issubclass(exc_type, KeyboardInterrupt):
            return
        logger.critical(
            "Unhandled exception reached sys.excepthook",
            exc_info=(exc_type, exc_value, exc_traceback),
        )

    def _thread_excepthook(args):
        if args.exc_type and issubclass(args.exc_type, KeyboardInterrupt):
            return
        thread_name = args.thread.name if args.thread else "unknown"
        logger.critical(
            "Unhandled exception in thread %s",
            thread_name,
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )

    sys.excepthook = _sys_excepthook
    threading.excepthook = _thread_excepthook


install_global_exception_logging()


def install_asyncio_exception_logging(loop: asyncio.AbstractEventLoop):
    if loop is None or getattr(loop, "_invite_bot_exception_logging", False):
        return

    def _asyncio_exception_handler(_loop, context):
        message = str(context.get("message") or "Unhandled asyncio exception")
        exception = context.get("exception")
        if exception is not None:
            logger.error(
                "Asyncio exception: %s",
                message,
                exc_info=(type(exception), exception, exception.__traceback__),
            )
        else:
            logger.error("Asyncio exception: %s | context=%s", message, context)

    loop.set_exception_handler(_asyncio_exception_handler)
    loop._invite_bot_exception_logging = True


def get_required_env(name: str):
    value = os.getenv(name)
    if value is None or str(value).strip() == "":
        message = f"Missing required environment variable: {name}. Ensure it is set via env_file/environment in your container runtime."
        logger.critical(message)
        raise RuntimeError(message)
    return str(value).strip()


def get_required_int_env(name: str):
    raw_value = get_required_env(name)
    try:
        return int(raw_value)
    except ValueError as exc:
        message = f"Invalid integer value for required environment variable {name}: {raw_value!r}"
        logger.critical(message)
        raise RuntimeError(message) from exc


TOKEN = get_required_env("DISCORD_TOKEN")
GUILD_ID = get_required_int_env("GUILD_ID")
MANAGED_GUILD_IDS_RAW = os.getenv("MANAGED_GUILD_IDS", "").strip()
if MANAGED_GUILD_IDS_RAW:
    managed_guild_ids = set()
    for part in re.split(r"[\s,]+", MANAGED_GUILD_IDS_RAW):
        cleaned = str(part or "").strip()
        if not cleaned:
            continue
        try:
            guild_id = int(cleaned)
        except ValueError as exc:
            raise RuntimeError("MANAGED_GUILD_IDS must contain only numeric guild IDs.") from exc
        if guild_id <= 0:
            raise RuntimeError("MANAGED_GUILD_IDS must contain only positive guild IDs.")
        managed_guild_ids.add(guild_id)
    MANAGED_GUILD_IDS = managed_guild_ids or None
else:
    MANAGED_GUILD_IDS = None
_bot_log_channel_raw = os.getenv("BOT_LOG_CHANNEL_ID", os.getenv("GENERAL_CHANNEL_ID", "0"))
if _bot_log_channel_raw is None or str(_bot_log_channel_raw).strip() == "":
    _bot_log_channel_raw = os.getenv("GENERAL_CHANNEL_ID", "0")
try:
    BOT_LOG_CHANNEL_ID = int(str(_bot_log_channel_raw).strip())
    if BOT_LOG_CHANNEL_ID < 0:
        BOT_LOG_CHANNEL_ID = 0
except (TypeError, ValueError):
    BOT_LOG_CHANNEL_ID = 0
if os.getenv("GENERAL_CHANNEL_ID") and not os.getenv("BOT_LOG_CHANNEL_ID"):
    logger.warning("GENERAL_CHANNEL_ID is deprecated; migrate to BOT_LOG_CHANNEL_ID.")
FORUM_BASE_URL = os.getenv("FORUM_BASE_URL", "https://forum.gl-inet.com").rstrip("/")
FORUM_MAX_RESULTS = int(os.getenv("FORUM_MAX_RESULTS", "5"))
FORUM_REQUEST_TIMEOUT_SECONDS = int(os.getenv("FORUM_REQUEST_TIMEOUT_SECONDS", "10"))
FORUM_API_KEY = str(os.getenv("FORUM_API_KEY", "") or "").strip()
FORUM_API_USERNAME = str(os.getenv("FORUM_API_USERNAME", "") or "").strip()
OPENWRT_FORUM_BASE_URL = "https://forum.openwrt.org"
OPENWRT_FORUM_MAX_RESULTS = 10
OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS = int(os.getenv("OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS", "10"))
OPENWRT_FORUM_API_KEY = str(os.getenv("OPENWRT_FORUM_API_KEY", "") or "").strip()
OPENWRT_FORUM_API_USERNAME = str(os.getenv("OPENWRT_FORUM_API_USERNAME", "") or "").strip()
REDDIT_BASE_URL = "https://www.reddit.com"
REDDIT_FALLBACK_BASE_URL = "https://old.reddit.com"
REDDIT_SUBREDDIT = normalize_reddit_subreddit_setting(os.getenv("REDDIT_SUBREDDIT", "GlInet"), fallback_value="GlInet")
REDDIT_MAX_RESULTS = 5
REDDIT_FEED_NOTIFY_ENABLED = is_truthy_env_value(
    os.getenv("REDDIT_FEED_NOTIFY_ENABLED", "true"),
    default_value=True,
)
REDDIT_FEED_CHECK_SCHEDULE = (
    str(os.getenv("REDDIT_FEED_CHECK_SCHEDULE", DEFAULT_REDDIT_FEED_CHECK_SCHEDULE)).strip() or DEFAULT_REDDIT_FEED_CHECK_SCHEDULE
)
FORUM_TAG_CHECK_SCHEDULE = (
    str(os.getenv("FORUM_TAG_CHECK_SCHEDULE", DEFAULT_FORUM_TAG_CHECK_SCHEDULE)).strip() or DEFAULT_FORUM_TAG_CHECK_SCHEDULE
)
DOCS_MAX_RESULTS_PER_SITE = int(os.getenv("DOCS_MAX_RESULTS_PER_SITE", "2"))
DOCS_INDEX_TTL_SECONDS = int(os.getenv("DOCS_INDEX_TTL_SECONDS", "3600"))
SEARCH_RESPONSE_MAX_CHARS = int(os.getenv("SEARCH_RESPONSE_MAX_CHARS", "1900"))
DISCORD_MESSAGE_SAFE_MAX_CHARS = 1900
BOT_HELP_WIKI_URL = normalize_http_url_setting(
    os.getenv("BOT_HELP_WIKI_URL", ""),
    "https://github.com/wickedyoda/Glinet_discord_bot/wiki/Home",
    "BOT_HELP_WIKI_URL",
)
BOT_HELP_WIKI_ROOT_URL = BOT_HELP_WIKI_URL.rsplit("/", 1)[0] if "/" in BOT_HELP_WIKI_URL else BOT_HELP_WIKI_URL
FIRMWARE_FEED_URL = normalize_http_url_setting(
    os.getenv("FIRMWARE_FEED_URL", ""),
    "https://gl-fw.remotetohome.io/",
    "FIRMWARE_FEED_URL",
)
FIRMWARE_NOTIFICATION_CHANNEL_RAW = os.getenv(
    "firmware_notification_channel",
    os.getenv(
        "FIRMWARE_NOTIFICATION_CHANNEL",
        os.getenv("FIRMWARE_NOTIFY_CHANNEL_ID", ""),
    ),
).strip()
if FIRMWARE_NOTIFICATION_CHANNEL_RAW.startswith("<#") and FIRMWARE_NOTIFICATION_CHANNEL_RAW.endswith(">"):
    FIRMWARE_NOTIFICATION_CHANNEL_RAW = FIRMWARE_NOTIFICATION_CHANNEL_RAW[2:-1]
try:
    FIRMWARE_NOTIFY_CHANNEL_ID = int(FIRMWARE_NOTIFICATION_CHANNEL_RAW) if FIRMWARE_NOTIFICATION_CHANNEL_RAW else 0
except ValueError:
    logger.warning(
        "Invalid firmware_notification_channel value: %s",
        FIRMWARE_NOTIFICATION_CHANNEL_RAW,
    )
    FIRMWARE_NOTIFY_CHANNEL_ID = 0

FIRMWARE_CHECK_SCHEDULE = os.getenv(
    "firmware_check_schedule",
    os.getenv("FIRMWARE_CHECK_SCHEDULE", ""),
).strip()
if not FIRMWARE_CHECK_SCHEDULE:
    legacy_interval_raw = os.getenv("FIRMWARE_CHECK_INTERVAL_SECONDS", "").strip()
    if legacy_interval_raw:
        try:
            interval_seconds = max(60, int(legacy_interval_raw))
            interval_minutes = max(1, interval_seconds // 60)
            FIRMWARE_CHECK_SCHEDULE = f"*/{interval_minutes} * * * *"
        except ValueError:
            logger.warning("Invalid FIRMWARE_CHECK_INTERVAL_SECONDS value: %s", legacy_interval_raw)
if not FIRMWARE_CHECK_SCHEDULE:
    FIRMWARE_CHECK_SCHEDULE = "*/30 * * * *"

FIRMWARE_REQUEST_TIMEOUT_SECONDS = int(os.getenv("FIRMWARE_REQUEST_TIMEOUT_SECONDS", "30"))
FIRMWARE_RELEASE_NOTES_MAX_CHARS = max(200, int(os.getenv("FIRMWARE_RELEASE_NOTES_MAX_CHARS", "900")))
FIRMWARE_MONITOR_ENABLED = is_truthy_env_value(
    os.getenv("FIRMWARE_MONITOR_ENABLED", "true"),
    default_value=True,
)
WEB_ENABLED = os.getenv("WEB_ENABLED", "true").strip().lower() not in {
    "0",
    "false",
    "no",
    "off",
}
WEB_BIND_HOST = os.getenv("WEB_BIND_HOST", "127.0.0.1").strip() or "127.0.0.1"
try:
    WEB_PORT = int(os.getenv("WEB_PORT", "8082"))
except ValueError:
    WEB_PORT = 8082
WEB_HTTPS_ENABLED = os.getenv("WEB_HTTPS_ENABLED", "true").strip().lower() not in {
    "0",
    "false",
    "no",
    "off",
}
try:
    WEB_HTTPS_PORT = int(os.getenv("WEB_HTTPS_PORT", "8083"))
except ValueError:
    WEB_HTTPS_PORT = 8083
WEB_ENV_FILE = os.getenv("WEB_ENV_FILE", ".env").strip() or ".env"
WEB_ADMIN_DEFAULT_EMAIL = os.getenv(
    "WEB_ADMIN_DEFAULT_EMAIL",
    os.getenv("WEB_ADMIN_DEFAULT_USERNAME", "admin@example.com"),
).strip()
WEB_ADMIN_DEFAULT_PASSWORD = os.getenv("WEB_ADMIN_DEFAULT_PASSWORD", "")
ENABLE_MEMBERS_INTENT = is_truthy_env_value(
    os.getenv("ENABLE_MEMBERS_INTENT", "true"),
    default_value=True,
)
MEMBER_ACTIVITY_BACKFILL_ENABLED = is_truthy_env_value(
    os.getenv("MEMBER_ACTIVITY_BACKFILL_ENABLED", "false"),
    default_value=False,
)
MEMBER_ACTIVITY_BACKFILL_GUILD_ID_RAW = str(os.getenv("MEMBER_ACTIVITY_BACKFILL_GUILD_ID", "") or "").strip()
MEMBER_ACTIVITY_BACKFILL_SINCE_RAW = str(os.getenv("MEMBER_ACTIVITY_BACKFILL_SINCE", "") or "").strip()
MEMBER_ACTIVITY_ENCRYPTION_KEY_RAW = str(os.getenv("MEMBER_ACTIVITY_ENCRYPTION_KEY", "") or "").strip()
COMMAND_RESPONSES_EPHEMERAL = is_truthy_env_value(
    os.getenv("COMMAND_RESPONSES_EPHEMERAL", "false"),
    default_value=False,
)
PUPPY_IMAGE_API_URL = normalize_http_url_setting(
    os.getenv("PUPPY_IMAGE_API_URL", ""),
    "https://dog.ceo/api/breeds/image/random",
    "PUPPY_IMAGE_API_URL",
)
PUPPY_IMAGE_TIMEOUT_SECONDS = parse_positive_int_env("PUPPY_IMAGE_TIMEOUT_SECONDS", 8, minimum=1)
SHORTENER_ENABLED = is_truthy_env_value(
    os.getenv("SHORTENER_ENABLED", "false"),
    default_value=False,
)
SHORTENER_TIMEOUT_SECONDS = parse_positive_int_env("SHORTENER_TIMEOUT_SECONDS", 10, minimum=1)
YOUTUBE_NOTIFY_ENABLED = is_truthy_env_value(
    os.getenv("YOUTUBE_NOTIFY_ENABLED", "false"),
    default_value=False,
)
YOUTUBE_POLL_INTERVAL_SECONDS = parse_positive_int_env("YOUTUBE_POLL_INTERVAL_SECONDS", 300, minimum=30)
YOUTUBE_REQUEST_TIMEOUT_SECONDS = parse_positive_int_env("YOUTUBE_REQUEST_TIMEOUT_SECONDS", 12, minimum=5)
LINKEDIN_NOTIFY_ENABLED = is_truthy_env_value(
    os.getenv("LINKEDIN_NOTIFY_ENABLED", "true"),
    default_value=True,
)
LINKEDIN_POLL_INTERVAL_SECONDS = parse_positive_int_env("LINKEDIN_POLL_INTERVAL_SECONDS", 900, minimum=60)
LINKEDIN_REQUEST_TIMEOUT_SECONDS = parse_positive_int_env("LINKEDIN_REQUEST_TIMEOUT_SECONDS", 15, minimum=5)
# Backoff applied when LinkedIn answers HTTP 429. The wait is the larger of the
# server's Retry-After hint and the exponential floor below, capped at the max.
LINKEDIN_RATE_LIMIT_BACKOFF_BASE_SECONDS = parse_positive_int_env(
    "LINKEDIN_RATE_LIMIT_BACKOFF_BASE_SECONDS", 900, minimum=60
)
LINKEDIN_RATE_LIMIT_BACKOFF_MAX_SECONDS = parse_positive_int_env(
    "LINKEDIN_RATE_LIMIT_BACKOFF_MAX_SECONDS", 21600, minimum=60
)
BETA_PROGRAM_PAGE_URL = normalize_http_url_setting(
    os.getenv("BETA_PROGRAM_PAGE_URL", ""),
    "https://www.gl-inet.com/beta-testing/#register",
    "BETA_PROGRAM_PAGE_URL",
)
BETA_PROGRAM_NOTIFY_ENABLED = is_truthy_env_value(
    os.getenv("BETA_PROGRAM_NOTIFY_ENABLED", "true"),
    default_value=True,
)
BETA_PROGRAM_POLL_INTERVAL_SECONDS = parse_positive_int_env("BETA_PROGRAM_POLL_INTERVAL_SECONDS", 900, minimum=60)
BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS = parse_positive_int_env("BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS", 20, minimum=5)
SERVICE_MONITOR_ENABLED = is_truthy_env_value(
    os.getenv("SERVICE_MONITOR_ENABLED", "false"),
    default_value=False,
)
SERVICE_MONITOR_CHECK_SCHEDULE = str(os.getenv("SERVICE_MONITOR_CHECK_SCHEDULE", "*/5 * * * *") or "").strip() or "*/5 * * * *"
SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS = parse_positive_int_env("SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS", 10, minimum=3)
SERVICE_MONITOR_TARGETS_JSON = str(os.getenv("SERVICE_MONITOR_TARGETS_JSON", "") or "").strip()
try:
    SERVICE_MONITOR_DEFAULT_CHANNEL_ID = int(str(os.getenv("SERVICE_MONITOR_DEFAULT_CHANNEL_ID", "0") or "0").strip())
except ValueError:
    SERVICE_MONITOR_DEFAULT_CHANNEL_ID = 0
UPTIME_STATUS_ENABLED = is_truthy_env_value(
    os.getenv("UPTIME_STATUS_ENABLED", "false"),
    default_value=False,
)
UPTIME_STATUS_NOTIFY_ENABLED = is_truthy_env_value(
    os.getenv("UPTIME_STATUS_NOTIFY_ENABLED", "false"),
    default_value=False,
)
UPTIME_STATUS_TIMEOUT_SECONDS = parse_positive_int_env("UPTIME_STATUS_TIMEOUT_SECONDS", 10, minimum=1)
UPTIME_STATUS_CHECK_SCHEDULE = str(os.getenv("UPTIME_STATUS_CHECK_SCHEDULE", "*/5 * * * *") or "").strip() or "*/5 * * * *"
try:
    UPTIME_STATUS_NOTIFY_CHANNEL_ID = int(str(os.getenv("UPTIME_STATUS_NOTIFY_CHANNEL_ID", "0") or "0").strip())
except ValueError:
    UPTIME_STATUS_NOTIFY_CHANNEL_ID = 0
UPTIME_STATUS_PAGE_URL = normalize_http_url_setting(
    os.getenv("UPTIME_STATUS_PAGE_URL", ""),
    "",
    "UPTIME_STATUS_PAGE_URL",
)
UPTIME_STATUS_INSTANCE_URL = normalize_http_url_setting(
    os.getenv("UPTIME_STATUS_INSTANCE_URL", ""),
    "",
    "UPTIME_STATUS_INSTANCE_URL",
)
UPTIME_STATUS_API_KEY = str(
    os.getenv("UPTIME_STATUS_API_KEY", default_uptime_api_key(UPTIME_STATUS_INSTANCE_URL)) or ""
).strip()
UPTIME_STATUS_VERIFY_TLS = is_truthy_env_value(
    os.getenv("UPTIME_STATUS_VERIFY_TLS", "true"),
    default_value=True,
)
try:
    WEB_DISCORD_CATALOG_TTL_SECONDS = max(15, int(os.getenv("WEB_DISCORD_CATALOG_TTL_SECONDS", "120")))
except ValueError:
    WEB_DISCORD_CATALOG_TTL_SECONDS = 120
try:
    WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS = max(
        5,
        int(os.getenv("WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS", "20")),
    )
except ValueError:
    WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS = 20
try:
    WEB_BULK_ASSIGN_TIMEOUT_SECONDS = max(30, int(os.getenv("WEB_BULK_ASSIGN_TIMEOUT_SECONDS", "300")))
except ValueError:
    WEB_BULK_ASSIGN_TIMEOUT_SECONDS = 300
try:
    WEB_BOT_PROFILE_TIMEOUT_SECONDS = max(5, int(os.getenv("WEB_BOT_PROFILE_TIMEOUT_SECONDS", "20")))
except ValueError:
    WEB_BOT_PROFILE_TIMEOUT_SECONDS = 20
try:
    WEB_AVATAR_MAX_UPLOAD_BYTES = max(1024, int(os.getenv("WEB_AVATAR_MAX_UPLOAD_BYTES", str(2 * 1024 * 1024))))
except ValueError:
    WEB_AVATAR_MAX_UPLOAD_BYTES = 2 * 1024 * 1024
COUNTRY_CODE_PATTERN = re.compile(r"^[A-Za-z]{2}$")
COUNTRY_LEGACY_SUFFIX_PATTERN = re.compile(r"_[A-Z]{2}$")
COUNTRY_FLAG_SUFFIX_PATTERN = re.compile(r"\s*-\s*[\U0001F1E6-\U0001F1FF]{2}$")
COUNTRY_CODE_SUFFIX_PATTERN = re.compile(r"\s*-\s*[A-Z]{2}$")
HEX_COLOR_PATTERN = re.compile(r"^[0-9a-fA-F]{6}$")
MODERATOR_ROLE_IDS = {
    int(os.getenv("MODERATOR_ROLE_ID", "1294957416294645771")),
    int(os.getenv("ADMIN_ROLE_ID", "1138302148292116551")),
}
MOD_LOG_CHANNEL_ID = int(os.getenv("MOD_LOG_CHANNEL_ID", "1311820410269995009"))
KICK_PRUNE_HOURS = int(os.getenv("KICK_PRUNE_HOURS", "72"))
TIMEOUT_MAX_MINUTES = 28 * 24 * 60
ROLE_NAME_MAX_LENGTH = 100
CSV_ROLE_ASSIGN_MAX_NAMES = int(os.getenv("CSV_ROLE_ASSIGN_MAX_NAMES", "500"))
BOT_USERNAME_MIN_LENGTH = 2
BOT_USERNAME_MAX_LENGTH = 32
BOT_NICKNAME_MAX_LENGTH = 32
DOCS_SITE_MAP = {
    "kvm": ("KVM Docs", "https://docs.gl-inet.com/kvm/en"),
    "iot": ("IoT Docs", "https://docs.gl-inet.com/iot/en"),
    "router": ("Router Docs v4", "https://docs.gl-inet.com/router/en/4"),
    "astrowarp": ("AstroWarp Docs", "https://docs.astrowarp.net/en"),
}
SHORTENER_BASE_URL = normalize_http_url_setting(
    os.getenv("SHORTENER_BASE_URL", ""),
    "https://l.twy4.us",
    "SHORTENER_BASE_URL",
).rstrip("/")
SHORTENER_HOST = urllib.parse.urlparse(SHORTENER_BASE_URL).netloc.lower()
UPTIME_STATUS_SLUG = ""
UPTIME_API_BASE = ""
UPTIME_API_CONFIG_URL = ""
UPTIME_API_HEARTBEAT_URL = ""
UPTIME_API_METRICS_URL = ""
UPTIME_STATUS_SOURCE_MODE = ""
UPTIME_STATUS_SOURCE_URL = ""


def configure_uptime_status_source():
    global UPTIME_STATUS_SLUG
    global UPTIME_API_BASE
    global UPTIME_API_CONFIG_URL
    global UPTIME_API_HEARTBEAT_URL
    global UPTIME_API_METRICS_URL
    global UPTIME_STATUS_SOURCE_MODE
    global UPTIME_STATUS_SOURCE_URL

    UPTIME_STATUS_SLUG = ""
    UPTIME_API_BASE = ""
    UPTIME_API_CONFIG_URL = ""
    UPTIME_API_HEARTBEAT_URL = ""
    UPTIME_API_METRICS_URL = ""
    UPTIME_STATUS_SOURCE_MODE = ""
    UPTIME_STATUS_SOURCE_URL = ""

    if not UPTIME_STATUS_PAGE_URL and not UPTIME_STATUS_INSTANCE_URL:
        return

    try:
        source_config = build_uptime_source_config(
            page_url=UPTIME_STATUS_PAGE_URL,
            instance_url=UPTIME_STATUS_INSTANCE_URL,
            api_key=UPTIME_STATUS_API_KEY,
        )
    except ValueError as exc:
        logger.warning("Uptime Kuma integration is not configured correctly: %s", exc)
        return

    UPTIME_STATUS_SOURCE_MODE = str(source_config.get("mode") or "").strip()
    UPTIME_STATUS_SOURCE_URL = str(source_config.get("source_url") or source_config.get("display_url") or "").strip()
    UPTIME_API_BASE = urllib.parse.urlparse(UPTIME_STATUS_SOURCE_URL).scheme + "://" + urllib.parse.urlparse(UPTIME_STATUS_SOURCE_URL).netloc if UPTIME_STATUS_SOURCE_URL else ""
    if UPTIME_STATUS_SOURCE_MODE == "public_page":
        UPTIME_STATUS_SLUG = str(source_config.get("slug") or "").strip()
        UPTIME_API_CONFIG_URL = str(source_config.get("config_url") or "").strip()
        UPTIME_API_HEARTBEAT_URL = str(source_config.get("heartbeat_url") or "").strip()
    elif UPTIME_STATUS_SOURCE_MODE == "metrics":
        UPTIME_API_METRICS_URL = str(source_config.get("metrics_url") or "").strip()


configure_uptime_status_source()

ROLE_FILE = os.path.join(DATA_DIR, "access_role.txt")
INVITE_FILE = os.path.join(DATA_DIR, "permanent_invite.txt")
CODES_FILE = os.path.join(DATA_DIR, "role_codes.txt")
INVITE_ROLE_FILE = os.path.join(DATA_DIR, "invite_roles.json")
TAG_RESPONSES_FILE = os.path.join(DATA_DIR, "tag_responses.json")
FIRMWARE_STATE_FILE = os.path.join(DATA_DIR, "firmware_seen.json")
COMMAND_PERMISSIONS_FILE = os.path.join(DATA_DIR, "command_permissions.json")
DB_FILE = os.path.join(DATA_DIR, "bot_data.db")
MEMBER_ACTIVITY_ENCRYPTION_KEY_FILE = os.path.join(DATA_DIR, "member_activity.key")
WEB_USERS_FILE = os.path.join(DATA_DIR, "web_users.json")

initialize_member_activity_encryption()

OLD_DEFAULT_TAG_RESPONSES = {
    "!betatest": "✅ Thanks for your interest in the beta! We'll share more details soon.",
    "!support": "🛠️ Need help? Please open a ticket or message a moderator.",
}
DEFAULT_TAG_RESPONSES = {
    "!betatest": ("✅ Thanks for your interest in the beta! We'll share more details soon.\n🔗 Beta updates: https://forum.gl-inet.com/"),
    "!support": ("🛠️ Need help? Please open a ticket or message a moderator.\n🔗 Support Discord: https://discord.gg/m6UjX6UhKe"),
}
# Shared with the web layer. These were duplicated here and in
# app/command_permissions.py, so a rename (Employee -> GL.iNet Staff) had to be made
# twice or staff silently lost access. One definition, imported.
from app.command_permissions import (  # noqa: E402
    ADMIN_ONLY_COMMAND_KEYS,
    COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    COMMAND_PERMISSION_DEFAULT_POLICY_ALLOWED_NAMES,
    COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    COMMAND_PERMISSION_MODE_CUSTOM_ROLES,
    COMMAND_PERMISSION_MODE_DEFAULT,
    COMMAND_PERMISSION_MODE_DISABLED,
    COMMAND_PERMISSION_MODE_PUBLIC,
    COMMAND_PERMISSION_POLICY_LABELS,
    DEFAULT_ALLOWED_ROLE_NAMES,
    MODERATOR_ONLY_COMMAND_KEYS,
)

COMMAND_PERMISSION_DEFAULTS = {
    "list": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "help": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "ping": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "sayhi": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "happy": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "coin_flip": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "eight_ball": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "meme": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "dad_joke": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "shorten": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "expand": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "uptime": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "stats": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "tag_commands": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "ticket": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "ticket_stats": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "submitrole": COMMAND_PERMISSION_DEFAULT_POLICY_ALLOWED_NAMES,
    "bulk_assign_role_csv": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "enter_role": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "getaccess": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "warn": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "warnings": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "clearwarnings": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "note": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "notes": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "history": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "softban": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "slowmode": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "lock": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "unlock": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "case": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "reason": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "report": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "appeal": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "shareban": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "unshareban": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "sharedbans": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "country": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "clear_country": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "create_role": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "delete_role": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "edit_role": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "modlog_test": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "ban_member": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "kick_member": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "timeout_member": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "untimeout_member": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "unban_member": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "add_role_member": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "remove_role_member": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "prune_messages": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "logs": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "random_choice": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "search_reddit": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "search_forum": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "search_openwrt_forum": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "search_kvm": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "search_iot": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "search_router": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "search_astrowarp": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "translate_to_english": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "translate_channels_manage": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "honeypot_create": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_edit": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_list": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_info": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_delete": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_delete_all": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_log_set_channel": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_log_clear_channel": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_log_set_role": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_log_clear_role": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_log_show": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_join_guard_set": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_join_guard_disable": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "honeypot_join_guard_show": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "set_hello_channel": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "set_hello_text": COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR,
    "support_ticket_search": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "support_ticket_view": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "support_ticket_categories": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "create_ticket": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "create_ticket_from_message": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "register": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "unregister": COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC,
    "link_pending": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "link_approve": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "link_reject": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "link_map": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
    "link_suggest": COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
}
for _command_key in MODERATOR_ONLY_COMMAND_KEYS:
    COMMAND_PERMISSION_DEFAULTS[_command_key] = COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS
for _command_key in ADMIN_ONLY_COMMAND_KEYS:
    COMMAND_PERMISSION_DEFAULTS[_command_key] = COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR
COMMAND_PERMISSION_METADATA = {
    "list": {
        "label": "!list",
        "description": "Show available tag commands.",
    },
    "help": {
        "label": "/help",
        "description": "Show command help and wiki links.",
    },
    "ping": {
        "label": "/ping",
        "description": "Check that the bot is online.",
    },
    "warn": {
        "label": "/warn",
        "description": "Record a warning against a member.",
    },
    "warnings": {
        "label": "/warnings",
        "description": "List a member's active warnings.",
    },
    "clearwarnings": {
        "label": "/clearwarnings",
        "description": "Clear one warning, or all of them.",
    },
    "note": {
        "label": "/note",
        "description": "Attach a staff note to a member.",
    },
    "notes": {
        "label": "/notes",
        "description": "Show a member's staff notes.",
    },
    "delnote": {
        "label": "/delnote",
        "description": "Delete one staff note from a member.",
    },
    "userinfo": {
        "label": "/userinfo",
        "description": "Moderator overview of a member.",
    },
    "modqueue": {
        "label": "/modqueue",
        "description": "Show open reports and appeals.",
    },
    "history": {
        "label": "/history",
        "description": "Warnings, notes and actions for a member.",
    },
    "softban": {
        "label": "/softban",
        "description": "Ban, delete recent messages, then unban.",
    },
    "slowmode": {
        "label": "/slowmode",
        "description": "Set a channel's slowmode.",
    },
    "lock": {
        "label": "/lock",
        "description": "Stop @everyone from posting in a channel.",
    },
    "unlock": {
        "label": "/unlock",
        "description": "Let @everyone post in a channel again.",
    },
    "case": {
        "label": "/case",
        "description": "Show one moderation case by number.",
    },
    "reason": {
        "label": "/reason",
        "description": "Edit the reason on a case.",
    },
    "report": {"label": "/report", "description": "Report a message to the moderators."},
    "appeal": {"label": "/appeal", "description": "Appeal a moderation case."},
    "shareban": {"label": "/shareban", "description": "Add a member to the shared ban list."},
    "unshareban": {"label": "/unshareban", "description": "Remove a member from the shared ban list."},
    "sharedbans": {"label": "/sharedbans", "description": "Show the shared ban list."},
    "sayhi": {
        "label": "/sayhi",
        "description": "Post a short bot introduction and point users to /help.",
    },
    "happy": {
        "label": "/happy",
        "description": "Post a random puppy image.",
    },
    "coin_flip": {
        "label": "/coin_flip",
        "description": "Flip a coin.",
    },
    "eight_ball": {
        "label": "/eight_ball",
        "description": "Ask the magic 8-ball a question.",
    },
    "meme": {
        "label": "/meme",
        "description": "Post a random meme.",
    },
    "dad_joke": {
        "label": "/dad_joke",
        "description": "Post a dad joke.",
    },
    "shorten": {
        "label": "/shorten",
        "description": "Create a short URL through the configured shortener.",
    },
    "expand": {
        "label": "/expand",
        "description": "Expand a short URL or short code.",
    },
    "uptime": {
        "label": "/uptime",
        "description": "Show uptime monitor summary.",
    },
    "stats": {
        "label": "/stats",
        "description": "Show your private member activity stats.",
    },
    "tag_commands": {
        "label": "/tag",
        "description": "Send a configured slash tag response from persistent storage.",
    },
    "ticket": {
        "label": "/ticket",
        "description": "Open a support ticket with a role-restricted admin panel.",
    },
    "ticket_stats": {
        "label": "/ticket-stats",
        "description": "Show per-category ticket counts.",
    },
    "submitrole": {
        "label": "/submitrole",
        "description": "Create role invite + code mapping.",
    },
    "restore_code": {
        "label": "/restore_code",
        "description": "Restore a specific 6-digit role access code and optional invite.",
    },
    "bulk_assign_role_csv": {
        "label": "/bulk_assign_role_csv",
        "description": "Bulk-assign a role from CSV.",
    },
    "enter_role": {
        "label": "/enter_role",
        "description": "Enter a code to receive a role.",
    },
    "getaccess": {
        "label": "/getaccess",
        "description": "Assign the configured default access role.",
    },
    "country": {
        "label": "/country, !country",
        "description": "Set country suffix on nickname.",
    },
    "clear_country": {
        "label": "/clear_country, !clearcountry",
        "description": "Remove country suffix from nickname.",
    },
    "create_role": {
        "label": "/create_role",
        "description": "Create a guild role.",
    },
    "delete_role": {
        "label": "/delete_role",
        "description": "Delete a guild role.",
    },
    "edit_role": {
        "label": "/edit_role",
        "description": "Edit role name/color/flags.",
    },
    "modlog_test": {
        "label": "/modlog_test, !modlogtest",
        "description": "Send a moderation log test event.",
    },
    "ban_member": {
        "label": "/ban_member, !banmember",
        "description": "Ban a member.",
    },
    "kick_member": {
        "label": "/kick_member, !kickmember",
        "description": "Kick a member and prune recent messages.",
    },
    "timeout_member": {
        "label": "/timeout_member, !timeoutmember",
        "description": "Apply a timeout to a member.",
    },
    "untimeout_member": {
        "label": "/untimeout_member, !untimeoutmember",
        "description": "Remove timeout from a member.",
    },
    "unban_member": {
        "label": "/unban_member, !unbanmember",
        "description": "Unban a user by ID.",
    },
    "add_role_member": {
        "label": "/add_role_member, !addrolemember",
        "description": "Assign a role to a member.",
    },
    "remove_role_member": {
        "label": "/remove_role_member, !removerolemember",
        "description": "Remove a role from a member.",
    },
    "set_member_nickname": {
        "label": "/set_member_nickname",
        "description": "Set another member's server nickname.",
    },
    "clear_member_nickname": {
        "label": "/clear_member_nickname",
        "description": "Clear another member's server nickname.",
    },
    "voice_mute_member": {
        "label": "/voice_mute_member",
        "description": "Mute or unmute a member in voice chat.",
    },
    "voice_deafen_member": {
        "label": "/voice_deafen_member",
        "description": "Deafen or undeafen a member in voice chat.",
    },
    "voice_disconnect_member": {
        "label": "/voice_disconnect_member",
        "description": "Disconnect a member from voice chat.",
    },
    "voice_move_member": {
        "label": "/voice_move_member",
        "description": "Move a member to another voice channel.",
    },
    "prune_messages": {
        "label": "/prune_messages, !prune",
        "description": "Prune recent messages in the current channel.",
    },
    "logs": {
        "label": "/logs",
        "description": "View recent container error log entries.",
    },
    "honeypot_create": {
        "label": "/honeypot create",
        "description": "Admin only: create a honeypot channel rule.",
    },
    "honeypot_edit": {
        "label": "/honeypot edit",
        "description": "Admin only: edit a honeypot channel rule.",
    },
    "honeypot_list": {
        "label": "/honeypot list",
        "description": "Admin only: list honeypots configured in this server.",
    },
    "honeypot_info": {
        "label": "/honeypot info",
        "description": "Admin only: show details for one honeypot.",
    },
    "honeypot_delete": {
        "label": "/honeypot delete",
        "description": "Admin only: delete one honeypot.",
    },
    "honeypot_delete_all": {
        "label": "/honeypot delete_all",
        "description": "Admin only: delete all honeypots in this server.",
    },
    "honeypot_log_set_channel": {
        "label": "/honeypot_log set_channel",
        "description": "Admin only: set the honeypot logging channel.",
    },
    "honeypot_log_clear_channel": {
        "label": "/honeypot_log clear_channel",
        "description": "Admin only: clear the honeypot logging channel.",
    },
    "honeypot_log_set_role": {
        "label": "/honeypot_log set_role",
        "description": "Admin only: set the role pinged by honeypot logs.",
    },
    "honeypot_log_clear_role": {
        "label": "/honeypot_log clear_role",
        "description": "Admin only: clear the role pinged by honeypot logs.",
    },
    "honeypot_log_show": {
        "label": "/honeypot_log show",
        "description": "Admin only: show honeypot logging settings.",
    },
    "honeypot_join_guard_set": {
        "label": "/honeypot_join_guard set",
        "description": "Admin only: configure join-time anti-spam screening.",
    },
    "honeypot_join_guard_disable": {
        "label": "/honeypot_join_guard disable",
        "description": "Admin only: disable join-time anti-spam screening.",
    },
    "honeypot_join_guard_show": {
        "label": "/honeypot_join_guard show",
        "description": "Admin only: show join-time anti-spam screening settings.",
    },
    "set_hello_channel": {
        "label": "/set_hello_channel",
        "description": "Admin only: set or disable the hello-only channel.",
    },
    "set_hello_text": {
        "label": "/set_hello_text",
        "description": "Admin only: set the hello-only reply text.",
    },
    "random_choice": {
        "label": "/random_choice",
        "description": "Randomly pick a non-staff guild member.",
    },
    "support_ticket_search": {
        "label": "/support-ticket-search",
        "description": "Search GL.iNet Freshdesk support tickets.",
    },
    "support_ticket_view": {
        "label": "/support-ticket-view",
        "description": "View a GL.iNet Freshdesk ticket by ID.",
    },
    "support_ticket_categories": {
        "label": "/support-ticket-categories",
        "description": "List Freshdesk solution/knowledge-base categories.",
    },
    "create_ticket": {
        "label": "/create-ticket",
        "description": "Create a Freshdesk support ticket from Discord.",
    },
    "create_ticket_from_message": {
        "label": "/create-ticket-from-message",
        "description": "Create a Freshdesk support ticket from an existing Discord message.",
    },
    "register": {
        "label": "/register",
        "description": "Link your Discord account to your GL.iNet forum account.",
    },
    "unregister": {
        "label": "/unregister",
        "description": "Remove the link between your Discord and forum accounts.",
    },
    "link_pending": {
        "label": "/link pending",
        "description": "List forum link requests waiting for approval.",
    },
    "link_approve": {
        "label": "/link approve",
        "description": "Approve a member's pending forum link.",
    },
    "link_reject": {
        "label": "/link reject",
        "description": "Decline a pending forum link.",
    },
    "link_map": {
        "label": "/link map",
        "description": "Create an approved link for a member by staff decision.",
    },
    "link_suggest": {
        "label": "/link suggest",
        "description": "Propose links where Discord and forum names match.",
    },
    "search_reddit": {
        "label": "/search_reddit, !searchreddit",
        "description": "Search configured subreddit on Reddit.",
    },
    "search_forum": {
        "label": "/search_forum, !searchforum",
        "description": "Search forum only.",
    },
    "search_openwrt_forum": {
        "label": "/search_openwrt_forum, !searchopenwrtforum",
        "description": "Search the OpenWrt forum only.",
    },
    "search_kvm": {
        "label": "/search_kvm, !searchkvm",
        "description": "Search KVM docs only.",
    },
    "search_iot": {
        "label": "/search_iot, !searchiot",
        "description": "Search IoT docs only.",
    },
    "search_router": {
        "label": "/search_router, !searchrouter",
        "description": "Search Router docs only.",
    },
    "search_astrowarp": {
        "label": "/search_astrowarp, !searchastrowarp",
        "description": "Search AstroWarp docs only.",
    },
    "translate_to_english": {
        "label": "Apps -> Translate to English",
        "description": "Translate a message to English via message context menu.",
    },
    "translate_channels_manage": {
        "label": "/translate_channels_*",
        "description": "Moderator: list, add, or remove auto-translate channel mappings.",
    },
}

intents = discord.Intents.default()
intents.members = ENABLE_MEMBERS_INTENT
intents.message_content = True

bot = commands.Bot(command_prefix="!", intents=intents, case_insensitive=True)
tree = bot.tree

tag_response_cache = {}
tag_command_names_by_guild = {}
guild_settings_cache = {}
# guild_id -> {channel_id: entry} — populated by load_honeypot_entries, invalidated by
# save_honeypot_entry / delete_honeypot_entry / delete_all_honeypot_entries. All
# honeypot_channels writers are in-process, so no version key is needed.
honeypot_entries_cache = {}
docs_index_cache = {}
firmware_monitor_task = None
reddit_feed_monitor_task = None
youtube_monitor_task = None
linkedin_monitor_task = None
beta_program_monitor_task = None
forum_announcement_task = None
forum_monitor_task = None
service_monitor_task = None
uptime_status_monitor_task = None
member_activity_backfill_task = None
feed_web_callbacks = None
forum_tag_web_callbacks = None
role_access_web_callbacks = None
reaction_roles_web_callbacks = None
web_admin_thread = None
web_admin_supervisor_lock = threading.Lock()
web_admin_restart_events = deque()
web_admin_pending_critical_alerts = deque()
WEB_ADMIN_RESTART_MAX_ATTEMPTS = 5
WEB_ADMIN_RESTART_WINDOW_SECONDS = 10 * 60
WEB_ADMIN_RESTART_DELAY_SECONDS = 2
WEB_ADMIN_CRITICAL_SHUTDOWN_DELAY_SECONDS = 10 * 60
web_admin_shutdown_scheduled = False
discord_catalog_cache = {}
invite_roles_by_guild = {}
invite_uses_by_guild = {}
reaction_roles_by_guild = {}
BOT_SERVER_NICKNAME_UNSET = object()
command_permissions_lock = threading.Lock()
command_permissions_cache = {}
db_lock = threading.RLock()
db_connection = None
auto_translate_channel_store: AutoTranslateChannelStore | None = None
irc_bridge_service: IRCBridgeService | None = None
member_activity_recent_prune_marker = ""
FIRMWARE_CHANNEL_WARNING_COOLDOWN_SECONDS = 3600
FIRMWARE_NOTIFICATION_ITEM_LIMIT = 12
firmware_channel_warning_state = {"reason": "", "last_logged_at": 0.0}
service_monitor_warning_state = {"reason": "", "last_logged_at": 0.0}


def normalize_tag(tag: str) -> str:
    return tag.strip().lower()


def parse_int_setting(raw_value, default_value, minimum=None):
    try:
        parsed = int(str(raw_value).strip())
    except (TypeError, ValueError):
        return default_value
    if minimum is not None and parsed < minimum:
        return default_value
    return parsed


def parse_firmware_channel_id(raw_value, default_value):
    value = str(raw_value or "").strip()
    if value.startswith("<#") and value.endswith(">"):
        value = value[2:-1]
    try:
        return int(value) if value else default_value
    except ValueError:
        return default_value


def normalize_target_guild_id(raw_value, default_value: int | None = None):
    fallback = GUILD_ID if default_value is None else int(default_value)
    try:
        guild_id = int(str(raw_value).strip())
    except (TypeError, ValueError, AttributeError):
        return fallback
    return guild_id if guild_id > 0 else fallback


def require_managed_guild_id(raw_value, *, context: str = "guild"):
    try:
        guild_id = int(str(raw_value).strip())
    except (TypeError, ValueError, AttributeError) as exc:
        raise ValueError(f"{context} must be a valid numeric guild ID.") from exc
    if guild_id <= 0:
        raise ValueError(f"{context} must be a positive guild ID.")
    if not is_managed_guild_id(guild_id):
        raise ValueError(f"{context} {guild_id} is outside MANAGED_GUILD_IDS.")
    return guild_id


def is_managed_guild_id(guild_id: int | None):
    if guild_id is None:
        return False
    if MANAGED_GUILD_IDS is None:
        return True
    return int(guild_id) in MANAGED_GUILD_IDS


def get_managed_guilds():
    guilds = sorted(bot.guilds, key=lambda item: (item.name.casefold(), item.id))
    if MANAGED_GUILD_IDS is None:
        return guilds
    return [guild for guild in guilds if guild.id in MANAGED_GUILD_IDS]


def get_managed_guilds_for_user(user_id: int | None):
    """Return every managed guild where this user is a current member."""
    if user_id is None:
        return []

    member_guilds = []
    for guild in get_managed_guilds():
        if guild.get_member(int(user_id)) is not None:
            member_guilds.append(guild)
    return member_guilds


def get_db_connection():
    global db_connection
    with db_lock:
        if db_connection is not None:
            return db_connection

        conn = sqlite3.connect(DB_FILE, check_same_thread=False, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA temp_store=MEMORY;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA cache_size=-20000;")
        db_connection = conn
        return conn


@contextlib.contextmanager
def with_db(commit: bool = False):
    """Yield the shared SQLite connection while holding db_lock.

    Replaces the repeated ``conn = get_db_connection(); with db_lock:`` boilerplate.
    With ``commit=True`` the transaction is committed on clean exit; on exception the
    connection is left untouched (sqlite rolls back open transactions on the next
    rollback/commit cycle, matching the previous explicit-commit code paths).
    """
    conn = get_db_connection()
    db_lock.acquire()
    try:
        yield conn
        if commit:
            conn.commit()
    finally:
        db_lock.release()


def ensure_db_schema():
    with with_db(commit=True) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS role_codes (
                guild_id INTEGER NOT NULL DEFAULT 0,
                code TEXT NOT NULL,
                role_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT '',
                invite_code TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'active',
                PRIMARY KEY (guild_id, code)
            );

            CREATE TABLE IF NOT EXISTS invite_roles (
                guild_id INTEGER NOT NULL DEFAULT 0,
                invite_code TEXT NOT NULL,
                role_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT '',
                code TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'active',
                PRIMARY KEY (guild_id, invite_code)
            );

            CREATE TABLE IF NOT EXISTS reaction_roles (
                guild_id INTEGER NOT NULL DEFAULT 0,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                emoji_key TEXT NOT NULL,
                emoji_text TEXT NOT NULL DEFAULT '',
                role_id INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (guild_id, message_id, emoji_key)
            );

            CREATE TABLE IF NOT EXISTS tag_responses (
                guild_id INTEGER NOT NULL DEFAULT 0,
                tag TEXT NOT NULL,
                response TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (guild_id, tag)
            );

            CREATE TABLE IF NOT EXISTS guild_settings (
                guild_id INTEGER PRIMARY KEY,
                bot_log_channel_id INTEGER NOT NULL DEFAULT 0,
                mod_log_channel_id INTEGER NOT NULL DEFAULT 0,
                firmware_notify_channel_id INTEGER NOT NULL DEFAULT 0,
                hi_channel_id INTEGER NOT NULL DEFAULT 0,
                hi_channel_text TEXT NOT NULL DEFAULT 'Hi :)',
                bad_words_enabled INTEGER NOT NULL DEFAULT 0,
                bad_words_list_json TEXT NOT NULL DEFAULT '[]',
                bad_words_warning_window_hours INTEGER NOT NULL DEFAULT 72,
                bad_words_warning_threshold INTEGER NOT NULL DEFAULT 3,
                bad_words_action TEXT NOT NULL DEFAULT 'timeout',
                bad_words_timeout_minutes INTEGER NOT NULL DEFAULT 60,
                firmware_monitor_enabled INTEGER NOT NULL DEFAULT -1,
                reddit_feed_notify_enabled INTEGER NOT NULL DEFAULT -1,
                youtube_notify_enabled INTEGER NOT NULL DEFAULT -1,
                linkedin_notify_enabled INTEGER NOT NULL DEFAULT -1,
                beta_program_notify_enabled INTEGER NOT NULL DEFAULT -1,
                forum_announcements_enabled INTEGER NOT NULL DEFAULT -1,
                forum_announcements_category_path TEXT NOT NULL DEFAULT '/c/glrouter/5',
                forum_announcements_channel_id INTEGER NOT NULL DEFAULT 0,
                forum_announcements_refresh_minutes INTEGER NOT NULL DEFAULT 60,
                discourse_enabled INTEGER NOT NULL DEFAULT -1,
                discourse_base_url TEXT NOT NULL DEFAULT '',
                discourse_api_key TEXT NOT NULL DEFAULT '',
                discourse_api_username TEXT NOT NULL DEFAULT '',
                discourse_profile_name TEXT NOT NULL DEFAULT '',
                discourse_request_timeout_seconds INTEGER NOT NULL DEFAULT 15,
                discourse_features_json TEXT NOT NULL DEFAULT '["search","topic_lookup","categories"]',
                access_role_id INTEGER NOT NULL DEFAULT 0,
                welcome_channel_id INTEGER NOT NULL DEFAULT 0,
                welcome_dm_enabled INTEGER NOT NULL DEFAULT 0,
                welcome_channel_image_enabled INTEGER NOT NULL DEFAULT 0,
                welcome_dm_image_enabled INTEGER NOT NULL DEFAULT 0,
                welcome_channel_message TEXT NOT NULL DEFAULT '',
                welcome_channel_messages TEXT NOT NULL DEFAULT '',
                welcome_dm_message TEXT NOT NULL DEFAULT '',
                welcome_image_filename TEXT NOT NULL DEFAULT '',
                welcome_image_media_type TEXT NOT NULL DEFAULT '',
                welcome_image_size_bytes INTEGER NOT NULL DEFAULT 0,
                welcome_image_width INTEGER NOT NULL DEFAULT 0,
                welcome_image_height INTEGER NOT NULL DEFAULT 0,
                welcome_image_base64 TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL,
                updated_by_email TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS honeypot_channels (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                channel_id INTEGER NOT NULL,
                action TEXT NOT NULL DEFAULT 'softban',
                delete_message_days INTEGER NOT NULL DEFAULT 1,
                timeout_hours INTEGER NOT NULL DEFAULT 24,
                role_id INTEGER NOT NULL DEFAULT 0,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                UNIQUE(guild_id, channel_id)
            );

            CREATE TABLE IF NOT EXISTS honeypot_logging_settings (
                guild_id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL DEFAULT 0,
                role_id INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL,
                updated_by_email TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS honeypot_join_guard_settings (
                guild_id INTEGER PRIMARY KEY,
                enabled INTEGER NOT NULL DEFAULT 0,
                min_account_age_hours INTEGER NOT NULL DEFAULT 72,
                action TEXT NOT NULL DEFAULT 'softban',
                delete_message_days INTEGER NOT NULL DEFAULT 1,
                timeout_hours INTEGER NOT NULL DEFAULT 24,
                role_id INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL,
                updated_by_email TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS actions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                action TEXT NOT NULL,
                status TEXT NOT NULL,
                moderator TEXT NOT NULL DEFAULT '',
                target TEXT NOT NULL DEFAULT '',
                reason TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS moderation_warnings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                user_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                warning_type TEXT NOT NULL DEFAULT 'bad_word',
                matched_term TEXT NOT NULL DEFAULT '',
                message_excerpt TEXT NOT NULL DEFAULT '',
                action_taken TEXT NOT NULL DEFAULT ''
            );

            -- One strike list across the servers this bot runs in.
            CREATE TABLE IF NOT EXISTS shared_bans (
                user_id INTEGER PRIMARY KEY,
                reason TEXT NOT NULL DEFAULT '',
                added_by TEXT NOT NULL DEFAULT '',
                added_at TEXT NOT NULL,
                source_guild_id INTEGER NOT NULL DEFAULT 0
            );

            -- Member reports waiting on a moderator, and the appeals they file later.
            CREATE TABLE IF NOT EXISTS moderation_reports (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                reporter_id INTEGER NOT NULL DEFAULT 0,
                target_id INTEGER NOT NULL DEFAULT 0,
                channel_id INTEGER NOT NULL DEFAULT 0,
                message_id INTEGER NOT NULL DEFAULT 0,
                reason TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'open',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS moderation_appeals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                user_id INTEGER NOT NULL DEFAULT 0,
                case_id INTEGER NOT NULL DEFAULT 0,
                text TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'open',
                created_at TEXT NOT NULL
            );

            -- Staff notes are separate from warnings: a note is context, not a strike,
            -- and it must never count toward an escalation threshold.
            CREATE TABLE IF NOT EXISTS moderation_notes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                user_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                author TEXT NOT NULL DEFAULT '',
                note TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS firmware_seen (
                entry_id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS command_permissions (
                guild_id INTEGER NOT NULL DEFAULT 0,
                command_key TEXT NOT NULL,
                mode TEXT NOT NULL,
                role_ids_json TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (guild_id, command_key)
            );

            CREATE TABLE IF NOT EXISTS reddit_feed_subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                subreddit TEXT NOT NULL,
                source_type TEXT NOT NULL DEFAULT 'subreddit',
                channel_id INTEGER NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                last_checked_at TEXT NOT NULL DEFAULT '',
                last_posted_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                UNIQUE(guild_id, subreddit, channel_id)
            );

            CREATE TABLE IF NOT EXISTS reddit_feed_seen_posts (
                feed_id INTEGER NOT NULL,
                post_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY(feed_id, post_id),
                FOREIGN KEY(feed_id) REFERENCES reddit_feed_subscriptions(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS reddit_auto_respond_rules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                subreddit TEXT NOT NULL,
                keyword_pattern TEXT NOT NULL,
                response_template TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                last_matched_post_id TEXT NOT NULL DEFAULT '',
                last_reply_posted_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                UNIQUE(guild_id, subreddit, keyword_pattern)
            );

            CREATE TABLE IF NOT EXISTS youtube_subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                source_url TEXT NOT NULL,
                channel_id TEXT NOT NULL,
                channel_title TEXT NOT NULL,
                target_channel_id INTEGER NOT NULL,
                target_channel_name TEXT NOT NULL,
                last_video_id TEXT NOT NULL DEFAULT '',
                last_video_title TEXT NOT NULL DEFAULT '',
                last_published_at TEXT NOT NULL DEFAULT '',
                last_checked_at TEXT NOT NULL DEFAULT '',
                last_posted_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                UNIQUE(guild_id, channel_id, target_channel_id)
            );

            CREATE TABLE IF NOT EXISTS linkedin_subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                source_url TEXT NOT NULL,
                profile_name TEXT NOT NULL DEFAULT '',
                target_channel_id INTEGER NOT NULL,
                target_channel_name TEXT NOT NULL DEFAULT '',
                last_post_id TEXT NOT NULL DEFAULT '',
                last_post_url TEXT NOT NULL DEFAULT '',
                last_post_text TEXT NOT NULL DEFAULT '',
                last_published_at TEXT NOT NULL DEFAULT '',
                last_checked_at TEXT NOT NULL DEFAULT '',
                last_posted_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                UNIQUE(guild_id, source_url, target_channel_id)
            );

            CREATE TABLE IF NOT EXISTS beta_program_subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                source_url TEXT NOT NULL,
                source_name TEXT NOT NULL DEFAULT '',
                target_channel_id INTEGER NOT NULL,
                target_channel_name TEXT NOT NULL DEFAULT '',
                last_snapshot_json TEXT NOT NULL DEFAULT '[]',
                last_checked_at TEXT NOT NULL DEFAULT '',
                last_posted_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                UNIQUE(guild_id, source_url, target_channel_id)
            );

            CREATE TABLE IF NOT EXISTS member_activity_summary (
                guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                username TEXT NOT NULL DEFAULT '',
                display_name TEXT NOT NULL DEFAULT '',
                first_message_at TEXT NOT NULL,
                last_message_at TEXT NOT NULL,
                total_messages INTEGER NOT NULL DEFAULT 0,
                total_active_days INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, user_id)
            );

            CREATE TABLE IF NOT EXISTS member_activity_recent_hourly (
                guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                hour_bucket TEXT NOT NULL,
                message_count INTEGER NOT NULL DEFAULT 0,
                last_message_at TEXT NOT NULL,
                PRIMARY KEY (guild_id, user_id, hour_bucket)
            );

            CREATE TABLE IF NOT EXISTS member_activity_seen_messages (
                guild_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (guild_id, message_id)
            );

            CREATE TABLE IF NOT EXISTS random_choice_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                selected_at TEXT NOT NULL,
                selected_by_user_id INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS web_users (
                email TEXT PRIMARY KEY,
                password_hash TEXT NOT NULL,
                is_admin INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS kv_store (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS guild_data_archives (
                guild_id INTEGER PRIMARY KEY,
                archived_at TEXT NOT NULL,
                purge_after_at TEXT NOT NULL,
                payload BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS forum_tag_subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                tag TEXT NOT NULL,
                feed_type TEXT NOT NULL DEFAULT 'tag',
                channel_id INTEGER NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                last_checked_at TEXT NOT NULL DEFAULT '',
                last_posted_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                -- Separate from the seen-topic rows: an empty first feed must still
                -- count as "baseline done", or the tag's first real topic is swallowed.
                baseline_initialized INTEGER NOT NULL DEFAULT 0,
                -- feed_type is part of the key: #announcement as a tag and
                -- #announcement as a category are two different feeds.
                UNIQUE(guild_id, feed_type, tag)
            );

            CREATE TABLE IF NOT EXISTS forum_tag_seen_posts (
                subscription_id INTEGER NOT NULL,
                topic_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY(subscription_id, topic_id),
                FOREIGN KEY(subscription_id) REFERENCES forum_tag_subscriptions(id) ON DELETE CASCADE
            );

            -- Discourse forum statistics. Raw rows, not aggregates: every metric
            -- (daily/hourly/weekly counts, threads handled, response time) is a query
            -- over these, so adding a metric needs no migration.
            CREATE TABLE IF NOT EXISTS discourse_posts (
                post_id INTEGER PRIMARY KEY,
                topic_id INTEGER NOT NULL,
                username TEXT NOT NULL,
                post_number INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                ingested_at TEXT NOT NULL
            );

            -- /posts.json carries no category_id, so category scoping needs this map.
            CREATE TABLE IF NOT EXISTS discourse_topics (
                topic_id INTEGER PRIMARY KEY,
                category_slug TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            -- Current group membership only; Discourse exposes no history of it.
            CREATE TABLE IF NOT EXISTS discourse_staff (
                username TEXT PRIMARY KEY,
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_discourse_posts_created
                ON discourse_posts(created_at);
            CREATE INDEX IF NOT EXISTS idx_discourse_posts_topic
                ON discourse_posts(topic_id, post_number);
            CREATE INDEX IF NOT EXISTS idx_discourse_posts_username
                ON discourse_posts(username);
            CREATE INDEX IF NOT EXISTS idx_discourse_topics_category
                ON discourse_topics(category_slug);

            -- Staff posts already joined to their category. Queries read this view so
            -- the join is not rebuilt by string interpolation in every statement.
            -- LEFT JOIN on topics: a post in an unmapped topic must still count when
            -- no category scope is requested, and it drops out only under a scope.
            DROP VIEW IF EXISTS discourse_staff_posts;
            CREATE VIEW discourse_staff_posts AS
            SELECT p.topic_id, p.username, p.post_number, p.created_at, t.category_slug
            FROM discourse_posts p
            JOIN discourse_staff s ON s.username = p.username
            LEFT JOIN discourse_topics t ON t.topic_id = p.topic_id;

            CREATE INDEX IF NOT EXISTS idx_actions_created_at ON actions(created_at);
            CREATE INDEX IF NOT EXISTS idx_honeypot_channels_guild_id
                ON honeypot_channels(guild_id);
            CREATE INDEX IF NOT EXISTS idx_honeypot_channels_enabled
                ON honeypot_channels(enabled);
            CREATE INDEX IF NOT EXISTS idx_moderation_warnings_guild_user_created_at
                ON moderation_warnings(guild_id, user_id, created_at);
            CREATE INDEX IF NOT EXISTS idx_reddit_feed_subscriptions_subreddit
                ON reddit_feed_subscriptions(subreddit);
            CREATE INDEX IF NOT EXISTS idx_reddit_feed_subscriptions_enabled
                ON reddit_feed_subscriptions(enabled);
            CREATE INDEX IF NOT EXISTS idx_reddit_feed_seen_posts_feed_id
                ON reddit_feed_seen_posts(feed_id);
            CREATE INDEX IF NOT EXISTS idx_youtube_subscriptions_enabled
                ON youtube_subscriptions(enabled);
            CREATE INDEX IF NOT EXISTS idx_linkedin_subscriptions_enabled
                ON linkedin_subscriptions(enabled);
            CREATE INDEX IF NOT EXISTS idx_beta_program_subscriptions_enabled
                ON beta_program_subscriptions(enabled);
            CREATE INDEX IF NOT EXISTS idx_forum_tag_subscriptions_guild_id
                ON forum_tag_subscriptions(guild_id);
            CREATE INDEX IF NOT EXISTS idx_forum_tag_subscriptions_enabled
                ON forum_tag_subscriptions(enabled);
            CREATE INDEX IF NOT EXISTS idx_forum_tag_seen_posts_subscription_id
                ON forum_tag_seen_posts(subscription_id);
            CREATE TABLE IF NOT EXISTS irc_bridge_servers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                name TEXT NOT NULL,
                host TEXT NOT NULL,
                port INTEGER NOT NULL DEFAULT 6667,
                use_tls INTEGER NOT NULL DEFAULT 0,
                password TEXT NOT NULL DEFAULT '',
                nickname TEXT NOT NULL DEFAULT 'BridgeBot',
                username TEXT NOT NULL DEFAULT 'bridgebot',
                realname TEXT NOT NULL DEFAULT 'BridgeBot',
                reconnect_delay_seconds INTEGER NOT NULL DEFAULT 10,
                max_reconnect_delay_seconds INTEGER NOT NULL DEFAULT 300,
                ping_timeout_seconds INTEGER NOT NULL DEFAULT 120,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS irc_bridge_channels (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                server_id INTEGER NOT NULL DEFAULT 0,
                irc_channel TEXT NOT NULL,
                discord_channel_id INTEGER NOT NULL DEFAULT 0,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(guild_id, server_id, irc_channel, discord_channel_id)
            );
            CREATE INDEX IF NOT EXISTS idx_irc_bridge_channels_guild_id
                ON irc_bridge_channels(guild_id);
            CREATE INDEX IF NOT EXISTS idx_irc_bridge_channels_server_id
                ON irc_bridge_channels(server_id);
            CREATE TABLE IF NOT EXISTS discourse_announcement_seen (
                topic_id INTEGER NOT NULL,
                guild_id INTEGER NOT NULL,
                posted_at TEXT NOT NULL,
                PRIMARY KEY (topic_id, guild_id)
            );
            CREATE INDEX IF NOT EXISTS idx_discourse_announcement_seen_guild_id
                ON discourse_announcement_seen(guild_id);
            CREATE INDEX IF NOT EXISTS idx_member_activity_summary_last_message
                ON member_activity_summary(last_message_at);
            CREATE INDEX IF NOT EXISTS idx_member_activity_recent_hourly_bucket
                ON member_activity_recent_hourly(hour_bucket);
            CREATE INDEX IF NOT EXISTS idx_member_activity_seen_messages_created_at
                ON member_activity_seen_messages(created_at);
            CREATE INDEX IF NOT EXISTS idx_random_choice_history_guild_selected_at
                ON random_choice_history(guild_id, selected_at);
            CREATE INDEX IF NOT EXISTS idx_random_choice_history_guild_user_selected_at
                ON random_choice_history(guild_id, user_id, selected_at);
            CREATE INDEX IF NOT EXISTS idx_guild_data_archives_purge_after_at
                ON guild_data_archives(purge_after_at);
            """
        )
        command_permission_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(command_permissions)").fetchall()}
        ensure_role_access_schema_locked(conn)
        ensure_reaction_roles_schema_locked(conn)
        ensure_member_links_schema(conn)

        tag_response_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(tag_responses)").fetchall()}
        if "guild_id" not in tag_response_columns:
            conn.executescript(
                """
                CREATE TABLE tag_responses_new (
                    guild_id INTEGER NOT NULL,
                    tag TEXT NOT NULL,
                    response TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (guild_id, tag)
                );
                INSERT INTO tag_responses_new (guild_id, tag, response, updated_at)
                SELECT 0, tag, response, updated_at
                FROM tag_responses;
                DROP TABLE tag_responses;
                ALTER TABLE tag_responses_new RENAME TO tag_responses;
                CREATE INDEX IF NOT EXISTS idx_tag_responses_guild_id ON tag_responses(guild_id);
                """
            )

        forum_tag_subscription_columns = {
            str(row["name"])
            for row in conn.execute("PRAGMA table_info(forum_tag_subscriptions)").fetchall()
        }
        if "baseline_initialized" not in forum_tag_subscription_columns:
            conn.execute(
                "ALTER TABLE forum_tag_subscriptions ADD COLUMN baseline_initialized INTEGER NOT NULL DEFAULT 0"
            )
        if "feed_type" not in forum_tag_subscription_columns:
            conn.execute(
                "ALTER TABLE forum_tag_subscriptions ADD COLUMN feed_type TEXT NOT NULL DEFAULT 'tag'"
            )

        # Older databases carry UNIQUE(guild_id, tag). That makes a tag and a
        # category of the same slug collide, and the duplicate surfaces as
        # "already configured". SQLite cannot drop a constraint, so rebuild the
        # table. foreign_keys is ON, so DROP TABLE would cascade into
        # forum_tag_seen_posts -- the seen rows are stashed and restored.
        #
        # The table DDL is read with a bound parameter instead of interpolating an
        # index name into PRAGMA index_info(): SQLite cannot parameterise a PRAGMA,
        # and the f-string form is a real formatted-SQL pattern (code-scanning
        # alert 282). A two-column UNIQUE is exactly the pre-feed_type schema.
        forum_tag_ddl_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
            ("forum_tag_subscriptions",),
        ).fetchone()
        forum_tag_table_ddl = str((forum_tag_ddl_row["sql"] if forum_tag_ddl_row else "") or "")
        forum_tag_needs_rebuild = bool(
            re.search(r"UNIQUE\s*\(\s*guild_id\s*,\s*tag\s*\)", forum_tag_table_ddl, re.IGNORECASE)
        )
        if forum_tag_needs_rebuild:
            conn.executescript(
                """
                CREATE TEMP TABLE _forum_tag_seen_backup AS
                    SELECT subscription_id, topic_id, created_at FROM forum_tag_seen_posts;

                CREATE TABLE forum_tag_subscriptions_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    guild_id INTEGER NOT NULL DEFAULT 0,
                    tag TEXT NOT NULL,
                    feed_type TEXT NOT NULL DEFAULT 'tag',
                    channel_id INTEGER NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    created_by_email TEXT NOT NULL DEFAULT '',
                    updated_by_email TEXT NOT NULL DEFAULT '',
                    last_checked_at TEXT NOT NULL DEFAULT '',
                    last_posted_at TEXT NOT NULL DEFAULT '',
                    last_error TEXT NOT NULL DEFAULT '',
                    baseline_initialized INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(guild_id, feed_type, tag)
                );

                INSERT INTO forum_tag_subscriptions_new (
                    id, guild_id, tag, feed_type, channel_id, enabled,
                    created_at, updated_at, created_by_email, updated_by_email,
                    last_checked_at, last_posted_at, last_error, baseline_initialized
                )
                SELECT
                    id, guild_id, tag, feed_type, channel_id, enabled,
                    created_at, updated_at, created_by_email, updated_by_email,
                    last_checked_at, last_posted_at, last_error, baseline_initialized
                FROM forum_tag_subscriptions;

                DROP TABLE forum_tag_subscriptions;
                ALTER TABLE forum_tag_subscriptions_new RENAME TO forum_tag_subscriptions;

                CREATE INDEX IF NOT EXISTS idx_forum_tag_subscriptions_guild_id
                    ON forum_tag_subscriptions(guild_id);
                CREATE INDEX IF NOT EXISTS idx_forum_tag_subscriptions_enabled
                    ON forum_tag_subscriptions(enabled);

                INSERT OR IGNORE INTO forum_tag_seen_posts (subscription_id, topic_id, created_at)
                    SELECT subscription_id, topic_id, created_at FROM _forum_tag_seen_backup;

                DROP TABLE _forum_tag_seen_backup;
                """
            )
            logger.info("Rebuilt forum_tag_subscriptions with feed_type in the unique key")

        guild_settings_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(guild_settings)").fetchall()}
        if "bad_words_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN bad_words_enabled INTEGER NOT NULL DEFAULT 0")
        if "bad_words_list_json" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN bad_words_list_json TEXT NOT NULL DEFAULT '[]'")
        if "bad_words_warning_window_hours" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN bad_words_warning_window_hours INTEGER NOT NULL DEFAULT 72")
        if "bad_words_warning_threshold" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN bad_words_warning_threshold INTEGER NOT NULL DEFAULT 3")
        if "bad_words_action" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN bad_words_action TEXT NOT NULL DEFAULT 'timeout'")
        if "bad_words_timeout_minutes" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN bad_words_timeout_minutes INTEGER NOT NULL DEFAULT 60")
        if "firmware_monitor_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN firmware_monitor_enabled INTEGER NOT NULL DEFAULT -1")
        if "reddit_feed_notify_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN reddit_feed_notify_enabled INTEGER NOT NULL DEFAULT -1")
        if "youtube_notify_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN youtube_notify_enabled INTEGER NOT NULL DEFAULT -1")
        if "linkedin_notify_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN linkedin_notify_enabled INTEGER NOT NULL DEFAULT -1")
        if "beta_program_notify_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN beta_program_notify_enabled INTEGER NOT NULL DEFAULT -1")
        if "hi_channel_id" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN hi_channel_id INTEGER NOT NULL DEFAULT 0")
        if "hi_channel_text" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN hi_channel_text TEXT NOT NULL DEFAULT 'Hi :)'")
        if "discourse_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN discourse_enabled INTEGER NOT NULL DEFAULT -1")
        if "discourse_base_url" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN discourse_base_url TEXT NOT NULL DEFAULT ''")
        if "discourse_api_key" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN discourse_api_key TEXT NOT NULL DEFAULT ''")
        if "discourse_api_username" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN discourse_api_username TEXT NOT NULL DEFAULT ''")
        if "discourse_profile_name" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN discourse_profile_name TEXT NOT NULL DEFAULT ''")
        if "discourse_request_timeout_seconds" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN discourse_request_timeout_seconds INTEGER NOT NULL DEFAULT 15")
        if "discourse_features_json" not in guild_settings_columns:
            conn.execute(
                "ALTER TABLE guild_settings ADD COLUMN discourse_features_json TEXT NOT NULL DEFAULT '[\"search\",\"topic_lookup\",\"categories\"]'"
            )
        if "welcome_channel_id" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_channel_id INTEGER NOT NULL DEFAULT 0")
        if "welcome_dm_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_dm_enabled INTEGER NOT NULL DEFAULT 0")
        if "welcome_channel_image_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_channel_image_enabled INTEGER NOT NULL DEFAULT 0")
        if "welcome_dm_image_enabled" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_dm_image_enabled INTEGER NOT NULL DEFAULT 0")
        if "welcome_channel_message" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_channel_message TEXT NOT NULL DEFAULT ''")
        if "welcome_channel_messages" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_channel_messages TEXT NOT NULL DEFAULT ''")
        if "welcome_dm_message" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_dm_message TEXT NOT NULL DEFAULT ''")
        if "welcome_image_filename" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_image_filename TEXT NOT NULL DEFAULT ''")
        if "welcome_image_media_type" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_image_media_type TEXT NOT NULL DEFAULT ''")
        if "welcome_image_size_bytes" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_image_size_bytes INTEGER NOT NULL DEFAULT 0")
        if "welcome_image_width" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_image_width INTEGER NOT NULL DEFAULT 0")
        if "welcome_image_height" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_image_height INTEGER NOT NULL DEFAULT 0")
        if "welcome_image_base64" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN welcome_image_base64 TEXT NOT NULL DEFAULT ''")
        if "ticket_role_map_json" not in guild_settings_columns:
            conn.execute("ALTER TABLE guild_settings ADD COLUMN ticket_role_map_json TEXT NOT NULL DEFAULT '{}'")
        if "forum_announcements_category_path" not in guild_settings_columns:
            conn.execute(
                "ALTER TABLE guild_settings ADD COLUMN forum_announcements_category_path TEXT NOT NULL DEFAULT '/c/glrouter/5'"
            )
        if "forum_announcements_refresh_minutes" not in guild_settings_columns:
            conn.execute(
                "ALTER TABLE guild_settings ADD COLUMN forum_announcements_refresh_minutes INTEGER NOT NULL DEFAULT 60"
            )

        action_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(actions)").fetchall()}
        if "guild_id" not in action_columns:
            conn.executescript(
                """
                CREATE TABLE actions_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    guild_id INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    action TEXT NOT NULL,
                    status TEXT NOT NULL,
                    moderator TEXT NOT NULL DEFAULT '',
                    target TEXT NOT NULL DEFAULT '',
                    reason TEXT NOT NULL DEFAULT ''
                );
                INSERT INTO actions_new (id, guild_id, created_at, action, status, moderator, target, reason)
                SELECT id, 0, created_at, action, status, moderator, target, reason
                FROM actions;
                DROP TABLE actions;
                ALTER TABLE actions_new RENAME TO actions;
                CREATE INDEX IF NOT EXISTS idx_actions_created_at ON actions(created_at);
                """
            )

        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_moderation_warnings_guild_user_created_at
            ON moderation_warnings(guild_id, user_id, created_at)
            """
        )

        if "guild_id" not in command_permission_columns:
            conn.executescript(
                """
                CREATE TABLE command_permissions_new (
                    guild_id INTEGER NOT NULL,
                    command_key TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    role_ids_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (guild_id, command_key)
                );
                INSERT INTO command_permissions_new (
                    guild_id,
                    command_key,
                    mode,
                    role_ids_json,
                    updated_at
                )
                SELECT 0, command_key, mode, role_ids_json, updated_at
                FROM command_permissions;
                DROP TABLE command_permissions;
                ALTER TABLE command_permissions_new RENAME TO command_permissions;
                """
            )

        reddit_feed_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(reddit_feed_subscriptions)").fetchall()}
        if "guild_id" not in reddit_feed_columns:
            conn.executescript(
                """
                CREATE TABLE reddit_feed_subscriptions_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    guild_id INTEGER NOT NULL,
                    subreddit TEXT NOT NULL,
                    channel_id INTEGER NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    created_by_email TEXT NOT NULL DEFAULT '',
                    updated_by_email TEXT NOT NULL DEFAULT '',
                    last_checked_at TEXT NOT NULL DEFAULT '',
                    last_posted_at TEXT NOT NULL DEFAULT '',
                    last_error TEXT NOT NULL DEFAULT '',
                    UNIQUE(guild_id, subreddit, channel_id)
                );
                INSERT INTO reddit_feed_subscriptions_new (
                    id,
                    guild_id,
                    subreddit,
                    channel_id,
                    enabled,
                    created_at,
                    updated_at,
                    created_by_email,
                    updated_by_email,
                    last_checked_at,
                    last_posted_at,
                    last_error
                )
                SELECT
                    id,
                    0,
                    subreddit,
                    channel_id,
                    enabled,
                    created_at,
                    updated_at,
                    created_by_email,
                    updated_by_email,
                    last_checked_at,
                    last_posted_at,
                    last_error
                FROM reddit_feed_subscriptions;
                DROP TABLE reddit_feed_subscriptions;
                ALTER TABLE reddit_feed_subscriptions_new RENAME TO reddit_feed_subscriptions;
                CREATE INDEX IF NOT EXISTS idx_reddit_feed_subscriptions_subreddit
                    ON reddit_feed_subscriptions(subreddit);
                CREATE INDEX IF NOT EXISTS idx_reddit_feed_subscriptions_enabled
                    ON reddit_feed_subscriptions(enabled);
                """
            )

        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_role_codes_guild_id
                ON role_codes(guild_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_invite_roles_guild_id
                ON invite_roles(guild_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_tag_responses_guild_id
                ON tag_responses(guild_id)
            """
        )
        # The action list filters by guild and orders by time. The composite index
        # serves both, so the single-column one it supersedes is dropped rather than
        # maintained twice on every insert.
        conn.execute("DROP INDEX IF EXISTS idx_actions_guild_id")
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_actions_guild_created
                ON actions(guild_id, created_at)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_moderation_warnings_guild_id
                ON moderation_warnings(guild_id)
            """
        )

        # Migration: add source_type column to reddit_feed_subscriptions if missing
        reddit_feed_columns = {
            str(row["name"])
            for row in conn.execute(
                "PRAGMA table_info(reddit_feed_subscriptions)"
            ).fetchall()
        }
        if "source_type" not in reddit_feed_columns:
            conn.execute(
                "ALTER TABLE reddit_feed_subscriptions "
                "ADD COLUMN source_type TEXT NOT NULL DEFAULT 'subreddit'"
            )

        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_reddit_feed_subscriptions_guild_id
                ON reddit_feed_subscriptions(guild_id)
            """
        )

        # Ensure reddit_auto_respond_rules table exists (for Reddit auto-responder feature)
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reddit_auto_respond_rules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL DEFAULT 0,
                subreddit TEXT NOT NULL,
                keyword_pattern TEXT NOT NULL,
                response_template TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT '',
                created_by_email TEXT NOT NULL DEFAULT '',
                updated_by_email TEXT NOT NULL DEFAULT '',
                last_matched_post_id TEXT NOT NULL DEFAULT '',
                last_reply_posted_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                UNIQUE(guild_id, subreddit, keyword_pattern)
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_reddit_auto_respond_rules_guild
                ON reddit_auto_respond_rules(guild_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_reddit_auto_respond_rules_enabled
                ON reddit_auto_respond_rules(enabled)
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reddit_auto_respond_seen_replies (
                rule_id INTEGER NOT NULL,
                post_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY(rule_id, post_id),
                FOREIGN KEY(rule_id) REFERENCES reddit_auto_respond_rules(id) ON DELETE CASCADE
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_reddit_auto_respond_seen_replies_rule_id
                ON reddit_auto_respond_seen_replies(rule_id)
            """
        )

        youtube_subscription_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(youtube_subscriptions)").fetchall()}
        if "guild_id" not in youtube_subscription_columns:
            conn.executescript(
                """
                CREATE TABLE youtube_subscriptions_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    guild_id INTEGER NOT NULL,
                    source_url TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    channel_title TEXT NOT NULL,
                    target_channel_id INTEGER NOT NULL,
                    target_channel_name TEXT NOT NULL,
                    last_video_id TEXT NOT NULL DEFAULT '',
                    last_video_title TEXT NOT NULL DEFAULT '',
                    last_published_at TEXT NOT NULL DEFAULT '',
                    last_checked_at TEXT NOT NULL DEFAULT '',
                    last_posted_at TEXT NOT NULL DEFAULT '',
                    last_error TEXT NOT NULL DEFAULT '',
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    created_by_email TEXT NOT NULL DEFAULT '',
                    updated_by_email TEXT NOT NULL DEFAULT '',
                    UNIQUE(guild_id, channel_id, target_channel_id)
                );
                INSERT INTO youtube_subscriptions_new (
                    id,
                    guild_id,
                    source_url,
                    channel_id,
                    channel_title,
                    target_channel_id,
                    target_channel_name,
                    last_video_id,
                    last_video_title,
                    last_published_at,
                    last_checked_at,
                    last_posted_at,
                    last_error,
                    enabled,
                    created_at,
                    updated_at,
                    created_by_email,
                    updated_by_email
                )
                SELECT
                    id,
                    0,
                    source_url,
                    channel_id,
                    channel_title,
                    target_channel_id,
                    target_channel_name,
                    last_video_id,
                    last_video_title,
                    last_published_at,
                    '',
                    '',
                    '',
                    enabled,
                    created_at,
                    updated_at,
                    created_by_email,
                    updated_by_email
                FROM youtube_subscriptions;
                DROP TABLE youtube_subscriptions;
                ALTER TABLE youtube_subscriptions_new RENAME TO youtube_subscriptions;
                CREATE INDEX IF NOT EXISTS idx_youtube_subscriptions_enabled
                    ON youtube_subscriptions(enabled);
                """
            )
        youtube_subscription_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(youtube_subscriptions)").fetchall()}
        if "last_checked_at" not in youtube_subscription_columns:
            conn.execute("ALTER TABLE youtube_subscriptions ADD COLUMN last_checked_at TEXT NOT NULL DEFAULT ''")
        if "last_posted_at" not in youtube_subscription_columns:
            conn.execute("ALTER TABLE youtube_subscriptions ADD COLUMN last_posted_at TEXT NOT NULL DEFAULT ''")
        if "last_error" not in youtube_subscription_columns:
            conn.execute("ALTER TABLE youtube_subscriptions ADD COLUMN last_error TEXT NOT NULL DEFAULT ''")

        # Manual warnings need a reason, an author, a cleared stamp and a case number.
        # Added here rather than in the CREATE above so an existing database gains them
        # without a rebuild.
        moderation_warning_columns = {
            str(row["name"]) for row in conn.execute("PRAGMA table_info(moderation_warnings)").fetchall()
        }
        # Complete statements, not a formatted template: the column names are fixed and
        # a literal keeps both the SQL scanner and a reader happy.
        for column_name, statement in (
            ("reason", "ALTER TABLE moderation_warnings ADD COLUMN reason TEXT NOT NULL DEFAULT ''"),
            ("moderator", "ALTER TABLE moderation_warnings ADD COLUMN moderator TEXT NOT NULL DEFAULT ''"),
            ("cleared_at", "ALTER TABLE moderation_warnings ADD COLUMN cleared_at TEXT NOT NULL DEFAULT ''"),
            ("case_id", "ALTER TABLE moderation_warnings ADD COLUMN case_id INTEGER NOT NULL DEFAULT 0"),
        ):
            if column_name not in moderation_warning_columns:
                conn.execute(statement)
        # Rows written before case_id existed carry 0, while the UI shows their row id.
        # Backfilling makes the number a member quotes the number that clears.
        conn.execute("UPDATE moderation_warnings SET case_id = id WHERE case_id = 0")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_moderation_warnings_guild_user_case "
            "ON moderation_warnings(guild_id, user_id, case_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_moderation_notes_guild_user "
            "ON moderation_notes(guild_id, user_id)"
        )

        member_activity_summary_columns = {
            str(row["name"]) for row in conn.execute("PRAGMA table_info(member_activity_summary)").fetchall()
        }
        if member_activity_summary_columns and "guild_id" not in member_activity_summary_columns:
            conn.executescript(
                """
                CREATE TABLE member_activity_summary_new (
                    guild_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    username TEXT NOT NULL DEFAULT '',
                    display_name TEXT NOT NULL DEFAULT '',
                    first_message_at TEXT NOT NULL,
                    last_message_at TEXT NOT NULL,
                    total_messages INTEGER NOT NULL DEFAULT 0,
                    total_active_days INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (guild_id, user_id)
                );
                INSERT INTO member_activity_summary_new (
                    guild_id,
                    user_id,
                    username,
                    display_name,
                    first_message_at,
                    last_message_at,
                    total_messages,
                    total_active_days
                )
                SELECT
                    0,
                    user_id,
                    username,
                    display_name,
                    first_message_at,
                    last_message_at,
                    total_messages,
                    total_active_days
                FROM member_activity_summary;
                DROP TABLE member_activity_summary;
                ALTER TABLE member_activity_summary_new RENAME TO member_activity_summary;
                CREATE INDEX IF NOT EXISTS idx_member_activity_summary_last_message
                    ON member_activity_summary(last_message_at);
                """
            )

        # Created after the rebuild above: on a database that predates guild_id the
        # column does not exist until that migration has run, and creating the index
        # earlier makes the whole schema script fail at startup.
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_member_activity_summary_guild_total
                ON member_activity_summary(guild_id, total_messages)
            """
        )

        member_activity_recent_columns = {
            str(row["name"]) for row in conn.execute("PRAGMA table_info(member_activity_recent_hourly)").fetchall()
        }
        if member_activity_recent_columns and "guild_id" not in member_activity_recent_columns:
            conn.executescript(
                """
                CREATE TABLE member_activity_recent_hourly_new (
                    guild_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    hour_bucket TEXT NOT NULL,
                    message_count INTEGER NOT NULL DEFAULT 0,
                    last_message_at TEXT NOT NULL,
                    PRIMARY KEY (guild_id, user_id, hour_bucket)
                );
                INSERT INTO member_activity_recent_hourly_new (
                    guild_id,
                    user_id,
                    hour_bucket,
                    message_count,
                    last_message_at
                )
                SELECT
                    0,
                    user_id,
                    hour_bucket,
                    message_count,
                    last_message_at
                FROM member_activity_recent_hourly;
                DROP TABLE member_activity_recent_hourly;
                ALTER TABLE member_activity_recent_hourly_new RENAME TO member_activity_recent_hourly;
                CREATE INDEX IF NOT EXISTS idx_member_activity_recent_hourly_bucket
                    ON member_activity_recent_hourly(hour_bucket);
                """
            )

        member_activity_seen_columns = {
            str(row["name"]) for row in conn.execute("PRAGMA table_info(member_activity_seen_messages)").fetchall()
        }
        if member_activity_seen_columns and "guild_id" not in member_activity_seen_columns:
            conn.executescript(
                """
                CREATE TABLE member_activity_seen_messages_new (
                    guild_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (guild_id, message_id)
                );
                INSERT INTO member_activity_seen_messages_new (
                    guild_id,
                    message_id,
                    created_at
                )
                SELECT
                    0,
                    message_id,
                    created_at
                FROM member_activity_seen_messages;
                DROP TABLE member_activity_seen_messages;
                ALTER TABLE member_activity_seen_messages_new RENAME TO member_activity_seen_messages;
                CREATE INDEX IF NOT EXISTS idx_member_activity_seen_messages_created_at
                    ON member_activity_seen_messages(created_at);
                """
            )

        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_youtube_subscriptions_guild_id
                ON youtube_subscriptions(guild_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_linkedin_subscriptions_guild_id
                ON linkedin_subscriptions(guild_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_beta_program_subscriptions_guild_id
                ON beta_program_subscriptions(guild_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_member_activity_summary_guild_id
                ON member_activity_summary(guild_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_member_activity_recent_hourly_guild_bucket
                ON member_activity_recent_hourly(guild_id, hour_bucket)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_member_activity_seen_messages_guild_created
                ON member_activity_seen_messages(guild_id, created_at)
            """
        )

        conn.execute(
            "UPDATE role_codes SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE invite_roles SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE reaction_roles SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE tag_responses SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE command_permissions SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE reddit_feed_subscriptions SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE actions SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE youtube_subscriptions SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE member_activity_summary SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE member_activity_recent_hourly SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )
        conn.execute(
            "UPDATE member_activity_seen_messages SET guild_id = ? WHERE guild_id = 0",
            (GUILD_ID,),
        )


def db_kv_get(key: str):
    with with_db() as conn:
        row = conn.execute(
            "SELECT value FROM kv_store WHERE key = ?",
            (key,),
        ).fetchone()
    return row["value"] if row else None


def db_kv_set(key: str, value: str):
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO kv_store (key, value, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at
            """,
            (key, value, now_iso),
        )


def db_kv_delete(key: str):
    with with_db(commit=True) as conn:
        conn.execute("DELETE FROM kv_store WHERE key = ?", (key,))


def default_guild_settings():
    return guild_state_manager.default_guild_settings()


def build_web_actor_audit_label(actor_email: str, display_name: str = ""):
    return guild_state_manager.build_web_actor_audit_label(actor_email, display_name)


def load_guild_settings(guild_id: int | None = None):
    return guild_state_manager.load_guild_settings(guild_id)


def save_guild_settings(
    guild_id: int | None,
    payload: dict | None,
    actor_email: str = "",
):
    return guild_state_manager.save_guild_settings(guild_id, payload, actor_email=actor_email)


def get_effective_guild_setting(guild_id: int | None, key: str, fallback_value: int = 0):
    return guild_state_manager.get_effective_guild_setting(guild_id, key, fallback_value)


def get_effective_guild_feature_enabled(guild_id: int | None, key: str, fallback_value: bool = False):
    return guild_state_manager.get_effective_guild_feature_enabled(guild_id, key, fallback_value)


def get_effective_logging_channel_id(guild_id: int | None):
    resolved = guild_state_manager.get_effective_logging_channel_id(guild_id)
    logger.info(
        "WEB_AUDIT resolve_log_channel source=get_effective_logging_channel_id guild_id=%s resolved_channel_id=%s",
        guild_id,
        resolved,
    )
    return resolved


def record_action_safe(
    action: str,
    status: str,
    moderator: str = "",
    target: str = "",
    reason: str = "",
    guild_id: int | None = None,
):
    return guild_state_manager.record_action_safe(
        action,
        status,
        moderator=moderator,
        target=target,
        reason=reason,
        guild_id=guild_id,
    )


def list_recent_actions(guild_id: int | None, limit: int = 200):
    return guild_state_manager.list_recent_actions(guild_id, limit)


def record_moderation_warning(
    *,
    guild_id: int | None,
    user_id: int,
    warning_type: str = "bad_word",
    matched_term: str = "",
    message_excerpt: str = "",
    action_taken: str = "",
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO moderation_warnings (
                guild_id,
                user_id,
                created_at,
                warning_type,
                matched_term,
                message_excerpt,
                action_taken
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                int(user_id),
                datetime.now(UTC).isoformat(),
                str(warning_type or "bad_word").strip() or "bad_word",
                truncate_log_text(str(matched_term or "").strip(), max_length=120),
                truncate_log_text(sanitize_log_text(str(message_excerpt or "").strip()), max_length=500),
                truncate_log_text(str(action_taken or "").strip(), max_length=120),
            ),
        )


def count_recent_moderation_warnings(guild_id: int | None, user_id: int, *, within_hours: int = 72) -> int:
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_hours = max(1, int(within_hours or 72))
    cutoff = (datetime.now(UTC) - timedelta(hours=safe_hours)).isoformat()
    with with_db() as conn:
        row = conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM moderation_warnings
            WHERE guild_id = ? AND user_id = ? AND created_at >= ?
              AND (cleared_at IS NULL OR cleared_at = '')
            """,
            (safe_guild_id, int(user_id), cutoff),
        ).fetchone()
    return int((row["total"] if row else 0) or 0)


def ensure_random_choice_history_schema_locked(conn):
    return guild_state_manager.ensure_random_choice_history_schema_locked(conn)


def prune_random_choice_history_locked(conn, current_dt: datetime):
    return guild_state_manager.prune_random_choice_history_locked(conn, current_dt)


def list_recent_random_choice_user_ids(guild_id: int | None, since_dt: datetime):
    return guild_state_manager.list_recent_random_choice_user_ids(guild_id, since_dt)


def record_random_choice_selection(
    guild_id: int | None,
    user_id: int,
    *,
    selected_by_user_id: int = 0,
    selected_at: datetime | None = None,
):
    return guild_state_manager.record_random_choice_selection(
        guild_id,
        user_id,
        selected_by_user_id=selected_by_user_id,
        selected_at=selected_at,
    )


def parse_iso_datetime_utc(raw_value) -> datetime | None:
    return guild_state_manager.parse_iso_datetime_utc(raw_value)


def normalize_activity_timestamp(raw_value=None) -> datetime:
    return guild_state_manager.normalize_activity_timestamp(raw_value)


def get_member_activity_backfill_target_guild_id() -> int:
    return guild_state_manager.get_member_activity_backfill_target_guild_id()


def load_member_activity_backfill_state(guild_id: int, since_dt: datetime) -> dict:
    return guild_state_manager.load_member_activity_backfill_state(guild_id, since_dt)


def save_member_activity_backfill_state(guild_id: int, since_dt: datetime, payload: dict):
    return guild_state_manager.save_member_activity_backfill_state(guild_id, since_dt, payload)


def clear_guild_runtime_state(guild_id: int):
    return guild_state_manager.clear_guild_runtime_state(guild_id)


def list_member_activity_backfill_completed_ranges(guild_id: int):
    return guild_state_manager.list_member_activity_backfill_completed_ranges(guild_id)


guild_state_manager = GuildStateManager(
    get_db_connection=get_db_connection,
    db_lock=db_lock,
    normalize_target_guild_id=normalize_target_guild_id,
    require_managed_guild_id=require_managed_guild_id,
    db_kv_get=db_kv_get,
    db_kv_set=db_kv_set,
    parse_int_setting=parse_int_setting,
    logger=logger,
    role_file=ROLE_FILE,
    bot_log_channel_id=BOT_LOG_CHANNEL_ID,
    mod_log_channel_id=MOD_LOG_CHANNEL_ID,
    firmware_notify_channel_id=FIRMWARE_NOTIFY_CHANNEL_ID,
    random_choice_history_retention_days=RANDOM_CHOICE_HISTORY_RETENTION_DAYS,
    member_activity_backfill_guild_id_raw=MEMBER_ACTIVITY_BACKFILL_GUILD_ID_RAW,
    default_guild_id=GUILD_ID,
    member_activity_backfill_state_key=member_activity_backfill_state_key,
    extract_member_activity_backfill_completed_ranges=extract_member_activity_backfill_completed_ranges,
    audit_hash_secret=os.getenv("WEB_ADMIN_SESSION_SECRET", ""),
    invite_roles_by_guild=invite_roles_by_guild,
    invite_uses_by_guild=invite_uses_by_guild,
    reaction_roles_by_guild=reaction_roles_by_guild,
    tag_response_cache=tag_response_cache,
    tag_command_names_by_guild=tag_command_names_by_guild,
    guild_settings_cache=guild_settings_cache,
    command_permissions_cache=command_permissions_cache,
    discord_catalog_cache=discord_catalog_cache,
)

guild_archive_manager = GuildArchiveManager(
    get_db_connection=get_db_connection,
    db_lock=db_lock,
    ensure_member_activity_schema_locked=lambda conn: ensure_member_activity_schema_locked(conn),
    clear_guild_runtime_state=clear_guild_runtime_state,
    retention_days=GUILD_DATA_ARCHIVE_RETENTION_DAYS,
)


def archive_guild_data(guild_id: int):
    return guild_archive_manager.archive_guild_data(guild_id)


def restore_archived_guild_data(guild_id: int):
    return guild_archive_manager.restore_archived_guild_data(guild_id)


def purge_expired_guild_archives():
    return guild_archive_manager.purge_expired_guild_archives()


member_activity_manager = None


# Bounds match the Activity Options form, so a saved value and a hand-edited one behave
# the same way. Both are read here rather than hardcoded, or the form would be a lie.
MEMBER_ACTIVITY_RECENT_RETENTION_DAYS = _env_int_setting(
    "MEMBER_ACTIVITY_RECENT_RETENTION_DAYS", 90, minimum=7
)
MEMBER_ACTIVITY_WEB_TOP_LIMIT = _env_int_setting(
    "MEMBER_ACTIVITY_WEB_TOP_LIMIT", 20, minimum=1, maximum=100
)


def _get_member_activity_manager():
    global member_activity_manager
    if member_activity_manager is None:
        member_activity_manager = MemberActivityManager(
            get_db_connection=get_db_connection,
            db_lock=db_lock,
            require_managed_guild_id=require_managed_guild_id,
            is_managed_guild_id=is_managed_guild_id,
            normalize_activity_timestamp=normalize_activity_timestamp,
            encrypt_member_activity_identity=encrypt_member_activity_identity,
            decrypt_member_activity_identity=decrypt_member_activity_identity,
            clip_text=clip_text,
            logger=logger,
            bot=bot,
            enable_members_intent=ENABLE_MEMBERS_INTENT,
            member_activity_window_specs=MEMBER_ACTIVITY_WINDOW_SPECS,
            member_activity_web_top_limit=MEMBER_ACTIVITY_WEB_TOP_LIMIT,
            member_activity_recent_retention_days=MEMBER_ACTIVITY_RECENT_RETENTION_DAYS,
            excluded_role_ids=MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS,
            # Re-read on use so a change saved in the web GUI applies without a
            # container restart (env is read at import; the manager is a singleton).
            excluded_role_ids_provider=lambda: parse_member_activity_excluded_role_ids(
                os.getenv("MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS", "")
            ),
        )
    return member_activity_manager


def ensure_member_activity_schema_locked(conn):
    return _get_member_activity_manager().ensure_member_activity_schema_locked(conn)


def compute_member_activity_metrics(message_count: int, active_days: int, period_start: datetime, period_end: datetime):
    return _get_member_activity_manager().compute_member_activity_metrics(message_count, active_days, period_start, period_end)


def build_member_activity_window_record(
    key: str,
    label: str,
    message_count: int,
    active_days: int,
    period_start: datetime,
    period_end: datetime,
    *,
    first_message_at: str = "",
    last_message_at: str = "",
):
    return _get_member_activity_manager().build_member_activity_window_record(
        key,
        label,
        message_count,
        active_days,
        period_start,
        period_end,
        first_message_at=first_message_at,
        last_message_at=last_message_at,
    )


def prune_member_activity_recent_hourly(conn, current_dt: datetime):
    return _get_member_activity_manager().prune_member_activity_recent_hourly(conn, current_dt)


def _record_member_message_activity_locked(
    conn,
    *,
    guild_id: int,
    user_id: int,
    username: str,
    display_name: str,
    message_id: int,
    message_dt: datetime,
    channel_id: int = 0,
    parent_channel_id: int = 0,
    is_thread: bool = False,
    channel_name: str = "",
):
    return _get_member_activity_manager().record_member_message_activity_locked(
        conn,
        guild_id=guild_id,
        user_id=user_id,
        username=username,
        display_name=display_name,
        message_id=message_id,
        message_dt=message_dt,
        channel_id=channel_id,
        parent_channel_id=parent_channel_id,
        is_thread=is_thread,
        channel_name=channel_name,
    )


def record_member_message_activity(message: discord.Message):
    return _get_member_activity_manager().record_member_message_activity(message)


def normalize_optional_role_id(value) -> int | None:
    return _get_member_activity_manager().normalize_optional_role_id(value)


def is_member_activity_ranking_eligible(member: discord.Member | None, role_id: int | None = None):
    return _get_member_activity_manager().is_member_activity_ranking_eligible(member, role_id=role_id)


async def resolve_member_activity_members_async(guild_id: int, user_ids: list[int]):
    return await _get_member_activity_manager().resolve_member_activity_members_async(guild_id, user_ids)


def resolve_member_activity_members(guild_id: int, user_ids: list[int]):
    return _get_member_activity_manager().resolve_member_activity_members(guild_id, user_ids)


def list_member_activity_top_window(
    guild_id: int | None,
    window_key: str,
    limit: int = MEMBER_ACTIVITY_WEB_TOP_LIMIT,
    *,
    role_id: int | None = None,
):
    return _get_member_activity_manager().list_member_activity_top_window(
        guild_id,
        window_key,
        limit,
        role_id=role_id,
    )


def get_member_activity_snapshot(guild_id: int | None, user_id: int):
    return _get_member_activity_manager().get_member_activity_snapshot(guild_id, user_id)


def build_member_activity_web_payload(guild_id: int, role_id: int | None = None):
    return _get_member_activity_manager().build_member_activity_web_payload(guild_id, role_id=role_id)


def export_member_activity_archive(guild_id: int, role_id: int | None = None):
    return _get_member_activity_manager().export_member_activity_archive(guild_id, role_id=role_id)

def run_web_get_member_activity(guild_id: int, role_id: int | None = None):
    try:
        return build_member_activity_web_payload(guild_id, role_id=role_id)
    except Exception as exc:
        logger.exception("Failed to build member activity web payload")
        return {"ok": False, "error": str(exc)}


def run_web_export_member_activity(guild_id: int, role_id: int | None = None):
    try:
        return export_member_activity_archive(guild_id, role_id=role_id)
    except Exception as exc:
        logger.exception("Failed to export member activity archive")
        return {"ok": False, "error": str(exc)}


def run_web_get_automod(guild_id):
    """The stored automod, raid and ladder settings for the form."""
    gid = normalize_target_guild_id(guild_id)
    return {
        "ok": True,
        "automod": _load_guild_json("automod_config", gid),
        "raid": _load_guild_json("raid_config", gid),
        "ladder": _load_guild_json("escalation_ladder", gid),
    }


def run_web_save_automod(guild_id, form):
    """Validate and store; refuse everything when any part is wrong."""
    gid = normalize_target_guild_id(guild_id)
    automod, errors = normalize_automod(form)
    raid, raid_errors = normalize_raid(form)
    ladder, ladder_errors = normalize_ladder(form)
    errors = list(errors) + list(raid_errors) + list(ladder_errors)
    if errors:
        return {"ok": False, "error": "; ".join(errors)}
    db_kv_set(f"automod_config:{gid}", json.dumps(automod))
    db_kv_set(f"raid_config:{gid}", json.dumps(raid))
    db_kv_set(f"escalation_ladder:{gid}", json.dumps(ladder))
    return {"ok": True, "message": "Automod settings saved."}


def run_web_get_moderation_cases(guild_id, filters=None):
    """Case list for the web panel."""
    try:
        return query_cases(
            get_db_connection(), normalize_target_guild_id(guild_id), filters or {}
        )
    except Exception as exc:
        logger.exception("Failed to load moderation cases")
        return {"ok": False, "error": str(exc)}


def run_web_export_moderation_cases(guild_id, filters=None):
    """Every matching case as CSV, not just the visible page."""
    try:
        conn = get_db_connection()
        safe_guild_id = normalize_target_guild_id(guild_id)
        collected: list[dict] = []
        page = 1
        while True:
            payload = query_cases(
                conn, safe_guild_id, {**(filters or {}), "page": page}, page_size=1000
            )
            if not payload.get("ok"):
                return payload
            batch = payload.get("cases") or []
            collected.extend(batch)
            if len(batch) < 1000 or page >= int(payload.get("pages") or 1):
                break
            page += 1
        payload = {"ok": True, "cases": collected}
        stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M")
        return {
            "ok": True,
            "filename": f"moderation-cases-{stamp}.csv",
            "content_type": "text/csv",
            "data": cases_to_csv(payload.get("cases") or []).encode("utf-8"),
        }
    except Exception as exc:
        logger.exception("Failed to export moderation cases")
        return {"ok": False, "error": str(exc)}


def run_web_query_discourse_activity(filters=None):
    """Answer one forum-archive query for the admin GUI."""
    try:
        base_url = ""
        try:
            base_url = str(resolve_discourse_forum_settings().get("base_url") or "")
        except Exception:
            logger.debug("Could not resolve the forum base URL for the query page", exc_info=True)
        return build_discourse_query(get_db_connection(), filters or {}, base_url=base_url)
    except Exception as exc:
        logger.exception("Failed to run the Discourse activity query")
        return {"ok": False, "error": str(exc)}


def run_web_get_discourse_activity(days: int = 90):
    try:
        return build_discourse_activity_payload(days=days)
    except Exception as exc:
        logger.exception("Failed to build Discourse activity web payload")
        return {"ok": False, "error": str(exc)}


def _can_backfill_message_channel(channel, bot_member: discord.Member | None):
    if bot_member is None:
        return False
    try:
        permissions = channel.permissions_for(bot_member)
    except Exception:
        return False
    return bool(getattr(permissions, "view_channel", False) and getattr(permissions, "read_message_history", False))


async def iter_member_activity_backfill_channels(guild: discord.Guild):
    bot_user_id = bot.user.id if bot.user else None
    bot_member = guild.me or (guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None and bot_user_id:
        try:
            bot_member = await guild.fetch_member(bot_user_id)
        except (discord.Forbidden, discord.HTTPException):
            logger.warning(
                "Member activity backfill could not fetch bot member record for guild %s; channel discovery may be incomplete.",
                guild.id,
            )
    seen_channel_ids = set()

    for channel in guild.text_channels:
        if channel.id in seen_channel_ids or not _can_backfill_message_channel(channel, bot_member):
            continue
        seen_channel_ids.add(channel.id)
        yield channel

        try:
            async for thread in channel.archived_threads(limit=None):
                if thread.id in seen_channel_ids or not _can_backfill_message_channel(thread, bot_member):
                    continue
                seen_channel_ids.add(thread.id)
                yield thread
        except (discord.Forbidden, discord.HTTPException):
            logger.warning("Skipping archived public threads for channel %s during member activity backfill.", channel.id)

        try:
            async for thread in channel.archived_threads(limit=None, private=True, joined=True):
                if thread.id in seen_channel_ids or not _can_backfill_message_channel(thread, bot_member):
                    continue
                seen_channel_ids.add(thread.id)
                yield thread
        except (TypeError, discord.Forbidden, discord.HTTPException):
            pass

    for forum in guild.forums:
        if not _can_backfill_message_channel(forum, bot_member):
            continue
        try:
            async for thread in forum.archived_threads(limit=None):
                if thread.id in seen_channel_ids or not _can_backfill_message_channel(thread, bot_member):
                    continue
                seen_channel_ids.add(thread.id)
                yield thread
        except (TypeError, discord.Forbidden, discord.HTTPException):
            pass

        try:
            async for thread in forum.archived_threads(limit=None, private=True, joined=True):
                if thread.id in seen_channel_ids or not _can_backfill_message_channel(thread, bot_member):
                    continue
                seen_channel_ids.add(thread.id)
                yield thread
        except (TypeError, discord.Forbidden, discord.HTTPException):
            pass

    for thread in guild.threads:
        if thread.id in seen_channel_ids or not _can_backfill_message_channel(thread, bot_member):
            continue
        seen_channel_ids.add(thread.id)
        yield thread


async def member_activity_backfill_job():
    if not MEMBER_ACTIVITY_BACKFILL_ENABLED:
        return
    since_dt = parse_member_activity_backfill_since(MEMBER_ACTIVITY_BACKFILL_SINCE_RAW)
    if since_dt is None:
        logger.warning(
            "Member activity backfill is enabled but MEMBER_ACTIVITY_BACKFILL_SINCE is empty or invalid; skipping backfill."
        )
        return

    try:
        guild_id = get_member_activity_backfill_target_guild_id()
    except RuntimeError as exc:
        logger.warning("Invalid member activity backfill configuration: %s", exc)
        return

    guild = bot.get_guild(guild_id)
    if guild is None:
        logger.warning("Member activity backfill skipped: guild %s is not available to the bot.", guild_id)
        return
    if not is_managed_guild_id(guild.id):
        logger.warning("Member activity backfill skipped: guild %s is outside MANAGED_GUILD_IDS.", guild.id)
        return

    state = load_member_activity_backfill_state(guild.id, since_dt)
    previous_status = str(state.get("status") or "").strip().lower()
    previous_covered_by_existing_ranges = bool(state.get("covered_by_existing_ranges"))
    previous_channels_scanned = int(state.get("channels_scanned") or 0)
    previous_messages_processed = int(state.get("messages_processed") or 0)
    if (
        previous_status == "completed"
        and (
            previous_covered_by_existing_ranges
            or previous_channels_scanned > 0
            or previous_messages_processed > 0
        )
    ):
        logger.info(
            "Member activity backfill already completed for guild %s since %s; skipping.",
            guild.id,
            since_dt.isoformat(),
        )
        return
    if previous_status == "completed":
        logger.warning(
            "Member activity backfill state for guild %s since %s was marked completed with no imported data; retrying.",
            guild.id,
            since_dt.isoformat(),
        )

    until_dt = datetime.now(UTC).replace(microsecond=0)
    completed_ranges = list_member_activity_backfill_completed_ranges(guild.id)
    missing_ranges = compute_member_activity_backfill_missing_ranges(since_dt, until_dt, completed_ranges)
    if not missing_ranges:
        status = {
            "status": "completed",
            "guild_id": guild.id,
            "guild_name": guild.name,
            "since_at": since_dt.isoformat(),
            "until_at": until_dt.isoformat(),
            "started_at": datetime.now(UTC).isoformat(),
            "completed_at": datetime.now(UTC).isoformat(),
            "channels_scanned": 0,
            "messages_processed": 0,
            "last_channel_id": 0,
            "last_error": "",
            "covered_by_existing_ranges": True,
        }
        save_member_activity_backfill_state(guild.id, since_dt, status)
        logger.info(
            "Member activity backfill skipped for guild %s (%s): requested range %s to %s is already indexed.",
            guild.name,
            guild.id,
            since_dt.isoformat(),
            until_dt.isoformat(),
        )
        return

    status = {
        "status": "running",
        "guild_id": guild.id,
        "guild_name": guild.name,
        "since_at": since_dt.isoformat(),
        "until_at": until_dt.isoformat(),
        "started_at": datetime.now(UTC).isoformat(),
        "completed_at": "",
        "channels_scanned": int(state.get("channels_scanned") or 0),
        "messages_processed": int(state.get("messages_processed") or 0),
        "last_channel_id": int(state.get("last_channel_id") or 0),
        "last_error": "",
        "covered_by_existing_ranges": False,
    }
    save_member_activity_backfill_state(guild.id, since_dt, status)

    logger.info(
        "Member activity backfill started for guild %s (%s) since %s with %s missing range(s).",
        guild.name,
        guild.id,
        since_dt.isoformat(),
        len(missing_ranges),
    )

    channels_scanned = 0
    messages_processed = 0
    try:
        async for channel in iter_member_activity_backfill_channels(guild):
            channels_scanned += 1
            status["channels_scanned"] = channels_scanned
            status["last_channel_id"] = int(channel.id)
            save_member_activity_backfill_state(guild.id, since_dt, status)
            logger.info(
                "Member activity backfill scanning channel %s (%s) [%s].",
                getattr(channel, "name", channel.id),
                channel.id,
                channels_scanned,
            )
            try:
                for range_index, (range_start, range_end) in enumerate(missing_ranges, start=1):
                    logger.info(
                        "Member activity backfill scanning missing range %s/%s for channel %s (%s): %s to %s",
                        range_index,
                        len(missing_ranges),
                        getattr(channel, "name", channel.id),
                        channel.id,
                        range_start.isoformat(),
                        range_end.isoformat(),
                    )
                    async for message in channel.history(limit=None, after=range_start, before=range_end, oldest_first=True):
                        if message.author.bot or message.guild is None:
                            continue
                        with with_db() as conn:
                            changed = _record_member_message_activity_locked(
                                conn,
                                guild_id=message.guild.id,
                                user_id=int(message.author.id),
                                username=clip_text(str(message.author), max_chars=120),
                                display_name=clip_text(getattr(message.author, "display_name", str(message.author)), max_chars=120),
                                message_id=int(message.id),
                                message_dt=normalize_activity_timestamp(getattr(message, "created_at", None)),
                                channel_id=int(getattr(channel, "id", 0) or 0),
                                parent_channel_id=int(getattr(channel, "parent_id", 0) or 0),
                                is_thread=bool(getattr(channel, "parent_id", None)),
                                channel_name=clip_text(str(getattr(channel, "name", "") or ""), max_chars=120),
                            )
                            if changed:
                                conn.commit()
                        if changed:
                            messages_processed += 1
                            if messages_processed % MEMBER_ACTIVITY_BACKFILL_PROGRESS_LOG_INTERVAL == 0:
                                status["messages_processed"] = messages_processed
                                save_member_activity_backfill_state(guild.id, since_dt, status)
                                logger.info(
                                    "Member activity backfill progress for guild %s: %s messages processed.",
                                    guild.id,
                                    messages_processed,
                                )
            except (discord.Forbidden, discord.HTTPException):
                logger.warning(
                    "Member activity backfill could not read channel %s (%s); continuing.",
                    getattr(channel, "name", channel.id),
                    channel.id,
                )
                continue

        if channels_scanned <= 0:
            status.update(
                {
                    "status": "failed",
                    "completed_at": datetime.now(UTC).isoformat(),
                    "channels_scanned": channels_scanned,
                    "messages_processed": messages_processed,
                    "last_error": "No readable channels were discovered for backfill.",
                }
            )
            save_member_activity_backfill_state(guild.id, since_dt, status)
            logger.warning(
                "Member activity backfill found no readable channels for guild %s (%s); not marking run complete.",
                guild.name,
                guild.id,
            )
            return

        status.update(
            {
                "status": "completed",
                "completed_at": datetime.now(UTC).isoformat(),
                "channels_scanned": channels_scanned,
                "messages_processed": messages_processed,
                "last_error": "",
            }
        )
        save_member_activity_backfill_state(guild.id, since_dt, status)
        logger.info(
            "Member activity backfill completed for guild %s (%s): channels=%s messages=%s since=%s until=%s",
            guild.name,
            guild.id,
            channels_scanned,
            messages_processed,
            since_dt.isoformat(),
            until_dt.isoformat(),
        )
    except Exception as exc:
        status.update(
            {
                "status": "failed",
                "completed_at": datetime.now(UTC).isoformat(),
                "channels_scanned": channels_scanned,
                "messages_processed": messages_processed,
                "last_error": str(exc),
            }
        )
        save_member_activity_backfill_state(guild.id, since_dt, status)
        logger.exception(
            "Member activity backfill failed for guild %s (%s).",
            guild.name,
            guild.id,
        )


def list_youtube_subscriptions(
    guild_id: int | None = None,
    enabled_only: bool = False,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    query = (
        "SELECT id, guild_id, source_url, channel_id, channel_title, target_channel_id, "
        "target_channel_name, last_video_id, last_video_title, last_published_at, last_checked_at, "
        "last_posted_at, last_error, enabled, created_at, updated_at, created_by_email, updated_by_email "
        "FROM youtube_subscriptions WHERE guild_id = ?"
    )
    params = [safe_guild_id]
    if enabled_only:
        query += " AND enabled = 1"
    query += " ORDER BY channel_title COLLATE NOCASE ASC, target_channel_name COLLATE NOCASE ASC, id ASC"
    with with_db() as conn:
        rows = conn.execute(query, tuple(params)).fetchall()
    return [dict(row) for row in rows]


def get_youtube_subscription(subscription_id: int, guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        row = conn.execute(
            """
            SELECT id, guild_id, source_url, channel_id, channel_title, target_channel_id,
                   target_channel_name, last_video_id, last_video_title, last_published_at, last_checked_at,
                   last_posted_at, last_error,
                   enabled, created_at, updated_at, created_by_email, updated_by_email
            FROM youtube_subscriptions
            WHERE id = ? AND guild_id = ?
            """,
            (int(subscription_id), safe_guild_id),
        ).fetchone()
    return dict(row) if row is not None else None


def create_or_update_youtube_subscription(
    guild_id: int | None,
    *,
    source_url: str,
    channel_id: str,
    channel_title: str,
    target_channel_id: int,
    target_channel_name: str,
    last_video_id: str,
    last_video_title: str,
    last_published_at: str,
    actor_email: str,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO youtube_subscriptions (
                guild_id, source_url, channel_id, channel_title, target_channel_id,
                target_channel_name, last_video_id, last_video_title, last_published_at, last_checked_at,
                last_posted_at, last_error,
                enabled, created_at, updated_at, created_by_email, updated_by_email
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', '', '', 1, ?, ?, ?, ?)
            ON CONFLICT(guild_id, channel_id, target_channel_id) DO UPDATE SET
                source_url=excluded.source_url,
                channel_title=excluded.channel_title,
                target_channel_name=excluded.target_channel_name,
                last_video_id=excluded.last_video_id,
                last_video_title=excluded.last_video_title,
                last_published_at=excluded.last_published_at,
                last_checked_at='',
                last_posted_at='',
                last_error='',
                enabled=1,
                updated_at=excluded.updated_at,
                updated_by_email=excluded.updated_by_email
            """,
            (
                safe_guild_id,
                str(source_url or "").strip(),
                str(channel_id or "").strip(),
                str(channel_title or "").strip(),
                int(target_channel_id),
                str(target_channel_name or "").strip(),
                str(last_video_id or "").strip(),
                str(last_video_title or "").strip(),
                str(last_published_at or "").strip(),
                now_iso,
                now_iso,
                str(actor_email or "").strip().lower(),
                str(actor_email or "").strip().lower(),
            ),
        )


def update_youtube_subscription(
    subscription_id: int,
    guild_id: int | None,
    *,
    source_url: str,
    channel_id: str,
    channel_title: str,
    target_channel_id: int,
    target_channel_name: str,
    last_video_id: str,
    last_video_title: str,
    last_published_at: str,
    actor_email: str,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE youtube_subscriptions
            SET source_url = ?,
                channel_id = ?,
                channel_title = ?,
                target_channel_id = ?,
                target_channel_name = ?,
                last_video_id = ?,
                last_video_title = ?,
                last_published_at = ?,
                last_checked_at = '',
                last_posted_at = '',
                last_error = '',
                enabled = 1,
                updated_at = ?,
                updated_by_email = ?
            WHERE id = ? AND guild_id = ?
            """,
            (
                str(source_url or "").strip(),
                str(channel_id or "").strip(),
                str(channel_title or "").strip(),
                int(target_channel_id),
                str(target_channel_name or "").strip(),
                str(last_video_id or "").strip(),
                str(last_video_title or "").strip(),
                str(last_published_at or "").strip(),
                now_iso,
                str(actor_email or "").strip().lower(),
                int(subscription_id),
                safe_guild_id,
            ),
        )
    return cursor.rowcount > 0


def delete_youtube_subscription(subscription_id: int, guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "DELETE FROM youtube_subscriptions WHERE id = ? AND guild_id = ?",
            (int(subscription_id), safe_guild_id),
        )
    return cursor.rowcount > 0


def update_youtube_subscription_runtime_state(
    subscription_id: int,
    *,
    guild_id: int | None,
    last_video_id: str | None = None,
    last_video_title: str | None = None,
    last_published_at: str | None = None,
    last_checked_at: str | None = None,
    last_posted_at: str | None = None,
    last_error: str | None = None,
    enabled: int | None = None,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    normalized_enabled = None if enabled is None else (1 if int(enabled) > 0 else 0)
    if (
        last_video_id is None
        and last_video_title is None
        and last_published_at is None
        and last_checked_at is None
        and last_posted_at is None
        and last_error is None
        and enabled is None
    ):
        return
    with with_db(commit=True) as conn:
        conn.execute(
            """
            UPDATE youtube_subscriptions
            SET last_video_id = COALESCE(?, last_video_id),
                last_video_title = COALESCE(?, last_video_title),
                last_published_at = COALESCE(?, last_published_at),
                last_checked_at = COALESCE(?, last_checked_at),
                last_posted_at = COALESCE(?, last_posted_at),
                last_error = COALESCE(?, last_error),
                enabled = COALESCE(?, enabled),
                updated_at = ?
            WHERE id = ? AND guild_id = ?
            """,
            (
                str(last_video_id or "").strip() if last_video_id is not None else None,
                str(last_video_title or "").strip() if last_video_title is not None else None,
                str(last_published_at or "").strip() if last_published_at is not None else None,
                str(last_checked_at or "").strip() if last_checked_at is not None else None,
                str(last_posted_at or "").strip() if last_posted_at is not None else None,
                str(last_error or "").strip() if last_error is not None else None,
                normalized_enabled,
                datetime.now(UTC).isoformat(),
                int(subscription_id),
                safe_guild_id,
            ),
        )


def list_linkedin_subscriptions(
    guild_id: int | None = None,
    enabled_only: bool = False,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    query = (
        "SELECT id, guild_id, source_url, profile_name, target_channel_id, target_channel_name, "
        "last_post_id, last_post_url, last_post_text, last_published_at, last_checked_at, "
        "last_posted_at, last_error, enabled, created_at, updated_at, created_by_email, updated_by_email "
        "FROM linkedin_subscriptions WHERE guild_id = ?"
    )
    params = [safe_guild_id]
    if enabled_only:
        query += " AND enabled = 1"
    query += " ORDER BY profile_name COLLATE NOCASE ASC, target_channel_name COLLATE NOCASE ASC, id ASC"
    with with_db() as conn:
        rows = conn.execute(query, tuple(params)).fetchall()
    return [dict(row) for row in rows]


def get_linkedin_subscription(subscription_id: int, guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        row = conn.execute(
            """
            SELECT id, guild_id, source_url, profile_name, target_channel_id, target_channel_name,
                   last_post_id, last_post_url, last_post_text, last_published_at, last_checked_at,
                   last_posted_at, last_error, enabled, created_at, updated_at, created_by_email, updated_by_email
            FROM linkedin_subscriptions
            WHERE id = ? AND guild_id = ?
            """,
            (int(subscription_id), safe_guild_id),
        ).fetchone()
    return dict(row) if row is not None else None


def create_or_update_linkedin_subscription(
    guild_id: int | None,
    *,
    source_url: str,
    profile_name: str,
    target_channel_id: int,
    target_channel_name: str,
    last_post_id: str,
    last_post_url: str,
    last_post_text: str,
    last_published_at: str,
    actor_email: str,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO linkedin_subscriptions (
                guild_id, source_url, profile_name, target_channel_id, target_channel_name,
                last_post_id, last_post_url, last_post_text, last_published_at, enabled,
                created_at, updated_at, created_by_email, updated_by_email
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
            ON CONFLICT(guild_id, source_url, target_channel_id) DO UPDATE SET
                profile_name=excluded.profile_name,
                target_channel_name=excluded.target_channel_name,
                last_post_id=excluded.last_post_id,
                last_post_url=excluded.last_post_url,
                last_post_text=excluded.last_post_text,
                last_published_at=excluded.last_published_at,
                enabled=1,
                updated_at=excluded.updated_at,
                updated_by_email=excluded.updated_by_email
            """,
            (
                safe_guild_id,
                str(source_url or "").strip(),
                clip_text(str(profile_name or "").strip(), max_chars=200),
                int(target_channel_id),
                str(target_channel_name or "").strip(),
                str(last_post_id or "").strip(),
                str(last_post_url or "").strip(),
                clip_text(str(last_post_text or "").strip(), max_chars=1000),
                str(last_published_at or "").strip(),
                now_iso,
                now_iso,
                str(actor_email or "").strip().lower(),
                str(actor_email or "").strip().lower(),
            ),
        )


def update_linkedin_subscription(
    subscription_id: int,
    guild_id: int | None,
    *,
    source_url: str,
    profile_name: str,
    target_channel_id: int,
    target_channel_name: str,
    last_post_id: str,
    last_post_url: str,
    last_post_text: str,
    last_published_at: str,
    actor_email: str,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE linkedin_subscriptions
            SET source_url = ?,
                profile_name = ?,
                target_channel_id = ?,
                target_channel_name = ?,
                last_post_id = ?,
                last_post_url = ?,
                last_post_text = ?,
                last_published_at = ?,
                last_checked_at = '',
                last_posted_at = '',
                last_error = '',
                enabled = 1,
                updated_at = ?,
                updated_by_email = ?
            WHERE id = ? AND guild_id = ?
            """,
            (
                str(source_url or "").strip(),
                clip_text(str(profile_name or "").strip(), max_chars=200),
                int(target_channel_id),
                str(target_channel_name or "").strip(),
                str(last_post_id or "").strip(),
                str(last_post_url or "").strip(),
                clip_text(str(last_post_text or "").strip(), max_chars=1000),
                str(last_published_at or "").strip(),
                now_iso,
                str(actor_email or "").strip().lower(),
                int(subscription_id),
                safe_guild_id,
            ),
        )
    return cursor.rowcount > 0


def delete_linkedin_subscription(subscription_id: int, guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "DELETE FROM linkedin_subscriptions WHERE id = ? AND guild_id = ?",
            (int(subscription_id), safe_guild_id),
        )
    return cursor.rowcount > 0


def update_linkedin_subscription_runtime_state(
    subscription_id: int,
    *,
    guild_id: int | None,
    profile_name: str | None = None,
    last_post_id: str | None = None,
    last_post_url: str | None = None,
    last_post_text: str | None = None,
    last_published_at: str | None = None,
    last_checked_at: str | None = None,
    last_posted_at: str | None = None,
    last_error: str | None = None,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    profile_name_value = clip_text(str(profile_name or "").strip(), max_chars=200) if profile_name is not None else None
    last_post_id_value = str(last_post_id or "").strip() if last_post_id is not None else None
    last_post_url_value = str(last_post_url or "").strip() if last_post_url is not None else None
    last_post_text_value = clip_text(str(last_post_text or "").strip(), max_chars=1000) if last_post_text is not None else None
    last_published_at_value = str(last_published_at or "").strip() if last_published_at is not None else None
    last_checked_at_value = str(last_checked_at or "").strip() if last_checked_at is not None else None
    last_posted_at_value = str(last_posted_at or "").strip() if last_posted_at is not None else None
    last_error_value = clip_text(str(last_error or "").strip(), max_chars=500) if last_error is not None else None
    updated_at_value = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            UPDATE linkedin_subscriptions
            SET
                profile_name = COALESCE(?, profile_name),
                last_post_id = COALESCE(?, last_post_id),
                last_post_url = COALESCE(?, last_post_url),
                last_post_text = COALESCE(?, last_post_text),
                last_published_at = COALESCE(?, last_published_at),
                last_checked_at = COALESCE(?, last_checked_at),
                last_posted_at = COALESCE(?, last_posted_at),
                last_error = COALESCE(?, last_error),
                updated_at = ?
            WHERE id = ? AND guild_id = ?
            """,
            (
                profile_name_value,
                last_post_id_value,
                last_post_url_value,
                last_post_text_value,
                last_published_at_value,
                last_checked_at_value,
                last_posted_at_value,
                last_error_value,
                updated_at_value,
                int(subscription_id),
                safe_guild_id,
            ),
        )


def parse_beta_program_snapshot_json(raw_value) -> list[dict]:
    return parse_beta_program_snapshot_json_impl(raw_value)


def serialize_beta_program_snapshot(programs: list[dict]) -> str:
    return serialize_beta_program_snapshot_impl(programs)


def list_beta_program_subscriptions(
    guild_id: int | None = None,
    enabled_only: bool = False,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    query = (
        "SELECT id, guild_id, source_url, source_name, target_channel_id, target_channel_name, "
        "last_snapshot_json, last_checked_at, last_posted_at, last_error, enabled, "
        "created_at, updated_at, created_by_email, updated_by_email "
        "FROM beta_program_subscriptions WHERE guild_id = ?"
    )
    params = [safe_guild_id]
    if enabled_only:
        query += " AND enabled = 1"
    query += " ORDER BY target_channel_name COLLATE NOCASE ASC, id ASC"
    with with_db() as conn:
        rows = conn.execute(query, tuple(params)).fetchall()
    subscriptions = []
    for row in rows:
        item = dict(row)
        item["programs"] = parse_beta_program_snapshot_json(item.get("last_snapshot_json"))
        subscriptions.append(item)
    return subscriptions


def create_or_update_beta_program_subscription(
    guild_id: int | None,
    *,
    source_url: str,
    source_name: str,
    target_channel_id: int,
    target_channel_name: str,
    last_snapshot_json: str,
    actor_email: str,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO beta_program_subscriptions (
                guild_id, source_url, source_name, target_channel_id, target_channel_name,
                last_snapshot_json, enabled, created_at, updated_at, created_by_email, updated_by_email
            )
            VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
            ON CONFLICT(guild_id, source_url, target_channel_id) DO UPDATE SET
                source_name=excluded.source_name,
                target_channel_name=excluded.target_channel_name,
                last_snapshot_json=excluded.last_snapshot_json,
                enabled=1,
                updated_at=excluded.updated_at,
                updated_by_email=excluded.updated_by_email
            """,
            (
                safe_guild_id,
                str(source_url or "").strip(),
                clip_text(str(source_name or "").strip(), max_chars=120),
                int(target_channel_id),
                str(target_channel_name or "").strip(),
                str(last_snapshot_json or "[]").strip() or "[]",
                now_iso,
                now_iso,
                str(actor_email or "").strip().lower(),
                str(actor_email or "").strip().lower(),
            ),
        )


def delete_beta_program_subscription(subscription_id: int, guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "DELETE FROM beta_program_subscriptions WHERE id = ? AND guild_id = ?",
            (int(subscription_id), safe_guild_id),
        )
    return cursor.rowcount > 0


def update_beta_program_subscription_runtime_state(
    subscription_id: int,
    *,
    guild_id: int | None,
    source_name: str | None = None,
    last_snapshot_json: str | None = None,
    last_checked_at: str | None = None,
    last_posted_at: str | None = None,
    last_error: str | None = None,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    source_name_value = clip_text(str(source_name or "").strip(), max_chars=120) if source_name is not None else None
    last_snapshot_json_value = str(last_snapshot_json or "").strip() if last_snapshot_json is not None else None
    last_checked_at_value = str(last_checked_at or "").strip() if last_checked_at is not None else None
    last_posted_at_value = str(last_posted_at or "").strip() if last_posted_at is not None else None
    last_error_value = clip_text(str(last_error or "").strip(), max_chars=500) if last_error is not None else None
    updated_at_value = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            UPDATE beta_program_subscriptions
            SET
                source_name = COALESCE(?, source_name),
                last_snapshot_json = COALESCE(?, last_snapshot_json),
                last_checked_at = COALESCE(?, last_checked_at),
                last_posted_at = COALESCE(?, last_posted_at),
                last_error = COALESCE(?, last_error),
                updated_at = ?
            WHERE id = ? AND guild_id = ?
            """,
            (
                source_name_value,
                last_snapshot_json_value,
                last_checked_at_value,
                last_posted_at_value,
                last_error_value,
                updated_at_value,
                int(subscription_id),
                safe_guild_id,
            ),
        )


def list_reddit_feed_subscriptions(enabled_only: bool = False, guild_id: int | None = None):
    query = (
        "SELECT id, guild_id, subreddit, source_type, channel_id, enabled, created_at, updated_at, "
        "created_by_email, updated_by_email, last_checked_at, last_posted_at, last_error "
        "FROM reddit_feed_subscriptions"
    )
    where_clauses = []
    params = []
    if guild_id is not None:
        where_clauses.append("guild_id = ?")
        params.append(normalize_target_guild_id(guild_id))
    if enabled_only:
        where_clauses.append("enabled = 1")
    if where_clauses:
        query += " WHERE " + " AND ".join(where_clauses)
    query += " ORDER BY subreddit COLLATE NOCASE ASC, channel_id ASC, id ASC"
    with with_db() as conn:
        rows = conn.execute(query, tuple(params)).fetchall()
    feeds = []
    for row in rows:
        feeds.append(
            {
                "id": int(row["id"]),
                "guild_id": int(row["guild_id"] or 0),
                "subreddit": str(row["subreddit"] or ""),
                "source_type": str(row["source_type"] or "subreddit"),
                "channel_id": int(row["channel_id"] or 0),
                "enabled": bool(row["enabled"]),
                "created_at": str(row["created_at"] or ""),
                "updated_at": str(row["updated_at"] or ""),
                "created_by_email": str(row["created_by_email"] or ""),
                "updated_by_email": str(row["updated_by_email"] or ""),
                "last_checked_at": str(row["last_checked_at"] or ""),
                "last_posted_at": str(row["last_posted_at"] or ""),
                "last_error": str(row["last_error"] or ""),
            }
        )
    return feeds


def get_reddit_feed_subscription(feed_id: int):
    with with_db() as conn:
        row = conn.execute(
            """
            SELECT id, guild_id, subreddit, source_type, channel_id, enabled, created_at, updated_at,
                   created_by_email, updated_by_email, last_checked_at, last_posted_at, last_error
            FROM reddit_feed_subscriptions
            WHERE id = ?
            """,
            (int(feed_id),),
        ).fetchone()
    if row is None:
        return None
    return {
        "id": int(row["id"]),
        "guild_id": int(row["guild_id"] or 0),
        "subreddit": str(row["subreddit"] or ""),
        "source_type": str(row["source_type"] or "subreddit"),
        "channel_id": int(row["channel_id"] or 0),
        "enabled": bool(row["enabled"]),
        "created_at": str(row["created_at"] or ""),
        "updated_at": str(row["updated_at"] or ""),
        "created_by_email": str(row["created_by_email"] or ""),
        "updated_by_email": str(row["updated_by_email"] or ""),
        "last_checked_at": str(row["last_checked_at"] or ""),
        "last_posted_at": str(row["last_posted_at"] or ""),
        "last_error": str(row["last_error"] or ""),
    }


def create_reddit_feed_subscription(guild_id: int, subreddit: str, channel_id: int, actor_email: str, source_type: str = "subreddit"):
    cleaned_subreddit = normalize_reddit_subreddit_name(subreddit).casefold() if source_type == "subreddit" else subreddit.casefold()
    if not cleaned_subreddit:
        raise ValueError("Enter a valid subreddit name, username, or URL.")
    if source_type not in ("subreddit", "user"):
        raise ValueError("Invalid source type. Must be 'subreddit' or 'user'.")
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_channel_id = int(channel_id)
    if safe_channel_id <= 0:
        raise ValueError("Choose a valid Discord channel.")
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO reddit_feed_subscriptions (
                guild_id,
                subreddit,
                source_type,
                channel_id,
                enabled,
                created_at,
                updated_at,
                created_by_email,
                updated_by_email
            )
            VALUES (?, ?, ?, 1, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                cleaned_subreddit,
                source_type,
                safe_channel_id,
                now_iso,
                now_iso,
                str(actor_email or "").strip().lower(),
                str(actor_email or "").strip().lower(),
            ),
        )


def update_reddit_feed_subscription(feed_id: int, guild_id: int, subreddit: str, channel_id: int, actor_email: str, source_type: str = "subreddit"):
    cleaned_subreddit = normalize_reddit_subreddit_name(subreddit).casefold() if source_type == "subreddit" else subreddit.casefold()
    if not cleaned_subreddit:
        raise ValueError("Enter a valid subreddit name, username, or URL.")
    if source_type not in ("subreddit", "user"):
        raise ValueError("Invalid source type. Must be 'subreddit' or 'user'.")
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_channel_id = int(channel_id)
    if safe_channel_id <= 0:
        raise ValueError("Choose a valid Discord channel.")
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE reddit_feed_subscriptions
            SET subreddit = ?,
                source_type = ?,
                channel_id = ?,
                enabled = 1,
                updated_at = ?,
                updated_by_email = ?,
                last_checked_at = '',
                last_posted_at = '',
                last_error = ''
            WHERE id = ? AND guild_id = ?
            """,
            (
                cleaned_subreddit,
                source_type,
                safe_channel_id,
                now_iso,
                str(actor_email or "").strip().lower(),
                int(feed_id),
                safe_guild_id,
            ),
        )
        if cursor.rowcount <= 0:
            conn.rollback()
            return False
        conn.execute(
            "DELETE FROM reddit_feed_seen_posts WHERE feed_id = ?",
            (int(feed_id),),
        )
    return True


def set_reddit_feed_subscription_enabled(feed_id: int, enabled: bool, actor_email: str):
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE reddit_feed_subscriptions
            SET enabled = ?, updated_at = ?, updated_by_email = ?, last_error = ''
            WHERE id = ?
            """,
            (
                1 if enabled else 0,
                now_iso,
                str(actor_email or "").strip().lower(),
                int(feed_id),
            ),
        )
    return cursor.rowcount > 0


def delete_reddit_feed_subscription(feed_id: int):
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "DELETE FROM reddit_feed_subscriptions WHERE id = ?",
            (int(feed_id),),
        )
    return cursor.rowcount > 0


def normalize_forum_tag_name(raw_value) -> str:
    """Normalize a Discourse tag for storage and comparison.

    Discourse tag names are case-insensitive and cannot contain whitespace, but
    admins type them into a form, so accept the common spellings: strip surrounding
    whitespace, drop a leading ``#``, collapse internal whitespace to ``-`` and
    casefold. Returns ``""`` when nothing usable remains.
    """
    text = str(raw_value or "").strip().lstrip("#").strip()
    if not text:
        return ""
    text = "-".join(text.split())
    return text.casefold()


def normalize_forum_feed_type(raw_value) -> str:
    """Restrict a subscription's feed type to the two sources we can poll."""
    cleaned = str(raw_value or "").strip().casefold()
    return "category" if cleaned == "category" else "tag"


def list_forum_tag_subscriptions(enabled_only: bool = False, guild_id: int | None = None):
    query = (
        "SELECT id, guild_id, tag, feed_type, channel_id, enabled, created_at, updated_at, "
        "created_by_email, updated_by_email, last_checked_at, last_posted_at, last_error, "
        "baseline_initialized "
        "FROM forum_tag_subscriptions"
    )
    where_clauses = []
    params = []
    if guild_id is not None:
        where_clauses.append("guild_id = ?")
        params.append(normalize_target_guild_id(guild_id))
    if enabled_only:
        where_clauses.append("enabled = 1")
    if where_clauses:
        query += " WHERE " + " AND ".join(where_clauses)
    query += " ORDER BY tag COLLATE NOCASE ASC, channel_id ASC, id ASC"
    with with_db() as conn:
        rows = conn.execute(query, tuple(params)).fetchall()
    subscriptions = []
    for row in rows:
        subscriptions.append(
            {
                "id": int(row["id"]),
                "guild_id": int(row["guild_id"] or 0),
                "tag": str(row["tag"] or ""),
                "feed_type": normalize_forum_feed_type(row["feed_type"]),
                "channel_id": int(row["channel_id"] or 0),
                "enabled": bool(row["enabled"]),
                "created_at": str(row["created_at"] or ""),
                "updated_at": str(row["updated_at"] or ""),
                "created_by_email": str(row["created_by_email"] or ""),
                "updated_by_email": str(row["updated_by_email"] or ""),
                "last_checked_at": str(row["last_checked_at"] or ""),
                "last_posted_at": str(row["last_posted_at"] or ""),
                "last_error": str(row["last_error"] or ""),
                "baseline_initialized": bool(row["baseline_initialized"]),
            }
        )
    return subscriptions


def get_forum_tag_subscription(subscription_id: int, guild_id: int | str | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        query = (
            "SELECT id, guild_id, tag, channel_id, enabled, created_at, updated_at, "
            "created_by_email, updated_by_email, last_checked_at, last_posted_at, last_error, "
            "baseline_initialized, feed_type "
            "FROM forum_tag_subscriptions WHERE id = ?"
        )
        params = [int(subscription_id)]
        if safe_guild_id is not None:
            query += " AND guild_id = ?"
            params.append(safe_guild_id)
        row = conn.execute(query, tuple(params)).fetchone()
    if row is None:
        return None
    return {
        "id": int(row["id"]),
        "guild_id": int(row["guild_id"] or 0),
        "tag": str(row["tag"] or ""),
        "feed_type": normalize_forum_feed_type(row["feed_type"]),
        "channel_id": int(row["channel_id"] or 0),
        "enabled": bool(row["enabled"]),
        "created_at": str(row["created_at"] or ""),
        "updated_at": str(row["updated_at"] or ""),
        "created_by_email": str(row["created_by_email"] or ""),
        "updated_by_email": str(row["updated_by_email"] or ""),
        "last_checked_at": str(row["last_checked_at"] or ""),
        "last_posted_at": str(row["last_posted_at"] or ""),
        "last_error": str(row["last_error"] or ""),
        "baseline_initialized": bool(row["baseline_initialized"]),
    }


def create_forum_tag_subscription(
    guild_id: int,
    tag: str,
    channel_id: int,
    actor_email: str,
    feed_type: str = "tag",
):
    cleaned_tag = normalize_forum_tag_name(tag)
    if not cleaned_tag:
        raise ValueError("Enter a valid forum tag.")
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_channel_id = int(channel_id)
    if safe_channel_id <= 0:
        raise ValueError("Choose a valid Discord channel.")
    safe_feed_type = normalize_forum_feed_type(feed_type)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO forum_tag_subscriptions (
                guild_id, tag, feed_type, channel_id, enabled, created_at, updated_at,
                created_by_email, updated_by_email
            )
            VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                cleaned_tag,
                safe_feed_type,
                safe_channel_id,
                now_iso,
                now_iso,
                str(actor_email or "").strip().lower(),
                str(actor_email or "").strip().lower(),
            ),
        )


def update_forum_tag_subscription(
    subscription_id: int,
    guild_id: int,
    tag: str,
    channel_id: int,
    actor_email: str,
    feed_type: str = "tag",
):
    cleaned_tag = normalize_forum_tag_name(tag)
    if not cleaned_tag:
        raise ValueError("Enter a valid forum tag.")
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_channel_id = int(channel_id)
    if safe_channel_id <= 0:
        raise ValueError("Choose a valid Discord channel.")
    safe_feed_type = normalize_forum_feed_type(feed_type)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE forum_tag_subscriptions
            SET tag = ?, feed_type = ?, channel_id = ?, enabled = 1, updated_at = ?, updated_by_email = ?,
                last_checked_at = '', last_posted_at = '', last_error = ''
            WHERE id = ? AND guild_id = ?
            """,
            (
                cleaned_tag,
                safe_feed_type,
                safe_channel_id,
                now_iso,
                str(actor_email or "").strip().lower(),
                int(subscription_id),
                safe_guild_id,
            ),
        )
        if cursor.rowcount <= 0:
            conn.rollback()
            return False
        conn.execute(
            "DELETE FROM forum_tag_seen_posts WHERE subscription_id = ?",
            (int(subscription_id),),
        )
    return True


def set_forum_tag_subscription_enabled(subscription_id: int, enabled: bool, actor_email: str):
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE forum_tag_subscriptions
            SET enabled = ?, updated_at = ?, updated_by_email = ?, last_error = ''
            WHERE id = ?
            """,
            (
                1 if enabled else 0,
                now_iso,
                str(actor_email or "").strip().lower(),
                int(subscription_id),
            ),
        )
    return cursor.rowcount > 0


def delete_forum_tag_subscription(subscription_id: int):
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "DELETE FROM forum_tag_subscriptions WHERE id = ?",
            (int(subscription_id),),
        )
    return cursor.rowcount > 0


def load_forum_tag_seen_topic_ids(subscription_id: int):
    with with_db() as conn:
        rows = conn.execute(
            "SELECT topic_id FROM forum_tag_seen_posts WHERE subscription_id = ?",
            (int(subscription_id),),
        ).fetchall()
    return {int(row["topic_id"]) for row in rows if row["topic_id"] is not None}


def merge_forum_tag_seen_topic_ids(subscription_id: int, topic_ids):
    normalized_ids = []
    seen = set()
    for raw_topic_id in topic_ids or []:
        try:
            topic_id = int(raw_topic_id)
        except (TypeError, ValueError):
            continue
        if topic_id <= 0 or topic_id in seen:
            continue
        seen.add(topic_id)
        normalized_ids.append(topic_id)
    if not normalized_ids:
        return

    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        # Measured: batching these into executemany was slower, not faster
        # (5.41ms vs 3.38ms median for 200 rows), because the single commit
        # dominates and executemany adds per-parameter overhead on INSERT OR
        # IGNORE. One statement per topic is the faster form.
        for topic_id in normalized_ids:
            conn.execute(
                """
                INSERT OR IGNORE INTO forum_tag_seen_posts (subscription_id, topic_id, created_at)
                VALUES (?, ?, ?)
                """,
                (int(subscription_id), topic_id, now_iso),
            )
        conn.execute(
            """
            DELETE FROM forum_tag_seen_posts
            WHERE subscription_id = ?
              AND rowid NOT IN (
                SELECT rowid
                FROM forum_tag_seen_posts
                WHERE subscription_id = ?
                ORDER BY created_at DESC, topic_id DESC
                LIMIT ?
              )
            """,
            (
                int(subscription_id),
                int(subscription_id),
                FORUM_TAG_SEEN_POST_RETENTION_LIMIT,
            ),
        )


def is_forum_tag_baseline_initialized(subscription_id: int) -> bool:
    with with_db() as conn:
        row = conn.execute(
            "SELECT baseline_initialized FROM forum_tag_subscriptions WHERE id = ?",
            (int(subscription_id),),
        ).fetchone()
    return bool(row["baseline_initialized"]) if row is not None else False


def mark_forum_tag_baseline_initialized(subscription_id: int):
    with with_db(commit=True) as conn:
        conn.execute(
            "UPDATE forum_tag_subscriptions SET baseline_initialized = 1 WHERE id = ?",
            (int(subscription_id),),
        )


def update_forum_tag_runtime_status(
    subscription_id: int,
    *,
    last_checked_at: str = "",
    last_posted_at: str = "",
    last_error: str = "",
):
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            UPDATE forum_tag_subscriptions
            SET updated_at = ?,
                last_checked_at = CASE WHEN ? != '' THEN ? ELSE last_checked_at END,
                last_posted_at = CASE WHEN ? != '' THEN ? ELSE last_posted_at END,
                last_error = ?
            WHERE id = ?
            """,
            (
                now_iso,
                str(last_checked_at or "").strip(),
                str(last_checked_at or "").strip(),
                str(last_posted_at or "").strip(),
                str(last_posted_at or "").strip(),
                str(last_error or "").strip(),
                int(subscription_id),
            ),
        )


def get_reddit_auto_respond_rule(rule_id: int, guild_id: int | str | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        query = "SELECT id, guild_id, subreddit, keyword_pattern, response_template, enabled, created_at, updated_at, created_by_email, updated_by_email, last_matched_post_id, last_reply_posted_at, last_error FROM reddit_auto_respond_rules WHERE id = ?"
        params = [int(rule_id)]
        if safe_guild_id is not None:
            query += " AND guild_id = ?"
            params.append(safe_guild_id)
        row = conn.execute(query, tuple(params)).fetchone()
    if row is None:
        return None
    return {
        "id": int(row["id"]),
        "guild_id": int(row["guild_id"] or 0),
        "subreddit": str(row["subreddit"] or ""),
        "keyword_pattern": str(row["keyword_pattern"] or ""),
        "response_template": str(row["response_template"] or ""),
        "enabled": bool(row["enabled"]),
        "created_at": str(row["created_at"] or ""),
        "updated_at": str(row["updated_at"] or ""),
        "created_by_email": str(row["created_by_email"] or ""),
        "updated_by_email": str(row["updated_by_email"] or ""),
        "last_matched_post_id": str(row["last_matched_post_id"] or ""),
        "last_reply_posted_at": str(row["last_reply_posted_at"] or ""),
        "last_error": str(row["last_error"] or ""),
    }


def list_reddit_auto_respond_rules(guild_id: int | str | None = None, enabled_only: bool = False):
    safe_guild_id = normalize_target_guild_id(guild_id)
    query = """
        SELECT id, guild_id, subreddit, keyword_pattern, response_template,
               enabled, created_at, updated_at, created_by_email, updated_by_email,
               last_matched_post_id, last_reply_posted_at, last_error
        FROM reddit_auto_respond_rules
    """
    where_clauses = []
    params = []
    if safe_guild_id is not None:
        where_clauses.append("guild_id = ?")
        params.append(safe_guild_id)
    if enabled_only:
        where_clauses.append("enabled = 1")
    if where_clauses:
        query += " WHERE " + " AND ".join(where_clauses)
    query += " ORDER BY subreddit COLLATE NOCASE ASC, keyword_pattern ASC, id ASC"
    with with_db() as conn:
        rows = conn.execute(query, tuple(params)).fetchall()
    rules = []
    for row in rows:
        rules.append(
            {
                "id": int(row["id"]),
                "guild_id": int(row["guild_id"] or 0),
                "subreddit": str(row["subreddit"] or ""),
                "keyword_pattern": str(row["keyword_pattern"] or ""),
                "response_template": str(row["response_template"] or ""),
                "enabled": bool(row["enabled"]),
                "created_at": str(row["created_at"] or ""),
                "updated_at": str(row["updated_at"] or ""),
                "created_by_email": str(row["created_by_email"] or ""),
                "updated_by_email": str(row["updated_by_email"] or ""),
                "last_matched_post_id": str(row["last_matched_post_id"] or ""),
                "last_reply_posted_at": str(row["last_reply_posted_at"] or ""),
                "last_error": str(row["last_error"] or ""),
            }
        )
    return rules


def create_reddit_auto_respond_rule(guild_id: int, subreddit: str, keyword_pattern: str, response_template: str, actor_email: str):
    now_iso = datetime.now(UTC).isoformat()
    safe_guild_id = normalize_target_guild_id(guild_id)
    cleaned_subreddit = normalize_reddit_subreddit_name(subreddit)
    if not cleaned_subreddit:
        raise ValueError("Invalid subreddit.")
    if not keyword_pattern.strip():
        raise ValueError("Keyword pattern is required.")
    if not response_template.strip():
        raise ValueError("Response template is required.")
    actor_email_str = str(actor_email or "").strip().lower()
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            INSERT INTO reddit_auto_respond_rules (
                guild_id, subreddit, keyword_pattern, response_template,
                enabled, created_at, updated_at, created_by_email, updated_by_email
            ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                cleaned_subreddit,
                keyword_pattern.strip(),
                response_template.strip(),
                now_iso,
                now_iso,
                actor_email_str,
                actor_email_str,
            ),
        )
    return cursor.lastrowid


def update_reddit_auto_respond_rule(rule_id: int, guild_id: int, subreddit: str, keyword_pattern: str, response_template: str, actor_email: str):
    now_iso = datetime.now(UTC).isoformat()
    safe_guild_id = normalize_target_guild_id(guild_id)
    cleaned_subreddit = normalize_reddit_subreddit_name(subreddit)
    if not cleaned_subreddit:
        raise ValueError("Invalid subreddit.")
    if not keyword_pattern.strip():
        raise ValueError("Keyword pattern is required.")
    if not response_template.strip():
        raise ValueError("Response template is required.")
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE reddit_auto_respond_rules
            SET subreddit = ?, keyword_pattern = ?, response_template = ?,
                updated_at = ?, updated_by_email = ?
            WHERE id = ? AND guild_id = ?
            """,
            (
                cleaned_subreddit,
                keyword_pattern.strip(),
                response_template.strip(),
                now_iso,
                str(actor_email or "").strip().lower(),
                int(rule_id),
                safe_guild_id,
            ),
        )
    return cursor.rowcount > 0


def set_reddit_auto_respond_rule_enabled(rule_id: int, guild_id: int, enabled: bool, actor_email: str):
    now_iso = datetime.now(UTC).isoformat()
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            """
            UPDATE reddit_auto_respond_rules
            SET enabled = ?, updated_at = ?, updated_by_email = ?
            WHERE id = ? AND guild_id = ?
            """,
            (
                1 if enabled else 0,
                now_iso,
                str(actor_email or "").strip().lower(),
                int(rule_id),
                safe_guild_id,
            ),
        )
    return cursor.rowcount > 0


def delete_reddit_auto_respond_rule(rule_id: int, guild_id: int):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "DELETE FROM reddit_auto_respond_rules WHERE id = ? AND guild_id = ?",
            (int(rule_id), safe_guild_id),
        )
    return cursor.rowcount > 0


def load_reddit_auto_respond_seen_reply_ids(rule_id: int):
    with with_db() as conn:
        rows = conn.execute(
            "SELECT post_id FROM reddit_auto_respond_seen_replies WHERE rule_id = ?",
            (int(rule_id),),
        ).fetchall()
    return {str(row["post_id"]) for row in rows if row["post_id"]}


def merge_reddit_auto_respond_seen_reply_ids(rule_id: int, post_ids):
    normalized_ids = []
    seen = set()
    for raw_post_id in post_ids or []:
        post_id = str(raw_post_id or "").strip()
        if not post_id or post_id in seen:
            continue
        seen.add(post_id)
        normalized_ids.append(post_id)
    if not normalized_ids:
        return

    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.executemany(
            """
            INSERT OR IGNORE INTO reddit_auto_respond_seen_replies (rule_id, post_id, created_at)
            VALUES (?, ?, ?)
            """,
            [(int(rule_id), post_id, now_iso) for post_id in normalized_ids],
        )
        # Prune old entries to enforce retention limit
        conn.execute(
            """
            DELETE FROM reddit_auto_respond_seen_replies
            WHERE rule_id = ?
              AND post_id NOT IN (
                SELECT post_id FROM reddit_auto_respond_seen_replies
                WHERE rule_id = ?
                ORDER BY created_at DESC
                LIMIT ?
              )
            """,
            (int(rule_id), int(rule_id), REDDIT_AUTO_REPLY_SEEN_REPLY_RETENTION_LIMIT),
        )


def load_reddit_feed_seen_post_ids(feed_id: int):
    with with_db() as conn:
        rows = conn.execute(
            "SELECT post_id FROM reddit_feed_seen_posts WHERE feed_id = ?",
            (int(feed_id),),
        ).fetchall()
    return {str(row["post_id"]) for row in rows if row["post_id"]}


def merge_reddit_feed_seen_post_ids(feed_id: int, post_ids):
    normalized_ids = []
    seen = set()
    for raw_post_id in post_ids or []:
        post_id = str(raw_post_id or "").strip()
        if not post_id or post_id in seen:
            continue
        seen.add(post_id)
        normalized_ids.append(post_id)
    if not normalized_ids:
        return

    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        for post_id in normalized_ids:
            conn.execute(
                """
                INSERT OR IGNORE INTO reddit_feed_seen_posts (feed_id, post_id, created_at)
                VALUES (?, ?, ?)
                """,
                (int(feed_id), post_id, now_iso),
            )
        conn.execute(
            """
            DELETE FROM reddit_feed_seen_posts
            WHERE feed_id = ?
              AND rowid NOT IN (
                SELECT rowid
                FROM reddit_feed_seen_posts
                WHERE feed_id = ?
                ORDER BY created_at DESC, post_id DESC
                LIMIT ?
              )
            """,
            (
                int(feed_id),
                int(feed_id),
                REDDIT_FEED_SEEN_POST_RETENTION_LIMIT,
            ),
        )


def update_reddit_feed_runtime_status(
    feed_id: int,
    *,
    last_checked_at: str = "",
    last_posted_at: str = "",
    last_error: str = "",
):
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            UPDATE reddit_feed_subscriptions
            SET updated_at = ?,
                last_checked_at = CASE WHEN ? != '' THEN ? ELSE last_checked_at END,
                last_posted_at = CASE WHEN ? != '' THEN ? ELSE last_posted_at END,
                last_error = ?
            WHERE id = ?
            """,
            (
                now_iso,
                str(last_checked_at or "").strip(),
                str(last_checked_at or "").strip(),
                str(last_posted_at or "").strip(),
                str(last_posted_at or "").strip(),
                str(last_error or "").strip(),
                int(feed_id),
            ),
        )


def update_reddit_auto_respond_rule_runtime_status(
    rule_id: int,
    *,
    last_matched_post_id: str = "",
    last_reply_posted_at: str = "",
    last_error: str = "",
):
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            UPDATE reddit_auto_respond_rules
            SET updated_at = ?,
                last_matched_post_id = CASE WHEN ? != '' THEN ? ELSE last_matched_post_id END,
                last_reply_posted_at = CASE WHEN ? != '' THEN ? ELSE last_reply_posted_at END,
                last_error = ?
            WHERE id = ?
            """,
            (
                now_iso,
                str(last_matched_post_id or "").strip(),
                str(last_matched_post_id or "").strip(),
                str(last_reply_posted_at or "").strip(),
                str(last_reply_posted_at or "").strip(),
                str(last_error or "").strip(),
                int(rule_id),
            ),
        )


def migrate_legacy_files_to_db():
    now_iso = datetime.now(UTC).isoformat()

    with with_db(commit=True) as conn:

        def kv_exists(key: str):
            row = conn.execute("SELECT 1 FROM kv_store WHERE key = ?", (key,)).fetchone()
            return row is not None

        def kv_insert_if_missing(key: str, value: str):
            if kv_exists(key):
                return
            conn.execute(
                """
                INSERT INTO kv_store (key, value, updated_at)
                VALUES (?, ?, ?)
                """,
                (key, str(value), now_iso),
            )

        if os.path.exists(CODES_FILE):
            try:
                with open(CODES_FILE) as f:
                    for raw_line in f:
                        line = raw_line.strip()
                        if ":" not in line:
                            continue
                        code, raw_role_id = line.split(":", 1)
                        code = code.strip()
                        try:
                            role_id = int(raw_role_id.strip())
                        except ValueError:
                            continue
                        if code and role_id > 0:
                            conn.execute(
                                """
                                INSERT OR IGNORE INTO role_codes (guild_id, code, role_id, created_at)
                                VALUES (?, ?, ?, ?)
                                """,
                                (GUILD_ID, code, role_id, now_iso),
                            )
            except Exception:
                logger.exception("Failed migrating legacy role codes from %s", CODES_FILE)

        if os.path.exists(INVITE_ROLE_FILE):
            try:
                with open(INVITE_ROLE_FILE) as f:
                    mapping = json.load(f)
                if isinstance(mapping, dict):
                    for invite_code, raw_role_id in mapping.items():
                        try:
                            role_id = int(raw_role_id)
                        except (TypeError, ValueError):
                            continue
                        code = str(invite_code or "").strip()
                        if code and role_id > 0:
                            conn.execute(
                                """
                                INSERT OR IGNORE INTO invite_roles (guild_id, invite_code, role_id, created_at)
                                VALUES (?, ?, ?, ?)
                                """,
                                (GUILD_ID, code, role_id, now_iso),
                            )
            except Exception:
                logger.exception(
                    "Failed migrating legacy invite-role mapping from %s",
                    INVITE_ROLE_FILE,
                )

        tag_mapping_loaded = False
        if os.path.exists(TAG_RESPONSES_FILE):
            try:
                with open(TAG_RESPONSES_FILE) as f:
                    payload = json.load(f)
                if isinstance(payload, dict):
                    tag_mapping_loaded = True
                    for raw_tag, raw_response in payload.items():
                        tag = normalize_tag(str(raw_tag))
                        if not tag:
                            continue
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO tag_responses (guild_id, tag, response, updated_at)
                            VALUES (?, ?, ?, ?)
                            """,
                            (GUILD_ID, tag, str(raw_response), now_iso),
                        )
            except Exception:
                logger.exception("Failed migrating legacy tag responses from %s", TAG_RESPONSES_FILE)

        tag_count = conn.execute(
            "SELECT COUNT(*) AS c FROM tag_responses WHERE guild_id = ?",
            (GUILD_ID,),
        ).fetchone()["c"]
        if tag_count == 0 and not tag_mapping_loaded:
            for raw_tag, raw_response in DEFAULT_TAG_RESPONSES.items():
                conn.execute(
                    """
                    INSERT OR IGNORE INTO tag_responses (guild_id, tag, response, updated_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (GUILD_ID, normalize_tag(raw_tag), str(raw_response), now_iso),
                )

        if os.path.exists(FIRMWARE_STATE_FILE):
            try:
                with open(FIRMWARE_STATE_FILE) as f:
                    payload = json.load(f)
                seen_ids = payload.get("seen_ids", [])
                if isinstance(seen_ids, list):
                    for item in seen_ids:
                        entry_id = str(item or "").strip()
                        if not entry_id:
                            continue
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO firmware_seen (entry_id, created_at)
                            VALUES (?, ?)
                            """,
                            (entry_id, now_iso),
                        )
                    kv_insert_if_missing("firmware_seen_initialized", "1")
                    kv_insert_if_missing("firmware_source_url", FIRMWARE_FEED_URL)
                    sync_value = str(payload.get("last_synced") or "").strip()
                    if sync_value:
                        kv_insert_if_missing("firmware_last_synced", sync_value)
            except Exception:
                logger.exception(
                    "Failed migrating legacy firmware state from %s",
                    FIRMWARE_STATE_FILE,
                )

        firmware_seen_count = conn.execute("SELECT COUNT(*) AS c FROM firmware_seen").fetchone()["c"]
        if firmware_seen_count > 0:
            kv_insert_if_missing("firmware_seen_initialized", "1")
            kv_insert_if_missing("firmware_source_url", FIRMWARE_FEED_URL)

        if os.path.exists(COMMAND_PERMISSIONS_FILE):
            try:
                with open(COMMAND_PERMISSIONS_FILE) as f:
                    payload = json.load(f)
                raw_rules = payload.get("rules", {}) if isinstance(payload, dict) else {}
                if isinstance(raw_rules, dict):
                    for command_key, raw_rule in raw_rules.items():
                        if command_key not in COMMAND_PERMISSION_DEFAULTS:
                            continue
                        normalized_rule = normalize_command_permission_rule(raw_rule)
                        if normalized_rule["mode"] == COMMAND_PERMISSION_MODE_DEFAULT:
                            continue
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO command_permissions (command_key, mode, role_ids_json, updated_at)
                            VALUES (?, ?, ?, ?)
                            """,
                            (
                                command_key,
                                normalized_rule["mode"],
                                json.dumps(normalized_rule["role_ids"]),
                                now_iso,
                            ),
                        )
            except Exception:
                logger.exception(
                    "Failed migrating legacy command permissions from %s",
                    COMMAND_PERMISSIONS_FILE,
                )

        if os.path.exists(WEB_USERS_FILE):
            try:
                with open(WEB_USERS_FILE) as f:
                    payload = json.load(f)
                users = payload.get("users", []) if isinstance(payload, dict) else []
                if isinstance(users, list):
                    for entry in users:
                        if not isinstance(entry, dict):
                            continue
                        email = str(entry.get("email", "")).strip().lower()
                        password_hash = str(entry.get("password_hash", "")).strip()
                        if not email or not password_hash:
                            continue
                        is_admin = 1 if bool(entry.get("is_admin", False)) else 0
                        created_at = str(entry.get("created_at") or now_iso)
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO web_users (email, password_hash, is_admin, created_at, updated_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (email, password_hash, is_admin, created_at, now_iso),
                        )
            except Exception:
                logger.exception("Failed migrating legacy web users from %s", WEB_USERS_FILE)

        if not kv_exists("access_role_id") and os.path.exists(ROLE_FILE):
            try:
                with open(ROLE_FILE) as f:
                    raw_value = f.read().strip()
                role_id = int(raw_value)
                if role_id > 0:
                    kv_insert_if_missing("access_role_id", str(role_id))
                    conn.execute(
                        """
                        INSERT INTO guild_settings (
                            guild_id,
                            access_role_id,
                            updated_at,
                            updated_by_email
                        )
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(guild_id) DO UPDATE SET
                            access_role_id=excluded.access_role_id,
                            updated_at=excluded.updated_at,
                            updated_by_email=excluded.updated_by_email
                        """,
                        (GUILD_ID, role_id, now_iso, "legacy_migration"),
                    )
            except Exception:
                logger.exception("Failed migrating legacy access role from %s", ROLE_FILE)


def initialize_storage():
    ensure_db_schema()
    migrate_legacy_files_to_db()
    try:
        from app.tickets import TicketStore
        _ticket_store = TicketStore(get_db_connection())
        _ticket_store.ensure_schema()
    except Exception:
        logger.exception("Failed initializing ticket schema")
    try:
        with with_db(commit=True) as conn:
            # Ensure member activity schema (including the one-time identity
            # encryption migration) once at startup instead of on every
            # recorded Discord message.
            _get_member_activity_manager().ensure_member_activity_schema_locked(conn)
    except Exception:
        logger.exception("Failed initializing member activity schema")


def tag_to_command_name(tag: str) -> str:
    normalized = normalize_tag(tag)
    if normalized.startswith("!"):
        normalized = normalized[1:]
    if normalized.startswith("/"):
        normalized = normalized[1:]
    return normalized.replace(" ", "_")


def load_tag_responses(guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        rows = conn.execute(
            "SELECT tag, response FROM tag_responses WHERE guild_id = ?",
            (safe_guild_id,),
        ).fetchall()
    if not rows:
        save_tag_responses(DEFAULT_TAG_RESPONSES, guild_id=safe_guild_id)
        return {normalize_tag(k): str(v) for k, v in DEFAULT_TAG_RESPONSES.items()}
    return {normalize_tag(row["tag"]): str(row["response"]) for row in rows}


def save_tag_responses(mapping, guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    normalized = {normalize_tag(k): str(v) for k, v in (mapping or {}).items() if normalize_tag(k)}
    with with_db(commit=True) as conn:
        conn.execute("DELETE FROM tag_responses WHERE guild_id = ?", (safe_guild_id,))
        for tag, response in normalized.items():
            conn.execute(
                """
                INSERT INTO tag_responses (guild_id, tag, response, updated_at)
                VALUES (?, ?, ?, ?)
                """,
                (safe_guild_id, tag, response, now_iso),
            )
    db_kv_set(f"tag_responses_updated_at:{safe_guild_id}", now_iso)


def get_tag_responses(guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    current_version = db_kv_get(f"tag_responses_updated_at:{safe_guild_id}") or "bootstrap"
    cached = tag_response_cache.get(safe_guild_id) or {}
    if cached.get("mtime") != current_version:
        tag_response_cache[safe_guild_id] = {
            "mtime": current_version,
            "mapping": load_tag_responses(safe_guild_id),
        }
    return dict(tag_response_cache.get(safe_guild_id, {}).get("mapping") or {})


def upgrade_legacy_default_tag_responses(guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    current = dict(get_tag_responses(safe_guild_id))
    changed = False
    for raw_tag, old_response in OLD_DEFAULT_TAG_RESPONSES.items():
        tag = normalize_tag(raw_tag)
        new_response = DEFAULT_TAG_RESPONSES.get(tag)
        if not tag or not new_response:
            continue
        if str(current.get(tag, "")) == str(old_response):
            current[tag] = new_response
            changed = True
    if not changed:
        return
    save_tag_responses(current, guild_id=safe_guild_id)
    logger.info(
        "Upgraded default tag responses to include support links for guild %s.",
        safe_guild_id,
    )


def build_command_list(guild_id: int | None = None):
    tags = sorted(get_tag_responses(guild_id).keys())
    if not tags:
        return "No tag commands are available yet."
    return "Tag commands:\n" + "\n".join(tags)


def find_tag_response_key(raw_value: str, guild_id: int | None = None):
    requested = normalize_tag(raw_value)
    if not requested:
        return None
    tags = get_tag_responses(guild_id)
    if requested in tags:
        return requested
    if not requested.startswith("!"):
        prefixed = f"!{requested}"
        if prefixed in tags:
            return prefixed
    return None


async def autocomplete_tag_response_name(
    interaction: discord.Interaction,
    current: str,
):
    guild_id = interaction.guild.id if interaction.guild else GUILD_ID
    requested = normalize_tag(current or "").lstrip("!")
    choices = []
    for tag in sorted(get_tag_responses(guild_id).keys()):
        candidate = str(tag or "").strip()
        if not candidate:
            continue
        match_text = candidate.lower().lstrip("!")
        if requested and requested not in match_text:
            continue
        choices.append(app_commands.Choice(name=candidate, value=candidate))
        if len(choices) >= 25:
            break
    return choices


def register_tag_commands_for_guild(guild_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    tag_command_names_by_guild[safe_guild_id] = set(get_tag_responses(safe_guild_id).keys())


async def sync_commands_for_guild(guild: discord.Guild):
    guild_obj = discord.Object(id=guild.id)
    tree.clear_commands(guild=guild_obj)
    tree.copy_global_to(guild=guild_obj)
    register_tag_commands_for_guild(guild.id)
    try:
        synced = await tree.sync(guild=guild_obj)
    except TimeoutError:
        logger.warning("Timed out syncing commands to guild %s", guild.id)
        return []
    except discord.HTTPException:
        logger.exception("Failed to sync commands to guild %s", guild.id)
        return []
    logger.info("Synced %d command(s) to guild %s", len(synced), guild.id)
    return synced


async def reload_tag_commands_runtime(guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    try:
        previous_count = len(tag_command_names_by_guild.get(safe_guild_id) or set())
        register_tag_commands_for_guild(safe_guild_id)
        logger.info(
            "Tag responses reloaded for guild %s: previous=%s current=%s",
            safe_guild_id,
            previous_count,
            len(tag_command_names_by_guild.get(safe_guild_id) or set()),
        )
    except Exception:
        logger.exception("Failed to reload tag responses for guild %s", safe_guild_id)


def schedule_tag_command_refresh(guild_id: int | None = None):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        logger.warning("Cannot refresh tag slash commands yet: bot loop is not running")
        return False

    def _start_refresh():
        asyncio.create_task(
            reload_tag_commands_runtime(guild_id),
            name=f"tag_commands_refresh_{normalize_target_guild_id(guild_id)}",
        )

    loop.call_soon_threadsafe(_start_refresh)
    return True


def generate_code():
    while True:
        code = ""
        last_digit = None
        streak = 1
        for _ in range(6):
            digit = str(secrets.randbelow(10))
            if digit == last_digit:
                streak += 1
            else:
                streak = 1
            if streak > 2:
                break
            code += digit
            last_digit = digit
        if len(code) == 6:
            logger.debug("Generated code %s", code)
            return code


def normalize_role_access_status(value: str | None, default: str = "active"):
    normalized = str(value or "").strip().lower()
    if normalized in {"active", "paused", "disabled"}:
        return normalized
    return default


def _refresh_invite_role_cache_for_guild(guild_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    invite_roles_by_guild[safe_guild_id] = load_invite_roles(guild_id=safe_guild_id).get(safe_guild_id, {})


def save_role_access_mapping(
    code,
    invite_code,
    role_id,
    *,
    guild_id: int | None = None,
    status: str = "active",
    created_at: str | None = None,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    normalized_code = str(code).strip()
    normalized_invite_code = str(invite_code).strip()
    normalized_status = normalize_role_access_status(status)
    now_iso = datetime.now(UTC).isoformat()
    created_iso = str(created_at or now_iso)
    with with_db(commit=True) as conn:
        existing_role_row = conn.execute(
            "SELECT created_at FROM role_codes WHERE guild_id = ? AND code = ?",
            (safe_guild_id, normalized_code),
        ).fetchone()
        existing_invite_row = conn.execute(
            "SELECT created_at FROM invite_roles WHERE guild_id = ? AND invite_code = ?",
            (safe_guild_id, normalized_invite_code),
        ).fetchone()
        role_created_at = str(existing_role_row["created_at"]) if existing_role_row else created_iso
        invite_created_at = str(existing_invite_row["created_at"]) if existing_invite_row else created_iso
        conn.execute(
            """
            INSERT OR REPLACE INTO role_codes (guild_id, code, role_id, created_at, updated_at, invite_code, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                normalized_code,
                int(role_id),
                role_created_at,
                now_iso,
                normalized_invite_code,
                normalized_status,
            ),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO invite_roles (guild_id, invite_code, role_id, created_at, updated_at, code, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                normalized_invite_code,
                int(role_id),
                invite_created_at,
                now_iso,
                normalized_code,
                normalized_status,
            ),
        )
    _refresh_invite_role_cache_for_guild(safe_guild_id)
    logger.info(
        "Saved role access mapping code=%s invite=%s role=%s guild=%s status=%s",
        normalized_code,
        normalized_invite_code,
        role_id,
        safe_guild_id,
        normalized_status,
    )


def save_role_code(code, role_id, guild_id: int | None = None, *, invite_code: str = "", status: str = "active"):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        existing = conn.execute(
            "SELECT created_at, invite_code FROM role_codes WHERE guild_id = ? AND code = ?",
            (safe_guild_id, str(code)),
        ).fetchone()
        preserved_invite = str(existing["invite_code"]) if existing and str(existing["invite_code"] or "").strip() else str(invite_code or "").strip()
        created_at = str(existing["created_at"]) if existing else now_iso
        conn.execute(
            """
            INSERT OR REPLACE INTO role_codes (guild_id, code, role_id, created_at, updated_at, invite_code, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                str(code),
                int(role_id),
                created_at,
                now_iso,
                preserved_invite,
                normalize_role_access_status(status),
            ),
        )
    if preserved_invite:
        _refresh_invite_role_cache_for_guild(safe_guild_id)
    logger.info("Saved code %s for role %s in guild %s", code, role_id, safe_guild_id)


def get_role_id_by_code(code, guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        row = conn.execute(
            """
            SELECT role_id
            FROM role_codes
            WHERE guild_id = ? AND code = ? AND LOWER(COALESCE(status, 'active')) = 'active'
            """,
            (safe_guild_id, str(code)),
        ).fetchone()
    if row is None:
        return None
    role_id = int(row["role_id"])
    logger.info("Code %s matched role %s in guild %s", code, role_id, safe_guild_id)
    return role_id


def load_invite_roles(guild_id: int | None = None):
    with with_db() as conn:
        if guild_id is None:
            rows = conn.execute(
                """
                SELECT guild_id, invite_code, role_id
                FROM invite_roles
                WHERE LOWER(COALESCE(status, 'active')) = 'active'
                """
            ).fetchall()
        else:
            safe_guild_id = normalize_target_guild_id(guild_id)
            rows = conn.execute(
                """
                SELECT guild_id, invite_code, role_id
                FROM invite_roles
                WHERE guild_id = ? AND LOWER(COALESCE(status, 'active')) = 'active'
                """,
                (safe_guild_id,),
            ).fetchall()
    mapping = {}
    for row in rows:
        guild_id = int(row["guild_id"] or 0)
        mapping.setdefault(guild_id, {})[row["invite_code"]] = int(row["role_id"])
    return mapping


def save_invite_role(invite_code, role_id, guild_id: int | None = None, *, code: str = "", status: str = "active"):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        existing = conn.execute(
            "SELECT created_at, code FROM invite_roles WHERE guild_id = ? AND invite_code = ?",
            (safe_guild_id, str(invite_code)),
        ).fetchone()
        preserved_code = str(existing["code"]) if existing and str(existing["code"] or "").strip() else str(code or "").strip()
        created_at = str(existing["created_at"]) if existing else now_iso
        conn.execute(
            """
            INSERT OR REPLACE INTO invite_roles (guild_id, invite_code, role_id, created_at, updated_at, code, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                safe_guild_id,
                str(invite_code),
                int(role_id),
                created_at,
                now_iso,
                preserved_code,
                normalize_role_access_status(status),
            ),
        )
    _refresh_invite_role_cache_for_guild(safe_guild_id)
    logger.info(
        "Saved invite %s for role %s in guild %s",
        invite_code,
        role_id,
        safe_guild_id,
    )


def list_role_access_mappings(guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        role_rows = conn.execute(
            """
            SELECT guild_id, code, role_id, created_at, updated_at, invite_code, status
            FROM role_codes
            WHERE guild_id = ?
            ORDER BY created_at DESC, code ASC
            """,
            (safe_guild_id,),
        ).fetchall()
        invite_rows = conn.execute(
            """
            SELECT guild_id, invite_code, role_id, created_at, updated_at, code, status
            FROM invite_roles
            WHERE guild_id = ?
            ORDER BY created_at DESC, invite_code ASC
            """,
            (safe_guild_id,),
        ).fetchall()

    invite_by_code = {}
    invite_unpaired_by_role = {}
    for row in invite_rows:
        invite_code = str(row["invite_code"] or "").strip()
        linked_code = str(row["code"] or "").strip()
        entry = {
            "invite_code": invite_code,
            "invite_url": f"https://discord.gg/{invite_code}",
            "role_id": int(row["role_id"] or 0),
            "created_at": str(row["created_at"] or ""),
            "updated_at": str(row["updated_at"] or ""),
            "status": normalize_role_access_status(row["status"]),
            "code": linked_code,
        }
        if linked_code:
            invite_by_code[linked_code] = entry
        invite_unpaired_by_role.setdefault(int(row["role_id"] or 0), []).append(entry)

    mappings = []
    consumed_invites = set()
    for row in role_rows:
        code = str(row["code"] or "").strip()
        role_id = int(row["role_id"] or 0)
        linked_invite_code = str(row["invite_code"] or "").strip()
        invite_entry = invite_by_code.get(code)
        if invite_entry is None and linked_invite_code:
            for candidate in invite_unpaired_by_role.get(role_id, []):
                if candidate["invite_code"] == linked_invite_code:
                    invite_entry = candidate
                    break
        if invite_entry is None:
            for candidate in invite_unpaired_by_role.get(role_id, []):
                if candidate["invite_code"] in consumed_invites:
                    continue
                invite_entry = candidate
                break
        if invite_entry is not None:
            consumed_invites.add(invite_entry["invite_code"])
        mappings.append(
            {
                "guild_id": safe_guild_id,
                "code": code,
                "invite_code": invite_entry["invite_code"] if invite_entry else linked_invite_code,
                "invite_url": (
                    invite_entry["invite_url"]
                    if invite_entry
                    else (f"https://discord.gg/{linked_invite_code}" if linked_invite_code else "")
                ),
                "role_id": role_id,
                "created_at": str(row["created_at"] or ""),
                "updated_at": str(row["updated_at"] or row["created_at"] or ""),
                "status": normalize_role_access_status(row["status"]),
            }
        )

    seen_codes = {entry["code"] for entry in mappings}
    for row in invite_rows:
        code = str(row["code"] or "").strip()
        if code and code in seen_codes:
            continue
        invite_code = str(row["invite_code"] or "").strip()
        if invite_code in consumed_invites:
            continue
        mappings.append(
            {
                "guild_id": safe_guild_id,
                "code": code,
                "invite_code": invite_code,
                "invite_url": f"https://discord.gg/{invite_code}",
                "role_id": int(row["role_id"] or 0),
                "created_at": str(row["created_at"] or ""),
                "updated_at": str(row["updated_at"] or row["created_at"] or ""),
                "status": normalize_role_access_status(row["status"]),
            }
        )

    mappings.sort(
        key=lambda item: (
            str(item.get("created_at") or ""),
            str(item.get("code") or ""),
            str(item.get("invite_code") or ""),
        ),
        reverse=True,
    )
    return mappings


def set_role_access_mapping_status(
    guild_id: int | None,
    *,
    code: str,
    invite_code: str,
    status: str,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    normalized_status = normalize_role_access_status(status)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        role_result = conn.execute(
            """
            UPDATE role_codes
            SET status = ?, updated_at = ?, invite_code = CASE WHEN TRIM(COALESCE(invite_code, '')) = '' THEN ? ELSE invite_code END
            WHERE guild_id = ? AND code = ?
            """,
            (normalized_status, now_iso, str(invite_code), safe_guild_id, str(code)),
        )
        invite_result = conn.execute(
            """
            UPDATE invite_roles
            SET status = ?, updated_at = ?, code = CASE WHEN TRIM(COALESCE(code, '')) = '' THEN ? ELSE code END
            WHERE guild_id = ? AND invite_code = ?
            """,
            (normalized_status, now_iso, str(code), safe_guild_id, str(invite_code)),
        )
    found = bool(role_result.rowcount or invite_result.rowcount)
    if found:
        _refresh_invite_role_cache_for_guild(safe_guild_id)
    return found


def normalize_role_access_code(value: str):
    cleaned = re.sub(r"\D+", "", str(value or ""))
    if len(cleaned) != 6:
        return None
    return cleaned


def normalize_discord_invite_code(value: str | None):
    raw = str(value or "").strip()
    if not raw:
        return None
    parsed = urllib.parse.urlparse(raw)
    if parsed.scheme and parsed.netloc:
        host = parsed.netloc.lower()
        if host not in {
            "discord.gg",
            "www.discord.gg",
            "discord.com",
            "www.discord.com",
        }:
            return None
        path_parts = [part for part in parsed.path.split("/") if part]
        if not path_parts:
            return None
        if host in {"discord.com", "www.discord.com"}:
            if len(path_parts) < 2 or path_parts[0] != "invite":
                return None
            candidate = path_parts[1]
        else:
            candidate = path_parts[0]
        normalized = candidate.strip()
    else:
        normalized = raw
    if not re.fullmatch(r"[A-Za-z0-9-]{2,32}", normalized):
        return None
    return normalized


async def create_role_access_mapping(
    interaction: discord.Interaction,
    role: discord.Role,
    code: str,
):
    if interaction.guild is None:
        raise ValueError("This command can only be used in a server channel.")
    if role == interaction.guild.default_role:
        raise ValueError("The @everyone role cannot be assigned this way.")
    if role.managed:
        raise ValueError("That role is managed by an integration and cannot be used for invite/code access.")

    normalized_code = normalize_role_access_code(code)
    if normalized_code is None:
        raise ValueError("Code must be exactly 6 digits.")

    target_channel_id = get_effective_logging_channel_id(interaction.guild.id)
    channel = (
        interaction.guild.get_channel(target_channel_id) if target_channel_id > 0 else None
    ) or interaction.channel
    invite = await channel.create_invite(max_age=0, max_uses=0, unique=True)
    guild_id = interaction.guild.id
    save_role_access_mapping(normalized_code, invite.code, role.id, guild_id=guild_id, status="active")
    invite_uses_by_guild.setdefault(guild_id, {})[invite.code] = invite.uses
    return normalized_code, invite, channel


async def restore_role_access_mapping(
    interaction: discord.Interaction,
    role: discord.Role,
    code: str,
    invite_input: str | None = None,
):
    normalized_code = normalize_role_access_code(code)
    if normalized_code is None:
        raise ValueError("Code must be exactly 6 digits.")

    normalized_invite_code = normalize_discord_invite_code(invite_input)
    if invite_input and normalized_invite_code is None:
        raise ValueError("Invite must be a valid Discord invite URL or invite code.")

    if normalized_invite_code is None:
        return await create_role_access_mapping(interaction, role, normalized_code)

    if interaction.guild is None:
        raise ValueError("This command can only be used in a server channel.")
    if role == interaction.guild.default_role:
        raise ValueError("The @everyone role cannot be assigned this way.")
    if role.managed:
        raise ValueError("That role is managed by an integration and cannot be used for invite/code access.")

    try:
        invite = await bot.fetch_invite(normalized_invite_code)
    except discord.NotFound as exc:
        raise ValueError("That Discord invite does not exist or is no longer valid.") from exc
    except discord.HTTPException as exc:
        raise ValueError("Discord could not validate that invite right now. Try again.") from exc

    invite_guild = getattr(invite, "guild", None)
    if invite_guild is None or invite_guild.id != interaction.guild.id:
        raise ValueError("That invite does not belong to this Discord server.")

    guild_id = interaction.guild.id
    save_role_access_mapping(normalized_code, invite.code, role.id, guild_id=guild_id, status="active")
    invite_uses_by_guild.setdefault(guild_id, {})[invite.code] = invite.uses
    return normalized_code, invite, getattr(invite, "channel", None)


def has_allowed_role(member: discord.Member):
    has_role = any(role.name in DEFAULT_ALLOWED_ROLE_NAMES for role in member.roles)
    logger.debug("User %s allowed: %s", member, has_role)
    return has_role


def has_moderator_access(member: discord.Member):
    return any(role.id in MODERATOR_ROLE_IDS for role in member.roles)


def has_admin_access(member: discord.Member):
    return bool(getattr(member.guild_permissions, "administrator", False) or member.guild.owner_id == member.id)


def is_random_choice_eligible(member: discord.Member):
    if member.bot:
        return False
    if has_moderator_access(member):
        return False
    if has_allowed_role(member):
        return False
    return True


def normalize_permission_mode(value: str | None):
    raw = (value or "").strip().lower()
    if raw in {
        COMMAND_PERMISSION_MODE_DEFAULT,
        COMMAND_PERMISSION_MODE_PUBLIC,
        COMMAND_PERMISSION_MODE_DISABLED,
        COMMAND_PERMISSION_MODE_CUSTOM_ROLES,
    }:
        return raw
    return COMMAND_PERMISSION_MODE_DEFAULT


def normalize_role_ids(values):
    normalized = []
    seen = set()
    if isinstance(values, str):
        values = re.split(r"[\s,]+", values.strip()) if values.strip() else []
    if not isinstance(values, list):
        values = []
    for value in values:
        cleaned = str(value or "").strip()
        if cleaned.startswith("<@&") and cleaned.endswith(">"):
            cleaned = cleaned[3:-1]
        try:
            role_id = int(cleaned)
        except (TypeError, ValueError):
            continue
        if role_id <= 0 or role_id in seen:
            continue
        seen.add(role_id)
        normalized.append(role_id)
    return normalized


def _load_member_activity_excluded_role_ids():
    """Boot-time read. A bad value must not stop the bot starting."""
    raw = os.getenv("MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS", "")
    try:
        return set(parse_member_activity_excluded_role_ids(raw))
    except ValueError as exc:
        logger.warning("Ignoring malformed MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS at startup: %s", exc)
        return set()


# Roles never shown in member-activity rankings, as comma-separated role IDs
# (e.g. "1294957416294645771,1138302148292116551"). Empty by default, so every
# role is monitored -- including staff roles such as Employee, which used to be
# hidden because "allowed role" also meant "excluded from activity".
MEMBER_ACTIVITY_EXCLUDED_ROLE_IDS = _load_member_activity_excluded_role_ids()


def normalize_command_permission_rule(raw_rule):
    if not isinstance(raw_rule, dict):
        return {
            "mode": COMMAND_PERMISSION_MODE_DEFAULT,
            "role_ids": [],
        }
    mode = normalize_permission_mode(raw_rule.get("mode"))
    role_ids = normalize_role_ids(raw_rule.get("role_ids", []))
    if mode != COMMAND_PERMISSION_MODE_CUSTOM_ROLES:
        role_ids = []
    return {
        "mode": mode,
        "role_ids": role_ids,
    }


def load_command_permission_rules(guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with command_permissions_lock:
        cache_entry = command_permissions_cache.get(safe_guild_id, {})
        version = db_kv_get(f"command_permissions_updated_at:{safe_guild_id}") or "bootstrap"
        if cache_entry.get("mtime") == version:
            return cache_entry.get("rules", {})

        with with_db() as conn:
            rows = conn.execute(
                """
                SELECT command_key, mode, role_ids_json
                FROM command_permissions
                WHERE guild_id = ?
                """,
                (safe_guild_id,),
            ).fetchall()
        normalized_rules = {}
        for row in rows:
            command_key = str(row["command_key"])
            if command_key not in COMMAND_PERMISSION_DEFAULTS:
                continue
            try:
                role_ids_payload = json.loads(row["role_ids_json"] or "[]")
            except Exception:
                role_ids_payload = []
            normalized_rules[command_key] = normalize_command_permission_rule({"mode": row["mode"], "role_ids": role_ids_payload})

        command_permissions_cache[safe_guild_id] = {
            "mtime": version,
            "rules": normalized_rules,
        }
        return normalized_rules


def save_command_permission_rules(rules: dict, actor_email: str = "", guild_id: int | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_rules = {}
    for command_key, raw_rule in (rules or {}).items():
        if command_key not in COMMAND_PERMISSION_DEFAULTS:
            continue
        normalized_rule = normalize_command_permission_rule(raw_rule)
        if normalized_rule["mode"] == COMMAND_PERMISSION_MODE_DEFAULT:
            continue
        safe_rules[command_key] = normalized_rule

    updated_at = datetime.now(UTC).isoformat()
    with command_permissions_lock:
        with with_db(commit=True) as conn:
            conn.execute(
                "DELETE FROM command_permissions WHERE guild_id = ?",
                (safe_guild_id,),
            )
            for command_key, normalized_rule in safe_rules.items():
                conn.execute(
                    """
                    INSERT INTO command_permissions (
                        guild_id,
                        command_key,
                        mode,
                        role_ids_json,
                        updated_at
                    )
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        safe_guild_id,
                        command_key,
                        normalized_rule["mode"],
                        json.dumps(normalized_rule["role_ids"]),
                        updated_at,
                    ),
                )
        db_kv_set(f"command_permissions_updated_at:{safe_guild_id}", updated_at)
        db_kv_set(
            f"command_permissions_updated_by:{safe_guild_id}",
            actor_email or "unknown",
        )
        command_permissions_cache[safe_guild_id] = {
            "mtime": updated_at,
            "rules": safe_rules,
        }
    return safe_rules


def resolve_command_permission_state(command_key: str, guild_id: int | None = None):
    default_policy = COMMAND_PERMISSION_DEFAULTS.get(command_key, COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC)
    rule = load_command_permission_rules(guild_id=guild_id).get(
        command_key,
        {"mode": COMMAND_PERMISSION_MODE_DEFAULT, "role_ids": []},
    )
    mode = rule.get("mode", COMMAND_PERMISSION_MODE_DEFAULT)
    role_ids = normalize_role_ids(rule.get("role_ids", []))
    return default_policy, mode, role_ids


def member_has_any_role_id(member: discord.Member | discord.User, role_ids: list[int]):
    if not isinstance(member, discord.Member):
        return False
    if not role_ids:
        return False
    member_role_ids = {role.id for role in member.roles}
    return any(role_id in member_role_ids for role_id in role_ids)


def can_use_command(
    member: discord.Member | discord.User,
    command_key: str,
    guild_id: int | None = None,
):
    default_policy, mode, role_ids = resolve_command_permission_state(command_key, guild_id=guild_id)

    if mode == COMMAND_PERMISSION_MODE_DISABLED:
        return False
    if mode == COMMAND_PERMISSION_MODE_PUBLIC:
        return True
    if mode == COMMAND_PERMISSION_MODE_CUSTOM_ROLES:
        return member_has_any_role_id(member, role_ids)

    if default_policy == COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC:
        return True
    if default_policy == COMMAND_PERMISSION_DEFAULT_POLICY_ALLOWED_NAMES:
        return isinstance(member, discord.Member) and has_allowed_role(member)
    if default_policy == COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS:
        return isinstance(member, discord.Member) and has_moderator_access(member)
    if default_policy == COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR:
        return isinstance(member, discord.Member) and has_admin_access(member)
    return False


def build_command_permission_denied_message(
    command_key: str,
    guild: discord.Guild | None = None,
    guild_id: int | None = None,
):
    default_policy, mode, role_ids = resolve_command_permission_state(command_key, guild_id=guild_id or (guild.id if guild else None))
    if mode == COMMAND_PERMISSION_MODE_DISABLED:
        return "⛔ This command is disabled in this server."
    if mode == COMMAND_PERMISSION_MODE_CUSTOM_ROLES:
        if guild is None or not role_ids:
            return "❌ You do not have one of the roles allowed to use this command."
        mentions = []
        for role_id in role_ids:
            role = guild.get_role(role_id)
            mentions.append(role.mention if role else f"`{role_id}`")
        return f"❌ You need one of these roles: {', '.join(mentions)}."

    if default_policy == COMMAND_PERMISSION_DEFAULT_POLICY_ALLOWED_NAMES:
        names = ", ".join(sorted(DEFAULT_ALLOWED_ROLE_NAMES))
        return f"❌ You need one of these roles: `{names}`."
    if default_policy == COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS:
        return "❌ Only moderators can use this command."
    if default_policy == COMMAND_PERMISSION_DEFAULT_POLICY_ADMINISTRATOR:
        return "❌ Only server administrators can use this command."
    return "❌ You do not have permission to use this command."


async def ensure_interaction_command_access(interaction: discord.Interaction, command_key: str):
    guild_id = interaction.guild.id if interaction.guild else None
    if can_use_command(interaction.user, command_key, guild_id=guild_id):
        return True
    await interaction.response.send_message(
        build_command_permission_denied_message(command_key, interaction.guild, guild_id=guild_id),
        ephemeral=True,
    )
    return False


async def ensure_prefix_command_access(ctx: commands.Context, command_key: str):
    guild_id = ctx.guild.id if ctx.guild else None
    if can_use_command(ctx.author, command_key, guild_id=guild_id):
        return True
    await ctx.send(build_command_permission_denied_message(command_key, ctx.guild, guild_id=guild_id))
    return False


async def send_safe_interaction_message(interaction: discord.Interaction, message_text: str, ephemeral: bool = True):
    try:
        if interaction.response.is_done():
            await interaction.followup.send(message_text, ephemeral=ephemeral)
        else:
            await interaction.response.send_message(message_text, ephemeral=ephemeral)
        return True
    except discord.NotFound as exc:
        logger.warning(
            "Interaction expired before sending response message for user=%s command=%s code=%s",
            f"{interaction.user} (id: {interaction.user.id})",
            interaction.command.name if interaction.command else "unknown",
            getattr(exc, "code", "unknown"),
        )
        return False
    except discord.HTTPException:
        logger.exception(
            "Failed sending interaction response message for user=%s command=%s",
            f"{interaction.user} (id: {interaction.user.id})",
            interaction.command.name if interaction.command else "unknown",
        )
        return False


async def send_safe_interaction_modal(
    interaction: discord.Interaction,
    modal: discord.ui.Modal,
    *,
    stale_interaction_dm_text: str | None = None,
):
    try:
        if interaction.response.is_done():
            logger.warning(
                "Cannot open modal because interaction response is already complete for user=%s command=%s",
                f"{interaction.user} (id: {interaction.user.id})",
                interaction.command.name if interaction.command else "unknown",
            )
            return False
        await interaction.response.send_modal(modal)
        return True
    except discord.NotFound as exc:
        logger.warning(
            "Interaction expired before opening modal for user=%s command=%s code=%s",
            f"{interaction.user} (id: {interaction.user.id})",
            interaction.command.name if interaction.command else "unknown",
            getattr(exc, "code", "unknown"),
        )
        if stale_interaction_dm_text:
            try:
                await interaction.user.send(stale_interaction_dm_text)
            except discord.HTTPException:
                logger.warning(
                    "Failed sending stale interaction DM for user=%s command=%s",
                    f"{interaction.user} (id: {interaction.user.id})",
                    interaction.command.name if interaction.command else "unknown",
                )
        return False
    except discord.HTTPException:
        logger.exception(
            "Failed opening interaction modal for user=%s command=%s",
            f"{interaction.user} (id: {interaction.user.id})",
            interaction.command.name if interaction.command else "unknown",
        )
        return False


async def reply_with_default_visibility(interaction: discord.Interaction, message_text: str):
    return await send_safe_interaction_message(interaction, message_text, ephemeral=COMMAND_RESPONSES_EPHEMERAL)


async def get_text_channel(client: commands.Bot, channel_id: int):
    channel = client.get_channel(channel_id)
    if isinstance(channel, discord.TextChannel):
        return channel
    try:
        fetched = await client.fetch_channel(channel_id)
    except (discord.NotFound, discord.Forbidden, discord.HTTPException):
        return None
    if isinstance(fetched, discord.TextChannel):
        return fetched
    return None


async def log_interaction(
    interaction: discord.Interaction,
    action: str,
    target: discord.abc.User | None = None,
    reason: str | None = None,
    success: bool = True,
):
    guild_id = interaction.guild.id if interaction.guild else GUILD_ID
    status = "success" if success else "failed"
    moderator = f"{interaction.user} ({interaction.user.id})" if interaction.user else "Unknown"
    target_text = f"{target} ({target.id})" if target else ""
    record_action_safe(
        action=action,
        status=status,
        moderator=moderator,
        target=target_text,
        reason=truncate_log_text(str(reason or "")),
        guild_id=guild_id,
    )


def build_command_permissions_web_payload(guild_id: int):
    safe_guild_id = normalize_target_guild_id(guild_id)
    rules = load_command_permission_rules(guild_id=safe_guild_id)
    commands_payload = []
    for command_key, metadata in COMMAND_PERMISSION_METADATA.items():
        default_policy = COMMAND_PERMISSION_DEFAULTS.get(command_key, COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC)
        rule = normalize_command_permission_rule(rules.get(command_key, {}))
        commands_payload.append(
            {
                "key": command_key,
                "label": metadata.get("label", command_key),
                "description": metadata.get("description", ""),
                "default_policy": default_policy,
                "default_policy_label": COMMAND_PERMISSION_POLICY_LABELS.get(default_policy, default_policy),
                "mode": rule["mode"],
                "role_ids": rule["role_ids"],
            }
        )
    return {
        "ok": True,
        "guild_id": safe_guild_id,
        "commands": commands_payload,
        "allowed_role_names": sorted(DEFAULT_ALLOWED_ROLE_NAMES),
        "moderator_role_ids": sorted(MODERATOR_ROLE_IDS),
    }


def run_web_get_command_permissions(guild_id: int):
    try:
        return build_command_permissions_web_payload(guild_id)
    except Exception:
        logger.exception("Failed to build command permissions payload for web admin")
        return {
            "ok": False,
            "error": "Unexpected error while loading command permissions.",
        }


def run_web_update_command_permissions(payload: dict, actor_email: str, guild_id: int):
    if not isinstance(payload, dict):
        return {
            "ok": False,
            "error": "Invalid payload type for command permissions update.",
        }
    commands_payload = payload.get("commands", {})
    if not isinstance(commands_payload, dict):
        return {"ok": False, "error": "Payload is missing a commands object."}

    updated_rules = {}
    validation_errors = []
    for command_key in COMMAND_PERMISSION_METADATA.keys():
        raw_rule = commands_payload.get(command_key, {})
        if not isinstance(raw_rule, dict):
            raw_rule = {}

        mode = normalize_permission_mode(raw_rule.get("mode"))
        role_ids = normalize_role_ids(raw_rule.get("role_ids", []))
        if mode == COMMAND_PERMISSION_MODE_CUSTOM_ROLES and not role_ids:
            validation_errors.append(f"{command_key}: mode `custom_roles` requires at least one role ID.")
        updated_rules[command_key] = {"mode": mode, "role_ids": role_ids}

    if validation_errors:
        return {"ok": False, "error": " ".join(validation_errors)}

    try:
        save_command_permission_rules(
            updated_rules,
            actor_email=actor_email,
            guild_id=normalize_target_guild_id(guild_id),
        )
    except Exception:
        logger.exception("Failed to save command permissions from web admin")
        return {"ok": False, "error": "Failed to save command permissions."}

    response = build_command_permissions_web_payload(guild_id)
    response["message"] = "Command permissions updated."
    logger.info("Command permissions updated via web admin")
    return response


def normalize_honeypot_record(raw_entry: dict | sqlite3.Row | None):
    entry = dict(raw_entry or {})
    return {
        "id": int(entry.get("id") or 0),
        "guild_id": int(entry.get("guild_id") or 0),
        "channel_id": int(entry.get("channel_id") or 0),
        "action": normalize_honeypot_action(entry.get("action")),
        "delete_message_days": clamp_honeypot_delete_message_days(entry.get("delete_message_days")),
        "timeout_hours": clamp_honeypot_timeout_hours(entry.get("timeout_hours")),
        "role_id": int(entry.get("role_id") or 0),
        "enabled": 1 if int(entry.get("enabled") or 0) > 0 else 0,
        "created_at": str(entry.get("created_at") or ""),
        "updated_at": str(entry.get("updated_at") or ""),
        "created_by_email": str(entry.get("created_by_email") or ""),
        "updated_by_email": str(entry.get("updated_by_email") or ""),
    }


def load_honeypot_entries(guild_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        rows = conn.execute(
            """
            SELECT id, guild_id, channel_id, action, delete_message_days, timeout_hours,
                   role_id, enabled, created_at, updated_at, created_by_email, updated_by_email
            FROM honeypot_channels
            WHERE guild_id = ?
            ORDER BY channel_id ASC
            """,
            (safe_guild_id,),
        ).fetchall()
    entries = [normalize_honeypot_record(row) for row in rows]
    honeypot_entries_cache[safe_guild_id] = {int(entry["channel_id"] or 0): entry for entry in entries}
    return entries


def load_honeypot_entry(guild_id: int | None, channel_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_channel_id = parse_int_setting(channel_id, 0, minimum=1)
    if safe_channel_id <= 0:
        return None
    cached = honeypot_entries_cache.get(safe_guild_id)
    if cached is None:
        load_honeypot_entries(safe_guild_id)
        cached = honeypot_entries_cache.get(safe_guild_id) or {}
    entry = cached.get(safe_channel_id)
    return dict(entry) if entry is not None else None


def save_honeypot_entry(guild_id: int | None, payload: dict, actor_email: str = ""):
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_channel_id = parse_int_setting((payload or {}).get("channel_id"), 0, minimum=1)
    if safe_channel_id <= 0:
        raise ValueError("A valid honeypot channel is required.")
    action = normalize_honeypot_action((payload or {}).get("action"))
    delete_message_days = clamp_honeypot_delete_message_days((payload or {}).get("delete_message_days"))
    timeout_hours = clamp_honeypot_timeout_hours((payload or {}).get("timeout_hours"))
    role_id = parse_int_setting((payload or {}).get("role_id"), 0, minimum=0)
    enabled = 1 if str((payload or {}).get("enabled", 1)).strip().lower() not in {"0", "false", "no", "off"} else 0
    if action == HONEYPOT_ACTION_ROLE and role_id <= 0:
        raise ValueError("A role honeypot requires a role.")
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        existing = conn.execute(
            "SELECT created_at, created_by_email FROM honeypot_channels WHERE guild_id = ? AND channel_id = ?",
            (safe_guild_id, safe_channel_id),
        ).fetchone()
        created_at = str(existing["created_at"]) if existing is not None else now_iso
        created_by_email = str(existing["created_by_email"] or actor_email or "unknown") if existing is not None else (actor_email or "unknown")
        conn.execute(
            """
            INSERT INTO honeypot_channels (
                guild_id, channel_id, action, delete_message_days, timeout_hours, role_id,
                enabled, created_at, updated_at, created_by_email, updated_by_email
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(guild_id, channel_id) DO UPDATE SET
                action=excluded.action,
                delete_message_days=excluded.delete_message_days,
                timeout_hours=excluded.timeout_hours,
                role_id=excluded.role_id,
                enabled=excluded.enabled,
                updated_at=excluded.updated_at,
                updated_by_email=excluded.updated_by_email
            """,
            (
                safe_guild_id,
                safe_channel_id,
                action,
                delete_message_days,
                timeout_hours,
                role_id,
                enabled,
                created_at,
                now_iso,
                created_by_email,
                actor_email or "unknown",
            ),
        )
    honeypot_entries_cache.pop(safe_guild_id, None)
    return load_honeypot_entry(safe_guild_id, safe_channel_id)


def delete_honeypot_entry(guild_id: int | None, channel_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    safe_channel_id = parse_int_setting(channel_id, 0, minimum=1)
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "DELETE FROM honeypot_channels WHERE guild_id = ? AND channel_id = ?",
            (safe_guild_id, safe_channel_id),
        )
    honeypot_entries_cache.pop(safe_guild_id, None)
    return cursor.rowcount


def delete_all_honeypot_entries(guild_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db(commit=True) as conn:
        cursor = conn.execute("DELETE FROM honeypot_channels WHERE guild_id = ?", (safe_guild_id,))
    honeypot_entries_cache.pop(safe_guild_id, None)
    return cursor.rowcount


def load_honeypot_logging_settings(guild_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        row = conn.execute(
            """
            SELECT guild_id, channel_id, role_id, updated_at, updated_by_email
            FROM honeypot_logging_settings
            WHERE guild_id = ?
            """,
            (safe_guild_id,),
        ).fetchone()
    if row is None:
        return {
            "guild_id": safe_guild_id,
            "channel_id": 0,
            "role_id": 0,
            "updated_at": "",
            "updated_by_email": "",
        }
    return {
        "guild_id": int(row["guild_id"] or safe_guild_id),
        "channel_id": int(row["channel_id"] or 0),
        "role_id": int(row["role_id"] or 0),
        "updated_at": str(row["updated_at"] or ""),
        "updated_by_email": str(row["updated_by_email"] or ""),
    }


def save_honeypot_logging_settings(guild_id: int | None, *, channel_id: int | None = None, role_id: int | None = None, actor_email: str = ""):
    safe_guild_id = normalize_target_guild_id(guild_id)
    current = load_honeypot_logging_settings(safe_guild_id)
    next_channel_id = current["channel_id"] if channel_id is None else parse_int_setting(channel_id, 0, minimum=0)
    next_role_id = current["role_id"] if role_id is None else parse_int_setting(role_id, 0, minimum=0)
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO honeypot_logging_settings (guild_id, channel_id, role_id, updated_at, updated_by_email)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(guild_id) DO UPDATE SET
                channel_id=excluded.channel_id,
                role_id=excluded.role_id,
                updated_at=excluded.updated_at,
                updated_by_email=excluded.updated_by_email
            """,
            (safe_guild_id, next_channel_id, next_role_id, now_iso, actor_email or "unknown"),
        )
    return load_honeypot_logging_settings(safe_guild_id)


def load_honeypot_join_guard_settings(guild_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    with with_db() as conn:
        row = conn.execute(
            """
            SELECT guild_id, enabled, min_account_age_hours, action, delete_message_days,
                   timeout_hours, role_id, updated_at, updated_by_email
            FROM honeypot_join_guard_settings
            WHERE guild_id = ?
            """,
            (safe_guild_id,),
        ).fetchone()
    if row is None:
        return {
            "guild_id": safe_guild_id,
            "enabled": 0,
            "min_account_age_hours": HONEYPOT_DEFAULT_JOIN_ACCOUNT_AGE_HOURS,
            "action": HONEYPOT_DEFAULT_ACTION,
            "delete_message_days": HONEYPOT_DEFAULT_DELETE_MESSAGE_DAYS,
            "timeout_hours": HONEYPOT_DEFAULT_TIMEOUT_HOURS,
            "role_id": 0,
            "updated_at": "",
            "updated_by_email": "",
        }
    return {
        "guild_id": int(row["guild_id"] or safe_guild_id),
        "enabled": 1 if int(row["enabled"] or 0) > 0 else 0,
        "min_account_age_hours": clamp_honeypot_join_account_age_hours(row["min_account_age_hours"]),
        "action": normalize_honeypot_action(row["action"]),
        "delete_message_days": clamp_honeypot_delete_message_days(row["delete_message_days"]),
        "timeout_hours": clamp_honeypot_timeout_hours(row["timeout_hours"]),
        "role_id": int(row["role_id"] or 0),
        "updated_at": str(row["updated_at"] or ""),
        "updated_by_email": str(row["updated_by_email"] or ""),
    }


def save_honeypot_join_guard_settings(guild_id: int | None, payload: dict, actor_email: str = ""):
    safe_guild_id = normalize_target_guild_id(guild_id)
    current = load_honeypot_join_guard_settings(safe_guild_id)
    source = payload or {}
    action = normalize_honeypot_action(source.get("action", current.get("action")))
    role_id = parse_int_setting(source.get("role_id", current.get("role_id", 0)), 0, minimum=0)
    if action == HONEYPOT_ACTION_ROLE and role_id <= 0:
        raise ValueError("A role join guard requires a role.")
    enabled = 1 if str(source.get("enabled", current.get("enabled", 0))).strip().lower() not in {"0", "false", "no", "off"} else 0
    min_account_age_hours = clamp_honeypot_join_account_age_hours(
        source.get("min_account_age_hours", current.get("min_account_age_hours", HONEYPOT_DEFAULT_JOIN_ACCOUNT_AGE_HOURS))
    )
    delete_message_days = clamp_honeypot_delete_message_days(
        source.get("delete_message_days", current.get("delete_message_days", HONEYPOT_DEFAULT_DELETE_MESSAGE_DAYS))
    )
    timeout_hours = clamp_honeypot_timeout_hours(
        source.get("timeout_hours", current.get("timeout_hours", HONEYPOT_DEFAULT_TIMEOUT_HOURS))
    )
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute(
            """
            INSERT INTO honeypot_join_guard_settings (
                guild_id, enabled, min_account_age_hours, action, delete_message_days,
                timeout_hours, role_id, updated_at, updated_by_email
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(guild_id) DO UPDATE SET
                enabled=excluded.enabled,
                min_account_age_hours=excluded.min_account_age_hours,
                action=excluded.action,
                delete_message_days=excluded.delete_message_days,
                timeout_hours=excluded.timeout_hours,
                role_id=excluded.role_id,
                updated_at=excluded.updated_at,
                updated_by_email=excluded.updated_by_email
            """,
            (
                safe_guild_id,
                enabled,
                min_account_age_hours,
                action,
                delete_message_days,
                timeout_hours,
                role_id,
                now_iso,
                actor_email or "unknown",
            ),
        )
    return load_honeypot_join_guard_settings(safe_guild_id)


def build_honeypot_web_payload(guild_id: int):
    safe_guild_id = normalize_target_guild_id(guild_id)
    return {
        "ok": True,
        "guild_id": safe_guild_id,
        "entries": load_honeypot_entries(safe_guild_id),
        "logging_settings": load_honeypot_logging_settings(safe_guild_id),
        "join_guard": load_honeypot_join_guard_settings(safe_guild_id),
    }


def run_web_get_honeypot(guild_id: int):
    try:
        return build_honeypot_web_payload(guild_id)
    except Exception:
        logger.exception("Failed to build honeypot payload for web admin")
        return {"ok": False, "error": "Unexpected error while loading honeypot settings."}


def get_irc_bridge_service(bot=None) -> IRCBridgeService | None:
    global irc_bridge_service
    if irc_bridge_service is None:
        irc_bridge_service = IRCBridgeService(bot, DB_FILE, db_lock)
    elif bot is not None:
        irc_bridge_service._bot = bot
    return irc_bridge_service


def get_auto_translate_channel_store() -> AutoTranslateChannelStore | None:
    """Return the global auto-translate channel store, initializing it if necessary."""
    global auto_translate_channel_store
    if auto_translate_channel_store is None:
        auto_translate_channel_store = AutoTranslateChannelStore(DB_FILE, db_lock)
    return auto_translate_channel_store


def run_web_get_translate_channels(guild_id: int):
    """Return auto-translate channel mappings for the web admin panel."""
    try:
        store = get_auto_translate_channel_store()
        mappings = store.list_for_guild(int(guild_id))
        entries = [
            {
                "source_channel_id": int(m.get("source_channel_id") or 0),
                "target_channel_id": int(m.get("target_channel_id") or 0),
                "source_language": str(m.get("source_language") or "auto"),
                "target_language": str(m.get("target_language") or "en"),
                "enabled": int(m.get("enabled") or 0),
            }
            for m in mappings
        ]
        return {"ok": True, "guild_id": int(guild_id), "entries": entries}
    except Exception:
        logger.exception("Failed to load translate channel mappings for web admin")
        return {"ok": False, "error": "Unexpected error while loading auto-translate settings."}


def run_web_get_irc_bridges(guild_id: int):
    """Return IRC bridge mappings for the web admin panel."""
    try:
        service = get_irc_bridge_service()
        if service is None:
            return {"ok": False, "error": "IRC bridge service is not initialized."}
        store = service._store
        rows = store.list_channel_mappings(int(guild_id))
        entries = [
            {
                "id": int(r.get("id") or 0),
                "server_id": int(r.get("server_id") or 0),
                "irc_channel": str(r.get("irc_channel") or ""),
                "discord_channel_id": int(r.get("discord_channel_id") or 0),
                "enabled": int(r.get("enabled") or 0),
            }
            for r in rows
        ]
        servers = store.list_servers(int(guild_id))
        return {"ok": True, "guild_id": int(guild_id), "entries": entries, "servers": servers}
    except Exception:
        logger.exception("Failed to load IRC bridge mappings for web admin")
        return {"ok": False, "error": "Unexpected error while loading IRC bridge settings."}


def run_web_manage_irc_bridges(payload: dict, actor_email: str, guild_id: int):
    """Handle IRC bridge server and channel mapping management for the web admin."""
    if not isinstance(payload, dict):
        return {"ok": False, "error": "Invalid IRC bridge payload."}
    service = get_irc_bridge_service()
    if service is None:
        return {"ok": False, "error": "IRC bridge service is not initialized."}
    store = service._store
    action = str(payload.get("action") or "").strip()
    safe_guild_id = int(guild_id)
    try:
        if action in ("create_server", "update_server"):
            server_id = int(payload.get("id") or 0)
            name = str(payload.get("server_name") or "").strip()
            host = str(payload.get("host") or "").strip()
            port = int(payload.get("port") or 6667)
            use_tls = int(payload.get("use_tls", "0")) > 0
            nickname = str(payload.get("nickname") or "").strip()
            password = str(payload.get("password") or "")
            if server_id <= 0:
                server = IRCServerConfig(name=name, host=host, port=port, use_tls=use_tls, nickname=nickname, password=password)
                created = store.create_server(server)
                return {"ok": True, "message": f"Server added: {created.name}", "servers": store.list_servers(safe_guild_id)}
            updated = store.update_server(
                server_id,
                name=name,
                host=host,
                port=port,
                use_tls=int(use_tls),
                nickname=nickname,
                password=password,
            )
            if not updated:
                return {"ok": False, "error": "No matching IRC server found."}
            return {"ok": True, "message": f"Server updated: {updated.get('name')}", "servers": store.list_servers(safe_guild_id)}
        if action == "delete_server":
            server_id = int(payload.get("id") or 0)
            if server_id <= 0:
                return {"ok": False, "error": "Missing server id."}
            removed = store.delete_server(server_id)
            if not removed:
                return {"ok": False, "error": "No matching IRC server found."}
            return {"ok": True, "message": "IRC server removed.", "servers": store.list_servers(safe_guild_id)}
        if action == "toggle_server":
            server_id = int(payload.get("id") or 0)
            if server_id <= 0:
                return {"ok": False, "error": "Missing server id."}
            current = store.get_server(server_id)
            if not current:
                return {"ok": False, "error": "No matching IRC server found."}
            updated = store.update_server(server_id, enabled=1 - int(current.get("enabled") or 0))
            state = "enabled" if updated.get("enabled") else "disabled"
            return {"ok": True, "message": f"IRC server {state}.", "servers": store.list_servers(safe_guild_id)}
        if action in ("create_entry", "update_entry"):
            mapping_id = int(payload.get("id") or 0)
            server_id = int(payload.get("server_id") or 0)
            irc_channel = str(payload.get("irc_channel") or "").strip()
            discord_channel_id = int(payload.get("discord_channel_id") or 0)
            enabled = int(payload.get("enabled", "1")) > 0
            if server_id <= 0 or not irc_channel or discord_channel_id <= 0:
                return {"ok": False, "error": "Server, IRC channel, and Discord channel are required."}
            mapping = IRCChannelMapping(
                id=mapping_id if mapping_id > 0 else None,
                server_id=server_id,
                guild_id=safe_guild_id,
                irc_channel=irc_channel,
                discord_channel_id=discord_channel_id,
                enabled=enabled,
            )
            store.upsert_mapping(mapping)
            return {
                "ok": True,
                "message": f"IRC bridge saved: {irc_channel} → <#{discord_channel_id}>",
                "entries": [
                    {
                        "id": int(r.get("id") or 0),
                        "server_id": int(r.get("server_id") or 0),
                        "irc_channel": str(r.get("irc_channel") or ""),
                        "discord_channel_id": int(r.get("discord_channel_id") or 0),
                        "enabled": int(r.get("enabled") or 0),
                    }
                    for r in store.list_channel_mappings(safe_guild_id)
                ],
            }
        if action == "delete_entry":
            mapping_id = int(payload.get("id") or 0)
            if mapping_id <= 0:
                return {"ok": False, "error": "Missing mapping id."}
            removed = store.delete_mapping(mapping_id)
            if not removed:
                return {"ok": False, "error": "No matching IRC bridge mapping found."}
            return {
                "ok": True,
                "message": "IRC bridge mapping removed.",
                "entries": [
                    {
                        "id": int(r.get("id") or 0),
                        "server_id": int(r.get("server_id") or 0),
                        "irc_channel": str(r.get("irc_channel") or ""),
                        "discord_channel_id": int(r.get("discord_channel_id") or 0),
                        "enabled": int(r.get("enabled") or 0),
                    }
                    for r in store.list_channel_mappings(safe_guild_id)
                ],
            }
        if action == "toggle_enabled":
            mapping_id = int(payload.get("id") or 0)
            new_enabled = int(payload.get("enabled", "1")) > 0
            if mapping_id <= 0:
                return {"ok": False, "error": "Missing mapping id."}
            updated = store.update_channel_mapping(mapping_id, enabled=new_enabled)
            if not updated:
                return {"ok": False, "error": "No matching IRC bridge mapping found."}
            return {
                "ok": True,
                "message": f"IRC bridge {'enabled' if new_enabled else 'disabled'}.",
                "entries": [
                    {
                        "id": int(r.get("id") or 0),
                        "server_id": int(r.get("server_id") or 0),
                        "irc_channel": str(r.get("irc_channel") or ""),
                        "discord_channel_id": int(r.get("discord_channel_id") or 0),
                        "enabled": int(r.get("enabled") or 0),
                    }
                    for r in store.list_channel_mappings(safe_guild_id)
                ],
            }
        return {"ok": False, "error": f"Unknown action: {action}"}
    except Exception:
        logger.exception("Failed to manage IRC bridge for guild %s", safe_guild_id)
        return {"ok": False, "error": "Unexpected error while updating IRC bridge settings."}


def run_web_manage_translate_channels(payload: dict, actor_email: str, guild_id: int):
    """Handle create/update/delete/toggle for auto-translate channel mappings."""
    if not isinstance(payload, dict):
        return {"ok": False, "error": "Invalid translate channels payload."}
    store = get_auto_translate_channel_store()
    action = str(payload.get("action") or "").strip()
    safe_guild_id = int(guild_id)
    try:
        if action in ("create_entry", "update_entry"):
            source_id = int(payload.get("source_channel_id") or 0)
            target_id = int(payload.get("target_channel_id") or 0)
            if source_id <= 0 or target_id <= 0:
                return {"ok": False, "error": "Both source and target channels must be selected."}
            if source_id == target_id:
                return {"ok": False, "error": "Source and target channels must differ."}
            target_lang = str(payload.get("target_language") or "en").strip().lower() or "en"
            source_lang = str(payload.get("source_language") or "auto").strip().lower() or "auto"
            enabled = int(payload.get("enabled", "1")) > 0
            store.upsert(safe_guild_id, source_id, target_id,
                         target_language=target_lang, source_language=source_lang, enabled=enabled)
            return {"ok": True, "message": f"Mapping saved: <#{source_id}> → <#{target_id}> ({source_lang}→{target_lang})",
                    "entries": [dict(e) for e in store.list_for_guild(safe_guild_id)]}
        elif action == "delete_entry":
            source_id = int(payload.get("source_channel_id") or 0)
            target_id = int(payload.get("target_channel_id") or 0)
            target_lang = str(payload.get("target_language") or "").strip().lower() or "en"
            removed = store.delete(safe_guild_id, source_id, target_id, target_lang)
            if not removed:
                return {"ok": False, "error": "No matching mapping found to delete."}
            return {"ok": True, "message": f"Mapping removed: <#{source_id}> → <#{target_id}> ({target_lang})",
                    "entries": [dict(e) for e in store.list_for_guild(safe_guild_id)]}
        elif action == "toggle_enabled":
            source_id = int(payload.get("source_channel_id") or 0)
            target_id = int(payload.get("target_channel_id") or 0)
            target_lang = str(payload.get("target_language") or "").strip().lower() or "en"
            new_enabled = int(payload.get("enabled", "1")) > 0
            updated = store.set_enabled(safe_guild_id, source_id, target_id, target_lang, new_enabled)
            if not updated:
                return {"ok": False, "error": "No matching mapping found to toggle."}
            return {"ok": True, "message": f"Mapping {'enabled' if new_enabled else 'disabled'}: <#{source_id}> → <#{target_id}> ({target_lang})",
                    "entries": [dict(e) for e in store.list_for_guild(safe_guild_id)]}
        else:
            return {"ok": False, "error": f"Unknown action: {action}"}
    except Exception:
        logger.exception("Failed to manage translate channel mappings for guild %s", safe_guild_id)
        return {"ok": False, "error": "Unexpected error while updating auto-translate settings."}


def run_web_manage_honeypot(payload: dict, actor_email: str, guild_id: int):
    if not isinstance(payload, dict):
        return {"ok": False, "error": "Invalid honeypot payload."}
    safe_guild_id = normalize_target_guild_id(guild_id)
    action = str(payload.get("action") or "").strip()
    try:
        if action == "create_entry":
            entry = save_honeypot_entry(
                safe_guild_id,
                {
                    "channel_id": payload.get("channel_id"),
                    "action": payload.get("honeypot_action"),
                    "delete_message_days": payload.get("delete_message_days"),
                    "timeout_hours": payload.get("timeout_hours"),
                    "role_id": payload.get("role_id"),
                    "enabled": payload.get("enabled", "1"),
                },
                actor_email=actor_email,
            )
            response = build_honeypot_web_payload(safe_guild_id)
            response["message"] = f"Honeypot created for channel {entry['channel_id']}."
            return response
        if action == "update_entry":
            entry = save_honeypot_entry(
                safe_guild_id,
                {
                    "channel_id": payload.get("channel_id"),
                    "action": payload.get("honeypot_action"),
                    "delete_message_days": payload.get("delete_message_days"),
                    "timeout_hours": payload.get("timeout_hours"),
                    "role_id": payload.get("role_id"),
                    "enabled": payload.get("enabled", "1"),
                },
                actor_email=actor_email,
            )
            response = build_honeypot_web_payload(safe_guild_id)
            response["message"] = f"Honeypot updated for channel {entry['channel_id']}."
            return response
        if action == "delete_entry":
            deleted = delete_honeypot_entry(safe_guild_id, payload.get("channel_id"))
            response = build_honeypot_web_payload(safe_guild_id)
            response["message"] = "Honeypot deleted." if deleted > 0 else "No honeypot matched that channel."
            return response
        if action == "delete_all":
            if str(payload.get("confirm") or "").strip().lower() not in {"yes", "true", "1", "confirm"}:
                return {"ok": False, "error": "Delete-all requires confirmation."}
            deleted = delete_all_honeypot_entries(safe_guild_id)
            response = build_honeypot_web_payload(safe_guild_id)
            response["message"] = f"Deleted {deleted} honeypot(s)."
            return response
        if action == "save_logging":
            save_honeypot_logging_settings(
                safe_guild_id,
                channel_id=payload.get("log_channel_id"),
                role_id=payload.get("log_role_id"),
                actor_email=actor_email,
            )
            response = build_honeypot_web_payload(safe_guild_id)
            response["message"] = "Honeypot logging settings updated."
            return response
        if action == "save_join_guard":
            save_honeypot_join_guard_settings(
                safe_guild_id,
                {
                    "enabled": payload.get("join_guard_enabled", "0"),
                    "min_account_age_hours": payload.get("join_guard_min_account_age_hours"),
                    "action": payload.get("join_guard_action"),
                    "delete_message_days": payload.get("join_guard_delete_message_days"),
                    "timeout_hours": payload.get("join_guard_timeout_hours"),
                    "role_id": payload.get("join_guard_role_id"),
                },
                actor_email=actor_email,
            )
            response = build_honeypot_web_payload(safe_guild_id)
            response["message"] = "Join guard settings updated."
            return response
        if action == "disable_join_guard":
            save_honeypot_join_guard_settings(
                safe_guild_id,
                {"enabled": "0"},
                actor_email=actor_email,
            )
            response = build_honeypot_web_payload(safe_guild_id)
            response["message"] = "Join guard disabled."
            return response
        return {"ok": False, "error": "Unknown honeypot action."}
    except ValueError as exc:
        return {"ok": False, "error": str(exc)}
    except Exception:
        logger.exception("Failed to manage honeypot settings from web admin")
        return {"ok": False, "error": "Failed to update honeypot settings."}


def build_reddit_feeds_web_payload(guild_id: int):
    return get_feed_web_callbacks().build_reddit_feeds_web_payload(guild_id)


def run_web_get_reddit_feeds(guild_id: int):
    return get_feed_web_callbacks().run_web_get_reddit_feeds(guild_id)


def run_web_manage_reddit_feeds(payload: dict, actor_email: str, guild_id: int, actor_display_name: str = ""):
    return get_feed_web_callbacks().run_web_manage_reddit_feeds(payload, actor_email, guild_id, actor_display_name)


def build_reddit_auto_responds_web_payload(guild_id: int):
    return get_feed_web_callbacks().build_reddit_auto_responds_web_payload(guild_id)


def run_web_get_reddit_auto_responds(guild_id: int):
    return get_feed_web_callbacks().run_web_get_reddit_auto_responds(guild_id)


def run_web_manage_reddit_auto_responds(payload: dict, actor_email: str, guild_id: int):
    return get_feed_web_callbacks().run_web_manage_reddit_auto_responds(payload, actor_email, guild_id)


def build_actions_web_payload(guild_id: int):
    return {
        "ok": True,
        "actions": list_recent_actions(guild_id, limit=200),
    }


def run_web_get_actions(guild_id: int):
    try:
        return build_actions_web_payload(guild_id)
    except Exception:
        logger.exception("Failed to build actions payload for web admin")
        return {"ok": False, "error": "Unexpected error while loading actions."}


def build_youtube_subscriptions_web_payload(guild_id: int):
    return get_feed_web_callbacks().build_youtube_subscriptions_web_payload(guild_id)


def run_web_get_youtube_subscriptions(guild_id: int):
    return get_feed_web_callbacks().run_web_get_youtube_subscriptions(guild_id)


def run_web_manage_youtube_subscriptions(payload: dict, actor_email: str, guild_id: int):
    return get_feed_web_callbacks().run_web_manage_youtube_subscriptions(payload, actor_email, guild_id)


def build_linkedin_subscriptions_web_payload(guild_id: int):
    return get_feed_web_callbacks().build_linkedin_subscriptions_web_payload(guild_id)


def run_web_get_linkedin_subscriptions(guild_id: int):
    return get_feed_web_callbacks().run_web_get_linkedin_subscriptions(guild_id)


def run_web_manage_linkedin_subscriptions(payload: dict, actor_email: str, guild_id: int):
    return get_feed_web_callbacks().run_web_manage_linkedin_subscriptions(payload, actor_email, guild_id)


def build_beta_program_subscriptions_web_payload(guild_id: int):
    return get_feed_web_callbacks().build_beta_program_subscriptions_web_payload(guild_id)


def run_web_get_beta_program_subscriptions(guild_id: int):
    return get_feed_web_callbacks().run_web_get_beta_program_subscriptions(guild_id)


def run_web_manage_beta_program_subscriptions(payload: dict, actor_email: str, guild_id: int):
    return get_feed_web_callbacks().run_web_manage_beta_program_subscriptions(payload, actor_email, guild_id)


def run_web_get_role_access_mappings(guild_id: int):
    return get_role_access_web_callbacks().run_web_get_role_access_mappings(guild_id)


def run_web_manage_role_access_mappings(payload: dict, actor_email: str, guild_id: int):
    return get_role_access_web_callbacks().run_web_manage_role_access_mappings(payload, actor_email, guild_id)


def run_web_get_tag_responses(guild_id: int | str | None = None):
    try:
        mapping = get_tag_responses(guild_id)
    except Exception:
        logger.exception("Failed loading tag responses for web admin")
        return {"ok": False, "error": "Unexpected error while loading tag responses."}
    return {"ok": True, "mapping": mapping}


def run_web_save_tag_responses(mapping: dict, actor_email: str, guild_id: int | str | None = None):
    if not isinstance(mapping, dict):
        return {"ok": False, "error": "Tag responses payload must be a JSON object."}

    normalized = {}
    for raw_tag, raw_response in mapping.items():
        if not isinstance(raw_tag, str) or not isinstance(raw_response, str):
            return {"ok": False, "error": "All tag keys and values must be strings."}
        tag = normalize_tag(raw_tag)
        if not tag:
            continue
        normalized[tag] = raw_response

    try:
        safe_guild_id = normalize_target_guild_id(guild_id)
        save_tag_responses(normalized, guild_id=safe_guild_id)
    except Exception:
        logger.exception("Failed saving tag responses from web admin")
        return {"ok": False, "error": "Unexpected error while saving tag responses."}

    logger.info(
        "Tag responses updated via web admin (%s entries, guild=%s)",
        len(normalized),
        safe_guild_id,
    )
    return {"ok": True, "mapping": normalized, "message": "Tag responses updated."}


def build_guild_settings_web_payload(guild_id: int | str | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    settings = load_guild_settings(safe_guild_id)
    effective_discourse_settings = resolve_discourse_forum_settings(safe_guild_id)
    welcome_image_filename = str(settings.get("welcome_image_filename") or "")
    welcome_image_media_type = str(settings.get("welcome_image_media_type") or "")
    welcome_image_size_bytes = int(settings.get("welcome_image_size_bytes") or 0)
    welcome_image_width = int(settings.get("welcome_image_width") or 0)
    welcome_image_height = int(settings.get("welcome_image_height") or 0)
    welcome_image_base64 = str(settings.get("welcome_image_base64") or "").strip()
    if welcome_image_base64 and (welcome_image_size_bytes <= 0 or welcome_image_width <= 0 or welcome_image_height <= 0):
        try:
            derived_metadata = detect_image_metadata(base64.b64decode(welcome_image_base64))
        except Exception:
            derived_metadata = None
        if derived_metadata:
            welcome_image_media_type = welcome_image_media_type or str(derived_metadata.get("media_type") or "")
            welcome_image_size_bytes = max(welcome_image_size_bytes, int(derived_metadata.get("size_bytes") or 0))
            welcome_image_width = max(welcome_image_width, int(derived_metadata.get("width") or 0))
            welcome_image_height = max(welcome_image_height, int(derived_metadata.get("height") or 0))
    return {
        "ok": True,
        "guild_id": safe_guild_id,
        "settings": {
            "bot_log_channel_id": int(settings.get("bot_log_channel_id") or 0),
            "mod_log_channel_id": int(settings.get("mod_log_channel_id") or 0),
            "firmware_notify_channel_id": int(settings.get("firmware_notify_channel_id") or 0),
            "hi_channel_id": int(settings.get("hi_channel_id") or 0),
            "hi_channel_text": str(settings.get("hi_channel_text") or "Hi :)"),
            "firmware_monitor_enabled": int(settings.get("firmware_monitor_enabled", -1)),
            "reddit_feed_notify_enabled": int(settings.get("reddit_feed_notify_enabled", -1)),
            "youtube_notify_enabled": int(settings.get("youtube_notify_enabled", -1)),
            "linkedin_notify_enabled": int(settings.get("linkedin_notify_enabled", -1)),
            "beta_program_notify_enabled": int(settings.get("beta_program_notify_enabled", -1)),
            "forum_announcements_enabled": int(settings.get("forum_announcements_enabled", -1)),
            "forum_announcements_channel_id": int(settings.get("forum_announcements_channel_id", 0)),
            "discourse_enabled": int(settings.get("discourse_enabled", -1)),
            "discourse_base_url": str(settings.get("discourse_base_url") or ""),
            "discourse_api_username": str(settings.get("discourse_api_username") or ""),
            "discourse_profile_name": str(settings.get("discourse_profile_name") or ""),
            "discourse_request_timeout_seconds": int(settings.get("discourse_request_timeout_seconds") or 15),
            "discourse_features_json": str(settings.get("discourse_features_json") or ""),
            "discourse_api_key_configured": 1 if str(settings.get("discourse_api_key") or "").strip() else 0,
            "access_role_id": int(settings.get("access_role_id") or 0),
            "welcome_channel_id": int(settings.get("welcome_channel_id") or 0),
            "welcome_dm_enabled": 1 if int(settings.get("welcome_dm_enabled") or 0) > 0 else 0,
            "welcome_channel_image_enabled": 1 if int(settings.get("welcome_channel_image_enabled") or 0) > 0 else 0,
            "welcome_dm_image_enabled": 1 if int(settings.get("welcome_dm_image_enabled") or 0) > 0 else 0,
            "welcome_channel_message": str(settings.get("welcome_channel_message") or ""),
            "welcome_channel_messages": str(settings.get("welcome_channel_messages") or ""),
            "welcome_dm_message": str(settings.get("welcome_dm_message") or ""),
            "welcome_image_filename": welcome_image_filename,
            "welcome_image_media_type": welcome_image_media_type,
            "welcome_image_size_bytes": welcome_image_size_bytes,
            "welcome_image_width": welcome_image_width,
            "welcome_image_height": welcome_image_height,
            "welcome_image_configured": bool(welcome_image_base64),
        },
        "effective": {
            "bot_log_channel_id": get_effective_guild_setting(safe_guild_id, "bot_log_channel_id", BOT_LOG_CHANNEL_ID),
            "mod_log_channel_id": get_effective_guild_setting(safe_guild_id, "mod_log_channel_id", MOD_LOG_CHANNEL_ID),
            "firmware_notify_channel_id": get_effective_guild_setting(
                safe_guild_id,
                "firmware_notify_channel_id",
                FIRMWARE_NOTIFY_CHANNEL_ID,
            ),
            "hi_channel_id": get_effective_guild_setting(safe_guild_id, "hi_channel_id", 0),
            "hi_channel_text": str(settings.get("hi_channel_text") or "Hi :)"),
            "firmware_monitor_enabled": 1 if get_effective_guild_feature_enabled(
                safe_guild_id,
                "firmware_monitor_enabled",
                FIRMWARE_MONITOR_ENABLED,
            ) else 0,
            "reddit_feed_notify_enabled": 1 if get_effective_guild_feature_enabled(
                safe_guild_id,
                "reddit_feed_notify_enabled",
                REDDIT_FEED_NOTIFY_ENABLED,
            ) else 0,
            "youtube_notify_enabled": 1 if get_effective_guild_feature_enabled(
                safe_guild_id,
                "youtube_notify_enabled",
                YOUTUBE_NOTIFY_ENABLED,
            ) else 0,
            "linkedin_notify_enabled": 1 if get_effective_guild_feature_enabled(
                safe_guild_id,
                "linkedin_notify_enabled",
                LINKEDIN_NOTIFY_ENABLED,
            ) else 0,
            "beta_program_notify_enabled": 1 if get_effective_guild_feature_enabled(
                safe_guild_id,
                "beta_program_notify_enabled",
                BETA_PROGRAM_NOTIFY_ENABLED,
            ) else 0,
            "forum_announcements_enabled": 1 if get_effective_guild_feature_enabled(
                safe_guild_id,
                "forum_announcements_enabled",
                False,
            ) else 0,
            "forum_announcements_channel_id": get_effective_guild_setting(
                safe_guild_id,
                "forum_announcements_channel_id",
                0,
            ),
            "discourse_enabled": int(effective_discourse_settings.get("enabled", 0)),
            "discourse_base_url": str(effective_discourse_settings.get("base_url") or ""),
            "discourse_api_username": str(effective_discourse_settings.get("api_username") or ""),
            "discourse_profile_name": str(effective_discourse_settings.get("profile_name") or ""),
            "discourse_request_timeout_seconds": int(effective_discourse_settings.get("timeout_seconds") or 15),
            "discourse_features_json": str(effective_discourse_settings.get("features_json") or ""),
            "discourse_api_key_configured": 1 if str(effective_discourse_settings.get("api_key") or "").strip() else 0,
            "access_role_id": get_effective_guild_setting(safe_guild_id, "access_role_id", 0),
            "welcome_channel_id": get_effective_guild_setting(safe_guild_id, "welcome_channel_id", 0),
            "welcome_dm_enabled": 1 if int(settings.get("welcome_dm_enabled") or 0) > 0 else 0,
            "welcome_channel_image_enabled": 1 if int(settings.get("welcome_channel_image_enabled") or 0) > 0 else 0,
            "welcome_dm_image_enabled": 1 if int(settings.get("welcome_dm_image_enabled") or 0) > 0 else 0,
            "welcome_channel_message": str(settings.get("welcome_channel_message") or ""),
            "welcome_channel_messages": str(settings.get("welcome_channel_messages") or ""),
            "welcome_dm_message": str(settings.get("welcome_dm_message") or ""),
            "welcome_image_filename": welcome_image_filename,
            "welcome_image_media_type": welcome_image_media_type,
            "welcome_image_size_bytes": welcome_image_size_bytes,
            "welcome_image_width": welcome_image_width,
            "welcome_image_height": welcome_image_height,
            "welcome_image_configured": bool(welcome_image_base64),
        },
        "updated_at": str(settings.get("updated_at") or ""),
        "updated_by_email": str(settings.get("updated_by_email") or ""),
    }


def run_web_get_guild_settings(guild_id: int | str | None = None):
    try:
        return build_guild_settings_web_payload(guild_id)
    except Exception:
        logger.exception("Failed loading guild settings for web admin")
        return {"ok": False, "error": "Unexpected error while loading guild settings."}


def run_web_save_guild_settings(payload: dict, actor_email: str, guild_id: int | str | None = None):
    if not isinstance(payload, dict):
        return {"ok": False, "error": "Guild settings payload must be an object."}
    try:
        safe_guild_id = normalize_target_guild_id(guild_id)
        save_guild_settings(safe_guild_id, payload, actor_email=actor_email)
        schedule_firmware_monitor_restart()
        schedule_reddit_feed_monitor_restart()
        schedule_youtube_monitor_restart()
        schedule_linkedin_monitor_restart()
        schedule_beta_program_monitor_restart()
        schedule_forum_announcement_monitor_restart()
        schedule_forum_tag_monitor_restart()
        return {
            **build_guild_settings_web_payload(safe_guild_id),
            "message": "Guild settings updated.",
        }
    except Exception:
        logger.exception("Failed saving guild settings from web admin")
        return {"ok": False, "error": "Unexpected error while saving guild settings."}


def validate_moderation_target(actor: discord.Member, target: discord.Member, bot_member: discord.Member):
    if target.id == actor.id:
        return False, "❌ You cannot moderate yourself."
    if target.id == actor.guild.owner_id:
        return False, "❌ You cannot moderate the server owner."
    if target.id == bot_member.id:
        return False, "❌ You cannot moderate the bot."
    if actor.id != actor.guild.owner_id and actor.top_role <= target.top_role:
        return False, "❌ You can only moderate members below your top role."
    if bot_member.top_role <= target.top_role:
        return False, "❌ I can only moderate members below my top role."
    return True, None


def validate_manageable_role(actor: discord.Member, role: discord.Role, bot_member: discord.Member):
    if role == actor.guild.default_role:
        return False, "❌ You cannot manage the @everyone role."
    if role.managed:
        return (
            False,
            "❌ That role is managed by an integration and cannot be changed here.",
        )
    if actor.id != actor.guild.owner_id and actor.top_role <= role:
        return False, "❌ You can only manage roles below your top role."
    if bot_member.top_role <= role:
        return False, "❌ I can only manage roles below my top role."
    return True, None


def validate_web_moderation_target(target: discord.Member, bot_member: discord.Member):
    if target.id == target.guild.owner_id:
        return False, "❌ You cannot moderate the server owner."
    if target.id == bot_member.id:
        return False, "❌ You cannot moderate the bot."
    if bot_member.top_role <= target.top_role:
        return False, "❌ I can only moderate members below my top role."
    return True, None


def validate_web_manageable_role(role: discord.Role, bot_member: discord.Member):
    if role == bot_member.guild.default_role:
        return False, "❌ You cannot manage the @everyone role."
    if role.managed:
        return False, "❌ That role is managed by an integration and cannot be changed here."
    if bot_member.top_role <= role:
        return False, "❌ I can only manage roles below my top role."
    return True, None


def resolve_discourse_forum_settings(guild_id: int | str | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    settings = load_guild_settings(safe_guild_id)
    enabled_override = normalize_discourse_override(settings.get("discourse_enabled", -1))
    configured_base_url = str(settings.get("discourse_base_url") or "").strip()
    configured_api_key = str(settings.get("discourse_api_key") or "").strip()
    configured_api_username = str(settings.get("discourse_api_username") or "").strip()
    configured_profile_name = str(settings.get("discourse_profile_name") or "").strip()
    configured_timeout = parse_int_setting(settings.get("discourse_request_timeout_seconds"), 15, minimum=3)
    configured_features_json = str(settings.get("discourse_features_json") or "").strip()

    features = parse_discourse_features(configured_features_json or DISCOURSE_DEFAULT_FEATURES)
    base_url = configured_base_url or FORUM_BASE_URL
    api_key = configured_api_key or FORUM_API_KEY
    api_username = configured_api_username or FORUM_API_USERNAME
    profile_name = configured_profile_name or api_username
    timeout_seconds = configured_timeout or FORUM_REQUEST_TIMEOUT_SECONDS
    enabled = enabled_override != 0 and bool(str(base_url or "").strip())

    return {
        "guild_id": safe_guild_id,
        "enabled": 1 if enabled else 0,
        "base_url": base_url,
        "api_key": api_key,
        "api_username": api_username,
        "profile_name": profile_name,
        "timeout_seconds": timeout_seconds,
        "features": features,
        "features_json": json.dumps(features, ensure_ascii=True, separators=(",", ":")),
    }


def parse_role_color(value: str | None):
    if value is None:
        return None, None

    cleaned = value.strip()
    if not cleaned:
        return None, "❌ Color cannot be blank."

    if cleaned.lower() in {"none", "default", "reset"}:
        return discord.Color.default(), None

    if cleaned.startswith("#"):
        cleaned = cleaned[1:]
    if cleaned.lower().startswith("0x"):
        cleaned = cleaned[2:]

    if not HEX_COLOR_PATTERN.fullmatch(cleaned):
        return None, "❌ Invalid color. Use hex like `#1ABC9C`, `1ABC9C`, or `none`."

    return discord.Color(int(cleaned, 16)), None


def normalize_member_lookup_name(value: str):
    if not value:
        return None
    normalized = re.sub(r"\s+", " ", value.strip().lstrip("@")).casefold()
    return normalized or None


def parse_member_names_from_csv_bytes(data: bytes, filename: str = ""):
    from app.csv_utils import parse_spreadsheet_cells
    return parse_spreadsheet_cells(data, filename)


def build_member_name_lookup(guild: discord.Guild):
    lookup = {}
    for member in guild.members:
        candidates = {
            member.name,
            member.display_name,
            member.global_name,
            str(member),
        }
        if member.discriminator and member.discriminator != "0":
            candidates.add(f"{member.name}#{member.discriminator}")

        for candidate in candidates:
            key = normalize_member_lookup_name(candidate)
            if not key:
                continue
            lookup.setdefault(key, []).append(member)
    return lookup


def unique_member_names(values: list[str]):
    seen = set()
    unique = []
    for value in values:
        key = normalize_member_lookup_name(value)
        if not key or key in seen:
            continue
        seen.add(key)
        unique.append(value.strip())
    return unique


def parse_role_id_input(value: str):
    cleaned = (value or "").strip()
    if cleaned.startswith("<@&") and cleaned.endswith(">"):
        cleaned = cleaned[3:-1]
    try:
        role_id = int(cleaned)
    except (TypeError, ValueError):
        return None
    return role_id if role_id > 0 else None


def parse_user_id_input(value: str):
    cleaned = (value or "").strip()
    if cleaned.startswith("<@") and cleaned.endswith(">"):
        cleaned = cleaned[2:-1]
        if cleaned.startswith("!"):
            cleaned = cleaned[1:]
    try:
        user_id = int(cleaned)
    except (TypeError, ValueError):
        return None
    return user_id if user_id > 0 else None


def format_bulk_assignment_preview(title: str, values: list[str], limit: int = 20):
    if not values:
        return None
    preview = ", ".join(f"`{clip_text(value, 40)}`" for value in values[:limit])
    remaining = len(values) - limit
    if remaining > 0:
        preview = f"{preview} ... (+{remaining} more)"
    return f"**{title}:** {preview}"


def build_bulk_assignment_summary_lines(source_name: str, role_mention: str, result: dict):
    summary_lines = [
        f"✅ Finished processing `{source_name}` for role {role_mention}.",
        f"- Unique names processed: `{result['unique_names_count']}`",
        f"- Matched members: `{result['matched_members_count']}`",
        f"- Assigned now: `{len(result['assigned'])}`",
        f"- Already had role: `{len(result['already_had_role'])}`",
        f"- Unmatched names: `{len(result['unmatched_names'])}`",
        f"- Ambiguous names: `{len(result['ambiguous_names'])}`",
        f"- Assignment failures: `{len(result['assignment_failures'])}`",
    ]
    for line in (
        format_bulk_assignment_preview("Unmatched", result["unmatched_names"]),
        format_bulk_assignment_preview("Ambiguous", result["ambiguous_names"]),
        format_bulk_assignment_preview("Failed", result["assignment_failures"]),
        format_bulk_assignment_preview("Duplicate member inputs", result["duplicate_member_inputs"]),
    ):
        if line:
            summary_lines.append(line)
    return summary_lines


def build_bulk_assignment_report_text(role: discord.Role, requested_by: str, source_name: str, result: dict):
    def section_block(title: str, values: list[str]):
        lines = [f"{title}: {len(values)}"]
        if values:
            lines.extend(f"- {value}" for value in values)
        return "\n".join(lines)

    return "\n\n".join(
        [
            f"Bulk CSV Role Assignment Report\n"
            f"Role: {role.name} ({role.id})\n"
            f"Requested by: {requested_by}\n"
            f"File: {source_name}\n"
            f"Timestamp: {discord.utils.utcnow().isoformat()}",
            section_block("Assigned", result["assigned"]),
            section_block("Already had role", result["already_had_role"]),
            section_block("Unmatched", result["unmatched_names"]),
            section_block("Ambiguous", result["ambiguous_names"]),
            section_block("Failed", result["assignment_failures"]),
            section_block("Duplicate member inputs", result["duplicate_member_inputs"]),
        ]
    )


async def process_bulk_role_assignment_payload(
    guild: discord.Guild,
    role: discord.Role,
    payload: bytes,
    requested_by: str,
    reason_actor: str,
    filename: str = "",
):
    raw_names = parse_member_names_from_csv_bytes(payload, filename)
    unique_names = unique_member_names(raw_names)
    if not unique_names:
        return None, "❌ The uploaded file did not contain any names."
    if len(unique_names) > CSV_ROLE_ASSIGN_MAX_NAMES:
        return (
            None,
            f"❌ Too many names. Limit is `{CSV_ROLE_ASSIGN_MAX_NAMES}` unique names per file.",
        )

    member_lookup = build_member_name_lookup(guild)
    matched_members = {}
    duplicate_member_inputs = []
    ambiguous_names = []
    unmatched_names = []
    for raw_name in unique_names:
        key = normalize_member_lookup_name(raw_name)
        matches = member_lookup.get(key, [])
        if len(matches) == 1:
            member = matches[0]
            if member.id in matched_members:
                duplicate_member_inputs.append(raw_name)
                continue
            matched_members[member.id] = (member, raw_name)
        elif len(matches) > 1:
            ambiguous_names.append(f"{raw_name} ({len(matches)} matches)")
        else:
            unmatched_names.append(raw_name)

    assigned = []
    already_had_role = []
    assignment_failures = []
    for member, matched_name in matched_members.values():
        if role in member.roles:
            already_had_role.append(f"{matched_name} ({member})")
            continue
        try:
            await member.add_roles(role, reason=reason_actor)
            assigned.append(f"{matched_name} ({member})")
        except discord.Forbidden:
            assignment_failures.append(f"{matched_name} (permission denied)")
        except discord.HTTPException:
            assignment_failures.append(f"{matched_name} (Discord API error)")

    result = {
        "unique_names_count": len(unique_names),
        "matched_members_count": len(matched_members),
        "assigned": assigned,
        "already_had_role": already_had_role,
        "unmatched_names": unmatched_names,
        "ambiguous_names": ambiguous_names,
        "assignment_failures": assignment_failures,
        "duplicate_member_inputs": duplicate_member_inputs,
    }
    logger.info(
        "CSV role assignment role=%s processed=%s assigned=%s already=%s unmatched=%s ambiguous=%s failed=%s",
        role.id,
        result["unique_names_count"],
        len(assigned),
        len(already_had_role),
        len(unmatched_names),
        len(ambiguous_names),
        len(assignment_failures),
    )
    return result, None


async def fetch_web_managed_guilds_async():
    guilds = []
    for guild in get_managed_guilds():
        icon_url = str(guild.icon.url) if guild.icon else ""
        guilds.append(
            {
                "id": str(guild.id),
                "name": guild.name,
                "icon_url": icon_url,
                "member_count": int(guild.member_count or len(guild.members) or 0),
                "is_primary": guild.id == GUILD_ID,
            }
        )
    return {"ok": True, "guilds": guilds, "primary_guild_id": str(GUILD_ID)}


def run_web_get_guilds():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}
    future = asyncio.run_coroutine_threadsafe(fetch_web_managed_guilds_async(), loop)
    try:
        return future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out fetching bot guild list."}
    except Exception:
        logger.exception("Unexpected failure while fetching bot guild list")
        return {"ok": False, "error": "Unexpected error while loading guild list."}


def run_web_get_health_status():
    try:
        loop = getattr(bot, "loop", None)
        loop_running = bool(loop is not None and loop.is_running())
    except Exception:
        loop_running = False
    try:
        closed = bool(bot.is_closed())
    except Exception:
        closed = True
    try:
        ready = bool(bot.is_ready())
    except Exception:
        ready = False
    current_user = getattr(bot, "user", None)
    managed_guild_count = 0
    if ready:
        try:
            managed_guild_count = len(get_managed_guilds())
        except Exception:
            managed_guild_count = 0
    latency_ms = None
    try:
        latency = float(getattr(bot, "latency", 0.0) or 0.0)
        if ready and latency >= 0.0:
            latency_ms = int(latency * 1000)
    except Exception:
        latency_ms = None
    return {
        "ok": True,
        "ready": bool(loop_running and not closed and current_user is not None and ready),
        "discord_logged_in": bool(current_user is not None),
        "discord_ready": ready,
        "discord_closed": closed,
        "loop_running": loop_running,
        "managed_guild_count": managed_guild_count,
        "latency_ms": latency_ms,
    }


def run_web_get_ticket_settings(guild_id: int | str | None = None):
    from app.tickets import load_ticket_role_map
    return {
        "ok": True,
        "guild_id": guild_id,
        "ticket_role_map": load_ticket_role_map(),
    }


def run_web_save_ticket_settings(payload: dict, actor_email: str, guild_id: int | str | None = None):
    from app.tickets import save_ticket_role_map
    if not isinstance(payload, dict):
        return {"ok": False, "error": "Payload must be an object."}
    try:
        save_ticket_role_map(payload.get("ticket_role_map") or {})
    except Exception:
        return {"ok": False, "error": "Failed to save ticket role map."}
    return run_web_get_ticket_settings(guild_id)


async def run_web_bulk_role_assignment_async(guild_id: int, role_input: str, payload: bytes, filename: str, actor_email: str):
    guild = bot.get_guild(normalize_target_guild_id(guild_id))
    if guild is None:
        return {"ok": False, "error": "Guild is not currently available to the bot."}
    audit_actor = build_web_actor_audit_label(actor_email)

    role_id = parse_role_id_input(role_input)
    if role_id is None:
        return {
            "ok": False,
            "error": "Role ID is invalid. Use a numeric role ID or role mention format.",
        }
    role = guild.get_role(role_id)
    if role is None:
        return {
            "ok": False,
            "error": f"Role `{role_id}` was not found in the configured guild.",
        }

    bot_user_id = bot.user.id if bot.user else None
    bot_member = guild.me or (guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        return {"ok": False, "error": "Could not resolve bot member in this guild."}
    if role == guild.default_role:
        return {"ok": False, "error": "The @everyone role cannot be assigned this way."}
    if role.managed:
        return {
            "ok": False,
            "error": "That role is managed by an integration and cannot be assigned manually.",
        }
    if bot_member.top_role <= role:
        return {
            "ok": False,
            "error": "I cannot assign that role because it is above my top role.",
        }

    result, error = await process_bulk_role_assignment_payload(
        guild=guild,
        role=role,
        payload=payload,
        requested_by=f"web_admin:{audit_actor}",
        reason_actor=f"Bulk CSV role assignment by web admin {audit_actor}",
    )
    if error:
        return {"ok": False, "error": error}

    summary_lines = build_bulk_assignment_summary_lines(filename, role.mention, result)
    report_text = build_bulk_assignment_report_text(role, f"web admin {audit_actor}", filename, result)
    return {
        "ok": True,
        "role_name": role.name,
        "role_id": role.id,
        "summary_lines": summary_lines,
        "report_text": report_text,
        "result": result,
    }


def run_web_bulk_role_assignment(guild_id: int, role_input: str, payload: bytes, filename: str, actor_email: str):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {
            "ok": False,
            "error": "Bot loop is not running yet. Try again in a few seconds.",
        }
    future = asyncio.run_coroutine_threadsafe(
        run_web_bulk_role_assignment_async(guild_id, role_input, payload, filename, actor_email),
        loop,
    )
    try:
        return future.result(timeout=WEB_BULK_ASSIGN_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {
            "ok": False,
            "error": "Timed out while processing the CSV. Try a smaller file or retry.",
        }
    except Exception:
        logger.exception("Unexpected failure in web bulk role assignment")
        return {
            "ok": False,
            "error": "Unexpected error while assigning roles from CSV.",
        }


WEB_POST_MESSAGE_TIMEOUT_SECONDS = 15
WEB_POST_MESSAGE_MAX_LENGTH = 2000


async def run_web_post_channel_message_async(payload: dict, actor_email: str, guild_id: int):
    """Post a plain message to one channel, as the bot, on behalf of a web admin."""
    guild = bot.get_guild(normalize_target_guild_id(guild_id))
    if guild is None:
        return {"ok": False, "error": "Guild is not currently available to the bot."}
    if not isinstance(payload, dict):
        return {"ok": False, "error": "Invalid message payload."}

    raw_channel = str(payload.get("channel_id") or "").strip()
    content = str(payload.get("content") or "").strip()
    if not raw_channel.isdigit():
        return {"ok": False, "error": "Choose a channel to post to."}
    if not content:
        return {"ok": False, "error": "The message cannot be empty."}
    if len(content) > WEB_POST_MESSAGE_MAX_LENGTH:
        return {
            "ok": False,
            "error": f"Discord limits a message to {WEB_POST_MESSAGE_MAX_LENGTH} characters.",
        }

    channel = guild.get_channel(int(raw_channel))
    if channel is None:
        try:
            channel = await guild.fetch_channel(int(raw_channel))
        except discord.NotFound:
            return {"ok": False, "error": "That channel no longer exists in this server."}
        except discord.Forbidden:
            return {"ok": False, "error": "I do not have access to that channel."}
        except discord.HTTPException:
            logger.exception(
                "Web admin post: could not fetch channel %s in guild %s", raw_channel, guild.id
            )
            return {"ok": False, "error": "Discord could not resolve that channel."}

    send = getattr(channel, "send", None)
    if not callable(send):
        return {"ok": False, "error": "That channel cannot receive messages."}

    bot_member = guild.me
    if bot_member is not None:
        try:
            permissions = channel.permissions_for(bot_member)
        except AttributeError:
            permissions = None
        if permissions is not None and not permissions.send_messages:
            return {
                "ok": False,
                "error": f"I do not have permission to post in #{getattr(channel, 'name', 'that channel')}.",
            }

    try:
        message = await send(content)
    except discord.Forbidden:
        return {
            "ok": False,
            "error": f"Discord refused the post in #{getattr(channel, 'name', 'that channel')} (missing permissions).",
        }
    except discord.HTTPException:
        logger.exception(
            "Web admin post failed for guild %s channel %s", guild.id, raw_channel
        )
        return {"ok": False, "error": "Discord rejected the message. Try again."}

    audit_actor = build_web_actor_audit_label(actor_email)
    logger.info(
        "Web admin post: actor=%s guild=%s channel=%s message=%s chars=%s",
        audit_actor,
        guild.id,
        channel.id,
        message.id,
        len(content),
    )
    return {
        "ok": True,
        "message_id": message.id,
        "channel_id": channel.id,
        "channel_name": str(getattr(channel, "name", "") or ""),
        "jump_url": str(getattr(message, "jump_url", "") or ""),
    }


def run_web_post_channel_message(payload: dict, actor_email: str, guild_id: int):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {
            "ok": False,
            "error": "Bot loop is not running yet. Try again in a few seconds.",
        }
    future = asyncio.run_coroutine_threadsafe(
        run_web_post_channel_message_async(payload, actor_email, guild_id),
        loop,
    )
    try:
        return future.result(timeout=WEB_POST_MESSAGE_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while posting the message. Try again."}
    except Exception:
        logger.exception("Unexpected failure in web admin channel post")
        return {"ok": False, "error": "Unexpected error while posting the message."}


async def fetch_discord_catalog_async(guild_id: int, *, strict: bool = False):
    """Fetch the Discord channel/role catalog for the web GUI.

    ``strict`` controls what happens when the live channel fetch fails:

    * ``strict=False`` (the cached page-load getter) falls back to the bot's cached
      channel list, so a transient Discord error does not blank out every dropdown.
    * ``strict=True`` (the explicit "Refresh Channels & Roles" action) propagates the
      failure. A refresh that silently fell back would report "Discord catalog
      refreshed" while showing exactly the stale list the admin was trying to replace.
    """
    safe_guild_id = normalize_target_guild_id(guild_id)
    guild = bot.get_guild(safe_guild_id)
    if guild is None:
        return {"ok": False, "error": "Selected guild is not available in bot cache."}

    channels = []
    source_channels = list(guild.channels)
    try:
        source_channels = await guild.fetch_channels()
    except Exception as exc:
        if strict:
            logger.warning("Strict Discord catalog fetch failed for guild %s: %s", safe_guild_id, exc)
            return {
                "ok": False,
                "error": "Could not reach Discord for a live channel list. Please try again.",
            }
        logger.debug("Falling back to cached guild channels for web catalog", exc_info=True)

    for channel in source_channels:
        if isinstance(channel, discord.CategoryChannel):
            channel_type = "category"
            label = f"{channel.name} [category]"
        elif isinstance(channel, discord.TextChannel):
            channel_type = "text"
            label = f"#{channel.name} [text]"
        elif isinstance(channel, discord.ForumChannel):
            channel_type = "forum"
            label = f"#{channel.name} [forum]"
        elif isinstance(channel, discord.VoiceChannel):
            channel_type = "voice"
            label = f"{channel.name} [voice]"
        elif isinstance(channel, discord.StageChannel):
            channel_type = "stage"
            label = f"{channel.name} [stage]"
        else:
            channel_type = str(channel.type)
            label = f"{channel.name} [{channel_type}]"

        channels.append(
            {
                "id": str(channel.id),
                "name": channel.name,
                "type": channel_type,
                "position": getattr(channel, "position", 0),
                "label": label,
            }
        )

    channels.sort(key=lambda item: (item["type"], item["position"], item["name"].casefold()))

    roles = []
    for role in guild.roles:
        if role == guild.default_role:
            continue
        roles.append(
            {
                "id": str(role.id),
                "name": role.name,
                "position": role.position,
                "label": f"@{role.name}",
            }
        )
    roles.sort(key=lambda item: (-item["position"], item["name"].casefold()))

    return {
        "ok": True,
        "guild": {"id": str(guild.id), "name": guild.name},
        "channels": channels,
        "roles": roles,
        "fetched_at": time.time(),
    }


def _fetch_discord_catalog_for_web(safe_guild_id: int, *, strict: bool = False):
    """Fetch a fresh Discord channel/role catalog for the web GUI.

    This helper always hits Discord and never consults the TTL cache, so it can back
    both the cached getter and the explicit web GUI refresh action. ``strict`` is
    forwarded to the fetch (see :func:`fetch_discord_catalog_async`).
    """
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}

    future = None
    try:
        future = asyncio.run_coroutine_threadsafe(
            fetch_discord_catalog_async(safe_guild_id, strict=strict),
            loop,
        )
        data = future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        if future is not None:
            future.cancel()
        return {"ok": False, "error": "Timed out fetching Discord channels/roles."}
    except Exception:
        logger.exception("Unexpected failure while fetching web Discord catalog")
        return {
            "ok": False,
            "error": "Unexpected error while fetching Discord channels/roles.",
        }
    return data


def run_web_get_discord_catalog(guild_id: int):
    safe_guild_id = normalize_target_guild_id(guild_id)
    now = time.time()
    cached_entry = discord_catalog_cache.get(safe_guild_id) or {}
    cached = cached_entry.get("data")
    if cached and now - float(cached_entry.get("fetched_at", 0.0)) < WEB_DISCORD_CATALOG_TTL_SECONDS:
        return cached

    data = _fetch_discord_catalog_for_web(safe_guild_id)
    if isinstance(data, dict) and data.get("ok"):
        discord_catalog_cache[safe_guild_id] = {"fetched_at": now, "data": data}
    return data


def run_web_refresh_discord_catalog(guild_id: int):
    """Force a fresh Discord channel/role fetch, bypassing the TTL cache.

    Backs the web GUI "Refresh channels & roles" button so newly created Discord
    channels and roles appear in the dropdowns immediately instead of waiting out
    WEB_DISCORD_CATALOG_TTL_SECONDS.
    """
    safe_guild_id = normalize_target_guild_id(guild_id)

    # Strict: a failed live fetch is reported as a failure, never as a refresh.
    # The existing cache entry is replaced only on success, so a transient Discord
    # error cannot blank out the dropdowns the admin was trying to update.
    data = _fetch_discord_catalog_for_web(safe_guild_id, strict=True)
    if isinstance(data, dict) and data.get("ok"):
        discord_catalog_cache[safe_guild_id] = {"fetched_at": time.time(), "data": data}
    return data


async def fetch_bot_profile_async(guild_id: int):
    current_user = bot.user
    if current_user is None:
        return {"ok": False, "error": "Bot user is not ready yet."}

    guild = bot.get_guild(normalize_target_guild_id(guild_id))
    bot_member = None
    if guild is not None:
        bot_member = guild.me or guild.get_member(current_user.id)
        if bot_member is None:
            try:
                bot_member = await guild.fetch_member(current_user.id)
            except discord.HTTPException:
                logger.exception("Failed to fetch bot member for guild %s", guild.id)

    server_display_name = bot_member.display_name if bot_member is not None else current_user.display_name
    server_nickname = bot_member.nick if bot_member is not None else ""
    avatar_url = str(current_user.display_avatar.url) if current_user.display_avatar else ""
    return {
        "ok": True,
        "id": str(current_user.id),
        "name": current_user.name,
        "display_name": current_user.display_name,
        "global_name": current_user.global_name or "",
        "guild_id": str(guild.id) if guild is not None else "",
        "guild_name": guild.name if guild is not None else "",
        "server_display_name": server_display_name,
        "server_nickname": server_nickname or "",
        "avatar_url": avatar_url,
    }


def normalize_optional_text(value: str | None):
    if value is None:
        return None
    normalized = value.strip()
    return normalized or None


def validate_bot_profile_change_request(
    username: str | None,
    server_nickname: str | None,
    clear_server_nickname: bool,
):
    normalized_username = normalize_optional_text(username)
    normalized_nickname = normalize_optional_text(server_nickname)

    if clear_server_nickname and normalized_nickname is not None:
        return (
            None,
            None,
            "Provide either `server_nickname` or `clear_server_nickname`, not both.",
        )
    if normalized_username is not None and not (BOT_USERNAME_MIN_LENGTH <= len(normalized_username) <= BOT_USERNAME_MAX_LENGTH):
        return (
            None,
            None,
            f"Username must be between {BOT_USERNAME_MIN_LENGTH} and {BOT_USERNAME_MAX_LENGTH} characters.",
        )
    if normalized_nickname is not None and len(normalized_nickname) > BOT_NICKNAME_MAX_LENGTH:
        return (
            None,
            None,
            f"Server nickname must be {BOT_NICKNAME_MAX_LENGTH} characters or fewer.",
        )

    nickname_target = BOT_SERVER_NICKNAME_UNSET
    if clear_server_nickname:
        nickname_target = None
    elif normalized_nickname is not None:
        nickname_target = normalized_nickname

    if normalized_username is None and nickname_target is BOT_SERVER_NICKNAME_UNSET:
        return (
            None,
            None,
            "Provide at least one change: `username`, `server_nickname`, or `clear_server_nickname`.",
        )

    return normalized_username, nickname_target, None


async def resolve_configured_guild_bot_member(guild_id: int):
    current_user = bot.user
    if current_user is None:
        return None, None, "Bot user is not ready yet."

    guild = bot.get_guild(normalize_target_guild_id(guild_id))
    if guild is None:
        return None, None, "Selected guild is not currently available to the bot."

    bot_member = guild.me or guild.get_member(current_user.id)
    if bot_member is None:
        try:
            bot_member = await guild.fetch_member(current_user.id)
        except discord.HTTPException:
            logger.exception("Failed to fetch bot member for configured guild %s", guild.id)
            bot_member = None
    if bot_member is None:
        return guild, None, "Could not resolve the bot member in the configured guild."
    return guild, bot_member, None


async def apply_bot_profile_updates_async(
    guild_id: int,
    username: str | None,
    server_nickname,
    actor_label: str,
):
    current_user = bot.user
    if current_user is None:
        return {"ok": False, "error": "Bot user is not ready yet."}

    updated_username = False
    updated_server_nickname = False
    notes = []
    errors = []

    if username is not None:
        if username == current_user.name:
            notes.append("Username was already set to that value.")
        else:
            try:
                await current_user.edit(username=username)
                updated_username = True
            except discord.HTTPException as exc:
                if int(getattr(exc, "status", 0) or 0) == 400:
                    logger.warning(
                        "Bot username update rejected by Discord validation: username=%r code=%s",
                        username,
                        getattr(exc, "code", "unknown"),
                    )
                else:
                    logger.exception("Failed to update bot username")
                errors.append("Failed to update username. Discord may enforce rename limits; try again later.")

    if server_nickname is not BOT_SERVER_NICKNAME_UNSET:
        _, bot_member, member_error = await resolve_configured_guild_bot_member(guild_id)
        if member_error:
            errors.append(member_error)
        else:
            if bot_member.nick == server_nickname:
                if server_nickname is None:
                    notes.append("Server nickname was already cleared.")
                else:
                    notes.append("Server nickname was already set to that value.")
            else:
                try:
                    await bot_member.edit(
                        nick=server_nickname,
                        reason=f"Bot profile updated by {actor_label}",
                    )
                    updated_server_nickname = True
                except discord.Forbidden:
                    logger.exception("Missing permission to update bot server nickname")
                    errors.append("Missing permission to update server nickname. Check `Manage Nicknames` and role hierarchy.")
                except discord.HTTPException:
                    logger.exception("Failed to update bot server nickname")
                    errors.append("Failed to update server nickname due to a Discord API error.")

    profile = await fetch_bot_profile_async(guild_id)
    result = {
        "ok": False,
        "updated_username": updated_username,
        "updated_server_nickname": updated_server_nickname,
    }
    if isinstance(profile, dict):
        for key, value in profile.items():
            if key != "ok":
                result[key] = value
        if not profile.get("ok"):
            errors.append(str(profile.get("error") or "Unable to refresh bot profile details."))

    updated_parts = []
    if updated_username:
        updated_parts.append("username")
    if updated_server_nickname:
        updated_parts.append("server nickname")

    if updated_parts:
        message = f"Updated {' and '.join(updated_parts)}."
        if notes:
            message = f"{message} {' '.join(notes)}"
        if errors:
            message = f"{message} {' '.join(errors)}"
        result["ok"] = True
        result["message"] = message
        return result

    if errors:
        result["error"] = " ".join(errors)
        return result

    result["ok"] = True
    if notes:
        result["message"] = f"No changes were needed. {' '.join(notes)}"
    else:
        result["message"] = "No changes were needed."
    return result


def run_web_get_bot_profile(guild_id: int):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}

    future = asyncio.run_coroutine_threadsafe(fetch_bot_profile_async(guild_id), loop)
    try:
        return future.result(timeout=WEB_BOT_PROFILE_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while loading bot profile."}
    except Exception:
        logger.exception("Unexpected failure while loading bot profile")
        return {"ok": False, "error": "Unexpected error while loading bot profile."}


async def run_web_update_bot_avatar_async(payload: bytes, actor_email: str):
    current_user = bot.user
    if current_user is None:
        return {"ok": False, "error": "Bot user is not ready yet."}
    if not payload:
        return {"ok": False, "error": "Avatar image payload was empty."}
    if len(payload) > WEB_AVATAR_MAX_UPLOAD_BYTES:
        return {
            "ok": False,
            "error": f"Avatar file too large ({len(payload)} bytes). Max is {WEB_AVATAR_MAX_UPLOAD_BYTES} bytes.",
        }

    try:
        await current_user.edit(avatar=payload)
    except discord.HTTPException:
        logger.exception("Failed to update bot avatar via web admin")
        return {
            "ok": False,
            "error": "Discord rejected the avatar image. Use a valid PNG/JPG/WEBP/GIF image.",
        }

    profile = await fetch_bot_profile_async()
    if profile.get("ok"):
        logger.info("Bot avatar updated via web admin")
    return profile


async def run_web_update_bot_profile_async(
    guild_id: int,
    username: str | None,
    server_nickname: str | None,
    clear_server_nickname: bool,
    actor_email: str,
):
    normalized_username, nickname_target, validation_error = validate_bot_profile_change_request(
        username=username,
        server_nickname=server_nickname,
        clear_server_nickname=clear_server_nickname,
    )
    if validation_error:
        return {"ok": False, "error": validation_error}
    audit_actor = build_web_actor_audit_label(actor_email)

    result = await apply_bot_profile_updates_async(
        guild_id=normalize_target_guild_id(guild_id),
        username=normalized_username,
        server_nickname=nickname_target,
        actor_label=f"web admin {audit_actor}",
    )
    if result.get("ok"):
        logger.info(
            "Bot profile update via web admin (username=%s nickname_change=%s)",
            bool(normalized_username),
            nickname_target is not BOT_SERVER_NICKNAME_UNSET,
        )
    return result


def run_web_update_bot_profile(
    guild_id: int,
    username: str | None,
    server_nickname: str | None,
    clear_server_nickname: bool,
    actor_email: str,
):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {
            "ok": False,
            "error": "Bot loop is not running yet. Try again in a few seconds.",
        }

    future = asyncio.run_coroutine_threadsafe(
        run_web_update_bot_profile_async(
            guild_id,
            username,
            server_nickname,
            clear_server_nickname,
            actor_email,
        ),
        loop,
    )
    try:
        return future.result(timeout=WEB_BOT_PROFILE_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while updating bot profile."}
    except Exception:
        logger.exception("Unexpected failure while updating bot profile")
        return {"ok": False, "error": "Unexpected error while updating bot profile."}


async def send_web_moderation_log(
    guild: discord.Guild,
    actor_label: str,
    action: str,
    *,
    target: discord.Member | None = None,
    role: discord.Role | None = None,
    reason: str | None = None,
    outcome: str = "success",
    details: str | None = None,
):
    actor_text = str(actor_label or "web admin")
    target_text = f"{target} (`{target.id}`)" if target else "N/A"
    reason_text = reason or "N/A"
    details_parts = []
    if role is not None:
        details_parts.append(f"Role: @{role.name} (`{role.id}`)")
    if details:
        details_parts.append(str(details))
    details_text = " | ".join(details_parts) if details_parts else "N/A"
    message = (
        "🛡️ **Moderation Action**\n"
        f"**Moderator:** {actor_text}\n"
        f"**Action:** `{action}`\n"
        f"**Target:** {target_text}\n"
        f"**Outcome:** `{outcome}`\n"
        f"**Reason:** {reason_text}\n"
        f"**Details:** {details_text}"
    )
    record_action_safe(
        action=action,
        status=outcome,
        moderator=actor_text,
        target=target_text,
        reason=truncate_log_text(f"{reason_text} | {details_text}", max_length=500),
        guild_id=guild.id,
    )
    target_channel_id = get_effective_logging_channel_id(guild.id)
    record_bot_log_channel_message("moderation_action", target_channel_id, message)

    channel = await resolve_mod_log_channel(guild)
    if channel is None:
        return False

    try:
        await channel.send(message, allowed_mentions=discord.AllowedMentions.none())
        return True
    except discord.Forbidden:
        logger.warning("No permission to send moderation logs to channel %s", target_channel_id)
        return False
    except discord.HTTPException:
        logger.exception("Failed to send web moderation log for action %s", action)
        return False


def _format_web_member_timestamp(value: datetime | None):
    if value is None:
        return "Unknown"
    try:
        return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
    except Exception:
        return "Unknown"


async def fetch_web_members_async(guild_id: int, search_query: str = "", role_id: str = "", page: int = 1):
    safe_guild_id = normalize_target_guild_id(guild_id)
    guild = bot.get_guild(safe_guild_id)
    if guild is None:
        return {"ok": False, "error": "Selected guild is not available in bot cache."}

    try:
        if not guild.chunked:
            await guild.chunk(cache=True)
    except Exception:
        logger.debug("Failed to chunk guild members for web members page", exc_info=True)

    normalized_query = str(search_query or "").strip().casefold()
    safe_role_id = str(role_id or "").strip()
    try:
        role_filter_id = int(safe_role_id) if safe_role_id else 0
    except (TypeError, ValueError):
        role_filter_id = 0

    filtered_members = []
    for member in list(guild.members):
        if role_filter_id and all(role.id != role_filter_id for role in member.roles):
            continue
        if normalized_query:
            haystack = " ".join(
                item
                for item in {
                    str(member.id),
                    str(member),
                    str(member.name or ""),
                    str(member.display_name or ""),
                    str(member.global_name or ""),
                }
                if item
            ).casefold()
            if normalized_query not in haystack:
                continue
        filtered_members.append(member)

    filtered_members.sort(key=lambda item: (item.display_name or item.name or "").casefold())
    page_size = 50
    safe_page = max(1, int(page or 1))
    total_count = len(filtered_members)
    total_pages = max(1, (total_count + page_size - 1) // page_size)
    if safe_page > total_pages:
        safe_page = total_pages
    start_index = (safe_page - 1) * page_size
    page_members = filtered_members[start_index : start_index + page_size]

    members = []
    for member in page_members:
        role_entries = [
            {"id": str(role.id), "name": role.name, "label": f"@{role.name}"}
            for role in sorted(member.roles, key=lambda item: (-item.position, item.name.casefold()))
            if role != guild.default_role
        ]
        role_labels = [entry["label"] for entry in role_entries]
        roles_label = ", ".join(role_labels[:6])
        if len(role_labels) > 6:
            roles_label = f"{roles_label}, +{len(role_labels) - 6} more"
        members.append(
            {
                "id": str(member.id),
                "name": member.name,
                "display_name": member.display_name or member.name,
                "account_name": str(member),
                "joined_at_label": _format_web_member_timestamp(member.joined_at),
                "timed_out": bool(member.timed_out_until and member.timed_out_until > discord.utils.utcnow()),
                "timed_out_until_label": _format_web_member_timestamp(member.timed_out_until),
                "is_owner": member.id == guild.owner_id,
                "is_bot": bool(member.bot),
                "roles_label": roles_label or "No roles",
                "roles": role_entries,
            }
        )

    return {
        "ok": True,
        "guild_id": str(guild.id),
        "guild_name": guild.name,
        "page": safe_page,
        "page_size": page_size,
        "total_count": total_count,
        "total_pages": total_pages,
        "start_index": start_index + 1 if total_count else 0,
        "end_index": min(start_index + page_size, total_count),
        "has_prev": safe_page > 1,
        "has_next": start_index + page_size < total_count,
        "members": members,
    }


async def manage_web_member_async(payload: dict, actor_email: str, guild_id: int):
    safe_guild_id = normalize_target_guild_id(guild_id)
    guild = bot.get_guild(safe_guild_id)
    if guild is None:
        return {"ok": False, "error": "Selected guild is not available in bot cache."}

    action = str((payload or {}).get("action") or "").strip().lower()
    try:
        member_id = int(str((payload or {}).get("member_id") or "").strip())
    except (TypeError, ValueError):
        return {"ok": False, "error": "Member id is invalid."}
    role_id_raw = str((payload or {}).get("role_id") or "").strip()
    duration = str((payload or {}).get("duration") or "").strip()
    reason = str((payload or {}).get("reason") or "").strip()

    bot_user_id = bot.user.id if bot.user else None
    bot_member = guild.me or (guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        return {"ok": False, "error": "Could not resolve the bot member in this guild."}

    audit_actor = build_web_actor_audit_label(actor_email)
    actor_text = f"web admin {audit_actor}"

    if action == "unban":
        if not bot_member.guild_permissions.ban_members:
            return {"ok": False, "error": "Bot is missing the `Ban Members` permission."}
        action_reason = reason or f"Unbanned by {actor_text}"
        target = discord.Object(id=member_id)
        try:
            await guild.fetch_ban(target)
        except discord.NotFound:
            return {"ok": False, "error": "That user is not currently banned."}
        except discord.HTTPException:
            logger.exception("Failed to inspect ban for user %s via web admin", member_id)
            return {"ok": False, "error": "Discord failed to inspect that ban."}
        try:
            await guild.unban(target, reason=action_reason)
        except discord.Forbidden:
            await send_web_moderation_log(
                guild,
                actor_text,
                "unban_member",
                reason=action_reason,
                outcome="failed",
                details=f"user id `{member_id}`; bot missing `Ban Members` permission or hierarchy block.",
            )
            return {"ok": False, "error": "Bot cannot unban that user. Check permissions."}
        except discord.HTTPException:
            logger.exception("Failed to unban user %s via web admin", member_id)
            await send_web_moderation_log(
                guild,
                actor_text,
                "unban_member",
                reason=action_reason,
                outcome="failed",
                details=f"user id `{member_id}`; Discord API error while unbanning.",
            )
            return {"ok": False, "error": "Discord failed to unban that user."}
        await send_web_moderation_log(
            guild,
            actor_text,
            "unban_member",
            reason=action_reason,
            details=f"Unbanned user id `{member_id}` via web admin.",
        )
        return {"ok": True, "message": f"Unbanned user ID {member_id}."}

    member = guild.get_member(member_id)
    if member is None:
        try:
            member = await guild.fetch_member(member_id)
        except discord.HTTPException:
            member = None
    if member is None:
        return {"ok": False, "error": "Selected member could not be resolved in this guild."}

    can_moderate, target_error = validate_web_moderation_target(member, bot_member)
    if not can_moderate:
        return {"ok": False, "error": target_error}

    if action == "kick":
        if not bot_member.guild_permissions.kick_members:
            return {"ok": False, "error": "Bot is missing the `Kick Members` permission."}
        action_reason = reason or f"Kicked by {actor_text}"
        try:
            await member.kick(reason=action_reason)
        except discord.Forbidden:
            logger.exception("Missing permission to kick member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "kick_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Bot missing `Kick Members` permission or role hierarchy block.",
            )
            return {"ok": False, "error": "Bot cannot kick that member. Check permissions and role hierarchy."}
        except discord.HTTPException:
            logger.exception("Failed to kick member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "kick_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Discord API error while kicking member.",
            )
            return {"ok": False, "error": "Discord failed to kick that member."}
        await send_web_moderation_log(
            guild,
            actor_text,
            "kick_member",
            target=member,
            reason=action_reason,
            details="Kicked successfully via web admin.",
        )
        return {"ok": True, "message": f"Kicked {member}."}

    if action == "ban":
        if not bot_member.guild_permissions.ban_members:
            return {"ok": False, "error": "Bot is missing the `Ban Members` permission."}
        action_reason = reason or f"Banned by {actor_text}"
        try:
            await member.ban(reason=action_reason, delete_message_seconds=0)
        except discord.Forbidden:
            logger.exception("Missing permission to ban member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "ban_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Bot missing `Ban Members` permission or role hierarchy block.",
            )
            return {"ok": False, "error": "Bot cannot ban that member. Check permissions and role hierarchy."}
        except discord.HTTPException:
            logger.exception("Failed to ban member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "ban_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Discord API error while banning member.",
            )
            return {"ok": False, "error": "Discord failed to ban that member."}
        await send_web_moderation_log(
            guild,
            actor_text,
            "ban_member",
            target=member,
            reason=action_reason,
            details="Banned successfully via web admin.",
        )
        return {"ok": True, "message": f"Banned {member}."}

    if action == "timeout":
        if not bot_member.guild_permissions.moderate_members:
            return {"ok": False, "error": "Bot is missing the `Moderate Members` permission."}
        timeout_delta, duration_text, parse_error = parse_timeout_duration(duration)
        if parse_error:
            return {"ok": False, "error": parse_error}
        until = discord.utils.utcnow() + timeout_delta
        action_reason = reason or f"Timed out by {actor_text}"
        try:
            await member.timeout(until, reason=action_reason)
        except discord.Forbidden:
            logger.exception("Missing permission to timeout member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "timeout_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Bot missing `Moderate Members` permission or role hierarchy block.",
            )
            return {"ok": False, "error": "Bot cannot timeout that member. Check permissions and role hierarchy."}
        except discord.HTTPException:
            logger.exception("Failed to timeout member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "timeout_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Discord API error while applying timeout.",
            )
            return {"ok": False, "error": "Discord failed to timeout that member."}
        timestamp = int(until.timestamp())
        await send_web_moderation_log(
            guild,
            actor_text,
            "timeout_member",
            target=member,
            reason=action_reason,
            details=f"Timed out for {duration_text} until <t:{timestamp}:f> via web admin.",
        )
        return {"ok": True, "message": f"Timed out {member} for {duration_text}."}

    if action == "untimeout":
        if not bot_member.guild_permissions.moderate_members:
            return {"ok": False, "error": "Bot is missing the `Moderate Members` permission."}
        timed_out_until = member.timed_out_until
        if timed_out_until is None or timed_out_until <= discord.utils.utcnow():
            return {"ok": False, "error": "That member is not currently timed out."}
        action_reason = reason or f"Timeout removed by {actor_text}"
        try:
            await member.timeout(None, reason=action_reason)
        except discord.Forbidden:
            logger.exception("Missing permission to remove timeout for member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "untimeout_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Bot missing `Moderate Members` permission or role hierarchy block.",
            )
            return {"ok": False, "error": "Bot cannot remove timeout from that member. Check permissions and role hierarchy."}
        except discord.HTTPException:
            logger.exception("Failed to remove timeout for member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "untimeout_member",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Discord API error while removing timeout.",
            )
            return {"ok": False, "error": "Discord failed to remove timeout from that member."}
        await send_web_moderation_log(
            guild,
            actor_text,
            "untimeout_member",
            target=member,
            reason=action_reason,
            details="Timeout removed successfully via web admin.",
        )
        return {"ok": True, "message": f"Removed timeout for {member}."}

    if action in {"warn", "note"}:
        text = reason.strip()
        if not text:
            return {"ok": False, "error": "A reason is required."}
        if action == "warn" and member.bot:
            return {"ok": False, "error": "Bots cannot be warned."}
        with with_db(commit=True) as conn:
            if action == "warn":
                case_id = add_warning(
                    conn,
                    guild.id,
                    member.id,
                    reason=text,
                    moderator=actor_text,
                    warning_type="manual",
                )
            else:
                note_id = add_note(conn, guild.id, member.id, note=text, author=actor_text)
        if action == "warn":
            delivered = await _dm_member(
                member,
                f"You received a warning in **{guild.name}**: {text}\n"
                f"Case #{case_id}. If you think this is wrong, reply to the moderators.",
            )
            await send_web_moderation_log(
                guild,
                actor_text,
                "warn",
                target=member,
                reason=text,
                details=f"case #{case_id}; DM {'sent' if delivered else 'blocked'}",
            )
            return {
                "ok": True,
                "message": f"Warning #{case_id} recorded for {member}."
                + ("" if delivered else " Their DMs are closed, so they were not notified."),
            }
        await send_web_moderation_log(
            guild,
            actor_text,
            "note",
            target=member,
            reason=text,
            details=f"note #{note_id}",
        )
        return {"ok": True, "message": f"Note #{note_id} saved for {member}."}

    if action == "clearwarnings":
        with with_db(commit=True) as conn:
            cleared = clear_warnings(conn, guild.id, member.id)
        if not cleared:
            return {"ok": False, "error": "That member has no active warnings."}
        await send_web_moderation_log(
            guild,
            actor_text,
            "clearwarnings",
            target=member,
            reason=f"cleared {cleared} warning(s)",
        )
        return {"ok": True, "message": f"Cleared {cleared} warning(s) for {member}."}

    if action == "softban":
        if not bot_member.guild_permissions.ban_members:
            return {"ok": False, "error": "Bot is missing the `Ban Members` permission."}
        action_reason = reason or f"Softbanned by {actor_text}"
        try:
            await member.ban(reason=action_reason, delete_message_seconds=86400)
            await guild.unban(discord.Object(id=member.id), reason=f"Softban release: {action_reason}")
        except discord.Forbidden:
            await send_web_moderation_log(
                guild,
                actor_text,
                "softban",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Bot missing `Ban Members` permission or role hierarchy block.",
            )
            return {"ok": False, "error": "Bot cannot softban that member. Check permissions and role hierarchy."}
        except discord.HTTPException:
            logger.exception("Failed to softban member %s via web admin", member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "softban",
                target=member,
                reason=action_reason,
                outcome="failed",
                details="Discord API error while softbanning member.",
            )
            return {"ok": False, "error": "Discord failed to softban that member."}
        await send_web_moderation_log(
            guild,
            actor_text,
            "softban",
            target=member,
            reason=action_reason,
            details="Softbanned and deleted 1 day of messages via web admin.",
        )
        return {"ok": True, "message": f"Softbanned {member} and deleted 1 day of messages."}

    if action not in {"add_role", "remove_role"}:
        return {"ok": False, "error": "Unsupported member action."}
    if not bot_member.guild_permissions.manage_roles:
        return {"ok": False, "error": "Bot is missing the `Manage Roles` permission."}
    try:
        role_id = int(role_id_raw)
    except (TypeError, ValueError):
        return {"ok": False, "error": "Select a valid role before applying that action."}
    role = guild.get_role(role_id)
    if role is None:
        return {"ok": False, "error": "Selected role no longer exists in this guild."}
    can_manage_role, role_error = validate_web_manageable_role(role, bot_member)
    if not can_manage_role:
        return {"ok": False, "error": role_error}

    if action == "add_role":
        if role in member.roles:
            return {"ok": False, "error": f"{member} already has @{role.name}."}
        action_reason = reason or f"Role assigned by {actor_text}"
        try:
            await member.add_roles(role, reason=action_reason)
        except discord.Forbidden:
            logger.exception("Missing permission to add role %s to %s via web admin", role, member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "add_role_member",
                target=member,
                role=role,
                reason=action_reason,
                outcome="failed",
                details="Bot missing `Manage Roles` permission or role hierarchy block.",
            )
            return {"ok": False, "error": "Bot cannot assign that role. Check permissions and role hierarchy."}
        except discord.HTTPException:
            logger.exception("Failed to add role %s to %s via web admin", role, member)
            await send_web_moderation_log(
                guild,
                actor_text,
                "add_role_member",
                target=member,
                role=role,
                reason=action_reason,
                outcome="failed",
                details="Discord API error while assigning role.",
            )
            return {"ok": False, "error": "Discord failed to assign that role."}
        await send_web_moderation_log(
            guild,
            actor_text,
            "add_role_member",
            target=member,
            role=role,
            reason=action_reason,
            details="Assigned role via web admin.",
        )
        return {"ok": True, "message": f"Assigned @{role.name} to {member}."}

    if role not in member.roles:
        return {"ok": False, "error": f"{member} does not currently have @{role.name}."}
    action_reason = reason or f"Role removed by {actor_text}"
    try:
        await member.remove_roles(role, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to remove role %s from %s via web admin", role, member)
        await send_web_moderation_log(
            guild,
            actor_text,
            "remove_role_member",
            target=member,
            role=role,
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        return {"ok": False, "error": "Bot cannot remove that role. Check permissions and role hierarchy."}
    except discord.HTTPException:
        logger.exception("Failed to remove role %s from %s via web admin", role, member)
        await send_web_moderation_log(
            guild,
            actor_text,
            "remove_role_member",
            target=member,
            role=role,
            reason=action_reason,
            outcome="failed",
            details="Discord API error while removing role.",
        )
        return {"ok": False, "error": "Discord failed to remove that role."}
    await send_web_moderation_log(
        guild,
        actor_text,
        "remove_role_member",
        target=member,
        role=role,
        reason=action_reason,
        details="Removed role via web admin.",
    )
    return {"ok": True, "message": f"Removed @{role.name} from {member}."}


def run_web_get_members(guild_id: int, search_query: str = "", role_id: str = "", page: int = 1):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}

    future = asyncio.run_coroutine_threadsafe(
        fetch_web_members_async(guild_id, search_query=search_query, role_id=role_id, page=page),
        loop,
    )
    try:
        return future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while loading guild members."}
    except Exception:
        logger.exception("Unexpected failure while loading web guild members")
        return {"ok": False, "error": "Unexpected error while loading guild members."}


def run_web_get_member_history(guild_id, member_id):
    try:
        safe_guild_id = int(str(guild_id or "").strip())
        safe_member_id = int(str(member_id or "").strip())
    except (TypeError, ValueError):
        return {"ok": False, "error": "Guild or member id is invalid."}
    if safe_guild_id <= 0 or safe_member_id <= 0:
        return {"ok": False, "error": "Guild or member id is invalid."}
    with with_db() as conn:
        history = build_history(conn, safe_guild_id, safe_member_id)
    return {"ok": True, "member_id": str(safe_member_id), "history": history}


def run_web_manage_member(payload: dict, actor_email: str, guild_id: int):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}

    future = asyncio.run_coroutine_threadsafe(
        manage_web_member_async(payload, actor_email, guild_id),
        loop,
    )
    try:
        return future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while applying the member action."}
    except Exception:
        logger.exception("Unexpected failure while applying web member action")
        return {"ok": False, "error": "Unexpected error while applying the member action."}


def run_web_update_bot_avatar(payload: bytes, filename: str, actor_email: str):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {
            "ok": False,
            "error": "Bot loop is not running yet. Try again in a few seconds.",
        }

    future = asyncio.run_coroutine_threadsafe(run_web_update_bot_avatar_async(payload, actor_email), loop)
    try:
        return future.result(timeout=WEB_BOT_PROFILE_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while updating bot avatar."}
    except Exception:
        logger.exception("Unexpected failure while updating bot avatar")
        return {"ok": False, "error": "Unexpected error while updating bot avatar."}


def run_web_request_restart(actor_email: str):
    logger.warning("Web admin container restart requested")

    def _exit_process():
        logger.warning("Exiting bot process due to web admin container restart request")
        os._exit(0)

    restart_timer = threading.Timer(1.0, _exit_process)
    restart_timer.daemon = True
    restart_timer.start()
    return {
        "ok": True,
        "message": "Restart requested. The container process will exit and restart shortly.",
    }


async def run_web_leave_guild_async(guild_id: int, actor_email: str):
    guild = bot.get_guild(normalize_target_guild_id(guild_id))
    if guild is None:
        return {"ok": False, "error": "Guild is not currently available to the bot."}

    guild_name = guild.name
    guild_identifier = f"{guild_name} ({guild.id})"
    audit_actor = build_web_actor_audit_label(actor_email)
    try:
        await guild.leave()
    except discord.Forbidden:
        return {"ok": False, "error": "Discord denied the leave request for that guild."}
    except discord.HTTPException:
        logger.exception("Unexpected failure while leaving guild %s", guild.id)
        return {"ok": False, "error": "Unexpected Discord error while leaving that guild."}

    logger.warning("Web admin requested bot leave guild %s by %s", guild_identifier, audit_actor)
    record_action_safe(
        action="leave_guild",
        status="success",
        moderator=audit_actor,
        target=guild_identifier,
        reason="Web admin requested bot leave guild",
        guild_id=guild.id,
    )
    return {"ok": True, "message": f"The bot has left {guild_name}."}


def run_web_leave_guild(guild_id: int | str, actor_email: str):
    try:
        safe_guild_id = int(str(guild_id or "").strip())
    except ValueError:
        return {"ok": False, "error": "Guild ID is invalid."}

    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}
    future = asyncio.run_coroutine_threadsafe(run_web_leave_guild_async(safe_guild_id, actor_email), loop)
    try:
        return future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while asking the bot to leave that guild."}
    except Exception:
        logger.exception("Unexpected failure while requesting guild leave")
        return {"ok": False, "error": "Unexpected error while leaving that guild."}


def parse_timeout_duration(value: str):
    normalized = str(value or "").strip().lower()
    if not normalized:
        return None, None, "❌ Invalid duration. Use `30m`, `2h`, or `1d`."

    compact = "".join(normalized.split())
    if not compact:
        return None, None, "❌ Invalid duration. Use `30m`, `2h`, or `1d`."

    unit = compact[-1] if compact[-1].isalpha() else "m"
    amount_text = compact[:-1] if compact[-1].isalpha() else compact
    if unit not in {"m", "h", "d"} or not amount_text.isdigit():
        return None, None, "❌ Invalid duration. Use `30m`, `2h`, or `1d`."

    amount = int(amount_text)
    multiplier = {"m": 1, "h": 60, "d": 1440}
    total_minutes = amount * multiplier[unit]
    if total_minutes < 1:
        return None, None, "❌ Duration must be at least 1 minute."
    if total_minutes > TIMEOUT_MAX_MINUTES:
        return None, None, "❌ Duration cannot exceed 28 days."
    return timedelta(minutes=total_minutes), f"{amount}{unit}", None


def normalize_country_code(value: str):
    normalized = value.strip().upper()
    if COUNTRY_CODE_PATTERN.fullmatch(normalized):
        return normalized
    return None


def strip_country_suffix(name: str):
    without_flag = COUNTRY_FLAG_SUFFIX_PATTERN.sub("", name)
    without_code = COUNTRY_CODE_SUFFIX_PATTERN.sub("", without_flag)
    without_legacy = COUNTRY_LEGACY_SUFFIX_PATTERN.sub("", without_code)
    return without_legacy.rstrip(" _-")


def build_country_nickname(member: discord.Member, country_code: str):
    base_name = member.nick or member.display_name or member.name
    base_name = strip_country_suffix(base_name)
    if not base_name:
        base_name = member.name or "user"

    suffix = f" - {country_code}"
    max_base_length = 32 - len(suffix)
    trimmed_base = base_name[:max_base_length].rstrip() or base_name[:max_base_length]
    if not trimmed_base:
        trimmed_base = "user"[:max_base_length]
    return f"{trimmed_base}{suffix}"


async def set_member_country(member: discord.Member, country_code: str):
    nickname = build_country_nickname(member, country_code)
    if member.nick == nickname:
        return False, f"ℹ️ Your nickname already includes `{country_code}`."
    await member.edit(nick=nickname, reason=f"Set country code to {country_code}")
    return True, f"✅ Country updated. Your nickname is now `{nickname}`."


async def clear_member_country(member: discord.Member):
    if not member.nick:
        return False, "❌ You do not currently have a server nickname to update."

    stripped = strip_country_suffix(member.nick)
    if stripped == member.nick:
        return False, "❌ Your nickname does not end with a country code suffix."

    await member.edit(nick=stripped or None, reason="Clear country code suffix")
    if stripped:
        return True, f"✅ Country removed. Your nickname is now `{stripped}`."
    return True, "✅ Country removed. Your nickname has been reset."


async def prune_user_messages(guild: discord.Guild, user_id: int, hours: int):
    cutoff = discord.utils.utcnow() - timedelta(hours=hours)
    deleted_count = 0
    scanned_channels = 0
    reason = f"Prune last {hours}h messages for kicked member {user_id}"
    channels = list(guild.text_channels) + list(guild.threads)
    seen_channel_ids = set()

    for channel in channels:
        if channel.id in seen_channel_ids:
            continue
        seen_channel_ids.add(channel.id)

        perms = channel.permissions_for(guild.me)
        if not (perms.view_channel and perms.read_message_history and perms.manage_messages):
            continue

        scanned_channels += 1
        try:
            deleted = await channel.purge(
                limit=None,
                after=cutoff,
                check=lambda message: message.author.id == user_id,
                bulk=True,
                reason=reason,
            )
            deleted_count += len(deleted)
        except discord.Forbidden:
            logger.warning("Skipping channel %s while pruning: missing permissions", channel.id)
        except discord.HTTPException:
            logger.exception("Failed to prune messages in channel %s", channel.id)

    return deleted_count, scanned_channels


async def prune_channel_recent_messages(
    channel: discord.TextChannel | discord.Thread,
    amount: int,
    *,
    reason: str,
    skip_message_id: int | None = None,
):
    safe_amount = max(1, min(500, int(amount)))
    deleted_messages = await channel.purge(
        limit=safe_amount,
        check=lambda message: not message.pinned and (skip_message_id is None or message.id != skip_message_id),
        bulk=True,
        reason=reason,
    )
    return len(deleted_messages)


async def resolve_mod_log_channel(guild: discord.Guild):
    channel_id = get_effective_logging_channel_id(guild.id)
    logger.info(
        "WEB_AUDIT resolve_log_channel source=resolve_mod_log_channel guild_id=%s resolved_channel_id=%s",
        guild.id,
        channel_id,
    )
    if channel_id <= 0:
        logger.warning(
            "No bot log channel configured for guild %s. Set guild settings or BOT_LOG_CHANNEL_ID/MOD_LOG_CHANNEL_ID.",
            guild.id,
        )
        return None

    # Never cross-post logs between guilds. If a misconfigured channel id points at another
    # guild's channel, refuse to send instead of leaking information across servers.
    def _channel_matches_guild(candidate) -> bool:
        try:
            candidate_guild = getattr(candidate, "guild", None)
            candidate_guild_id = getattr(candidate_guild, "id", None) if candidate_guild is not None else None
            return candidate_guild_id is not None and int(candidate_guild_id) == int(guild.id)
        except Exception:
            return False

    get_channel_or_thread = getattr(guild, "get_channel_or_thread", None)
    channel = get_channel_or_thread(channel_id) if callable(get_channel_or_thread) else guild.get_channel(channel_id)
    if channel is None:
        channel = bot.get_channel(channel_id)
    if channel is None:
        try:
            channel = await bot.fetch_channel(channel_id)
        except discord.NotFound:
            logger.warning("Bot log channel %s not found", channel_id)
            return None
        except discord.Forbidden:
            logger.warning("No permission to access bot log channel %s", channel_id)
            return None
        except discord.HTTPException:
            logger.exception("Failed to fetch bot log channel %s", channel_id)
            return None

    if not _channel_matches_guild(channel):
        logger.warning(
            "Bot log channel %s resolved to a different guild (expected_guild=%s resolved_guild=%s); refusing to post.",
            channel_id,
            guild.id,
            getattr(getattr(channel, "guild", None), "id", "unknown"),
        )
        return None

    if isinstance(channel, (discord.TextChannel, discord.Thread)):
        return channel

    logger.warning("Bot log channel %s is not a text channel", channel_id)
    return None


def record_bot_log_channel_message(event_name: str, channel_id: int, message: str):
    sanitized_message = SENSITIVE_LOG_VALUE_PATTERN.sub(r"\1=[REDACTED]", str(message or "")).replace("\n", "\\n")
    bot_channel_logger.info(
        "event=%s channel_id=%s payload=%s",
        event_name,
        channel_id,
        sanitized_message,
    )


async def send_moderation_log(
    guild: discord.Guild,
    actor: discord.Member,
    action: str,
    target: discord.Member | None = None,
    reason: str | None = None,
    outcome: str = "success",
    details: str | None = None,
):
    actor_text = f"{actor} (`{actor.id}`)"
    target_text = f"{target} (`{target.id}`)" if target else "N/A"
    reason_text = reason or "N/A"
    details_text = details or "N/A"
    message = (
        "🛡️ **Moderation Action**\n"
        f"**Moderator:** {actor_text}\n"
        f"**Action:** `{action}`\n"
        f"**Target:** {target_text}\n"
        f"**Outcome:** `{outcome}`\n"
        f"**Reason:** {reason_text}\n"
        f"**Details:** {details_text}"
    )
    record_action_safe(
        action=action,
        status=outcome,
        moderator=f"{actor} ({actor.id})",
        target=target_text,
        reason=truncate_log_text(f"{reason_text} | {details_text}", max_length=500),
        guild_id=guild.id,
    )
    target_channel_id = get_effective_logging_channel_id(guild.id)
    record_bot_log_channel_message("moderation_action", target_channel_id, message)

    channel = await resolve_mod_log_channel(guild)
    if channel is None:
        return False

    try:
        await channel.send(message, allowed_mentions=discord.AllowedMentions.none())
        return True
    except discord.Forbidden:
        logger.warning("No permission to send moderation logs to channel %s", target_channel_id)
        return False
    except discord.HTTPException:
        logger.exception("Failed to send moderation log for action %s", action)
        return False


async def send_honeypot_log(
    guild: discord.Guild,
    *,
    target: discord.Member,
    channel_id: int,
    action: str,
    outcome: str,
    details: str,
):
    settings = load_honeypot_logging_settings(guild.id)
    target_channel_id = int(settings.get("channel_id") or 0)
    ping_role_id = int(settings.get("role_id") or 0)
    if target_channel_id <= 0:
        return False
    channel = await get_text_channel(bot, target_channel_id)
    if channel is None:
        logger.warning("Honeypot logging channel %s is unavailable for guild %s", target_channel_id, guild.id)
        return False

    # Never cross-post logs between guilds. If a misconfigured channel id points at
    # another guild's channel, refuse to send instead of leaking information.
    channel_guild_id = getattr(getattr(channel, "guild", None), "id", None)
    if channel_guild_id is not None and int(channel_guild_id) != int(guild.id):
        logger.warning(
            "Honeypot log channel %s belongs to guild %s (expected guild %s); refusing to post.",
            target_channel_id,
            channel_guild_id,
            guild.id,
        )
        return False

    prefix = f"<@&{ping_role_id}>\n" if ping_role_id > 0 else ""
    message = (
        f"{prefix}"
        "🍯 **Honeypot Triggered**\n"
        f"**Member:** {target} (`{target.id}`)\n"
        f"**Channel:** <#{channel_id}>\n"
        f"**Action:** `{action}`\n"
        f"**Outcome:** `{outcome}`\n"
        f"**Details:** {details}"
    )
    record_action_safe(
        action=f"honeypot_{action}",
        status=outcome,
        moderator="system",
        target=f"{target} ({target.id})",
        reason=truncate_log_text(details, max_length=500),
        guild_id=guild.id,
    )
    record_bot_log_channel_message("honeypot_action", target_channel_id, message)
    try:
        await channel.send(
            message,
            allowed_mentions=discord.AllowedMentions(users=False, roles=ping_role_id > 0, everyone=False),
        )
        return True
    except discord.Forbidden:
        logger.warning("No permission to send honeypot logs to channel %s", target_channel_id)
        return False
    except discord.HTTPException:
        logger.exception("Failed to send honeypot log for guild %s", guild.id)
        return False


def clip_text(value: str, max_chars: int = 250):
    if not value:
        return "N/A"
    cleaned = value.strip().replace("\n", " ")
    if len(cleaned) <= max_chars:
        return cleaned
    return f"{cleaned[: max_chars - 3]}..."


def sanitize_log_text(value: str):
    text = str(value or "")
    if not text:
        return ""
    return SENSITIVE_LOG_VALUE_PATTERN.sub(r"\1=[REDACTED]", text)


def truncate_log_text(text: str, max_length: int = 300):
    value = str(text or "")
    if len(value) <= max_length:
        return value
    return f"{value[: max_length - 3]}..."


async def apply_honeypot_action(message: discord.Message, entry: dict):
    guild = message.guild
    member = message.author
    if guild is None or not isinstance(member, discord.Member):
        return False
    if member.bot or has_moderator_access(member) or has_admin_access(member):
        return False

    action = normalize_honeypot_action(entry.get("action"))
    channel_id = int(entry.get("channel_id") or 0)
    delete_message_days = clamp_honeypot_delete_message_days(entry.get("delete_message_days"))
    timeout_hours = clamp_honeypot_timeout_hours(entry.get("timeout_hours"))
    role_id = int(entry.get("role_id") or 0)
    action_reason = f"Honeypot triggered by {member} in #{getattr(message.channel, 'name', channel_id)}"

    try:
        await message.delete()
    except discord.Forbidden:
        logger.warning("Cannot delete honeypot trigger message %s in guild %s", getattr(message, "id", "unknown"), guild.id)
    except discord.HTTPException:
        logger.exception("Failed deleting honeypot trigger message %s in guild %s", getattr(message, "id", "unknown"), guild.id)

    try:
        if action == HONEYPOT_ACTION_SOFTBAN:
            await guild.ban(member, reason=action_reason, delete_message_seconds=delete_message_days * 86400)
            await guild.unban(discord.Object(id=member.id), reason=f"Softban release after honeypot trigger for {member}")
            details = f"Soft banned and immediately unbanned; deleted {delete_message_days} day(s) of messages."
        elif action == HONEYPOT_ACTION_BAN:
            await guild.ban(member, reason=action_reason, delete_message_seconds=delete_message_days * 86400)
            details = f"Banned and deleted {delete_message_days} day(s) of messages."
        elif action == HONEYPOT_ACTION_TIMEOUT:
            until = discord.utils.utcnow() + timedelta(hours=timeout_hours)
            await member.timeout(until, reason=action_reason)
            details = f"Timed out until <t:{int(until.timestamp())}:f>."
        elif action == HONEYPOT_ACTION_ROLE:
            role = guild.get_role(role_id)
            if role is None:
                await send_honeypot_log(
                    guild,
                    target=member,
                    channel_id=channel_id,
                    action=action,
                    outcome="failed",
                    details=f"Configured role `{role_id}` was not found.",
                )
                return True
            await member.add_roles(role, reason=action_reason)
            details = f"Granted role {role.mention} (`{role.id}`)."
        else:
            details = "Unsupported honeypot action configuration."
            await send_honeypot_log(
                guild,
                target=member,
                channel_id=channel_id,
                action=action,
                outcome="failed",
                details=details,
            )
            return True
    except discord.Forbidden:
        logger.exception("Missing permission while executing honeypot action %s for member %s", action, member)
        await send_honeypot_log(
            guild,
            target=member,
            channel_id=channel_id,
            action=action,
            outcome="failed",
            details="Bot lacks the Discord permissions or role hierarchy needed for this honeypot action.",
        )
        return True
    except discord.HTTPException:
        logger.exception("Discord API failure while executing honeypot action %s for member %s", action, member)
        await send_honeypot_log(
            guild,
            target=member,
            channel_id=channel_id,
            action=action,
            outcome="failed",
            details="Discord API error while applying the honeypot action.",
        )
        return True

    await send_honeypot_log(
        guild,
        target=member,
        channel_id=channel_id,
        action=action,
        outcome="success",
        details=details,
    )
    return True


async def apply_honeypot_join_guard(member: discord.Member):
    guild = member.guild
    if member.bot or has_moderator_access(member) or has_admin_access(member):
        return False
    settings = load_honeypot_join_guard_settings(guild.id)
    if int(settings.get("enabled") or 0) <= 0:
        return False

    created_at = getattr(member, "created_at", None)
    if created_at is None:
        return False
    account_age = discord.utils.utcnow() - created_at
    min_account_age_hours = clamp_honeypot_join_account_age_hours(settings.get("min_account_age_hours"))
    if account_age >= timedelta(hours=min_account_age_hours):
        return False

    action = normalize_honeypot_action(settings.get("action"))
    delete_message_days = clamp_honeypot_delete_message_days(settings.get("delete_message_days"))
    timeout_hours = clamp_honeypot_timeout_hours(settings.get("timeout_hours"))
    role_id = int(settings.get("role_id") or 0)
    action_reason = f"Join guard triggered for {member}; account age below {min_account_age_hours}h threshold"

    try:
        if action == HONEYPOT_ACTION_SOFTBAN:
            await guild.ban(member, reason=action_reason, delete_message_seconds=delete_message_days * 86400)
            await guild.unban(discord.Object(id=member.id), reason=f"Softban release after join guard trigger for {member}")
            details = (
                f"Account age {int(account_age.total_seconds() // 3600)}h below threshold {min_account_age_hours}h; "
                f"soft banned and deleted {delete_message_days} day(s) of messages."
            )
        elif action == HONEYPOT_ACTION_BAN:
            await guild.ban(member, reason=action_reason, delete_message_seconds=delete_message_days * 86400)
            details = (
                f"Account age {int(account_age.total_seconds() // 3600)}h below threshold {min_account_age_hours}h; "
                f"banned and deleted {delete_message_days} day(s) of messages."
            )
        elif action == HONEYPOT_ACTION_TIMEOUT:
            until = discord.utils.utcnow() + timedelta(hours=timeout_hours)
            await member.timeout(until, reason=action_reason)
            details = (
                f"Account age {int(account_age.total_seconds() // 3600)}h below threshold {min_account_age_hours}h; "
                f"timed out until <t:{int(until.timestamp())}:f>."
            )
        elif action == HONEYPOT_ACTION_ROLE:
            role = guild.get_role(role_id)
            if role is None:
                await send_honeypot_log(
                    guild,
                    target=member,
                    channel_id=0,
                    action="join_guard_role",
                    outcome="failed",
                    details=f"Join guard role `{role_id}` was not found.",
                )
                return True
            await member.add_roles(role, reason=action_reason)
            details = (
                f"Account age {int(account_age.total_seconds() // 3600)}h below threshold {min_account_age_hours}h; "
                f"granted role {role.mention} (`{role.id}`)."
            )
        else:
            return False
    except discord.Forbidden:
        logger.exception("Missing permission while applying honeypot join guard for member %s", member)
        await send_honeypot_log(
            guild,
            target=member,
            channel_id=0,
            action=f"join_guard_{action}",
            outcome="failed",
            details="Bot lacks the Discord permissions or role hierarchy needed for the join guard action.",
        )
        return True
    except discord.HTTPException:
        logger.exception("Discord API failure while applying honeypot join guard for member %s", member)
        await send_honeypot_log(
            guild,
            target=member,
            channel_id=0,
            action=f"join_guard_{action}",
            outcome="failed",
            details="Discord API error while applying the join guard action.",
        )
        return True

    await send_honeypot_log(
        guild,
        target=member,
        channel_id=0,
        action=f"join_guard_{action}",
        outcome="success",
        details=details,
    )
    return True


async def apply_bad_word_moderation(message: discord.Message):
    def _record_bot_deleted(message_id: int):
        _bot_deleted_message_ids.add(message_id)
    return await apply_bad_word_moderation_impl(
        message=message,
        bot_user_id=bot.user.id if bot.user else 0,
        load_guild_settings=load_guild_settings,
        parse_int_setting=parse_int_setting,
        count_recent_warnings=count_recent_moderation_warnings,
        record_warning=record_moderation_warning,
        send_moderation_log=send_moderation_log,
        logger=logger,
        clip_text=clip_text,
        record_bot_deleted_message=_record_bot_deleted,
    )


def normalize_target_url(raw_url: str):
    value = str(raw_url or "").strip()
    if not value:
        raise ValueError("Please provide a URL.")
    if "://" not in value:
        value = f"https://{value}"
    parsed = urllib.parse.urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Invalid URL. Use a valid http(s) URL.")
    return urllib.parse.urlunparse(parsed)


def normalize_short_reference(raw_value: str):
    value = str(raw_value or "").strip()
    if not value:
        raise ValueError("Please provide a short code or short URL.")
    if value.isdigit():
        return f"{SHORTENER_BASE_URL}/{value}"
    parsed = urllib.parse.urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Invalid short URL format.")
    if parsed.netloc.lower() != SHORTENER_HOST:
        raise ValueError(f"Short URL must use {SHORTENER_HOST}.")
    short_code = parsed.path.strip("/")
    if not short_code or "/" in short_code or not short_code.isdigit():
        raise ValueError("Short URL must point to a numeric short code.")
    return f"{SHORTENER_BASE_URL}/{short_code}"


def fetch_text_url(url: str, timeout_seconds: int, accept: str):
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise RuntimeError("Request URL is invalid.")
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    connection_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
    conn = connection_cls(parsed.netloc, timeout=timeout_seconds)
    try:
        conn.request(
            "GET",
            path,
            headers={
                "User-Agent": "GLiNetUnofficialDiscordBot/1.0",
                "Accept": accept,
            },
        )
        response = conn.getresponse()
        response_headers = {name.lower(): value for name, value in response.getheaders()}
        body_text = response.read().decode("utf-8", errors="ignore")
    except OSError as exc:
        raise RuntimeError(f"Request failed: {exc}") from exc
    finally:
        conn.close()
    return response.status, response_headers, body_text


def shortener_request(method: str, url: str, body: bytes | None = None, headers=None):
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise RuntimeError("Shortener request URL is invalid.")
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    connection_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
    request_headers = {"User-Agent": "GLiNetUnofficialDiscordBot/1.0"}
    if headers:
        request_headers.update(headers)

    conn = connection_cls(parsed.netloc, timeout=SHORTENER_TIMEOUT_SECONDS)
    try:
        conn.request(method=method, url=path, body=body, headers=request_headers)
        response = conn.getresponse()
        response_headers = {name.lower(): value for name, value in response.getheaders()}
        response_body = response.read().decode("utf-8", errors="ignore")
        return response.status, response_headers, response_body
    except OSError as exc:
        raise RuntimeError(f"Shortener request failed: {exc}") from exc
    finally:
        conn.close()


def create_short_url(target_url: str):
    payload = urllib.parse.urlencode({"short": target_url}).encode("utf-8")
    status, _, response_body = shortener_request(
        method="POST",
        url=f"{SHORTENER_BASE_URL}/",
        body=payload,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    if status >= 400:
        raise RuntimeError(f"Shortener returned HTTP {status}.")
    match = SHORT_CODE_REGEX.search(response_body)
    if not match:
        raise RuntimeError("Shortener did not return a short code.")
    short_code = match.group(1)
    short_url = f"{SHORTENER_BASE_URL}/{short_code}"
    return short_code, short_url


def expand_short_url(short_url: str):
    status, headers, _ = shortener_request(method="GET", url=short_url)
    if status in {301, 302, 303, 307, 308}:
        location = headers.get("location")
        if not location:
            raise RuntimeError("Shortener redirect did not include a Location header.")
        return urllib.parse.urljoin(short_url, location)
    if status == 404:
        raise RuntimeError("Short code not found.")
    if status >= 400:
        raise RuntimeError(f"Shortener returned HTTP {status}.")
    raise RuntimeError("Shortener did not return a redirect target.")


def fetch_random_puppy_image_url():
    status, _, body_text = fetch_text_url(
        PUPPY_IMAGE_API_URL,
        timeout_seconds=PUPPY_IMAGE_TIMEOUT_SECONDS,
        accept="application/json",
    )
    if status >= 400:
        raise RuntimeError(f"Puppy API returned HTTP {status}.")
    try:
        parsed_body = json.loads(body_text)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Puppy API returned invalid JSON.") from exc
    if not isinstance(parsed_body, dict):
        raise RuntimeError("Puppy API returned an unexpected payload.")
    image_url = parsed_body.get("message")
    if not isinstance(image_url, str):
        raise RuntimeError("Puppy API response did not include an image URL.")
    parsed_image_url = urllib.parse.urlparse(image_url)
    if parsed_image_url.scheme not in {"http", "https"} or not parsed_image_url.netloc:
        raise RuntimeError("Puppy API returned an invalid image URL.")
    return image_url


def fetch_random_meme_payload():
    status, _, body_text = fetch_text_url(
        "https://meme-api.com/gimme",
        timeout_seconds=PUPPY_IMAGE_TIMEOUT_SECONDS,
        accept="application/json",
    )
    if status >= 400:
        raise RuntimeError(f"Meme API returned HTTP {status}.")
    try:
        parsed_body = json.loads(body_text)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Meme API returned invalid JSON.") from exc
    if not isinstance(parsed_body, dict):
        raise RuntimeError("Meme API returned an unexpected payload.")
    title = str(parsed_body.get("title") or "").strip() or "Random Meme"
    image_url = str(parsed_body.get("url") or "").strip()
    post_url = str(parsed_body.get("postLink") or "").strip()
    subreddit = str(parsed_body.get("subreddit") or "").strip()
    parsed_image_url = urllib.parse.urlparse(image_url)
    if parsed_image_url.scheme not in {"http", "https"} or not parsed_image_url.netloc:
        raise RuntimeError("Meme API response did not include a valid image URL.")
    return {
        "title": title,
        "image_url": image_url,
        "post_url": post_url,
        "subreddit": subreddit,
    }


def fetch_dad_joke_text():
    status, _, body_text = fetch_text_url(
        "https://icanhazdadjoke.com/",
        timeout_seconds=PUPPY_IMAGE_TIMEOUT_SECONDS,
        accept="application/json",
    )
    if status >= 400:
        raise RuntimeError(f"Dad joke API returned HTTP {status}.")
    try:
        parsed_body = json.loads(body_text)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Dad joke API returned invalid JSON.") from exc
    if not isinstance(parsed_body, dict):
        raise RuntimeError("Dad joke API returned an unexpected payload.")
    joke = str(parsed_body.get("joke") or "").strip()
    if not joke:
        raise RuntimeError("Dad joke API did not return a joke.")
    return joke


def normalize_youtube_channel_url(raw_url: str):
    value = str(raw_url or "").strip()
    if not value:
        raise ValueError("YouTube channel URL is required.")
    if "://" not in value:
        value = f"https://{value}"
    parsed = urllib.parse.urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Invalid YouTube URL.")
    host = parsed.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    if host != "youtube.com":
        raise ValueError("YouTube URL must be on youtube.com.")
    if not parsed.path or parsed.path == "/":
        raise ValueError("YouTube URL must include a channel path.")
    return urllib.parse.urlunparse((parsed.scheme, parsed.netloc, parsed.path.rstrip("/"), "", parsed.query, ""))


def resolve_youtube_channel_id(source_url: str):
    normalized_url = normalize_youtube_channel_url(source_url)
    parsed = urllib.parse.urlparse(normalized_url)
    path_parts = [part for part in parsed.path.split("/") if part]
    if len(path_parts) >= 2 and path_parts[0] == "channel":
        direct_channel_id = path_parts[1]
        if YOUTUBE_CHANNEL_ID_PATTERN.fullmatch(direct_channel_id):
            return direct_channel_id
    if parsed.path == "/feeds/videos.xml":
        query_values = urllib.parse.parse_qs(parsed.query)
        channel_id = query_values.get("channel_id", [""])[0]
        if YOUTUBE_CHANNEL_ID_PATTERN.fullmatch(channel_id):
            return channel_id
    status, _, body_text = fetch_text_url(
        normalized_url,
        timeout_seconds=YOUTUBE_REQUEST_TIMEOUT_SECONDS,
        accept="text/html",
    )
    if status >= 400:
        raise RuntimeError(f"YouTube channel page returned HTTP {status}.")
    for pattern in YOUTUBE_CHANNEL_ID_META_PATTERNS:
        match = pattern.search(body_text)
        if match:
            return match.group(1)
    raise RuntimeError("Unable to resolve YouTube channel ID from URL.")


def fetch_latest_youtube_video(channel_id: str):
    if not YOUTUBE_CHANNEL_ID_PATTERN.fullmatch(channel_id):
        raise YouTubeFeedError("Invalid YouTube channel ID.", disable_subscription=True)
    feed_url = f"https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}"
    try:
        status, _, body_text = fetch_text_url(
            feed_url,
            timeout_seconds=YOUTUBE_REQUEST_TIMEOUT_SECONDS,
            accept="application/atom+xml",
        )
    except RuntimeError as exc:
        if str(exc).startswith("Request failed:"):
            raise YouTubeFeedError(str(exc)) from exc
        raise
    if status >= 400:
        raise build_youtube_feed_error(status)
    try:
        root = ET.fromstring(body_text)
    except ET.ParseError as exc:
        raise YouTubeFeedError("YouTube feed returned invalid XML.") from exc
    ns = {
        "atom": "http://www.w3.org/2005/Atom",
        "yt": "http://www.youtube.com/xml/schemas/2015",
    }
    channel_title = root.findtext("atom:title", default="Unknown Channel", namespaces=ns).strip()
    entry = root.find("atom:entry", ns)
    if entry is None:
        raise YouTubeFeedError("YouTube feed has no entries.")
    video_id = entry.findtext("yt:videoId", default="", namespaces=ns).strip()
    video_title = entry.findtext("atom:title", default="Untitled", namespaces=ns).strip()
    published_at = entry.findtext("atom:published", default="", namespaces=ns).strip()
    link_el = entry.find("atom:link[@rel='alternate']", ns)
    video_url = link_el.get("href", "").strip() if link_el is not None else ""
    if not video_url and video_id:
        video_url = f"https://www.youtube.com/watch?v={video_id}"
    if not video_id:
        raise YouTubeFeedError("YouTube feed entry is missing video ID.")
    if not video_url:
        raise YouTubeFeedError("YouTube feed entry is missing video URL.")
    thumbnail_url = f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"
    return {
        "channel_id": channel_id,
        "channel_title": channel_title,
        "video_id": video_id,
        "video_title": video_title,
        "video_url": video_url,
        "thumbnail_url": thumbnail_url,
        "published_at": published_at,
    }


def resolve_youtube_subscription_seed(source_url: str):
    normalized_url = normalize_youtube_channel_url(source_url)
    channel_id = resolve_youtube_channel_id(normalized_url)
    latest = fetch_latest_youtube_video(channel_id)
    return {
        "source_url": normalized_url,
        "channel_id": channel_id,
        "channel_title": latest["channel_title"],
        "last_video_id": latest["video_id"],
        "last_video_title": latest["video_title"],
        "last_published_at": latest["published_at"],
    }


def normalize_linkedin_profile_url(raw_url: str):
    value = str(raw_url or "").strip()
    if not value:
        raise ValueError("LinkedIn profile URL is required.")
    if "://" not in value:
        value = f"https://{value}"
    parsed = urllib.parse.urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Invalid LinkedIn URL.")
    host = parsed.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    if host != "linkedin.com":
        raise ValueError("LinkedIn URL must use linkedin.com.")
    normalized_path = (parsed.path or "").rstrip("/") or "/"
    if normalized_path.endswith("/posts"):
        normalized_path = normalized_path[:-6] or "/"
    if not LINKEDIN_PROFILE_PATH_PATTERN.fullmatch(normalized_path):
        raise ValueError("LinkedIn URL must point to a public LinkedIn page such as /in/<name>, /company/<name>, or /showcase/<name>.")
    return urllib.parse.urlunparse(("https", "www.linkedin.com", normalized_path, "", "", ""))


def _iter_linkedin_jsonld_objects(payload):
    if isinstance(payload, dict):
        yield payload
        for value in payload.values():
            yield from _iter_linkedin_jsonld_objects(value)
    elif isinstance(payload, list):
        for item in payload:
            yield from _iter_linkedin_jsonld_objects(item)


def _extract_linkedin_post_id(post_url: str):
    text = str(post_url or "").strip()
    if not text:
        return ""
    match = re.search(r"activity[:\-](\d+)", text)
    if match:
        return match.group(1)
    match = re.search(r"ugcPost[:\-](\d+)", text)
    if match:
        return match.group(1)
    return text


def _clean_linkedin_post_text(raw_text: str):
    text = unescape(str(raw_text or ""))
    if not text:
        return ""
    return re.sub(r"\s+", " ", text).strip()


class LinkedInRateLimitedError(RuntimeError):
    """Raised when LinkedIn answers with HTTP 429 (Too Many Requests).

    Carries the server's ``Retry-After`` hint in seconds when one is supplied, so
    the poller can wait exactly as long as LinkedIn asks instead of guessing.
    ``retry_after_seconds`` is ``None`` when the header was absent or unparseable.
    Subclasses RuntimeError so existing handlers keep catching it.
    """

    def __init__(self, retry_after_seconds: float | None = None, status_code: int = 429):
        self.retry_after_seconds = retry_after_seconds
        self.status_code = int(status_code)
        if retry_after_seconds is not None:
            message = f"LinkedIn rate limited the request (HTTP 429); retry after {retry_after_seconds:.0f}s."
        else:
            message = "LinkedIn rate limited the request (HTTP 429)."
        super().__init__(message)


def _parse_retry_after_seconds(raw_value: str | None) -> float | None:
    """Parse a ``Retry-After`` header into seconds, or None if unusable.

    The header is either delta-seconds or an HTTP-date. Only the numeric form is
    honoured here; an HTTP-date needs a clock comparison that the sleep path does
    not use, and LinkedIn sends the numeric form.
    """
    text = str(raw_value or "").strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except (TypeError, ValueError):
        return None
    if seconds != seconds or seconds in (float("inf"), float("-inf")):  # NaN / inf
        return None
    if seconds < 0:
        return None
    return seconds


def _fetch_with_retry(url: str, *, timeout: int, max_retries: int = 3):
    """Fetch a URL with automatic retry on transient DNS/network errors.

    Uses urllib3's Retry mechanism with exponential backoff to handle
    temporary DNS resolution failures and connection issues.
    """
    session = requests.Session()
    retry_strategy = urllib3.Retry(
        total=max_retries,
        backoff_factor=1,
        status_forcelist=[502, 503, 504],
        allowed_methods=frozenset(["GET", "HEAD"]),
    )
    adapter = requests.adapters.HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    response = session.get(
        url,
        timeout=timeout,
        headers={
            "User-Agent": LINKEDIN_REQUEST_USER_AGENT,
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-US,en;q=0.9",
            "Cache-Control": "no-cache",
        },
    )
    response.close()
    return response


def fetch_linkedin_profile_posts(source_url: str):
    normalized_url = normalize_linkedin_profile_url(source_url)
    response = _fetch_with_retry(
        normalized_url,
        timeout=LINKEDIN_REQUEST_TIMEOUT_SECONDS,
    )
    if response.status_code == 429:
        raise LinkedInRateLimitedError(
            retry_after_seconds=_parse_retry_after_seconds(
                response.headers.get("Retry-After")
            ),
            status_code=response.status_code,
        )
    if response.status_code >= 400:
        raise RuntimeError(f"LinkedIn profile page returned HTTP {response.status_code}.")
    final_url = str(response.url or "")
    final_parsed = urllib.parse.urlparse(final_url)
    final_host = (final_parsed.netloc or "").lower()
    if final_host.startswith("www."):
        final_host = final_host[4:]
    if final_host and final_host != "linkedin.com":
        raise RuntimeError("LinkedIn redirected the profile request to an unexpected host.")
    if "/uas/login" in final_url or "/signup/" in final_url:
        raise RuntimeError("LinkedIn redirected the profile request to sign-in. Make sure the profile is public.")

    page_html = response.text
    profile_name = ""
    meta_match = re.search(r'<meta[^>]+property="og:title"[^>]+content="([^"]+)"', page_html, re.IGNORECASE)
    if meta_match:
        profile_name = _clean_linkedin_post_text(meta_match.group(1).split(" | LinkedIn", 1)[0].split(" - ", 1)[0])

    posts = []
    seen_urls = set()
    script_matches = re.findall(
        r'<script[^>]+type="application/ld\+json"[^>]*>\s*(.*?)\s*</script>',
        page_html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    for raw_script in script_matches:
        payload_text = unescape(str(raw_script or "")).strip()
        if not payload_text:
            continue
        try:
            parsed_payload = json.loads(payload_text)
        except json.JSONDecodeError:
            continue
        for item in _iter_linkedin_jsonld_objects(parsed_payload):
            if not isinstance(item, dict):
                continue
            item_type = str(item.get("@type") or "").strip()
            if item_type != "DiscussionForumPosting":
                continue
            post_url = str(item.get("mainEntityOfPage") or item.get("url") or "").strip()
            if not LINKEDIN_POST_URL_PATTERN.fullmatch(post_url):
                continue
            if post_url in seen_urls:
                continue
            seen_urls.add(post_url)
            author = item.get("author")
            author_name = ""
            if isinstance(author, dict):
                author_name = _clean_linkedin_post_text(author.get("name") or "")
            posts.append(
                {
                    "post_id": _extract_linkedin_post_id(post_url),
                    "post_url": post_url,
                    "text": _clean_linkedin_post_text(item.get("text") or item.get("headline") or ""),
                    "published_at": str(item.get("datePublished") or item.get("dateCreated") or "").strip(),
                    "profile_name": author_name or profile_name or "LinkedIn Profile",
                }
            )

    if not posts:
        fallback_urls = re.findall(r'https://www\.linkedin\.com/posts/[^"\']+', page_html)
        for fallback_url in fallback_urls:
            cleaned_url = unescape(fallback_url).split("?", 1)[0]
            if cleaned_url in seen_urls or not LINKEDIN_POST_URL_PATTERN.fullmatch(cleaned_url):
                continue
            seen_urls.add(cleaned_url)
            posts.append(
                {
                    "post_id": _extract_linkedin_post_id(cleaned_url),
                    "post_url": cleaned_url,
                    "text": "",
                    "published_at": "",
                    "profile_name": profile_name or "LinkedIn Profile",
                }
            )

    posts.sort(key=lambda item: (str(item.get("published_at") or ""), str(item.get("post_url") or "")), reverse=True)
    return {
        "source_url": normalized_url,
        "profile_name": profile_name or (posts[0]["profile_name"] if posts else "LinkedIn Profile"),
        "posts": posts,
    }


def resolve_linkedin_subscription_seed(source_url: str):
    resolved = fetch_linkedin_profile_posts(source_url)
    latest_post = resolved["posts"][0] if resolved["posts"] else None
    return {
        "source_url": resolved["source_url"],
        "profile_name": resolved["profile_name"],
        "last_post_id": str(latest_post.get("post_id") or "") if latest_post else "",
        "last_post_url": str(latest_post.get("post_url") or "") if latest_post else "",
        "last_post_text": str(latest_post.get("text") or "") if latest_post else "",
        "last_published_at": str(latest_post.get("published_at") or "") if latest_post else "",
    }


def fetch_beta_testing_programs(source_url: str = ""):
    return fetch_beta_testing_programs_impl(
        source_url,
        fallback_url=BETA_PROGRAM_PAGE_URL,
        request_timeout_seconds=BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS,
        request_user_agent=BETA_PROGRAM_REQUEST_USER_AGENT,
    )


def resolve_beta_program_subscription_seed(source_url: str = ""):
    resolved = fetch_beta_testing_programs(source_url)
    return {
        "source_url": resolved["source_url"],
        "source_name": resolved["source_name"],
        "last_snapshot_json": serialize_beta_program_snapshot(resolved["programs"]),
    }


async def validate_discord_invite_for_guild_async(guild_id: int, invite_input: str):
    normalized_invite_code = normalize_discord_invite_code(invite_input)
    if normalized_invite_code is None:
        return {"ok": False, "error": "Invite must be a valid Discord invite URL or code."}

    try:
        invite = await bot.fetch_invite(normalized_invite_code)
    except discord.NotFound:
        return {"ok": False, "error": "That Discord invite does not exist or is no longer valid."}
    except discord.HTTPException:
        logger.exception("Discord invite validation failed for guild %s", guild_id)
        return {"ok": False, "error": "Discord could not validate that invite right now. Try again."}

    invite_guild = getattr(invite, "guild", None)
    if invite_guild is None or int(invite_guild.id) != int(guild_id):
        return {"ok": False, "error": "That invite does not belong to this Discord server."}

    return {
        "ok": True,
        "invite_code": str(invite.code),
        "invite_url": str(invite.url),
    }


def validate_discord_invite_for_guild(guild_id: int, invite_input: str):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}

    future = asyncio.run_coroutine_threadsafe(
        validate_discord_invite_for_guild_async(normalize_target_guild_id(guild_id), invite_input),
        loop,
    )
    try:
        return future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while validating the Discord invite."}
    except Exception:
        logger.exception("Unexpected failure while validating Discord invite for guild %s", guild_id)
        return {"ok": False, "error": "Unexpected error while validating that invite."}


async def validate_reaction_role_message_for_guild_async(guild_id: int, channel_id: int, message_id: int):
    safe_guild_id = normalize_target_guild_id(guild_id)
    guild = bot.get_guild(safe_guild_id)
    if guild is None:
        return {"ok": False, "error": "That Discord server is not available yet."}

    try:
        safe_channel_id = int(channel_id)
        safe_message_id = int(message_id)
    except (TypeError, ValueError):
        return {"ok": False, "error": "Channel and message must be valid IDs."}

    channel = guild.get_channel(safe_channel_id)
    if channel is None or not hasattr(channel, "fetch_message"):
        return {"ok": False, "error": "Choose a valid text channel."}

    try:
        message = await channel.fetch_message(safe_message_id)
    except discord.NotFound:
        return {"ok": False, "error": "That message could not be found in the selected channel."}
    except discord.Forbidden:
        return {"ok": False, "error": "I do not have permission to read that channel."}
    except discord.HTTPException:
        logger.exception("Discord message validation failed for guild %s", safe_guild_id)
        return {"ok": False, "error": "Discord could not validate that message right now. Try again."}

    return {
        "ok": True,
        "message_url": str(getattr(message, "jump_url", "")),
    }


def validate_reaction_role_message_for_guild(guild_id: int, channel_id: int, message_id: int):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}

    future = asyncio.run_coroutine_threadsafe(
        validate_reaction_role_message_for_guild_async(normalize_target_guild_id(guild_id), channel_id, message_id),
        loop,
    )
    try:
        return future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while validating the Discord message."}
    except Exception:
        logger.exception("Unexpected failure while validating Discord message for guild %s", guild_id)
        return {"ok": False, "error": "Unexpected error while validating that message."}


def resolve_reaction_emoji_for_discord(guild: discord.Guild, raw_emoji: str):
    normalized = normalize_reaction_role_emoji(raw_emoji)
    if not normalized:
        return raw_emoji
    emoji_key = normalized["emoji_key"]
    emoji_text = normalized["emoji_text"]
    if emoji_key.startswith("unicode:"):
        candidate = emoji_key[len("unicode:"):]
        # A shortcode the tables cannot resolve, or free text typed into the emoji
        # field, still normalises to a "unicode:" key. Returning it here made
        # add_reaction() fail with 400 "In emoji_id: Value \"\" is not snowflake"
        # AFTER the message had already been posted, leaving an unusable prompt.
        if not is_usable_reaction_emoji(candidate):
            return None
        return candidate
    elif emoji_key.startswith("custom:"):
        emoji_id = int(emoji_key[len("custom:"):])
        custom_emoji = guild.get_emoji(emoji_id) if hasattr(guild, "get_emoji") else discord.utils.get(guild.emojis, id=emoji_id)
        if custom_emoji is not None:
            return custom_emoji
        try:
            return discord.PartialEmoji.from_str(emoji_text)
        except Exception:
            return None
    return raw_emoji


async def post_reaction_role_message_for_guild_async(
    guild_id: int,
    channel_id: int,
    message_content: str,
    pairs: list[dict],
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    guild = bot.get_guild(safe_guild_id)
    if guild is None:
        return {"ok": False, "error": "That Discord server is not available yet."}

    channel = guild.get_channel(int(channel_id))
    if channel is None or not hasattr(channel, "send"):
        return {"ok": False, "error": "The selected text channel was not found or is not a text channel."}

    bot_member = guild.me or guild.get_member(bot.user.id if bot.user else 0)
    if bot_member is None:
        return {"ok": False, "error": "Bot member is not available in that server."}

    if not bot_member.guild_permissions.manage_roles:
        return {"ok": False, "error": "The bot lacks the 'Manage Roles' permission in this server."}

    channel_perms = channel.permissions_for(bot_member)
    if not channel_perms.send_messages:
        return {"ok": False, "error": "The bot does not have permission to send messages in that channel."}
    if not channel_perms.add_reactions:
        return {"ok": False, "error": "The bot does not have permission to add reactions in that channel."}

    # Verify roles exist and can be managed by the bot
    for pair in pairs:
        role_id = int(pair.get("role_id") or 0)
        role = guild.get_role(role_id)
        if role is None:
            return {"ok": False, "error": f"Role ID {role_id} was not found in this server."}
        if role.managed:
            return {"ok": False, "error": f"Role '{role.name}' is managed by an integration and cannot be assigned."}
        if role == guild.default_role:
            return {"ok": False, "error": "Cannot assign the @everyone default role."}
        if bot_member.top_role <= role:
            return {
                "ok": False,
                "error": f"Role '{role.name}' is higher than or equal to the bot's top role ({bot_member.top_role.name}). Move the bot's role higher in Discord Server Settings > Roles.",
            }

    # Resolve and validate every emoji BEFORE posting. A message that goes out without
    # its reactions is a broken reaction-role prompt that no member can use, so an
    # unusable emoji must stop the post rather than follow it.
    resolved_pairs = []
    for pair in pairs:
        raw_emoji = str(pair.get("emoji") or "").strip()
        if not raw_emoji:
            continue
        reaction_obj = resolve_reaction_emoji_for_discord(guild, raw_emoji)
        if reaction_obj is None:
            return {
                "ok": False,
                "error": (
                    f"Emoji '{raw_emoji}' is not a recognised emoji, Discord shortcode, or custom emoji. "
                    "Paste the emoji itself (for example \U0001f3ae) or use a custom emoji in the <:name:id> form."
                ),
            }
        resolved_pairs.append((pair, reaction_obj))

    if not resolved_pairs:
        return {"ok": False, "error": "Please configure at least one emoji and role connection."}

    try:
        sent_message = await channel.send(message_content)
    except discord.Forbidden:
        return {"ok": False, "error": "Discord rejected message send (permission denied)."}
    except discord.HTTPException as exc:
        logger.exception("Failed sending reaction role message in channel %s", channel_id)
        return {"ok": False, "error": f"Discord error while sending message: {exc}"}

    saved_count = 0
    failed_emojis = []

    # 1. Save all mappings first and refresh cache so instant reactions from members are matched
    for pair in pairs:
        raw_emoji = str(pair.get("emoji") or "").strip()
        role_id = int(pair.get("role_id") or 0)
        if not raw_emoji or role_id <= 0:
            continue
        try:
            save_reaction_role_mapping(
                channel_id=channel.id,
                message_id=sent_message.id,
                emoji=raw_emoji,
                role_id=role_id,
                guild_id=safe_guild_id,
                status="active",
            )
            saved_count += 1
        except Exception:
            logger.exception("Failed to save reaction role mapping for message %s, emoji %s", sent_message.id, raw_emoji)

    _refresh_reaction_role_cache_for_guild(safe_guild_id)

    # 2. Add reactions to the message (emoji objects already validated above)
    for pair, reaction_obj in resolved_pairs:
        raw_emoji = str(pair.get("emoji") or "").strip()
        try:
            await sent_message.add_reaction(reaction_obj)
        except (discord.Forbidden, discord.HTTPException) as exc:
            logger.warning("Could not add reaction %s to message %s: %s", raw_emoji, sent_message.id, exc)
            failed_emojis.append(raw_emoji)

    return {
        "ok": True,
        "message_id": sent_message.id,
        "channel_id": channel.id,
        "jump_url": str(getattr(sent_message, "jump_url", "")),
        "saved_count": saved_count,
        "failed_emojis": failed_emojis,
    }


def post_reaction_role_message_for_guild(
    guild_id: int,
    channel_id: int,
    message_content: str,
    pairs: list[dict],
):
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return {"ok": False, "error": "Bot loop is not running yet."}

    future = asyncio.run_coroutine_threadsafe(
        post_reaction_role_message_for_guild_async(
            normalize_target_guild_id(guild_id),
            channel_id=channel_id,
            message_content=message_content,
            pairs=pairs,
        ),
        loop,
    )
    try:
        return future.result(timeout=WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS)
    except concurrent.futures.TimeoutError:
        future.cancel()
        return {"ok": False, "error": "Timed out while posting the reaction role message to Discord."}
    except Exception:
        logger.exception("Unexpected failure while posting reaction role message for guild %s", guild_id)
        return {"ok": False, "error": "Unexpected error while posting reaction role message."}


def get_feed_web_callbacks():
    global feed_web_callbacks
    if feed_web_callbacks is None:
        feed_web_callbacks = FeedWebCallbacks(
            normalize_target_guild_id=normalize_target_guild_id,
            normalize_reddit_subreddit_name=normalize_reddit_subreddit_name,
            list_reddit_feed_subscriptions=list_reddit_feed_subscriptions,
            get_reddit_feed_subscription=get_reddit_feed_subscription,
            create_reddit_feed_subscription=create_reddit_feed_subscription,
            update_reddit_feed_subscription=update_reddit_feed_subscription,
            set_reddit_feed_subscription_enabled=set_reddit_feed_subscription_enabled,
            delete_reddit_feed_subscription=delete_reddit_feed_subscription,
            list_reddit_auto_respond_rules=list_reddit_auto_respond_rules,
            get_reddit_auto_respond_rule=get_reddit_auto_respond_rule,
            create_reddit_auto_respond_rule=create_reddit_auto_respond_rule,
            update_reddit_auto_respond_rule=update_reddit_auto_respond_rule,
            set_reddit_auto_respond_rule_enabled=set_reddit_auto_respond_rule_enabled,
            delete_reddit_auto_respond_rule=delete_reddit_auto_respond_rule,
            list_youtube_subscriptions=list_youtube_subscriptions,
            get_youtube_subscription=get_youtube_subscription,
            create_or_update_youtube_subscription=create_or_update_youtube_subscription,
            update_youtube_subscription=update_youtube_subscription,
            delete_youtube_subscription=delete_youtube_subscription,
            list_linkedin_subscriptions=list_linkedin_subscriptions,
            get_linkedin_subscription=get_linkedin_subscription,
            create_or_update_linkedin_subscription=create_or_update_linkedin_subscription,
            update_linkedin_subscription=update_linkedin_subscription,
            delete_linkedin_subscription=delete_linkedin_subscription,
            list_beta_program_subscriptions=list_beta_program_subscriptions,
            create_or_update_beta_program_subscription=create_or_update_beta_program_subscription,
            delete_beta_program_subscription=delete_beta_program_subscription,
            resolve_youtube_subscription_seed=resolve_youtube_subscription_seed,
            resolve_linkedin_subscription_seed=resolve_linkedin_subscription_seed,
            resolve_beta_program_subscription_seed=resolve_beta_program_subscription_seed,
            record_action_safe=record_action_safe,
            build_web_actor_audit_label=build_web_actor_audit_label,
            truncate_log_text=truncate_log_text,
            logger=logger,
            bot=bot,
            discord=discord,
            beta_program_page_url=BETA_PROGRAM_PAGE_URL,
            truthy_env_values=TRUTHY_ENV_VALUES,
        )
    return feed_web_callbacks


def get_forum_tag_web_callbacks():
    global forum_tag_web_callbacks
    if forum_tag_web_callbacks is None:
        forum_tag_web_callbacks = ForumTagWebCallbacks(
            normalize_target_guild_id=normalize_target_guild_id,
            normalize_forum_tag_name=normalize_forum_tag_name,
            list_forum_tag_subscriptions=list_forum_tag_subscriptions,
            get_forum_tag_subscription=get_forum_tag_subscription,
            fetch_forum_tag_options=fetch_forum_tag_options,
            fetch_forum_category_options=fetch_forum_category_options,
            create_forum_tag_subscription=create_forum_tag_subscription,
            update_forum_tag_subscription=update_forum_tag_subscription,
            set_forum_tag_subscription_enabled=set_forum_tag_subscription_enabled,
            delete_forum_tag_subscription=delete_forum_tag_subscription,
            record_action_safe=record_action_safe,
            build_web_actor_audit_label=build_web_actor_audit_label,
            truncate_log_text=truncate_log_text,
            logger=logger,
        )
    return forum_tag_web_callbacks


def get_role_access_web_callbacks():
    global role_access_web_callbacks
    if role_access_web_callbacks is None:
        role_access_web_callbacks = RoleAccessWebCallbacks(
            normalize_target_guild_id=normalize_target_guild_id,
            normalize_role_access_code=normalize_role_access_code,
            normalize_discord_invite_code=normalize_discord_invite_code,
            list_role_access_mappings=list_role_access_mappings,
            upsert_role_access_mapping=save_role_access_mapping,
            set_role_access_mapping_status=set_role_access_mapping_status,
            build_web_actor_audit_label=build_web_actor_audit_label,
            record_action_safe=record_action_safe,
            truncate_log_text=truncate_log_text,
            logger=logger,
            validate_invite_for_guild=validate_discord_invite_for_guild,
        )
    return role_access_web_callbacks


def _refresh_reaction_role_cache_for_guild(guild_id: int | None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    reaction_roles_by_guild[safe_guild_id] = load_reaction_roles_impl(get_db_connection, db_lock, guild_id=safe_guild_id).get(safe_guild_id, {})


def save_reaction_role_mapping(
    channel_id,
    message_id,
    emoji,
    role_id,
    *,
    guild_id: int | None = None,
    status: str = "active",
    created_at: str | None = None,
    emoji_text: str | None = None,
):
    safe_guild_id = normalize_target_guild_id(guild_id)
    normalized_emoji = normalize_reaction_role_emoji(emoji)
    if normalized_emoji is None:
        raise ValueError("Emoji is required.")
    save_reaction_role_mapping_impl(
        get_db_connection,
        db_lock,
        safe_guild_id,
        channel_id=int(channel_id),
        message_id=int(message_id),
        emoji=emoji,
        role_id=int(role_id),
        status=status,
        created_at=created_at,
        emoji_text=emoji_text if emoji_text is not None else normalized_emoji["emoji_text"],
    )
    _refresh_reaction_role_cache_for_guild(safe_guild_id)


def list_reaction_role_mappings(guild_id: int | None = None):
    return list_reaction_role_mappings_impl(get_db_connection, db_lock, guild_id=guild_id)


def set_reaction_role_mapping_status(guild_id: int | None, *, message_id: int, emoji: str, status: str):
    safe_guild_id = normalize_target_guild_id(guild_id)
    updated = set_reaction_role_mapping_status_impl(get_db_connection, db_lock, safe_guild_id, message_id=message_id, emoji=emoji, status=status)
    if updated:
        _refresh_reaction_role_cache_for_guild(safe_guild_id)
    return updated


def delete_reaction_role_mapping(guild_id: int | None, *, message_id: int, emoji: str):
    safe_guild_id = normalize_target_guild_id(guild_id)
    deleted = delete_reaction_role_mapping_impl(get_db_connection, db_lock, safe_guild_id, message_id=message_id, emoji=emoji)
    if deleted:
        _refresh_reaction_role_cache_for_guild(safe_guild_id)
    return deleted


def run_web_get_reaction_roles(guild_id: int):
    return get_reaction_roles_web_callbacks().run_web_get_reaction_roles(guild_id)


def run_web_manage_reaction_roles(payload: dict, actor_email: str, guild_id: int):
    return get_reaction_roles_web_callbacks().run_web_manage_reaction_roles(payload, actor_email, guild_id)


def get_reaction_roles_web_callbacks():
    global reaction_roles_web_callbacks
    if reaction_roles_web_callbacks is None:
        reaction_roles_web_callbacks = ReactionRolesWebCallbacks(
            normalize_target_guild_id=normalize_target_guild_id,
            normalize_reaction_role_emoji=normalize_reaction_role_emoji,
            normalize_reaction_role_message_id=normalize_reaction_role_message_id,
            list_reaction_role_mappings=list_reaction_role_mappings,
            save_reaction_role_mapping=save_reaction_role_mapping,
            set_reaction_role_mapping_status=set_reaction_role_mapping_status,
            delete_reaction_role_mapping=delete_reaction_role_mapping,
            build_web_actor_audit_label=build_web_actor_audit_label,
            record_action_safe=record_action_safe,
            truncate_log_text=truncate_log_text,
            logger=logger,
            validate_reaction_role_message_for_guild=validate_reaction_role_message_for_guild,
            post_reaction_role_message_for_guild=post_reaction_role_message_for_guild,
        )
    return reaction_roles_web_callbacks


def uptime_request_json(url: str):
    body_text = uptime_request_text(url)
    try:
        parsed_body = json.loads(body_text)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Uptime endpoint returned invalid JSON.") from exc
    if not isinstance(parsed_body, dict):
        raise RuntimeError("Uptime endpoint returned an unexpected response.")
    return parsed_body


def _uptime_request_auth_variants(api_key: str):
    normalized_api_key = str(api_key or "").strip()
    if not normalized_api_key:
        return [{}]
    basic_auth = base64.b64encode(f":{normalized_api_key}".encode()).decode("ascii")
    return [
        {"Authorization": f"Basic {basic_auth}"},
        {"Authorization": f"Bearer {normalized_api_key}"},
        {"X-API-Key": normalized_api_key},
    ]


def uptime_request_text(url: str, *, api_key: str = ""):
    last_status = 0
    auth_variants = _uptime_request_auth_variants(api_key)
    api_key_present = bool(str(api_key or "").strip())
    for auth_headers in auth_variants:
        try:
            with warnings.catch_warnings():
                if not UPTIME_STATUS_VERIFY_TLS:
                    warnings.simplefilter("ignore", urllib3.exceptions.InsecureRequestWarning)
                response = get(
                    url,
                    timeout=UPTIME_STATUS_TIMEOUT_SECONDS,
                    allow_redirects=True,
                    verify=UPTIME_STATUS_VERIFY_TLS,
                    headers={
                        "User-Agent": "GLiNetUnofficialDiscordBot/1.0",
                        "Accept": "application/json, text/plain;q=0.9, */*;q=0.8",
                        **auth_headers,
                    },
                )
        except requests.RequestException as exc:
            raise RuntimeError(f"Request failed: {exc}") from exc

        last_status = int(response.status_code)
        if last_status == 401 and api_key_present and auth_headers is not auth_variants[-1]:
            continue
        if last_status >= 400:
            raise_uptime_http_error(last_status, api_key_present=api_key_present)
        return response.text

    raise_uptime_http_error(last_status, api_key_present=api_key_present)


def fetch_uptime_snapshot():
    if not UPTIME_STATUS_SOURCE_MODE:
        raise RuntimeError("Configure a public Uptime Kuma status page or an authenticated Uptime Kuma instance first.")
    return fetch_uptime_snapshot_impl(
        config_url=UPTIME_API_CONFIG_URL,
        heartbeat_url=UPTIME_API_HEARTBEAT_URL,
        page_url=UPTIME_STATUS_PAGE_URL,
        instance_url=UPTIME_STATUS_INSTANCE_URL,
        api_key=UPTIME_STATUS_API_KEY,
        fetch_json=uptime_request_json,
        fetch_text=uptime_request_text,
    )


def format_uptime_summary(snapshot: dict):
    return trim_search_message(
        format_uptime_summary_impl(
            snapshot,
            page_url=UPTIME_STATUS_SOURCE_URL or UPTIME_STATUS_PAGE_URL or UPTIME_STATUS_INSTANCE_URL,
            truncate_text=truncate_log_text,
        )
    )


def load_uptime_status_monitor_state():
    raw_value = db_kv_get("uptime_status_monitor_state")
    if not raw_value:
        return {}
    try:
        parsed = json.loads(raw_value)
    except json.JSONDecodeError:
        logger.warning("Ignoring invalid uptime status monitor state payload in kv_store.")
        return {}
    return parsed if isinstance(parsed, dict) else {}


def save_uptime_status_monitor_state(state: dict):
    db_kv_set(
        "uptime_status_monitor_state",
        json.dumps(state or {}, sort_keys=True, separators=(",", ":")),
    )


async def resolve_uptime_status_notify_channel():
    if UPTIME_STATUS_NOTIFY_CHANNEL_ID <= 0:
        return None
    channel = bot.get_channel(UPTIME_STATUS_NOTIFY_CHANNEL_ID)
    if channel is None:
        try:
            channel = await bot.fetch_channel(UPTIME_STATUS_NOTIFY_CHANNEL_ID)
        except discord.NotFound:
            return None
        except discord.Forbidden:
            logger.warning("Uptime status notify channel %s is not accessible to the bot.", UPTIME_STATUS_NOTIFY_CHANNEL_ID)
            return None
        except discord.HTTPException:
            logger.exception("Failed to fetch uptime status notify channel %s", UPTIME_STATUS_NOTIFY_CHANNEL_ID)
            return None
    if isinstance(channel, (discord.TextChannel, discord.Thread)):
        return channel
    logger.warning("Uptime status notify channel %s is not a text/thread channel.", UPTIME_STATUS_NOTIFY_CHANNEL_ID)
    return None


def format_uptime_status_transition_message(snapshot: dict, newly_down: list[dict], recovered: list[dict]):
    title = str(snapshot.get("title") or "Uptime Status").strip()
    page_url = str(snapshot.get("page_url") or UPTIME_STATUS_SOURCE_URL or UPTIME_STATUS_PAGE_URL or UPTIME_STATUS_INSTANCE_URL).strip()
    lines = [f"📈 **{title} status change**"]
    if newly_down:
        lines.append("Newly down:")
        for monitor in newly_down[:10]:
            monitor_name = str(monitor.get("name") or "Unknown monitor").strip()
            uptime_value = monitor.get("uptime_24")
            if isinstance(uptime_value, (int, float)):
                lines.append(f"- 🔴 {monitor_name} ({uptime_value * 100:.1f}% 24h)")
            else:
                lines.append(f"- 🔴 {monitor_name}")
    if recovered:
        lines.append("Recovered:")
        for monitor in recovered[:10]:
            monitor_name = str(monitor.get("name") or "Unknown monitor").strip()
            lines.append(f"- 🟢 {monitor_name}")
    last_sample = str(snapshot.get("last_sample") or "").strip()
    if last_sample:
        lines.append(f"Last sample: `{last_sample}`")
    if page_url:
        lines.append(f"Page: <{page_url}>")
    return trim_discord_message("\n".join(lines))


async def check_uptime_status_once():
    if not UPTIME_STATUS_ENABLED or not UPTIME_STATUS_NOTIFY_ENABLED:
        return
    snapshot = await asyncio.to_thread(fetch_uptime_snapshot)
    monitors = snapshot.get("monitors") if isinstance(snapshot, dict) else None
    if not isinstance(monitors, list):
        return

    current_down = {}
    current_lookup = {}
    for monitor in monitors:
        if not isinstance(monitor, dict):
            continue
        monitor_id = str(monitor.get("id") or monitor.get("name") or "").strip()
        if not monitor_id:
            continue
        current_lookup[monitor_id] = dict(monitor)
        if str(monitor.get("status") or "").strip().lower() == "down":
            current_down[monitor_id] = {
                "name": str(monitor.get("name") or monitor_id).strip(),
                "uptime_24": monitor.get("uptime_24"),
            }

    state = load_uptime_status_monitor_state()
    previous_down = state.get("down") if isinstance(state.get("down"), dict) else None
    if previous_down is None:
        save_uptime_status_monitor_state(
            {
                "down": current_down,
                "last_sample": str(snapshot.get("last_sample") or "").strip(),
                "updated_at": datetime.now(UTC).isoformat(),
            }
        )
        logger.info("Uptime status alert baseline initialized with %d down monitor(s)", len(current_down))
        return

    newly_down = [
        current_lookup[monitor_id]
        for monitor_id in current_down
        if monitor_id not in previous_down
    ]
    recovered = [
        {"id": monitor_id, "name": str(previous_down[monitor_id].get("name") or monitor_id).strip()}
        for monitor_id in previous_down
        if monitor_id not in current_down
    ]

    save_uptime_status_monitor_state(
        {
            "down": current_down,
            "last_sample": str(snapshot.get("last_sample") or "").strip(),
            "updated_at": datetime.now(UTC).isoformat(),
        }
    )

    if not newly_down and not recovered:
        return

    channel = await resolve_uptime_status_notify_channel()
    if channel is None:
        logger.warning("Uptime status changes detected but notify channel is unavailable.")
        return
    await channel.send(format_uptime_status_transition_message(snapshot, newly_down, recovered))
    logger.info(
        "Uptime status posted %d down and %d recovered monitor(s) into channel %s",
        len(newly_down),
        len(recovered),
        channel.id,
    )


async def uptime_status_monitor_loop():
    if not UPTIME_STATUS_ENABLED or not UPTIME_STATUS_NOTIFY_ENABLED:
        logger.info("Uptime status monitor disabled.")
        return
    if not croniter.is_valid(UPTIME_STATUS_CHECK_SCHEDULE):
        logger.error("Uptime status monitor disabled: invalid UPTIME_STATUS_CHECK_SCHEDULE '%s'", UPTIME_STATUS_CHECK_SCHEDULE)
        return
    if UPTIME_STATUS_NOTIFY_CHANNEL_ID <= 0:
        logger.info("Uptime status monitor disabled: no notify channel configured.")
        return

    logger.info(
        "Uptime status monitor active: checking on cron '%s' (UTC)",
        UPTIME_STATUS_CHECK_SCHEDULE,
    )
    try:
        await check_uptime_status_once()
    except UptimeStatusAuthError as exc:
        # A missing API key is a configuration state, not a crash: the monitor idles by
        # design. WARNING keeps it visible without mislabelling it as a fault.
        logger.warning(
            "Uptime status monitor is idle: %s "
            "Set UPTIME_STATUS_API_KEY (or UPK_API_KEY_RANDY), or disable the monitor "
            "with UPTIME_STATUS_ENABLED=false.",
            exc,
        )
        return
    except Exception:
        logger.exception("Initial uptime status monitor check failed")

    while not bot.is_closed():
        now_utc = datetime.now(UTC)
        next_run_utc = croniter(UPTIME_STATUS_CHECK_SCHEDULE, now_utc).get_next(datetime)
        wait_seconds = max(1, int((next_run_utc - now_utc).total_seconds()))
        logger.debug("Next uptime status check scheduled for %s UTC", next_run_utc.isoformat())
        await asyncio.sleep(wait_seconds)
        try:
            await check_uptime_status_once()
        except UptimeStatusAuthError as exc:
            logger.warning(
                "Uptime status monitor is idle: %s "
                "Set UPTIME_STATUS_API_KEY (or UPK_API_KEY_RANDY), or disable the monitor "
                "with UPTIME_STATUS_ENABLED=false.",
                exc,
            )
            return
        except Exception:
            logger.exception("Uptime status monitor check failed")


def restart_uptime_status_monitor_task():
    global uptime_status_monitor_task
    if uptime_status_monitor_task is not None and not uptime_status_monitor_task.done():
        uptime_status_monitor_task.cancel()
    uptime_status_monitor_task = asyncio.create_task(uptime_status_monitor_loop(), name="uptime_status_monitor")


def schedule_uptime_status_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_uptime_status_monitor_task)


def parse_service_monitor_targets_config():
    return normalize_service_monitor_targets(
        SERVICE_MONITOR_TARGETS_JSON,
        default_timeout_seconds=SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS,
        default_channel_id=SERVICE_MONITOR_DEFAULT_CHANNEL_ID,
    )


def load_service_monitor_state():
    raw_value = db_kv_get("service_monitor_state")
    if not raw_value:
        return {}
    try:
        parsed = json.loads(raw_value)
    except json.JSONDecodeError:
        logger.warning("Ignoring invalid service monitor state payload in kv_store.")
        return {}
    return parsed if isinstance(parsed, dict) else {}


def save_service_monitor_state(state: dict):
    db_kv_set(
        "service_monitor_state",
        json.dumps(state or {}, sort_keys=True, separators=(",", ":")),
    )


async def resolve_service_monitor_channel(channel_id: int):
    if int(channel_id or 0) <= 0:
        return None
    channel = bot.get_channel(int(channel_id))
    if channel is None:
        try:
            channel = await bot.fetch_channel(int(channel_id))
        except discord.NotFound:
            return None
        except discord.Forbidden:
            logger.warning("Service monitor channel %s is not accessible to the bot.", channel_id)
            return None
        except discord.HTTPException:
            logger.exception("Failed to fetch service monitor channel %s", channel_id)
            return None
    if isinstance(channel, (discord.TextChannel, discord.Thread)):
        return channel
    logger.warning("Service monitor channel %s is not a text/thread channel.", channel_id)
    return None


def log_service_monitor_unavailable(reason_key: str, target_count: int):
    reason_messages = {
        "service_monitor_disabled": "service monitor is disabled",
        "invalid_schedule": "service monitor cron schedule is invalid",
        "invalid_targets": "service monitor targets configuration is invalid",
        "channel_not_configured": "service monitor channel is not configured",
        "channel_unavailable": "service monitor channel is unavailable",
    }
    normalized_reason_key = str(reason_key or "").split(":", 1)[-1]
    reason_text = reason_messages.get(normalized_reason_key, "service monitor is unavailable")
    now_ts = time.time()
    last_reason = service_monitor_warning_state.get("reason", "")
    last_logged_at = float(service_monitor_warning_state.get("last_logged_at", 0.0))
    if reason_key == last_reason and (now_ts - last_logged_at) < FIRMWARE_CHANNEL_WARNING_COOLDOWN_SECONDS:
        return
    service_monitor_warning_state["reason"] = reason_key
    service_monitor_warning_state["last_logged_at"] = now_ts
    logger.warning(
        "Service monitor paused: %s (default_channel_id=%s, configured_targets=%d).",
        reason_text,
        SERVICE_MONITOR_DEFAULT_CHANNEL_ID,
        target_count,
    )


async def check_service_monitors_once():
    if not SERVICE_MONITOR_ENABLED:
        return
    try:
        targets = parse_service_monitor_targets_config()
    except ValueError as exc:
        log_service_monitor_unavailable("invalid_targets", 0)
        logger.warning("%s", exc)
        return
    if not targets:
        return

    state = load_service_monitor_state()
    changed = False
    delivered = 0
    for target in targets:
        result = await asyncio.to_thread(run_service_monitor_check, target)
        monitor_id = str(target.get("id") or "")
        previous = state.get(monitor_id) if isinstance(state.get(monitor_id), dict) else {}
        previous_state = str(previous.get("state") or "").strip().lower()
        current_state = str(result.get("state") or "").strip().lower()
        state[monitor_id] = {
            "state": current_state,
            "status_code": int(result.get("status_code") or 0),
            "error": str(result.get("error") or "").strip(),
            "checked_at": str(result.get("checked_at") or "").strip(),
            "changed_at": (
                str(result.get("checked_at") or "").strip()
                if previous_state != current_state
                else str(previous.get("changed_at") or previous.get("checked_at") or result.get("checked_at") or "").strip()
            ),
        }
        changed = True

        if not previous_state or previous_state == current_state:
            continue

        channel = await resolve_service_monitor_channel(int(target.get("channel_id") or 0))
        if channel is None:
            log_service_monitor_unavailable("channel_unavailable", len(targets))
            continue

        try:
            await channel.send(format_service_monitor_transition_message(target, previous_state, result))
            delivered += 1
        except discord.Forbidden:
            logger.warning("No permission to post service monitor notification in channel %s", channel.id)
        except discord.HTTPException:
            logger.exception("Failed to post service monitor notification to channel %s", channel.id)

    if changed:
        save_service_monitor_state(state)
    if delivered > 0:
        service_monitor_warning_state["reason"] = ""
        service_monitor_warning_state["last_logged_at"] = 0.0


async def service_monitor_loop():
    if not SERVICE_MONITOR_ENABLED:
        logger.info("Service monitor disabled via SERVICE_MONITOR_ENABLED.")
        return
    if not croniter.is_valid(SERVICE_MONITOR_CHECK_SCHEDULE):
        logger.error("Service monitor disabled: invalid SERVICE_MONITOR_CHECK_SCHEDULE '%s'", SERVICE_MONITOR_CHECK_SCHEDULE)
        return
    try:
        targets = parse_service_monitor_targets_config()
    except ValueError as exc:
        logger.error("%s", exc)
        return
    if not targets:
        logger.info("Service monitor disabled: no targets configured.")
        return

    logger.info(
        "Service monitor active: checking %d target(s) on cron '%s' (UTC)",
        len(targets),
        SERVICE_MONITOR_CHECK_SCHEDULE,
    )
    await check_service_monitors_once()

    while not bot.is_closed():
        now_utc = datetime.now(UTC)
        next_run_utc = croniter(SERVICE_MONITOR_CHECK_SCHEDULE, now_utc).get_next(datetime)
        wait_seconds = max(1, int((next_run_utc - now_utc).total_seconds()))
        logger.debug("Next service monitor check scheduled for %s UTC", next_run_utc.isoformat())
        await asyncio.sleep(wait_seconds)
        await check_service_monitors_once()


def restart_service_monitor_task():
    global service_monitor_task
    if service_monitor_task is not None and not service_monitor_task.done():
        service_monitor_task.cancel()
    service_monitor_task = asyncio.create_task(service_monitor_loop(), name="service_monitor")


def schedule_service_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_service_monitor_task)


def read_recent_log_lines(path: str, max_lines: int):
    try:
        line_limit = max(10, min(400, int(max_lines)))
    except (TypeError, ValueError):
        line_limit = 100

    with open(path, encoding="utf-8", errors="replace") as handle:
        buffer = deque(handle, maxlen=line_limit)
    return sanitize_log_text("".join(buffer))


_server_event_dedup: dict[int, tuple[str, float]] = {}
_SERVER_EVENT_DEDUP_SECONDS = 3.0


async def send_server_event_log(guild: discord.Guild, event_name: str, details: str, actor: discord.abc.User | str | None = None):
    now = time.monotonic()
    dedup_key = f"{event_name}:{details}"
    last = _server_event_dedup.get(guild.id)
    if last and last[0] == dedup_key and (now - last[1]) < _SERVER_EVENT_DEDUP_SECONDS:
        logger.info("WEB_AUDIT suppress_duplicate event=%s guild_id=%s", event_name, guild.id)
        return
    _server_event_dedup[guild.id] = (dedup_key, now)
    if isinstance(actor, str):
        actor_text = actor.strip() or "system"
    elif actor is not None:
        if hasattr(actor, "mention"):
            # Logs are informational: show the actor by name, never ping them.
            actor_text = f"{actor} (`{actor.id}`)"
        else:
            actor_text = f"{actor} (`{getattr(actor, 'id', 'N/A')}`)"
    else:
        actor_text = "system"
    message = f"📌 **Server Event:** `{event_name}`\n**Actor:** {actor_text}\n{details}"
    record_action_safe(
        action=event_name,
        status="success",
        moderator=actor_text,
        target=str(guild.id),
        reason=truncate_log_text(details, max_length=500),
        guild_id=guild.id,
    )
    target_channel_id = get_effective_logging_channel_id(guild.id)
    record_bot_log_channel_message("server_event", target_channel_id, message)
    logger.info(
        "WEB_AUDIT log_dispatch event=%s expected_guild_id=%s resolved_channel_id=%s",
        event_name,
        guild.id,
        target_channel_id,
    )

    channel = await resolve_mod_log_channel(guild)
    if channel is None:
        logger.info(
            "WEB_AUDIT log_dispatch event=server_event expected_guild_id=%s resolved_channel_id=%s actual_channel_guild_id=%s sent=False",
            guild.id,
            target_channel_id,
            "None",
        )
        return False

    try:
        await channel.send(message, allowed_mentions=discord.AllowedMentions.none())
        logger.info(
            "WEB_AUDIT log_dispatch event=server_event expected_guild_id=%s resolved_channel_id=%s actual_channel_guild_id=%s sent=True",
            guild.id,
            target_channel_id,
            getattr(getattr(channel, "guild", None), "id", "unknown"),
        )
        return True
    except discord.Forbidden:
        logger.warning("No permission to send server event logs to channel %s", target_channel_id)
        return False
    except discord.HTTPException:
        logger.exception("Failed to send server event log for %s", event_name)
        return False


def normalize_release_notes_text(value: str):
    lines = []
    for raw_line in (value or "").splitlines():
        cleaned = re.sub(r"\s+", " ", raw_line).strip()
        if cleaned:
            lines.append(cleaned)
    return "\n".join(lines)


def load_firmware_seen_ids():
    initialized = db_kv_get("firmware_seen_initialized")
    if initialized != "1":
        return None
    with with_db() as conn:
        rows = conn.execute("SELECT entry_id FROM firmware_seen").fetchall()
    return {str(row["entry_id"]) for row in rows if row["entry_id"]}


def load_firmware_signature_map():
    raw_payload = db_kv_get("firmware_entry_signatures")
    if not raw_payload:
        return None
    try:
        parsed = json.loads(raw_payload)
    except (TypeError, ValueError):
        logger.warning("Firmware signature state is invalid JSON; rebuilding baseline.")
        return None
    if not isinstance(parsed, dict):
        logger.warning("Firmware signature state is invalid; rebuilding baseline.")
        return None
    signatures = {}
    for raw_key, raw_signature in parsed.items():
        key = str(raw_key or "").strip()
        signature = str(raw_signature or "").strip()
        if key and signature:
            signatures[key] = signature
    return signatures


def build_firmware_change_key(entry: dict):
    model_code = str(entry.get("model_code") or "unknown").strip().lower()
    stage = str(entry.get("stage") or "unknown").strip().lower()
    version = str(entry.get("version") or "unknown").strip()
    return f"{model_code}|{stage}|{version}"


def build_firmware_entry_signature(entry: dict):
    file_tokens = [
        f"{str(item.get('label') or '').strip()}|{str(item.get('url') or '').strip()}"
        for item in entry.get("files", [])
        if str(item.get("url") or "").strip()
    ]
    sha_tokens = [str(value).strip() for value in entry.get("sha256", []) if str(value).strip()]
    payload = "|".join(
        [
            str(entry.get("published_date") or "").strip(),
            ",".join(sorted(file_tokens)),
            ",".join(sorted(sha_tokens)),
            normalize_release_notes_text(str(entry.get("release_notes") or "")),
        ]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def build_firmware_signature_snapshot(entries: list[dict]):
    snapshot = {}
    for entry in entries:
        change_key = build_firmware_change_key(entry)
        entry["change_key"] = change_key
        snapshot[change_key] = build_firmware_entry_signature(entry)
    return snapshot


def save_firmware_state(seen_ids: set[str], signature_snapshot: dict[str, str], sync_label: str = ""):
    now_iso = datetime.now(UTC).isoformat()
    with with_db(commit=True) as conn:
        conn.execute("DELETE FROM firmware_seen")
        for entry_id in sorted(seen_ids):
            cleaned = str(entry_id or "").strip()
            if not cleaned:
                continue
            conn.execute(
                """
                INSERT INTO firmware_seen (entry_id, created_at)
                VALUES (?, ?)
                """,
                (cleaned, now_iso),
            )
    db_kv_set("firmware_seen_initialized", "1")
    db_kv_set("firmware_source_url", FIRMWARE_FEED_URL)
    db_kv_set(
        "firmware_entry_signatures",
        json.dumps(signature_snapshot, separators=(",", ":"), sort_keys=True),
    )
    if sync_label:
        db_kv_set("firmware_last_synced", sync_label)
    else:
        db_kv_delete("firmware_last_synced")


def parse_firmware_entries(page_html: str):
    from bs4 import BeautifulSoup

    # html.parser, not lxml: lxml is not a declared dependency and is absent from
    # the image, so "lxml" raised FeatureNotFound on every real run.
    soup = BeautifulSoup(page_html, "html.parser")
    sync_line = soup.select_one(".sync-line")
    sync_label = clean_search_text(sync_line.get_text(" ", strip=True)) if sync_line else ""
    entries = []

    for section in soup.select("section.model-section"):
        model_code = (section.get("id") or "").strip()
        model_name = model_code.upper() if model_code else "Unknown Model"
        heading = section.find("h2")
        if heading:
            code_tag = heading.find("span", class_="code")
            if code_tag is not None:
                code_tag.extract()
            model_name = clean_search_text(heading.get_text(" ", strip=True)) or model_name

        for row in section.find_all("div", class_="fw-row"):
            stage = (row.get("data-stage") or "unknown").strip().lower()
            version_tag = row.find("span", class_="fw-version")
            date_tag = row.find("span", class_="fw-date")
            version = clean_search_text(version_tag.get_text(" ", strip=True)) if version_tag else "unknown"
            published_date = clean_search_text(date_tag.get_text(" ", strip=True)) if date_tag else "unknown"

            files = []
            for link in row.select(".fw-files a[href]"):
                label = clean_search_text(link.get_text(" ", strip=True)) or "Download"
                url = link["href"].strip()
                if url:
                    files.append({"label": label, "url": url})

            sha256_values = []
            for badge in row.select(".fw-sha .sha-badge"):
                title = (badge.get("title") or "").strip()
                if title:
                    sha256_values.append(title.split(" —", 1)[0].strip())

            release_notes = ""
            notes_block = row.find_next_sibling()
            if notes_block and notes_block.name == "details" and "release-notes" in (notes_block.get("class") or []):
                notes_content = notes_block.find("div", class_="content")
                if notes_content:
                    release_notes = normalize_release_notes_text(notes_content.get_text("\n", strip=True))

            file_key = "|".join(sorted(file_info["url"] for file_info in files))
            sha_key = "|".join(sorted(value for value in sha256_values if value))
            entry_id = f"{model_code}|{stage}|{version}|{published_date}|{file_key or sha_key}"
            entries.append(
                {
                    "id": entry_id,
                    "model_code": model_code or "unknown",
                    "model_name": model_name,
                    "stage": stage,
                    "version": version,
                    "published_date": published_date,
                    "files": files,
                    "sha256": sha256_values,
                    "release_notes": release_notes,
                }
            )

    return entries, sync_label


def fetch_firmware_entries():
    response = get(FIRMWARE_FEED_URL, timeout=FIRMWARE_REQUEST_TIMEOUT_SECONDS)
    response.raise_for_status()
    return parse_firmware_entries(response.text)


def trim_discord_message(message: str, max_chars: int = 1900):
    if len(message) <= max_chars:
        return message
    return message[: max_chars - 4].rstrip() + " ..."


def firmware_stage_label(raw_stage: str):
    stage = str(raw_stage or "").strip().lower()
    return "Stable" if stage == "release" else "Testing" if stage == "testing" else stage.title() or "Unknown"


def format_firmware_change_summary(new_entries: list[dict], changed_entries: list[dict], sync_label: str):
    total_changes = len(new_entries) + len(changed_entries)
    lines = [
        "📡 **Firmware updates detected**",
        f"New: `{len(new_entries)}` | Changed: `{len(changed_entries)}`",
    ]
    combined_entries = [("🆕", entry) for entry in new_entries] + [("🔄", entry) for entry in changed_entries]
    combined_entries.sort(
        key=lambda item: (
            item[1].get("published_date", ""),
            item[1].get("model_code", ""),
            item[1].get("version", ""),
        )
    )
    for icon, entry in combined_entries[:FIRMWARE_NOTIFICATION_ITEM_LIMIT]:
        stage_text = firmware_stage_label(entry.get("stage", ""))
        model_code = str(entry.get("model_code") or "unknown").upper()
        version = str(entry.get("version") or "unknown")
        published_date = str(entry.get("published_date") or "unknown")
        lines.append(f"- {icon} `{model_code}` `{version}` ({stage_text}, {published_date})")

    if total_changes > FIRMWARE_NOTIFICATION_ITEM_LIMIT:
        remaining = total_changes - FIRMWARE_NOTIFICATION_ITEM_LIMIT
        lines.append(f"- ... and `{remaining}` more update(s)")
    if sync_label:
        lines.append(f"`{sync_label}`")
    lines.append(f"Source: {FIRMWARE_FEED_URL}")
    return trim_discord_message("\n".join(lines))


async def resolve_firmware_notify_channels():
    targets = []
    seen_channel_ids = set()
    for guild in bot.guilds:
        if not get_effective_guild_feature_enabled(guild.id, "firmware_monitor_enabled", FIRMWARE_MONITOR_ENABLED):
            continue
        channel_id = get_effective_guild_setting(
            guild.id,
            "firmware_notify_channel_id",
            0,
        )
        if channel_id <= 0 or channel_id in seen_channel_ids:
            continue
        seen_channel_ids.add(channel_id)
        targets.append((guild.id, channel_id))

    if not targets:
        return [], ["channel_id_not_configured"]

    channels = []
    errors = []
    for guild_id, channel_id in targets:
        channel = bot.get_channel(channel_id)
        if channel is None:
            try:
                channel = await bot.fetch_channel(channel_id)
            except discord.NotFound:
                errors.append(f"guild={guild_id}:channel_not_found")
                continue
            except discord.Forbidden:
                errors.append(f"guild={guild_id}:channel_access_forbidden")
                continue
            except discord.HTTPException:
                logger.exception(
                    "Failed to fetch firmware notify channel %s for guild %s",
                    channel_id,
                    guild_id,
                )
                errors.append(f"guild={guild_id}:channel_fetch_http_error")
                continue

        if isinstance(channel, (discord.TextChannel, discord.Thread)):
            # Verify the channel belongs to the expected guild to prevent
            # cross-guild firmware notifications.
            channel_guild_id = getattr(getattr(channel, "guild", None), "id", None)
            if channel_guild_id is not None and int(channel_guild_id) != int(guild_id):
                errors.append(f"guild={guild_id}:channel_belongs_to_guild_{channel_guild_id}")
                continue
            channels.append(channel)
        else:
            errors.append(f"guild={guild_id}:channel_not_text")
    return channels, errors


def log_firmware_channel_unavailable(reason_key: str, pending_count: int):
    reason_messages = {
        "channel_id_not_configured": "firmware_notification_channel is not configured",
        "channel_not_found": "configured channel was not found",
        "channel_access_forbidden": "bot does not have access to the configured channel",
        "channel_fetch_http_error": "Discord API error while fetching configured channel",
        "channel_not_text": "configured channel is not a text/thread channel",
    }
    normalized_reason_key = str(reason_key or "").split(":", 1)[-1]
    reason_text = reason_messages.get(normalized_reason_key, "configured channel is unavailable")
    now_ts = time.time()
    last_reason = firmware_channel_warning_state.get("reason", "")
    last_logged_at = float(firmware_channel_warning_state.get("last_logged_at", 0.0))
    if reason_key == last_reason and (now_ts - last_logged_at) < FIRMWARE_CHANNEL_WARNING_COOLDOWN_SECONDS:
        return

    firmware_channel_warning_state["reason"] = reason_key
    firmware_channel_warning_state["last_logged_at"] = now_ts
    logger.warning(
        "Firmware notifications paused: %s (default_channel_id=%s, primary_guild_id=%s, pending_updates=%d). "
        "Update guild settings or firmware_notification_channel to a valid text channel the bot can access.",
        reason_text,
        FIRMWARE_NOTIFY_CHANNEL_ID,
        GUILD_ID,
        pending_count,
    )


async def check_firmware_updates_once():
    if not any(
        get_effective_guild_feature_enabled(guild.id, "firmware_monitor_enabled", FIRMWARE_MONITOR_ENABLED)
        for guild in bot.guilds
    ):
        return
    try:
        entries, sync_label = await asyncio.to_thread(fetch_firmware_entries)
    except requests.RequestException:
        logger.exception("Firmware fetch failed from %s", FIRMWARE_FEED_URL)
        return
    except Exception:
        logger.exception("Unexpected firmware parsing failure")
        return

    if not entries:
        logger.warning("Firmware monitor parsed no entries from %s", FIRMWARE_FEED_URL)
        return

    current_ids = {entry["id"] for entry in entries}
    current_signatures = build_firmware_signature_snapshot(entries)
    seen_ids = load_firmware_seen_ids()
    if seen_ids is None:
        save_firmware_state(current_ids, current_signatures, sync_label)
        logger.info("Firmware monitor baseline initialized with %d entries", len(current_ids))
        return

    previous_signatures = load_firmware_signature_map()
    if previous_signatures is None:
        save_firmware_state(current_ids, current_signatures, sync_label)
        logger.info(
            "Firmware monitor signature baseline initialized with %d entries",
            len(current_ids),
        )
        return

    new_entries = []
    changed_entries = []
    for entry in entries:
        change_key = str(entry.get("change_key") or "").strip()
        if not change_key:
            continue
        previous_signature = previous_signatures.get(change_key)
        current_signature = current_signatures.get(change_key, "")
        if previous_signature is None:
            new_entries.append(entry)
            continue
        if previous_signature != current_signature:
            changed_entries.append(entry)

    if not new_entries and not changed_entries:
        save_firmware_state(current_ids, current_signatures, sync_label)
        return

    channels, channel_errors = await resolve_firmware_notify_channels()
    if not channels:
        log_firmware_channel_unavailable(
            channel_errors[0] if channel_errors else "channel_id_not_configured",
            len(new_entries) + len(changed_entries),
        )
        return

    firmware_channel_warning_state["reason"] = ""
    firmware_channel_warning_state["last_logged_at"] = 0.0
    logger.info(
        "Firmware monitor detected %d new and %d changed entries",
        len(new_entries),
        len(changed_entries),
    )
    try:
        message = format_firmware_change_summary(new_entries, changed_entries, sync_label)
        delivered = 0
        for channel in channels:
            try:
                await channel.send(message)
                delivered += 1
            except discord.Forbidden:
                logger.warning(
                    "No permission to post firmware notification in channel %s",
                    channel.id,
                )
            except discord.HTTPException:
                logger.exception(
                    "Failed to post firmware summary notification to channel %s",
                    channel.id,
                )
        if delivered == 0:
            return
        for reason in channel_errors:
            log_firmware_channel_unavailable(reason, len(new_entries) + len(changed_entries))
    except Exception:
        logger.exception("Failed to post firmware summary notification")
        return

    save_firmware_state(current_ids, current_signatures, sync_label)


async def firmware_monitor_loop():
    configured_channels = any(
        get_effective_guild_feature_enabled(guild.id, "firmware_monitor_enabled", FIRMWARE_MONITOR_ENABLED)
        and
        get_effective_guild_setting(
            guild.id,
            "firmware_notify_channel_id",
            0,
        )
        > 0
        for guild in bot.guilds
    )
    if not configured_channels and FIRMWARE_NOTIFY_CHANNEL_ID <= 0:
        logger.info("Firmware monitor disabled: no enabled guild has a configured firmware notification channel.")
        return

    if not croniter.is_valid(FIRMWARE_CHECK_SCHEDULE):
        logger.error(
            "Firmware monitor disabled: invalid firmware_check_schedule '%s'",
            FIRMWARE_CHECK_SCHEDULE,
        )
        return

    logger.info(
        "Firmware monitor active: checking %s on cron '%s' (UTC)",
        FIRMWARE_FEED_URL,
        FIRMWARE_CHECK_SCHEDULE,
    )
    await check_firmware_updates_once()

    while not bot.is_closed():
        now_utc = datetime.now(UTC)
        next_run_utc = croniter(FIRMWARE_CHECK_SCHEDULE, now_utc).get_next(datetime)
        wait_seconds = max(1, int((next_run_utc - now_utc).total_seconds()))
        logger.debug("Next firmware check scheduled for %s UTC", next_run_utc.isoformat())
        await asyncio.sleep(wait_seconds)
        await check_firmware_updates_once()


def restart_firmware_monitor_task():
    global firmware_monitor_task
    if firmware_monitor_task is not None and not firmware_monitor_task.done():
        firmware_monitor_task.cancel()
    firmware_monitor_task = asyncio.create_task(firmware_monitor_loop(), name="firmware_monitor")


def schedule_firmware_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_firmware_monitor_task)


async def resolve_reddit_feed_channel(channel_id: int):
    if int(channel_id or 0) <= 0:
        return None, "channel_id_not_configured"

    channel = bot.get_channel(int(channel_id))
    if channel is None:
        try:
            channel = await bot.fetch_channel(int(channel_id))
        except discord.NotFound:
            return None, "channel_not_found"
        except discord.Forbidden:
            return None, "channel_access_forbidden"
        except discord.HTTPException:
            logger.exception("Failed to fetch Reddit feed channel %s", channel_id)
            return None, "channel_fetch_http_error"

    if isinstance(channel, (discord.TextChannel, discord.Thread)):
        return channel, ""
    return None, "channel_not_text"


async def process_reddit_feed_subscription(feed: dict):
    feed_id = int(feed.get("id") or 0)
    guild_id = int(feed.get("guild_id") or 0)
    subreddit = str(feed.get("subreddit") or "").strip()
    source_type = str(feed.get("source_type") or "subreddit")
    channel_id = int(feed.get("channel_id") or 0)
    checked_at = datetime.now(UTC).isoformat()
    if guild_id <= 0 or not get_effective_guild_feature_enabled(guild_id, "reddit_feed_notify_enabled", REDDIT_FEED_NOTIFY_ENABLED):
        return

    # Reddit answers anonymous requests with 429 (rate limited) or 403 (blocked), so a
    # check without OAuth cannot succeed and only earns more throttling. Say so once.
    if not is_reddit_oauth_configured():
        if not REDDIT_OAUTH_MISSING_WARNED["logged"]:
            logger.warning(
                "Reddit feeds are enabled but no OAuth credentials are set "
                "(REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, REDDIT_USERNAME, REDDIT_PASSWORD); "
                "skipping feed checks until they are configured."
            )
            REDDIT_OAUTH_MISSING_WARNED["logged"] = True
        return

    try:
        if source_type == "user":
            normalized_subreddit, posts = await asyncio.to_thread(fetch_reddit_user_new_posts, subreddit)
        else:
            normalized_subreddit, posts = await asyncio.to_thread(fetch_reddit_subreddit_new_posts, subreddit)
    except LookupError:
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="Invalid subreddit/user value.",
        )
        logger.warning("Reddit feed %s has invalid subreddit/user value '%s'", feed_id, subreddit)
        return
    except requests.HTTPError as exc:
        status_code = getattr(exc.response, "status_code", None)
        error_text = (
            f"{'User' if source_type == 'user' else 'Subreddit'} not found."
            if status_code == 404
            else "Reddit is rate limiting requests."
            if status_code == 429
            else f"Reddit HTTP error ({status_code or 'unknown'})."
        )
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error=error_text,
        )
        logger.warning(
            "Reddit feed check failed for r/%s (feed_id=%s, channel_id=%s, status=%s)",
            subreddit,
            feed_id,
            channel_id,
            status_code,
        )
        return
    except requests.RequestException:
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="Request to Reddit failed.",
        )
        logger.exception("Reddit feed request failed for r/%s", subreddit)
        return
    except ValueError:
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="Reddit returned invalid JSON.",
        )
        logger.exception("Reddit feed returned invalid JSON for r/%s", subreddit)
        return
    except Exception:
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="Unexpected Reddit feed processing error.",
        )
        logger.exception("Unexpected Reddit feed failure for r/%s", subreddit)
        return

    current_post_ids = [str(post.get("id") or "").strip() for post in posts if post.get("id")]
    seen_post_ids = load_reddit_feed_seen_post_ids(feed_id)
    if not seen_post_ids:
        merge_reddit_feed_seen_post_ids(feed_id, current_post_ids)
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="",
        )
        logger.info(
            "Reddit feed baseline initialized for r/%s -> channel %s with %d posts",
            normalized_subreddit,
            channel_id,
            len(current_post_ids),
        )
        return

    new_posts = [post for post in posts if str(post.get("id") or "").strip() not in seen_post_ids]
    if not new_posts:
        merge_reddit_feed_seen_post_ids(feed_id, current_post_ids)
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="",
        )
        return

    channel, channel_error = await resolve_reddit_feed_channel(channel_id)
    if channel is None:
        error_messages = {
            "channel_id_not_configured": "Target channel is not configured.",
            "channel_not_found": "Target channel was not found.",
            "channel_access_forbidden": "Bot cannot access the target channel.",
            "channel_fetch_http_error": "Discord API error while loading target channel.",
            "channel_not_text": "Target channel is not a text channel.",
        }
        error_text = error_messages.get(channel_error, "Target channel is unavailable.")
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error=error_text,
        )
        logger.warning(
            "Reddit feed notifications paused for r/%s (feed_id=%s): %s",
            normalized_subreddit,
            feed_id,
            error_text,
        )
        return

    posted_ids = []
    try:
        for post in new_posts[:REDDIT_FEED_MAX_POSTS_PER_RUN]:
            await channel.send(format_reddit_feed_post_message(normalized_subreddit, source_type, post))
            posted_ids.append(str(post.get("id") or "").strip())
    except discord.Forbidden:
        merge_reddit_feed_seen_post_ids(feed_id, posted_ids)
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="Bot does not have permission to post in the target channel.",
        )
        logger.warning(
            "No permission to post Reddit feed updates in channel %s for r/%s",
            channel.id,
            normalized_subreddit,
        )
        return
    except discord.HTTPException:
        merge_reddit_feed_seen_post_ids(feed_id, posted_ids)
        update_reddit_feed_runtime_status(
            feed_id,
            last_checked_at=checked_at,
            last_error="Discord API error while posting Reddit feed update.",
        )
        logger.exception("Failed posting Reddit feed update for r/%s", normalized_subreddit)
        return

    merge_reddit_feed_seen_post_ids(feed_id, current_post_ids)
    posted_at = datetime.now(UTC).isoformat()
    update_reddit_feed_runtime_status(
        feed_id,
        last_checked_at=checked_at,
        last_posted_at=posted_at,
        last_error="",
    )
    if len(new_posts) > REDDIT_FEED_MAX_POSTS_PER_RUN:
        logger.info(
            "Reddit feed for r/%s found %d new posts; posted %d and marked the remainder as seen.",
            normalized_subreddit,
            len(new_posts),
            REDDIT_FEED_MAX_POSTS_PER_RUN,
        )
    else:
        logger.info(
            "Reddit feed posted %d new posts for r/%s into channel %s",
            len(posted_ids),
            normalized_subreddit,
            channel.id,
        )


async def check_reddit_feed_updates_once():
    feeds = list_reddit_feed_subscriptions(enabled_only=True)
    if not feeds:
        return
    for feed in feeds:
        await process_reddit_feed_subscription(feed)


async def process_reddit_auto_respond_rules():
    if not REDDIT_AUTO_REPLY_ENABLED or not is_reddit_oauth_configured():
        return
    rules = list_reddit_auto_respond_rules(enabled_only=True)
    if not rules:
        return
    for rule in rules:
        await process_reddit_auto_respond_rule(rule)


async def process_reddit_auto_respond_rule(rule: dict):
    rule_id = int(rule.get("id") or 0)
    guild_id = int(rule.get("guild_id") or 0)
    subreddit = str(rule.get("subreddit") or "").strip()
    keyword_pattern = str(rule.get("keyword_pattern") or "").strip()
    response_template = str(rule.get("response_template") or "").strip()
    datetime.now(UTC).isoformat()
    if rule_id <= 0 or guild_id <= 0 or not subreddit or not keyword_pattern or not response_template:
        return

    try:
        normalized_subreddit, posts = await asyncio.to_thread(fetch_reddit_subreddit_new_posts, subreddit)
    except Exception:
        logger.exception("Reddit auto-respond rule %s failed to fetch posts for r/%s", rule_id, subreddit)
        update_reddit_auto_respond_rule_runtime_status(
            rule_id,
            last_error="Failed to fetch Reddit posts.",
        )
        return

    current_post_ids = [str(post.get("id") or "").strip() for post in posts if post.get("id")]
    seen_reply_ids = load_reddit_auto_respond_seen_reply_ids(rule_id)
    new_posts = [post for post in posts if str(post.get("id") or "").strip() not in seen_reply_ids]
    if not new_posts:
        merge_reddit_auto_respond_seen_reply_ids(rule_id, current_post_ids)
        update_reddit_auto_respond_rule_runtime_status(
            rule_id,
            last_error="",
        )
        return

    # Compile the keyword pattern (case-insensitive)
    try:
        compiled_pattern = re.compile(keyword_pattern, re.IGNORECASE)
    except re.error:
        logger.warning("Reddit auto-respond rule %s has invalid regex pattern: %s", rule_id, keyword_pattern)
        update_reddit_auto_respond_rule_runtime_status(
            rule_id,
            last_error="Invalid keyword regex pattern.",
        )
        return

    replied_post_ids = []
    last_matched_post_id = ""
    last_error = ""
    auth_error = False
    try:
        for post in new_posts[:REDDIT_AUTO_REPLY_MAX_REPLIES_PER_RUN]:
            post_id = str(post.get("id") or "").strip()
            title = str(post.get("title") or "").strip()
            author = str(post.get("author") or "unknown").strip()
            post_link = str(post.get("link") or "").strip()

            # Check if the keyword pattern matches the post title
            if not compiled_pattern.search(title):
                continue

            # Build the response from the template
            response_body = response_template.format(
                subreddit=normalized_subreddit,
                title=title,
                author=author,
                post_id=post_id,
                post_link=post_link,
            )

            # Post the comment to Reddit
            try:
                result = await asyncio.to_thread(
                    post_reddit_comment,
                    normalized_subreddit,
                    post_id,
                    response_body,
                )
                if result.get("ok"):
                    comment_id = result.get("comment_id")
                    logger.info(
                        "Reddit auto-respond rule %s posted comment %s to post %s in r/%s",
                        rule_id,
                        comment_id,
                        post_id,
                        normalized_subreddit,
                    )
                    replied_post_ids.append(post_id)
                    last_matched_post_id = post_id
                    last_error = ""
                else:
                    error_msg = result.get("error", "Unknown error")
                    logger.warning(
                        "Reddit auto-respond rule %s failed to post comment to %s: %s",
                        rule_id,
                        post_id,
                        error_msg,
                    )
                    last_matched_post_id = post_id
                    last_error = f"Comment failed: {error_msg}"
            except RedditRateLimitError:
                logger.warning(
                    "Reddit auto-respond rate limited for rule %s; backing off.",
                    rule_id,
                )
                last_matched_post_id = post_id
                last_error = "Rate limited."
                break
            except RedditAuthError:
                logger.error(
                    "Reddit auto-respond auth error for rule %s; disabling.",
                    rule_id,
                )
                set_reddit_auto_respond_rule_enabled(rule_id, 0, True, "system")
                last_error = "Auth error; rule disabled."
                auth_error = True
                break
            except RedditApiError as exc:
                logger.warning(
                    "Reddit auto-respond API error for rule %s on post %s: %s",
                    rule_id,
                    post_id,
                    exc,
                )
                last_matched_post_id = post_id
                last_error = f"API error: {exc}"
    except discord.Forbidden:
        merge_reddit_auto_respond_seen_reply_ids(rule_id, replied_post_ids)
        update_reddit_auto_respond_rule_runtime_status(
            rule_id,
            last_error="Permission denied.",
        )
        return
    except Exception:
        logger.exception(
            "Unexpected error processing Reddit auto-respond rule %s",
            rule_id,
        )
        update_reddit_auto_respond_rule_runtime_status(
            rule_id,
            last_error="Unexpected error.",
        )
        return

    # Mark all processed posts as seen
    merge_reddit_auto_respond_seen_reply_ids(rule_id, [str(p.get("id") or "").strip() for p in new_posts])

    # Single DB update for runtime status (instead of multiple per-post updates)
    if auth_error:
        # Already updated by set_reddit_auto_respond_rule_enabled above
        return
    last_reply_posted_at = datetime.now(UTC).isoformat() if replied_post_ids else ""
    update_reddit_auto_respond_rule_runtime_status(
        rule_id,
        last_matched_post_id=last_matched_post_id,
        last_reply_posted_at=last_reply_posted_at,
        last_error=last_error,
    )


async def reddit_feed_monitor_loop():
    if not croniter.is_valid(REDDIT_FEED_CHECK_SCHEDULE):
        logger.error(
            "Reddit feed monitor disabled: invalid REDDIT_FEED_CHECK_SCHEDULE '%s'",
            REDDIT_FEED_CHECK_SCHEDULE,
        )
        return

    logger.info(
        "Reddit feed monitor active: checking subscriptions on cron '%s' (UTC)",
        REDDIT_FEED_CHECK_SCHEDULE,
    )
    await check_reddit_feed_updates_once()

    while not bot.is_closed():
        now_utc = datetime.now(UTC)
        next_run_utc = croniter(REDDIT_FEED_CHECK_SCHEDULE, now_utc).get_next(datetime)
        wait_seconds = max(1, int((next_run_utc - now_utc).total_seconds()))
        logger.debug("Next Reddit feed check scheduled for %s UTC", next_run_utc.isoformat())
        await asyncio.sleep(wait_seconds)
        await check_reddit_feed_updates_once()
        await process_reddit_auto_respond_rules()


def restart_reddit_feed_monitor_task():
    global reddit_feed_monitor_task
    if reddit_feed_monitor_task is not None and not reddit_feed_monitor_task.done():
        reddit_feed_monitor_task.cancel()
    reddit_feed_monitor_task = asyncio.create_task(reddit_feed_monitor_loop(), name="reddit_feed_monitor")


def schedule_reddit_feed_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_reddit_feed_monitor_task)


# ---------------------------------------------------------------------------
# Forum tag cross-post monitor
# ---------------------------------------------------------------------------


async def resolve_forum_tag_channel(channel_id: int, guild_id: int | None = None):
    """Resolve a Discord target channel for a forum tag subscription.

    When *guild_id* is supplied the channel must belong to that guild. A channel
    id saved for one guild must never be able to post into another -- including a
    guild outside MANAGED_GUILD_IDS -- so the check is made here rather than
    trusting the id that was stored.
    """
    if int(channel_id or 0) <= 0:
        return None, "channel_id_not_configured"

    channel = bot.get_channel(int(channel_id))
    if channel is None:
        try:
            channel = await bot.fetch_channel(int(channel_id))
        except discord.NotFound:
            return None, "channel_not_found"
        except discord.Forbidden:
            return None, "channel_access_forbidden"
        except discord.HTTPException:
            logger.exception("Failed to fetch forum tag channel %s", channel_id)
            return None, "channel_fetch_http_error"

    if not isinstance(channel, (discord.TextChannel, discord.Thread)):
        return None, "channel_not_text"

    if guild_id is not None:
        channel_guild_id = getattr(getattr(channel, "guild", None), "id", None)
        if channel_guild_id is not None and int(channel_guild_id) != int(guild_id):
            return None, "channel_wrong_guild"

    return channel, ""


def format_forum_tag_post_message(tag: str, topic: dict, feed_type: str = "tag") -> str:
    """Build the Discord message for a forum topic matched by tag.

    The forum post body is the message body, with a link back to the original
    topic -- that is the whole point of the cross-post, so neither is optional.
    """
    title = str(topic.get("title") or "Untitled topic").strip() or "Untitled topic"
    url = str(topic.get("url") or "").strip()
    author = str(topic.get("author") or "unknown").strip() or "unknown"
    body = clean_discourse_text(str(topic.get("body") or "")).strip()
    body = DISCOURSE_IMAGE_PLACEHOLDER.sub("", body).strip()
    body = " ".join(body.split())

    if normalize_forum_feed_type(feed_type) == "category":
        header = f"**New forum post in `#{tag}`**\n\n**{title}**"
    else:
        header = f"**New forum post tagged `#{tag}`**\n\n**{title}**"
    footer_lines = [f"Posted by `{author}`"]
    if url:
        footer_lines.append(f"Read the full post: {url}")
    footer = "\n".join(footer_lines)

    # Budget the body against the fixed header and footer so a long post can never
    # push the attribution or the link back to the topic out of the message.
    separator = "\n\n"
    reserved = len(header) + len(footer) + (len(separator) * 2 if body else len(separator))
    body_budget = max(0, FORUM_TAG_MESSAGE_LIMIT - reserved)
    if len(body) > body_budget:
        clipped = body[:body_budget].rsplit(" ", 1)[0].rstrip()
        body = f"{clipped} ..." if clipped else body[:body_budget]

    parts = [header]
    if body:
        parts.append(body)
    parts.append(footer)

    return trim_discord_message(separator.join(parts))


def fetch_forum_tag_options(guild_id: int) -> dict:
    """Return the forum's available tags for the web admin picker.

    Resolved per guild so a server carrying its own discourse_api_key still gets
    its own tag list. Never raises: the picker degrades to a text field on failure.
    """
    try:
        config = resolve_discourse_forum_settings(guild_id)
        tags = fetch_discourse_tags(
            base_url=config["base_url"],
            timeout_seconds=config["timeout_seconds"],
            source_name="Discourse tag list",
            user_agent=DISCOURSE_USER_AGENT,
            api_key=config["api_key"],
            api_username=config["api_username"],
        )
    except (DiscourseApiError, DiscourseRateLimitError) as exc:
        return {"ok": False, "error": f"Could not load forum tags: {exc}", "tags": []}
    except Exception:
        logger.exception("Failed to load forum tag options for guild %s", guild_id)
        return {"ok": False, "error": "Unexpected error while loading forum tags.", "tags": []}
    return {"ok": True, "tags": tags, "error": ""}


def fetch_forum_category_options(guild_id: int) -> dict:
    """Return the forum's categories for the web admin picker."""
    try:
        config = resolve_discourse_forum_settings(guild_id)
        categories = fetch_discourse_categories(
            base_url=config["base_url"],
            timeout_seconds=config["timeout_seconds"],
            user_agent=DISCOURSE_USER_AGENT,
            api_key=config["api_key"],
            api_username=config["api_username"],
        )
    except (DiscourseApiError, DiscourseRateLimitError) as exc:
        return {"ok": False, "error": f"Could not load forum categories: {exc}", "categories": []}
    except Exception:
        logger.exception("Failed to load forum category options for guild %s", guild_id)
        return {"ok": False, "error": "Unexpected error while loading forum categories.", "categories": []}
    return {"ok": True, "categories": categories, "error": ""}


async def process_forum_tag_subscription(subscription: dict):
    subscription_id = int(subscription.get("id") or 0)
    guild_id = int(subscription.get("guild_id") or 0)
    tag = normalize_forum_tag_name(subscription.get("tag"))
    channel_id = int(subscription.get("channel_id") or 0)
    checked_at = datetime.now(UTC).isoformat()
    if subscription_id <= 0 or guild_id <= 0 or not tag or channel_id <= 0:
        return
    if not is_managed_guild_id(guild_id):
        return

    # Resolve the effective guild config first: a guild may carry its own
    # discourse_api_key even when the global FORUM_API_KEY is unset.
    config = resolve_discourse_forum_settings(guild_id)
    if not config.get("api_key"):
        update_forum_tag_runtime_status(subscription_id, last_error="Forum API key is not configured.")
        return
    feed_type = normalize_forum_feed_type(subscription.get("feed_type"))
    feed_label = f"{feed_type} #{tag}"
    try:
        if feed_type == "category":
            topics = await asyncio.to_thread(
                fetch_discourse_category_topics,
                base_url=config["base_url"],
                category_slug=tag,
                max_results=FORUM_TAG_FETCH_LIMIT,
                source_name="Discourse category feed",
                timeout_seconds=config["timeout_seconds"],
                user_agent=DISCOURSE_USER_AGENT,
                api_key=config["api_key"],
                api_username=config["api_username"],
            )
        else:
            topics = await asyncio.to_thread(
                fetch_discourse_tag_topics,
                base_url=config["base_url"],
                tag=tag,
                max_results=FORUM_TAG_FETCH_LIMIT,
                source_name="Discourse tag feed",
                timeout_seconds=config["timeout_seconds"],
                user_agent=DISCOURSE_USER_AGENT,
                api_key=config["api_key"],
                api_username=config["api_username"],
            )
    except DiscourseRateLimitError:
        update_forum_tag_runtime_status(
            subscription_id,
            last_checked_at=checked_at,
            last_error="Forum is rate limiting requests.",
        )
        logger.warning("Forum %s check was rate limited (subscription %s)", feed_label, subscription_id)
        return
    except DiscourseApiError as exc:
        update_forum_tag_runtime_status(
            subscription_id,
            last_checked_at=checked_at,
            last_error=str(exc),
        )
        logger.warning("Forum %s check failed (subscription %s): %s", feed_label, subscription_id, exc)
        return
    except Exception:
        update_forum_tag_runtime_status(
            subscription_id,
            last_checked_at=checked_at,
            last_error="Unexpected forum request error.",
        )
        logger.exception("Unexpected forum %s check failure", feed_label)
        return

    current_topic_ids = [int(topic.get("id") or 0) for topic in topics if topic.get("id")]

    # The baseline is a separate flag, not "the seen set is empty": a successful
    # first poll can legitimately return no topics, and an empty set would then
    # swallow the tag's first real topic as if it were historical.
    if not is_forum_tag_baseline_initialized(subscription_id):
        merge_forum_tag_seen_topic_ids(subscription_id, current_topic_ids)
        mark_forum_tag_baseline_initialized(subscription_id)
        update_forum_tag_runtime_status(subscription_id, last_checked_at=checked_at, last_error="")
        logger.info(
            "Forum tag baseline initialized for #%s -> channel %s with %d topics",
            tag,
            channel_id,
            len(current_topic_ids),
        )
        return

    seen_topic_ids = load_forum_tag_seen_topic_ids(subscription_id)
    new_topics = [topic for topic in topics if int(topic.get("id") or 0) not in seen_topic_ids]
    if not new_topics:
        update_forum_tag_runtime_status(subscription_id, last_checked_at=checked_at, last_error="")
        return

    channel, channel_error = await resolve_forum_tag_channel(channel_id, guild_id)
    if channel is None:
        error_messages = {
            "channel_id_not_configured": "Target channel is not configured.",
            "channel_not_found": "Target channel was not found.",
            "channel_access_forbidden": "Bot cannot access the target channel.",
            "channel_fetch_http_error": "Discord API error while loading target channel.",
            "channel_not_text": "Target channel is not a text channel.",
            "channel_wrong_guild": "Target channel belongs to a different server.",
        }
        error_text = error_messages.get(channel_error, "Target channel is unavailable.")
        update_forum_tag_runtime_status(
            subscription_id,
            last_checked_at=checked_at,
            last_error=error_text,
        )
        logger.warning(
            "Forum tag cross-post paused for #%s (subscription %s): %s",
            tag,
            subscription_id,
            error_text,
        )
        return

    posted_ids = []
    fetch_error_text = ""
    batch = new_topics[:FORUM_TAG_MAX_POSTS_PER_RUN]

    async def _fetch_topic_body(topic: dict) -> dict:
        async with forum_fetch_semaphore:
            return await asyncio.to_thread(
                fetch_discourse_topic,
                base_url=config["base_url"],
                topic_id=int(topic.get("id") or 0),
                timeout_seconds=config["timeout_seconds"],
                user_agent=DISCOURSE_USER_AGENT,
                api_key=config["api_key"],
                api_username=config["api_username"],
            )

    # The bodies are independent round-trips, so fetch them concurrently. The
    # messages are still sent one at a time in feed order: Discord rate-limits
    # per channel and the posts must stay chronological.
    forum_fetch_semaphore = asyncio.Semaphore(FORUM_TAG_FETCH_CONCURRENCY)
    fetched_bodies = await asyncio.gather(
        *(_fetch_topic_body(topic) for topic in batch), return_exceptions=True
    )

    try:
        for topic, enriched in zip(batch, fetched_bodies, strict=True):
            topic_id = int(topic.get("id") or 0)
            if isinstance(enriched, Exception):
                # One unreadable topic must not block the rest of the batch. It is
                # left unseen, so the next run retries it.
                if not fetch_error_text:
                    fetch_error_text = f"Could not load the forum post: {enriched}"
                logger.warning("Skipping forum topic %s for %s: %s", topic_id, feed_label, enriched)
                continue
            posts = enriched.get("posts") or []
            body_text = str(posts[0].get("text") or "") if posts else ""
            await channel.send(
                format_forum_tag_post_message(
                    tag,
                    {
                        "id": topic_id,
                        "title": topic.get("title") or enriched.get("title") or "",
                        "url": topic.get("url") or enriched.get("url") or "",
                        "author": topic.get("author") or (posts[0].get("username") if posts else "") or "",
                        "body": body_text,
                    },
                    feed_type,
                ),
                allowed_mentions=FORUM_TAG_ALLOWED_MENTIONS,
            )
            posted_ids.append(topic_id)
    except discord.Forbidden:
        merge_forum_tag_seen_topic_ids(subscription_id, posted_ids)
        update_forum_tag_runtime_status(
            subscription_id,
            last_checked_at=checked_at,
            last_error="Bot lacks permission to post in the target channel.",
        )
        logger.warning("Forum tag cross-post failed for #%s: missing Discord permission", tag)
        return
    except (DiscourseApiError, DiscourseRateLimitError) as exc:
        merge_forum_tag_seen_topic_ids(subscription_id, posted_ids)
        update_forum_tag_runtime_status(
            subscription_id,
            last_checked_at=checked_at,
            last_error=f"Could not load the forum post: {exc}",
        )
        logger.warning("Forum tag cross-post could not load topic body for #%s: %s", tag, exc)
        return
    except Exception:
        merge_forum_tag_seen_topic_ids(subscription_id, posted_ids)
        update_forum_tag_runtime_status(
            subscription_id,
            last_checked_at=checked_at,
            last_error="Unexpected forum cross-post error.",
        )
        logger.exception("Unexpected forum tag cross-post failure for #%s", tag)
        return

    # Only topics actually delivered are marked seen. Topics beyond the per-run cap
    # stay pending, and a topic whose body failed to load stays retryable.
    merge_forum_tag_seen_topic_ids(subscription_id, posted_ids)
    update_forum_tag_runtime_status(
        subscription_id,
        last_checked_at=checked_at,
        last_posted_at=datetime.now(UTC).isoformat(),
        last_error=fetch_error_text,
    )
    logger.info(
        "Cross-posted %d forum topic(s) for #%s to channel %s",
        len(posted_ids),
        tag,
        channel_id,
    )


async def check_forum_tag_updates_once():
    subscriptions = list_forum_tag_subscriptions(enabled_only=True)
    if not subscriptions:
        return
    for subscription in subscriptions:
        await process_forum_tag_subscription(subscription)


# --------------------------------------------------------------------------- #
#  Discourse forum statistics
# --------------------------------------------------------------------------- #

DISCOURSE_STATS_ENABLED = is_truthy_env_value(os.getenv("DISCOURSE_STATS_ENABLED", "true"))
DISCOURSE_STATS_SCHEDULE = os.getenv("DISCOURSE_STATS_SCHEDULE", "15 */6 * * *").strip()
DISCOURSE_STATS_GROUP = os.getenv("DISCOURSE_STATS_GROUP", "GL.iNet_Staff").strip()
DISCOURSE_STATS_FULL_RECONCILE_HOURS = _env_int_setting(
    "DISCOURSE_STATS_FULL_RECONCILE_HOURS", 24, minimum=1, maximum=720
)
DISCOURSE_STATS_CATEGORIES = tuple(
    part.strip()
    for part in os.getenv(
        "DISCOURSE_STATS_CATEGORIES", "glrouter,glkvm,goodcloud,iot,feedback"
    ).split(",")
    if part.strip()
)
try:
    DISCOURSE_STATS_BACKFILL_DAYS = max(1, int(os.getenv("DISCOURSE_STATS_BACKFILL_DAYS", "90")))
except ValueError:
    DISCOURSE_STATS_BACKFILL_DAYS = 90

# One full re-walk a day repairs anything an interrupted incremental run missed.


discourse_stats_task = None


def _discourse_stats_fetch_json(guild_id: int):
    """Return a fetch_json(path) bound to the guild's Discourse config.

    Discourse throttles near 60 requests/minute. A 429 used to abort the whole walk;
    retry a bounded number of times, honouring Retry-After, and let the error through
    if it persists. The walk is idempotent, so the next scheduled run resumes.
    """
    config = resolve_discourse_forum_settings(guild_id)
    attempts = 3

    def fetch_json(path: str):
        # Held in a name so the timeout is visible to Bandit's B113 check, which
        # cannot see through a dict subscript.
        request_timeout = float(config["timeout_seconds"])
        for attempt in range(1, attempts + 1):
            response = requests.get(
                f"{str(config['base_url']).rstrip('/')}{path}",
                timeout=request_timeout,
                headers=build_discourse_headers(
                    user_agent=DISCOURSE_USER_AGENT,
                    api_key=config["api_key"],
                    api_username=config["api_username"],
                ),
            )
            if int(getattr(response, "status_code", 0) or 0) == 429 and attempt < attempts:
                try:
                    hinted = float(response.headers.get("Retry-After") or 0)
                except (TypeError, ValueError):
                    hinted = 0.0
                delay = min(max(hinted, 2.0 ** attempt), 30.0)
                logger.warning(
                    "Discourse stats throttled (attempt %d/%d); retrying in %.1fs",
                    attempt,
                    attempts,
                    delay,
                )
                time.sleep(delay)
                continue
            _raise_for_discourse_status(response, "Discourse stats", query=path)
            return response.json()

    return fetch_json


def _discourse_stats_full_ingest_due() -> bool:
    """Whether the next run should re-walk the whole window.

    Incremental runs stop at the stored watermark, so they cannot see a hole left by
    an interrupted walk. One full pass a day repairs that without paying for a full
    walk every six hours.
    """
    raw = str(db_kv_get("discourse_stats_last_full_ingest_at") or "").strip()
    if not raw:
        return True
    try:
        last = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return True
    if last.tzinfo is None:
        last = last.replace(tzinfo=UTC)
    return (datetime.now(UTC) - last) >= timedelta(hours=DISCOURSE_STATS_FULL_RECONCILE_HOURS)


def run_discourse_stats_ingest() -> dict:
    """Refresh the staff roster, the topic map, and the posts. Blocking.

    The ingest functions take `db_lock` per page and release it for each fetch and
    pacing sleep: holding it across the walk would block message handling for minutes.

    Runs are incremental except for the first run after a day, which re-walks the
    window to repair anything an interrupted walk left behind.
    """
    guild_id = normalize_target_guild_id(GUILD_ID)
    fetch_json = _discourse_stats_fetch_json(guild_id)
    conn = get_db_connection()
    full = _discourse_stats_full_ingest_due()
    staff = discourse_stats.refresh_staff_roster(
        conn, group=DISCOURSE_STATS_GROUP, fetch_json=fetch_json, lock=db_lock
    )
    topics = discourse_stats.ingest_topics(
        conn,
        categories=DISCOURSE_STATS_CATEGORIES,
        fetch_json=fetch_json,
        backfill_days=DISCOURSE_STATS_BACKFILL_DAYS,
        pace=time.sleep,
        full=full,
        lock=db_lock,
    )
    posts = discourse_stats.ingest_posts(
        conn,
        fetch_json=fetch_json,
        backfill_days=DISCOURSE_STATS_BACKFILL_DAYS,
        pace=time.sleep,
        full=full,
        lock=db_lock,
    )
    if full:
        db_kv_set("discourse_stats_last_full_ingest_at", datetime.now(UTC).isoformat())
    # New rows change the selectivity estimates these queries depend on, and the page
    # cache would otherwise hide the rows the run just fetched.
    try:
        conn.execute("PRAGMA optimize")
    except sqlite3.Error:
        logger.debug("PRAGMA optimize failed after Discourse ingest", exc_info=True)
    invalidate_discourse_payload_cache()
    return {"staff": staff, "topics": topics, "posts": posts, "full": full}


def _discourse_percentile(values: list[int], fraction: float) -> int:
    """Nearest-rank percentile. SQLite has no percentile function."""
    if not values:
        return 0
    idx = min(len(values) - 1, max(0, int(len(values) * fraction)))
    return int(values[idx])


# The activity page runs several scans over every stored post, so it gets slower as
# the archive grows. Nothing on it changes between ingests, so a short cache keeps
# repeat loads cheap without ever serving data older than the last ingest.
DISCOURSE_PAYLOAD_CACHE_SECONDS = 60
_discourse_payload_cache = {"key": None, "at": 0.0, "payload": None}


def invalidate_discourse_payload_cache() -> None:
    _discourse_payload_cache.update({"key": None, "at": 0.0, "payload": None})


def build_discourse_activity_payload(days: int = 90, categories=None) -> dict:
    """Everything the Discourse activity page renders, in one read transaction."""
    scope = tuple(categories) if categories else DISCOURSE_STATS_CATEGORIES
    try:
        days = max(1, min(int(days), 365))
    except (TypeError, ValueError):
        days = 90

    cache_key = (days, scope)
    # One snapshot for both the check and the return: an ingest can clear the entry, or
    # another request can replace it with a different window, between two separate reads.
    cached = dict(_discourse_payload_cache)
    if (
        cached["payload"] is not None
        and cached["key"] == cache_key
        and (time.time() - cached["at"]) < DISCOURSE_PAYLOAD_CACHE_SECONDS
    ):
        return cached["payload"]

    conn = get_db_connection()
    with db_lock:
        activity = discourse_stats.staff_activity(conn, days=days, categories=scope)
        responses = discourse_stats.first_response_seconds(conn, days=days, categories=scope)
        daily = discourse_stats.daily_counts(conn, days=days, categories=scope)
        hourly = discourse_stats.hourly_counts(conn, days=days, categories=scope)
        weekly = discourse_stats.weekly_counts(conn, days=days, categories=scope)
        gaps = sorted(discourse_stats.response_gaps(conn, days=days, categories=scope))
        staff_total = conn.execute("SELECT COUNT(*) AS c FROM discourse_staff").fetchone()["c"]
        post_count = conn.execute("SELECT COUNT(*) AS c FROM discourse_posts").fetchone()["c"]

    payload = {
        "ok": True,
        "days": days,
        "categories": list(scope),
        "staff_total": int(staff_total or 0),
        "staff_active": len(activity),
        "posts_stored": int(post_count or 0),
        "staff_posts": sum(int(row.get("posts") or 0) for row in activity),
        "activity": activity,
        "responses": responses,
        "daily": daily,
        "hourly": hourly,
        "weekly": weekly,
        "answered": len(gaps),
        "median_seconds": _discourse_percentile(gaps, 0.5),
        "p90_seconds": _discourse_percentile(gaps, 0.9),
        "within_24h": sum(1 for gap in gaps if gap <= 86400),
    }
    _discourse_payload_cache.update({"key": cache_key, "at": time.time(), "payload": payload})
    return payload


async def check_discourse_stats_once():
    try:
        result = await asyncio.to_thread(run_discourse_stats_ingest)
    except (DiscourseApiError, DiscourseRateLimitError) as exc:
        logger.warning("Discourse stats ingest failed: %s", exc)
        return
    except Exception:
        logger.exception("Unexpected Discourse stats ingest failure")
        return
    logger.info(
        "Discourse stats ingested [%s]: %d staff, %d topics, %d posts (%d new), %d page(s)",
        "full" if result.get("full") else "incremental",
        result["staff"]["members"],
        result["topics"]["topics"],
        result["posts"]["posts_in_window"],
        result["posts"]["new_rows"],
        result["posts"]["pages"],
    )


async def discourse_stats_monitor_loop():
    if not DISCOURSE_STATS_ENABLED:
        logger.info("Discourse stats monitor disabled via DISCOURSE_STATS_ENABLED.")
        return
    if not croniter.is_valid(DISCOURSE_STATS_SCHEDULE):
        logger.error(
            "Discourse stats monitor disabled: invalid DISCOURSE_STATS_SCHEDULE '%s'",
            DISCOURSE_STATS_SCHEDULE,
        )
        return

    logger.info(
        "Discourse stats monitor active: ingesting on cron '%s' (UTC), categories %s",
        DISCOURSE_STATS_SCHEDULE,
        ",".join(DISCOURSE_STATS_CATEGORIES),
    )
    await check_discourse_stats_once()

    while not bot.is_closed():
        now_utc = datetime.now(UTC)
        next_run_utc = croniter(DISCOURSE_STATS_SCHEDULE, now_utc).get_next(datetime)
        await asyncio.sleep(max(1, int((next_run_utc - now_utc).total_seconds())))
        await check_discourse_stats_once()


forum_tag_monitor_task = None


async def forum_tag_monitor_loop():
    if not croniter.is_valid(FORUM_TAG_CHECK_SCHEDULE):
        logger.error(
            "Forum tag monitor disabled: invalid FORUM_TAG_CHECK_SCHEDULE '%s'",
            FORUM_TAG_CHECK_SCHEDULE,
        )
        return

    logger.info(
        "Forum tag monitor active: checking subscriptions on cron '%s' (UTC)",
        FORUM_TAG_CHECK_SCHEDULE,
    )
    await check_forum_tag_updates_once()

    while not bot.is_closed():
        now_utc = datetime.now(UTC)
        next_run_utc = croniter(FORUM_TAG_CHECK_SCHEDULE, now_utc).get_next(datetime)
        wait_seconds = max(1, int((next_run_utc - now_utc).total_seconds()))
        await asyncio.sleep(wait_seconds)
        await check_forum_tag_updates_once()


def restart_forum_tag_monitor_task():
    global forum_tag_monitor_task
    if forum_tag_monitor_task is not None and not forum_tag_monitor_task.done():
        forum_tag_monitor_task.cancel()
    forum_tag_monitor_task = asyncio.create_task(forum_tag_monitor_loop(), name="forum_tag_monitor")


def schedule_forum_tag_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_forum_tag_monitor_task)


async def process_youtube_subscription(subscription: dict):
    subscription_id = int(subscription.get("id") or 0)
    guild_id = int(subscription.get("guild_id") or 0)
    channel_id = str(subscription.get("channel_id") or "").strip()
    target_channel_id = int(subscription.get("target_channel_id") or 0)
    last_video_id = str(subscription.get("last_video_id") or "").strip()
    checked_at = datetime.now(UTC).isoformat()
    if subscription_id <= 0 or guild_id <= 0 or not channel_id or target_channel_id <= 0:
        return
    if not is_managed_guild_id(guild_id):
        return
    if not get_effective_guild_feature_enabled(guild_id, "youtube_notify_enabled", YOUTUBE_NOTIFY_ENABLED):
        return

    try:
        latest = await asyncio.to_thread(fetch_latest_youtube_video, channel_id)
    except YouTubeFeedError as exc:
        update_youtube_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error=str(exc),
            enabled=0 if exc.disable_subscription else None,
        )
        if exc.disable_subscription:
            logger.warning(
                "Disabled YouTube subscription id=%s guild_id=%s channel_id=%s after feed error: %s",
                subscription_id,
                guild_id,
                channel_id,
                exc,
            )
        else:
            logger.warning(
                "YouTube subscription poll failed for id=%s guild_id=%s channel_id=%s: %s",
                subscription_id,
                guild_id,
                channel_id,
                exc,
            )
        return
    except requests.RequestException:
        update_youtube_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error="Request to YouTube failed.",
        )
        logger.exception("YouTube subscription request failed for id=%s", subscription_id)
        return
    except Exception:
        update_youtube_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error="Unexpected YouTube polling error.",
        )
        logger.exception("Unexpected YouTube subscription failure for id=%s", subscription_id)
        return
    if latest["video_id"] == last_video_id:
        update_youtube_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error="",
        )
        return

    notify_channel = await get_text_channel(bot, target_channel_id)
    if notify_channel is None or notify_channel.guild.id != guild_id:
        update_youtube_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error="Target channel is unavailable.",
        )
        logger.warning(
            "Notify channel %s not found for YouTube subscription %s",
            target_channel_id,
            subscription_id,
        )
        return

    embed = discord.Embed(
        title=f"New video from {latest['channel_title']}",
        description=f"[{latest['video_title']}]({latest['video_url']})",
        color=discord.Color.red(),
    )
    embed.set_image(url=latest["thumbnail_url"])
    embed.set_footer(text="YouTube Notification")
    try:
        await notify_channel.send(embed=embed)
    except discord.Forbidden:
        update_youtube_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error="Bot does not have permission to post in the target channel.",
        )
        logger.warning(
            "No permission to post YouTube subscription %s into channel %s",
            subscription_id,
            notify_channel.id,
        )
        return
    except discord.HTTPException:
        update_youtube_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error="Discord API error while posting YouTube notification.",
        )
        logger.exception("Failed to post YouTube notification for subscription %s", subscription_id)
        return

    update_youtube_subscription_runtime_state(
        subscription_id,
        guild_id=guild_id,
        last_video_id=latest["video_id"],
        last_video_title=latest["video_title"],
        last_published_at=latest["published_at"],
        last_checked_at=checked_at,
        last_posted_at=datetime.now(UTC).isoformat(),
        last_error="",
    )
    record_action_safe(
        action="youtube_notify",
        status="success",
        moderator="system",
        target=f"{notify_channel.name} ({notify_channel.id})",
        reason=truncate_log_text(
            f"{latest['channel_title']} - {latest['video_title']}",
            max_length=300,
        ),
        guild_id=guild_id,
    )


async def poll_youtube_subscriptions():
    subscriptions = list_youtube_subscriptions(enabled_only=True)
    if not subscriptions:
        return
    for subscription in subscriptions:
        await process_youtube_subscription(subscription)


async def youtube_monitor_loop():
    logger.info(
        "YouTube monitor active: polling every %s seconds",
        YOUTUBE_POLL_INTERVAL_SECONDS,
    )
    await poll_youtube_subscriptions()
    while not bot.is_closed():
        await asyncio.sleep(YOUTUBE_POLL_INTERVAL_SECONDS)
        await poll_youtube_subscriptions()


def restart_youtube_monitor_task():
    global youtube_monitor_task
    if youtube_monitor_task is not None and not youtube_monitor_task.done():
        youtube_monitor_task.cancel()
    youtube_monitor_task = asyncio.create_task(youtube_monitor_loop(), name="youtube_monitor")


def schedule_youtube_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_youtube_monitor_task)


async def process_linkedin_subscription(subscription: dict):
    subscription_id = int(subscription.get("id") or 0)
    guild_id = int(subscription.get("guild_id") or 0)
    source_url = str(subscription.get("source_url") or "").strip()
    target_channel_id = int(subscription.get("target_channel_id") or 0)
    last_post_url = str(subscription.get("last_post_url") or "").strip()
    if subscription_id <= 0 or guild_id <= 0 or not source_url or target_channel_id <= 0:
        return
    if not is_managed_guild_id(guild_id):
        return
    if not get_effective_guild_feature_enabled(guild_id, "linkedin_notify_enabled", LINKEDIN_NOTIFY_ENABLED):
        return

    checked_at = datetime.now(UTC).isoformat()
    try:
        resolved = await asyncio.to_thread(fetch_linkedin_profile_posts, source_url)
    except Exception as exc:
        update_linkedin_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error=str(exc),
        )
        raise

    posts = resolved.get("posts") or []
    profile_name = str(resolved.get("profile_name") or subscription.get("profile_name") or "LinkedIn Profile").strip()
    if not posts:
        update_linkedin_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            profile_name=profile_name,
            last_checked_at=checked_at,
            last_error="No public LinkedIn posts were found on the profile page.",
        )
        return

    new_posts = []
    for post in posts:
        post_url = str(post.get("post_url") or "").strip()
        if not post_url:
            continue
        if last_post_url and post_url == last_post_url:
            break
        new_posts.append(post)

    if not new_posts:
        update_linkedin_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            profile_name=profile_name,
            last_checked_at=checked_at,
            last_error="",
        )
        return

    notify_channel = await get_text_channel(bot, target_channel_id)
    if notify_channel is None or notify_channel.guild.id != guild_id:
        update_linkedin_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            profile_name=profile_name,
            last_checked_at=checked_at,
            last_error="Notify channel not found in the selected guild.",
        )
        logger.warning(
            "Notify channel %s not found for LinkedIn subscription %s",
            target_channel_id,
            subscription_id,
        )
        return

    posts_to_send = list(reversed(new_posts[:LINKEDIN_MAX_POSTS_PER_RUN]))
    for post in posts_to_send:
        embed_kwargs = {
            "title": f"New LinkedIn post from {profile_name}",
            "description": clip_text(str(post.get("text") or "Open LinkedIn to view the new post."), max_chars=350),
            "color": discord.Color.blue(),
        }
        post_url = str(post.get("post_url") or "").strip()
        if post_url:
            embed_kwargs["url"] = post_url
        embed = discord.Embed(
            **embed_kwargs,
        )
        published_at = str(post.get("published_at") or "").strip()
        if published_at:
            embed.add_field(name="Published", value=f"`{published_at}`", inline=False)
        embed.set_footer(text="LinkedIn Notification")
        await notify_channel.send(embed=embed)

    newest_post = new_posts[0]
    update_linkedin_subscription_runtime_state(
        subscription_id,
        guild_id=guild_id,
        profile_name=profile_name,
        last_post_id=str(newest_post.get("post_id") or "").strip(),
        last_post_url=str(newest_post.get("post_url") or "").strip(),
        last_post_text=str(newest_post.get("text") or "").strip(),
        last_published_at=str(newest_post.get("published_at") or "").strip(),
        last_checked_at=checked_at,
        last_posted_at=datetime.now(UTC).isoformat(),
        last_error="",
    )
    record_action_safe(
        action="linkedin_notify",
        status="success",
        moderator="system",
        target=f"{notify_channel.name} ({notify_channel.id})",
        reason=truncate_log_text(f"{profile_name} - {newest_post.get('post_url') or ''}"),
        guild_id=guild_id,
    )
    logger.info(
        "LinkedIn subscription posted %d new post(s) for %s into channel %s",
        len(posts_to_send),
        profile_name,
        notify_channel.id,
    )


# Retry-After hint from the most recent LinkedIn 429, consumed by the monitor loop.
_LINKEDIN_RETRY_AFTER_HINT: float | None = None


async def poll_linkedin_subscriptions():
    """Poll every enabled LinkedIn subscription once.

    Returns True when at least one subscription was rate limited (HTTP 429), which
    the monitor loop uses to decide whether to back off. A 429 is logged as a
    warning rather than an exception with a full traceback: it is an expected,
    self-healing condition, and a traceback per poll buries real faults.
    """
    global _LINKEDIN_RETRY_AFTER_HINT

    subscriptions = list_linkedin_subscriptions(enabled_only=True)
    if not subscriptions:
        return False
    rate_limited = False
    for subscription in subscriptions:
        try:
            await process_linkedin_subscription(subscription)
        except LinkedInRateLimitedError as exc:
            rate_limited = True
            if exc.retry_after_seconds is not None:
                _LINKEDIN_RETRY_AFTER_HINT = exc.retry_after_seconds
            logger.warning(
                "LinkedIn subscription rate limited for id=%s (HTTP %s)%s; will back off.",
                subscription.get("id"),
                exc.status_code,
                f", retry after {exc.retry_after_seconds:.0f}s"
                if exc.retry_after_seconds is not None
                else "",
            )
        except Exception:
            logger.exception(
                "LinkedIn subscription poll failed for id=%s",
                subscription.get("id"),
            )
    return rate_limited


def _linkedin_backoff_seconds(consecutive_rate_limits: int, retry_after_seconds: float | None) -> int:
    """Seconds to wait after ``consecutive_rate_limits`` consecutive HTTP 429s.

    Uses the larger of LinkedIn's ``Retry-After`` hint and an exponential floor
    (``base * 2**(n-1)``), so we never poll sooner than the server asked and never
    retry a throttled host faster than our own ramp. The result is capped so a bad
    or hostile header cannot park the monitor indefinitely.
    """
    attempts = max(1, int(consecutive_rate_limits or 1))
    # Cap the exponent before shifting so a long outage cannot build a huge int.
    exponent = min(attempts - 1, 16)
    exponential = int(LINKEDIN_RATE_LIMIT_BACKOFF_BASE_SECONDS) * (2**exponent)
    candidates = [exponential]
    if retry_after_seconds is not None:
        candidates.append(int(retry_after_seconds))
    wait_seconds = max(candidates)
    return max(1, min(wait_seconds, int(LINKEDIN_RATE_LIMIT_BACKOFF_MAX_SECONDS)))


async def linkedin_monitor_loop():
    logger.info(
        "LinkedIn monitor active: polling every %s seconds",
        LINKEDIN_POLL_INTERVAL_SECONDS,
    )
    # Declared global because the loop both reads and clears the hint; without
    # this, the assignment below makes the name local and the read above raises
    # UnboundLocalError on the very first 429.
    global _LINKEDIN_RETRY_AFTER_HINT

    consecutive_rate_limits = 0
    while not bot.is_closed():
        if consecutive_rate_limits > 0:
            wait_seconds = _linkedin_backoff_seconds(
                consecutive_rate_limits,
                _LINKEDIN_RETRY_AFTER_HINT,
            )
            logger.warning(
                "LinkedIn monitor backing off for %ds after %d consecutive rate limit(s).",
                wait_seconds,
                consecutive_rate_limits,
            )
            # Sleep in bounded slices so a long backoff still notices shutdown.
            remaining = wait_seconds
            while remaining > 0 and not bot.is_closed():
                slice_seconds = min(remaining, 30)
                await asyncio.sleep(slice_seconds)
                remaining -= slice_seconds
            if bot.is_closed():
                break
            _LINKEDIN_RETRY_AFTER_HINT = None
        else:
            await asyncio.sleep(LINKEDIN_POLL_INTERVAL_SECONDS)

        rate_limited = await poll_linkedin_subscriptions()
        if rate_limited:
            # Retained across iterations so the ramp actually escalates; cleared
            # only once a poll comes back clean.
            consecutive_rate_limits += 1
        else:
            consecutive_rate_limits = 0
            _LINKEDIN_RETRY_AFTER_HINT = None


def restart_linkedin_monitor_task():
    global linkedin_monitor_task
    if linkedin_monitor_task is not None and not linkedin_monitor_task.done():
        linkedin_monitor_task.cancel()
    linkedin_monitor_task = asyncio.create_task(linkedin_monitor_loop(), name="linkedin_monitor")


def schedule_linkedin_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_linkedin_monitor_task)


async def process_beta_program_subscription(subscription: dict):
    subscription_id = int(subscription.get("id") or 0)
    guild_id = int(subscription.get("guild_id") or 0)
    source_url = str(subscription.get("source_url") or "").strip()
    target_channel_id = int(subscription.get("target_channel_id") or 0)
    if subscription_id <= 0 or guild_id <= 0 or not source_url or target_channel_id <= 0:
        return
    if not is_managed_guild_id(guild_id):
        return
    if not get_effective_guild_feature_enabled(guild_id, "beta_program_notify_enabled", BETA_PROGRAM_NOTIFY_ENABLED):
        return

    checked_at = datetime.now(UTC).isoformat()
    try:
        resolved = await asyncio.to_thread(fetch_beta_testing_programs, source_url)
    except Exception as exc:
        update_beta_program_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            last_checked_at=checked_at,
            last_error=str(exc),
        )
        raise

    current_programs = resolved.get("programs") or []
    source_name = str(
        resolved.get("source_name") or subscription.get("source_name") or "GL.iNet Beta Programs"
    ).strip()
    previous_programs = parse_beta_program_snapshot_json(subscription.get("last_snapshot_json"))
    previous_programs_by_id = {str(item.get("program_id") or ""): item for item in previous_programs}
    current_programs_by_id = {str(item.get("program_id") or ""): item for item in current_programs}
    added_programs = [item for item in current_programs if item["program_id"] not in previous_programs_by_id]
    removed_programs = [item for item in previous_programs if item["program_id"] not in current_programs_by_id]
    snapshot_json = serialize_beta_program_snapshot(current_programs)

    if not added_programs and not removed_programs:
        update_beta_program_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            source_name=source_name,
            last_snapshot_json=snapshot_json,
            last_checked_at=checked_at,
            last_error="",
        )
        return

    notify_channel = await get_text_channel(bot, target_channel_id)
    if notify_channel is None or notify_channel.guild.id != guild_id:
        update_beta_program_subscription_runtime_state(
            subscription_id,
            guild_id=guild_id,
            source_name=source_name,
            last_snapshot_json=snapshot_json,
            last_checked_at=checked_at,
            last_error="Notify channel not found in the selected guild.",
        )
        logger.warning(
            "Notify channel %s not found for GL.iNet beta program subscription %s",
            target_channel_id,
            subscription_id,
        )
        return

    if added_programs:
        embed = discord.Embed(
            title="New GL.iNet beta program(s)",
            description="A new beta program was added to the GL.iNet beta testing page.",
            color=discord.Color.green(),
            url=source_url,
        )
        for program in added_programs[:BETA_PROGRAM_MAX_NOTIFICATIONS_PER_RUN]:
            value_lines = []
            if program.get("summary"):
                value_lines.append(clip_text(str(program["summary"]), max_chars=200))
            if program.get("deadline"):
                value_lines.append(f"Deadline: `{program['deadline']}`")
            if program.get("apply_url"):
                value_lines.append(f"[Apply here]({program['apply_url']})")
            embed.add_field(
                name=clip_text(str(program.get("title") or "Unknown Program"), max_chars=120),
                value="\n".join(value_lines) or "Open the beta page for details.",
                inline=False,
            )
        embed.set_footer(text="GL.iNet Beta Programs")
        await notify_channel.send(embed=embed)

    if removed_programs:
        embed = discord.Embed(
            title="GL.iNet beta program(s) removed",
            description="A beta program is no longer listed on the GL.iNet beta testing page.",
            color=discord.Color.orange(),
            url=source_url,
        )
        for program in removed_programs[:BETA_PROGRAM_MAX_NOTIFICATIONS_PER_RUN]:
            value_lines = []
            if program.get("summary"):
                value_lines.append(clip_text(str(program["summary"]), max_chars=200))
            if program.get("deadline"):
                value_lines.append(f"Last seen deadline: `{program['deadline']}`")
            if program.get("apply_url"):
                value_lines.append(f"[Last known link]({program['apply_url']})")
            embed.add_field(
                name=clip_text(str(program.get("title") or "Unknown Program"), max_chars=120),
                value="\n".join(value_lines) or "This program disappeared from the beta page.",
                inline=False,
            )
        embed.set_footer(text="GL.iNet Beta Programs")
        await notify_channel.send(embed=embed)

    update_beta_program_subscription_runtime_state(
        subscription_id,
        guild_id=guild_id,
        source_name=source_name,
        last_snapshot_json=snapshot_json,
        last_checked_at=checked_at,
        last_posted_at=datetime.now(UTC).isoformat(),
        last_error="",
    )
    record_action_safe(
        action="beta_program_notify",
        status="success",
        moderator="system",
        target=f"{notify_channel.name} ({notify_channel.id})",
        reason=truncate_log_text(
            f"added={len(added_programs)} removed={len(removed_programs)} source={source_url}",
        ),
        guild_id=guild_id,
    )
    logger.info(
        "GL.iNet beta program subscription posted %d added and %d removed program(s) into channel %s",
        len(added_programs),
        len(removed_programs),
        notify_channel.id,
    )


async def poll_beta_program_subscriptions():
    subscriptions = list_beta_program_subscriptions(enabled_only=True)
    if not subscriptions:
        return
    for subscription in subscriptions:
        try:
            await process_beta_program_subscription(subscription)
        except Exception:
            logger.exception(
                "GL.iNet beta program subscription poll failed for id=%s",
                subscription.get("id"),
            )


async def beta_program_monitor_loop():
    logger.info(
        "GL.iNet beta program monitor active: polling every %s seconds",
        BETA_PROGRAM_POLL_INTERVAL_SECONDS,
    )
    await poll_beta_program_subscriptions()
    while not bot.is_closed():
        await asyncio.sleep(BETA_PROGRAM_POLL_INTERVAL_SECONDS)
        await poll_beta_program_subscriptions()


def restart_beta_program_monitor_task():
    global beta_program_monitor_task
    if beta_program_monitor_task is not None and not beta_program_monitor_task.done():
        beta_program_monitor_task.cancel()
    beta_program_monitor_task = asyncio.create_task(beta_program_monitor_loop(), name="beta_program_monitor")


def schedule_beta_program_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_beta_program_monitor_task)


async def check_forum_announcements_once():
    if not any(
        get_effective_guild_feature_enabled(guild.id, "forum_announcements_enabled", False)
        for guild in bot.guilds
    ):
        return
    try:
        for guild in bot.guilds:
            if not get_effective_guild_feature_enabled(guild.id, "forum_announcements_enabled", False):
                continue
            channel_id = get_effective_guild_setting(guild.id, "forum_announcements_channel_id", 0)
            if channel_id <= 0:
                continue
            settings = load_guild_settings(guild.id)
            base_url = str(settings.get("discourse_base_url") or FORUM_BASE_URL).strip()
            api_key = str(settings.get("discourse_api_key") or "").strip()
            api_username = str(settings.get("discourse_api_username") or "").strip()
            category_path = str(settings.get("forum_announcements_category_path") or "").strip() or DEFAULT_FORUM_ANNOUNCEMENT_CATEGORY_PATH
            max(1, int(settings.get("forum_announcements_refresh_minutes") or 60))
            try:
                html, source_url = await asyncio.to_thread(
                    fetch_announcement_category_html,
                    base_url=base_url,
                    category_path=category_path,
                    api_key=api_key,
                    api_username=api_username,
                )
            except DiscourseRateLimitError:
                logger.warning("Forum announcements rate limited for guild %s", guild.id)
                continue
            except Exception:
                logger.exception("Failed fetching forum announcements for guild %s", guild.id)
                continue
            topics = parse_announcement_topics(html, source_url=source_url)
            if not topics:
                continue
            with with_db(commit=True) as conn:
                seen_ids = load_announcement_seen_topic_ids(conn, guild.id)
                new_topics = [topic for topic in topics if int(topic.get("id") or 0) not in seen_ids]
                for topic in new_topics:
                    mark_announcement_topic_posted(conn, guild.id, int(topic.get("id") or 0))
            if not new_topics:
                continue
            channel = bot.get_channel(channel_id)
            if channel is None:
                try:
                    channel = await bot.fetch_channel(channel_id)
                except Exception:
                    logger.warning("Announcement channel %s not found for guild %s", channel_id, guild.id)
                    continue
            if not isinstance(channel, (discord.TextChannel, discord.Thread)) or getattr(getattr(channel, "guild", None), "id", None) != guild.id:
                logger.warning("Refusing to post forum announcements: channel %s is not in guild %s", channel_id, guild.id)
                continue
            for topic in new_topics:
                title = str(topic.get("title") or "New Announcement").strip()
                url = str(topic.get("url") or "").strip()
                excerpt = str(topic.get("excerpt") or "").strip()
                description = clip_text(excerpt or "Open the forum post for full details.", max_chars=350)
                embed = discord.Embed(
                    title=title,
                    description=description,
                    url=url or None,
                    color=discord.Color.gold(),
                )
                embed.set_footer(text="GL.iNet Forum Announcement")
                try:
                    await channel.send(embed=embed)
                except discord.Forbidden:
                    logger.warning("Missing send permission in announcement channel %s for guild %s", channel_id, guild.id)
                except discord.HTTPException:
                    logger.exception("Failed posting announcement to channel %s for guild %s", channel_id, guild.id)
            logger.info(
                "Posted %d forum announcement(s) for guild %s into channel %s",
                len(new_topics),
                guild.id,
                channel_id,
            )
    except Exception:
        logger.exception("Unexpected failure while processing forum announcements")


async def _forum_monitor_loop():
    """Background loop for forum post monitoring."""
    from app.forum_monitor import check_new_posts

    poll_interval = int(os.getenv("FORUM_POLL_INTERVAL_SECONDS", "300"))
    while True:
        try:
            async with asyncio.timeout(120):
                count = await check_new_posts()
            if count > 0:
                logger.info("Forum monitor: posted %d new alerts", count)
        except Exception:
            logger.exception("Forum monitor loop iteration failed")
        await asyncio.sleep(poll_interval)


async def forum_announcement_monitor_loop():
    await check_forum_announcements_once()
    while not bot.is_closed():
        refresh_minutes = 60
        try:
            for guild in bot.guilds:
                if get_effective_guild_feature_enabled(guild.id, "forum_announcements_enabled", False):
                    settings = load_guild_settings(guild.id)
                    refresh_minutes = min(refresh_minutes, max(1, int(settings.get("forum_announcements_refresh_minutes") or 60)))
        except Exception:
            logger.exception("Failed resolving forum announcement refresh interval")
        await asyncio.sleep(refresh_minutes * 60)
        await check_forum_announcements_once()


def restart_forum_announcement_monitor_task():
    global forum_announcement_task
    if forum_announcement_task is not None and not forum_announcement_task.done():
        forum_announcement_task.cancel()
    forum_announcement_task = asyncio.create_task(
        forum_announcement_monitor_loop(), name="forum_announcement_monitor"
    )


def schedule_forum_announcement_monitor_restart():
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        return
    loop.call_soon_threadsafe(restart_forum_announcement_monitor_task)


def refresh_runtime_settings_from_env(_updated_values=None):
    global LOG_LEVEL
    global CONTAINER_LOG_LEVEL
    global DISCORD_LOG_LEVEL
    global BOT_LOG_CHANNEL_ID
    global FORUM_BASE_URL
    global FORUM_MAX_RESULTS
    global FORUM_REQUEST_TIMEOUT_SECONDS
    global FORUM_API_KEY
    global FORUM_API_USERNAME
    global OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS
    global OPENWRT_FORUM_API_KEY
    global OPENWRT_FORUM_API_USERNAME
    global REDDIT_SUBREDDIT
    global DOCS_MAX_RESULTS_PER_SITE
    global DOCS_INDEX_TTL_SECONDS
    global SEARCH_RESPONSE_MAX_CHARS
    global MODERATOR_ROLE_IDS
    global MOD_LOG_CHANNEL_ID
    global KICK_PRUNE_HOURS
    global CSV_ROLE_ASSIGN_MAX_NAMES
    global FIRMWARE_FEED_URL
    global FIRMWARE_MONITOR_ENABLED
    global FIRMWARE_NOTIFY_CHANNEL_ID
    global FIRMWARE_CHECK_SCHEDULE
    global REDDIT_FEED_NOTIFY_ENABLED
    global REDDIT_FEED_CHECK_SCHEDULE
    global FIRMWARE_REQUEST_TIMEOUT_SECONDS
    global FIRMWARE_RELEASE_NOTES_MAX_CHARS
    global WEB_DISCORD_CATALOG_TTL_SECONDS
    global WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS
    global WEB_BULK_ASSIGN_TIMEOUT_SECONDS
    global WEB_BOT_PROFILE_TIMEOUT_SECONDS
    global WEB_AVATAR_MAX_UPLOAD_BYTES
    global WEB_HTTPS_ENABLED
    global WEB_HTTPS_PORT
    global COMMAND_RESPONSES_EPHEMERAL
    global PUPPY_IMAGE_API_URL
    global PUPPY_IMAGE_TIMEOUT_SECONDS
    global SHORTENER_BASE_URL
    global SHORTENER_HOST
    global SHORTENER_ENABLED
    global SHORTENER_TIMEOUT_SECONDS
    global YOUTUBE_NOTIFY_ENABLED
    global YOUTUBE_POLL_INTERVAL_SECONDS
    global YOUTUBE_REQUEST_TIMEOUT_SECONDS
    global LINKEDIN_NOTIFY_ENABLED
    global LINKEDIN_POLL_INTERVAL_SECONDS
    global LINKEDIN_REQUEST_TIMEOUT_SECONDS
    global BETA_PROGRAM_PAGE_URL
    global BETA_PROGRAM_NOTIFY_ENABLED
    global BETA_PROGRAM_POLL_INTERVAL_SECONDS
    global BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS
    global SERVICE_MONITOR_ENABLED
    global SERVICE_MONITOR_CHECK_SCHEDULE
    global SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS
    global SERVICE_MONITOR_TARGETS_JSON
    global SERVICE_MONITOR_DEFAULT_CHANNEL_ID
    global UPTIME_STATUS_ENABLED
    global UPTIME_STATUS_NOTIFY_ENABLED
    global UPTIME_STATUS_TIMEOUT_SECONDS
    global UPTIME_STATUS_CHECK_SCHEDULE
    global UPTIME_STATUS_NOTIFY_CHANNEL_ID
    global UPTIME_STATUS_PAGE_URL
    global UPTIME_STATUS_INSTANCE_URL
    global UPTIME_STATUS_API_KEY
    global UPTIME_STATUS_VERIFY_TLS

    LOG_LEVEL = normalize_log_level(os.getenv("LOG_LEVEL", LOG_LEVEL), fallback=LOG_LEVEL)
    CONTAINER_LOG_LEVEL = normalize_log_level(
        os.getenv("CONTAINER_LOG_LEVEL", CONTAINER_LOG_LEVEL),
        fallback=CONTAINER_LOG_LEVEL,
    )
    DISCORD_LOG_LEVEL = normalize_log_level(
        os.getenv("DISCORD_LOG_LEVEL", DISCORD_LOG_LEVEL),
        fallback=DISCORD_LOG_LEVEL,
    )
    logger.setLevel(to_logging_level(LOG_LEVEL))
    console_handler.setLevel(to_logging_level(LOG_LEVEL))
    file_handler.setLevel(to_logging_level(LOG_LEVEL))
    container_error_handler.setLevel(to_logging_level(CONTAINER_LOG_LEVEL))
    apply_external_logger_levels()

    raw_bot_log_channel_id = os.getenv("BOT_LOG_CHANNEL_ID")
    if raw_bot_log_channel_id is None or str(raw_bot_log_channel_id).strip() == "":
        raw_bot_log_channel_id = os.getenv("GENERAL_CHANNEL_ID", BOT_LOG_CHANNEL_ID)
    BOT_LOG_CHANNEL_ID = parse_int_setting(
        raw_bot_log_channel_id,
        BOT_LOG_CHANNEL_ID,
        minimum=0,
    )
    FORUM_BASE_URL = os.getenv("FORUM_BASE_URL", FORUM_BASE_URL).rstrip("/")
    FORUM_MAX_RESULTS = parse_int_setting(os.getenv("FORUM_MAX_RESULTS", FORUM_MAX_RESULTS), FORUM_MAX_RESULTS, minimum=1)
    FORUM_REQUEST_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("FORUM_REQUEST_TIMEOUT_SECONDS", FORUM_REQUEST_TIMEOUT_SECONDS),
        FORUM_REQUEST_TIMEOUT_SECONDS,
        minimum=1,
    )
    FORUM_API_KEY = str(os.getenv("FORUM_API_KEY", FORUM_API_KEY) or "").strip()
    FORUM_API_USERNAME = str(os.getenv("FORUM_API_USERNAME", FORUM_API_USERNAME) or "").strip()
    OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS", OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS),
        OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS,
        minimum=1,
    )
    OPENWRT_FORUM_API_KEY = str(os.getenv("OPENWRT_FORUM_API_KEY", OPENWRT_FORUM_API_KEY) or "").strip()
    OPENWRT_FORUM_API_USERNAME = str(os.getenv("OPENWRT_FORUM_API_USERNAME", OPENWRT_FORUM_API_USERNAME) or "").strip()
    REDDIT_SUBREDDIT = normalize_reddit_subreddit_setting(
        os.getenv("REDDIT_SUBREDDIT", REDDIT_SUBREDDIT),
        fallback_value=REDDIT_SUBREDDIT,
    )
    COMMAND_RESPONSES_EPHEMERAL = is_truthy_env_value(
        os.getenv(
            "COMMAND_RESPONSES_EPHEMERAL",
            "true" if COMMAND_RESPONSES_EPHEMERAL else "false",
        ),
        default_value=COMMAND_RESPONSES_EPHEMERAL,
    )
    PUPPY_IMAGE_API_URL = normalize_http_url_setting(
        os.getenv("PUPPY_IMAGE_API_URL", PUPPY_IMAGE_API_URL),
        PUPPY_IMAGE_API_URL,
        "PUPPY_IMAGE_API_URL",
    )
    PUPPY_IMAGE_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("PUPPY_IMAGE_TIMEOUT_SECONDS", PUPPY_IMAGE_TIMEOUT_SECONDS),
        PUPPY_IMAGE_TIMEOUT_SECONDS,
        minimum=1,
    )
    SHORTENER_BASE_URL = normalize_http_url_setting(
        os.getenv("SHORTENER_BASE_URL", SHORTENER_BASE_URL),
        SHORTENER_BASE_URL,
        "SHORTENER_BASE_URL",
    ).rstrip("/")
    SHORTENER_HOST = urllib.parse.urlparse(SHORTENER_BASE_URL).netloc.lower()
    SHORTENER_ENABLED = is_truthy_env_value(
        os.getenv("SHORTENER_ENABLED", "true" if SHORTENER_ENABLED else "false"),
        default_value=SHORTENER_ENABLED,
    )
    SHORTENER_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("SHORTENER_TIMEOUT_SECONDS", SHORTENER_TIMEOUT_SECONDS),
        SHORTENER_TIMEOUT_SECONDS,
        minimum=1,
    )
    YOUTUBE_NOTIFY_ENABLED = is_truthy_env_value(
        os.getenv("YOUTUBE_NOTIFY_ENABLED", "true" if YOUTUBE_NOTIFY_ENABLED else "false"),
        default_value=YOUTUBE_NOTIFY_ENABLED,
    )
    YOUTUBE_POLL_INTERVAL_SECONDS = parse_int_setting(
        os.getenv("YOUTUBE_POLL_INTERVAL_SECONDS", YOUTUBE_POLL_INTERVAL_SECONDS),
        YOUTUBE_POLL_INTERVAL_SECONDS,
        minimum=30,
    )
    YOUTUBE_REQUEST_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("YOUTUBE_REQUEST_TIMEOUT_SECONDS", YOUTUBE_REQUEST_TIMEOUT_SECONDS),
        YOUTUBE_REQUEST_TIMEOUT_SECONDS,
        minimum=5,
    )
    LINKEDIN_NOTIFY_ENABLED = is_truthy_env_value(
        os.getenv("LINKEDIN_NOTIFY_ENABLED", "true" if LINKEDIN_NOTIFY_ENABLED else "false"),
        default_value=LINKEDIN_NOTIFY_ENABLED,
    )
    LINKEDIN_POLL_INTERVAL_SECONDS = parse_int_setting(
        os.getenv("LINKEDIN_POLL_INTERVAL_SECONDS", LINKEDIN_POLL_INTERVAL_SECONDS),
        LINKEDIN_POLL_INTERVAL_SECONDS,
        minimum=60,
    )
    LINKEDIN_REQUEST_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("LINKEDIN_REQUEST_TIMEOUT_SECONDS", LINKEDIN_REQUEST_TIMEOUT_SECONDS),
        LINKEDIN_REQUEST_TIMEOUT_SECONDS,
        minimum=5,
    )
    BETA_PROGRAM_PAGE_URL = normalize_http_url_setting(
        os.getenv("BETA_PROGRAM_PAGE_URL", BETA_PROGRAM_PAGE_URL),
        BETA_PROGRAM_PAGE_URL,
        "BETA_PROGRAM_PAGE_URL",
    )
    BETA_PROGRAM_NOTIFY_ENABLED = is_truthy_env_value(
        os.getenv("BETA_PROGRAM_NOTIFY_ENABLED", "true" if BETA_PROGRAM_NOTIFY_ENABLED else "false"),
        default_value=BETA_PROGRAM_NOTIFY_ENABLED,
    )
    BETA_PROGRAM_POLL_INTERVAL_SECONDS = parse_int_setting(
        os.getenv("BETA_PROGRAM_POLL_INTERVAL_SECONDS", BETA_PROGRAM_POLL_INTERVAL_SECONDS),
        BETA_PROGRAM_POLL_INTERVAL_SECONDS,
        minimum=60,
    )
    BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS", BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS),
        BETA_PROGRAM_REQUEST_TIMEOUT_SECONDS,
        minimum=5,
    )
    SERVICE_MONITOR_ENABLED = is_truthy_env_value(
        os.getenv("SERVICE_MONITOR_ENABLED", "true" if SERVICE_MONITOR_ENABLED else "false"),
        default_value=SERVICE_MONITOR_ENABLED,
    )
    candidate_service_monitor_schedule = (
        str(os.getenv("SERVICE_MONITOR_CHECK_SCHEDULE", SERVICE_MONITOR_CHECK_SCHEDULE)).strip()
        or SERVICE_MONITOR_CHECK_SCHEDULE
    )
    if croniter.is_valid(candidate_service_monitor_schedule):
        SERVICE_MONITOR_CHECK_SCHEDULE = candidate_service_monitor_schedule
    else:
        logger.warning(
            "Ignoring invalid SERVICE_MONITOR_CHECK_SCHEDULE value: %s",
            candidate_service_monitor_schedule,
        )
    SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS", SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS),
        SERVICE_MONITOR_REQUEST_TIMEOUT_SECONDS,
        minimum=3,
    )
    SERVICE_MONITOR_TARGETS_JSON = str(os.getenv("SERVICE_MONITOR_TARGETS_JSON", SERVICE_MONITOR_TARGETS_JSON) or "").strip()
    SERVICE_MONITOR_DEFAULT_CHANNEL_ID = parse_int_setting(
        os.getenv("SERVICE_MONITOR_DEFAULT_CHANNEL_ID", SERVICE_MONITOR_DEFAULT_CHANNEL_ID),
        SERVICE_MONITOR_DEFAULT_CHANNEL_ID,
        minimum=0,
    )
    UPTIME_STATUS_ENABLED = is_truthy_env_value(
        os.getenv("UPTIME_STATUS_ENABLED", "true" if UPTIME_STATUS_ENABLED else "false"),
        default_value=UPTIME_STATUS_ENABLED,
    )
    UPTIME_STATUS_NOTIFY_ENABLED = is_truthy_env_value(
        os.getenv("UPTIME_STATUS_NOTIFY_ENABLED", "true" if UPTIME_STATUS_NOTIFY_ENABLED else "false"),
        default_value=UPTIME_STATUS_NOTIFY_ENABLED,
    )
    UPTIME_STATUS_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("UPTIME_STATUS_TIMEOUT_SECONDS", UPTIME_STATUS_TIMEOUT_SECONDS),
        UPTIME_STATUS_TIMEOUT_SECONDS,
        minimum=1,
    )
    candidate_uptime_status_schedule = (
        str(os.getenv("UPTIME_STATUS_CHECK_SCHEDULE", UPTIME_STATUS_CHECK_SCHEDULE)).strip()
        or UPTIME_STATUS_CHECK_SCHEDULE
    )
    if croniter.is_valid(candidate_uptime_status_schedule):
        UPTIME_STATUS_CHECK_SCHEDULE = candidate_uptime_status_schedule
    else:
        logger.warning("Ignoring invalid UPTIME_STATUS_CHECK_SCHEDULE value: %s", candidate_uptime_status_schedule)
    UPTIME_STATUS_NOTIFY_CHANNEL_ID = parse_int_setting(
        os.getenv("UPTIME_STATUS_NOTIFY_CHANNEL_ID", UPTIME_STATUS_NOTIFY_CHANNEL_ID),
        UPTIME_STATUS_NOTIFY_CHANNEL_ID,
        minimum=0,
    )
    UPTIME_STATUS_PAGE_URL = normalize_http_url_setting(
        os.getenv("UPTIME_STATUS_PAGE_URL", UPTIME_STATUS_PAGE_URL),
        "",
        "UPTIME_STATUS_PAGE_URL",
    )
    UPTIME_STATUS_INSTANCE_URL = normalize_http_url_setting(
        os.getenv("UPTIME_STATUS_INSTANCE_URL", UPTIME_STATUS_INSTANCE_URL),
        "",
        "UPTIME_STATUS_INSTANCE_URL",
    )
    UPTIME_STATUS_API_KEY = str(
        os.getenv("UPTIME_STATUS_API_KEY", default_uptime_api_key(UPTIME_STATUS_INSTANCE_URL) or UPTIME_STATUS_API_KEY) or ""
    ).strip()
    UPTIME_STATUS_VERIFY_TLS = is_truthy_env_value(
        os.getenv("UPTIME_STATUS_VERIFY_TLS", "true" if UPTIME_STATUS_VERIFY_TLS else "false"),
        default_value=UPTIME_STATUS_VERIFY_TLS,
    )
    configure_uptime_status_source()
    DOCS_MAX_RESULTS_PER_SITE = parse_int_setting(
        os.getenv("DOCS_MAX_RESULTS_PER_SITE", DOCS_MAX_RESULTS_PER_SITE),
        DOCS_MAX_RESULTS_PER_SITE,
        minimum=1,
    )
    DOCS_INDEX_TTL_SECONDS = parse_int_setting(
        os.getenv("DOCS_INDEX_TTL_SECONDS", DOCS_INDEX_TTL_SECONDS),
        DOCS_INDEX_TTL_SECONDS,
        minimum=60,
    )
    SEARCH_RESPONSE_MAX_CHARS = parse_int_setting(
        os.getenv("SEARCH_RESPONSE_MAX_CHARS", SEARCH_RESPONSE_MAX_CHARS),
        SEARCH_RESPONSE_MAX_CHARS,
        minimum=200,
    )

    moderator_role_id = parse_int_setting(
        os.getenv("MODERATOR_ROLE_ID", next(iter(MODERATOR_ROLE_IDS))),
        next(iter(MODERATOR_ROLE_IDS)),
        minimum=1,
    )
    admin_role_id = parse_int_setting(
        os.getenv("ADMIN_ROLE_ID", moderator_role_id),
        moderator_role_id,
        minimum=1,
    )
    MODERATOR_ROLE_IDS = {moderator_role_id, admin_role_id}

    MOD_LOG_CHANNEL_ID = parse_int_setting(
        os.getenv("MOD_LOG_CHANNEL_ID", MOD_LOG_CHANNEL_ID),
        MOD_LOG_CHANNEL_ID,
        minimum=1,
    )
    KICK_PRUNE_HOURS = parse_int_setting(os.getenv("KICK_PRUNE_HOURS", KICK_PRUNE_HOURS), KICK_PRUNE_HOURS, minimum=1)
    CSV_ROLE_ASSIGN_MAX_NAMES = parse_int_setting(
        os.getenv("CSV_ROLE_ASSIGN_MAX_NAMES", CSV_ROLE_ASSIGN_MAX_NAMES),
        CSV_ROLE_ASSIGN_MAX_NAMES,
        minimum=1,
    )

    FIRMWARE_FEED_URL = normalize_http_url_setting(
        os.getenv("FIRMWARE_FEED_URL", FIRMWARE_FEED_URL),
        FIRMWARE_FEED_URL,
        "FIRMWARE_FEED_URL",
    )
    FIRMWARE_NOTIFY_CHANNEL_ID = parse_firmware_channel_id(
        os.getenv(
            "firmware_notification_channel",
            os.getenv("FIRMWARE_NOTIFICATION_CHANNEL", FIRMWARE_NOTIFY_CHANNEL_ID),
        ),
        FIRMWARE_NOTIFY_CHANNEL_ID,
    )
    FIRMWARE_MONITOR_ENABLED = is_truthy_env_value(
        os.getenv("FIRMWARE_MONITOR_ENABLED", "true" if FIRMWARE_MONITOR_ENABLED else "false"),
        default_value=FIRMWARE_MONITOR_ENABLED,
    )
    candidate_schedule = (
        os.getenv(
            "firmware_check_schedule",
            os.getenv("FIRMWARE_CHECK_SCHEDULE", FIRMWARE_CHECK_SCHEDULE),
        ).strip()
        or FIRMWARE_CHECK_SCHEDULE
    )
    if croniter.is_valid(candidate_schedule):
        FIRMWARE_CHECK_SCHEDULE = candidate_schedule
    else:
        logger.warning("Ignoring invalid firmware_check_schedule value: %s", candidate_schedule)
    candidate_reddit_schedule = (
        str(os.getenv("REDDIT_FEED_CHECK_SCHEDULE", REDDIT_FEED_CHECK_SCHEDULE)).strip() or REDDIT_FEED_CHECK_SCHEDULE
    )
    if croniter.is_valid(candidate_reddit_schedule):
        REDDIT_FEED_CHECK_SCHEDULE = candidate_reddit_schedule
    else:
        logger.warning(
            "Ignoring invalid REDDIT_FEED_CHECK_SCHEDULE value: %s",
            candidate_reddit_schedule,
        )
    REDDIT_FEED_NOTIFY_ENABLED = is_truthy_env_value(
        os.getenv("REDDIT_FEED_NOTIFY_ENABLED", "true" if REDDIT_FEED_NOTIFY_ENABLED else "false"),
        default_value=REDDIT_FEED_NOTIFY_ENABLED,
    )
    FIRMWARE_REQUEST_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("FIRMWARE_REQUEST_TIMEOUT_SECONDS", FIRMWARE_REQUEST_TIMEOUT_SECONDS),
        FIRMWARE_REQUEST_TIMEOUT_SECONDS,
        minimum=5,
    )
    FIRMWARE_RELEASE_NOTES_MAX_CHARS = parse_int_setting(
        os.getenv("FIRMWARE_RELEASE_NOTES_MAX_CHARS", FIRMWARE_RELEASE_NOTES_MAX_CHARS),
        FIRMWARE_RELEASE_NOTES_MAX_CHARS,
        minimum=200,
    )
    WEB_DISCORD_CATALOG_TTL_SECONDS = parse_int_setting(
        os.getenv("WEB_DISCORD_CATALOG_TTL_SECONDS", WEB_DISCORD_CATALOG_TTL_SECONDS),
        WEB_DISCORD_CATALOG_TTL_SECONDS,
        minimum=15,
    )
    WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv(
            "WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS",
            WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS,
        ),
        WEB_DISCORD_CATALOG_FETCH_TIMEOUT_SECONDS,
        minimum=5,
    )
    WEB_BULK_ASSIGN_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("WEB_BULK_ASSIGN_TIMEOUT_SECONDS", WEB_BULK_ASSIGN_TIMEOUT_SECONDS),
        WEB_BULK_ASSIGN_TIMEOUT_SECONDS,
        minimum=30,
    )
    WEB_BOT_PROFILE_TIMEOUT_SECONDS = parse_int_setting(
        os.getenv("WEB_BOT_PROFILE_TIMEOUT_SECONDS", WEB_BOT_PROFILE_TIMEOUT_SECONDS),
        WEB_BOT_PROFILE_TIMEOUT_SECONDS,
        minimum=5,
    )
    WEB_AVATAR_MAX_UPLOAD_BYTES = parse_int_setting(
        os.getenv("WEB_AVATAR_MAX_UPLOAD_BYTES", WEB_AVATAR_MAX_UPLOAD_BYTES),
        WEB_AVATAR_MAX_UPLOAD_BYTES,
        minimum=1024,
    )
    WEB_HTTPS_ENABLED = os.getenv("WEB_HTTPS_ENABLED", "true" if WEB_HTTPS_ENABLED else "false").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }
    WEB_HTTPS_PORT = parse_int_setting(
        os.getenv("WEB_HTTPS_PORT", WEB_HTTPS_PORT),
        WEB_HTTPS_PORT,
        minimum=1,
    )

    docs_index_cache.clear()
    discord_catalog_cache.clear()
    guild_settings_cache.clear()
    schedule_firmware_monitor_restart()
    schedule_reddit_feed_monitor_restart()
    schedule_youtube_monitor_restart()
    schedule_linkedin_monitor_restart()
    schedule_beta_program_monitor_restart()
    schedule_forum_tag_monitor_restart()
    schedule_service_monitor_restart()
    schedule_uptime_status_monitor_restart()
    logger.info("Runtime settings refreshed from environment")


def refresh_tag_responses_from_web(guild_id: int | str | None = None):
    safe_guild_id = normalize_target_guild_id(guild_id)
    get_tag_responses(safe_guild_id)
    if schedule_tag_command_refresh(safe_guild_id):
        logger.info(
            "Tag responses refreshed from storage for guild %s; runtime cache refresh scheduled",
            safe_guild_id,
        )
    else:
        logger.info(
            "Tag responses refreshed from storage for guild %s; runtime cache refresh deferred until bot loop is ready",
            safe_guild_id,
        )


def _record_web_admin_stop_event():
    now = time.time()
    with web_admin_supervisor_lock:
        cutoff = now - WEB_ADMIN_RESTART_WINDOW_SECONDS
        while web_admin_restart_events and web_admin_restart_events[0] < cutoff:
            web_admin_restart_events.popleft()
        web_admin_restart_events.append(now)
        return len(web_admin_restart_events)


async def _shutdown_container_after_delay(delay_seconds: int, reason: str):
    safe_delay = max(1, int(delay_seconds))
    logger.critical(
        "Container shutdown scheduled in %s seconds: %s",
        safe_delay,
        reason,
    )
    await asyncio.sleep(safe_delay)
    logger.critical("Shutting down container process now: %s", reason)
    os._exit(1)


def _schedule_web_admin_critical_shutdown(reason: str):
    global web_admin_shutdown_scheduled
    with web_admin_supervisor_lock:
        if web_admin_shutdown_scheduled:
            return
        web_admin_shutdown_scheduled = True
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        logger.critical(
            "Bot event loop unavailable; forcing immediate shutdown: %s",
            reason,
        )
        os._exit(1)
        return

    def _create_shutdown_task():
        asyncio.create_task(
            _shutdown_container_after_delay(WEB_ADMIN_CRITICAL_SHUTDOWN_DELAY_SECONDS, reason),
            name="web_admin_critical_shutdown",
        )

    loop.call_soon_threadsafe(_create_shutdown_task)


async def _send_web_admin_critical_alert(message: str):
    primary_guild_id = GUILD_ID if bot.get_guild(GUILD_ID) is not None else (bot.guilds[0].id if bot.guilds else GUILD_ID)
    channel_id = get_effective_logging_channel_id(primary_guild_id)
    if channel_id <= 0:
        logger.critical("Web admin critical alert could not be sent: no bot log channel configured.")
        return False

    channel = bot.get_channel(channel_id)
    if channel is None:
        try:
            channel = await bot.fetch_channel(channel_id)
        except discord.NotFound:
            logger.critical(
                "Web admin critical alert could not be sent: bot log channel %s not found.",
                channel_id,
            )
            return False
        except discord.Forbidden:
            logger.critical(
                "Web admin critical alert could not be sent: missing access to bot log channel %s.",
                channel_id,
            )
            return False
        except discord.HTTPException:
            logger.exception(
                "Web admin critical alert could not be sent: failed to fetch bot log channel %s.",
                channel_id,
            )
            return False

    if not isinstance(channel, (discord.TextChannel, discord.Thread)):
        logger.critical(
            "Web admin critical alert could not be sent: bot log channel %s is not text-based.",
            channel_id,
        )
        return False

    alert_message = f"🚨 **Critical:** {message}"
    try:
        await channel.send(alert_message)
        _schedule_web_admin_critical_shutdown(message)
        return True
    except discord.Forbidden:
        logger.critical(
            "Web admin critical alert could not be sent: missing send permission in bot log channel %s.",
            channel_id,
        )
        return False
    except discord.HTTPException:
        logger.exception("Failed to send web admin critical alert to channel %s.", channel_id)
        return False


def _dispatch_web_admin_critical_alert(message: str):
    primary_guild_id = GUILD_ID if bot.get_guild(GUILD_ID) is not None else (bot.guilds[0].id if bot.guilds else GUILD_ID)
    channel_id = get_effective_logging_channel_id(primary_guild_id)
    record_bot_log_channel_message("web_admin_critical", channel_id, message)
    loop = getattr(bot, "loop", None)
    if loop is None or not loop.is_running():
        with web_admin_supervisor_lock:
            web_admin_pending_critical_alerts.append(message)
        logger.critical("Web admin critical alert queued: bot event loop unavailable.")
        return

    future = asyncio.run_coroutine_threadsafe(
        _send_web_admin_critical_alert(message),
        loop,
    )

    def _on_complete(done_future):
        try:
            sent = bool(done_future.result())
            if not sent:
                logger.critical("Web admin critical alert dispatch completed but was not delivered.")
        except Exception:
            logger.exception("Web admin critical alert dispatch failed.")

    future.add_done_callback(_on_complete)


async def _flush_web_admin_pending_critical_alerts():
    pending_messages = []
    with web_admin_supervisor_lock:
        while web_admin_pending_critical_alerts:
            pending_messages.append(web_admin_pending_critical_alerts.popleft())
    for message in pending_messages:
        await _send_web_admin_critical_alert(message)


def start_web_admin_server():
    global web_admin_thread
    if not WEB_ENABLED:
        logger.info("Web admin interface disabled via WEB_ENABLED")
        return
    if web_admin_thread is not None and web_admin_thread.is_alive():
        return

    def runner():
        global web_admin_thread
        while True:
            stop_reason = "stopped"
            try:
                start_web_admin_interface(
                    host=WEB_BIND_HOST,
                    port=WEB_PORT,
                    https_port=WEB_HTTPS_PORT,
                    https_enabled=WEB_HTTPS_ENABLED,
                    data_dir=DATA_DIR,
                    env_file_path=WEB_ENV_FILE,
                    tag_responses_file=TAG_RESPONSES_FILE,
                    default_admin_email=WEB_ADMIN_DEFAULT_EMAIL,
                    default_admin_password=WEB_ADMIN_DEFAULT_PASSWORD,
                    on_get_guilds=run_web_get_guilds,
                    on_get_guild_settings=run_web_get_guild_settings,
                    on_save_guild_settings=run_web_save_guild_settings,
                    on_get_tag_responses=run_web_get_tag_responses,
                    on_save_tag_responses=run_web_save_tag_responses,
                    on_bulk_assign_role_csv=run_web_bulk_role_assignment,
                    on_post_channel_message=run_web_post_channel_message,
                    on_get_discord_catalog=run_web_get_discord_catalog,
                    on_refresh_discord_catalog=run_web_refresh_discord_catalog,
                    on_get_command_permissions=run_web_get_command_permissions,
                    on_save_command_permissions=run_web_update_command_permissions,
                    on_get_honeypot=run_web_get_honeypot,
                    on_manage_honeypot=run_web_manage_honeypot,
                    on_get_actions=run_web_get_actions,
                    on_get_members=run_web_get_members,
                    on_manage_member=run_web_manage_member,
                    on_get_member_history=run_web_get_member_history,
                    on_get_member_activity=run_web_get_member_activity,
                    on_export_member_activity=run_web_export_member_activity,
                    on_get_discourse_activity=run_web_get_discourse_activity,
                    on_query_discourse_activity=run_web_query_discourse_activity,
                    on_get_moderation_cases=run_web_get_moderation_cases,
                    on_get_automod=run_web_get_automod,
                    on_save_automod=run_web_save_automod,
                    on_export_moderation_cases=run_web_export_moderation_cases,
                    on_get_reddit_feeds=run_web_get_reddit_feeds,
                    on_manage_reddit_feeds=run_web_manage_reddit_feeds,
                    on_get_forum_tags=get_forum_tag_web_callbacks().run_web_get_forum_tags,
                    on_manage_forum_tags=get_forum_tag_web_callbacks().run_web_manage_forum_tags,
                    on_get_forum_tag_options=get_forum_tag_web_callbacks().run_web_get_forum_tag_options,
                    on_get_forum_category_options=get_forum_tag_web_callbacks().run_web_get_forum_category_options,
                    on_get_reddit_auto_responds=run_web_get_reddit_auto_responds,
                    on_manage_reddit_auto_responds=run_web_manage_reddit_auto_responds,
                    on_get_youtube_subscriptions=run_web_get_youtube_subscriptions,
                    on_manage_youtube_subscriptions=run_web_manage_youtube_subscriptions,
                    on_get_linkedin_subscriptions=run_web_get_linkedin_subscriptions,
                    on_manage_linkedin_subscriptions=run_web_manage_linkedin_subscriptions,
                    on_get_beta_program_subscriptions=run_web_get_beta_program_subscriptions,
                    on_manage_beta_program_subscriptions=run_web_manage_beta_program_subscriptions,
                    on_get_role_access_mappings=run_web_get_role_access_mappings,
                    on_manage_role_access_mappings=run_web_manage_role_access_mappings,
                    on_get_reaction_roles=run_web_get_reaction_roles,
                    on_manage_reaction_roles=run_web_manage_reaction_roles,
                    on_get_bot_profile=run_web_get_bot_profile,
                    on_update_bot_profile=run_web_update_bot_profile,
                    on_update_bot_avatar=run_web_update_bot_avatar,
                    on_get_health_status=run_web_get_health_status,
                    on_get_translate_channels=run_web_get_translate_channels,
                    on_manage_translate_channels=run_web_manage_translate_channels,
                    on_get_ticket_settings=run_web_get_ticket_settings,
                    on_save_ticket_settings=run_web_save_ticket_settings,
                    on_request_restart=run_web_request_restart,
                    on_leave_guild=run_web_leave_guild,
                    logger=logger,
                )
                stop_reason = "stopped unexpectedly without exception"
                logger.error("Web admin interface stopped unexpectedly")
            except Exception:
                stop_reason = "crashed with exception"
                logger.exception("Web admin interface stopped unexpectedly")

            stop_events = _record_web_admin_stop_event()
            if stop_events > WEB_ADMIN_RESTART_MAX_ATTEMPTS:
                critical_message = (
                    "Web admin interface stopped repeatedly and hit restart limit: "
                    f"{stop_events} stops within {WEB_ADMIN_RESTART_WINDOW_SECONDS // 60} minutes. "
                    "Automatic restarts halted. Container shutdown scheduled in 10 minutes."
                )
                logger.critical(critical_message)
                _dispatch_web_admin_critical_alert(critical_message)
                break

            logger.warning(
                "Web admin %s. Restarting (%s/%s) within %s-minute window.",
                stop_reason,
                stop_events,
                WEB_ADMIN_RESTART_MAX_ATTEMPTS,
                WEB_ADMIN_RESTART_WINDOW_SECONDS // 60,
            )
            time.sleep(WEB_ADMIN_RESTART_DELAY_SECONDS)

        web_admin_thread = None

    web_admin_thread = threading.Thread(target=runner, name="web_admin", daemon=True)
    web_admin_thread.start()


def search_discourse_links(
    *,
    base_url: str,
    query: str,
    max_results: int,
    source_name: str,
    timeout_seconds: int,
    api_key: str = "",
    api_username: str = "",
):
    try:
        topics = search_discourse_topics(
            base_url=base_url,
            query=query,
            max_results=max_results,
            source_name=source_name,
            timeout_seconds=timeout_seconds,
            user_agent=REDDIT_REQUEST_USER_AGENT,
            api_key=api_key,
            api_username=api_username,
        )
    except DiscourseRateLimitError:
        logger.warning("%s search rate limited for query: %s", source_name, query)
        return [], f"❌ {source_name} search is rate-limited right now. Please try again in a minute."
    except (requests.RequestException, DiscourseApiError):
        logger.exception("%s search failed for query: %s", source_name, query)
        return [], f"❌ Failed to fetch {source_name} results."
    return topics, ""


def search_forum_links(query: str, guild_id: int | str | None = None):
    discourse_settings = resolve_discourse_forum_settings(guild_id)
    if not discourse_settings.get("enabled"):
        return [], "❌ Forum integration is disabled for this guild."
    if DISCOURSE_FEATURE_SEARCH not in set(discourse_settings.get("features") or []):
        return [], "❌ Forum search is disabled for this guild."
    return search_discourse_links(
        base_url=str(discourse_settings.get("base_url") or FORUM_BASE_URL),
        query=query,
        max_results=FORUM_MAX_RESULTS,
        source_name="GL.iNet forum",
        timeout_seconds=int(discourse_settings.get("timeout_seconds") or FORUM_REQUEST_TIMEOUT_SECONDS),
        api_key=str(discourse_settings.get("api_key") or FORUM_API_KEY),
        api_username=str(discourse_settings.get("api_username") or FORUM_API_USERNAME),
    )


def search_openwrt_forum_links(query: str):
    return search_discourse_links(
        base_url=OPENWRT_FORUM_BASE_URL,
        query=query,
        max_results=OPENWRT_FORUM_MAX_RESULTS,
        source_name="OpenWrt forum",
        timeout_seconds=OPENWRT_FORUM_REQUEST_TIMEOUT_SECONDS,
        api_key=OPENWRT_FORUM_API_KEY,
        api_username=OPENWRT_FORUM_API_USERNAME,
    )


def search_reddit_posts(query: str):
    try:
        data = fetch_reddit_json(
            [
                f"/r/{REDDIT_SUBREDDIT}/search.json",
                f"/r/{REDDIT_SUBREDDIT}/search/.json",
            ],
            params={
                "q": query,
                "sort": "relevance",
                "limit": REDDIT_MAX_RESULTS,
                "t": "all",
                "raw_json": 1,
                "restrict_sr": 1,
            },
            timeout_seconds=10,
        )
    except requests.HTTPError as exc:
        status_code = getattr(exc.response, "status_code", None)
        if status_code == 429:
            logger.warning("Reddit search rate limited for query: %s", query)
            return [], "❌ Reddit search is rate-limited right now. Please try again soon."
        if status_code == 403:
            logger.warning("Reddit search blocked with HTTP 403 for query: %s; retrying fallback search.", query)
            try:
                return fetch_reddit_search_posts_via_fallback(query), ""
            except (requests.RequestException, ET.ParseError, ValueError):
                logger.exception("Reddit fallback search failed for query: %s", query)
                return [], "❌ Reddit rejected the request right now. Please try again shortly."
        logger.exception("Reddit search HTTP failure for query: %s", query)
        return [], "❌ Failed to fetch Reddit results."
    except requests.RequestException:
        logger.exception("Reddit search request failed for query: %s; retrying fallback search.", query)
        try:
            return fetch_reddit_search_posts_via_fallback(query), ""
        except (requests.RequestException, ET.ParseError, ValueError):
            logger.exception("Reddit fallback search failed for query: %s", query)
            return [], "❌ Failed to fetch Reddit results."
    except ValueError:
        logger.exception("Reddit search returned invalid JSON for query: %s; retrying fallback search.", query)
        try:
            return fetch_reddit_search_posts_via_fallback(query), ""
        except (requests.RequestException, ET.ParseError, ValueError):
            logger.exception("Reddit fallback search failed for query: %s", query)
            return [], "❌ Reddit returned an invalid response."

    children = ((data or {}).get("data") or {}).get("children", [])
    if not isinstance(children, list):
        children = []

    posts = []
    seen_links = set()
    for item in children:
        if not isinstance(item, dict):
            continue
        payload = item.get("data", {})
        if not isinstance(payload, dict):
            continue
        permalink = str(payload.get("permalink") or "").strip()
        if not permalink:
            continue
        link = urljoin(REDDIT_BASE_URL, permalink)
        if link in seen_links:
            continue
        title = clean_search_text(str(payload.get("title") or "")).strip()
        posts.append((make_discord_safe_text(title or "Untitled post"), link))
        seen_links.add(link)
        if len(posts) >= REDDIT_MAX_RESULTS:
            break

    return posts, ""


def fetch_reddit_search_posts_via_html(query: str):
    request_headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "User-Agent": REDDIT_REQUEST_USER_AGENT,
        "Connection": "close",
    }
    response = get(
        f"{REDDIT_FALLBACK_BASE_URL}/r/{REDDIT_SUBREDDIT}/search/",
        params={
            "q": query,
            "restrict_sr": "on",
            "sort": "relevance",
            "t": "all",
        },
        timeout=10,
        headers=request_headers,
    )
    response.raise_for_status()

    from bs4 import BeautifulSoup

    soup = BeautifulSoup(response.text, "html.parser")
    posts = []
    seen_links = set()
    for container in soup.select("div.search-result.search-result-link"):
        link_tag = container.select_one("a.search-title")
        if link_tag is None:
            continue
        href = str(link_tag.get("href") or "").strip()
        if not href:
            continue
        resolved_link = urljoin(REDDIT_FALLBACK_BASE_URL, href)
        if resolved_link in seen_links:
            continue
        title = clean_search_text(link_tag.get_text(" ", strip=True)).strip() or "Untitled post"
        posts.append((make_discord_safe_text(title), resolved_link))
        seen_links.add(resolved_link)
        if len(posts) >= REDDIT_MAX_RESULTS:
            break
    return posts


def fetch_reddit_search_posts_via_atom(query: str):
    headers = {
        "Accept": "application/atom+xml,application/xml,text/xml;q=0.9,*/*;q=0.8",
        "User-Agent": REDDIT_REQUEST_USER_AGENT,
        "Connection": "close",
    }
    last_http_error = None
    last_request_error = None
    feed_urls = (
        f"{REDDIT_BASE_URL}/r/{REDDIT_SUBREDDIT}/search.rss",
        f"{REDDIT_FALLBACK_BASE_URL}/r/{REDDIT_SUBREDDIT}/search.rss",
    )
    params = {
        "q": query,
        "restrict_sr": 1,
        "sort": "relevance",
        "t": "all",
    }
    for feed_url in feed_urls:
        try:
            response = get(
                feed_url,
                params=params,
                headers=headers,
                timeout=10,
            )
            response.raise_for_status()
            posts = []
            for item in parse_reddit_atom_feed(response.text):
                link = str(item.get("link") or "").strip()
                if not link:
                    continue
                title = str(item.get("title") or "").strip() or "Untitled post"
                posts.append((title, link))
                if len(posts) >= REDDIT_MAX_RESULTS:
                    break
            return posts
        except requests.HTTPError as exc:
            last_http_error = exc
            logger.warning("Reddit Atom search returned HTTP error for %s: %s", feed_url, exc)
            continue
        except (requests.RequestException, ET.ParseError, ValueError) as exc:
            last_request_error = exc
            logger.warning("Reddit Atom search request failed for %s: %s", feed_url, exc)
            continue

    if last_http_error is not None:
        raise last_http_error
    if last_request_error is not None:
        raise last_request_error
    raise RuntimeError(f"Reddit Atom search request failed for query {query!r}.")


def fetch_reddit_search_posts_via_fallback(query: str):
    try:
        posts = fetch_reddit_search_posts_via_html(query)
        if posts:
            return posts
    except requests.RequestException:
        logger.exception("Reddit HTML search request failed for query: %s", query)
    try:
        posts = fetch_reddit_search_posts_via_atom(query)
        if posts:
            return posts
    except (requests.RequestException, ET.ParseError, ValueError):
        logger.exception("Reddit Atom search request failed for query: %s", query)
    return []


def fetch_reddit_json(path: str | list[str] | tuple[str, ...], *, params: dict, timeout_seconds: int = 10):
    if isinstance(path, (list, tuple)):
        normalized_paths = []
        for entry in path:
            normalized = "/" + str(entry or "").lstrip("/")
            if normalized and normalized not in normalized_paths:
                normalized_paths.append(normalized)
    else:
        normalized_paths = ["/" + str(path or "").lstrip("/")]
    request_headers = {
        "Accept": "application/json,text/plain,*/*",
        "User-Agent": REDDIT_REQUEST_USER_AGENT,
        "Connection": "close",
    }
    last_http_error = None
    last_request_error = None
    for normalized_path in normalized_paths:
        for index, base_url in enumerate((REDDIT_BASE_URL, REDDIT_FALLBACK_BASE_URL)):
            try:
                response = get(
                    f"{base_url}{normalized_path}",
                    params=params,
                    timeout=timeout_seconds,
                    headers=request_headers,
                )
                response.raise_for_status()
                return response.json()
            except requests.HTTPError as exc:
                status_code = getattr(exc.response, "status_code", None)
                last_http_error = exc
                if status_code == 403 and index == 0:
                    continue
                if status_code == 403 and normalized_path != normalized_paths[-1]:
                    continue
                raise
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_request_error = exc
                continue
            except ValueError as exc:
                last_request_error = exc
                continue
    if last_http_error is not None:
        raise last_http_error
    if last_request_error is not None:
        raise last_request_error
    raise RuntimeError(f"Reddit request failed for {normalized_paths[-1]}.")


def fetch_reddit_subreddit_new_posts(subreddit: str):
    cleaned_subreddit = normalize_reddit_subreddit_name(subreddit).casefold()
    if not cleaned_subreddit:
        raise LookupError("Invalid subreddit.")

    # Reddit now requires authentication for JSON API endpoints (/r/.../new.json
    # and /r/.../new/.json both return 403 / redirect-to-login). The Atom/RSS
    # feed does not require auth and is the reliable primary source. The JSON
    # endpoint is retained as a secondary fallback in case access is restored.
    try:
        posts = fetch_reddit_subreddit_new_posts_via_atom(cleaned_subreddit)
        return cleaned_subreddit, posts
    except (requests.RequestException, ET.ParseError, ValueError, RuntimeError) as exc:
        logger.info(
            "Reddit Atom feed fetch failed for r/%s (%s); retrying JSON feed.",
            cleaned_subreddit,
            exc,
        )
        data = fetch_reddit_json(
            [
                f"/r/{cleaned_subreddit}/new.json",
                f"/r/{cleaned_subreddit}/new/.json",
            ],
            params={"limit": REDDIT_FEED_FETCH_LIMIT, "raw_json": 1},
            timeout_seconds=REDDIT_FEED_REQUEST_TIMEOUT_SECONDS,
        )
        children = ((data or {}).get("data") or {}).get("children", [])
        if not isinstance(children, list):
            children = []

        posts = []
        seen_ids = set()
        for item in children:
            if not isinstance(item, dict):
                continue
            payload = item.get("data", {})
            if not isinstance(payload, dict):
                continue
            post_id = str(payload.get("id") or "").strip()
            permalink = str(payload.get("permalink") or "").strip()
            if not post_id or not permalink or post_id in seen_ids:
                continue
            posts.append(
                {
                    "id": post_id,
                    "title": make_discord_safe_text(clean_search_text(str(payload.get("title") or "")).strip() or "Untitled post"),
                    "link": urljoin(REDDIT_BASE_URL, permalink),
                    "author": make_discord_safe_text(clean_search_text(str(payload.get("author") or "unknown")).strip() or "unknown"),
                    "created_utc": int(float(payload.get("created_utc") or 0.0)),
                }
            )
            seen_ids.add(post_id)

        posts.sort(key=lambda item: (item.get("created_utc") or 0, item.get("id") or ""))
        return cleaned_subreddit, posts


def fetch_reddit_user_new_posts(username: str):
    """Fetch recent posts by a Reddit user via their submitted Atom feed.

    Uses /user/<username>/submitted.rss which is the user's post history.
    Falls back to JSON API if Atom fails.
    """
    cleaned_username = normalize_reddit_source(username)
    if cleaned_username[0] != "user":
        # Try normalizing as user if it's a bare name
        candidate = str(username or "").strip().strip("/")
        lower_candidate = candidate.lower()
        if lower_candidate.startswith(("u/", "/u/")):
            candidate = candidate[2:] if lower_candidate.startswith("u/") else candidate[3:]
        candidate = candidate.strip().strip("/")
        if not REDDIT_USERNAME_PATTERN.fullmatch(candidate):
            raise LookupError("Invalid Reddit username.")
        cleaned_username = ("user", candidate.casefold())
    _, user_name = cleaned_username
    if not user_name:
        raise LookupError("Invalid Reddit username.")

    try:
        posts = fetch_reddit_user_new_posts_via_atom(user_name)
        return user_name, posts
    except (requests.RequestException, ET.ParseError, ValueError, RuntimeError) as exc:
        logger.info(
            "Reddit Atom feed fetch failed for u/%s (%s); retrying JSON feed.",
            user_name,
            exc,
        )
        data = fetch_reddit_json(
            [
                f"/user/{user_name}/submitted.json",
                f"/user/{user_name}/submitted/.json",
                f"/u/{user_name}/submitted.json",
            ],
            params={"limit": REDDIT_FEED_FETCH_LIMIT, "raw_json": 1},
            timeout_seconds=REDDIT_FEED_REQUEST_TIMEOUT_SECONDS,
        )
        children = ((data or {}).get("data") or {}).get("children", [])
    if not isinstance(children, list):
        children = []

    posts = []
    seen_ids = set()
    for item in children:
        if not isinstance(item, dict):
            continue
        payload = item.get("data", {})
        if not isinstance(payload, dict):
            continue
        post_id = str(payload.get("id") or "").strip()
        permalink = str(payload.get("permalink") or "").strip()
        if not post_id or not permalink or post_id in seen_ids:
            continue
        posts.append(
            {
                "id": post_id,
                "title": make_discord_safe_text(clean_search_text(str(payload.get("title") or "")).strip() or "Untitled post"),
                "link": urljoin(REDDIT_BASE_URL, permalink),
                "author": make_discord_safe_text(clean_search_text(str(payload.get("author") or "unknown")).strip() or "unknown"),
                "created_utc": int(float(payload.get("created_utc") or 0.0)),
            }
        )
        seen_ids.add(post_id)

    posts.sort(key=lambda item: (item.get("created_utc") or 0, item.get("id") or ""))
    return user_name, posts


def parse_reddit_atom_timestamp(raw_value: str) -> int:
    text = str(raw_value or "").strip()
    if not text:
        return 0
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return 0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    else:
        parsed = parsed.astimezone(UTC)
    return int(parsed.timestamp())


def fetch_reddit_subreddit_new_posts_via_atom(subreddit: str):
    headers = {
        "Accept": "application/atom+xml,application/xml,text/xml;q=0.9,*/*;q=0.8",
        "User-Agent": REDDIT_REQUEST_USER_AGENT,
        "Connection": "close",
    }
    last_http_error = None
    last_request_error = None
    feed_urls = (
        f"{REDDIT_BASE_URL}/r/{subreddit}/new.rss",
        f"{REDDIT_BASE_URL}/r/{subreddit}/new/.rss",
        f"{REDDIT_FALLBACK_BASE_URL}/r/{subreddit}/new.rss",
        f"{REDDIT_FALLBACK_BASE_URL}/r/{subreddit}/new/.rss",
    )
    for feed_url in feed_urls:
        try:
            response = get(
                feed_url,
                headers=headers,
                timeout=REDDIT_FEED_REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
            return parse_reddit_atom_feed(response.text)
        except requests.HTTPError as exc:
            last_http_error = exc
            logger.info("Reddit Atom feed returned HTTP error for %s: %s", feed_url, exc)
            continue
        except (requests.RequestException, ET.ParseError, ValueError) as exc:
            last_request_error = exc
            logger.info("Reddit Atom feed request failed for %s: %s", feed_url, exc)
            continue

    if last_http_error is not None:
        raise last_http_error
    if last_request_error is not None:
        raise last_request_error
    raise RuntimeError(f"Reddit Atom feed request failed for r/{subreddit}.")


def fetch_reddit_user_new_posts_via_atom(username: str):
    headers = {
        "Accept": "application/atom+xml,application/xml,text/xml;q=0.9,*/*;q=0.8",
        "User-Agent": REDDIT_REQUEST_USER_AGENT,
        "Connection": "close",
    }
    last_http_error = None
    last_request_error = None
    feed_urls = (
        f"{REDDIT_BASE_URL}/user/{username}/submitted.rss",
        f"{REDDIT_BASE_URL}/user/{username}/submitted/.rss",
        f"{REDDIT_BASE_URL}/u/{username}/submitted.rss",
        f"{REDDIT_BASE_URL}/u/{username}/submitted/.rss",
        f"{REDDIT_FALLBACK_BASE_URL}/user/{username}/submitted.rss",
        f"{REDDIT_FALLBACK_BASE_URL}/u/{username}/submitted.rss",
    )
    for feed_url in feed_urls:
        try:
            response = get(
                feed_url,
                headers=headers,
                timeout=REDDIT_FEED_REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
            return parse_reddit_atom_feed(response.text)
        except requests.HTTPError as exc:
            last_http_error = exc
            logger.info("Reddit user Atom feed returned HTTP error for %s: %s", feed_url, exc)
            continue
        except (requests.RequestException, ET.ParseError, ValueError) as exc:
            last_request_error = exc
            logger.info("Reddit user Atom feed request failed for %s: %s", feed_url, exc)
            continue

    if last_http_error is not None:
        raise last_http_error
    if last_request_error is not None:
        raise last_request_error
    raise RuntimeError(f"Reddit user Atom feed request failed for u/{username}.")


def parse_reddit_atom_feed(feed_text: str):
    root = ET.fromstring(feed_text)
    namespace = {"atom": "http://www.w3.org/2005/Atom"}
    posts = []
    seen_ids = set()
    for entry in root.findall("atom:entry", namespace):
        raw_id = entry.findtext("atom:id", default="", namespaces=namespace)
        post_id = str(raw_id or "").strip().rsplit("/", 1)[-1]
        if not post_id or post_id in seen_ids:
            continue
        title = clean_search_text(entry.findtext("atom:title", default="", namespaces=namespace)).strip() or "Untitled post"
        link = ""
        for link_entry in entry.findall("atom:link", namespace):
            href = str(link_entry.get("href") or "").strip()
            if href:
                link = href
                break
        author_name = clean_search_text(
            entry.findtext("atom:author/atom:name", default="unknown", namespaces=namespace)
        ).strip() or "unknown"
        created_utc = parse_reddit_atom_timestamp(
            entry.findtext("atom:updated", default="", namespaces=namespace)
            or entry.findtext("atom:published", default="", namespaces=namespace)
        )
        posts.append(
            {
                "id": post_id,
                "title": make_discord_safe_text(title),
                "link": link,
                "author": make_discord_safe_text(author_name),
                "created_utc": created_utc,
            }
        )
        seen_ids.add(post_id)
        if len(posts) >= REDDIT_FEED_FETCH_LIMIT:
            break

    posts.sort(key=lambda item: (item.get("created_utc") or 0, item.get("id") or ""))
    return posts


def format_reddit_feed_post_message(source_key: str, source_type: str, post: dict):
    title = str(post.get("title") or "Untitled post").strip()
    author = str(post.get("author") or "unknown").strip() or "unknown"
    link = str(post.get("link") or "").strip()
    created_utc = int(post.get("created_utc") or 0)
    timestamp_text = f"<t:{created_utc}:R>" if created_utc > 0 else "just now"
    lines = [
        f"**New Reddit post {'in r/' if source_type == 'subreddit' else 'from u/'}{source_key}**",
        title,
        f"Posted by `u/{author}` {timestamp_text}",
    ]
    if link:
        lines.append(link)
    return trim_discord_message("\n".join(lines))


def normalize_search_terms(query: str):
    raw_terms = [term.lower() for term in re.findall(r"[a-zA-Z0-9]+", query)]
    expanded_terms = []
    for term in raw_terms:
        if not term:
            continue
        expanded_terms.append(term)
        # Handle compact alpha+numeric queries like "flint3" by also indexing
        # split components ("flint", "3") for better document matches.
        if re.search(r"[a-z]", term) and re.search(r"\d", term):
            for piece in re.findall(r"[a-z]+|\d+", term):
                if not piece:
                    continue
                # Avoid overly-broad fragments like "mt" from "mt6000".
                if piece.isalpha() and len(piece) < 3:
                    continue
                expanded_terms.append(piece)

    normalized = []
    for term in expanded_terms:
        # Ignore single-digit tokens because they cause broad false positives
        # (for example "step 3" pages) in docs search scoring.
        if len(term) == 1 and term.isdigit():
            continue
        normalized.append(term)

    return list(dict.fromkeys(normalized))


def clean_search_text(value: str):
    # Strip HTML, then collapse every run of whitespace -- newlines, tabs and the
    # double spaces the tag removal leaves behind -- into one space.
    no_html = re.sub(r"<[^>]+>", " ", value or "")
    return re.sub(r"\s+", " ", unescape(no_html)).strip()


def make_discord_safe_text(value: str):
    return str(value or "").encode("utf-8", errors="replace").decode("utf-8")


def load_docs_index(base_url: str):
    now = time.time()
    cached = docs_index_cache.get(base_url)
    if cached and now - cached["fetched_at"] < DOCS_INDEX_TTL_SECONDS:
        return cached["docs"]

    index_url = f"{base_url}/search/search_index.json"
    try:
        response = get(index_url, timeout=15)
        response.raise_for_status()
        data = response.json()
        docs = data.get("docs", [])
        if not isinstance(docs, list):
            docs = []
        docs_index_cache[base_url] = {"fetched_at": now, "docs": docs}
        return docs
    except requests.RequestException:
        logger.exception("Docs index request failed for %s", base_url)
        return []
    except ValueError:
        logger.exception("Docs index returned invalid JSON for %s", base_url)
        return []


def score_document(title: str, text: str, terms, query: str):
    title_lc = title.lower()
    text_lc = text.lower()
    query_lc = clean_search_text(query).lower()
    title_tokens = re.findall(r"[a-z0-9]+", title_lc)

    score = 0
    if query_lc:
        if query_lc in title_lc:
            score += 24
        elif query_lc in text_lc:
            score += 10

    significant_terms = [term for term in terms if term]
    for idx, term in enumerate(significant_terms):
        direct_match = False
        if term in title_lc:
            score += 10
            direct_match = True
        if term in text_lc:
            score += min(5, text_lc.count(term))
            direct_match = True

        # Catch small typos like "flitn" => "flint" using title-token fuzziness.
        if not direct_match and len(term) >= 4 and title_tokens:
            for token in title_tokens:
                if abs(len(token) - len(term)) > 2:
                    continue
                if SequenceMatcher(None, token, term).ratio() >= 0.80:
                    score += 5
                    break

        if idx < len(significant_terms) - 1:
            phrase = f"{term} {significant_terms[idx + 1]}"
            if phrase in title_lc:
                score += 6
            elif phrase in text_lc:
                score += 2

    return score


def search_docs_site_links(query: str, base_url: str):
    terms = normalize_search_terms(query)
    if not terms:
        return []
    docs = load_docs_index(base_url)
    ranked = []
    for doc in docs:
        location = doc.get("location")
        if not location:
            continue
        title = clean_search_text(str(doc.get("title", "")))
        text = clean_search_text(str(doc.get("text", "")))
        score = score_document(title, text, terms, query)
        if score <= 0:
            continue
        resolved_url = urljoin(f"{base_url}/", location)
        ranked.append((score, title or location, resolved_url))
    ranked.sort(key=lambda item: item[0], reverse=True)
    return ranked[:DOCS_MAX_RESULTS_PER_SITE]


def trim_search_message(message: str):
    safe_limit = min(
        DISCORD_MESSAGE_SAFE_MAX_CHARS,
        max(200, int(SEARCH_RESPONSE_MAX_CHARS)),
    )
    if len(message) <= safe_limit:
        return message
    trimmed = message[: safe_limit - 24].rsplit("\n", 1)[0]
    return f"{trimmed}\n...results truncated."


def suppress_discord_link_embed(url: str):
    text = str(url or "").strip()
    if not text.startswith(("http://", "https://")):
        return text
    return f"<{text}>"


def build_forum_search_message(query: str, guild_id: int | str | None = None):
    forum_results, error_message = search_forum_links(query, guild_id=guild_id)
    lines = [f"🔎 Forum results for: `{query}`", "", "**Forum**"]
    if error_message:
        lines.append(f"- {error_message}")
    elif forum_results:
        for item in forum_results:
            title = str(item.get("title") or "Untitled topic").strip()
            link = str(item.get("url") or "").strip()
            category_name = str(item.get("category_name") or "").strip()
            prefix = f"[{category_name}] " if category_name else ""
            lines.append(f"- {prefix}{title}: {suppress_discord_link_embed(link)}")
    else:
        lines.append("- No results found.")
    return trim_search_message("\n".join(lines))


def build_openwrt_forum_search_message(query: str):
    forum_results, error_message = search_openwrt_forum_links(query)
    lines = [
        f"🔎 OpenWrt forum results for: `{query}`",
        "",
        f"**Top {OPENWRT_FORUM_MAX_RESULTS} OpenWrt forum results**",
    ]
    if error_message:
        lines.append(f"- {error_message}")
    elif forum_results:
        for item in forum_results:
            title = str(item.get("title") or "Untitled topic").strip()
            link = str(item.get("url") or "").strip()
            category_name = str(item.get("category_name") or "").strip()
            prefix = f"[{category_name}] " if category_name else ""
            lines.append(f"- {prefix}{title}: {suppress_discord_link_embed(link)}")
    else:
        lines.append("- No results found.")
    return trim_search_message("\n".join(lines))


def build_reddit_search_message(query: str):
    safe_query = make_discord_safe_text(query)
    posts, error_message = search_reddit_posts(query)
    lines = [
        f"🔎 Reddit results for: `{safe_query}`",
        "",
        f"**Top {REDDIT_MAX_RESULTS} posts in r/{REDDIT_SUBREDDIT}**",
    ]
    if error_message:
        lines.append(f"- {error_message}")
        return trim_search_message("\n".join(lines))
    if posts:
        for index, (title, link) in enumerate(posts, start=1):
            lines.append(f"{index}. {title} - {suppress_discord_link_embed(link)}")
    else:
        lines.append("- No Reddit results found.")
    return trim_search_message("\n".join(lines))


def build_help_message():
    return build_help_message_for_command(None)


def build_help_message_for_command(command_name: str | None):
    return trim_search_message(
        build_help_content_message_for_command(
            command_name,
            bot_public_name=BOT_PUBLIC_NAME,
            bot_help_wiki_url=BOT_HELP_WIKI_URL,
            bot_help_wiki_root_url=BOT_HELP_WIKI_ROOT_URL,
            command_permission_defaults=COMMAND_PERMISSION_DEFAULTS,
            moderator_policy_value=COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS,
            command_permission_metadata=COMMAND_PERMISSION_METADATA,
        )
    )


def format_member_activity_last_seen(raw_value: str):
    last_seen_dt = parse_iso_datetime_utc(raw_value)
    if last_seen_dt is None:
        return "n/a"
    return f"<t:{int(last_seen_dt.timestamp())}:R>"


def format_member_activity_window_summary(window: dict):
    label = str(window.get("label") or "Activity")
    lines = [
        f"**{label}**",
        f"- Messages: `{int(window.get('message_count') or 0)}`",
        f"- Active Days: `{int(window.get('active_days') or 0)}`",
        f"- Last Seen: {format_member_activity_last_seen(str(window.get('last_message_at') or ''))}",
    ]
    return "\n".join(lines)


def _welcome_rotation_state_key(guild_id: int) -> str:
    return f"welcome_channel_rotation_state:{int(guild_id)}"


def load_welcome_rotation_state(guild_id: int):
    raw_value = db_kv_get(_welcome_rotation_state_key(guild_id))
    if not raw_value:
        return None
    try:
        payload = json.loads(raw_value)
    except (TypeError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def save_welcome_rotation_state(guild_id: int, state: dict) -> None:
    db_kv_set(
        _welcome_rotation_state_key(guild_id),
        json.dumps(state, separators=(",", ":"), sort_keys=True),
    )


async def send_configured_welcome_messages(member: discord.Member):
    guild_id = int(member.guild.id)
    await send_configured_welcome_messages_impl(
        member,
        load_guild_settings=load_guild_settings,
        logger=logger,
        load_rotation_state=lambda: load_welcome_rotation_state(guild_id),
        save_rotation_state=lambda state: save_welcome_rotation_state(guild_id, state),
    )


def build_docs_site_search_message(query: str, site_key: str):
    site_info = DOCS_SITE_MAP.get(site_key)
    if not site_info:
        return "❌ Invalid documentation site."

    site_name, base_url = site_info
    site_results = search_docs_site_links(query, base_url)
    lines = [f"🔎 {site_name} results for: `{query}`", "", f"**{site_name}**"]
    if site_results:
        for _, title, link in site_results:
            lines.append(f"- {title} - {suppress_discord_link_embed(link)}")
    else:
        lines.append("- No matching docs results found.")
    return trim_search_message("\n".join(lines))


async def refresh_invite_cache_for_guild(guild: discord.Guild):
    guild_invite_uses = invite_uses_by_guild.setdefault(guild.id, {})
    invite_roles = invite_roles_by_guild.get(guild.id) or {}
    if not invite_roles:
        guild_invite_uses.clear()
        return
    try:
        invites = await guild.invites()
    except Exception:
        logger.exception("Failed to cache invites for guild %s", guild.id)
        return

    guild_invite_uses.clear()
    for invite in invites:
        if invite.code in invite_roles:
            guild_invite_uses[invite.code] = invite.uses


async def sync_commands_for_all_guilds():
    total_synced = 0
    for guild in get_managed_guilds():
        upgrade_legacy_default_tag_responses(guild.id)
        get_tag_responses(guild.id)
        synced = await sync_commands_for_guild(guild)
        total_synced += len(synced)
        await refresh_invite_cache_for_guild(guild)
    return total_synced


# Initialize SQLite storage before any runtime cache is loaded.
initialize_storage()
upgrade_legacy_default_tag_responses(GUILD_ID)

# Runtime caches for invite tracking
invite_roles_by_guild.clear()
invite_roles_by_guild.update(load_invite_roles())
reaction_roles_by_guild.clear()
reaction_roles_by_guild.update(load_reaction_roles_impl(get_db_connection, db_lock))


@bot.event
async def on_ready():
    global firmware_monitor_task
    global reddit_feed_monitor_task
    global youtube_monitor_task
    global linkedin_monitor_task
    global beta_program_monitor_task
    global forum_announcement_task
    global forum_monitor_task
    global forum_tag_monitor_task
    global discourse_stats_task
    global service_monitor_task
    global uptime_status_monitor_task
    global member_activity_backfill_task
    global auto_translate_channel_store
    install_asyncio_exception_logging(asyncio.get_running_loop())
    if auto_translate_channel_store is None:
        auto_translate_channel_store = AutoTranslateChannelStore(DB_FILE, db_lock)
    purged_archives = purge_expired_guild_archives()
    if purged_archives:
        logger.info(
            "Purged expired archived guild data for %s guild(s): %s",
            len(purged_archives),
            ", ".join(str(guild_id) for guild_id in purged_archives),
        )
    logger.info("Logged in as %s", bot.user.name)
    await _flush_web_admin_pending_critical_alerts()
    if callable(globals().get("register_tag_commands_for_guild")):
        total_synced = await sync_commands_for_all_guilds()
        logger.info(
            "Synced %d command(s) across %d guild(s)",
            total_synced,
            len(get_managed_guilds()),
        )
    else:
        logger.warning("Tag slash commands not registered: register_tag_commands_for_guild missing")

    # Report Freshdesk configuration alongside the other subsystems. This is the
    # one integration whose state is otherwise invisible until a user hits it.
    _log_freshdesk_startup_status()

    # A lockdown that was still running when the bot stopped must not outlive its clock.
    try:
        resume_lockdowns()
    except Exception:
        logger.exception("Could not resume pending raid lockdowns")

    if firmware_monitor_task is None or firmware_monitor_task.done():
        firmware_monitor_task = asyncio.create_task(firmware_monitor_loop(), name="firmware_monitor")
    if reddit_feed_monitor_task is None or reddit_feed_monitor_task.done():
        reddit_feed_monitor_task = asyncio.create_task(reddit_feed_monitor_loop(), name="reddit_feed_monitor")
    if youtube_monitor_task is None or youtube_monitor_task.done():
        youtube_monitor_task = asyncio.create_task(youtube_monitor_loop(), name="youtube_monitor")
    if linkedin_monitor_task is None or linkedin_monitor_task.done():
        linkedin_monitor_task = asyncio.create_task(linkedin_monitor_loop(), name="linkedin_monitor")
    if beta_program_monitor_task is None or beta_program_monitor_task.done():
        beta_program_monitor_task = asyncio.create_task(beta_program_monitor_loop(), name="beta_program_monitor")
    if forum_announcement_task is None or forum_announcement_task.done():
        forum_announcement_task = asyncio.create_task(forum_announcement_monitor_loop(), name="forum_announcement_monitor")
    if FORUM_API_KEY and FORUM_MONITOR_CATEGORIES and (forum_monitor_task is None or forum_monitor_task.done()):
        forum_monitor_task = asyncio.create_task(_forum_monitor_loop(), name="forum_monitor")
        logger.info("Forum monitor task scheduled")
    if forum_tag_monitor_task is None or forum_tag_monitor_task.done():
        forum_tag_monitor_task = asyncio.create_task(forum_tag_monitor_loop(), name="forum_tag_monitor")
    if discourse_stats_task is None or discourse_stats_task.done():
        discourse_stats_task = asyncio.create_task(discourse_stats_monitor_loop(), name="discourse_stats")
    if service_monitor_task is None or service_monitor_task.done():
        service_monitor_task = asyncio.create_task(service_monitor_loop(), name="service_monitor")
    if uptime_status_monitor_task is None or uptime_status_monitor_task.done():
        uptime_status_monitor_task = asyncio.create_task(
            uptime_status_monitor_loop(),
            name="uptime_status_monitor",
        )
    if MEMBER_ACTIVITY_BACKFILL_ENABLED and (member_activity_backfill_task is None or member_activity_backfill_task.done()):
        member_activity_backfill_task = asyncio.create_task(
            member_activity_backfill_job(),
            name="member_activity_backfill",
        )
    try:
        asyncio.create_task(get_irc_bridge_service(bot).start(), name="irc_bridge")
        logger.info("IRC bridge scheduled for startup")
    except Exception:
        logger.exception("Failed to start IRC bridge")


@bot.event
async def on_guild_join(guild: discord.Guild):
    try:
        restored = restore_archived_guild_data(guild.id)
        if restored.get("restored"):
            logger.info(
                "Restored archived guild data for %s (%s) archived_at=%s purge_after_at=%s",
                guild.name,
                guild.id,
                restored.get("archived_at", ""),
                restored.get("purge_after_at", ""),
            )
    except Exception:
        logger.exception("Failed restoring archived guild data for %s (%s)", guild.name, guild.id)
    if not is_managed_guild_id(guild.id):
        logger.info(
            "Joined unmanaged guild %s (%s); skipping command sync due to MANAGED_GUILD_IDS filter",
            guild.name,
            guild.id,
        )
        return
    invite_roles_by_guild.setdefault(guild.id, {})
    reaction_roles_by_guild[guild.id] = load_reaction_roles_impl(get_db_connection, db_lock, guild.id).get(guild.id, {})
    await sync_commands_for_guild(guild)
    await refresh_invite_cache_for_guild(guild)
    logger.info("Joined guild %s (%s) and synced commands", guild.name, guild.id)


@bot.event
async def on_guild_remove(guild: discord.Guild):
    try:
        archive_info = archive_guild_data(guild.id)
        logger.info(
            "Archived guild data for %s (%s) until %s",
            guild.name,
            guild.id,
            archive_info.get("purge_after_at", ""),
        )
    except Exception:
        logger.exception("Failed archiving guild data for %s (%s)", guild.name, guild.id)
        clear_guild_runtime_state(guild.id)
        reaction_roles_by_guild.pop(guild.id, None)


@bot.event
async def on_error(event_method: str, *args, **kwargs):
    logger.exception("Unhandled exception in event '%s'", event_method)


@bot.event
async def on_command_error(ctx: commands.Context, error: commands.CommandError):
    """Handle prefix command errors, including per-user cooldowns."""
    if isinstance(error, commands.CommandOnCooldown):
        try:
            await ctx.send(f"⏳ You're using this command too quickly. Try again in {error.retry_after:.1f}s.")
        except discord.HTTPException:
            logger.warning(
                "Could not send cooldown notice for prefix command %s to %s",
                ctx.command,
                f"{ctx.author} (id: {ctx.author.id})",
            )
        return
    if isinstance(error, commands.CommandNotFound):
        return
    logger.error(
        "Unhandled error in prefix command %s invoked by %s",
        ctx.command.qualified_name if ctx.command else "unknown",
        f"{ctx.author} (id: {ctx.author.id})",
        exc_info=(type(error), error, error.__traceback__),
    )


@tree.error
async def on_tree_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    command_name = interaction.command.name if interaction.command else "unknown"
    logger.error(
        "Unhandled app command error in /%s invoked by %s",
        command_name,
        f"{interaction.user} (id: {interaction.user.id})",
        exc_info=(type(error), error, error.__traceback__),
    )
    if isinstance(error, app_commands.CommandNotFound):
        await send_safe_interaction_message(
            interaction,
            "❌ This command is still syncing. Please wait 30-60 seconds and try again.",
            ephemeral=True,
        )
        return
    if isinstance(error, app_commands.CommandOnCooldown):
        await send_safe_interaction_message(
            interaction,
            f"⏳ You're using this command too quickly. Try again in {error.retry_after:.1f}s.",
            ephemeral=True,
        )
        return
    await send_safe_interaction_message(
        interaction,
        "❌ An unexpected error occurred while processing that command.",
        ephemeral=True,
    )


@bot.event
async def on_member_join(member: discord.Member):
    """Assign role based on the invite used to join."""
    guild = member.guild
    if not is_managed_guild_id(guild.id):
        return
    try:
        if await apply_honeypot_join_guard(member):
            return
    except Exception:
        logger.exception("Failed applying honeypot join guard for %s in guild %s", member, guild.id)
    try:
        if await apply_join_guard(member):
            return
    except Exception:
        logger.exception("Failed applying the join guard for %s in guild %s", member, guild.id)
    guild_invite_roles = invite_roles_by_guild.get(guild.id) or {}
    guild_invite_uses = invite_uses_by_guild.setdefault(guild.id, {})
    used_invite = None
    try:
        invites = await guild.invites()
        for inv in invites:
            if inv.code in guild_invite_roles and inv.uses > guild_invite_uses.get(inv.code, 0):
                guild_invite_uses[inv.code] = inv.uses
                used_invite = inv
                break
    except Exception:
        logger.exception("Failed to fetch invites on member join")

    if used_invite:
        role_id = guild_invite_roles.get(used_invite.code)
        role = guild.get_role(role_id)
        if role:
            try:
                await member.add_roles(role)
                logger.info(
                    "Assigned role %s to %s via invite %s",
                    role.id,
                    member,
                    used_invite.code,
                )
            except Exception:
                logger.exception("Failed to assign role on join for %s", member)

    join_details = f"**Member:** {member.mention} (`{member.id}`)\n**Created:** <t:{int(member.created_at.timestamp())}:f>\n"
    if used_invite:
        join_details += f"**Invite:** `{used_invite.code}`\n"
    await send_server_event_log(guild, "member_join", join_details)
    await send_configured_welcome_messages(member)


@bot.event
async def on_member_remove(member: discord.Member):
    guild = member.guild
    # A departed member's automod history is no longer needed.
    try:
        automod_tracker.forget(guild.id, member.id)
    except Exception:
        logger.exception("Could not clear automod state for %s", member.id)
    if not is_managed_guild_id(guild.id):
        return

    details = f"**Member:** {member} (`{member.id}`)\n**Nickname:** {clip_text(member.nick or 'N/A')}\n"
    await send_server_event_log(guild, "member_leave", details)


_bot_deleted_message_ids: set[int] = set()
_BOT_DELETED_MESSAGE_TTL_SECONDS = 10.0


@bot.event
async def on_message_delete(message: discord.Message):
    guild = message.guild
    if guild is None:
        return
    if not is_managed_guild_id(guild.id):
        return

    # Skip messages deleted by the bot itself (bad-word filter, hi-channel
    # auto-delete) to avoid duplicate log entries alongside the moderation
    # action log.
    if message.id in _bot_deleted_message_ids:
        _bot_deleted_message_ids.discard(message.id)
        return

    channel_name = message.channel.mention if hasattr(message.channel, "mention") else f"`{message.channel.id}`"
    details = (
        f"**Author:** {message.author} (`{message.author.id}`)\n"
        f"**Channel:** {channel_name}\n"
        f"**Message ID:** `{message.id}`\n"
        f"**Content:** {clip_text(message.content)}\n"
        f"**Attachments:** `{len(message.attachments)}`\n"
    )
    await send_server_event_log(guild, "message_delete", details)


@bot.event
async def on_bulk_message_delete(messages: list[discord.Message]):
    if not messages:
        return
    guild = messages[0].guild
    if guild is None:
        return
    if not is_managed_guild_id(guild.id):
        return

    channel = messages[0].channel
    channel_name = channel.mention if hasattr(channel, "mention") else f"`{channel.id}`"
    details = f"**Channel:** {channel_name}\n**Messages Deleted:** `{len(messages)}`\n"
    await send_server_event_log(guild, "bulk_message_delete", details)


@bot.event
async def on_user_update(before: discord.User, after: discord.User):
    # Username/avatar changes are global to a Discord user. Log them only in the
    # guilds the user actually belongs to, and never in a guild they have left.
    guilds = get_managed_guilds_for_user(after.id)
    if not guilds:
        return

    for guild in guilds:
        member = guild.get_member(after.id)
        if member is None:
            continue

        if before.name != after.name or before.global_name != after.global_name:
            details = (
                f"**User:** {member.mention} (`{after.id}`)\n"
                f"**Username:** {clip_text(before.name)} -> {clip_text(after.name)}\n"
                f"**Global Name:** {clip_text(before.global_name or 'N/A')} -> {clip_text(after.global_name or 'N/A')}\n"
            )
            await send_server_event_log(guild, "user_name_change", details)

        if before.display_avatar != after.display_avatar:
            details = f"**User:** {member.mention} (`{after.id}`)\n**New Avatar:** {after.display_avatar.url}\n"
            await send_server_event_log(guild, "user_avatar_change", details)


async def _resolve_role_change_actor(guild: discord.Guild, target_member_id: int) -> str:
    """Query the guild audit log to find who most recently added/removed a role on the target member."""
    try:
        for attempt in range(2):
            now_utc = datetime.now(UTC)
            async for entry in guild.audit_logs(
                limit=15,
                action=discord.AuditLogAction.member_role_update,
            ):
                target_id = getattr(entry.target, "id", None)
                if target_id is not None and int(target_id) == int(target_member_id):
                    if entry.created_at:
                        entry_created = entry.created_at if entry.created_at.tzinfo else entry.created_at.replace(tzinfo=UTC)
                        if (now_utc - entry_created).total_seconds() > 60:
                            continue
                    user = entry.user
                    if user:
                        return f"{user.name} (`{user.id}`)"
                    user_id = getattr(entry, "user_id", None) or getattr(entry, "_user_id", None)
                    if user_id:
                        return f"`{user_id}`"
            if attempt == 0:
                await asyncio.sleep(0.4)
    except discord.Forbidden:
        return "Unknown (bot lacks audit log permission)"
    except Exception:
        logger.exception("Failed resolving role change actor for member %s in guild %s", target_member_id, guild.id)
        return "Unknown"
    return "Unknown (not in audit log)"


async def _resolve_role_create_actor(guild: discord.Guild, role_id: int) -> str:
    """Query the guild audit log to find who created the role."""
    try:
        for attempt in range(2):
            now_utc = datetime.now(UTC)
            async for entry in guild.audit_logs(
                limit=15,
                action=discord.AuditLogAction.role_create,
            ):
                target_id = getattr(entry.target, "id", None)
                if target_id is not None and int(target_id) == int(role_id):
                    if entry.created_at:
                        entry_created = entry.created_at if entry.created_at.tzinfo else entry.created_at.replace(tzinfo=UTC)
                        if (now_utc - entry_created).total_seconds() > 60:
                            continue
                    user = entry.user
                    if user:
                        return f"{user.name} (`{user.id}`)"
                    user_id = getattr(entry, "user_id", None) or getattr(entry, "_user_id", None)
                    if user_id:
                        return f"`{user_id}`"
            if attempt == 0:
                await asyncio.sleep(0.4)
    except discord.Forbidden:
        return "Unknown (bot lacks audit log permission)"
    except Exception:
        logger.exception("Failed resolving role create actor for role %s in guild %s", role_id, guild.id)
        return "Unknown"
    return "Unknown (not in audit log)"


@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    guild = after.guild
    if not is_managed_guild_id(guild.id):
        return

    if before.nick != after.nick:
        details = (
            f"**Member:** {after.mention} (`{after.id}`)\n"
            f"**Nickname:** {clip_text(before.nick or 'N/A')} -> {clip_text(after.nick or 'N/A')}\n"
        )
        await send_server_event_log(guild, "member_nickname_change", details)

    before_role_map = {role.id: role for role in before.roles}
    after_role_map = {role.id: role for role in after.roles}
    added_role_ids = sorted(set(after_role_map) - set(before_role_map))
    removed_role_ids = sorted(set(before_role_map) - set(after_role_map))

    if not added_role_ids and not removed_role_ids:
        return

    actor_label = await _resolve_role_change_actor(guild, after.id)

    for role_id in added_role_ids:
        role = after_role_map[role_id]
        details = (
            f"**Member:** {after.mention} (`{after.id}`)\n"
            f"**Role Added:** {role.mention} (`{role.id}`)\n"
        )
        await send_server_event_log(guild, "member_role_added", details, actor=actor_label)

    for role_id in removed_role_ids:
        role = before_role_map[role_id]
        details = (
            f"**Member:** {after.mention} (`{after.id}`)\n"
            f"**Role Removed:** {role.name} (`{role.id}`)\n"
        )
        await send_server_event_log(guild, "member_role_removed", details, actor=actor_label)


async def _post_translation_reply(
    target_channel: discord.abc.MessageableChannel,
    original_message: discord.Message,
    result,
    target_lang: str,
) -> bool:
    """Post a translation reply to the given channel as a quoted reply, returning success."""
    embed = discord.Embed(
        description=result.text[:4096],
        color=discord.Color.blue(),
    )
    author_name = original_message.author.display_name
    author_icon = original_message.author.display_avatar.url if original_message.author.display_avatar else None
    if author_icon:
        embed.set_author(name=f"{author_name}'s message", icon_url=author_icon, url=original_message.jump_url)
    else:
        embed.set_author(name=f"{author_name}'s message", url=original_message.jump_url)
    embed.set_footer(
        text=f"Translated from {result.source_language_name} ({result.source_language}) to {result.target_language_name}"
    )
    try:
        await target_channel.send(
            content=f"🌐 **Translation of {original_message.author.mention}'s [message]({original_message.jump_url}) to {target_lang.upper()}:**",
            embed=embed,
            reference=original_message,
            mention_author=False,
        )
        return True
    except discord.HTTPException:
        logger.exception("Failed posting translation reply in channel %s", getattr(target_channel, "id", "?"))
        return False


@bot.event
async def on_raw_reaction_add(payload: discord.RawReactionActionEvent):
    if payload.user_id == (bot.user.id if bot.user else 0):
        return
    if payload.guild_id is None:
        return
    if not is_managed_guild_id(payload.guild_id):
        return

    emoji_key = reaction_role_emoji_key_from_payload(payload.emoji)
    if not emoji_key:
        return

    guild_id = normalize_target_guild_id(payload.guild_id)
    message_map = reaction_roles_by_guild.get(guild_id, {}).get(int(payload.message_id), {})
    role_id = int(message_map.get(emoji_key) or 0)
    if role_id <= 0:
        mapping = find_reaction_role_mapping_impl(get_db_connection, db_lock, guild_id, int(payload.message_id), payload.emoji)
        if mapping is None:
            return
        role_id = int(mapping.get("role_id") or 0)
        if role_id <= 0:
            return

    guild = bot.get_guild(guild_id)
    if guild is None:
        return
    role = guild.get_role(role_id)
    if role is None or role.managed or role == guild.default_role:
        return

    member = guild.get_member(payload.user_id)
    if member is None:
        try:
            member = await guild.fetch_member(payload.user_id)
        except Exception:
            logger.exception("Failed to resolve member %s for reaction role add in guild %s", payload.user_id, guild_id)
            return

    bot_member = guild.me or guild.get_member(bot.user.id if bot.user else 0)
    if bot_member is not None and bot_member.top_role <= role:
        logger.warning("Cannot assign reaction role %s in guild %s because it is above the bot's top role", role_id, guild_id)
        return

    try:
        await member.add_roles(role, reason=f"Reaction role assigned for message {payload.message_id}")
    except Exception:
        logger.exception("Failed to assign reaction role %s to member %s in guild %s", role_id, payload.user_id, guild_id)

    # After reaction-role processing, also try flag-based auto-translation.
    try:
        emoji_str = str(payload.emoji) if payload.emoji else ""
        target_lang = get_lang_for_flag(emoji_str)
        if target_lang:
            guild = bot.get_guild(guild_id)
            channel = guild.get_channel(int(payload.channel_id)) if guild else None
            if channel is not None and hasattr(channel, "fetch_message"):
                try:
                    target_message = await channel.fetch_message(int(payload.message_id))
                except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                    target_message = None
                if target_message is not None:
                    raw_text = str(getattr(target_message, "content", "") or "").strip()
                    if raw_text:
                        try:
                            result = await asyncio.to_thread(translate_text, raw_text, target_lang, "auto")
                        except Exception:
                            logger.exception("Flag-reaction translation failed for message %s -> %s", target_message.id, target_lang)
                        else:
                            try:
                                await _post_translation_reply(channel, target_message, result, target_lang)
                            except Exception:
                                logger.exception("Flag-reaction reply failed in channel %s", channel.id)
                            else:
                                logger.info(
                                    "Flag reaction translated message %s -> %s by user %s in guild %s",
                                    target_message.id, target_lang, payload.user_id, payload.guild_id,
                                )
    except Exception:
        logger.exception("Unexpected error in flag-reaction translation for message %s", payload.message_id)


@bot.event
async def on_raw_reaction_remove(payload: discord.RawReactionActionEvent):
    if payload.guild_id is None:
        return
    if not is_managed_guild_id(payload.guild_id):
        return

    emoji_key = reaction_role_emoji_key_from_payload(payload.emoji)
    if not emoji_key:
        return

    guild_id = normalize_target_guild_id(payload.guild_id)
    message_map = reaction_roles_by_guild.get(guild_id, {}).get(int(payload.message_id), {})
    role_id = int(message_map.get(emoji_key) or 0)
    if role_id <= 0:
        mapping = find_reaction_role_mapping_impl(get_db_connection, db_lock, guild_id, int(payload.message_id), payload.emoji)
        if mapping is None:
            return
        role_id = int(mapping.get("role_id") or 0)
        if role_id <= 0:
            return

    guild = bot.get_guild(guild_id)
    if guild is None:
        return
    role = guild.get_role(role_id)
    if role is None or role.managed or role == guild.default_role:
        return

    member = guild.get_member(payload.user_id)
    if member is None:
        try:
            member = await guild.fetch_member(payload.user_id)
        except Exception:
            logger.exception("Failed to resolve member %s for reaction role removal in guild %s", payload.user_id, guild_id)
            return

    try:
        await member.remove_roles(role, reason=f"Reaction role removed for message {payload.message_id}")
    except Exception:
        logger.exception("Failed to remove reaction role %s from member %s in guild %s", role_id, payload.user_id, guild_id)


@bot.event
async def on_invite_create(invite: discord.Invite):
    guild = invite.guild
    if guild is None:
        return
    if not is_managed_guild_id(guild.id):
        return

    inviter_text = f"{invite.inviter} (`{invite.inviter.id}`)" if invite.inviter else "Unknown"
    channel_text = invite.channel.mention if getattr(invite, "channel", None) else "N/A"
    details = (
        f"**Invite Code:** `{invite.code}`\n"
        f"**Inviter:** {inviter_text}\n"
        f"**Channel:** {channel_text}\n"
        f"**Max Uses:** `{invite.max_uses}`\n"
        f"**Max Age:** `{invite.max_age}`\n"
    )
    await send_server_event_log(guild, "invite_created", details)


async def _resolve_channel_create_actor(guild: discord.Guild, channel_id: int) -> str:
    """Query the guild audit log to find who created the channel."""
    try:
        for attempt in range(2):
            now_utc = datetime.now(UTC)
            async for entry in guild.audit_logs(
                limit=15,
                action=discord.AuditLogAction.channel_create,
            ):
                target_id = getattr(entry.target, "id", None)
                if target_id is not None and int(target_id) == int(channel_id):
                    if entry.created_at:
                        entry_created = entry.created_at if entry.created_at.tzinfo else entry.created_at.replace(tzinfo=UTC)
                        if (now_utc - entry_created).total_seconds() > 60:
                            continue
                    user = entry.user
                    if user:
                        return f"{user.name} (`{user.id}`)"
                    user_id = getattr(entry, "user_id", None) or getattr(entry, "_user_id", None)
                    if user_id:
                        return f"`{user_id}`"
            if attempt == 0:
                await asyncio.sleep(0.4)
    except discord.Forbidden:
        return "Unknown (bot lacks audit log permission)"
    except Exception:
        logger.exception("Failed resolving channel create actor for channel %s in guild %s", channel_id, guild.id)
        return "Unknown"
    return "Unknown (not in audit log)"


@bot.event
async def on_guild_channel_create(channel: discord.abc.GuildChannel):
    guild = channel.guild
    if not is_managed_guild_id(guild.id):
        return

    if isinstance(channel, discord.CategoryChannel):
        event_name = "category_created"
    else:
        event_name = "channel_created"

    parent_name = channel.category.name if channel.category else "N/A"
    actor_label = await _resolve_channel_create_actor(guild, channel.id)
    details = (
        f"**Name:** {clip_text(channel.name)}\n**ID:** `{channel.id}`\n**Type:** `{channel.type}`\n"
        f"**Category:** {clip_text(parent_name)}\n"
    )
    await send_server_event_log(guild, event_name, details, actor=actor_label)


@bot.event
async def on_guild_channel_delete(channel: discord.abc.GuildChannel):
    guild = channel.guild
    if not is_managed_guild_id(guild.id):
        return

    if isinstance(channel, discord.CategoryChannel):
        event_name = "category_deleted"
    else:
        event_name = "channel_deleted"

    parent_name = channel.category.name if channel.category else "N/A"
    details = (
        f"**Name:** {clip_text(channel.name)}\n**ID:** `{channel.id}`\n**Type:** `{channel.type}`\n**Category:** {clip_text(parent_name)}\n"
    )
    await send_server_event_log(guild, event_name, details)


@bot.event
async def on_guild_role_create(role: discord.Role):
    guild = role.guild
    if not is_managed_guild_id(guild.id):
        return

    actor_label = await _resolve_role_create_actor(guild, role.id)
    details = (
        f"**Role:** {role.mention} (`{role.id}`)\n"
        f"**Color:** `{role.color}`\n"
        f"**Position:** `{role.position}`\n"
    )
    await send_server_event_log(guild, "role_created", details, actor=actor_label)


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot:
        return
    if message.guild is not None and not is_managed_guild_id(message.guild.id):
        return
    if message.guild is not None:
        honeypot_entry = load_honeypot_entry(message.guild.id, getattr(message.channel, "id", 0))
        if honeypot_entry is not None and int(honeypot_entry.get("enabled") or 0) > 0:
            try:
                if await apply_honeypot_action(message, honeypot_entry):
                    return
            except Exception:
                logger.exception(
                    "Failed applying honeypot action for message %s in guild %s",
                    getattr(message, "id", "unknown"),
                    getattr(message.guild, "id", "unknown"),
                )
    if message.guild is not None and isinstance(message.author, discord.Member) and not has_moderator_access(message.author):
        try:
            if await apply_automod(message):
                return
        except Exception:
            logger.exception(
                "Automod failed for message %s in guild %s",
                getattr(message, "id", "unknown"),
                getattr(message.guild, "id", "unknown"),
            )
        try:
            if await apply_bad_word_moderation(message):
                return
        except Exception:
            logger.exception(
                "Failed applying bad-word moderation to message %s in guild %s",
                getattr(message, "id", "unknown"),
                getattr(message.guild, "id", "unknown"),
            )
    if message.guild is not None:
        try:
            record_member_message_activity(message)
        except Exception:
            logger.exception(
                "Failed to record member activity for message %s in guild %s",
                getattr(message, "id", "unknown"),
                getattr(message.guild, "id", "unknown"),
            )
    if message.guild is not None:
        hi_channel_id = get_effective_guild_setting(message.guild.id, "hi_channel_id", 0)
        if hi_channel_id > 0 and getattr(message.channel, "id", 0) == hi_channel_id:
            hi_channel_text = str(load_guild_settings(message.guild.id).get("hi_channel_text") or "Hi :)").strip() or "Hi :)"
            hi_member_name = discord.utils.remove_markdown(
                str(getattr(message.author, "nick", "") or "").strip()
                or str(getattr(message.author, "display_name", "") or "").strip()
                or str(getattr(message.author, "global_name", "") or "").strip()
                or str(getattr(message.author, "name", "") or "").strip()
                or "Member"
            ).strip() or "Member"
            hi_response_text = f"{hi_member_name} says {hi_channel_text}"
            try:
                await message.delete()
                _bot_deleted_message_ids.add(message.id)
            except discord.Forbidden:
                logger.warning(
                    "Cannot delete message %s in hi channel %s for guild %s",
                    getattr(message, "id", "unknown"),
                    hi_channel_id,
                    getattr(message.guild, "id", "unknown"),
                )
            except discord.HTTPException:
                logger.exception(
                    "Failed deleting message %s in hi channel %s for guild %s",
                    getattr(message, "id", "unknown"),
                    hi_channel_id,
                    getattr(message.guild, "id", "unknown"),
                )
                return
            try:
                await message.channel.send(
                    hi_response_text,
                    allowed_mentions=discord.AllowedMentions.none(),
                )
            except discord.Forbidden:
                logger.warning(
                    "Cannot send hi replacement in channel %s for guild %s",
                    hi_channel_id,
                    getattr(message.guild, "id", "unknown"),
                )
            except discord.HTTPException:
                logger.exception(
                    "Failed sending hi replacement in channel %s for guild %s",
                    hi_channel_id,
                    getattr(message.guild, "id", "unknown"),
                )
            return
    if message.content:
        tag = normalize_tag(message.content.strip().split()[0])
        if tag == "!list":
            await bot.process_commands(message)
            return
        response = get_tag_responses(message.guild.id if message.guild else GUILD_ID).get(tag)
        if response:
            if can_use_command(
                message.author,
                "tag_commands",
                guild_id=message.guild.id if message.guild else None,
            ):
                await message.channel.send(response)
    # Auto-translate channel bridge: forward any non-trivial message in a
    # configured source channel to its paired target channel with a translation.
    if message.guild is not None and message.content and auto_translate_channel_store is not None:
        try:
            mappings = auto_translate_channel_store.list_active_for_source(
                int(message.guild.id),
                int(message.channel.id),
            )
        except Exception:
            logger.exception("Failed loading auto-translate mappings for channel %s", message.channel.id)
            mappings = []
        for mapping in mappings:
            target_channel_id = int(mapping.get("target_channel_id") or 0)
            target_language = str(mapping.get("target_language") or "en").strip().lower() or "en"
            source_language = str(mapping.get("source_language") or "auto").strip().lower() or "auto"
            if target_channel_id <= 0 or target_channel_id == int(message.channel.id):
                continue
            target_channel = message.guild.get_channel(target_channel_id)
            if target_channel is None or not hasattr(target_channel, "send"):
                continue
            raw_text = str(message.content or "").strip()
            if not raw_text or len(raw_text) > 1900:
                continue
            try:
                result = await asyncio.to_thread(translate_text, raw_text, target_language, source_language)
            except Exception:
                logger.exception(
                    "Auto-translate channel bridge failed: guild=%s src=%s tgt=%s",
                    message.guild.id, message.channel.id, target_channel_id,
                )
                continue
            embed = discord.Embed(
                description=result.text[:4096],
                color=discord.Color.blue(),
            )
            author_name = message.author.display_name
            author_icon = message.author.display_avatar.url if message.author.display_avatar else None
            if author_icon:
                embed.set_author(name=f"{author_name} in #{message.channel.name}", icon_url=author_icon, url=message.jump_url)
            else:
                embed.set_author(name=f"{author_name} in #{message.channel.name}", url=message.jump_url)
            embed.set_footer(
                text=f"Auto-translated from {result.source_language_name} ({result.source_language}) to {result.target_language_name}"
            )
            try:
                await target_channel.send(
                    content=f"🌐 **{message.author.mention} said in <#{message.channel.id}>:**",
                    embed=embed,
                )
            except discord.Forbidden:
                logger.warning("Auto-translate bridge: cannot post in %s (missing permissions)", target_channel_id)
            except discord.HTTPException:
                logger.exception("Auto-translate bridge: HTTP error posting in %s", target_channel_id)
    await bot.process_commands(message)


@bot.command(name="list")
async def list_commands(ctx: commands.Context):
    if not await ensure_prefix_command_access(ctx, "list"):
        return
    await ctx.send(build_command_list(ctx.guild.id if ctx.guild else GUILD_ID))


@tree.command(
    name="tag",
    description="Send a configured tag response",
)
@app_commands.describe(tag="Select the tag response to post")
@app_commands.autocomplete(tag=autocomplete_tag_response_name)
async def tag_slash(interaction: discord.Interaction, tag: str):
    logger.info("/tag invoked by %s with tag %s", f"{interaction.user} (id: {interaction.user.id})", tag)
    if not await ensure_interaction_command_access(interaction, "tag_commands"):
        return

    guild_id = interaction.guild.id if interaction.guild else GUILD_ID
    tag_key = find_tag_response_key(tag, guild_id=guild_id)
    if not tag_key:
        await interaction.response.send_message("❌ That tag response is not configured.", ephemeral=True)
        return

    tag_response = str(get_tag_responses(guild_id).get(tag_key, "")).strip()
    if not tag_response:
        await interaction.response.send_message("❌ That tag response is not configured.", ephemeral=True)
        return

    await interaction.response.send_message(tag_response)


@tree.command(
    name="forum",
    description="Search the GL.iNet community forum",
)
@app_commands.describe(query="Search terms")
@app_commands.describe(limit="Max results (default 5)")
@app_commands.checks.cooldown(1, 5.0)
async def forum_search(interaction: discord.Interaction, query: str, limit: int = 5):
    """Search the GL.iNet Discourse forum and return matching topics."""
    if not await ensure_interaction_command_access(interaction, "general_commands"):
        return

    if not FORUM_API_KEY:
        await interaction.response.send_message(
            "Forum search is not configured (FORUM_API_KEY not set).", ephemeral=True
        )
        return

    try:
        posts = await search_forum(query, min(limit, 10))
        if not posts:
            await interaction.response.send_message("No results found.", ephemeral=True)
            return

        embeds = []
        for post in posts:
            embed = discord.Embed(
                title=post.title,
                url=post.url,
                description=post.excerpt[:200] if post.excerpt else "No excerpt",
                colour=discord.Color.blue(),
            )
            embed.set_author(name=post.author)
            embed.add_field(
                name="Category", value=post.category_name, inline=True
            )
            embeds.append(embed)
        await interaction.response.send_message(embeds=embeds, ephemeral=False)
    except Exception:
        logger.exception("Forum search failed for query: %s", query)
        await interaction.response.send_message(
            "An error occurred while searching the forum.", ephemeral=True
        )


@tree.command(
    name="register",
    description="Link your Discord and forum accounts (put your Discord ID in your forum About Me first)",
)
@app_commands.describe(forum_username="Your forum username (from forum.gl-inet.com/u/<name>)")
@app_commands.checks.cooldown(1, 10.0)
async def register_member(interaction: discord.Interaction, forum_username: str):
    """Claim a forum account so forum and Discord activity count as one member."""
    if not await ensure_interaction_command_access(interaction, "register"):
        return

    if interaction.guild is None:
        await interaction.response.send_message(
            "Run this inside the server, not in a direct message.", ephemeral=True
        )
        return

    username = normalize_forum_username(forum_username)
    if not username:
        await interaction.response.send_message(
            "That is not a forum username. Use the name from your profile URL — "
            "`forum.gl-inet.com/u/YourName` — without the `@`.",
            ephemeral=True,
        )
        return

    guild_id = interaction.guild.id
    forum_settings = resolve_discourse_forum_settings(guild_id)
    if not forum_settings.get("enabled"):
        await interaction.response.send_message(
            "Forum linking is not configured on this server.", ephemeral=True
        )
        return

    with with_db() as conn:
        existing = get_member_link(conn, guild_id=guild_id, user_id=interaction.user.id)
        owner = get_link_by_forum_username(conn, guild_id=guild_id, forum_username=username)

    if owner is not None and int(owner["user_id"]) != int(interaction.user.id):
        await interaction.response.send_message(
            f"The forum account **{username}** is already linked to another member. "
            "If that account is yours, ask an administrator to clear the old link.",
            ephemeral=True,
        )
        return

    # The HTTP lookup can take a second or two; defer so Discord does not time the reply out.
    await interaction.response.defer(ephemeral=True)
    try:
        profile = await asyncio.to_thread(
            fetch_discourse_user,
            base_url=forum_settings["base_url"],
            username=username,
            timeout_seconds=int(forum_settings.get("timeout_seconds") or FORUM_REQUEST_TIMEOUT_SECONDS),
            user_agent=DISCOURSE_USER_AGENT,
            api_key=forum_settings.get("api_key") or "",
            api_username=forum_settings.get("api_username") or "",
        )
    except DiscourseNotFoundError:
        await send_safe_interaction_message(
            interaction,
            f"No forum account named **{username}** exists. Check the spelling on "
            "forum.gl-inet.com and try again.",
            ephemeral=True,
        )
        return
    except DiscourseRateLimitError:
        await send_safe_interaction_message(
            interaction,
            "The forum is rate-limiting lookups right now. Try again in a minute.",
            ephemeral=True,
        )
        return
    except Exception:
        logger.exception("Forum account lookup failed for %s", username)
        await send_safe_interaction_message(
            interaction,
            "I could not reach the forum to verify that account. Try again later.",
            ephemeral=True,
        )
        return

    canonical = profile["username"]
    if not bio_confirms_discord_id(profile.get("bio_raw"), interaction.user.id):
        await send_safe_interaction_message(
            interaction,
            f"**{canonical}** exists, but I cannot yet prove it is yours.\n\n"
            "Open your forum profile — "
            f"<{forum_settings['base_url'].rstrip('/')}/u/{canonical}/preferences/profile> — "
            f"put your Discord ID `{interaction.user.id}` anywhere in **About Me**, save, "
            "then run `/register` again. You can remove it once the link is made.\n\n"
            "Only that account's owner can edit its profile, which is why it counts as proof.",
            ephemeral=True,
        )
        return

    try:
        with with_db(commit=True) as conn:
            request_link(
                conn,
                guild_id=guild_id,
                user_id=interaction.user.id,
                forum_username=canonical,
                forum_user_id=profile.get("id"),
                forum_display_name=profile.get("name") or "",
                discord_name=str(interaction.user),
            )
    except ForumLinkConflict as exc:
        await send_safe_interaction_message(
            interaction,
            f"The forum account **{exc.forum_username}** was claimed by another member "
            "while I was verifying it. Nothing has been changed.",
            ephemeral=True,
        )
        return

    logger.info(
        "Member link requested: discord=%s guild=%s forum=%s (previous=%s)",
        interaction.user.id,
        guild_id,
        canonical,
        (existing or {}).get("forum_username") or "none",
    )

    detail = " · ".join(
        part
        for part in (
            f"forum ID {profile['id']}" if profile.get("id") else "",
            f"joined {profile['created_at'][:10]}" if profile.get("created_at") else "",
            profile.get("title") or "",
        )
        if part
    )
    changed = ""
    if existing and str(existing.get("forum_username_lower") or "") != canonical.lower():
        changed = f"\n\nThis replaces your previous link to **{existing['forum_username']}**."
    await send_safe_interaction_message(
        interaction,
        f"✅ Ownership confirmed for forum account **{canonical}**"
        + (f" ({detail})" if detail else "")
        + ".\n\nYour link is **waiting for a moderator**. Until it is approved you still "
        "count as two separate members; nothing is lost, it simply is not joined yet. "
        "`/unregister` cancels the request." + changed,
        ephemeral=True,
    )


@tree.command(
    name="unregister",
    description="Remove the link between your Discord account and your forum account",
)
@app_commands.checks.cooldown(1, 10.0)
async def unregister_member(interaction: discord.Interaction):
    """Remove this member's forum link; the counts themselves are kept."""
    if not await ensure_interaction_command_access(interaction, "unregister"):
        return

    if interaction.guild is None:
        await interaction.response.send_message(
            "Run this inside the server, not in a direct message.", ephemeral=True
        )
        return

    guild_id = interaction.guild.id
    with with_db(commit=True) as conn:
        existing = get_member_link(conn, guild_id=guild_id, user_id=interaction.user.id)
        removed = unlink_member(conn, guild_id=guild_id, user_id=interaction.user.id)

    if not removed:
        await interaction.response.send_message(
            "There is no forum account linked to you.", ephemeral=True
        )
        return

    logger.info(
        "Member link removed: discord=%s guild=%s forum=%s",
        interaction.user.id,
        guild_id,
        (existing or {}).get("forum_username") or "?",
    )
    await interaction.response.send_message(
        f"Removed the link to forum account **{(existing or {}).get('forum_username') or 'unknown'}**. "
        "Your message counts are unchanged.",
        ephemeral=True,
    )


link_group = app_commands.Group(
    name="link",
    description="Review Discord to forum account links (moderators)",
)
tree.add_command(link_group)


def _link_request_line(row: dict) -> str:
    asked = str(row.get("created_at") or "")[:10] or "unknown date"
    forum_name = str(row.get("forum_username") or "?")
    return f"• <@{int(row['user_id'])}> → **{forum_name}** (asked {asked})"


@link_group.command(name="pending", description="Show link requests waiting for approval")
async def link_pending_command(interaction: discord.Interaction):
    if not await _require_moderator(interaction, "link_pending"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("This command only works in a server.", ephemeral=True)
        return

    with with_db() as conn:
        rows = pending_links(conn, guild_id=interaction.guild.id, limit=20)

    if not rows:
        await interaction.response.send_message(
            "No link requests are waiting for approval.", ephemeral=True
        )
        return

    lines = "\n".join(_link_request_line(row) for row in rows)
    await interaction.response.send_message(
        f"**{len(rows)} link request(s) waiting**\n{lines}\n\n"
        "Approve with `/link approve member:` or decline with `/link reject member:`.",
        ephemeral=True,
    )


@link_group.command(name="approve", description="Approve a member's pending forum link")
@app_commands.describe(member="The Discord member whose request you are approving")
async def link_approve_command(interaction: discord.Interaction, member: discord.Member):
    if not await _require_moderator(interaction, "link_approve"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("This command only works in a server.", ephemeral=True)
        return

    with with_db(commit=True) as conn:
        row = approve_link(
            conn,
            guild_id=interaction.guild.id,
            user_id=member.id,
            reviewed_by=str(interaction.user),
        )

    if row is None:
        await interaction.response.send_message(
            f"{member.mention} has no link request. They need to run `/register` first.",
            ephemeral=True,
        )
        return

    logger.info(
        "Member link approved: discord=%s guild=%s forum=%s by=%s",
        member.id, interaction.guild.id, row.get("forum_username"), interaction.user.id,
    )
    await interaction.response.send_message(
        f"Approved: {member.mention} is now **{row.get('forum_username')}** on the forum. "
        "Their posts and messages will be counted as one member from the next activity refresh.",
        ephemeral=True,
    )
    try:
        await member.send(
            f"Your forum account **{row.get('forum_username')}** is now linked to your Discord "
            f"account on **{interaction.guild.name}**. Forum posts and Discord messages are "
            "counted against one member."
        )
    except (discord.Forbidden, discord.HTTPException):
        logger.info("Could not DM %s about the approved link", member.id)


@link_group.command(name="reject", description="Decline and remove a pending forum link")
@app_commands.describe(member="The Discord member whose request you are declining")
async def link_reject_command(interaction: discord.Interaction, member: discord.Member):
    if not await _require_moderator(interaction, "link_reject"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("This command only works in a server.", ephemeral=True)
        return

    with with_db(commit=True) as conn:
        row = reject_link(conn, guild_id=interaction.guild.id, user_id=member.id)

    if row is None:
        await interaction.response.send_message(
            f"{member.mention} has no link request to decline.", ephemeral=True
        )
        return

    logger.info(
        "Member link rejected: discord=%s guild=%s forum=%s by=%s",
        member.id, interaction.guild.id, row.get("forum_username"), interaction.user.id,
    )
    await interaction.response.send_message(
        f"Declined the request from {member.mention} to link **{row.get('forum_username')}**. "
        "Nothing was linked, and they can ask again.",
        ephemeral=True,
    )


@link_group.command(name="map", description="Create an approved link for a member (staff mapping)")
@app_commands.describe(
    member="The Discord member",
    forum_username="Their forum username (staff vouch for the identity here)",
)
async def link_map_command(
    interaction: discord.Interaction, member: discord.Member, forum_username: str
):
    if not await _require_moderator(interaction, "link_map"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("This command only works in a server.", ephemeral=True)
        return

    username = normalize_forum_username(forum_username)
    if not username:
        await interaction.response.send_message(
            "That is not a forum username — use the name from `forum.gl-inet.com/u/YourName`.",
            ephemeral=True,
        )
        return

    forum_settings = resolve_discourse_forum_settings(interaction.guild.id)
    if not forum_settings.get("enabled"):
        await interaction.response.send_message(
            "Forum linking is not configured on this server.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    try:
        profile = await asyncio.to_thread(
            fetch_discourse_user,
            base_url=forum_settings["base_url"],
            username=username,
            timeout_seconds=int(forum_settings.get("timeout_seconds") or FORUM_REQUEST_TIMEOUT_SECONDS),
            user_agent=DISCOURSE_USER_AGENT,
            api_key=forum_settings.get("api_key") or "",
            api_username=forum_settings.get("api_username") or "",
        )
    except DiscourseNotFoundError:
        await send_safe_interaction_message(
            interaction,
            f"No forum account named **{username}** exists.",
            ephemeral=True,
        )
        return
    except Exception:
        logger.exception("Forum lookup failed while mapping %s", username)
        await send_safe_interaction_message(
            interaction,
            "I could not reach the forum to verify that account. Try again later.",
            ephemeral=True,
        )
        return

    canonical = profile["username"]
    try:
        with with_db(commit=True) as conn:
            row = link_member(
                conn,
                guild_id=interaction.guild.id,
                user_id=member.id,
                forum_username=canonical,
                forum_user_id=profile.get("id"),
                forum_display_name=profile.get("name") or "",
                discord_name=str(member),
                status=STATUS_APPROVED,
                reviewed_by=str(interaction.user),
            )
    except ForumLinkConflict as exc:
        await send_safe_interaction_message(
            interaction,
            f"**{exc.forum_username}** is already linked to <@{exc.user_id}>. "
            "Unlink that member first if the mapping is wrong.",
            ephemeral=True,
        )
        return

    logger.info(
        "Member link mapped: discord=%s guild=%s forum=%s by=%s",
        member.id, interaction.guild.id, canonical, interaction.user.id,
    )
    await send_safe_interaction_message(
        interaction,
        f"Mapped {member.mention} to forum account **{canonical}**"
        + (f" (forum ID {profile['id']})" if profile.get("id") else "")
        + f" as approved, recorded against {row.get('reviewed_by') or 'you'}.",
        ephemeral=True,
    )


@link_group.command(name="suggest", description="Propose links where Discord and forum names match")
async def link_suggest_command(interaction: discord.Interaction):
    if not await _require_moderator(interaction, "link_suggest"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("This command only works in a server.", ephemeral=True)
        return

    with with_db() as conn:
        staff_rows = conn.execute("SELECT username FROM discourse_staff").fetchall()
        poster_rows = conn.execute(
            "SELECT username FROM discourse_posts GROUP BY username"
            " ORDER BY COUNT(*) DESC LIMIT 300"
        ).fetchall()
        linked = list_member_links(conn, guild_id=interaction.guild.id, limit=1000)

    accounts: dict[str, dict] = {}
    for row in staff_rows:
        name = str(row[0] or "").strip()
        if name:
            accounts.setdefault(name.lower(), {"username": name})
    for row in poster_rows:
        name = str(row[0] or "").strip()
        if name:
            accounts.setdefault(name.lower(), {"username": name})

    members = [
        {"user_id": m.id, "display_name": m.display_name, "name": m.name}
        for m in interaction.guild.members
        if not m.bot
    ]
    proposals = suggest_links(
        members,
        list(accounts.values()),
        linked_usernames=[row.get("forum_username_lower") for row in linked],
        linked_user_ids=[row.get("user_id") for row in linked],
        limit=15,
    )

    if not proposals:
        await interaction.response.send_message(
            "No name matches left to propose. `/link map` covers the ones with different names.",
            ephemeral=True,
        )
        return

    lines = "\n".join(
        f"• <@{item['user_id']}> → **{item['forum_username']}**"
        + ("" if item["exact"] else " (spacing differs)")
        for item in proposals
    )
    await interaction.response.send_message(
        f"**{len(proposals)} possible link(s)** — a guess, not a fact:\n{lines}\n\n"
        "Confirm one with `/link map member: forum_username:`.",
        ephemeral=True,
    )


@tree.command(
    name="submitrole",
    description="Submit a role for invite/code linking",
)
@app_commands.describe(role="Role to map to a new invite link and access code")
async def submitrole(interaction: discord.Interaction, role: discord.Role):
    logger.info("/submitrole invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "submitrole"):
        return

    await interaction.response.defer(ephemeral=True)
    try:
        code, invite, channel = await create_role_access_mapping(interaction, role, generate_code())

        logger.info(
            "Generated invite %s and code %s for role %s using channel %s",
            invite.url,
            code,
            role.id,
            channel.id,
        )

        await interaction.followup.send(
            f"✅ Role: {role.mention}\nInvite link: {invite.url}\n🔢 6-digit code: `{code}`",
            ephemeral=True,
        )
    except Exception:
        logger.exception("Error in /submitrole")
        await interaction.followup.send("❌ Something went wrong. Try again.", ephemeral=True)


@tree.command(
    name="restore_code",
    description="Restore a specific 6-digit code for a role and optionally reuse an invite",
)
@app_commands.describe(
    role="Role to map to the restored access code",
    code="Exact 6-digit code to restore",
    invite="Optional Discord invite URL or code to restore with the access code",
)
async def restore_code(interaction: discord.Interaction, role: discord.Role, code: str, invite: str | None = None):
    logger.info("/restore_code invoked by %s for role %s", f"{interaction.user} (id: {interaction.user.id})", role.id if role else "unknown")
    if not await ensure_interaction_command_access(interaction, "restore_code"):
        return

    normalized_code = normalize_role_access_code(code)
    if normalized_code is None:
        await interaction.response.send_message("❌ Code must be exactly 6 digits.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)
    try:
        restored_code, restored_invite, channel = await restore_role_access_mapping(
            interaction,
            role,
            normalized_code,
            invite_input=invite,
        )
        logger.info(
            "Restored invite %s and code %s for role %s using channel %s",
            restored_invite.url,
            restored_code,
            role.id,
            getattr(channel, "id", "unknown"),
        )
        await interaction.followup.send(
            f"✅ Restored role: {role.mention}\nInvite link: {restored_invite.url}\n🔢 Restored 6-digit code: `{restored_code}`",
            ephemeral=True,
        )
    except ValueError as exc:
        await interaction.followup.send(f"❌ {exc}", ephemeral=True)
    except Exception:
        logger.exception("Error in /restore_code")
        await interaction.followup.send("❌ Something went wrong. Try again.", ephemeral=True)


@tree.command(
    name="bulk_assign_role_csv",
    description="Assign a role to members listed in an uploaded CSV or XLSX file",
)
@app_commands.describe(
    role="Role to assign",
    csv_file="Upload a .csv or .xlsx containing Discord names (comma-separated or one-per-line)",
)
async def bulk_assign_role_csv(interaction: discord.Interaction, role: discord.Role, csv_file: discord.Attachment):
    logger.info("/bulk_assign_role_csv invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "bulk_assign_role_csv"):
        return

    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server channel.", ephemeral=True)
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = interaction.guild.me or (interaction.guild.get_member(bot_user_id) if bot_user_id else None)
    actor = interaction.user if isinstance(interaction.user, discord.Member) else None
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if role == interaction.guild.default_role:
        await interaction.response.send_message("❌ The @everyone role cannot be assigned this way.", ephemeral=True)
        return
    if role.managed:
        await interaction.response.send_message(
            "❌ That role is managed by an integration and cannot be assigned manually.",
            ephemeral=True,
        )
        return
    if bot_member.top_role <= role:
        await interaction.response.send_message(
            "❌ I can't assign that role because it's above my top role.",
            ephemeral=True,
        )
        return
    if actor and actor.id != interaction.guild.owner_id and actor.top_role <= role:
        await interaction.response.send_message(
            "❌ You can only bulk-assign roles below your top role.",
            ephemeral=True,
        )
        return

    if not (csv_file.filename.lower().endswith(".csv") or csv_file.filename.lower().endswith(".xlsx")):
        await interaction.response.send_message(
            "❌ The uploaded file must be a `.csv` or `.xlsx` file.",
            ephemeral=True,
        )
        return

    await interaction.response.defer(ephemeral=True, thinking=True)

    try:
        payload = await csv_file.read()
    except Exception:
        logger.exception("Failed reading CSV attachment for /bulk_assign_role_csv")
        await interaction.followup.send("❌ Could not read that file. Please try again.", ephemeral=True)
        return

    result, error = await process_bulk_role_assignment_payload(
        guild=interaction.guild,
        role=role,
        payload=payload,
        requested_by=str(interaction.user),
        reason_actor=f"Bulk CSV role assignment by {interaction.user} ({interaction.user.id})",
        filename=csv_file.filename,
    )
    if error:
        await interaction.followup.send(error, ephemeral=True)
        return

    summary_lines = build_bulk_assignment_summary_lines(csv_file.filename, role.mention, result)
    report_text = build_bulk_assignment_report_text(
        role=role,
        requested_by=f"{interaction.user} ({interaction.user.id})",
        source_name=csv_file.filename,
        result=result,
    )
    report_filename = f"bulk_assign_report_{role.id}_{int(time.time())}.txt"

    await interaction.followup.send(
        "\n".join(summary_lines),
        ephemeral=True,
        file=discord.File(io.BytesIO(report_text.encode("utf-8")), filename=report_filename),
    )


class CodeEntryModal(discord.ui.Modal):
    def __init__(self):
        super().__init__(title="Enter Role Code")
        self.code = discord.ui.TextInput(label="6-digit code", min_length=6, max_length=6)
        self.add_item(self.code)

    async def on_submit(self, interaction: discord.Interaction):
        effective_guild_id = interaction.guild.id if interaction.guild else GUILD_ID
        role_id = get_role_id_by_code(self.code.value.strip(), guild_id=effective_guild_id)
        if not role_id:
            await send_safe_interaction_message(interaction, "❌ Invalid code.", ephemeral=True)
            return

        role = interaction.guild.get_role(role_id) if interaction.guild else None
        if not role:
            await send_safe_interaction_message(interaction, "❌ Role not found.", ephemeral=True)
            return

        await interaction.user.add_roles(role)
        await send_safe_interaction_message(
            interaction,
            f"✅ You've been given the **{role.name}** role!",
            ephemeral=True,
        )


@tree.command(
    name="enter_role",
    description="Enter a 6-digit code to receive a role",
)
async def enter_role(interaction: discord.Interaction):
    """Prompt the user to enter their code via a modal."""
    logger.info("/enter_role invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "enter_role"):
        return
    await send_safe_interaction_modal(
        interaction,
        CodeEntryModal(),
        stale_interaction_dm_text=(
            "Discord expired your /enter_role prompt before the code window could open. "
            "Please run /enter_role again."
        ),
    )


@tree.command(
    name="getaccess",
    description="Assign yourself the protected role",
)
async def getaccess(interaction: discord.Interaction):
    logger.info("/getaccess invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "getaccess"):
        return
    try:
        role_id = get_effective_guild_setting(
            interaction.guild.id if interaction.guild else GUILD_ID,
            "access_role_id",
            0,
        )
        if role_id <= 0:
            await interaction.response.send_message(
                "❌ No self-assign access role is configured for this server.",
                ephemeral=True,
            )
            return
        role = interaction.guild.get_role(role_id)
        if role is None:
            await interaction.response.send_message(
                "❌ The configured self-assign role was not found in this server.",
                ephemeral=True,
            )
            return
        await interaction.user.add_roles(role)
        logger.info("Assigned default role %s to user %s", role.id, f"{interaction.user} (id: {interaction.user.id})")
        await interaction.response.send_message(f"✅ You've been given the **{role.name}** role!", ephemeral=True)
    except Exception:
        logger.exception("Error in /getaccess")
        await interaction.response.send_message("❌ Could not assign role. Contact an admin.", ephemeral=True)


@tree.command(
    name="country",
    description="Add your country code to your nickname",
)
@app_commands.describe(code="2-letter country code (e.g. US, CA, DE)")
async def country_slash(interaction: discord.Interaction, code: str):
    logger.info("/country invoked by %s with code %s", f"{interaction.user} (id: {interaction.user.id})", code)
    if not await ensure_interaction_command_access(interaction, "country"):
        return
    normalized = normalize_country_code(code)
    if not normalized:
        await interaction.response.send_message(
            "❌ Please provide a valid 2-letter country code (A-Z).",
            ephemeral=True,
        )
        return

    try:
        success, message = await set_member_country(interaction.user, normalized)
        await interaction.response.send_message(message, ephemeral=True)
        logger.info("/country result for %s success=%s", f"{interaction.user} (id: {interaction.user.id})", success)
    except discord.Forbidden:
        logger.exception("Missing permission to edit nickname for %s", f"{interaction.user} (id: {interaction.user.id})")
        await interaction.response.send_message(
            "❌ I can't edit your nickname. Check role hierarchy and nickname permissions.",
            ephemeral=True,
        )
    except discord.HTTPException:
        logger.exception("Failed to update nickname for %s", f"{interaction.user} (id: {interaction.user.id})")
        await interaction.response.send_message(
            "❌ Could not update your nickname right now. Try again.",
            ephemeral=True,
        )


@bot.command(name="country")
async def country_prefix(ctx: commands.Context, code: str):
    logger.info("!country invoked by %s with code %s", f"{ctx.author} (id: {ctx.author.id})", code)
    if not await ensure_prefix_command_access(ctx, "country"):
        return
    normalized = normalize_country_code(code)
    if not normalized:
        await ctx.send("❌ Please provide a valid 2-letter country code (A-Z).")
        return

    try:
        _, message = await set_member_country(ctx.author, normalized)
        await ctx.send(message)
    except discord.Forbidden:
        logger.exception("Missing permission to edit nickname for %s", f"{ctx.author} (id: {ctx.author.id})")
        await ctx.send("❌ I can't edit your nickname. Check role hierarchy and nickname permissions.")
    except discord.HTTPException:
        logger.exception("Failed to update nickname for %s", f"{ctx.author} (id: {ctx.author.id})")
        await ctx.send("❌ Could not update your nickname right now. Try again.")


@tree.command(
    name="clear_country",
    description="Remove country code suffix from your nickname",
)
async def clear_country_slash(interaction: discord.Interaction):
    logger.info("/clear_country invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "clear_country"):
        return
    try:
        _, message = await clear_member_country(interaction.user)
        await interaction.response.send_message(message, ephemeral=True)
    except discord.Forbidden:
        logger.exception("Missing permission to edit nickname for %s", f"{interaction.user} (id: {interaction.user.id})")
        await interaction.response.send_message(
            "❌ I can't edit your nickname. Check role hierarchy and nickname permissions.",
            ephemeral=True,
        )
    except discord.HTTPException:
        logger.exception("Failed to clear nickname suffix for %s", f"{interaction.user} (id: {interaction.user.id})")
        await interaction.response.send_message(
            "❌ Could not update your nickname right now. Try again.",
            ephemeral=True,
        )


@bot.command(name="clearcountry")
async def clear_country_prefix(ctx: commands.Context):
    logger.info("!clearcountry invoked by %s", f"{ctx.author} (id: {ctx.author.id})")
    if not await ensure_prefix_command_access(ctx, "clear_country"):
        return
    try:
        _, message = await clear_member_country(ctx.author)
        await ctx.send(message)
    except discord.Forbidden:
        logger.exception("Missing permission to edit nickname for %s", f"{ctx.author} (id: {ctx.author.id})")
        await ctx.send("❌ I can't edit your nickname. Check role hierarchy and nickname permissions.")
    except discord.HTTPException:
        logger.exception("Failed to clear nickname suffix for %s", f"{ctx.author} (id: {ctx.author.id})")
        await ctx.send("❌ Could not update your nickname right now. Try again.")


@tree.command(
    name="create_role",
    description="Create a new role",
)
@app_commands.describe(
    name="Name for the new role",
    color="Optional role color like #1ABC9C",
    hoist="Display this role separately in the member list",
    mentionable="Allow members to mention this role",
)
async def create_role_slash(
    interaction: discord.Interaction,
    name: str,
    color: str | None = None,
    hoist: bool = False,
    mentionable: bool = False,
):
    logger.info("/create_role invoked by %s for role name %s", f"{interaction.user} (id: {interaction.user.id})", name)
    if not await ensure_interaction_command_access(interaction, "create_role"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    normalized_name = name.strip()
    if not normalized_name:
        await interaction.response.send_message("❌ Role name cannot be empty.", ephemeral=True)
        return
    if len(normalized_name) > ROLE_NAME_MAX_LENGTH:
        await interaction.response.send_message(
            f"❌ Role name must be {ROLE_NAME_MAX_LENGTH} characters or fewer.",
            ephemeral=True,
        )
        return

    parsed_color, color_error = parse_role_color(color)
    if color_error:
        await interaction.response.send_message(color_error, ephemeral=True)
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = interaction.guild.me or (interaction.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.manage_roles:
        await interaction.response.send_message(
            "❌ I need the `Manage Roles` permission to create roles.",
            ephemeral=True,
        )
        return

    create_kwargs = {
        "name": normalized_name,
        "hoist": hoist,
        "mentionable": mentionable,
    }
    if parsed_color is not None:
        create_kwargs["color"] = parsed_color

    action_reason = f"Role created by {interaction.user} ({interaction.user.id}) via bot"
    try:
        role = await interaction.guild.create_role(reason=action_reason, **create_kwargs)
    except discord.Forbidden:
        logger.exception("Missing permission to create role %s", normalized_name)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "create_role",
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't create roles. Check `Manage Roles` permission and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to create role %s", normalized_name)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "create_role",
            reason=action_reason,
            outcome="failed",
            details="Discord API error while creating role.",
        )
        await interaction.response.send_message("❌ Failed to create role. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "create_role",
        reason=action_reason,
        details=f"Created role {role.mention} (`{role.id}`).",
    )
    await interaction.response.send_message(
        f"✅ Created role {role.mention} (`{role.id}`).",
        ephemeral=True,
    )


@tree.command(
    name="delete_role",
    description="Delete a role",
)
@app_commands.describe(role="Role to delete", reason="Reason for deletion")
async def delete_role_slash(
    interaction: discord.Interaction,
    role: discord.Role,
    reason: str | None = None,
):
    logger.info("/delete_role invoked by %s for role %s", f"{interaction.user} (id: {interaction.user.id})", role)
    if not await ensure_interaction_command_access(interaction, "delete_role"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = interaction.guild.me or (interaction.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.manage_roles:
        await interaction.response.send_message(
            "❌ I need the `Manage Roles` permission to delete roles.",
            ephemeral=True,
        )
        return

    can_manage, error_message = validate_manageable_role(interaction.user, role, bot_member)
    action_reason = (reason or "").strip() or f"Role deleted by {interaction.user} via bot"
    if not can_manage:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "delete_role",
            reason=action_reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    role_name = role.name
    role_id = role.id
    try:
        await role.delete(reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to delete role %s", role)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "delete_role",
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't delete that role. Check `Manage Roles` permission and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to delete role %s", role)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "delete_role",
            reason=action_reason,
            outcome="failed",
            details="Discord API error while deleting role.",
        )
        await interaction.response.send_message("❌ Failed to delete that role. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "delete_role",
        reason=action_reason,
        details=f"Deleted role `{role_name}` (`{role_id}`).",
    )
    await interaction.response.send_message(
        f"✅ Deleted role `{role_name}` (`{role_id}`).",
        ephemeral=True,
    )


@tree.command(
    name="edit_role",
    description="Edit role settings",
)
@app_commands.describe(
    role="Role to edit",
    name="New role name",
    color="New color like #1ABC9C, or `none` to reset",
    hoist="Display this role separately in the member list",
    mentionable="Allow members to mention this role",
    reason="Reason for the edit",
)
async def edit_role_slash(
    interaction: discord.Interaction,
    role: discord.Role,
    name: str | None = None,
    color: str | None = None,
    hoist: bool | None = None,
    mentionable: bool | None = None,
    reason: str | None = None,
):
    logger.info("/edit_role invoked by %s for role %s", f"{interaction.user} (id: {interaction.user.id})", role)
    if not await ensure_interaction_command_access(interaction, "edit_role"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = interaction.guild.me or (interaction.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.manage_roles:
        await interaction.response.send_message(
            "❌ I need the `Manage Roles` permission to edit roles.",
            ephemeral=True,
        )
        return

    can_manage, error_message = validate_manageable_role(interaction.user, role, bot_member)
    action_reason = (reason or "").strip() or f"Role edited by {interaction.user} via bot"
    if not can_manage:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "edit_role",
            reason=action_reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    edit_kwargs = {}
    changed_fields = []
    if name is not None:
        normalized_name = name.strip()
        if not normalized_name:
            await interaction.response.send_message("❌ Role name cannot be empty.", ephemeral=True)
            return
        if len(normalized_name) > ROLE_NAME_MAX_LENGTH:
            await interaction.response.send_message(
                f"❌ Role name must be {ROLE_NAME_MAX_LENGTH} characters or fewer.",
                ephemeral=True,
            )
            return
        edit_kwargs["name"] = normalized_name
        changed_fields.append(f"name=`{normalized_name}`")

    if color is not None:
        parsed_color, color_error = parse_role_color(color)
        if color_error:
            await interaction.response.send_message(color_error, ephemeral=True)
            return
        edit_kwargs["color"] = parsed_color
        if parsed_color.value == 0:
            changed_fields.append("color=`default`")
        else:
            changed_fields.append(f"color=`#{parsed_color.value:06X}`")

    if hoist is not None:
        edit_kwargs["hoist"] = hoist
        changed_fields.append(f"hoist=`{hoist}`")

    if mentionable is not None:
        edit_kwargs["mentionable"] = mentionable
        changed_fields.append(f"mentionable=`{mentionable}`")

    if not edit_kwargs:
        await interaction.response.send_message(
            "❌ Provide at least one field to edit (`name`, `color`, `hoist`, `mentionable`).",
            ephemeral=True,
        )
        return

    try:
        await role.edit(reason=action_reason, **edit_kwargs)
    except discord.Forbidden:
        logger.exception("Missing permission to edit role %s", role)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "edit_role",
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't edit that role. Check `Manage Roles` permission and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to edit role %s", role)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "edit_role",
            reason=action_reason,
            outcome="failed",
            details="Discord API error while editing role.",
        )
        await interaction.response.send_message("❌ Failed to edit that role. Try again.", ephemeral=True)
        return

    details = f"Edited role {role.mention} (`{role.id}`): {', '.join(changed_fields)}."
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "edit_role",
        reason=action_reason,
        details=details,
    )
    await interaction.response.send_message(f"✅ {details}", ephemeral=True)


@tree.command(
    name="diagnose_log_target",
    description="Show the effective guild log channel target for this server",
)
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def diagnose_log_target_slash(interaction: discord.Interaction):
    if not await ensure_interaction_command_access(interaction, "diagnose_log_target"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return
    guild_id = interaction.guild.id
    configured = guild_state_manager.load_guild_settings(guild_id).get("bot_log_channel_id")
    resolved = get_effective_logging_channel_id(guild_id)
    channel = bot.get_channel(resolved) if resolved else None
    actual_guild_id = getattr(getattr(channel, "guild", None), "id", None)
    await interaction.response.send_message(
        "✅ Guild log target diagnostic\n"
        f"- Configured `bot_log_channel_id`: `{configured}`\n"
        f"- Effective log channel ID: `{resolved}`\n"
        f"- Resolved channel guild ID: `{actual_guild_id}`\n"
        f"- Guild match: `{actual_guild_id == guild_id}`\n",
        ephemeral=True,
    )


@tree.command(
    name="modlog_test",
    description="Send a test moderation log entry",
)
async def modlog_test_slash(interaction: discord.Interaction):
    logger.info("/modlog_test invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "modlog_test"):
        return
    target_channel_id = get_effective_logging_channel_id(interaction.guild.id if interaction.guild else 0)

    sent = await send_moderation_log(
        interaction.guild,
        interaction.user,
        action="modlog_test",
        target=interaction.user,
        reason="Manual moderation log test",
        outcome="success",
        details="Triggered via /modlog_test",
    )
    if sent:
        await interaction.response.send_message(
            f"✅ Test moderation log sent to <#{target_channel_id}>.",
            ephemeral=True,
        )
    else:
        await interaction.response.send_message(
            f"❌ Could not send test log to channel ID `{target_channel_id}`. Check channel ID and bot permissions.",
            ephemeral=True,
        )


@bot.command(name="modlogtest")
async def modlog_test_prefix(ctx: commands.Context):
    logger.info("!modlogtest invoked by %s", f"{ctx.author} (id: {ctx.author.id})")
    if not await ensure_prefix_command_access(ctx, "modlog_test"):
        return
    target_channel_id = get_effective_logging_channel_id(ctx.guild.id if ctx.guild else 0)

    sent = await send_moderation_log(
        ctx.guild,
        ctx.author,
        action="modlog_test",
        target=ctx.author,
        reason="Manual moderation log test",
        outcome="success",
        details="Triggered via !modlogtest",
    )
    if sent:
        await ctx.send(f"✅ Test moderation log sent to <#{target_channel_id}>.")
    else:
        await ctx.send(f"❌ Could not send test log to channel ID `{target_channel_id}`. Check channel ID and bot permissions.")


@tree.command(
    name="logs",
    description="View recent container error log entries",
)
@app_commands.describe(lines="How many recent lines to return (10-400)")
async def logs_slash(
    interaction: discord.Interaction,
    lines: app_commands.Range[int, 10, 400] = 120,
):
    logger.info("/logs invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "logs"):
        return

    if not os.path.exists(CONTAINER_ERROR_LOG_FILE):
        await interaction.response.send_message(
            "ℹ️ No container error logs have been written yet.",
            ephemeral=True,
        )
        return

    try:
        log_tail = read_recent_log_lines(CONTAINER_ERROR_LOG_FILE, lines)
    except Exception:
        logger.exception("Failed reading container error logs for /logs")
        await interaction.response.send_message(
            "❌ Could not read container logs right now. Try again.",
            ephemeral=True,
        )
        return

    if not log_tail.strip():
        await interaction.response.send_message(
            "ℹ️ No container error logs have been written yet.",
            ephemeral=True,
        )
        return

    response_header = f"Showing last `{int(lines)}` lines from `{os.path.basename(CONTAINER_ERROR_LOG_FILE)}`."
    if len(log_tail) <= 1700:
        await interaction.response.send_message(
            f"{response_header}\n```log\n{log_tail}\n```",
            ephemeral=True,
        )
        return

    report_name = f"container_errors_last_{int(lines)}.log"
    await interaction.response.send_message(
        response_header,
        ephemeral=True,
        file=discord.File(io.BytesIO(log_tail.encode("utf-8")), filename=report_name),
    )


@tree.command(
    name="random_choice",
    description="Randomly pick a non-staff guild member",
)
async def random_choice_slash(interaction: discord.Interaction):
    logger.info("/random_choice invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "random_choice"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)
    guild = interaction.guild
    if ENABLE_MEMBERS_INTENT and not guild.chunked:
        try:
            await guild.chunk(cache=True)
        except Exception:
            logger.exception("Failed to chunk guild %s before /random_choice", guild.id)

    cooldown_start = datetime.now(UTC) - timedelta(days=RANDOM_CHOICE_COOLDOWN_DAYS)
    recently_selected_user_ids = list_recent_random_choice_user_ids(guild.id, cooldown_start)
    eligible_members = [
        member
        for member in guild.members
        if is_random_choice_eligible(member) and member.id not in recently_selected_user_ids
    ]
    if not eligible_members:
        await interaction.followup.send(
            (
                f"ℹ️ No eligible non-staff members are currently available outside the "
                f"{RANDOM_CHOICE_COOLDOWN_DAYS}-day cooldown."
            ),
            ephemeral=True,
        )
        await log_interaction(
            interaction,
            action="random_choice",
            reason=truncate_log_text(
                f"no eligible members outside {RANDOM_CHOICE_COOLDOWN_DAYS}d cooldown "
                f"(recently_selected={len(recently_selected_user_ids)})"
            ),
            success=False,
        )
        return

    chosen_member = secrets.choice(eligible_members)
    record_random_choice_selection(
        guild.id,
        chosen_member.id,
        selected_by_user_id=interaction.user.id,
    )
    await interaction.followup.send(
        "\n".join(
            [
                "🎲 **Random Choice**",
                f"Selected member: {chosen_member.mention}",
                f"Display name: `{clip_text(chosen_member.display_name, max_chars=80)}`",
                f"User ID: `{chosen_member.id}`",
                f"Eligible pool size: `{len(eligible_members)}`",
                f"Cooldown: `{RANDOM_CHOICE_COOLDOWN_DAYS} days` before this member can be picked again",
            ]
        ),
        ephemeral=True,
    )
    await log_interaction(
        interaction,
        action="random_choice",
        reason=truncate_log_text(
            f"selected={chosen_member.id} pool={len(eligible_members)} "
            f"cooldown_days={RANDOM_CHOICE_COOLDOWN_DAYS}"
        ),
        success=True,
    )


@tree.command(
    name="prune_messages",
    description="Remove recent messages in the current channel",
)
@app_commands.describe(amount="How many recent messages to remove (1-500)")
async def prune_messages_slash(
    interaction: discord.Interaction,
    amount: app_commands.Range[int, 1, 500],
):
    logger.info("/prune_messages invoked by %s amount=%s", f"{interaction.user} (id: {interaction.user.id})", int(amount))
    if not await ensure_interaction_command_access(interaction, "prune_messages"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return
    if not isinstance(interaction.user, discord.Member):
        await interaction.response.send_message(
            "❌ Could not resolve your guild membership for this command.",
            ephemeral=True,
        )
        return
    if not isinstance(interaction.channel, (discord.TextChannel, discord.Thread)):
        await interaction.response.send_message(
            "❌ This command can only be used in text channels or threads.",
            ephemeral=True,
        )
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = interaction.guild.me or (interaction.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return

    channel = interaction.channel
    perms = channel.permissions_for(bot_member)
    if not (perms.view_channel and perms.read_message_history and perms.manage_messages):
        await interaction.response.send_message(
            "❌ I need `View Channel`, `Read Message History`, and `Manage Messages` permissions here.",
            ephemeral=True,
        )
        return

    await interaction.response.defer(thinking=True, ephemeral=True)
    action_reason = f"Pruned {int(amount)} messages by {interaction.user} via bot"
    try:
        deleted_count = await prune_channel_recent_messages(
            channel,
            int(amount),
            reason=action_reason,
        )
    except discord.Forbidden:
        logger.exception("Missing permission to prune messages in channel %s", channel.id)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "prune_messages",
            reason=action_reason,
            outcome="failed",
            details=f"Bot missing required message-manage permissions in <#{channel.id}>.",
        )
        await interaction.followup.send(
            "❌ I can't prune messages in this channel due to permission limits.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to prune messages in channel %s", channel.id)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "prune_messages",
            reason=action_reason,
            outcome="failed",
            details=f"Discord API error while pruning in <#{channel.id}>.",
        )
        await interaction.followup.send("❌ Failed to prune messages. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "prune_messages",
        reason=action_reason,
        details=(f"Pruned {deleted_count} messages in {channel.mention} (requested {int(amount)}; pinned messages skipped)."),
    )
    await interaction.followup.send(
        (f"✅ Removed **{deleted_count}** messages from {channel.mention}. (Requested {int(amount)}; pinned messages were skipped.)"),
        ephemeral=True,
    )


@bot.command(name="prune")
async def prune_messages_prefix(ctx: commands.Context, amount: str):
    logger.info("!prune invoked by %s amount=%s", f"{ctx.author} (id: {ctx.author.id})", amount)
    if not await ensure_prefix_command_access(ctx, "prune_messages"):
        return
    if ctx.guild is None:
        await ctx.send("❌ This command can only be used in a server.")
        return
    if not isinstance(ctx.channel, (discord.TextChannel, discord.Thread)):
        await ctx.send("❌ This command can only be used in text channels or threads.")
        return

    raw_amount = str(amount or "").strip()
    if not raw_amount.isdigit():
        await ctx.send("❌ Amount must be a whole number between 1 and 500.")
        return
    requested_amount = int(raw_amount)
    if requested_amount < 1 or requested_amount > 500:
        await ctx.send("❌ Amount must be between 1 and 500.")
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = ctx.guild.me or (ctx.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await ctx.send("❌ Could not resolve bot member in this guild.")
        return

    channel = ctx.channel
    perms = channel.permissions_for(bot_member)
    if not (perms.view_channel and perms.read_message_history and perms.manage_messages):
        await ctx.send("❌ I need `View Channel`, `Read Message History`, and `Manage Messages` permissions here.")
        return

    action_reason = f"Pruned {requested_amount} messages by {ctx.author} via bot"
    try:
        deleted_count = await prune_channel_recent_messages(
            channel,
            requested_amount,
            reason=action_reason,
            skip_message_id=ctx.message.id,
        )
    except discord.Forbidden:
        logger.exception("Missing permission to prune messages in channel %s", channel.id)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "prune_messages",
            reason=action_reason,
            outcome="failed",
            details=f"Bot missing required message-manage permissions in <#{channel.id}>.",
        )
        await ctx.send("❌ I can't prune messages in this channel due to permission limits.")
        return
    except discord.HTTPException:
        logger.exception("Failed to prune messages in channel %s", channel.id)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "prune_messages",
            reason=action_reason,
            outcome="failed",
            details=f"Discord API error while pruning in <#{channel.id}>.",
        )
        await ctx.send("❌ Failed to prune messages. Try again.")
        return

    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "prune_messages",
        reason=action_reason,
        details=(f"Pruned {deleted_count} messages in {channel.mention} (requested {requested_amount}; pinned messages skipped)."),
    )
    await ctx.send(
        f"✅ Removed **{deleted_count}** messages from {channel.mention}. (Requested {requested_amount}; pinned messages were skipped.)"
    )


@tree.command(
    name="ban_member",
    description="Ban a member from the server",
)
@app_commands.describe(member="Member to ban", reason="Reason for ban")
async def ban_member_slash(interaction: discord.Interaction, member: discord.Member, reason: str | None = None):
    logger.info("/ban_member invoked by %s targeting %s", f"{interaction.user} (id: {interaction.user.id})", member)
    if not await ensure_interaction_command_access(interaction, "ban_member"):
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, interaction.guild.me)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "ban_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    action_reason = (reason or "").strip() or f"Banned by {interaction.user} via bot"
    try:
        await member.ban(reason=action_reason, delete_message_seconds=0)
    except discord.Forbidden:
        logger.exception("Missing permission to ban member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "ban_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Ban Members` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't ban that member. Check role hierarchy and `Ban Members` permission.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to ban member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "ban_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while banning member.",
        )
        await interaction.response.send_message("❌ Failed to ban the member. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "ban_member",
        target=member,
        reason=action_reason,
        details="Banned successfully.",
    )
    await interaction.response.send_message(f"✅ Banned **{member}**.", ephemeral=True)


@bot.command(name="banmember")
async def ban_member_prefix(ctx: commands.Context, member: discord.Member, *, reason: str = ""):
    logger.info("!banmember invoked by %s targeting %s", f"{ctx.author} (id: {ctx.author.id})", member)
    if not await ensure_prefix_command_access(ctx, "ban_member"):
        return

    can_moderate, error_message = validate_moderation_target(ctx.author, member, ctx.guild.me)
    if not can_moderate:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "ban_member",
            member,
            reason.strip() or None,
            outcome="blocked",
            details=error_message,
        )
        await ctx.send(error_message)
        return

    action_reason = reason.strip() or f"Banned by {ctx.author} via bot"
    try:
        await member.ban(reason=action_reason, delete_message_seconds=0)
    except discord.Forbidden:
        logger.exception("Missing permission to ban member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "ban_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Ban Members` permission or role hierarchy block.",
        )
        await ctx.send("❌ I can't ban that member. Check role hierarchy and `Ban Members` permission.")
        return
    except discord.HTTPException:
        logger.exception("Failed to ban member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "ban_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while banning member.",
        )
        await ctx.send("❌ Failed to ban the member. Try again.")
        return

    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "ban_member",
        target=member,
        reason=action_reason,
        details="Banned successfully.",
    )
    await ctx.send(f"✅ Banned **{member}**.")


@tree.command(
    name="kick_member",
    description="Kick a member and prune their last 72 hours of messages",
)
@app_commands.describe(member="Member to kick", reason="Reason for kicking")
async def kick_member_slash(interaction: discord.Interaction, member: discord.Member, reason: str | None = None):
    logger.info("/kick_member invoked by %s targeting %s", f"{interaction.user} (id: {interaction.user.id})", member)
    if not await ensure_interaction_command_access(interaction, "kick_member"):
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, interaction.guild.me)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "kick_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    await interaction.response.defer(thinking=True, ephemeral=True)
    action_reason = (reason or "").strip() or f"Kicked by {interaction.user} via bot"
    target_id = member.id
    target_name = str(member)

    try:
        await member.kick(reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to kick member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "kick_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Kick Members` permission or role hierarchy block.",
        )
        await interaction.followup.send(
            "❌ I can't kick that member. Check role hierarchy and `Kick Members` permission.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to kick member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "kick_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while kicking member.",
        )
        await interaction.followup.send("❌ Failed to kick the member. Try again.", ephemeral=True)
        return

    deleted_count, scanned_channels = await prune_user_messages(interaction.guild, target_id, KICK_PRUNE_HOURS)
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "kick_member",
        target=member,
        reason=action_reason,
        details=(f"Kicked successfully; pruned {deleted_count} messages from last {KICK_PRUNE_HOURS}h across {scanned_channels} channels."),
    )
    await interaction.followup.send(
        f"✅ Kicked **{target_name}** and pruned **{deleted_count}** messages "
        f"from the last **{KICK_PRUNE_HOURS}** hours across **{scanned_channels}** channels.",
        ephemeral=True,
    )


@bot.command(name="kickmember")
async def kick_member_prefix(ctx: commands.Context, member: discord.Member, *, reason: str = ""):
    logger.info("!kickmember invoked by %s targeting %s", f"{ctx.author} (id: {ctx.author.id})", member)
    if not await ensure_prefix_command_access(ctx, "kick_member"):
        return

    can_moderate, error_message = validate_moderation_target(ctx.author, member, ctx.guild.me)
    if not can_moderate:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "kick_member",
            member,
            reason.strip() or None,
            outcome="blocked",
            details=error_message,
        )
        await ctx.send(error_message)
        return

    action_reason = reason.strip() or f"Kicked by {ctx.author} via bot"
    target_id = member.id
    target_name = str(member)
    try:
        await member.kick(reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to kick member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "kick_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Kick Members` permission or role hierarchy block.",
        )
        await ctx.send("❌ I can't kick that member. Check role hierarchy and `Kick Members` permission.")
        return
    except discord.HTTPException:
        logger.exception("Failed to kick member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "kick_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while kicking member.",
        )
        await ctx.send("❌ Failed to kick the member. Try again.")
        return

    deleted_count, scanned_channels = await prune_user_messages(ctx.guild, target_id, KICK_PRUNE_HOURS)
    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "kick_member",
        target=member,
        reason=action_reason,
        details=(f"Kicked successfully; pruned {deleted_count} messages from last {KICK_PRUNE_HOURS}h across {scanned_channels} channels."),
    )
    await ctx.send(
        f"✅ Kicked **{target_name}** and pruned **{deleted_count}** messages "
        f"from the last **{KICK_PRUNE_HOURS}** hours across **{scanned_channels}** channels."
    )


@tree.command(
    name="timeout_member",
    description="Timeout a member for a duration (e.g. 30m, 2h, 1d)",
)
@app_commands.describe(
    member="Member to timeout",
    duration="Duration like 30m, 2h, or 1d",
    reason="Reason for timeout",
)
async def timeout_member_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    duration: str,
    reason: str | None = None,
):
    logger.info(
        "/timeout_member invoked by %s targeting %s for %s",
        f"{interaction.user} (id: {interaction.user.id})",
        member,
        duration,
    )
    if not await ensure_interaction_command_access(interaction, "timeout_member"):
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, interaction.guild.me)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "timeout_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    timeout_delta, duration_text, parse_error = parse_timeout_duration(duration)
    if parse_error:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "timeout_member",
            member,
            reason,
            outcome="blocked",
            details=parse_error,
        )
        await interaction.response.send_message(parse_error, ephemeral=True)
        return

    until = discord.utils.utcnow() + timeout_delta
    action_reason = (reason or "").strip() or f"Timed out by {interaction.user} via bot"
    try:
        await member.timeout(until, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to timeout member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "timeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Moderate Members` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't timeout that member. Check role hierarchy and `Moderate Members` permission.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to timeout member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "timeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while applying timeout.",
        )
        await interaction.response.send_message("❌ Failed to timeout the member. Try again.", ephemeral=True)
        return

    timestamp = int(until.timestamp())
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "timeout_member",
        target=member,
        reason=action_reason,
        details=f"Timed out for {duration_text} until <t:{timestamp}:f>.",
    )
    await interaction.response.send_message(
        f"✅ Timed out **{member}** for **{duration_text}** (until <t:{timestamp}:f>).",
        ephemeral=True,
    )


@bot.command(name="timeoutmember")
async def timeout_member_prefix(ctx: commands.Context, member: discord.Member, duration: str, *, reason: str = ""):
    logger.info("!timeoutmember invoked by %s targeting %s for %s", f"{ctx.author} (id: {ctx.author.id})", member, duration)
    if not await ensure_prefix_command_access(ctx, "timeout_member"):
        return

    can_moderate, error_message = validate_moderation_target(ctx.author, member, ctx.guild.me)
    if not can_moderate:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "timeout_member",
            member,
            reason.strip() or None,
            outcome="blocked",
            details=error_message,
        )
        await ctx.send(error_message)
        return

    timeout_delta, duration_text, parse_error = parse_timeout_duration(duration)
    if parse_error:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "timeout_member",
            member,
            reason.strip() or None,
            outcome="blocked",
            details=parse_error,
        )
        await ctx.send(parse_error)
        return

    until = discord.utils.utcnow() + timeout_delta
    action_reason = reason.strip() or f"Timed out by {ctx.author} via bot"
    try:
        await member.timeout(until, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to timeout member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "timeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Moderate Members` permission or role hierarchy block.",
        )
        await ctx.send("❌ I can't timeout that member. Check role hierarchy and `Moderate Members` permission.")
        return
    except discord.HTTPException:
        logger.exception("Failed to timeout member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "timeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while applying timeout.",
        )
        await ctx.send("❌ Failed to timeout the member. Try again.")
        return

    timestamp = int(until.timestamp())
    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "timeout_member",
        target=member,
        reason=action_reason,
        details=f"Timed out for {duration_text} until <t:{timestamp}:f>.",
    )
    await ctx.send(f"✅ Timed out **{member}** for **{duration_text}** (until <t:{timestamp}:f>).")


@tree.command(
    name="untimeout_member",
    description="Remove timeout from a member",
)
@app_commands.describe(member="Member to remove timeout from", reason="Reason for removing timeout")
async def untimeout_member_slash(interaction: discord.Interaction, member: discord.Member, reason: str | None = None):
    logger.info("/untimeout_member invoked by %s targeting %s", f"{interaction.user} (id: {interaction.user.id})", member)
    if not await ensure_interaction_command_access(interaction, "untimeout_member"):
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, interaction.guild.me)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "untimeout_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    timed_out_until = member.timed_out_until
    if timed_out_until is None or timed_out_until <= discord.utils.utcnow():
        await interaction.response.send_message("ℹ️ That member is not currently timed out.", ephemeral=True)
        return

    action_reason = (reason or "").strip() or f"Timeout removed by {interaction.user} via bot"
    try:
        await member.timeout(None, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to remove timeout for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "untimeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Moderate Members` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't remove timeout from that member. Check role hierarchy and `Moderate Members` permission.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to remove timeout for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "untimeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while removing timeout.",
        )
        await interaction.response.send_message("❌ Failed to remove timeout. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "untimeout_member",
        target=member,
        reason=action_reason,
        details="Timeout removed successfully.",
    )
    await interaction.response.send_message(f"✅ Removed timeout for **{member}**.", ephemeral=True)


@bot.command(name="untimeoutmember")
async def untimeout_member_prefix(ctx: commands.Context, member: discord.Member, *, reason: str = ""):
    logger.info("!untimeoutmember invoked by %s targeting %s", f"{ctx.author} (id: {ctx.author.id})", member)
    if not await ensure_prefix_command_access(ctx, "untimeout_member"):
        return

    can_moderate, error_message = validate_moderation_target(ctx.author, member, ctx.guild.me)
    if not can_moderate:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "untimeout_member",
            member,
            reason.strip() or None,
            outcome="blocked",
            details=error_message,
        )
        await ctx.send(error_message)
        return

    timed_out_until = member.timed_out_until
    if timed_out_until is None or timed_out_until <= discord.utils.utcnow():
        await ctx.send("ℹ️ That member is not currently timed out.")
        return

    action_reason = reason.strip() or f"Timeout removed by {ctx.author} via bot"
    try:
        await member.timeout(None, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to remove timeout for member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "untimeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Moderate Members` permission or role hierarchy block.",
        )
        await ctx.send("❌ I can't remove timeout from that member. Check role hierarchy and `Moderate Members` permission.")
        return
    except discord.HTTPException:
        logger.exception("Failed to remove timeout for member %s", member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "untimeout_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while removing timeout.",
        )
        await ctx.send("❌ Failed to remove timeout. Try again.")
        return

    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "untimeout_member",
        target=member,
        reason=action_reason,
        details="Timeout removed successfully.",
    )
    await ctx.send(f"✅ Removed timeout for **{member}**.")


@tree.command(
    name="add_role_member",
    description="Assign a role to a member",
)
@app_commands.describe(member="Member to update", role="Role to add", reason="Reason for role assignment")
async def add_role_member_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    role: discord.Role,
    reason: str | None = None,
):
    logger.info(
        "/add_role_member invoked by %s target=%s role=%s",
        f"{interaction.user} (id: {interaction.user.id})",
        member,
        role,
    )
    if not await ensure_interaction_command_access(interaction, "add_role_member"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = interaction.guild.me or (interaction.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.manage_roles:
        await interaction.response.send_message(
            "❌ I need the `Manage Roles` permission to manage member roles.",
            ephemeral=True,
        )
        return

    can_moderate, member_error = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "add_role_member",
            target=member,
            reason=reason,
            outcome="blocked",
            details=member_error,
        )
        await interaction.response.send_message(member_error, ephemeral=True)
        return

    can_manage_role, role_error = validate_manageable_role(interaction.user, role, bot_member)
    if not can_manage_role:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "add_role_member",
            target=member,
            reason=reason,
            outcome="blocked",
            details=role_error,
        )
        await interaction.response.send_message(role_error, ephemeral=True)
        return

    if role in member.roles:
        await interaction.response.send_message(
            f"ℹ️ {member.mention} already has {role.mention}.",
            ephemeral=True,
        )
        return

    action_reason = (reason or "").strip() or f"Role assigned by {interaction.user} via bot"
    try:
        await member.add_roles(role, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to add role %s to member %s", role, member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "add_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't assign that role. Check `Manage Roles` permission and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to add role %s to member %s", role, member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "add_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Discord API error while assigning role.",
        )
        await interaction.response.send_message("❌ Failed to assign role. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "add_role_member",
        target=member,
        reason=action_reason,
        details=f"Assigned role {role.mention} (`{role.id}`).",
    )
    await interaction.response.send_message(
        f"✅ Assigned {role.mention} to {member.mention}.",
        ephemeral=True,
    )


@bot.command(name="addrolemember")
async def add_role_member_prefix(
    ctx: commands.Context,
    member: discord.Member,
    role: discord.Role,
    *,
    reason: str = "",
):
    logger.info("!addrolemember invoked by %s target=%s role=%s", f"{ctx.author} (id: {ctx.author.id})", member, role)
    if not await ensure_prefix_command_access(ctx, "add_role_member"):
        return
    if ctx.guild is None:
        await ctx.send("❌ This command can only be used in a server.")
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = ctx.guild.me or (ctx.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await ctx.send("❌ Could not resolve bot member in this guild.")
        return
    if not bot_member.guild_permissions.manage_roles:
        await ctx.send("❌ I need the `Manage Roles` permission to manage member roles.")
        return

    can_moderate, member_error = validate_moderation_target(ctx.author, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "add_role_member",
            target=member,
            reason=reason.strip() or None,
            outcome="blocked",
            details=member_error,
        )
        await ctx.send(member_error)
        return

    can_manage_role, role_error = validate_manageable_role(ctx.author, role, bot_member)
    if not can_manage_role:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "add_role_member",
            target=member,
            reason=reason.strip() or None,
            outcome="blocked",
            details=role_error,
        )
        await ctx.send(role_error)
        return

    if role in member.roles:
        await ctx.send(f"ℹ️ {member} already has {role}.")
        return

    action_reason = reason.strip() or f"Role assigned by {ctx.author} via bot"
    try:
        await member.add_roles(role, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to add role %s to member %s", role, member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "add_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        await ctx.send("❌ I can't assign that role. Check `Manage Roles` permission and role hierarchy.")
        return
    except discord.HTTPException:
        logger.exception("Failed to add role %s to member %s", role, member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "add_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Discord API error while assigning role.",
        )
        await ctx.send("❌ Failed to assign role. Try again.")
        return

    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "add_role_member",
        target=member,
        reason=action_reason,
        details=f"Assigned role {role.mention} (`{role.id}`).",
    )
    await ctx.send(f"✅ Assigned {role.mention} to {member.mention}.")


@tree.command(
    name="remove_role_member",
    description="Remove a role from a member",
)
@app_commands.describe(member="Member to update", role="Role to remove", reason="Reason for role removal")
async def remove_role_member_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    role: discord.Role,
    reason: str | None = None,
):
    logger.info(
        "/remove_role_member invoked by %s target=%s role=%s",
        f"{interaction.user} (id: {interaction.user.id})",
        member,
        role,
    )
    if not await ensure_interaction_command_access(interaction, "remove_role_member"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = interaction.guild.me or (interaction.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.manage_roles:
        await interaction.response.send_message(
            "❌ I need the `Manage Roles` permission to manage member roles.",
            ephemeral=True,
        )
        return

    can_moderate, member_error = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "remove_role_member",
            target=member,
            reason=reason,
            outcome="blocked",
            details=member_error,
        )
        await interaction.response.send_message(member_error, ephemeral=True)
        return

    can_manage_role, role_error = validate_manageable_role(interaction.user, role, bot_member)
    if not can_manage_role:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "remove_role_member",
            target=member,
            reason=reason,
            outcome="blocked",
            details=role_error,
        )
        await interaction.response.send_message(role_error, ephemeral=True)
        return

    if role not in member.roles:
        await interaction.response.send_message(
            f"ℹ️ {member.mention} does not currently have {role.mention}.",
            ephemeral=True,
        )
        return

    action_reason = (reason or "").strip() or f"Role removed by {interaction.user} via bot"
    try:
        await member.remove_roles(role, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to remove role %s from member %s", role, member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "remove_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't remove that role. Check `Manage Roles` permission and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to remove role %s from member %s", role, member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "remove_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Discord API error while removing role.",
        )
        await interaction.response.send_message("❌ Failed to remove role. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "remove_role_member",
        target=member,
        reason=action_reason,
        details=f"Removed role {role.mention} (`{role.id}`).",
    )
    await interaction.response.send_message(
        f"✅ Removed {role.mention} from {member.mention}.",
        ephemeral=True,
    )


@bot.command(name="removerolemember")
async def remove_role_member_prefix(
    ctx: commands.Context,
    member: discord.Member,
    role: discord.Role,
    *,
    reason: str = "",
):
    logger.info("!removerolemember invoked by %s target=%s role=%s", f"{ctx.author} (id: {ctx.author.id})", member, role)
    if not await ensure_prefix_command_access(ctx, "remove_role_member"):
        return
    if ctx.guild is None:
        await ctx.send("❌ This command can only be used in a server.")
        return

    bot_user_id = bot.user.id if bot.user else None
    bot_member = ctx.guild.me or (ctx.guild.get_member(bot_user_id) if bot_user_id else None)
    if bot_member is None:
        await ctx.send("❌ Could not resolve bot member in this guild.")
        return
    if not bot_member.guild_permissions.manage_roles:
        await ctx.send("❌ I need the `Manage Roles` permission to manage member roles.")
        return

    can_moderate, member_error = validate_moderation_target(ctx.author, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "remove_role_member",
            target=member,
            reason=reason.strip() or None,
            outcome="blocked",
            details=member_error,
        )
        await ctx.send(member_error)
        return

    can_manage_role, role_error = validate_manageable_role(ctx.author, role, bot_member)
    if not can_manage_role:
        await send_moderation_log(
            ctx.guild,
            ctx.author,
            "remove_role_member",
            target=member,
            reason=reason.strip() or None,
            outcome="blocked",
            details=role_error,
        )
        await ctx.send(role_error)
        return

    if role not in member.roles:
        await ctx.send(f"ℹ️ {member} does not currently have {role}.")
        return

    action_reason = reason.strip() or f"Role removed by {ctx.author} via bot"
    try:
        await member.remove_roles(role, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to remove role %s from member %s", role, member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "remove_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Manage Roles` permission or role hierarchy block.",
        )
        await ctx.send("❌ I can't remove that role. Check `Manage Roles` permission and role hierarchy.")
        return
    except discord.HTTPException:
        logger.exception("Failed to remove role %s from member %s", role, member)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "remove_role_member",
            target=member,
            reason=action_reason,
            outcome="failed",
            details="Discord API error while removing role.",
        )
        await ctx.send("❌ Failed to remove role. Try again.")
        return

    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "remove_role_member",
        target=member,
        reason=action_reason,
        details=f"Removed role {role.mention} (`{role.id}`).",
    )
    await ctx.send(f"✅ Removed {role.mention} from {member.mention}.")


@tree.command(
    name="set_member_nickname",
    description="Set another member's server nickname",
)
@app_commands.describe(member="Member to update", nickname="New server nickname", reason="Reason for nickname change")
async def set_member_nickname_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    nickname: str,
    reason: str | None = None,
):
    logger.info("/set_member_nickname invoked by %s targeting %s", f"{interaction.user} (id: {interaction.user.id})", member)
    if not await ensure_interaction_command_access(interaction, "set_member_nickname"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_member = interaction.guild.me
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.manage_nicknames:
        await interaction.response.send_message(
            "❌ I need the `Manage Nicknames` permission to manage member nicknames.",
            ephemeral=True,
        )
        return

    normalized_nickname = str(nickname or "").strip()
    if not normalized_nickname:
        await interaction.response.send_message("❌ Nickname cannot be blank.", ephemeral=True)
        return
    if len(normalized_nickname) > 32:
        await interaction.response.send_message("❌ Nickname must be 32 characters or fewer.", ephemeral=True)
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "set_member_nickname",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    if member.nick == normalized_nickname:
        await interaction.response.send_message("ℹ️ That member already has that nickname.", ephemeral=True)
        return

    action_reason = (reason or "").strip() or f"Nickname updated by {interaction.user} via bot"
    try:
        await member.edit(nick=normalized_nickname, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to update nickname for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "set_member_nickname",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Manage Nicknames` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't update that nickname. Check `Manage Nicknames` and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to update nickname for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "set_member_nickname",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while updating nickname.",
        )
        await interaction.response.send_message("❌ Failed to update that nickname. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "set_member_nickname",
        target=member,
        reason=action_reason,
        details=f"Set server nickname to `{normalized_nickname}`.",
    )
    await interaction.response.send_message(
        f"✅ Updated {member.mention}'s nickname to `{normalized_nickname}`.",
        ephemeral=True,
    )


@tree.command(
    name="clear_member_nickname",
    description="Clear another member's server nickname",
)
@app_commands.describe(member="Member to update", reason="Reason for clearing the nickname")
async def clear_member_nickname_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    reason: str | None = None,
):
    logger.info("/clear_member_nickname invoked by %s targeting %s", f"{interaction.user} (id: {interaction.user.id})", member)
    if not await ensure_interaction_command_access(interaction, "clear_member_nickname"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_member = interaction.guild.me
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.manage_nicknames:
        await interaction.response.send_message(
            "❌ I need the `Manage Nicknames` permission to manage member nicknames.",
            ephemeral=True,
        )
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "clear_member_nickname",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    if member.nick is None:
        await interaction.response.send_message("ℹ️ That member does not currently have a server nickname.", ephemeral=True)
        return

    action_reason = (reason or "").strip() or f"Nickname cleared by {interaction.user} via bot"
    try:
        await member.edit(nick=None, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to clear nickname for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "clear_member_nickname",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Manage Nicknames` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't clear that nickname. Check `Manage Nicknames` and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to clear nickname for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "clear_member_nickname",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while clearing nickname.",
        )
        await interaction.response.send_message("❌ Failed to clear that nickname. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "clear_member_nickname",
        target=member,
        reason=action_reason,
        details="Cleared server nickname.",
    )
    await interaction.response.send_message(
        f"✅ Cleared {member.mention}'s server nickname.",
        ephemeral=True,
    )


@tree.command(
    name="voice_mute_member",
    description="Mute or unmute a member in voice chat",
)
@app_commands.describe(member="Member to update", mute="Whether to server mute the member", reason="Reason for the voice mute change")
async def voice_mute_member_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    mute: bool,
    reason: str | None = None,
):
    logger.info("/voice_mute_member invoked by %s targeting %s mute=%s", f"{interaction.user} (id: {interaction.user.id})", member, mute)
    if not await ensure_interaction_command_access(interaction, "voice_mute_member"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_member = interaction.guild.me
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.mute_members:
        await interaction.response.send_message(
            "❌ I need the `Mute Members` permission to manage voice mute state.",
            ephemeral=True,
        )
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "voice_mute_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    voice_state = member.voice
    if voice_state is None or voice_state.channel is None:
        await interaction.response.send_message("❌ That member is not currently in a voice channel.", ephemeral=True)
        return
    if bool(voice_state.mute) == bool(mute):
        await interaction.response.send_message(
            f"ℹ️ That member is already {'muted' if mute else 'unmuted'} in voice chat.",
            ephemeral=True,
        )
        return

    action_reason = (reason or "").strip() or f"Voice mute updated by {interaction.user} via bot"
    try:
        await member.edit(mute=mute, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to update voice mute for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_mute_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Mute Members` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't change that voice mute state. Check `Mute Members` and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to update voice mute for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_mute_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while changing voice mute state.",
        )
        await interaction.response.send_message("❌ Failed to change voice mute state. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "voice_mute_member",
        target=member,
        reason=action_reason,
        details=f"{'Muted' if mute else 'Unmuted'} in voice channel {voice_state.channel.mention}.",
    )
    await interaction.response.send_message(
        f"✅ {'Muted' if mute else 'Unmuted'} {member.mention} in voice chat.",
        ephemeral=True,
    )


@tree.command(
    name="voice_deafen_member",
    description="Deafen or undeafen a member in voice chat",
)
@app_commands.describe(member="Member to update", deafen="Whether to server deafen the member", reason="Reason for the voice deafen change")
async def voice_deafen_member_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    deafen: bool,
    reason: str | None = None,
):
    logger.info("/voice_deafen_member invoked by %s targeting %s deafen=%s", f"{interaction.user} (id: {interaction.user.id})", member, deafen)
    if not await ensure_interaction_command_access(interaction, "voice_deafen_member"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_member = interaction.guild.me
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.deafen_members:
        await interaction.response.send_message(
            "❌ I need the `Deafen Members` permission to manage voice deafen state.",
            ephemeral=True,
        )
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "voice_deafen_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    voice_state = member.voice
    if voice_state is None or voice_state.channel is None:
        await interaction.response.send_message("❌ That member is not currently in a voice channel.", ephemeral=True)
        return
    if bool(voice_state.deaf) == bool(deafen):
        await interaction.response.send_message(
            f"ℹ️ That member is already {'deafened' if deafen else 'undeafened'} in voice chat.",
            ephemeral=True,
        )
        return

    action_reason = (reason or "").strip() or f"Voice deafen updated by {interaction.user} via bot"
    try:
        await member.edit(deafen=deafen, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to update voice deafen for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_deafen_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Deafen Members` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't change that voice deafen state. Check `Deafen Members` and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to update voice deafen for member %s", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_deafen_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while changing voice deafen state.",
        )
        await interaction.response.send_message("❌ Failed to change voice deafen state. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "voice_deafen_member",
        target=member,
        reason=action_reason,
        details=f"{'Deafened' if deafen else 'Undeafened'} in voice channel {voice_state.channel.mention}.",
    )
    await interaction.response.send_message(
        f"✅ {'Deafened' if deafen else 'Undeafened'} {member.mention} in voice chat.",
        ephemeral=True,
    )


@tree.command(
    name="voice_disconnect_member",
    description="Disconnect a member from voice chat",
)
@app_commands.describe(member="Member to disconnect", reason="Reason for disconnecting from voice chat")
async def voice_disconnect_member_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    reason: str | None = None,
):
    logger.info("/voice_disconnect_member invoked by %s targeting %s", f"{interaction.user} (id: {interaction.user.id})", member)
    if not await ensure_interaction_command_access(interaction, "voice_disconnect_member"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_member = interaction.guild.me
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.move_members:
        await interaction.response.send_message(
            "❌ I need the `Move Members` permission to disconnect members from voice chat.",
            ephemeral=True,
        )
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "voice_disconnect_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    voice_state = member.voice
    if voice_state is None or voice_state.channel is None:
        await interaction.response.send_message("❌ That member is not currently in a voice channel.", ephemeral=True)
        return

    source_channel = voice_state.channel
    action_reason = (reason or "").strip() or f"Disconnected from voice by {interaction.user} via bot"
    try:
        await member.move_to(None, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to disconnect member %s from voice", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_disconnect_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Move Members` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't disconnect that member from voice. Check `Move Members` and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to disconnect member %s from voice", member)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_disconnect_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while disconnecting member from voice.",
        )
        await interaction.response.send_message("❌ Failed to disconnect that member. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "voice_disconnect_member",
        target=member,
        reason=action_reason,
        details=f"Disconnected from voice channel {source_channel.mention}.",
    )
    await interaction.response.send_message(
        f"✅ Disconnected {member.mention} from voice chat.",
        ephemeral=True,
    )


@tree.command(
    name="voice_move_member",
    description="Move a member to another voice channel",
)
@app_commands.describe(member="Member to move", channel="Destination voice channel", reason="Reason for moving the member")
async def voice_move_member_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    channel: discord.VoiceChannel,
    reason: str | None = None,
):
    logger.info("/voice_move_member invoked by %s targeting %s channel=%s", f"{interaction.user} (id: {interaction.user.id})", member, channel)
    if not await ensure_interaction_command_access(interaction, "voice_move_member"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    bot_member = interaction.guild.me
    if bot_member is None:
        await interaction.response.send_message("❌ Could not resolve bot member in this guild.", ephemeral=True)
        return
    if not bot_member.guild_permissions.move_members:
        await interaction.response.send_message(
            "❌ I need the `Move Members` permission to move members between voice channels.",
            ephemeral=True,
        )
        return
    if channel.guild.id != interaction.guild.id:
        await interaction.response.send_message("❌ Destination voice channel must be in this server.", ephemeral=True)
        return

    can_moderate, error_message = validate_moderation_target(interaction.user, member, bot_member)
    if not can_moderate:
        await send_moderation_log(
            interaction.guild,
            interaction.user,
            "voice_move_member",
            member,
            reason,
            outcome="blocked",
            details=error_message,
        )
        await interaction.response.send_message(error_message, ephemeral=True)
        return

    voice_state = member.voice
    if voice_state is None or voice_state.channel is None:
        await interaction.response.send_message("❌ That member is not currently in a voice channel.", ephemeral=True)
        return
    if voice_state.channel.id == channel.id:
        await interaction.response.send_message("ℹ️ That member is already in that voice channel.", ephemeral=True)
        return

    source_channel = voice_state.channel
    action_reason = (reason or "").strip() or f"Moved in voice by {interaction.user} via bot"
    try:
        await member.move_to(channel, reason=action_reason)
    except discord.Forbidden:
        logger.exception("Missing permission to move member %s to voice channel %s", member, channel)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_move_member",
            member,
            action_reason,
            outcome="failed",
            details="Bot missing `Move Members` permission or role hierarchy block.",
        )
        await interaction.response.send_message(
            "❌ I can't move that member. Check `Move Members` and role hierarchy.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to move member %s to voice channel %s", member, channel)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "voice_move_member",
            member,
            action_reason,
            outcome="failed",
            details="Discord API error while moving member between voice channels.",
        )
        await interaction.response.send_message("❌ Failed to move that member. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "voice_move_member",
        target=member,
        reason=action_reason,
        details=f"Moved from {source_channel.mention} to {channel.mention}.",
    )
    await interaction.response.send_message(
        f"✅ Moved {member.mention} to {channel.mention}.",
        ephemeral=True,
    )


@tree.command(
    name="unban_member",
    description="Unban a user by ID",
)
@app_commands.describe(user_id="User ID to unban", reason="Reason for unban")
async def unban_member_slash(interaction: discord.Interaction, user_id: str, reason: str | None = None):
    logger.info("/unban_member invoked by %s target=%s", f"{interaction.user} (id: {interaction.user.id})", user_id)
    if not await ensure_interaction_command_access(interaction, "unban_member"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return

    target_user_id = parse_user_id_input(user_id)
    if target_user_id is None:
        await interaction.response.send_message("❌ Invalid user ID.", ephemeral=True)
        return

    action_reason = (reason or "").strip() or f"Unbanned by {interaction.user} via bot"
    try:
        await interaction.guild.unban(discord.Object(id=target_user_id), reason=action_reason)
    except discord.NotFound:
        await interaction.response.send_message(
            f"❌ User `{target_user_id}` is not currently banned.",
            ephemeral=True,
        )
        return
    except discord.Forbidden:
        logger.exception("Missing permission to unban user %s", target_user_id)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "unban_member",
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Ban Members` permission.",
        )
        await interaction.response.send_message(
            "❌ I can't unban users. Check `Ban Members` permission.",
            ephemeral=True,
        )
        return
    except discord.HTTPException:
        logger.exception("Failed to unban user %s", target_user_id)
        await send_moderation_log(
            interaction.guild,
            f"{interaction.user} (id: {interaction.user.id})",
            "unban_member",
            reason=action_reason,
            outcome="failed",
            details=f"Discord API error while unbanning user `{target_user_id}`.",
        )
        await interaction.response.send_message("❌ Failed to unban that user. Try again.", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "unban_member",
        reason=action_reason,
        details=f"Unbanned user ID `{target_user_id}`.",
    )
    await interaction.response.send_message(f"✅ Unbanned user ID `{target_user_id}`.", ephemeral=True)


@bot.command(name="unbanmember")
async def unban_member_prefix(ctx: commands.Context, user_id: str, *, reason: str = ""):
    logger.info("!unbanmember invoked by %s target=%s", f"{ctx.author} (id: {ctx.author.id})", user_id)
    if not await ensure_prefix_command_access(ctx, "unban_member"):
        return
    if ctx.guild is None:
        await ctx.send("❌ This command can only be used in a server.")
        return

    target_user_id = parse_user_id_input(user_id)
    if target_user_id is None:
        await ctx.send("❌ Invalid user ID.")
        return

    action_reason = reason.strip() or f"Unbanned by {ctx.author} via bot"
    try:
        await ctx.guild.unban(discord.Object(id=target_user_id), reason=action_reason)
    except discord.NotFound:
        await ctx.send(f"❌ User `{target_user_id}` is not currently banned.")
        return
    except discord.Forbidden:
        logger.exception("Missing permission to unban user %s", target_user_id)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "unban_member",
            reason=action_reason,
            outcome="failed",
            details="Bot missing `Ban Members` permission.",
        )
        await ctx.send("❌ I can't unban users. Check `Ban Members` permission.")
        return
    except discord.HTTPException:
        logger.exception("Failed to unban user %s", target_user_id)
        await send_moderation_log(
            ctx.guild,
            f"{ctx.author} (id: {ctx.author.id})",
            "unban_member",
            reason=action_reason,
            outcome="failed",
            details=f"Discord API error while unbanning user `{target_user_id}`.",
        )
        await ctx.send("❌ Failed to unban that user. Try again.")
        return

    await send_moderation_log(
        ctx.guild,
        ctx.author,
        "unban_member",
        reason=action_reason,
        details=f"Unbanned user ID `{target_user_id}`.",
    )
    await ctx.send(f"✅ Unbanned user ID `{target_user_id}`.")


@tree.command(
    name="ping",
    description="Check if the bot is online.",
)
async def ping_slash(interaction: discord.Interaction):
    logger.info("/ping invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "ping"):
        return
    await interaction.response.send_message(
        "WickedYoda's Little Helper is online.",
        ephemeral=COMMAND_RESPONSES_EPHEMERAL,
    )
    await log_interaction(interaction, action="ping", success=True)


@tree.command(
    name="sayhi",
    description="Introduce the bot in the channel.",
)
async def sayhi_slash(interaction: discord.Interaction):
    logger.info("/sayhi invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "sayhi"):
        return
    intro = (
        f"Hi everyone, I am the {BOT_PUBLIC_NAME}.\n"
        "I can help with moderation, search, feeds, role access, and utility actions.\n"
        "Use `/help` for bot command help and wiki links."
    )
    await interaction.response.send_message(
        intro,
        ephemeral=COMMAND_RESPONSES_EPHEMERAL,
    )
    await log_interaction(interaction, action="sayhi", success=True)


@tree.command(
    name="happy",
    description="Post a random puppy picture.",
)
@app_commands.checks.cooldown(1, 5.0)
async def happy_slash(interaction: discord.Interaction):
    logger.info("/happy invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "happy"):
        return
    await interaction.response.defer(ephemeral=COMMAND_RESPONSES_EPHEMERAL)
    try:
        image_url = await asyncio.to_thread(fetch_random_puppy_image_url)
        embed = discord.Embed(
            title="Puppy Time",
            description="Here is a random puppy picture.",
            color=discord.Color.green(),
        )
        embed.set_image(url=image_url)
        await interaction.followup.send(
            embed=embed,
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="happy",
            reason=truncate_log_text(image_url),
            success=True,
        )
    except RuntimeError as exc:
        await interaction.followup.send(
            f"Failed to fetch puppy picture: {exc}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="happy",
            reason=truncate_log_text(str(exc)),
            success=False,
        )


@tree.command(
    name="coin_flip",
    description="Flip a coin.",
)
async def coin_flip_slash(interaction: discord.Interaction):
    logger.info("/coin_flip invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "coin_flip"):
        return
    result = "Heads" if secrets.randbelow(2) == 0 else "Tails"
    await interaction.response.send_message(
        f"Coin flip result: **{result}**",
        ephemeral=COMMAND_RESPONSES_EPHEMERAL,
    )
    await log_interaction(interaction, action="coin_flip", reason=result, success=True)


@tree.command(
    name="eight_ball",
    description="Ask the magic 8-ball a question.",
)
@app_commands.describe(question="Question for the 8-ball")
async def eight_ball_slash(interaction: discord.Interaction, question: str):
    logger.info("/eight_ball invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "eight_ball"):
        return
    normalized_question = str(question or "").strip()
    if not normalized_question:
        await interaction.response.send_message("❌ Ask a question first.", ephemeral=True)
        return
    responses = (
        "It is certain.",
        "Without a doubt.",
        "You may rely on it.",
        "Yes, definitely.",
        "Signs point to yes.",
        "Reply hazy, try again.",
        "Ask again later.",
        "Cannot predict now.",
        "Don't count on it.",
        "My reply is no.",
        "Very doubtful.",
        "Outlook not so good.",
    )
    answer = secrets.choice(responses)
    await interaction.response.send_message(
        f"🎱 Question: {normalized_question}\nAnswer: **{answer}**",
        ephemeral=COMMAND_RESPONSES_EPHEMERAL,
    )
    await log_interaction(
        interaction,
        action="eight_ball",
        reason=truncate_log_text(f"{normalized_question} -> {answer}"),
        success=True,
    )


@tree.command(
    name="meme",
    description="Post a random meme.",
)
@app_commands.checks.cooldown(1, 5.0)
async def meme_slash(interaction: discord.Interaction):
    logger.info("/meme invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "meme"):
        return
    await interaction.response.defer(ephemeral=COMMAND_RESPONSES_EPHEMERAL)
    try:
        payload = await asyncio.to_thread(fetch_random_meme_payload)
        embed = discord.Embed(
            title=payload["title"],
            description=(f"From r/{payload['subreddit']}" if payload.get("subreddit") else "Random meme"),
            color=discord.Color.orange(),
            url=(payload.get("post_url") or None),
        )
        embed.set_image(url=payload["image_url"])
        await interaction.followup.send(
            embed=embed,
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="meme",
            reason=truncate_log_text(payload["image_url"]),
            success=True,
        )
    except RuntimeError as exc:
        await interaction.followup.send(
            f"Failed to fetch meme: {exc}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="meme",
            reason=truncate_log_text(str(exc)),
            success=False,
        )


@tree.command(
    name="dad_joke",
    description="Post a dad joke.",
)
@app_commands.checks.cooldown(1, 5.0)
async def dad_joke_slash(interaction: discord.Interaction):
    logger.info("/dad_joke invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "dad_joke"):
        return
    await interaction.response.defer(ephemeral=COMMAND_RESPONSES_EPHEMERAL)
    try:
        joke = await asyncio.to_thread(fetch_dad_joke_text)
        await interaction.followup.send(
            joke,
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="dad_joke",
            reason=truncate_log_text(joke),
            success=True,
        )
    except RuntimeError as exc:
        await interaction.followup.send(
            f"Failed to fetch dad joke: {exc}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="dad_joke",
            reason=truncate_log_text(str(exc)),
            success=False,
        )


@tree.command(
    name="shorten",
    description="Create a short URL.",
)
@app_commands.describe(url="URL to shorten using the configured shortener")
@app_commands.checks.cooldown(1, 5.0)
async def shorten_slash(interaction: discord.Interaction, url: str):
    logger.info("/shorten invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "shorten"):
        return
    if not SHORTENER_ENABLED:
        await reply_with_default_visibility(interaction, "Shortener integration is disabled.")
        await log_interaction(
            interaction,
            action="shorten",
            reason="shortener disabled",
            success=False,
        )
        return
    try:
        normalized_url = normalize_target_url(url)
    except ValueError as exc:
        await reply_with_default_visibility(interaction, str(exc))
        await log_interaction(
            interaction,
            action="shorten",
            reason=str(exc),
            success=False,
        )
        return
    await interaction.response.defer(ephemeral=COMMAND_RESPONSES_EPHEMERAL)
    try:
        _, short_url = await asyncio.to_thread(create_short_url, normalized_url)
        await interaction.followup.send(
            f"Short URL: {short_url}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="shorten",
            reason=truncate_log_text(f"{normalized_url} -> {short_url}"),
            success=True,
        )
    except RuntimeError as exc:
        await interaction.followup.send(
            f"Failed to shorten URL: {exc}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="shorten",
            reason=truncate_log_text(str(exc)),
            success=False,
        )


@tree.command(
    name="expand",
    description="Expand a short code or short URL.",
)
@app_commands.describe(value="Short code or full short URL")
@app_commands.checks.cooldown(1, 5.0)
async def expand_slash(interaction: discord.Interaction, value: str):
    logger.info("/expand invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "expand"):
        return
    if not SHORTENER_ENABLED:
        await reply_with_default_visibility(interaction, "Shortener integration is disabled.")
        await log_interaction(
            interaction,
            action="expand",
            reason="shortener disabled",
            success=False,
        )
        return
    try:
        short_url = normalize_short_reference(value)
    except ValueError as exc:
        await reply_with_default_visibility(interaction, str(exc))
        await log_interaction(
            interaction,
            action="expand",
            reason=str(exc),
            success=False,
        )
        return
    await interaction.response.defer(ephemeral=COMMAND_RESPONSES_EPHEMERAL)
    try:
        resolved_url = await asyncio.to_thread(expand_short_url, short_url)
        await interaction.followup.send(
            f"Expanded URL: {resolved_url}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="expand",
            reason=truncate_log_text(f"{short_url} -> {resolved_url}"),
            success=True,
        )
    except RuntimeError as exc:
        await interaction.followup.send(
            f"Failed to expand URL: {exc}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="expand",
            reason=truncate_log_text(str(exc)),
            success=False,
        )


@tree.command(
    name="uptime",
    description="Show current uptime monitor status.",
)
@app_commands.checks.cooldown(1, 5.0)
async def uptime_slash(interaction: discord.Interaction):
    logger.info("/uptime invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "uptime"):
        return
    if not UPTIME_STATUS_ENABLED:
        await reply_with_default_visibility(interaction, "Uptime status integration is disabled.")
        await log_interaction(
            interaction,
            action="uptime",
            reason="uptime integration disabled",
            success=False,
        )
        return
    await interaction.response.defer(ephemeral=COMMAND_RESPONSES_EPHEMERAL)
    try:
        snapshot = await asyncio.to_thread(fetch_uptime_snapshot)
        summary = format_uptime_summary(snapshot)
        await interaction.followup.send(
            summary,
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        counts = snapshot.get("counts", {})
        await log_interaction(
            interaction,
            action="uptime",
            reason=truncate_log_text(f"up={counts.get('up', 0)} down={counts.get('down', 0)} pending={counts.get('pending', 0)}"),
            success=True,
        )
    except RuntimeError as exc:
        await interaction.followup.send(
            f"Failed to fetch uptime status: {exc}",
            ephemeral=COMMAND_RESPONSES_EPHEMERAL,
        )
        await log_interaction(
            interaction,
            action="uptime",
            reason=truncate_log_text(str(exc)),
            success=False,
        )


@tree.command(
    name="stats",
    description="Show your private member activity stats.",
)
async def stats_slash(interaction: discord.Interaction):
    logger.info("/stats invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "stats"):
        return
    if interaction.guild is None:
        await interaction.response.send_message(
            "❌ This command can only be used in a server.",
            ephemeral=True,
        )
        return
    snapshot = get_member_activity_snapshot(interaction.guild.id, interaction.user.id)
    windows = snapshot.get("windows", []) if isinstance(snapshot, dict) else []
    if not windows:
        await interaction.response.send_message(
            "📊 No member activity has been recorded for you in this server yet.",
            ephemeral=True,
        )
        await log_interaction(
            interaction,
            action="stats",
            reason="no activity",
            success=True,
        )
        return

    display_name = str(snapshot.get("display_name") or interaction.user.display_name or interaction.user.name)
    lines = [
        "📊 **Your Activity Stats**",
        f"Server: **{interaction.guild.name}**",
        f"Member: **{display_name}**",
        "",
    ]
    for index, window in enumerate(windows):
        if index > 0:
            lines.append("")
        lines.append(format_member_activity_window_summary(window))
    message = trim_search_message("\n".join(lines))
    await interaction.response.send_message(message, ephemeral=True)
    await log_interaction(
        interaction,
        action="stats",
        reason=truncate_log_text(f"messages={sum(int(window.get('message_count') or 0) for window in windows)}"),
        success=True,
    )


@tree.command(
    name="help",
    description="Bot command help and wiki links",
)
@app_commands.describe(command="Optional command name like sayhi, submitrole, or ban_member")
async def help_slash(interaction: discord.Interaction, command: str | None = None):
    logger.info("/help invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "help"):
        return
    await interaction.response.send_message(
        build_help_message_for_command(command),
        ephemeral=COMMAND_RESPONSES_EPHEMERAL,
    )


@tree.command(
    name="set_hello_channel",
    description="Admin only: set or disable the hello-only channel.",
)
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
@app_commands.describe(channel="Channel to use for hello-only replies. Leave blank to disable.")
async def set_hello_channel_slash(interaction: discord.Interaction, channel: discord.TextChannel | None = None):
    logger.info("/set_hello_channel invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "set_hello_channel"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return
    save_guild_settings(
        interaction.guild.id,
        {"hi_channel_id": int(channel.id) if channel is not None else 0},
        actor_email=f"discord:{interaction.user.id}",
    )
    if channel is None:
        response_text = "✅ Hello-only channel disabled for this server."
        reason = "disabled"
    else:
        response_text = f"✅ Hello-only channel set to {channel.mention}."
        reason = f"channel={channel.id}"
    await interaction.response.send_message(response_text, ephemeral=True)
    await log_interaction(
        interaction,
        action="set_hello_channel",
        reason=reason,
        success=True,
    )


@tree.command(
    name="set_hello_text",
    description="Admin only: set the hello-only reply text.",
)
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
@app_commands.describe(text="Reply text to append after '<member> says'.")
async def set_hello_text_slash(interaction: discord.Interaction, text: str):
    logger.info("/set_hello_text invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "set_hello_text"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return
    normalized_text = str(text or "").strip()
    if not normalized_text:
        await interaction.response.send_message("❌ Hello reply text cannot be blank.", ephemeral=True)
        return
    if len(normalized_text) > 200:
        await interaction.response.send_message("❌ Hello reply text must be 200 characters or fewer.", ephemeral=True)
        return
    save_guild_settings(
        interaction.guild.id,
        {"hi_channel_text": normalized_text},
        actor_email=f"discord:{interaction.user.id}",
    )
    safe_preview = make_discord_safe_text(clip_text(normalized_text, max_chars=120))
    await interaction.response.send_message(
        f"✅ Hello reply text updated to: `{safe_preview}`",
        ephemeral=True,
    )
    await log_interaction(
        interaction,
        action="set_hello_text",
        reason=f"text={clip_text(normalized_text, max_chars=200)}",
        success=True,
    )


honeypot_group = app_commands.Group(
    name="honeypot",
    description="Manage anti-spam honeypot channels.",
    default_permissions=discord.Permissions(administrator=True),
    guild_only=True,
)


@honeypot_group.command(name="create", description="Create a honeypot in a specific channel.")
@app_commands.describe(
    channel="Channel to act as a spam trap.",
    action="What happens when someone posts in the honeypot.",
    delete_messages="Days of messages to delete for ban/softban actions (0-5).",
    timeout_hours="Timeout duration in hours for timeout actions.",
    role="Role to grant for role honeypots.",
)
@app_commands.choices(
    action=[
        app_commands.Choice(name="Soft ban", value=HONEYPOT_ACTION_SOFTBAN),
        app_commands.Choice(name="Ban", value=HONEYPOT_ACTION_BAN),
        app_commands.Choice(name="Timeout", value=HONEYPOT_ACTION_TIMEOUT),
        app_commands.Choice(name="Grant role", value=HONEYPOT_ACTION_ROLE),
    ]
)
async def honeypot_create_slash(
    interaction: discord.Interaction,
    channel: discord.TextChannel,
    action: str = HONEYPOT_DEFAULT_ACTION,
    delete_messages: app_commands.Range[int, 0, 5] = HONEYPOT_DEFAULT_DELETE_MESSAGE_DAYS,
    timeout_hours: app_commands.Range[int, 1, 672] = HONEYPOT_DEFAULT_TIMEOUT_HOURS,
    role: discord.Role | None = None,
):
    logger.info("/honeypot create invoked by %s for channel %s", f"{interaction.user} (id: {interaction.user.id})", channel.id)
    if not await ensure_interaction_command_access(interaction, "honeypot_create"):
        return
    try:
        entry = save_honeypot_entry(
            interaction.guild.id,
            {
                "channel_id": channel.id,
                "action": action,
                "delete_message_days": delete_messages,
                "timeout_hours": timeout_hours,
                "role_id": role.id if role is not None else 0,
                "enabled": 1,
            },
            actor_email=f"discord:{interaction.user.id}",
        )
    except ValueError as exc:
        await interaction.response.send_message(f"❌ {exc}", ephemeral=True)
        return
    await interaction.response.send_message(
        f"✅ Honeypot created. {format_honeypot_summary(entry)}",
        ephemeral=True,
    )
    await log_interaction(interaction, "honeypot_create", reason=truncate_log_text(format_honeypot_summary(entry)), success=True)


@honeypot_group.command(name="edit", description="Edit an existing honeypot.")
@app_commands.describe(
    channel="Existing honeypot channel.",
    action="Updated action to use.",
    delete_messages="Days of messages to delete for ban/softban actions (0-5).",
    timeout_hours="Timeout duration in hours for timeout actions.",
    role="Role to grant for role honeypots.",
    enabled="Whether the honeypot is active.",
)
@app_commands.choices(
    action=[
        app_commands.Choice(name="Soft ban", value=HONEYPOT_ACTION_SOFTBAN),
        app_commands.Choice(name="Ban", value=HONEYPOT_ACTION_BAN),
        app_commands.Choice(name="Timeout", value=HONEYPOT_ACTION_TIMEOUT),
        app_commands.Choice(name="Grant role", value=HONEYPOT_ACTION_ROLE),
    ]
)
async def honeypot_edit_slash(
    interaction: discord.Interaction,
    channel: discord.TextChannel,
    action: str = HONEYPOT_DEFAULT_ACTION,
    delete_messages: app_commands.Range[int, 0, 5] = HONEYPOT_DEFAULT_DELETE_MESSAGE_DAYS,
    timeout_hours: app_commands.Range[int, 1, 672] = HONEYPOT_DEFAULT_TIMEOUT_HOURS,
    role: discord.Role | None = None,
    enabled: bool = True,
):
    logger.info("/honeypot edit invoked by %s for channel %s", f"{interaction.user} (id: {interaction.user.id})", channel.id)
    if not await ensure_interaction_command_access(interaction, "honeypot_edit"):
        return
    if load_honeypot_entry(interaction.guild.id, channel.id) is None:
        await interaction.response.send_message("❌ No honeypot exists for that channel.", ephemeral=True)
        return
    try:
        entry = save_honeypot_entry(
            interaction.guild.id,
            {
                "channel_id": channel.id,
                "action": action,
                "delete_message_days": delete_messages,
                "timeout_hours": timeout_hours,
                "role_id": role.id if role is not None else 0,
                "enabled": 1 if enabled else 0,
            },
            actor_email=f"discord:{interaction.user.id}",
        )
    except ValueError as exc:
        await interaction.response.send_message(f"❌ {exc}", ephemeral=True)
        return
    await interaction.response.send_message(
        f"✅ Honeypot updated. {format_honeypot_summary(entry)}",
        ephemeral=True,
    )
    await log_interaction(interaction, "honeypot_edit", reason=truncate_log_text(format_honeypot_summary(entry)), success=True)


@honeypot_group.command(name="list", description="List all honeypots in this server.")
async def honeypot_list_slash(interaction: discord.Interaction):
    logger.info("/honeypot list invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_list"):
        return
    entries = load_honeypot_entries(interaction.guild.id)
    if not entries:
        await interaction.response.send_message("ℹ️ No honeypots are configured for this server.", ephemeral=True)
        return
    lines = ["🍯 **Configured Honeypots**", ""]
    for entry in entries:
        lines.append(f"- {format_honeypot_summary(entry)}")
    await interaction.response.send_message(trim_search_message("\n".join(lines)), ephemeral=True)


@honeypot_group.command(name="info", description="Show one honeypot configuration.")
@app_commands.describe(channel="Channel to inspect.")
async def honeypot_info_slash(interaction: discord.Interaction, channel: discord.TextChannel):
    logger.info("/honeypot info invoked by %s for channel %s", f"{interaction.user} (id: {interaction.user.id})", channel.id)
    if not await ensure_interaction_command_access(interaction, "honeypot_info"):
        return
    entry = load_honeypot_entry(interaction.guild.id, channel.id)
    if entry is None:
        await interaction.response.send_message("❌ No honeypot exists for that channel.", ephemeral=True)
        return
    await interaction.response.send_message(f"🍯 {format_honeypot_summary(entry)}", ephemeral=True)


@honeypot_group.command(name="delete", description="Delete a honeypot from a channel.")
@app_commands.describe(channel="Channel whose honeypot should be removed.")
async def honeypot_delete_slash(interaction: discord.Interaction, channel: discord.TextChannel):
    logger.info("/honeypot delete invoked by %s for channel %s", f"{interaction.user} (id: {interaction.user.id})", channel.id)
    if not await ensure_interaction_command_access(interaction, "honeypot_delete"):
        return
    deleted = delete_honeypot_entry(interaction.guild.id, channel.id)
    if deleted <= 0:
        await interaction.response.send_message("❌ No honeypot exists for that channel.", ephemeral=True)
        return
    await interaction.response.send_message(f"✅ Honeypot removed from {channel.mention}.", ephemeral=True)
    await log_interaction(interaction, "honeypot_delete", reason=f"channel={channel.id}", success=True)


@honeypot_group.command(name="delete_all", description="Delete all honeypots in this server.")
@app_commands.describe(confirm="Set to true to confirm deleting every honeypot.")
async def honeypot_delete_all_slash(interaction: discord.Interaction, confirm: bool = False):
    logger.info("/honeypot delete_all invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_delete_all"):
        return
    if not confirm:
        await interaction.response.send_message("❌ Set `confirm` to `true` to delete all honeypots.", ephemeral=True)
        return
    deleted = delete_all_honeypot_entries(interaction.guild.id)
    await interaction.response.send_message(f"✅ Removed {deleted} honeypot(s) from this server.", ephemeral=True)
    await log_interaction(interaction, "honeypot_delete_all", reason=f"deleted={deleted}", success=True)


honeypot_log_group = app_commands.Group(
    name="honeypot_log",
    description="Configure honeypot logging.",
    default_permissions=discord.Permissions(administrator=True),
    guild_only=True,
)


@honeypot_log_group.command(name="set_channel", description="Set the honeypot logging channel.")
@app_commands.describe(channel="Channel to receive honeypot action logs.")
async def honeypot_log_set_channel_slash(interaction: discord.Interaction, channel: discord.TextChannel):
    logger.info("/honeypot_log set_channel invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_log_set_channel"):
        return
    settings = save_honeypot_logging_settings(
        interaction.guild.id,
        channel_id=channel.id,
        actor_email=f"discord:{interaction.user.id}",
    )
    await interaction.response.send_message(
        f"✅ Honeypot logs will be sent to {channel.mention}.",
        ephemeral=True,
    )
    await log_interaction(interaction, "honeypot_log_set_channel", reason=f"channel={settings['channel_id']}", success=True)


@honeypot_log_group.command(name="clear_channel", description="Clear the honeypot logging channel.")
async def honeypot_log_clear_channel_slash(interaction: discord.Interaction):
    logger.info("/honeypot_log clear_channel invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_log_clear_channel"):
        return
    save_honeypot_logging_settings(
        interaction.guild.id,
        channel_id=0,
        actor_email=f"discord:{interaction.user.id}",
    )
    await interaction.response.send_message("✅ Honeypot logging channel cleared.", ephemeral=True)


@honeypot_log_group.command(name="set_role", description="Set the role pinged on honeypot logs.")
@app_commands.describe(role="Role to ping when a honeypot triggers.")
async def honeypot_log_set_role_slash(interaction: discord.Interaction, role: discord.Role):
    logger.info("/honeypot_log set_role invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_log_set_role"):
        return
    save_honeypot_logging_settings(
        interaction.guild.id,
        role_id=role.id,
        actor_email=f"discord:{interaction.user.id}",
    )
    await interaction.response.send_message(f"✅ Honeypot logs will ping {role.mention}.", ephemeral=True)


@honeypot_log_group.command(name="clear_role", description="Clear the role pinged on honeypot logs.")
async def honeypot_log_clear_role_slash(interaction: discord.Interaction):
    logger.info("/honeypot_log clear_role invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_log_clear_role"):
        return
    save_honeypot_logging_settings(
        interaction.guild.id,
        role_id=0,
        actor_email=f"discord:{interaction.user.id}",
    )
    await interaction.response.send_message("✅ Honeypot logging role cleared.", ephemeral=True)


@honeypot_log_group.command(name="show", description="Show the current honeypot logging settings.")
async def honeypot_log_show_slash(interaction: discord.Interaction):
    logger.info("/honeypot_log show invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_log_show"):
        return
    settings = load_honeypot_logging_settings(interaction.guild.id)
    channel_text = f"<#{settings['channel_id']}>" if int(settings["channel_id"]) > 0 else "Disabled"
    role_text = f"<@&{settings['role_id']}>" if int(settings["role_id"]) > 0 else "Disabled"
    await interaction.response.send_message(
        f"🍯 **Honeypot Logging**\n- Channel: {channel_text}\n- Role Ping: {role_text}",
        ephemeral=True,
    )


honeypot_join_guard_group = app_commands.Group(
    name="honeypot_join_guard",
    description="Configure join-time spam screening.",
    default_permissions=discord.Permissions(administrator=True),
    guild_only=True,
)


@honeypot_join_guard_group.command(name="set", description="Configure join-time spam screening.")
@app_commands.describe(
    min_account_age_hours="Accounts newer than this many hours will be handled.",
    action="What happens when the join guard triggers.",
    delete_messages="Days of messages to delete for ban/softban actions (0-5).",
    timeout_hours="Timeout duration in hours for timeout actions.",
    role="Role to grant for role actions.",
)
@app_commands.choices(
    action=[
        app_commands.Choice(name="Soft ban", value=HONEYPOT_ACTION_SOFTBAN),
        app_commands.Choice(name="Ban", value=HONEYPOT_ACTION_BAN),
        app_commands.Choice(name="Timeout", value=HONEYPOT_ACTION_TIMEOUT),
        app_commands.Choice(name="Grant role", value=HONEYPOT_ACTION_ROLE),
    ]
)
async def honeypot_join_guard_set_slash(
    interaction: discord.Interaction,
    min_account_age_hours: app_commands.Range[int, 1, 8760],
    action: str = HONEYPOT_DEFAULT_ACTION,
    delete_messages: app_commands.Range[int, 0, 5] = HONEYPOT_DEFAULT_DELETE_MESSAGE_DAYS,
    timeout_hours: app_commands.Range[int, 1, 672] = HONEYPOT_DEFAULT_TIMEOUT_HOURS,
    role: discord.Role | None = None,
):
    logger.info("/honeypot_join_guard set invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_join_guard_set"):
        return
    try:
        settings = save_honeypot_join_guard_settings(
            interaction.guild.id,
            {
                "enabled": 1,
                "min_account_age_hours": min_account_age_hours,
                "action": action,
                "delete_message_days": delete_messages,
                "timeout_hours": timeout_hours,
                "role_id": role.id if role is not None else 0,
            },
            actor_email=f"discord:{interaction.user.id}",
        )
    except ValueError as exc:
        await interaction.response.send_message(f"❌ {exc}", ephemeral=True)
        return
    await interaction.response.send_message(
        f"✅ Join guard updated. {format_honeypot_join_guard_summary(settings)}",
        ephemeral=True,
    )


@honeypot_join_guard_group.command(name="disable", description="Disable join-time spam screening.")
async def honeypot_join_guard_disable_slash(interaction: discord.Interaction):
    logger.info("/honeypot_join_guard disable invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_join_guard_disable"):
        return
    settings = save_honeypot_join_guard_settings(
        interaction.guild.id,
        {"enabled": 0},
        actor_email=f"discord:{interaction.user.id}",
    )
    await interaction.response.send_message(
        f"✅ Join guard disabled. {format_honeypot_join_guard_summary(settings)}",
        ephemeral=True,
    )


@honeypot_join_guard_group.command(name="show", description="Show join-time spam screening settings.")
async def honeypot_join_guard_show_slash(interaction: discord.Interaction):
    logger.info("/honeypot_join_guard show invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    if not await ensure_interaction_command_access(interaction, "honeypot_join_guard_show"):
        return
    settings = load_honeypot_join_guard_settings(interaction.guild.id)
    await interaction.response.send_message(
        f"🍯 **Join Guard**\n- {format_honeypot_join_guard_summary(settings)}",
        ephemeral=True,
    )


@tree.command(
    name="search_reddit",
    description="Search r/GlInet and return top 5 matching posts",
)
@app_commands.describe(query="Enter search keywords")
@app_commands.checks.cooldown(1, 5.0)
async def search_reddit_slash(interaction: discord.Interaction, query: str):
    logger.info("/search_reddit invoked by %s with query %s", f"{interaction.user} (id: {interaction.user.id})", query)
    if not await ensure_interaction_command_access(interaction, "search_reddit"):
        return
    query = query.strip()
    if not query:
        await interaction.response.send_message("❌ Please provide a search query.", ephemeral=True)
        return
    try:
        await interaction.response.defer(thinking=True)
        message = await asyncio.to_thread(build_reddit_search_message, query)
        await interaction.followup.send(message)
    except Exception:
        logger.exception(
            "search_reddit command failed for user=%s query=%s",
            f"{interaction.user} (id: {interaction.user.id})",
            query,
        )
        if interaction.response.is_done():
            await interaction.followup.send(
                "❌ Failed to fetch Reddit results. Please try again shortly.",
                ephemeral=True,
            )
        else:
            await interaction.response.send_message(
                "❌ Failed to fetch Reddit results. Please try again shortly.",
                ephemeral=True,
            )


@bot.command(name="searchreddit")
@commands.cooldown(1, 5.0, commands.BucketType.user)
async def search_reddit_prefix(ctx: commands.Context, *, query: str):
    logger.info("!searchreddit invoked by %s with query %s", f"{ctx.author} (id: {ctx.author.id})", query)
    if not await ensure_prefix_command_access(ctx, "search_reddit"):
        return
    query = query.strip()
    if not query:
        await ctx.send("❌ Please provide a search query.")
        return
    try:
        await ctx.send("🔍 Searching Reddit...")
        message = await asyncio.to_thread(build_reddit_search_message, query)
        await ctx.send(message)
    except Exception:
        logger.exception("searchreddit command failed for user=%s query=%s", f"{ctx.author} (id: {ctx.author.id})", query)
        await ctx.send("❌ Failed to fetch Reddit results. Please try again shortly.")


@tree.command(
    name="search_forum",
    description="Search the GL.iNet forum only",
)
@app_commands.describe(query="Enter search keywords")
@app_commands.checks.cooldown(1, 5.0)
async def search_forum_slash(interaction: discord.Interaction, query: str):
    logger.info("/search_forum invoked by %s with query %s", f"{interaction.user} (id: {interaction.user.id})", query)
    if not await ensure_interaction_command_access(interaction, "search_forum"):
        return
    query = query.strip()
    if not query:
        await interaction.response.send_message("❌ Please provide a search query.", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    message = await asyncio.to_thread(build_forum_search_message, query, interaction.guild_id)
    await interaction.followup.send(message)


@bot.command(name="searchforum")
@commands.cooldown(1, 5.0, commands.BucketType.user)
async def search_forum_prefix(ctx: commands.Context, *, query: str):
    logger.info("!searchforum invoked by %s with query %s", f"{ctx.author} (id: {ctx.author.id})", query)
    if not await ensure_prefix_command_access(ctx, "search_forum"):
        return
    query = query.strip()
    if not query:
        await ctx.send("❌ Please provide a search query.")
        return
    await ctx.send("🔍 Searching forum...")
    message = await asyncio.to_thread(build_forum_search_message, query, getattr(ctx.guild, "id", None))
    await ctx.send(message)


@tree.command(
    name="search_openwrt_forum",
    description="Search the OpenWrt forum and return top 10 links",
)
@app_commands.describe(query="Enter search keywords")
@app_commands.checks.cooldown(1, 5.0)
async def search_openwrt_forum_slash(interaction: discord.Interaction, query: str):
    logger.info("/search_openwrt_forum invoked by %s with query %s", f"{interaction.user} (id: {interaction.user.id})", query)
    if not await ensure_interaction_command_access(interaction, "search_openwrt_forum"):
        return
    query = query.strip()
    if not query:
        await interaction.response.send_message("❌ Please provide a search query.", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    message = await asyncio.to_thread(build_openwrt_forum_search_message, query)
    await interaction.followup.send(message)


@bot.command(name="searchopenwrtforum")
@commands.cooldown(1, 5.0, commands.BucketType.user)
async def search_openwrt_forum_prefix(ctx: commands.Context, *, query: str):
    logger.info("!searchopenwrtforum invoked by %s with query %s", f"{ctx.author} (id: {ctx.author.id})", query)
    if not await ensure_prefix_command_access(ctx, "search_openwrt_forum"):
        return
    query = query.strip()
    if not query:
        await ctx.send("❌ Please provide a search query.")
        return
    await ctx.send("🔍 Searching OpenWrt forum...")
    message = await asyncio.to_thread(build_openwrt_forum_search_message, query)
    await ctx.send(message)


@tree.command(
    name="search_kvm",
    description="Search KVM docs only",
)
@app_commands.describe(query="Enter search keywords")
@app_commands.checks.cooldown(1, 5.0)
async def search_kvm_slash(interaction: discord.Interaction, query: str):
    logger.info("/search_kvm invoked by %s with query %s", f"{interaction.user} (id: {interaction.user.id})", query)
    if not await ensure_interaction_command_access(interaction, "search_kvm"):
        return
    query = query.strip()
    if not query:
        await interaction.response.send_message("❌ Please provide a search query.", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    message = await asyncio.to_thread(build_docs_site_search_message, query, "kvm")
    await interaction.followup.send(message)


@bot.command(name="searchkvm")
@commands.cooldown(1, 5.0, commands.BucketType.user)
async def search_kvm_prefix(ctx: commands.Context, *, query: str):
    logger.info("!searchkvm invoked by %s with query %s", f"{ctx.author} (id: {ctx.author.id})", query)
    if not await ensure_prefix_command_access(ctx, "search_kvm"):
        return
    query = query.strip()
    if not query:
        await ctx.send("❌ Please provide a search query.")
        return
    await ctx.send("🔍 Searching KVM docs...")
    message = await asyncio.to_thread(build_docs_site_search_message, query, "kvm")
    await ctx.send(message)


@tree.command(
    name="search_iot",
    description="Search IoT docs only",
)
@app_commands.describe(query="Enter search keywords")
@app_commands.checks.cooldown(1, 5.0)
async def search_iot_slash(interaction: discord.Interaction, query: str):
    logger.info("/search_iot invoked by %s with query %s", f"{interaction.user} (id: {interaction.user.id})", query)
    if not await ensure_interaction_command_access(interaction, "search_iot"):
        return
    query = query.strip()
    if not query:
        await interaction.response.send_message("❌ Please provide a search query.", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    message = await asyncio.to_thread(build_docs_site_search_message, query, "iot")
    await interaction.followup.send(message)


@bot.command(name="searchiot")
@commands.cooldown(1, 5.0, commands.BucketType.user)
async def search_iot_prefix(ctx: commands.Context, *, query: str):
    logger.info("!searchiot invoked by %s with query %s", f"{ctx.author} (id: {ctx.author.id})", query)
    if not await ensure_prefix_command_access(ctx, "search_iot"):
        return
    query = query.strip()
    if not query:
        await ctx.send("❌ Please provide a search query.")
        return
    await ctx.send("🔍 Searching IoT docs...")
    message = await asyncio.to_thread(build_docs_site_search_message, query, "iot")
    await ctx.send(message)


@tree.command(
    name="search_router",
    description="Search Router v4 docs only",
)
@app_commands.describe(query="Enter search keywords")
@app_commands.checks.cooldown(1, 5.0)
async def search_router_slash(interaction: discord.Interaction, query: str):
    logger.info("/search_router invoked by %s with query %s", f"{interaction.user} (id: {interaction.user.id})", query)
    if not await ensure_interaction_command_access(interaction, "search_router"):
        return
    query = query.strip()
    if not query:
        await interaction.response.send_message("❌ Please provide a search query.", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    message = await asyncio.to_thread(build_docs_site_search_message, query, "router")
    await interaction.followup.send(message)


@bot.command(name="searchrouter")
@commands.cooldown(1, 5.0, commands.BucketType.user)
async def search_router_prefix(ctx: commands.Context, *, query: str):
    logger.info("!searchrouter invoked by %s with query %s", f"{ctx.author} (id: {ctx.author.id})", query)
    if not await ensure_prefix_command_access(ctx, "search_router"):
        return
    query = query.strip()
    if not query:
        await ctx.send("❌ Please provide a search query.")
        return
    await ctx.send("🔍 Searching Router v4 docs...")
    message = await asyncio.to_thread(build_docs_site_search_message, query, "router")
    await ctx.send(message)


@tree.command(
    name="search_astrowarp",
    description="Search AstroWarp docs only",
)
@app_commands.describe(query="Enter search keywords")
@app_commands.checks.cooldown(1, 5.0)
async def search_astrowarp_slash(interaction: discord.Interaction, query: str):
    logger.info("/search_astrowarp invoked by %s with query %s", f"{interaction.user} (id: {interaction.user.id})", query)
    if not await ensure_interaction_command_access(interaction, "search_astrowarp"):
        return
    query = query.strip()
    if not query:
        await interaction.response.send_message("❌ Please provide a search query.", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    message = await asyncio.to_thread(build_docs_site_search_message, query, "astrowarp")
    await interaction.followup.send(message)


@bot.command(name="searchastrowarp")
@commands.cooldown(1, 5.0, commands.BucketType.user)
async def search_astrowarp_prefix(ctx: commands.Context, *, query: str):
    logger.info("!searchastrowarp invoked by %s with query %s", f"{ctx.author} (id: {ctx.author.id})", query)
    if not await ensure_prefix_command_access(ctx, "search_astrowarp"):
        return
    query = query.strip()
    if not query:
        await ctx.send("❌ Please provide a search query.")
        return
    await ctx.send("🔍 Searching AstroWarp docs...")
    message = await asyncio.to_thread(build_docs_site_search_message, query, "astrowarp")
    await ctx.send(message)


def _ticket_store() -> TicketStore:
    from app.tickets import TicketStore

    conn = get_db_connection()
    conn.row_factory = sqlite3.Row
    store = TicketStore(conn, guild_id=0)
    store.ensure_schema()
    return store


def _enforce_ticket_preflight(interaction: discord.Interaction) -> bool:
    from app.tickets import member_ticket_tier
    if member_ticket_tier(interaction.user) > 0:
        return True
    return False


class _TicketClaimButton(discord.ui.Button):
    async def callback(self, interaction: discord.Interaction):
        if not interaction.guild or not interaction.channel:
            return await interaction.response.send_message("Guild context required.", ephemeral=True)
        store = _ticket_store()
        row = store.get_by_channel(interaction.channel_id or 0)
        if row is None or row["status"] != "open":
            return await interaction.response.send_message("Not an open ticket.", ephemeral=True)
        if store.close(interaction.channel_id or 0, closer_id=interaction.user.id, note="claimed"):
            await interaction.response.send_message(f"{interaction.user.mention} claimed this ticket.", allowed_mentions=discord.AllowedMentions.none())
        else:
            await interaction.response.send_message("Failed to claim.", ephemeral=True)


class _TicketCloseButton(discord.ui.Button):
    async def callback(self, interaction: discord.Interaction):
        if not interaction.channel:
            return
        store = _ticket_store()
        if store.close(interaction.channel_id or 0, closer_id=interaction.user.id):
            await interaction.response.send_message("Ticket marked closed.", ephemeral=True)
        else:
            await interaction.response.send_message("Could not close.", ephemeral=True)


class _TicketReassignButton(discord.ui.Button):
    async def callback(self, interaction: discord.Interaction):
        if not interaction.guild:
            return
        from app.tickets import member_ticket_tier
        if member_ticket_tier(interaction.user) < 3:
            return await interaction.response.send_message("Only tier 3+ can reassign tickets.", ephemeral=True)
        await interaction.response.send_modal(_ReassignModal())


class _TicketReopenButton(discord.ui.Button):
    async def callback(self, interaction: discord.Interaction):
        if not interaction.channel:
            return
        store = _ticket_store()
        if store.reopen(interaction.channel_id or 0):
            await interaction.response.send_message("Ticket reopened.", ephemeral=True)
        else:
            await interaction.response.send_message("Could not reopen.", ephemeral=True)


class _TicketView(discord.ui.View):
    def __init__(self) -> None:
        super().__init__(timeout=None)
        self.add_item(_TicketClaimButton(label="Claim", style=discord.ButtonStyle.primary, custom_id="tickets:claim"))
        self.add_item(_TicketCloseButton(label="Close", style=discord.ButtonStyle.danger, custom_id="tickets:close"))
        self.add_item(_TicketReassignButton(label="Reassign", style=discord.ButtonStyle.secondary, custom_id="tickets:reassign"))
        self.add_item(_TicketReopenButton(label="Reopen", style=discord.ButtonStyle.success, custom_id="tickets:reopen"))


class _ReassignModal(discord.ui.Modal, title="Reassign ticket"):
    user_id = discord.ui.TextInput(label="User ID to reassign to", placeholder="123456789012345678", style=discord.TextStyle.short)

    async def on_submit(self, interaction: discord.Interaction):
        raw = str(self.user_id.value or "").strip()
        if not raw.isdigit():
            return await interaction.response.send_message("Send a numeric Discord user ID.", ephemeral=True)
        new_id = int(raw)
        store = _ticket_store()
        row = store.get_by_channel(interaction.channel_id or 0)
        if not row:
            return await interaction.response.send_message("No ticket on this channel.", ephemeral=True)
        if store.reassign(row["id"], new_assignee_id=new_id):
            await interaction.response.send_message(f"Reassigned ticket to <@{new_id}>.", ephemeral=True)
        else:
            await interaction.response.send_message("Failed to reassign; ticket may be closed.", ephemeral=True)





@tree.command(name="ticket-search", description="Search tickets by number or owner email")
@app_commands.describe(query="Ticket number or owner email")
async def ticket_search(interaction: discord.Interaction, query: str):
    if not interaction.guild:
        return await interaction.response.send_message("Guild only.", ephemeral=True)
    from app.tickets import member_ticket_tier, ticket_search_result_embed
    if member_ticket_tier(interaction.user) < 1:
        return await interaction.response.send_message("You need the **Search** ticket tier to search.", ephemeral=True)
    store = _ticket_store()
    text = str(query or "").strip()
    row = None
    if text.isdigit():
        row = store.get_by_number(interaction.guild_id or 0, int(text))
    if not row and text:
        rows = store.search_by_owner_email(interaction.guild_id or 0, text)
        if rows:
            row = rows[0]
    if not row:
        return await interaction.response.send_message("No ticket matched that search.", ephemeral=True)
    await interaction.response.send_message(embed=ticket_search_result_embed(row), ephemeral=True)


@tree.command(name="ticket-stats", description="Show ticket counts")
async def ticket_stats(interaction: discord.Interaction):
    if not interaction.guild:
        return await interaction.response.send_message("Guild only.", ephemeral=True)
    store = _ticket_store()
    data = store.stats(interaction.guild_id or 0)
    lines = [f"- **{k}**: {v.get('open',0)} open / {v.get('closed',0)} closed" for k, v in data.items()]
    await interaction.response.send_message("\n".join(lines) if lines else "No tickets.", ephemeral=True)


def resolve_freshdesk_config():
    """Build Freshdesk API config from environment values."""
    enabled = str(os.getenv("FRESHDESK_ENABLED", "true") or "true").strip().lower() not in {"0", "false", "no", "off"}
    base_url = str(os.getenv("FRESHDESK_BASE_URL", "")).strip()
    if not base_url:
        base_url = str(os.getenv("FRESHDESK_DOMAIN", "")).strip().strip("/")
    if base_url and not base_url.startswith(("http://", "https://")):
        base_url = f"https://{base_url}"
    base_url = base_url.rstrip("/")
    api_key = str(os.getenv("FRESHDESK_API_KEY", "")).strip()
    timeout = 15
    try:
        timeout = int(os.getenv("FRESHDESK_REQUEST_TIMEOUT_SECONDS", "15") or "15")
        if timeout < 3:
            timeout = 15
    except (ValueError, TypeError):
        timeout = 15
    wrong_channel_message = str(os.getenv("FRESHDESK_WRONG_CHANNEL_MESSAGE", "")).strip()
    return {
        "enabled": enabled,
        "base_url": base_url,
        "api_key": api_key,
        "timeout": timeout,
        "wrong_channel_message": wrong_channel_message,
    }


def _freshdesk_not_configured_reply():
    return (
        "❌ Freshdesk integration is not configured or disabled. "
        "Ask a server admin to enable Freshdesk and configure `FRESHDESK_DOMAIN` (or `FRESHDESK_BASE_URL`) and `FRESHDESK_API_KEY`. "
        "You can use `/ticket` for the SQLite role-tier ticket system in the meantime."
    )


def _log_freshdesk_startup_status() -> None:
    """Log whether the Freshdesk integration is live, and if not, exactly what is missing.

    Without this the startup banner says nothing about Freshdesk, so a user
    hitting "Freshdesk integration is not configured or disabled" sends the
    operator hunting through FRESHDESK_* with no evidence in the log about
    which of them is unset. One line here answers that immediately.

    The API key is never logged -- only whether one is present.
    """
    try:
        config = resolve_freshdesk_config()
        enabled = bool(config.get("enabled"))
        base_url = str(config.get("base_url") or "")
        has_api_key = bool(str(config.get("api_key") or ""))

        if not enabled:
            logger.info(
                "Freshdesk integration disabled (FRESHDESK_ENABLED is false). "
                "/create-ticket and /support-ticket-* are unavailable; use /ticket instead."
            )
            return

        missing = []
        if not base_url:
            missing.append("FRESHDESK_DOMAIN or FRESHDESK_BASE_URL")
        if not has_api_key:
            missing.append("FRESHDESK_API_KEY")
        if missing:
            logger.warning(
                "Freshdesk integration enabled but not fully configured; missing: %s. "
                "/create-ticket and /support-ticket-* will report 'not configured'.",
                ", ".join(missing),
            )
            return

        target_channel_id = str(
            os.getenv("FRESHDESK_TICKET_TARGET_CHANNEL_ID", "") or ""
        ).strip()
        if target_channel_id:
            intake = f"intake channel <#{target_channel_id}>"
        else:
            intake = "intake channel not set (commands work in any channel)"
        # The "api_key=" token in the format string below trips
        # python-logger-credential-disclosure, but the argument is the
        # boolean-derived word "configured"/"missing": has_api_key is
        # bool(str(config.get("api_key"))), so the credential is reduced to a
        # truth value before it reaches the logger. tests/
        # test_freshdesk_startup_no_key_leak.py fails if the key itself is ever
        # passed instead.
        # nosemgrep: python.lang.security.audit.logging.logger-credential-leak.python-logger-credential-disclosure
        logger.info(
            "Freshdesk integration enabled: base_url=%s api_key=%s %s",
            base_url,
            "configured" if has_api_key else "missing",
            intake,
        )
    except Exception:
        # Never let a diagnostic line break startup.
        logger.exception("Failed to log Freshdesk startup status")


FRESHDESK_WRONG_CHANNEL_PLACEHOLDERS = ("{wrong_channel}", "{right_channel}")


def _freshdesk_wrong_channel_reply(
    interaction: discord.Interaction,
    config: dict | None = None,
) -> str | None:

    """Return a friendly 'wrong channel' message, or None if the channel is acceptable.

    Freshdesk commands are only meaningful inside the configured Freshdesk intake
    channel. When a target channel is configured and the user invoked the command
    somewhere else, point them at the right channel instead of letting them hit a
    confusing downstream error.

    An admin can override the wording via ``FRESHDESK_WRONG_CHANNEL_MESSAGE``. The
    custom text may contain the placeholders ``{wrong_channel}`` and
    ``{right_channel}``, which are substituted with the current and expected channel
    names. Substitution is a plain string replace rather than ``str.format`` so that
    Discord markdown, JSON snippets or stray braces in admin-authored text cannot
    raise ``KeyError``/``IndexError`` at runtime.
    """
    if config is None:
        config = resolve_freshdesk_config()

    expected_channel_id = _resolve_freshdesk_ticket_target_channel_id(interaction)
    # Nothing configured -> there is no "right" channel to point at. Let the caller
    # fall through to its existing not-configured handling.
    if not expected_channel_id:
        return None

    invoked_channel_id = getattr(interaction, "channel_id", None)
    if invoked_channel_id is None or int(invoked_channel_id) == int(expected_channel_id):
        return None

    # Resolve the expected channel so we can name it rather than print a bare ID.
    expected_channel = None
    try:
        expected_channel = bot.get_channel(int(expected_channel_id))
        if expected_channel is None and getattr(interaction, "guild", None) is not None:
            expected_channel = interaction.guild.get_channel(int(expected_channel_id))
    except Exception:  # noqa: BLE001 - never let a lookup failure break the command
        expected_channel = None
    where = (
        expected_channel.mention
        if expected_channel is not None
        else f"<#{expected_channel_id}>"
    )

    current_channel = getattr(interaction, "channel", None)
    current_name = getattr(current_channel, "name", None)
    here = f"#{current_name}" if current_name else f"<#{invoked_channel_id}>"

    custom_message = str(config.get("wrong_channel_message") or "").strip()
    if custom_message:
        text = custom_message.replace("{wrong_channel}", here).replace("{right_channel}", where)
    else:
        text = (
            f"❌ Wrong channel. You ran this in **{here}**. "
            f"Freshdesk commands only work in {where}.\n"
            f"Head there and run the command again — nothing was submitted."
        )

    # Discord rejects messages over 2000 characters.
    if len(text) > 2000:
        text = text[:1997].rstrip() + "..."
    return text


def _build_ticket_embed(ticket: dict) -> discord.Embed:
    embed = discord.Embed(
        title=f"#{ticket['id']} — {ticket['subject']}",
        url=ticket.get("url", ""),
        color=0x0099FF,
    )
    embed.add_field(name="Status", value=ticket.get("status", "Unknown"), inline=True)
    embed.add_field(name="Priority", value=ticket.get("priority", "Unknown"), inline=True)
    embed.add_field(name="Type", value=ticket.get("type", "N/A"), inline=True)
    requester = ticket.get("requester", {})
    if isinstance(requester, dict) and requester.get("email"):
        embed.add_field(name="Requester", value=requester["email"], inline=True)
    if ticket.get("description"):
        desc = ticket["description"][:1024] if len(ticket["description"]) > 1024 else ticket["description"]
        embed.add_field(name="Description", value=desc, inline=False)
    if ticket.get("tags"):
        embed.add_field(name="Tags", value=", ".join(ticket["tags"][:10]), inline=False)
    if ticket.get("created_at"):
        embed.set_footer(text=f"Created: {ticket['created_at']} | Updated: {ticket.get('updated_at', 'N/A')}")
    return embed


@tree.command(name="support-ticket-search", description="Search GL.iNet Freshdesk tickets by email and ticket number")
@app_commands.describe(
    email="Requester email to filter by",
    ticket_id="Specific ticket ID to find (optional — omit to list all tickets for this email)",
)
@app_commands.checks.cooldown(1, 5.0)
async def support_ticket_search(interaction: discord.Interaction, email: str, ticket_id: str | None = None):
    if not await ensure_interaction_command_access(interaction, "support_ticket_search"):
        return
    member = interaction.guild.get_member(interaction.user.id) if interaction.guild else None
    if not (has_admin_access(member) if member else False) and not (
        member and has_moderator_access(member)
    ):
        # Anyone below moderator rank may only search their own email. This guard
        # is independent of the command's permission mode: widening the command
        # to "public" must never expose another member's requester address.
        user_email = getattr(member, "email", "") or ""
        if not user_email or user_email.strip().lower() != email.strip().lower():
            await interaction.response.send_message(
                "❌ You can only view your own tickets.", ephemeral=True
            )
            return
    # Logs the initiating Discord ID only. The searched email is deliberately
    # not logged: it is requester PII, and the audit question this line answers
    # is "who ran this", not "whose tickets did they look at".
    logger.info(
        "/support-ticket-search invoked by user_id=%s ticket=%s",
        interaction.user.id,
        ticket_id,
    )
    config = resolve_freshdesk_config()
    wrong_channel = _freshdesk_wrong_channel_reply(interaction, config)
    if wrong_channel:
        await interaction.response.send_message(wrong_channel, ephemeral=True)
        return
    if not config["base_url"] or not config["api_key"]:
        await interaction.response.send_message(_freshdesk_not_configured_reply(), ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)

    # If ticket_id is provided, first validate it is numeric and belongs to this email
    if ticket_id is not None:
        if not ticket_id.strip().isdigit():
            await interaction.followup.send("❌ Ticket ID must be a number.", ephemeral=True)
            return

        try:
            ticket = await asyncio.to_thread(
                fetch_freshdesk_ticket,
                base_url=config["base_url"],
                ticket_id=int(ticket_id),
                timeout_seconds=config["timeout"],
                api_key=config["api_key"],
            )
        except (FreshdeskApiError, FreshdeskRateLimitError) as exc:
            await interaction.followup.send(f"❌ Freshdesk error: {exc}", ephemeral=True)
            return
        except Exception as exc:
            await interaction.followup.send(f"❌ Error fetching ticket: {exc}", ephemeral=True)
            return

        if not ticket:
            await interaction.followup.send(f"❌ Ticket #{ticket_id} not found.", ephemeral=True)
            return

        # Check the requester email matches
        requester = ticket.get("requester", {})
        requester_email = str(
            requester.get("email", "") if isinstance(requester, dict) else ""
        ).strip().lower()
        if requester_email != email.strip().lower():
            await interaction.followup.send(
                "❌ Access denied: this ticket does not belong to the specified email.",
                ephemeral=True,
            )
            return

        # Show single ticket
        embed = _build_ticket_embed(ticket)
        await interaction.followup.send(embed=embed, ephemeral=True)
        return

    # No ticket ID — list all tickets for this email
    try:
        tickets = await asyncio.to_thread(
            search_freshdesk_tickets,
            base_url=config["base_url"],
            query=f'requester_email:"{email.strip()}"',
            max_results=20,
            timeout_seconds=config["timeout"],
            api_key=config["api_key"],
        )
    except (FreshdeskApiError, FreshdeskRateLimitError) as exc:
        await interaction.followup.send(f"❌ Freshdesk error: {exc}", ephemeral=True)
        return
    except Exception as exc:
        await interaction.followup.send(f"❌ Error searching Freshdesk: {exc}", ephemeral=True)
        return

    if not tickets:
        await interaction.followup.send(
            f"🔎 No tickets found for `{email}`.",
            ephemeral=True,
        )
        return

    lines = [f"**Freshdesk tickets for `{email}`**\n"]
    for t in tickets[:15]:
        lines.append(
            f"- **#{t['id']}** [{t['status']}] {t['subject']}\n"
            f"  {t['url']}"
        )
    await interaction.followup.send("\n".join(lines), ephemeral=True)


@tree.command(name="support-ticket-view", description="View a GL.iNet Freshdesk ticket by ID")
@app_commands.describe(ticket_id="Freshdesk ticket ID (e.g. 12345)")
@app_commands.checks.cooldown(1, 5.0)
async def support_ticket_view(interaction: discord.Interaction, ticket_id: int):
    if not await ensure_interaction_command_access(interaction, "support_ticket_view"):
        return
    logger.info("/support-ticket-view invoked by %s for ticket: %s", f"{interaction.user} (id: {interaction.user.id})", ticket_id)
    config = resolve_freshdesk_config()
    wrong_channel = _freshdesk_wrong_channel_reply(interaction, config)
    if wrong_channel:
        await interaction.response.send_message(wrong_channel, ephemeral=True)
        return
    if not config["base_url"] or not config["api_key"]:
        await interaction.response.send_message(_freshdesk_not_configured_reply(), ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)
    try:
        ticket = await asyncio.to_thread(
            fetch_freshdesk_ticket,
            base_url=config["base_url"],
            ticket_id=ticket_id,
            timeout_seconds=config["timeout"],
            api_key=config["api_key"],
        )
    except (FreshdeskApiError, FreshdeskRateLimitError) as exc:
        await interaction.followup.send(f"❌ Freshdesk error: {exc}", ephemeral=True)
        return
    except Exception as exc:  # noqa: BLE001
        await interaction.followup.send(f"❌ Error fetching ticket: {exc}", ephemeral=True)
        return

    if not ticket:
        await interaction.followup.send(f"❌ Ticket #{ticket_id} not found.", ephemeral=True)
        return

    embed = _build_ticket_embed(ticket)
    await interaction.followup.send(embed=embed, ephemeral=True)


@tree.command(name="support-ticket-categories", description="List Freshdesk solution/knowledge-base categories")
@app_commands.checks.cooldown(1, 5.0)
async def support_ticket_categories(interaction: discord.Interaction):
    if not await ensure_interaction_command_access(interaction, "support_ticket_categories"):
        return
    logger.info("/support-ticket-categories invoked by %s", f"{interaction.user} (id: {interaction.user.id})")
    config = resolve_freshdesk_config()
    wrong_channel = _freshdesk_wrong_channel_reply(interaction, config)
    if wrong_channel:
        await interaction.response.send_message(wrong_channel, ephemeral=True)
        return
    if not config.get("enabled") or not config["base_url"] or not config["api_key"]:
        await interaction.response.send_message(_freshdesk_not_configured_reply(), ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)
    try:
        categories = await asyncio.to_thread(
            list_freshdesk_solution_categories,
            base_url=config["base_url"],
            timeout_seconds=config["timeout"],
            api_key=config["api_key"],
        )
    except (FreshdeskApiError, FreshdeskRateLimitError) as exc:
        await interaction.followup.send(f"❌ Freshdesk error: {exc}", ephemeral=True)
        return
    except Exception as exc:  # noqa: BLE001
        await interaction.followup.send(f"❌ Error fetching categories: {exc}", ephemeral=True)
        return

    if not categories:
        await interaction.followup.send("No solution categories found.", ephemeral=True)
        return

    lines = ["**Freshdesk Solution Categories**\n"]
    for cat in categories[:15]:
        lines.append(f"- **{cat['name']}** (#{cat['id']}) — {cat['url']}")
    await interaction.followup.send("\n".join(lines), ephemeral=True)


def _resolve_freshdesk_ticket_target_channel_id(
    interaction: discord.Interaction,
) -> int | None:
    """Resolve the Discord channel ID to open Freshdesk ticket threads under.

    Resolution order (first match wins):
      1. Guild override in the guild_settings DB (freshdesk_ticket_channel_id).
      2. Global env FRESHDESK_TICKET_TARGET_CHANNEL_ID.
    Returns the raw channel id (as int), or None if not configured.
    """
    resolved: int | None = None
    guild_id = interaction.guild_id
    if guild_id is not None:
        try:
            guild_cfg = get_guild_settings(guild_id) if callable(getattr(__main__, "get_guild_settings", None)) else None  # noqa: F821
        except Exception:
            guild_cfg = None
        if not guild_cfg:
            try:
                guild_cfg = run_web_get_guild_settings(int(guild_id))  # type: ignore[arg-type]
            except Exception:
                guild_cfg = None
        if isinstance(guild_cfg, dict):
            raw = guild_cfg.get("freshdesk_ticket_channel_id") or guild_cfg.get("freshdesk_ticket_channel") or ""
            try:
                resolved = int(str(raw or "").strip())
            except (TypeError, ValueError):
                resolved = None
    if not resolved:
        raw_env = str(os.getenv("FRESHDESK_TICKET_TARGET_CHANNEL_ID", "")).strip()
        try:
            resolved = int(raw_env)
        except (TypeError, ValueError):
            resolved = None
    if not resolved:
        return None
    # Search across all guilds the bot is in (not just the interaction's guild)
    # so the target channel may live in any managed guild.
    channel = bot.get_channel(resolved) if bot else None
    if channel is None and interaction.guild:
        channel = interaction.guild.get_channel(resolved)
    if channel is None:
        return None
    return resolved



class SupportTicketCategoryView(discord.ui.View):
    """View for selecting ticket category (tech support vs customer service)."""

    def __init__(self, config: dict, target_channel_id: int):
        super().__init__(timeout=120)
        self.config = config
        self.target_channel_id = target_channel_id

    @discord.ui.select(
        placeholder="Select ticket type...",
        options=[
            discord.SelectOption(
                label="Technical Support",
                value="technical",
                description="Hardware, firmware, routing, OpenWrt issues",
            ),
            discord.SelectOption(
                label="Customer Service",
                value="customer_service",
                description="Account questions, billing, general inquiries",
            ),
        ],
    )
    async def category_select(self, interaction: discord.Interaction, select: discord.ui.Select):
        category = select.values[0] if select.values else ""
        config = self.config
        # send_modal must be called on the original response, not after defer()

        # Pre-populate the message body with stored Discord message content
        message_body = getattr(self, 'message_content', '')

        logger.info(
            "/create-ticket category selected by %s category=%s",
            interaction.user.id,
            category,
        )

        await interaction.response.send_modal(
            SupportTicketCreateModal(
                target_channel_id=self.target_channel_id,
                ticket_category=category,
                config=config,
                message_body=message_body,  # Pass pre-populated message body
            )
        )


class SupportTicketCreateModal(discord.ui.Modal, title="Create Freshdesk Ticket"):
    """Collect requester details for a new Freshdesk ticket."""

    name = discord.ui.TextInput(
        label="Name",
        placeholder="Your full name",
        required=True,
        max_length=120,
    )
    email = discord.ui.TextInput(
        label="Email",
        placeholder="you@example.com",
        required=True,
        max_length=254,
    )
    subject = discord.ui.TextInput(
        label="Subject",
        placeholder="Brief summary of the issue",
        required=True,
        max_length=200,
    )
    message_body = discord.ui.TextInput(
        label="Message Body",
        placeholder="Describe the issue in detail...",
        style=discord.TextStyle.paragraph,
        required=True,
        max_length=4000,
    )

    def __init__(self, target_channel_id: int, ticket_category: str = "technical", config: dict | None = None, message_body: str = ""):
        super().__init__()
        self._target_channel_id = target_channel_id
        self._ticket_category = ticket_category
        self._config = config or {}
        self._pre_populated_message_body = message_body  # Store pre-populated message body

    async def on_submit(self, interaction: discord.Interaction):
        # Manually populate values from interaction data.
        # discord.py 2.3.x does not reliably populate TextInput._value on modal
        # submit, so we extract from the raw component data instead.
        data = interaction.data
        components = data.get("components", [])
        extracted: list[str] = []
        for comp_group in components:
            for comp in comp_group.get("components", []):
                if comp.get("type") == 3:  # text_input
                    extracted.append(comp.get("value", "") or "")
        # Assign in definition order: name, email, subject, message_body
        if len(extracted) >= 4:
            self.name._value = extracted[0]
            self.email._value = extracted[1]
            self.subject._value = extracted[2]
            self.message_body._value = extracted[3]
        elif len(extracted) >= 1:
            self.name._value = extracted[0]
            if len(extracted) >= 2:
                self.email._value = extracted[1]
            if len(extracted) >= 3:
                self.subject._value = extracted[2]
            if len(extracted) >= 4:
                self.message_body._value = extracted[3]
        
        # If there's a pre-populated message body, use it instead of the extracted one
        if self._pre_populated_message_body:
            self.message_body._value = self._pre_populated_message_body
        
        await _freshdesk_create_on_submit(
            interaction, self, self._target_channel_id, self._ticket_category, self._config
        )

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        logger.exception(
            "Freshdesk create modal error for %s",
            interaction.user.id,
        )
        try:
            await interaction.response.send_message(
                "❌ An error occurred while processing the Freshdesk ticket form.", ephemeral=True
            )
        except Exception:
            await interaction.followup.send(
                "❌ An error occurred while processing the Freshdesk ticket form.", ephemeral=True
            )




@tree.command(
    name="create-ticket",
    description="Create a GL.iNet Freshdesk ticket from Discord",
)
@app_commands.checks.cooldown(1, 5.0)
async def create_ticket(interaction: discord.Interaction):
    logger.info("/create-ticket invoked by user_id=%s", interaction.user.id)
    if not await ensure_interaction_command_access(interaction, "create_ticket"):
        return
    if interaction.guild is None:
        await interaction.response.send_message(
            "❌ This command can only be used in a server.", ephemeral=True
        )
        return
    config = resolve_freshdesk_config()
    wrong_channel = _freshdesk_wrong_channel_reply(interaction, config)
    if wrong_channel:
        await interaction.response.send_message(wrong_channel, ephemeral=True)
        return
    channel_id = _resolve_freshdesk_ticket_target_channel_id(interaction)
    if not channel_id:
        await interaction.response.send_message(
            "❌ No Freshdesk intake channel configured. "
            "Ask an admin to set `FRESHDESK_TICKET_TARGET_CHANNEL_ID`. "
            "Use `/ticket` for the SQLite tier or use Freshdesk commands only in designated channels.",
            ephemeral=True,
        )
        return
    if not config.get("enabled") or not config["base_url"] or not config["api_key"]:
        await interaction.response.send_message(_freshdesk_not_configured_reply(), ephemeral=True)
        return

    # Show category selection view first
    view = SupportTicketCategoryView(config, channel_id)
    await interaction.response.send_message(
        "Please select the ticket type:",
        view=view,
        ephemeral=True,
    )



@tree.command(
    name="create-ticket-from-message",
    description="Create a Freshdesk ticket from a Discord message (pre-populates message body)",
)
@app_commands.checks.cooldown(1, 5.0)
@app_commands.describe(message_id="The Discord message ID to forward")
async def create_ticket_from_message(interaction: discord.Interaction, message_id: str):
    logger.info("/create-ticket-from-message invoked by user_id=%s", interaction.user.id)
    if not await ensure_interaction_command_access(interaction, "create_ticket_from_message"):
        return
    
    if interaction.guild is None:
        await interaction.response.send_message(
            "❌ This command can only be used in a server.", ephemeral=True
        )
        return
    
    config = resolve_freshdesk_config()
    if not config.get("enabled") or not config["base_url"] or not config["api_key"]:
        await interaction.response.send_message(_freshdesk_not_configured_reply(), ephemeral=True)
        return

    channel_id = _resolve_freshdesk_ticket_target_channel_id(interaction)
    if not channel_id:
        await interaction.response.send_message(
            "❌ No Freshdesk intake channel configured. "
            "Ask an admin to set `FRESHDESK_TICKET_TARGET_CHANNEL_ID`. "
            "Use `/ticket` for the SQLite tier or use Freshdesk commands only in designated channels.",
            ephemeral=True,
        )
        return

    # Resolve the message to carry into the ticket. Discord IDs are snowflakes;
    # a non-numeric value can never name a message, so reject it before the
    # fetch rather than letting the API raise something opaque.
    try:
        resolved_message_id = int(str(message_id or "").strip())
    except (TypeError, ValueError):
        await interaction.response.send_message(
            "❌ That message ID is not valid. Copy the message ID from the "
            "message's URL (right-click the message → Copy Message Link).",
            ephemeral=True,
        )
        return
    if resolved_message_id <= 0:
        await interaction.response.send_message(
            "❌ That message ID is not valid.", ephemeral=True
        )
        return

    # The message may live in any channel -- that is the point of this command --
    # so it is resolved through the guild, not through the intake channel.
    message_content = ""
    source_label = ""
    try:
        source_message = await interaction.guild.get_message(resolved_message_id)
        message_content = str(getattr(source_message, "content", "") or "").strip()
        source_channel = getattr(source_message, "channel", None)
        source_label = f"#{getattr(source_channel, 'name', '')}".strip() or "an unknown channel"
    except discord.NotFound:
        await interaction.response.send_message(
            "❌ That message could not be found. It may have been deleted, or the "
            "bot may not be able to see the channel it is in.",
            ephemeral=True,
        )
        return
    except discord.Forbidden:
        await interaction.response.send_message(
            "❌ I cannot read the channel that message is in. Ask an admin to grant "
            "the bot access, or use `/create-ticket` in the intake channel instead.",
            ephemeral=True,
        )
        return
    except discord.HTTPException as exc:
        logger.warning(
            "Could not fetch Discord message %s for %s: %s",
            resolved_message_id,
            interaction.user.id,
            exc,
        )
        await interaction.response.send_message(
            "❌ That message could not be read just now. Try again shortly.",
            ephemeral=True,
        )
        return

    if not message_content:
        await interaction.response.send_message(
            "❌ That message has no text content to build a ticket from. "
            "Use `/create-ticket` in the intake channel to write the details yourself.",
            ephemeral=True,
        )
        return

    # Discord text inputs cap at 4000; trim rather than let the modal reject.
    message_content = message_content[:4000]

    # Show category selection view with the fetched message body.
    view = SupportTicketCategoryView(config, channel_id)
    view.message_content = message_content
    await interaction.response.send_message(
        f"Escalating the message from {source_label} into a Freshdesk ticket. "
        "Please select the ticket type:",
        view=view,
        ephemeral=True,
    )

async def _freshdesk_create_on_submit(
    interaction: discord.Interaction,
    modal: SupportTicketCreateModal,
    target_channel_id: int,
    ticket_category: str = "technical",
    config: dict | None = None,
):
    name = str(modal.name.value or "").strip()
    email = str(modal.email.value or "").strip()
    subject = str(modal.subject.value or "").strip()
    message_body = str(modal.message_body.value or "").strip()
    if not (email and "@" in email and subject and message_body):
        await interaction.response.send_message(
            "❌ Please complete all fields with a valid email.", ephemeral=True
        )
        return
    if config is None:
        config = resolve_freshdesk_config()
    await interaction.response.defer(ephemeral=True)
    
    # Determine group_id based on category
    group_id = None
    group_name_env_key = "FRESHDESK_TECH_SUPPORT_GROUP_NAME" if ticket_category == "technical" else "FRESHDESK_CUSTOMER_SERVICE_GROUP_NAME"
    group_name = str(os.getenv(group_name_env_key, "")).strip()
    if group_name and config.get("base_url") and config.get("api_key"):
        try:
            group_id = find_freshdesk_group_by_name(
                base_url=config["base_url"],
                group_name=group_name,
                api_key=config["api_key"],
                timeout_seconds=config["timeout"],
            )
        except Exception:
            logger.warning(
                "Could not resolve Freshdesk group %s for ticket request by %s",
                group_name,
                interaction.user.id,
            )
    
    try:
        ticket = await asyncio.to_thread(
            create_freshdesk_ticket,
            base_url=config["base_url"],
            subject=subject,
            description=message_body,
            timeout_seconds=config["timeout"],
            api_key=config["api_key"],
            email=email,
            name=name,
            group_id=group_id,
        )
    except (FreshdeskApiError, FreshdeskRateLimitError) as exc:
        logger.warning(
            "Freshdesk ticket create rejected by API for %s: %s",
            interaction.user.id,
            exc,
        )
        await interaction.followup.send(f"❌ Freshdesk error: {exc}", ephemeral=True)
        return
    except Exception as exc:  # noqa: BLE001
        logger.exception(
            "Freshdesk ticket create failed for %s",
            interaction.user.id,
        )
        await interaction.followup.send(f"❌ Failed to create Freshdesk ticket: {exc}", ephemeral=True)
        return
    if not ticket.get("id"):
        await interaction.followup.send("❌ Freshdesk ticket was not created.", ephemeral=True)
        return
    # Audit record for the ticket that was actually created. The /create-ticket
    # command callback logs the invocation, but the ticket is only created here
    # after the category select and the modal -- without this line a successful
    # ticket leaves no trace beyond the bare invocation.
    logger.info(
        "Freshdesk ticket #%s created by %s category=%s thread_channel_id=%s",
        ticket.get("id"),
        interaction.user.id,
        ticket_category,
        target_channel_id,
    )
    guild = interaction.guild
    target_channel = guild.get_channel(target_channel_id) if guild else None
    if target_channel is None:
        await interaction.followup.send(
            f"✅ Created Freshdesk ticket #{ticket['id']} ({ticket['url']}), "
            "but the configured intake channel could not be found.",
            ephemeral=True,
        )
        return
    try:
        # For discord.py 2.3.2+, create_thread no longer accepts 'overwrite' parameter
        # Private threads have automatic permission handling
        thread = await target_channel.create_thread(
            name=f"support-ticket-{ticket['id']}",
            message=None,
            type=discord.ChannelType.private_thread,
            reason=f"Freshdesk ticket #{ticket['id']} created by user {interaction.user.id}",
        )
    except Exception as exc:  # noqa: BLE001
        logger.exception(
            "Failed to create Freshdesk ticket thread for ticket %s requested by %s",
            ticket.get("id"),
            interaction.user.id,
        )
        await interaction.followup.send(
            f"✅ Created Freshdesk ticket #{ticket['id']} ({ticket['url']}), "
            f"but the Discord thread could not be created: {exc}",
            ephemeral=True,
        )
        return
    try:
        await thread.add_user(interaction.user)
    except Exception as exc:  # noqa: BLE001
        logger.exception(
            "Failed to add requester %s to Freshdesk ticket #%s thread",
            interaction.user.id,
            ticket.get("id"),
        )
        await interaction.followup.send(
            f"✅ Created Freshdesk ticket #{ticket['id']} ({ticket['url']}), "
            f"but you could not be added to the Discord thread: {exc}",
            ephemeral=True,
        )
        return
    ticket_url = ticket.get("url", "")
    category_label = "Technical Support" if ticket_category == "technical" else "Customer Service"
    body = (
        f"**Freshdesk ticket #{ticket['id']} — {subject}**\n\n"
        f"**Requester:** {name} ({email})\n"
        f"**Category:** {category_label}\n"
        f"**Status:** {ticket.get('status', '')} · **Priority:** {ticket.get('priority', '')}\n\n"
        f"**Message body:**\n{message_body}\n\n"
        f"<{ticket_url}>"
    )
    await thread.send(
        body,
        allowed_mentions=discord.AllowedMentions(users=[interaction.user]),
    )
    await interaction.followup.send(
        f"✅ Created Freshdesk ticket #{ticket['id']} in a private thread: {thread.mention}\n"
        f"{ticket_url}",
        ephemeral=True,
    )



@tree.context_menu(name="Translate to English")
@app_commands.checks.cooldown(1, 5.0)
async def translate_to_english_ctx(interaction: discord.Interaction, message: discord.Message):
    logger.info("Translate to English context menu invoked by %s on message %s", interaction.user.id, message.id)
    if not await ensure_interaction_command_access(interaction, "translate_to_english"):
        return

    raw_text = str(message.content or "").strip()
    if not raw_text:
        await interaction.response.send_message("❌ This message contains no text to translate.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=False)
    try:
        result = await asyncio.to_thread(translate_text, raw_text, "en", "auto")
    except Exception as exc:
        logger.exception("Translation failed for message %s", message.id)
        await interaction.followup.send(f"❌ Translation failed: {exc}", ephemeral=True)
        return

    embed = discord.Embed(
        description=result.text[:4096],
        color=discord.Color.blue(),
    )
    author_name = message.author.display_name
    author_icon = message.author.display_avatar.url if message.author.display_avatar else None
    if author_icon:
        embed.set_author(name=f"{author_name}'s message", icon_url=author_icon, url=message.jump_url)
    else:
        embed.set_author(name=f"{author_name}'s message", url=message.jump_url)

    footer_text = f"Translated from {result.source_language_name} ({result.source_language}) to {result.target_language_name}"
    embed.set_footer(text=footer_text)

    await interaction.followup.send(
        content=f"🌐 **Translation for {message.author.mention}'s [message]({message.jump_url}):**",
        embed=embed,
    )


tree.add_command(honeypot_group)
tree.add_command(honeypot_log_group)
tree.add_command(honeypot_join_guard_group)


@tree.command(
    name="translate_channels_list",
    description="List auto-translate channel mappings in this server (admin).",
)
async def translate_channels_list(interaction: discord.Interaction):
    if not await ensure_interaction_command_access(interaction, "translate_channels_manage"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return
    if auto_translate_channel_store is None:
        await interaction.response.send_message("❌ Auto-translate store not initialized.", ephemeral=True)
        return
    mappings = auto_translate_channel_store.list_for_guild(int(interaction.guild.id))
    if not mappings:
        await interaction.response.send_message(
            "ℹ️ No auto-translate channel mappings are configured for this server.",
            ephemeral=True,
        )
        return
    lines = ["**Auto-Translate Channel Mappings**\n"]
    for m in mappings:
        enabled = "🟢" if m.get("enabled") else "⚫"
        lines.append(
            f"{enabled} <#{m['source_channel_id']}> → <#{m['target_channel_id']}> "
            f"({m['source_language']}→**{m['target_language']}**)"
        )
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


@tree.command(
    name="translate_channels_add",
    description="Add an auto-translate channel mapping (admin).",
)
@app_commands.describe(
    source_channel="Channel whose messages should be translated",
    target_channel="Channel to post the translation into",
    target_language="Target language code (e.g. en, es, fr, de)",
    source_language="Source language code or 'auto' (default auto)",
    enabled="Whether the mapping is active (default true)",
)
async def translate_channels_add(
    interaction: discord.Interaction,
    source_channel: discord.TextChannel,
    target_channel: discord.TextChannel,
    target_language: str = "en",
    source_language: str = "auto",
    enabled: bool = True,
):
    if not await ensure_interaction_command_access(interaction, "translate_channels_manage"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return
    if source_channel.guild.id != interaction.guild.id or target_channel.guild.id != interaction.guild.id:
        await interaction.response.send_message("❌ Both channels must be in this server.", ephemeral=True)
        return
    if source_channel.id == target_channel.id:
        await interaction.response.send_message("❌ Source and target channels must differ.", ephemeral=True)
        return
    if auto_translate_channel_store is None:
        await interaction.response.send_message("❌ Auto-translate store not initialized.", ephemeral=True)
        return
    auto_translate_channel_store.upsert(
        int(interaction.guild.id),
        int(source_channel.id),
        int(target_channel.id),
        target_language=target_language,
        source_language=source_language,
        enabled=enabled,
    )
    state = "enabled" if enabled else "disabled"
    await interaction.response.send_message(
        f"✅ Auto-translate mapping saved ({state}): "
        f"<#{source_channel.id}> → <#{target_channel.id}> "
        f"({source_language}→**{target_language.lower()}**)",
        ephemeral=True,
    )


@tree.command(
    name="translate_channels_remove",
    description="Remove an auto-translate channel mapping (admin).",
)
@app_commands.describe(
    source_channel="Source channel of the mapping",
    target_channel="Target channel of the mapping",
    target_language="Target language code (e.g. en, es, fr, de)",
)
async def translate_channels_remove(
    interaction: discord.Interaction,
    source_channel: discord.TextChannel,
    target_channel: discord.TextChannel,
    target_language: str,
):
    if not await ensure_interaction_command_access(interaction, "translate_channels_manage"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command can only be used in a server.", ephemeral=True)
        return
    if auto_translate_channel_store is None:
        await interaction.response.send_message("❌ Auto-translate store not initialized.", ephemeral=True)
        return
    removed = auto_translate_channel_store.delete(
        int(interaction.guild.id),
        int(source_channel.id),
        int(target_channel.id),
        target_language,
    )
    if removed:
        await interaction.response.send_message(
            f"✅ Removed auto-translate mapping: "
            f"<#{source_channel.id}> → <#{target_channel.id}> ({target_language.lower()})",
            ephemeral=True,
        )
    else:
        await interaction.response.send_message("ℹ️ No matching auto-translate mapping found.", ephemeral=True)


# --------------------------------------------------------------------------- #
#  Automod, raid protection, reports and appeals
# --------------------------------------------------------------------------- #
# The rules live in app/automod.py and app/raid_guard.py; this is the wiring: read the
# per-guild config, decide, act, and record. Everything is off until a server turns it
# on, so a fresh install behaves exactly as before.

automod_tracker = MessageTracker()
join_tracker = JoinTracker()


def _load_guild_json(key: str, guild_id: int | None) -> dict:
    raw = db_kv_get(f"{key}:{normalize_target_guild_id(guild_id)}")
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        logger.warning("Ignoring unreadable %s setting for guild %s", key, guild_id)
        return {}
    return data if isinstance(data, dict) else {}


def load_automod_config(guild_id: int | None) -> AutomodConfig:
    data = _load_guild_json("automod_config", guild_id)
    if not data:
        return AutomodConfig()
    defaults = AutomodConfig()

    def _ints(value):
        if not isinstance(value, (list, tuple)):
            return ()
        result = []
        for item in value:
            try:
                result.append(int(item))
            except (TypeError, ValueError):
                continue
        return tuple(result)

    rules = tuple(
        RegexRule(str(rule.get("pattern") or ""), str(rule.get("reason") or "blocked pattern"))
        for rule in (data.get("regex_rules") or [])
        if isinstance(rule, dict) and rule.get("pattern")
    )
    return AutomodConfig(
        enabled=bool(data.get("enabled", False)),
        window_seconds=int(data.get("window_seconds") or defaults.window_seconds),
        max_messages=int(data.get("max_messages") or defaults.max_messages),
        duplicate_count=int(data.get("duplicate_count") or defaults.duplicate_count),
        max_mentions=int(data.get("max_mentions") or defaults.max_mentions),
        max_caps_ratio=float(data.get("max_caps_ratio") or defaults.max_caps_ratio),
        max_emoji=int(data.get("max_emoji") or defaults.max_emoji),
        max_zalgo=int(data.get("max_zalgo") or defaults.max_zalgo),
        block_invites=bool(data.get("block_invites", True)),
        block_links=bool(data.get("block_links", False)),
        allowed_domains=tuple(str(item).lower() for item in (data.get("allowed_domains") or [])),
        blocked_extensions=tuple(
            str(item).lower().lstrip(".")
            for item in (data.get("blocked_extensions") or defaults.blocked_extensions)
        ),
        max_attachment_mb=int(data.get("max_attachment_mb") or defaults.max_attachment_mb),
        regex_rules=rules,
        exempt_role_ids=_ints(data.get("exempt_role_ids")),
        exempt_channel_ids=_ints(data.get("exempt_channel_ids")),
        quiet_start_hour=data.get("quiet_start_hour"),
        quiet_end_hour=data.get("quiet_end_hour"),
        quiet_multiplier=float(data.get("quiet_multiplier") or 1.0),
        delete_on_violation=bool(data.get("delete_on_violation", True)),
    )


def load_raid_config(guild_id: int | None) -> RaidConfig:
    data = _load_guild_json("raid_config", guild_id)
    if not data:
        return RaidConfig()
    defaults = RaidConfig()
    return RaidConfig(
        enabled=bool(data.get("enabled", False)),
        max_joins_per_minute=int(data.get("max_joins_per_minute") or defaults.max_joins_per_minute),
        min_account_age_hours=int(data.get("min_account_age_hours") or 0),
        quarantine_role_id=int(data.get("quarantine_role_id") or 0),
        auto_lockdown=bool(data.get("auto_lockdown", False)),
        lockdown_minutes=int(data.get("lockdown_minutes") or defaults.lockdown_minutes),
    )


def _escalation_ladder(guild_id: int | None):
    data = _load_guild_json("escalation_ladder", guild_id)
    return parse_ladder(data.get("steps")) if data else parse_ladder(None)


async def apply_escalation(guild: discord.Guild, member: discord.Member, *, reason: str):
    """Apply the rung this member has reached, if any."""
    with with_db() as conn:
        strikes = len(list_warnings(conn, guild.id, member.id))
    step = decide_escalation(strikes, _escalation_ladder(guild.id))
    if step is None:
        return None
    try:
        if step.action == ACTION_TIMEOUT:
            await member.timeout(
                discord.utils.utcnow() + timedelta(seconds=max(60, step.seconds)), reason=reason
            )
        elif step.action == ACTION_KICK:
            await member.kick(reason=reason)
        elif step.action == ACTION_BAN:
            await member.ban(reason=reason, delete_message_seconds=86400)
    except discord.Forbidden:
        logger.warning("Cannot apply escalation %s to %s in guild %s", step.action, member.id, guild.id)
        return None
    except discord.HTTPException:
        logger.exception("Escalation %s failed for %s", step.action, member.id)
        return None
    await send_moderation_log(
        guild,
        bot.user,
        f"escalation_{step.action}",
        target=member,
        reason=reason,
        details=f"{strikes} active strike(s)",
    )
    return step


async def apply_automod(message: discord.Message) -> bool:
    """Check one message against the server's rules. True when it was actioned."""
    guild = message.guild
    if guild is None or not isinstance(message.author, discord.Member):
        return False
    config = load_automod_config(guild.id)
    if not config.enabled:
        return False
    if automod_is_exempt(
        config,
        role_ids=[role.id for role in message.author.roles],
        channel_id=message.channel.id,
    ):
        return False

    verdict = evaluate_automod(
        automod_tracker,
        config,
        guild_id=guild.id,
        user_id=message.author.id,
        text=message.content,
        mention_count=(
            len(message.mentions)
            + len(message.role_mentions)
            + (1 if message.mention_everyone else 0)
        ),
        attachments=[
            {"filename": attachment.filename, "size": attachment.size}
            for attachment in message.attachments
        ],
    )
    if verdict is None:
        return False

    if config.delete_on_violation:
        try:
            await message.delete()
            _bot_deleted_message_ids.add(message.id)
        except discord.HTTPException:
            logger.warning("Automod could not delete message %s", message.id)

    with with_db(commit=True) as conn:
        case_id = add_warning(
            conn,
            guild.id,
            message.author.id,
            reason=f"automod {verdict.as_text()}",
            moderator="automod",
            warning_type="automod",
            message_excerpt=normalise_automod_text(message.content),
        )

    await send_moderation_log(
        guild,
        bot.user,
        "automod",
        target=message.author,
        reason=verdict.as_text(),
        details=f"case #{case_id}",
    )
    await apply_escalation(guild, message.author, reason=f"automod: {verdict.code}")
    return True


async def _lift_lockdown(guild: discord.Guild, previous_level: int) -> None:
    try:
        await guild.edit(
            verification_level=discord.VerificationLevel(previous_level),
            reason="Raid lockdown expired",
        )
    except (discord.Forbidden, discord.HTTPException):
        logger.warning("Could not lower the verification level in guild %s", guild.id)
    db_kv_set(f"lockdown:{guild.id}", "")


async def _start_lockdown(guild: discord.Guild, minutes: int, reason: str) -> bool:
    """Raise the guild's verification level for a while, then put it back.

    Raising verification gates who can speak, which is what stops a raid; channel
    overwrites would need a snapshot of every channel to undo safely.
    """
    previous = int(guild.verification_level.value)
    if previous >= discord.VerificationLevel.highest.value:
        return False
    try:
        await guild.edit(verification_level=discord.VerificationLevel.highest, reason=reason)
    except (discord.Forbidden, discord.HTTPException):
        logger.warning("Could not start a lockdown in guild %s", guild.id)
        return False

    until = datetime.now(UTC) + timedelta(minutes=max(5, int(minutes)))
    db_kv_set(
        f"lockdown:{guild.id}",
        json.dumps({"previous": previous, "until": until.isoformat()}),
    )
    asyncio.create_task(_lockdown_expiry(guild, previous, until))
    return True


async def _lockdown_expiry(guild: discord.Guild, previous_level: int, until: datetime) -> None:
    delay = (until - datetime.now(UTC)).total_seconds()
    try:
        await asyncio.sleep(max(0.0, delay))
    except asyncio.CancelledError:
        return
    await _lift_lockdown(guild, previous_level)


def resume_lockdowns() -> None:
    """Re-arm lockdowns that were still running when the bot last stopped."""
    rows = []
    with with_db() as conn:
        rows = conn.execute(
            "SELECT key, value FROM kv_store WHERE key LIKE 'lockdown:%' AND value != ''"
        ).fetchall()
    for row in rows:
        try:
            state = json.loads(row["value"])
            guild_id = int(str(row["key"]).split(":", 1)[1])
            previous = int(state["previous"])
            until = datetime.fromisoformat(str(state["until"]))
        except (ValueError, KeyError, TypeError):
            continue
        guild = bot.get_guild(guild_id)
        if guild is None:
            continue
        if until <= datetime.now(UTC):
            asyncio.create_task(_lift_lockdown(guild, previous))
        else:
            asyncio.create_task(_lockdown_expiry(guild, previous, until))


async def apply_join_guard(member: discord.Member) -> bool:
    """Shared ban list, then the raid rules. True when the join was actioned."""
    guild = member.guild
    with with_db() as conn:
        banned = get_shared_ban(conn, member.id)
    if banned:
        try:
            await guild.ban(member, reason=f"Shared ban list: {banned['reason']}")
        except (discord.Forbidden, discord.HTTPException):
            logger.warning("Could not ban %s from the shared list in guild %s", member.id, guild.id)
        return True

    config = load_raid_config(guild.id)
    if not config.enabled:
        return False

    age_hours = (discord.utils.utcnow() - member.created_at).total_seconds() / 3600
    verdict = evaluate_join(
        join_tracker, config, guild_id=guild.id, account_age_hours=age_hours
    )
    if verdict is None:
        return False

    locked = False
    if verdict.code == RAID and config.auto_lockdown:
        locked = await _start_lockdown(
            guild, config.lockdown_minutes, f"Raid guard: {verdict.detail}"
        )

    quarantined = False
    if config.quarantine_role_id:
        role = guild.get_role(config.quarantine_role_id)
        if role is not None:
            try:
                await member.add_roles(role, reason=f"Raid guard: {verdict.detail}")
                quarantined = True
            except (discord.Forbidden, discord.HTTPException):
                logger.warning("Could not quarantine %s in guild %s", member.id, guild.id)

    await send_moderation_log(
        guild,
        bot.user,
        "raid_guard",
        target=member,
        reason=verdict.detail,
        details=", ".join(
            part
            for part in (
                "quarantined" if quarantined else "",
                "lockdown started" if locked else "",
            )
            if part
        )
        or "flagged",
    )
    return True


# Actions that already have a dedicated gateway handler posting a richer message.
# Mirroring them here as well is what produced two log lines per invite, per channel
# and per role: one "Server Event" and one "Audit" describing the same action.
AUDIT_MIRROR_DEDICATED_ACTIONS = frozenset(
    {
        "invite_create",
        "channel_create",
        "role_create",
    }
)


def audit_action_has_dedicated_handler(action) -> bool:
    """True when a dedicated handler already reports this audit action."""
    name = getattr(action, "name", None) or str(action or "")
    return str(name).strip().lower() in AUDIT_MIRROR_DEDICATED_ACTIONS


@bot.event
async def on_audit_log_entry_create(entry: discord.AuditLogEntry):
    """Mirror audit-log entries into the server's log channel.

    Scoped to the guild the entry belongs to: a channel is only used when it is a
    member of that same guild, so a misconfigured id can never leak one server's
    activity into another server's log channel. Actions with a dedicated handler
    are skipped, because that handler has already posted them.
    """
    guild = entry.guild
    if guild is None or not is_managed_guild_id(guild.id):
        return
    if audit_action_has_dedicated_handler(entry.action):
        logger.debug(
            "Audit mirror skipped %s in guild %s: a dedicated handler reports it",
            entry.action,
            guild.id,
        )
        return
    channel_id = get_effective_logging_channel_id(guild.id)
    if channel_id <= 0:
        return
    channel = guild.get_channel(channel_id)
    if channel is None:
        return
    channel_guild_id = int(getattr(getattr(channel, "guild", None), "id", 0) or 0)
    if channel_guild_id != int(guild.id):
        logger.warning(
            "Refusing to mirror audit entry %s: channel %s belongs to guild %s, not %s",
            entry.action,
            channel_id,
            channel_guild_id,
            guild.id,
        )
        return
    actor = f"{entry.user} (`{entry.user.id}`)" if entry.user else "unknown"
    target = ""
    if entry.target is not None:
        target = f" on {entry.target}"
    reason = f" — {entry.reason}" if entry.reason else ""
    try:
        await channel.send(
            f"**Audit:** {entry.action.name}{target} by {actor}{reason}"[:1900],
            allowed_mentions=discord.AllowedMentions.none(),
        )
    except (discord.Forbidden, discord.HTTPException):
        logger.warning("Could not mirror audit entry %s in guild %s", entry.action, guild.id)


class ReportActionView(discord.ui.View):
    """Buttons on a report: delete the message, timeout, ban, or ignore it."""

    def __init__(self, *, guild_id: int, target_id: int, channel_id: int = 0, message_id: int = 0):
        super().__init__(timeout=86400)
        self.guild_id = guild_id
        self.target_id = target_id
        self.reported_channel_id = channel_id
        self.reported_message_id = message_id

    async def _moderator(self, interaction: discord.Interaction) -> bool:
        if _moderation_actor_allowed(interaction):
            return True
        await interaction.response.send_message(
            "❌ Only moderators can act on a report.", ephemeral=True
        )
        return False

    async def _finish(self, interaction: discord.Interaction, note: str):
        for child in self.children:
            child.disabled = True
        try:
            await interaction.response.edit_message(view=self)
        except discord.HTTPException:
            pass
        await interaction.followup.send(note, ephemeral=True)

    @discord.ui.button(label="Delete message", style=discord.ButtonStyle.secondary)
    async def delete_message(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await self._moderator(interaction):
            return
        if not self.reported_message_id:
            await interaction.response.send_message(
                "❌ This report did not include a message, so there is nothing to delete.",
                ephemeral=True,
            )
            return
        channel = interaction.guild.get_channel(self.reported_channel_id) or interaction.channel
        try:
            message = await channel.fetch_message(self.reported_message_id)
            await message.delete()
        except (discord.NotFound, discord.Forbidden, discord.HTTPException):
            await interaction.response.send_message(
                "❌ That message is already gone, or I cannot delete it.", ephemeral=True
            )
            return
        await self._finish(interaction, "✅ Message deleted.")

    @discord.ui.button(label="Timeout 10m", style=discord.ButtonStyle.primary)
    async def timeout_member(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await self._moderator(interaction):
            return
        guild = interaction.guild
        member = guild.get_member(self.target_id)
        if member is None:
            await interaction.response.send_message("❌ That member is no longer here.", ephemeral=True)
            return
        allowed, refusal = validate_moderation_target(interaction.user, member, guild.me)
        if not allowed:
            await interaction.response.send_message(refusal, ephemeral=True)
            return
        try:
            await member.timeout(
                discord.utils.utcnow() + timedelta(minutes=10), reason=f"Report action by {interaction.user}"
            )
        except (discord.Forbidden, discord.HTTPException):
            await interaction.response.send_message("❌ I cannot time that member out.", ephemeral=True)
            return
        await self._finish(interaction, "✅ Member timed out for 10 minutes.")

    @discord.ui.button(label="Ban", style=discord.ButtonStyle.danger)
    async def ban_member(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await self._moderator(interaction):
            return
        guild = interaction.guild
        member = guild.get_member(self.target_id)
        if member is None:
            await interaction.response.send_message("❌ That member is no longer here.", ephemeral=True)
            return
        allowed, refusal = validate_moderation_target(interaction.user, member, guild.me)
        if not allowed:
            await interaction.response.send_message(refusal, ephemeral=True)
            return
        try:
            await member.ban(reason=f"Report action by {interaction.user}", delete_message_seconds=86400)
        except (discord.Forbidden, discord.HTTPException):
            await interaction.response.send_message("❌ I cannot ban that member.", ephemeral=True)
            return
        await self._finish(interaction, "✅ Member banned.")

    @discord.ui.button(label="Ignore", style=discord.ButtonStyle.secondary)
    async def ignore_report(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await self._moderator(interaction):
            return
        await self._finish(interaction, "Ignored.")


# --------------------------------------------------------------------------- #
#  Staff moderation commands
# --------------------------------------------------------------------------- #
# Warnings used to exist only as a side effect of the bad-word filter, so a moderator
# had no way to record a decision or to see one later. These commands write to the same
# tables the web panel reads, and every one of them is gated on a moderator role.


def _moderation_actor_allowed(interaction: discord.Interaction) -> bool:
    member = interaction.user
    if not isinstance(member, discord.Member):
        return False
    return has_moderator_access(member) or has_admin_access(member)


async def _require_moderator(interaction: discord.Interaction, command_key: str) -> bool:
    """Authorise through the per-guild command permissions, not a hardcoded role check.

    The default policy for these keys is moderator roles, so the behaviour is unchanged
    out of the box -- but an administrator can now disable a command or narrow it to
    custom roles from Command Permissions, which a role check would have ignored.
    """
    return await ensure_interaction_command_access(interaction, command_key)


async def _dm_member(member: discord.Member, text: str) -> bool:
    try:
        await member.send(text)
        return True
    except (discord.Forbidden, discord.HTTPException):
        return False


@tree.command(name="warn", description="Record a warning against a member")
@app_commands.describe(member="Member to warn", reason="Why, in one line")
async def warn_slash(interaction: discord.Interaction, member: discord.Member, reason: str):
    if not await _require_moderator(interaction, "warn"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    if member.bot:
        await interaction.response.send_message("❌ Bots cannot be warned.", ephemeral=True)
        return
    reason_text = str(reason or "").strip()
    if not reason_text:
        await interaction.response.send_message("❌ A reason is required.", ephemeral=True)
        return

    with with_db(commit=True) as conn:
        case_id = add_warning(
            conn,
            interaction.guild.id,
            member.id,
            reason=reason_text,
            moderator=str(interaction.user),
        )

    delivered = await _dm_member(
        member,
        f"You received a warning in **{interaction.guild.name}**: {reason_text}\n"
        f"Case #{case_id}. If you think this is wrong, reply to the moderators.",
    )
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "warn",
        target=member,
        reason=reason_text,
        details=f"case #{case_id}; DM {'sent' if delivered else 'blocked'}",
    )
    await interaction.response.send_message(
        f"✅ Warning **#{case_id}** recorded for {member.mention}."
        + ("" if delivered else " (Their DMs are closed, so they were not notified.)"),
        ephemeral=True,
    )


@tree.command(name="warnings", description="List a member's active warnings")
@app_commands.describe(member="Member to look up")
async def warnings_slash(interaction: discord.Interaction, member: discord.Member):
    if not await _require_moderator(interaction, "warnings"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db() as conn:
        warnings = list_warnings(conn, interaction.guild.id, member.id)

    if not warnings:
        await interaction.response.send_message(
            f"✅ {member.mention} has no active warnings.", ephemeral=True
        )
        return

    lines = [f"**{len(warnings)} active warning(s) for {member.mention}**"]
    for warning in warnings[:15]:
        reason = warning["reason"] or warning["matched_term"] or warning["type"]
        lines.append(f"• `#{warning['case_id']}` {warning['created_at'][:10]} — {reason}")
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@tree.command(name="clearwarnings", description="Clear one warning, or all of them")
@app_commands.describe(member="Member whose warnings to clear", case="Case number to clear; omit for all")
async def clearwarnings_slash(
    interaction: discord.Interaction, member: discord.Member, case: int | None = None
):
    if not await _require_moderator(interaction, "clearwarnings"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db(commit=True) as conn:
        cleared = clear_warnings(conn, interaction.guild.id, member.id, case_id=case)

    if not cleared:
        await interaction.response.send_message(
            "ℹ️ Nothing to clear for that member.", ephemeral=True
        )
        return
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "clearwarnings",
        target=member,
        reason=f"cleared {cleared} warning(s)" + (f" (case #{case})" if case else ""),
    )
    await interaction.response.send_message(
        f"✅ Cleared {cleared} warning(s) for {member.mention}.", ephemeral=True
    )


@tree.command(name="note", description="Attach a staff note to a member")
@app_commands.describe(member="Member the note is about", text="The note")
async def note_slash(interaction: discord.Interaction, member: discord.Member, text: str):
    if not await _require_moderator(interaction, "note"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    note_text = str(text or "").strip()
    if not note_text:
        await interaction.response.send_message("❌ A note cannot be empty.", ephemeral=True)
        return
    with with_db(commit=True) as conn:
        note_id = add_note(
            conn, interaction.guild.id, member.id, note=note_text, author=str(interaction.user)
        )
    await interaction.response.send_message(
        f"✅ Note **#{note_id}** saved for {member.mention}.", ephemeral=True
    )


@tree.command(name="notes", description="Show a member's staff notes")
@app_commands.describe(member="Member to look up")
async def notes_slash(interaction: discord.Interaction, member: discord.Member):
    if not await _require_moderator(interaction, "notes"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db() as conn:
        notes = list_notes(conn, interaction.guild.id, member.id)
    if not notes:
        await interaction.response.send_message(f"ℹ️ No notes for {member.mention}.", ephemeral=True)
        return
    lines = [f"**Notes for {member.mention}**"]
    for note in notes[:15]:
        lines.append(f"• `#{note['id']}` {note['created_at'][:10]} — {note['note']}")
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@tree.command(name="delnote", description="Delete one staff note from a member")
@app_commands.describe(member="Member the note is about", note_id="Note number from /notes")
async def delnote_slash(interaction: discord.Interaction, member: discord.Member, note_id: int):
    if not await _require_moderator(interaction, "delnote"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db(commit=True) as conn:
        deleted = delete_note(conn, interaction.guild.id, member.id, note_id)
    if not deleted:
        await interaction.response.send_message(
            f"❌ Note #{note_id} was not found for {member.mention}.", ephemeral=True
        )
        return
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "delete_note",
        target=member,
        reason=f"deleted note #{note_id}",
    )
    await interaction.response.send_message(
        f"✅ Deleted note #{note_id} from {member.mention}.", ephemeral=True
    )


@tree.command(name="userinfo", description="Moderator overview of a member")
@app_commands.describe(member="Member to inspect")
async def userinfo_slash(interaction: discord.Interaction, member: discord.Member):
    if not await _require_moderator(interaction, "userinfo"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db() as conn:
        history = build_history(conn, interaction.guild.id, member.id)
    created = f"<t:{int(member.created_at.timestamp())}:f>" if member.created_at else "Unknown"
    joined = f"<t:{int(member.joined_at.timestamp())}:f>" if member.joined_at else "Unknown"
    timed_out = (
        f"<t:{int(member.timed_out_until.timestamp())}:f>"
        if member.timed_out_until and member.timed_out_until > discord.utils.utcnow()
        else "No"
    )
    roles = [role.mention for role in member.roles if role != interaction.guild.default_role]
    lines = [
        f"**User info — {member.mention}**",
        f"ID: `{member.id}`",
        f"Account created: {created}",
        f"Joined server: {joined}",
        f"Timed out until: {timed_out}",
        f"Top role: {member.top_role.mention}",
        f"Roles ({len(roles)}): {', '.join(roles[:10]) or 'none'}" + (" …" if len(roles) > 10 else ""),
        f"Active warnings: {int(history.get('active_warnings') or 0)}",
        f"Staff notes: {len(history.get('notes') or [])}",
    ]
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@tree.command(name="modqueue", description="Show open reports and appeals")
async def modqueue_slash(interaction: discord.Interaction):
    if not await _require_moderator(interaction, "modqueue"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db() as conn:
        reports = conn.execute(
            "SELECT id, reporter_id, target_id, reason, created_at FROM moderation_reports "
            "WHERE guild_id = ? AND status = 'open' ORDER BY id DESC LIMIT 10",
            (interaction.guild.id,),
        ).fetchall()
        appeals = conn.execute(
            "SELECT id, user_id, case_id, text, created_at FROM moderation_appeals "
            "WHERE guild_id = ? AND status = 'open' ORDER BY id DESC LIMIT 10",
            (interaction.guild.id,),
        ).fetchall()
    lines = ["**Moderation queue**"]
    if reports:
        lines.append("\n**Open reports**")
        for row in reports:
            lines.append(
                f"• Report #{row['id']} — <@{row['target_id']}> — {str(row['reason'] or 'no reason')[:120]}"
            )
    if appeals:
        lines.append("\n**Open appeals**")
        for row in appeals:
            lines.append(
                f"• Appeal #{row['id']} — case #{row['case_id']} — <@{row['user_id']}> — "
                f"{str(row['text'] or '')[:120]}"
            )
    if not reports and not appeals:
        lines.append("\nNo open reports or appeals.")
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@tree.command(name="history", description="Warnings, notes and actions for a member")
@app_commands.describe(member="Member to look up")
async def history_slash(interaction: discord.Interaction, member: discord.Member):
    if not await _require_moderator(interaction, "history"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db() as conn:
        history = build_history(conn, interaction.guild.id, member.id)
    await interaction.response.send_message(
        f"**History for {member.mention}**\n{format_history_text(history)}", ephemeral=True
    )


@tree.command(name="case", description="Show one moderation case by number")
@app_commands.describe(case="Case number")
async def case_slash(interaction: discord.Interaction, case: int):
    if not await _require_moderator(interaction, "case"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    with with_db() as conn:
        record = get_case(conn, interaction.guild.id, case)
    if record is None:
        await interaction.response.send_message(f"❌ Case #{case} was not found.", ephemeral=True)
        return
    state = "cleared" if record["cleared_at"] else "active"
    lines = [
        f"**Case #{record['case_id']}** ({state})",
        f"Member: <@{record['user_id']}> (`{record['user_id']}`)",
        f"When: {record['created_at'][:19].replace('T', ' ')}",
        f"Type: {record['type']}",
        f"Reason: {record['reason'] or record['matched_term'] or '—'}",
        f"By: {record['moderator'] or '—'}",
    ]
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@tree.command(name="reason", description="Edit the reason on a case")
@app_commands.describe(case="Case number", text="The corrected reason")
async def reason_slash(interaction: discord.Interaction, case: int, text: str):
    if not await _require_moderator(interaction, "reason"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    reason_text = str(text or "").strip()
    if not reason_text:
        await interaction.response.send_message("❌ A reason is required.", ephemeral=True)
        return
    with with_db(commit=True) as conn:
        updated = update_case_reason(
            conn, interaction.guild.id, case, reason=reason_text, editor=str(interaction.user)
        )
    if not updated:
        await interaction.response.send_message(f"❌ Case #{case} was not found.", ephemeral=True)
        return
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "case_reason_edit",
        reason=f"case #{case}: {reason_text}",
    )
    await interaction.response.send_message(
        f"✅ Case #{case} reason updated. The previous text is kept in the record.", ephemeral=True
    )


@tree.command(name="softban", description="Ban, delete recent messages, then unban")
@app_commands.describe(
    member="Member to softban",
    reason="Why",
    days="Days of messages to delete (0-7)",
)
async def softban_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    reason: str = "No reason given",
    days: int = 1,
):
    if not await _require_moderator(interaction, "softban"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    me = interaction.guild.me
    if me is None or not me.guild_permissions.ban_members:
        await interaction.response.send_message(
            "❌ I need the Ban Members permission to softban.", ephemeral=True
        )
        return
    allowed, refusal = validate_moderation_target(interaction.user, member, me)
    if not allowed:
        await interaction.response.send_message(refusal, ephemeral=True)
        return

    delete_days = max(0, min(int(days), 7))
    reason_text = str(reason or "No reason given").strip() or "No reason given"
    await interaction.response.defer(ephemeral=True)
    try:
        await interaction.guild.ban(
            member,
            reason=f"Softban by {interaction.user}: {reason_text}",
            delete_message_seconds=delete_days * 86400,
        )
        await interaction.guild.unban(
            discord.Object(id=member.id), reason=f"Softban release: {reason_text}"
        )
    except discord.Forbidden:
        await interaction.followup.send("❌ Discord refused the ban.", ephemeral=True)
        return
    except discord.HTTPException as exc:
        logger.exception("Softban failed for %s", member.id)
        await interaction.followup.send(f"❌ Discord error: {exc}", ephemeral=True)
        return

    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "softban",
        target=member,
        reason=reason_text,
        details=f"deleted {delete_days} day(s) of messages",
    )
    await interaction.followup.send(
        f"✅ Softbanned {member.mention} and deleted {delete_days} day(s) of messages.",
        ephemeral=True,
    )


@tree.command(name="slowmode", description="Set a channel's slowmode")
@app_commands.describe(seconds="Seconds between messages (0 disables)", channel="Channel; defaults to this one")
async def slowmode_slash(
    interaction: discord.Interaction,
    seconds: int,
    channel: discord.TextChannel | None = None,
):
    if not await _require_moderator(interaction, "slowmode"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    target = channel or interaction.channel
    if not isinstance(target, discord.TextChannel):
        await interaction.response.send_message("❌ Choose a text channel.", ephemeral=True)
        return
    value = max(0, min(int(seconds), 21600))
    try:
        await target.edit(slowmode_delay=value, reason=f"Slowmode by {interaction.user}")
    except discord.Forbidden:
        await interaction.response.send_message(
            "❌ I need Manage Channels to change slowmode.", ephemeral=True
        )
        return
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "slowmode",
        reason=f"#{target.name} set to {value}s",
    )
    await interaction.response.send_message(
        f"✅ Slowmode in {target.mention} set to {value}s.", ephemeral=True
    )


async def _set_channel_lock(
    interaction: discord.Interaction, channel: discord.TextChannel | None, locked: bool, reason: str
):
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    target = channel or interaction.channel
    if not isinstance(target, discord.TextChannel):
        await interaction.response.send_message("❌ Choose a text channel.", ephemeral=True)
        return
    # set_permissions replaces the whole overwrite, so read it first: a channel that
    # hides itself from @everyone must stay hidden after a lock or an unlock.
    overwrite = target.overwrites_for(interaction.guild.default_role)
    overwrite.send_messages = False if locked else None
    try:
        await target.set_permissions(
            interaction.guild.default_role,
            overwrite=overwrite,
            reason=f"{'Lock' if locked else 'Unlock'} by {interaction.user}: {reason}",
        )
    except discord.Forbidden:
        await interaction.response.send_message(
            "❌ I need Manage Channels to lock or unlock a channel.", ephemeral=True
        )
        return
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "lock" if locked else "unlock",
        reason=f"#{target.name}: {reason}",
    )
    await interaction.response.send_message(
        f"✅ {target.mention} {'locked' if locked else 'unlocked'}.", ephemeral=True
    )


@tree.command(name="lock", description="Stop @everyone from posting in a channel")
@app_commands.describe(channel="Channel; defaults to this one", reason="Why")
async def lock_slash(
    interaction: discord.Interaction,
    channel: discord.TextChannel | None = None,
    reason: str = "No reason given",
):
    if not await _require_moderator(interaction, "lock"):
        return
    await _set_channel_lock(interaction, channel, True, str(reason or "No reason given"))


@tree.command(name="unlock", description="Let @everyone post in a channel again")
@app_commands.describe(channel="Channel; defaults to this one")
async def unlock_slash(
    interaction: discord.Interaction, channel: discord.TextChannel | None = None
):
    if not await _require_moderator(interaction, "unlock"):
        return
    await _set_channel_lock(interaction, channel, False, "unlocked")


def decode_message_reference(raw: str, default_channel_id: int) -> tuple[int, int]:
    """A message link or a bare message ID -> (channel_id, message_id).

    Returns (0, 0) when the text is not one of those, so the caller can refuse rather
    than filing a report against something that cannot be deleted later.
    """
    text = str(raw or "").strip()
    if not text:
        return (0, 0)
    if "/" in text:
        parts = [part for part in text.split("/") if part]
        if "channels" in parts:
            index = parts.index("channels")
            try:
                return (int(parts[index + 2]), int(parts[index + 3]))
            except (IndexError, ValueError):
                return (0, 0)
        return (0, 0)
    if text.isascii() and text.isdigit():
        return (int(default_channel_id), int(text))
    return (0, 0)


async def _file_report(
    interaction: discord.Interaction,
    *,
    member: discord.Member,
    reason: str,
    channel_id: int,
    message_id: int,
) -> tuple[bool, str]:
    """Store the report and post it with its action buttons."""
    guild = interaction.guild
    if guild is None:
        return False, "❌ This command only works in a server."

    channel_id_log = get_effective_logging_channel_id(guild.id)
    log_channel = guild.get_channel(channel_id_log) if channel_id_log > 0 else None
    if log_channel is None:
        return False, "❌ No moderation log channel is configured, so the report cannot be filed."

    reason_text = str(reason or "").strip()[:500] or "No reason given"
    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "INSERT INTO moderation_reports (guild_id, reporter_id, target_id, channel_id, "
            "message_id, reason, status, created_at) VALUES (?, ?, ?, ?, ?, ?, 'open', ?)",
            (
                guild.id,
                interaction.user.id,
                member.id,
                int(channel_id),
                int(message_id),
                reason_text,
                datetime.now(UTC).isoformat(),
            ),
        )
        report_id = int(cursor.lastrowid or 0)

    embed = discord.Embed(title=f"Report #{report_id}", description=reason_text, colour=discord.Color.orange())
    embed.add_field(name="Reported", value=f"{member.mention} (`{member.id}`)", inline=True)
    embed.add_field(name="By", value=interaction.user.mention, inline=True)
    if message_id:
        embed.add_field(name="Message", value=f"<#{channel_id}> / `{message_id}`", inline=False)
    view = ReportActionView(
        guild_id=guild.id,
        target_id=member.id,
        channel_id=int(channel_id),
        message_id=int(message_id),
    )
    try:
        await log_channel.send(embed=embed, view=view)
    except (discord.Forbidden, discord.HTTPException):
        return False, "❌ I could not post the report to the moderation channel."
    return True, f"✅ Report #{report_id} filed. The moderators will see it."


@tree.command(name="report", description="Report a message to the moderators")
@app_commands.describe(
    member="Who is being reported",
    reason="What happened",
    message="Message link or ID (optional, but the Delete button needs it)",
)
async def report_slash(
    interaction: discord.Interaction,
    member: discord.Member,
    reason: str,
    message: str = "",
):
    if not await ensure_interaction_command_access(interaction, "report"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    if member.id == interaction.user.id:
        await interaction.response.send_message("❌ You cannot report yourself.", ephemeral=True)
        return

    channel_id, message_id = decode_message_reference(message, interaction.channel_id or 0)
    if str(message or "").strip() and not message_id:
        await interaction.response.send_message(
            "❌ That is not a message link or ID.", ephemeral=True
        )
        return
    if message_id:
        source = interaction.guild.get_channel(channel_id)
        if source is None:
            await interaction.response.send_message(
                "❌ That message is not in this server.", ephemeral=True
            )
            return
        try:
            await source.fetch_message(message_id)
        except (discord.NotFound, discord.Forbidden, discord.HTTPException):
            await interaction.response.send_message(
                "❌ I cannot find that message.", ephemeral=True
            )
            return

    ok, note = await _file_report(
        interaction,
        member=member,
        reason=reason,
        channel_id=channel_id,
        message_id=message_id,
    )
    await interaction.response.send_message(note, ephemeral=True)


@tree.context_menu(name="Report Message")
async def report_message_context(interaction: discord.Interaction, message: discord.Message):
    """The same report, from the message itself, so the ID is never guessed."""
    if not await ensure_interaction_command_access(interaction, "report"):
        return
    if interaction.guild is None or message.guild is None:
        await interaction.response.send_message("❌ This only works in a server.", ephemeral=True)
        return
    if not isinstance(message.author, discord.Member):
        await interaction.response.send_message("❌ That author is not a member.", ephemeral=True)
        return
    if message.author.id == interaction.user.id:
        await interaction.response.send_message("❌ You cannot report yourself.", ephemeral=True)
        return
    ok, note = await _file_report(
        interaction,
        member=message.author,
        reason="Reported from the message menu",
        channel_id=message.channel.id,
        message_id=message.id,
    )
    await interaction.response.send_message(note, ephemeral=True)


@tree.command(name="appeal", description="Appeal a moderation case")
@app_commands.describe(case="The case number", text="Why the case should be reviewed")
async def appeal_slash(interaction: discord.Interaction, case: int, text: str):
    if not await ensure_interaction_command_access(interaction, "appeal"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    appeal_text = str(text or "").strip()[:1000]
    if not appeal_text:
        await interaction.response.send_message("❌ An appeal needs some text.", ephemeral=True)
        return

    # The appeal must reference a case that exists in *this* server.
    with with_db() as conn:
        found = conn.execute(
            "SELECT case_id FROM moderation_warnings WHERE guild_id = ? "
            "AND (case_id = ? OR (case_id = 0 AND id = ?)) LIMIT 1",
            (interaction.guild.id, int(case), int(case)),
        ).fetchone()
    if found is None:
        await interaction.response.send_message(
            f"❌ Case #{case} does not exist in this server.", ephemeral=True
        )
        return

    # No channel, no review: do not promise a moderator will see it.
    channel_id = get_effective_logging_channel_id(interaction.guild.id)
    channel = interaction.guild.get_channel(channel_id) if channel_id > 0 else None
    if channel is None:
        await interaction.response.send_message(
            "❌ No moderation channel is configured, so the appeal cannot be reviewed.",
            ephemeral=True,
        )
        return

    with with_db(commit=True) as conn:
        cursor = conn.execute(
            "INSERT INTO moderation_appeals (guild_id, user_id, case_id, text, status, created_at) "
            "VALUES (?, ?, ?, ?, 'open', ?)",
            (interaction.guild.id, interaction.user.id, int(case), appeal_text, datetime.now(UTC).isoformat()),
        )
        appeal_id = int(cursor.lastrowid or 0)

    try:
        await channel.send(
            f"**Appeal #{appeal_id}** for case #{case} by {interaction.user.mention}: {appeal_text}"[:1900],
            allowed_mentions=discord.AllowedMentions.none(),
        )
    except (discord.Forbidden, discord.HTTPException):
        await interaction.response.send_message(
            "❌ I could not post the appeal, so it was not filed.", ephemeral=True
        )
        return

    await interaction.response.send_message(
        f"✅ Appeal #{appeal_id} filed for case #{case}. A moderator will review it.", ephemeral=True
    )


@tree.command(name="shareban", description="Add a member to the shared ban list")
@app_commands.describe(member="Member to add", reason="Why")
async def shareban_slash(interaction: discord.Interaction, member: discord.Member, reason: str):
    if not await _require_moderator(interaction, "shareban"):
        return
    if interaction.guild is None:
        await interaction.response.send_message("❌ This command only works in a server.", ephemeral=True)
        return
    allowed, refusal = validate_moderation_target(interaction.user, member, interaction.guild.me)
    if not allowed:
        await interaction.response.send_message(refusal, ephemeral=True)
        return
    reason_text = str(reason or "").strip() or "No reason given"
    with with_db(commit=True) as conn:
        created = add_shared_ban(
            conn,
            member.id,
            reason=reason_text,
            added_by=str(interaction.user),
            guild_id=interaction.guild.id,
        )
    try:
        await interaction.guild.ban(
            member, reason=f"Shared ban list: {reason_text}", delete_message_seconds=86400
        )
    except (discord.Forbidden, discord.HTTPException):
        logger.warning("Could not ban %s locally while sharing the ban", member.id)
    await send_moderation_log(
        interaction.guild,
        interaction.user,
        "shareban",
        target=member,
        reason=reason_text,
        details="added" if created else "updated",
    )
    await interaction.response.send_message(
        f"✅ {member.mention} {'added to' if created else 'updated on'} the shared ban list.",
        ephemeral=True,
    )


@tree.command(name="unshareban", description="Remove a member from the shared ban list")
@app_commands.describe(user="User to remove")
async def unshareban_slash(interaction: discord.Interaction, user: discord.User):
    if not await _require_moderator(interaction, "unshareban"):
        return
    with with_db(commit=True) as conn:
        removed = remove_shared_ban(conn, user.id)
    await interaction.response.send_message(
        f"✅ Removed {user.mention} from the shared ban list." if removed
        else f"ℹ️ {user.mention} was not on the shared ban list.",
        ephemeral=True,
    )


@tree.command(name="sharedbans", description="Show the shared ban list")
async def sharedbans_slash(interaction: discord.Interaction):
    if not await _require_moderator(interaction, "sharedbans"):
        return
    with with_db() as conn:
        entries = list_shared_bans(conn, limit=25)
    if not entries:
        await interaction.response.send_message("ℹ️ The shared ban list is empty.", ephemeral=True)
        return
    lines = ["**Shared ban list**"]
    for entry in entries:
        lines.append(f"• <@{entry['user_id']}> — {entry['reason'] or 'no reason'} ({entry['added_by']})")
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


if __name__ == "__main__":
    start_web_admin_server()
    bot.run(TOKEN, log_handler=None)
