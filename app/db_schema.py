"""SQLite schema and data migration bootstrap for the Discord bot.

Kept out of bot.py so the large, write-once schema statement is isolated from
runtime command wiring. Call `initialize_database(conn, guild_id)` inside a
write transaction.
"""

from __future__ import annotations

import logging
import re

from app.member_links import ensure_member_links_schema
from app.reaction_roles_schema import ensure_reaction_roles_schema_locked
from app.role_access_schema import ensure_role_access_schema_locked

logger = logging.getLogger("invite_bot")


def initialize_database(conn, guild_id: int) -> None:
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

        CREATE TABLE IF NOT EXISTS reddit_account_stats (
            subreddit TEXT NOT NULL COLLATE NOCASE,
            author TEXT NOT NULL COLLATE NOCASE,
            post_count INTEGER NOT NULL DEFAULT 0,
            reply_count INTEGER NOT NULL DEFAULT 0,
            last_activity_at INTEGER NOT NULL DEFAULT 0,
            collected_at TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'arctic_shift',
            PRIMARY KEY (subreddit, author)
        );

        CREATE TABLE IF NOT EXISTS reminders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            guild_id INTEGER NOT NULL DEFAULT 0,
            channel_id INTEGER NOT NULL DEFAULT 0,
            user_id INTEGER NOT NULL,
            message TEXT NOT NULL,
            due_at TEXT NOT NULL,
            repeat_interval TEXT NOT NULL DEFAULT 'once',
            deliver_dm INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            sent_at TEXT NOT NULL DEFAULT '',
            active INTEGER NOT NULL DEFAULT 1
        );

        CREATE INDEX IF NOT EXISTS idx_reminders_active_due
            ON reminders(active, due_at);

        CREATE INDEX IF NOT EXISTS idx_reminders_guild_user
            ON reminders(guild_id, user_id);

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
        CREATE INDEX IF NOT EXISTS idx_reddit_account_stats_posts
            ON reddit_account_stats(subreddit, post_count DESC);
        CREATE INDEX IF NOT EXISTS idx_reddit_account_stats_replies
            ON reddit_account_stats(subreddit, reply_count DESC);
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
        (guild_id,),
    )
    conn.execute(
        "UPDATE invite_roles SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE reaction_roles SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE tag_responses SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE command_permissions SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE reddit_feed_subscriptions SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE actions SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE youtube_subscriptions SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE member_activity_summary SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE member_activity_recent_hourly SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
    conn.execute(
        "UPDATE member_activity_seen_messages SET guild_id = ? WHERE guild_id = 0",
        (guild_id,),
    )
