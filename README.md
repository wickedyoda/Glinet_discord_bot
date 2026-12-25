# GL.iNet UnOfficial Discord Bot

<p align="center">
  <img src="./assets/images/glinet-bot-round.png" alt="GL.iNet Bot Logo (Round)" width="250" />
</p>

Discord bot for GL.iNet community operations under the public `GL.iNet UnOfficial Discord Bot` name, with invite/code role access, moderation tools, search helpers, firmware/YouTube/LinkedIn/beta-program monitoring, member-activity analytics, utility commands, role-tier ticket handling, Discourse forum integration, and a secured multi-guild web admin GUI.

- Install / invite link: [Add GL.iNet UnOfficial Discord Bot to your server](https://discord.com/oauth2/authorize?client_id=1390519966050291734)

## Documentation

- Installation: [`docs-installation/install.md`](./docs-installation/install.md)
- Setup: [`docs-installation/setup.md`](./docs-installation/setup.md)
- Wiki home: [`wiki/Home.md`](./wiki/Home.md)
- GitHub wiki: [https://github.com/wickedyoda/Glinet_discord_bot/wiki](https://github.com/wickedyoda/Glinet_discord_bot/wiki)

## Quick Start

1. Install dependencies and copy env template:
   - `cp .env.example .env`
2. Set required values in `.env`:
   - `DISCORD_TOKEN`
   - `GUILD_ID`
   - `WEB_ADMIN_DEFAULT_PASSWORD` on first boot
3. Start with Docker Compose:
   - `docker compose up -d --build`
4. Open the web GUI:
   - `http://localhost:8080`
   - `https://localhost:8081`

If the bot starts with no TLS material, it generates a self-signed certificate in `${DATA_DIR}/ssl/`. Replace those files with your own certificate and key if you need browser-trusted HTTPS.

## Runtime Data and Logs

- Primary DB: `${DATA_DIR}/bot_data.db`
- App log: `${LOG_DIR}/bot.log`
- Bot channel mirror log: `${LOG_DIR}/bot_log.log`
- Error log used by `/logs`: `${LOG_DIR}/container_errors.log`
- Web GUI interaction audit log: `${LOG_DIR}/web_gui_audit.log`

Defaults:
- `DATA_DIR=data`
- `LOG_DIR=/logs`
- `LOG_HARDEN_FILE_PERMISSIONS=true`
- `LOG_RETENTION_DAYS=30`
- `LOG_ROTATION_INTERVAL_DAYS=1`

## Security

- No public web signup; web users are admin-created.
- Password policy and 90-day password rotation are enforced.
- CSRF and session hardening are enabled by default.
- Member-activity identity fields are encrypted at rest. Set `MEMBER_ACTIVITY_ENCRYPTION_KEY` for external key management, or let the bot generate `${DATA_DIR}/member_activity.key`.
- Security controls and hardening checklist: `wiki/Security-Hardening.md`

## Discourse Forum Integration

The bot integrates with GL.iNet Discourse forums (e.g., `https://forum.gl-inet.com/`). Integration is configurable **per guild** — each Discord server can independently enable or disable Discourse features.

**Web Admin interface:**
- `/admin/discourse` — configure Discourse integration settings (base URL, API key, username, profile, timeout, features, enabled state)
- `/admin/discourse/viewer` — **read-only forum viewer** showing live categories, recent topics, and a search page
- `/admin/discourse/viewer/search?q=...` — search the Discourse forum
- `/admin/discourse/viewer/api/categories` and `/admin/discourse/viewer/api/topics` — backing AJAX endpoints
- `/admin/discourse-activity` — staff posts, reply times and coverage per window, with **Download Activity Export** for the table as CSV (`/admin/discourse-activity/export?days=90`, columns `rank,username,posts,topics,handled,mean_reply_seconds`)

**Forum permissions.** Every forum page and endpoint lives in the `discourse` area, which only the Owner group holds. `GL.iNet Read Only`, `GL.iNet RW`, `Guild Admin` and `Read Only` do **not** include it: those roles are scoped to the Discord server, and the forum reports name forum staff and their response times. An owner can grant `discourse.read` to a custom group deliberately; it is never a side effect of reading Discord activity.

**Discord commands:**
- `/search_forum` — search the Discourse forum
- `/forum_categories` — browse forum categories
- `/view_topic` — view a specific topic
- `/register forum_username:<name>` — link your Discord account to your forum account, so Discord messages and forum posts are counted against one member. The account must exist on the forum **and** carry the caller's Discord ID in its About Me field, which only the account's owner can edit; one forum account per member, and one member per forum account, enforced by the database.
- `/unregister` — remove that link (the counts themselves are kept)
- `/link pending`, `/link approve`, `/link reject` — moderator review of the requests above
- `/link map member forum_username` — staff mapping for pairs whose names differ, e.g. a Discord handle against a forum name
- `/link suggest` — propose pairs where the two names match, so the queue is not the only route

Bulk mapping for the first pass (existing staff and regulars):

```
python scripts/member_links_bulk.py --csv links.csv --guild-id <server id>            # dry run
python scripts/member_links_bulk.py --csv links.csv --guild-id <server id> --apply    # write
```

The CSV is `discord_id,forum_username`, header optional. Each account is looked up on the forum unless `--no-verify` is given; conflicts and bad rows are reported and skipped, and the exit code is non-zero when any were found.

**Environment variables:**
- `FORUM_BASE_URL` — Discourse base URL
- `FORUM_API_KEY` — optional Discourse API key
- `FORUM_API_USERNAME` — optional Discourse API username
- `FORUM_MAX_RESULTS` — max results per search
- `FORUM_REQUEST_TIMEOUT_SECONDS` — request timeout

Detailed documentation: [`wiki/Discourse-Integration.md`](./wiki/Discourse-Integration.md)

## Freshdesk Ticket Viewer & Creation

The bot provides integrated Freshdesk support for viewing and creating tickets from both the Discord bot and the Web Admin GUI.

**Web Admin interface:**
- `/admin/freshdesk/viewer` — read-only Freshdesk ticket viewer with search, category browser, and ticket detail view
- `/admin/freshdesk/viewer` also includes a "Freshdesk Command Permissions" panel for role-based access control
- `/admin/command-permissions` — manage role restrictions per Freshdesk command
- `/admin/freshdesk/settings` — configure Freshdesk integration settings

**Discord commands:**
| Command | Description |
|---|---|
| `/freshdesk-search query:<query>` | Search tickets (e.g. `status:2`, `priority:4`) |
| `/freshdesk-ticket ticket_id:<id>` | View a ticket by ID |
| `/freshdesk-categories` | List knowledge-base solution categories |
| `/freshdesk-create` | Create a new ticket via modal (Name, Email, Subject, Message) |

**Environment variables:**
- `FRESHDESK_ENABLED` — Enable Freshdesk integration (`true`/`false`)
- `FRESHDESK_BASE_URL` — Freshdesk root URL (auto-derived from `FRESHDESK_DOMAIN`)
- `FRESHDESK_DOMAIN` — Freshdesk domain (e.g. `glinetservice.freshdesk.com`)
- `FRESHDESK_API_KEY` — Read/write API key
- `FRESHDESK_POLL_INTERVAL_SECONDS` — Sync interval (default: 300)
- `FRESHDESK_TICKET_TARGET_CHANNEL_ID` — Channel for ticket webhook messages

Role-based restrictions are configured in the Web Admin GUI's Freshdesk Viewer or Command Permissions pages.

## Reddit Auto-Responder

The bot can automatically post replies as comments on Reddit submissions that match configurable keyword patterns. This is a **web-GUI-only** feature — all management is done through the Web Admin interface under `/admin/reddit-auto-responds`.

**Web Admin interface (requires login):**
- `/admin/reddit-auto-responds` — manage auto-respond rules (add, edit, toggle enable/disable, delete)
- Each rule defines a subreddit, a regex keyword pattern, and a response template with variable substitution (`{title}`, `{author}`, `{subreddit}`, `{{post_id}}`, `{{post_link}}`)
- Runtime status shown per rule: last matched post, last reply timestamp, last error
- Status bar shows whether Reddit OAuth is configured and auto-reply is enabled

**Requirements:**
- `REDDIT_AUTO_REPLY_ENABLED=true` — enables the auto-responder feature
- `REDDIT_CLIENT_ID`, `REDDIT_CLIENT_SECRET` — Reddit OAuth2 app credentials (create a "Script" app at https://www.reddit.com/prefs/apps)
- `REDDIT_USERNAME`, `REDDIT_PASSWORD` — Reddit account credentials for the bot account

**How it works:**
1. On each Reddit feed polling cycle, the bot checks all enabled auto-respond rules
2. For each rule, it fetches new posts from the subreddit and matches the keyword pattern against post titles
3. When a match is found, the bot posts a comment using the response template
4. Posted comments prevent duplicate replies via a seen-post tracking table
5. The rule's runtime status (last matched, last replied, last error) is updated in a single DB write per run

**Security notes:**
- OAuth credentials are stored as environment variables only — never committed to git
- Comments are posted from the linked Reddit account
- Rate limiting is handled automatically with exponential backoff
- Auth errors automatically disable the affected rule

Detailed documentation: [`wiki/Reddit-Auto-Responder.md`](./wiki/Reddit-Auto-Responder.md)

## Repository Layout

- `bot.py` and `web_admin.py` — Discord bot and Flask admin entrypoints.
- `app/web/` — admin page renderers, form handlers, callbacks, layout template, and route blueprints.
- `app/moderation/` — automod, escalation, raid guard, shared bans, honeypot, and staff moderation tools.
- `app/discourse/` — Discourse API, announcements, stats, query, and forum monitor.
- `app/reddit/` — Reddit API client and activity reporting.
- `app/irc/` — IRC bridge service, store, models, and client.
- `scripts/` — standalone operational and harvesting tools.
- `tests/` — pytest suite; `docs/` and `wiki/` — reference documentation.

## Reddit Activity Report

`scripts/reddit_activity.py` reports what named Reddit accounts have been doing in a subreddit — comments, threads opened, distinct threads touched, direct replies to threads, and how long after a thread was posted the reply landed. It is read-only and needs no credentials.

```bash
# default: the eight GL.iNet staff accounts, r/GlInet, last 30 days
python scripts/reddit_activity.py

# any accounts, shorter window, files out
python scripts/reddit_activity.py --users WillQiu,GL-Miles --days 7 \
    --csv users.csv --threads-csv threads.csv --json report.json
```

- `--users` — comma-separated usernames (`u/` prefix accepted). Defaults to `REDDIT_TRACKED_USERS` if set, otherwise the staff list in `app/reddit/activity.py`: `WillQiu`, `Inevitable-Yak1688`, `Lumpy-Account-485`, `ThaliaTan`, `OkResolution3937`, `GL-Miles`, `GLiNet_WiFi`, `SpecialistForever275`.
- `--subreddit` (default `GlInet`), `--days` (default 30).
- `--csv` — per-account table: `username,comments,posts,threads_engaged,top_level_replies,median_reply_minutes,first_activity_utc,last_activity_utc`. `top_level_replies` counts comments posted directly to a thread (the "responded" count; nested replies are counted in `comments` only). `median_reply_minutes` is the median of minutes from thread creation to the account's direct reply, over replies whose thread record could be read.
- `--threads-csv` — per-thread table, fastest response first: `thread_id,title,thread_author,created_utc,permalink,answered_by,first_reply_utc,response_minutes,tracked_replies`. `response_minutes` runs from thread creation to the first comment by any tracked account in that thread (blank when the thread record could not be read); `tracked_replies` counts comments in the thread by tracked accounts, not the thread's total comment count.
- `--json` — the full payload.

**Data source.** Reddit's own endpoints refuse datacenter IPs (HTTP 403), so the report reads the public Arctic Shift archive (`arctic-shift.photon-reddit.com`) with a browser User-Agent. That archive throttles: an overloaded query answers HTTP 422 `Timeout. Maybe slow down a bit`, and a dropped response carries `data: null`. Both are retried with backoff (5 attempts, 10s steps), and an exhausted retry budget exits 1 with an error — it never reports throttling as "no activity". Requests are paced at 3s, so a run over eight accounts takes a minute or two.

## Reddit Account Counts

`reddit_account_stats` stores aggregate per-account counts only: posts, replies (comments), latest activity timestamp, collection time, and source. There is no post/comment body archive or FTS index.

```bash
# Refresh the named staff accounts
python scripts/reddit_account_stats.py --tracked

# Scan the whole subreddit window for the overall top 25
python scripts/reddit_account_stats.py --top-scan --days 30 --top 25

# Read one account
python scripts/reddit_account_stats.py --account WillQiu
```

- Specific-account lookup is the `(subreddit, author COLLATE NOCASE)` primary key.
- The top-25 query ranks `post_count + reply_count` descending; limit accepts 1–500.
- `--top-scan` pages both Arctic Shift posts and comments for the full window. It is deliberately expensive and raises instead of returning a truncated leaderboard if the page ceiling is reached.
- `REDDIT_TRACKED_USERS` overrides the default named-account list, same as the activity script.

## Contributing

Use complete commit and PR descriptions for all changes.

- Contributor guide: `CONTRIBUTING.md`

## License

- License text: `LICENSE`
- Additional rights/policy summary: `LICENSE.md`

## Maintainer

Created and maintained by [WickedYoda](https://wickedyoda.com)

Support Discord: [https://discord.gg/m6UjX6UhKe](https://discord.gg/m6UjX6UhKe)
