# Changelog

All notable changes to this project are documented in this file.

## [2026-12-29] - Reaction Role Legacy Emoji Keys and Deleted-Message Cleanup

### Fixed
- Mappings saved before shortcode resolution stored the typed shortcode as the
  emoji key (`unicode::thumbsup:`), while a real reaction arrives as `unicode:👍`,
  so those rows never matched and the role was never granted. Schema init now
  resolves legacy keys to the real emoji (`migrate_legacy_reaction_role_emoji_keys`)
  and drops the legacy row when an equivalent resolved row already exists.
- Reaction-role mappings are now pruned when their Discord message is deleted
  (`on_raw_message_delete` / `on_raw_bulk_message_delete`), so a deleted menu no
  longer lingers in the web admin.

### Verified
- Full suite: 1008 passed (8 new tests); ruff check clean.

## [2026-12-26] - Personal Reminder Command

### Added
- `/reminder` slash command group with `create`, `list`, and `cancel` subcommands.
- `create` options: `message`, `when` (relative like `10m`/`2h`/`1d`/`1w` or UTC
  date/time), `repeat` (once/daily/weekly), `channel`, and `dm`.
- `list` accepts an optional `page` number and shows 10 reminders per page so every
  active reminder remains discoverable and cancellable.
- Reminder delivery keeps cancellations in force, restricts channel mentions to the
  reminder owner, retries transient Discord API failures, and only deactivates on
  permanent target failures.
- `reminders` table with due/user indexes and a 30-second delivery loop in the bot.
- Reminder delivery supports channel posts with an allowed user ping, DMs, repeating
  schedules, and automatic deactivation when a target is unavailable.
- Default command permission metadata added as a public command in both permission
  tables; documented in the Command Reference.

### Verified
- Reminder parser/store/command-permission tests: 11 passed.

## [2026-12-25] - Bad Word Filter Settings Persist in Web Admin

### Fixed
- `build_guild_settings_web_payload()` did not include the bad-word settings
  (`bad_words_enabled`, `bad_words_list_json`, window, threshold, action, and
  timeout) in either `settings` or `effective`. The moderation page therefore
  rendered the filter as disabled with a blank words box even after saving.
- Added a regression test covering the real web payload builder.
- Full suite: 987 passed.

## [2026-12-25] - Organize `app/` into Domain Subpackages

### Changed
- Moved web admin modules into `app/web/` (renderers, form handlers, callbacks,
  layout template, and route blueprints).
- Moved moderation modules into `app/moderation/` (automod, settings, escalation,
  raid guard, shared bans, honeypot, moderation core/cases/runtime/tools).
- Moved Discourse modules into `app/discourse/`, Reddit modules into
  `app/reddit/`, and IRC bridge modules into `app/irc/`.
- Updated all imports, tests, and current documentation paths; added package
  `__init__.py` files and a Repository Layout section to README.md.

### Verified
- Import smoke checks, ruff, `py_compile`, and full test suite pass.

## [2026-12-25] - Reddit Account Count Index

### Added
- `reddit_account_stats` table for aggregate post/reply counts per account,
  keyed by `(subreddit, author COLLATE NOCASE)`, with top-25 ranking indexes.
- `app/reddit/account_stats.py` with upsert, specific-account lookup, top-N
  query, and refresh paths for named accounts and the whole-subreddit scan.
- `count_subreddit_activity()` in `app/reddit/activity.py` for the overall
  top-25 source, with a hard page-ceiling error instead of a silent truncation.
- `scripts/reddit_account_stats.py` to refresh and print stored counts.
- Tests for schema, upserts, ranking, snapshot ordering, and subreddit counts.

### Notes
- No post/comment bodies or FTS tables; this is a count index only.

## [2026-12-24] - Structural Cleanup: Extract Schema and Web Layout

### Changed
- Moved the write-once SQLite schema and migration bootstrap out of `bot.py`
  into `app/db_schema.py` (`initialize_database(conn, guild_id)`). The bot's
  `ensure_db_schema()` wrapper still runs the same transaction and migration
  order, but `bot.py` drops from 22,804 to 21,567 lines.
- Moved the static web admin HTML shell (CSS, navigation markup, and shared
  JavaScript) out of `web_admin.py` into `app/web_layout_template.py`. The
  `_render_layout()` context and permission logic stays in `web_admin.py`;
  web pages drop from 11,336 to 10,276 lines.
- Added `references/remote-compose-deploy.md` to the maintenance skill with
  the serv2 compose path pitfall.

### Verified
- Full test suite, ruff, and `py_compile` pass after the extraction.

## [2026-12-24] - Moderation Tools Expansion

### Added
- The **Members** web page now supports Warn, Add Note, Clear Warnings,
  Softban, per-member History, and Unban-by-ID alongside the existing role,
  timeout, kick, and ban actions. History shows warnings, staff notes, and
  recorded moderation actions in one view.
- Added `/userinfo` for a moderator overview (account/server dates, timeout,
  roles, active warnings, notes).
- Added `/delnote` to delete one staff note, and `/notes` now shows note IDs.
- Added `/modqueue` for open reports and appeals; all three commands are
  moderator-gated in both command-permission tables.

## [2026-12-24] - Guild-Scoped User Update Logs

### Fixed
- Username and avatar changes are now written to each managed guild where the
  user is actually a member. Previously the event was routed to a single
  preferred guild, so shared members could produce logs in one guild only and
  could be attributed to the wrong server. Each guild's log channel now gets
  the event only for its own members.
- Replaced the preferred-guild lookup with an explicit mutual-managed-guild
  lookup used by the `on_user_update` handler.

## [2026-12-20] - Log Messages No Longer Ping Members

### Fixed
- Server-event log posts now send `allowed_mentions=none`, so member, user and
  role mentions inside log entries no longer notify the people in them.
- The server-event actor is rendered as a plain user name plus ID instead of a
  user mention; the audit-log mirror also suppresses mentions.

### Tests
- Added a regression assertion that server-event logs pass a no-mentions policy.

## [2026-12-18] - Security Defaults and Documentation

### Security
- `docker-compose.yml` no longer falls back to a public default web-admin password
  when `WEB_ADMIN_DEFAULT_PASSWORD` is unset; startup now requires the operator to
  provide it.
- The compose log-retention default is now 30 days, matching `bot.py`,
  `.env.example` and the published retention baseline (README and wiki updated).

### Tests
- Added a regression assertion that the shipped compose file carries no default
  admin password or session secret and uses the 30-day log-retention default.

## [2026-12-18] - Member Link Security Fixes

### Security
- The `/link` moderator commands (`/link pending`, `/link approve`,
  `/link reject`, `/link map`, `/link suggest`) now default to moderator roles
  in both command-permission tables. `bot.py` was missing the new keys, so
  `resolve_command_permission_state()` fell back to public for them.
- The `/register` ownership proof now requires the Discord ID to be a
  standalone digit sequence; an ID embedded in a longer number no longer
  matches.
- Added the new commands to `bot.py`'s `COMMAND_PERMISSION_METADATA`, so they
  appear in the web admin Command Permissions page like their peers.

### Documentation
- Updated `SECURITY.md`, `tos_privacy.md`, `wiki/Discourse-Integration.md` and
  `wiki/Security-Hardening.md` for Discord–forum link metadata, the forum-only
  permission area, and read-only public Reddit activity reporting; corrected
  the README log-retention default to match the code and `.env.example` (30 days).

## [2026-12-18] - Fuzz Workflow on Python 3.12

### Fixed
- The Fuzz (Atheris) workflow now runs on Python 3.12: atheris 3.1.0 publishes
  cp312–cp314 wheels only, so the previous Python 3.11 job failed at dependency
  installation (`No matching distribution found for atheris==3.1.0`) on every
  PR touching `app/**`.
- The fuzz workflow's path filter now covers `requirements*.txt` and
  `.github/workflows/fuzzing.yml`, replacing the stale
  `.github/workflows/cflite-pr.yml` entry, so dependency bumps and workflow
  edits are fuzzed too.

## [2026-12-18] - Self-Signed TLS Key Size

### Security
- The auto-generated HTTPS certificate for the web admin now uses a 3072-bit
  RSA key instead of 2048-bit, clearing the Semgrep
  `insufficient-rsa-key-size` code-scanning alert (#327). Covers only newly
  generated certificates; existing `data/ssl/tls.*` files are left untouched.

## [2026-12-18] - Rotating Welcome Messages

### Added
- Guild settings now support a **Welcome Channel Messages (Rotation)** list
  (`welcome_channel_messages`), one message per line, on `/admin/guild-settings`.
- Each member join posts the next message from a persisted per-guild shuffled
  queue (`welcome_channel_rotation_state:<guild_id>` in `kv_store`), so every
  message is used once per cycle in shuffled order, with no immediate repeat at
  the cycle boundary. Restarts do not reset the rotation.
- When the rotation list is empty the existing `welcome_channel_message` stays
  the single fallback; when both are empty, a built-in series of 20 welcome
  messages rotates.
- Welcome placeholders are substituted with literal replacement instead of
  `str.format`, so braces in admin-authored text no longer discard the
  configured message in favour of the default.

### Changed
- The previous single-message field is labelled **Welcome Channel Message
  (Fallback)**; existing values continue to work unchanged.

## [2026-12-14] - Reddit Activity Report

### Added
- `app/reddit_activity.py` — reads the public Arctic Shift archive to report what
  named Reddit accounts have been doing in a subreddit over a window: comments,
  threads opened, distinct threads touched, direct replies to a thread (the
  "responded" count), and how long after the thread was posted the first reply
  landed. Defaults to r/GlInet and the eight GL.iNet staff accounts the
  subreddit's AutoModerator recognises.
- `scripts/reddit_activity.py` — CLI over the module: console table, `--csv`
  (per-account), `--threads-csv` (per-thread, fastest response first), `--json`,
  `--users`, `--subreddit`, `--days`. Defaults to `REDDIT_TRACKED_USERS` when set.
- `tests/test_reddit_activity.py` — paging by `after` cursor, throttle retry,
  exhausted-retry error, report totals and CSV shapes.

### Notes
- Reddit's own endpoints refuse this host (HTTP 403 by IP), so the report reads
  Arctic Shift (`arctic-shift.photon-reddit.com`) with a browser User-Agent. The
  archive answers an overloaded query with HTTP 422 `Timeout. Maybe slow down a
  bit`, and a dropped response carries `data: null`; both are retried with
  backoff (5 attempts, 10s steps) and an exhausted budget exits 1. Throttling is
  never reported as "no activity".
- No credentials, no OAuth, no writes to Reddit.
- `after` is exclusive (confirmed against the archive: `after=T` returned a
  comment at a later timestamp), so the paging cursor is the last timestamp
  itself, not `last + 1` — adding one would drop every row in the next second.
  A query that reaches the 20-page ceiling raises rather than returning a
  silently truncated list.
- Per-thread CSV column `tracked_replies` is named for what it counts (comments
  by tracked accounts, not the thread total), and each thread row carries its
  `permalink`.

### Verified
- `pytest tests/test_reddit_activity.py`: 10 passed; full suite 858 passed;
  `ruff check .`: clean; `bandit` (medium/medium) on the new files: no findings.
- Security review (2026-12-14): `pip-audit -r requirements.txt -r
  requirements-dev.txt` clean; gitleaks clean; Dependabot open alerts 0; open
  code-scanning alerts 4, all on `main` and none in this branch (Semgrep
  insufficient-RSA-key-size on `web_admin.py:1849` pre-existing self-signed cert
  helper at 2048 bits, plus Scorecard CIIBestPractices/CodeReview/
  BranchProtection).
- Live against Arctic Shift: `--users WillQiu --days 14` returned 3 comments,
  3 threads engaged, median response 190 min (range 123–894 min).
- Live 8-account run, `--days 7`, 5m27s (the archive throttles): 9 comments,
  0 threads opened, 8 threads engaged, median response 1159 min; WillQiu 3,
  SpecialistForever275 5, ThaliaTan 1, the other five accounts 0. Both CSV files
  written (8 rows each).
## [2026-12-11] - Forum Area and Forum Activity Export

### Added
- `discourse` permission area, and `/admin/discourse-activity/export` — the forum
  activity table as CSV (one row per staff member, columns
  `rank,username,posts,topics,handled,mean_reply_seconds`), with a **Download Activity
  Export** button beside the window picker. Same conventions as the Discord activity
  export: rank first, plain integers, seconds rather than formatted durations.
- `ADMIN_ONLY_AREAS` in the permission model, so an area can be admin-only without
  being invisible to `AREAS` (which drives the permission editor and the owner group).

### Changed
- Forum pages now live in their own area instead of borrowing `support`/`activity`:
  `discourse_page`, `discourse_activity_page`, `discourse_query_page` and the forum
  viewer blueprint. `GL.iNet Read Only`, `GL.iNet RW`, `Guild Admin` and `Read Only`
  no longer hold it — they are scoped to the Discord server, and the forum reports name
  forum staff and their response times. An owner can still grant `discourse.read` to a
  custom group deliberately.
- `discourse_page` was removed from the GL.iNet route allow-list and from the operator
  write set, so a `glinet_rw` account can no longer edit the forum integration.
- `OPERATOR_READS` in the seeded groups (`glinet-read-only`, `read-only`) excludes
  admin-only areas. Existing installations keep their stored group permissions, which
  already lack `discourse.read`; the owner reaches the pages through the admin bypass.

### Verified
- CSV builder: header, row order, zero rendering (a genuine 0 must not become a blank
  cell), clamping of negative input, formula-injection neutralisation, filename stamp.
- Route: admin receives `text/csv` with the expected rows; `glinet_read_only`,
  `glinet_rw` and `read_only` are redirected to the dashboard from both the page and
  the export; the page carries the download link for an admin.
- Permission matrix: every non-admin role lacks `discourse.read`/`write`; each forum
  endpoint resolves to the `discourse` area.

## [2026-12-11] - Member Links (Discord ↔ Forum)

### Added
- `/register forum_username:<name>` associates a Discord member with their GL.iNet
  forum account, so the two activity records can be read as one member instead of two.
  The username is looked up on the forum (`GET /u/<name>.json`) before anything is
  written; a misspelling or a missing account is reported instead of stored.
- Ownership proof, because existence is not ownership: the caller's Discord ID must
  appear in the forum profile's About Me (`bio_raw`), the one field only that account's
  owner can edit. Without it `/register` explains what to add and writes nothing.
  Matching is an exact digit-string test, so two unrelated numbers cannot be stitched
  into an ID.
- Two-step approval. `/register` stores the proven claim as `pending`, and it joins
  nothing until a moderator approves it. `member_links.status` is constrained to
  `pending`/`approved`; `pending` rows are deliberately excluded from
  `discord_user_ids_for_forum_usernames()`, so a wrong claim cannot contaminate a
  member's counts while it waits.
- Moderator commands, public in the catalogue but defaulting to moderator roles:
  `/link pending` (queue), `/link approve`, `/link reject`, `/link map` (staff voucher
  for pairs whose names differ), `/link suggest` (name matches proposed, never applied).
- `scripts/member_links_bulk.py` — the first-pass import for existing staff and
  regulars: `--csv discord_id,forum_username`, dry run by default, `--apply` to write,
  per-row forum verification, conflicts and bad lines reported without stopping the run.
- `/unregister` removes the link. Counts already recorded are left alone — the link is
  an association, not a data source.
- `app/member_links.py` and the `member_links` table (created by `ensure_db_schema`).
  Two constraints are enforced in SQLite rather than trusted to callers: one forum
  account per member (primary key on `guild_id, user_id`) and one member per forum
  account (`UNIQUE` on `guild_id, forum_username_lower`, so `AdamK` and `adamk` collide).
  `discord_user_ids_for_forum_usernames()` is the join used to fold `discourse_posts`
  (keyed by username) onto `member_activity` (keyed by user ID).
- `fetch_discourse_user()` in `app/discourse_api.py`, plus `DiscourseNotFoundError`, a
  `DiscourseApiError` subclass so existing `except DiscourseApiError` callers keep working.
- `register` and `unregister` in the command-permission catalogue (public by default,
  overridable per guild like any other command).

### Verified
- `tests/test_member_links.py` (52) and `tests/test_discourse_user_lookup.py` (10):
  full suite 903 passed; `ruff check .` and bandit clean.
- Schema applied to a copy of the production database (43 MB, 45 tables): table and
  indexes created without touching existing data; a test link joined `charles2`
  (1,381 forum posts) to the maintainer's Discord account (11,902 messages).
- Migration test: an older `member_links` table gains `status`/`reviewed_by`/
  `reviewed_at` in place, and pre-existing rows stay `approved` so no working join is
  demoted on upgrade.
- Live lookup against forum.gl-inet.com returned `AdamK` (id 11919, GL.iNet Staff) and
  `DiscourseNotFoundError` for a non-existent name.
- Bulk script run against a scratch database: dry run predicted a case-insensitive
  duplicate (`AdamK` then `adamk`) as a conflict, rejected `Wrong Name` as not a
  username, and `--apply` wrote only the valid row; against the live forum it resolved
  `AdamK` and `wickedyoda` and reported a 404 for a bogus name.

### Limits
- A member who removes their Discord ID from the forum bio later keeps the link; the
  check runs at registration, not on every read. Re-running `/register` re-verifies.
- Staff who never edit their bio cannot use `/register` until they add the ID. That is
  the intended cost of proof rather than a defect to work around.

## [2026-12-10] - Build Context Hardening

### Fixed
- The Docker build context carried local development state. `.dockerignore` excluded
  `.env`, `.git`, `tests/` and `docs/`, but not virtualenvs or tool caches, and
  `COPY . .` copies the working tree rather than the git index — so any checkout with a
  `.venv` produced a larger image that shipped a second interpreter and its whole
  dependency tree. Trivy reported `setuptools 70.3.0` (CVE-2025-47273, HIGH) against that
  copy, a package the image does not otherwise install at all. `.venv/`, `venv/`, `env/`,
  `.audit_venv/`, the pytest/ruff/mypy caches, coverage output and scan artefacts are now
  excluded from the context.
- `tests/test_dockerignore_local_state.py` pins those exclusions, so the context cannot
  grow back unnoticed.

### Verified
- Image rebuilt from a checkout that contained a `.venv`: 392 MB (was 580 MB),
  `/app/.venv` absent, `setuptools` gone from the scan, 47 CRITICAL/HIGH with 0 fixable —
  the Debian base packages, identical to the published image.
- `pytest`: full suite green, `ruff check .`: clean, `bandit` (medium/medium and
  high/high): no findings, `pip-audit`: no known vulnerabilities, `gitleaks`: no leaks.

## [2026-12-09] - Repository Cleanup

### Changed
- `.github/workflows/cflite-pr.yml` is now `fuzzing.yml`. The ClusterFuzzLite route was
  abandoned in favour of direct Atheris targets, and the file name was the last thing still
  claiming otherwise. The job name is unchanged, so the required check is unaffected.
- The two September scan reports move from the repository root to `docs/security/`, named by
  date. Root now holds only the documents a reader is expected to open first.
- `.dockerignore` excludes development material: `tests/`, `fuzz/`, `.github/`, `docs*/`,
  `reference/`, the bench scripts and the smoke test. `assets/` stays — `web_admin.py` serves
  the favicon from `assets/images/glinet-bot-round.png`. Image verified to import and serve
  after the change.

## [2026-12-09] - Security Sweep

### Fixed
- Fuzz dependencies are hash-pinned. The workflow ran a bare `pip install atheris`,
  the one install path Scorecard flagged (PinnedDependencies, alert #325); it now
  installs `requirements-fuzz.txt` under `--require-hashes`.
- Stale committed scan archives under `.security-reports/` are untracked. The
  directory was already ignored, so the September reports were only repository
  weight; new runs are not committed.

### Verified
- `pip-audit` over `requirements.lock.txt`: no known vulnerabilities.
- Bandit over the CI scope (`app/`, `bot.py`, `web_admin.py`): no findings.
- `gitleaks` over the full history: three findings, all in history only —
  `FRESHDESK_API_KEY` in an old `.env.example` (now empty in the tree) and a
  `.env` blob twice. The Discord token in that blob returns 403 on the API, so it
  has been revoked; no live credential remains exposed.

## [2026-12-05] - Per-Guild Log Scoping

### Fixed
- The audit mirror no longer reposts actions that a dedicated gateway handler
  already reports (`invite_create`, `channel_create`, `role_create`,
  `message_delete`, `message_bulk_delete`). One invite used to produce both a
  "Server Event" line and an "Audit" line describing the same action.
- The audit mirror refuses to send into a channel that belongs to a different
  guild, even if the resolved id points there.
- `get_effective_logging_channel_id` applies the environment default only to the
  primary guild. Any other guild with no channel of its own now resolves to "no
  channel" instead of inheriting the primary guild's log channel, which is how
  one server's events could be routed at another server's logs.

## [2026-12-05] - Automated Security Review Pass

### Fixed
- Bandit B113: the Discourse walker's timeout is now bound to a name, so the
  check can see it (the call already passed one)
- Bandit B310: the three Discourse scripts refuse any URL that is not HTTPS
  before calling `urlopen`
- Bandit B108: their report files move from fixed `/tmp` paths into a private
  `glinet-discourse-reports` directory under the temp root
- Bandit B110: the two intentional swallow-and-continue handlers carry a `nosec`
  with the reason, so the rule stays active elsewhere

### Fixed by the new fuzzer
- `parse_csv_cells` crashed on a bare CR inside an unquoted field: the StringIO
  was built without `newline=""` and `csv.Error` was unhandled, so a malformed
  member-role export reached the upload handler as a 500. Found by the Atheris
  run on its first execution (28.9 M inputs), fixed, and kept as a test case.
- `normalize_permission_mode` raised AttributeError when a stored rule carried a
  non-string mode (an int from a hand-edited settings blob). Found by the second
  Atheris target, fixed, and covered by the replay corpus.

### Added
- `fuzz/` targets for the CSV/XLSX cell parser and the command-permission rule
  normaliser, with `.clusterfuzzlite/` build files and a PR fuzzing workflow
- `tests/test_fuzz_targets.py` replays the sample corpus without Atheris
- `.github/CODEOWNERS`

## [2026-12-05] - Security and Privacy Compliance Review

### Changed
- Member-activity hourly retention default lowered from 200 to 90 days, matching
  the period the privacy notice discloses; activity windows longer than the
  configured retention are no longer offered, so a ranking cannot imply history
  the bot has pruned
- Log-retention figures in `tos_privacy.md` corrected to the shipped default of
  30 days (they said 90)
- `.env.example` no longer ships a working bootstrap password or signing secret;
  leaving them blank makes the bot log why the bootstrap admin was skipped

### Added
- `SECURITY.md`: Discord data-handling section — privileged-intent justification,
  what is not stored, implemented retention periods, and the deletion-request path
- Regression tests for retention/window alignment and for `.env.example`
  shipping no credentials

## [2026-11-14] - Binder UI, Area Roles, Forum Statistics

### Added
- Six-tab binder shell: My Account, Servers, Member Related, Mod & Perms,
  Discord Server Related, Security & Information
- Server home page with the server's name, a role pill (Admin / Editor / Guest)
  and one card per tab, replacing the seven long-scroll dashboard sections
- `/admin/section/<slug>` landing pages that list only their own tab's pages
- `/admin/invite-links`: read-only view of invite codes and the role each grants
- `/admin/post-message`: compose and post a message to a channel as the bot,
  with a 2000-character limit, permission check and confirmation
- Permission groups stored as data (`web_groups`): name, server scope and a
  read/write tick per area, with a grant ceiling and last-Owner protection
- Discourse statistics: staff roster, topics, posts, first-response times,
  hourly/weekly buckets, incremental ingest and a daily full reconcile

### Changed
- A group *is* the role. The Users page assigns the group directly and the
  legacy role dropdown is gone from both the table and the create form
- Pages outside an account's areas are refused, not merely hidden: the menu,
  section pages and dashboard tabs all derive from the same permission check
- Quick Jump is a search box over the page list rather than a dropdown only
- The uptime monitor reports a missing API key as a warning and idles, instead
  of logging an error at every start

### Fixed
- Announcement blocks rendered empty because the layout computed them but never
  passed them to the template
- User deletion was blocked when browser dialogs are suppressed; the inline
  confirmation panel is now exempt from the global dialog handler
- GL.iNet-scoped and guild-admin accounts could not open tab or invite pages
- Reddit feed checks no longer poll anonymously, which earned HTTP 429/403 and
  could never succeed without OAuth

### Security
- Verified the Discord token in the historical `.env` commits (2025-07-05) is
  revoked: Discord answers HTTP 401 and its hash differs from the live token
- Triaged the gitleaks history findings: one false positive (empty
  `FRESHDESK_API_KEY=` followed by a poll interval) and two copies of that
  revoked token


## [2026-07-21] - Ticket System and Ticket-Beta Docker Image

### Added
- New ticket system with role-tier permissions
- `/ticket` command with category selection modal
- `/ticket-search` ephemeral search by ticket number or owner email
- `/ticket-stats` ephemeral open/closed counts
- `/admin/ticket-settings` web page for assigning Discord roles to ticket tiers
- `/admin/ticket-settings` scope: guild-scoped
- Ticket features are disabled until at least one role tier is assigned
- GPLv3 attribution for upstream `discord-tickets/bot` in `reference/discord-tickets/NOTICE`
- GitHub Actions workflow `.github/workflows/docker-publish-ticket-beta.yml`
  - Publishes `ghcr.io/wickedyoda/glinet_discord_bot-ticket-beta:YYYYMMDD-HHMMSS`
  - Publishes `latest-ticket-beta` floating tag
  - Multi-arch manifest: `linux/amd64`, `linux/arm64`

### Changed
- Ticket commands enforce role tiers with preflight check
- Ticket search and stats responses are ephemeral
- Web admin interface expanded with ticket settings page
- Documentation updated in wiki and README

## [2026-03-25] - Web GUI Readability and Log Export

### Added

- Added `/admin/logs/export` so the web GUI can download the available runtime logs as one ZIP archive.
- Added dashboard quick-note links for recently visited admin pages in the current web session.
- Added a shared web timestamp formatter used across GUI pages.
- Added shared CSV helpers for upload parsing and export generation.

### Changed

- Web GUI timestamps now render in readable UTC format instead of raw ISO strings.
- Dashboard quick notes now link directly to `Guild Settings` and `Command Status`.
- Member-activity CSV exports now escape spreadsheet-formula prefixes (`=`, `+`, `-`, `@`) for safer spreadsheet import.
- Bulk CSV parsing now uses one shared path with consistent UTF-8 BOM and Latin-1 fallback handling.

## [2026-03-23] - GitHub Wiki Publication

### Changed

- Switched default bot help and web header documentation links to the live GitHub wiki:
  - `https://github.com/wickedyoda/Glinet_discord_bot/wiki`
- Added `scripts/export_github_wiki.sh` to export the repo `wiki/` directory into the standalone GitHub wiki repository layout.
- Published the current wiki content to `https://github.com/wickedyoda/Glinet_discord_bot.wiki.git`.

## [2026-03-25] - Web Role Access Management

### Added

- Added `/admin/role-access` for guild-scoped management of invite/code role access mappings.
- The new page shows the stored:
  - invite link
  - invite code
  - 6-digit code
  - target role
  - current status
- Added per-mapping status controls:
  - `Activate`
  - `Pause`
  - `Disable`
- Added manual web restore/add flow for invite/code mappings using an existing Discord invite.

### Changed

- `/enter_role` and join-by-invite role assignment now respect role-access mapping status and only honor `active` mappings.

## [2026-03-23] - Welcome Automation Enhancements

### Added

- Added guild-scoped welcome automation settings in `/admin/guild-settings`:
  - welcome channel selection
  - welcome channel message
  - optional DM on join
  - welcome DM message
  - optional uploaded welcome image
  - independent image attachment toggles for channel and DM
  - stored image metadata display in the web GUI (filename, media type, byte size, dimensions)
- Added welcome-message placeholder support:
  - `{member_mention}`
  - `{member_name}`
  - `{display_name}`
  - `{guild_name}`
  - `{member_count}`
  - `{account_created_at}`

### Changed

- Welcome image uploads now validate actual image content instead of only file extension.
- Welcome image uploads now enforce dimension limits of `64x64` to `4096x4096`.
- Guild settings UI now documents exact supported formats, byte-size cap, dimension limits, and recommended image layout guidance.

## [2026-03-23] - GL.iNet Scoped Roles and Moderation Expansion

### Added

- Added `Glinet-Read-Only` web role pinned to the primary GL.iNet Community Discord server with read-only access to guild-scoped pages there.
- Added `Glinet-RW` web role pinned to the primary GL.iNet Community Discord server with guild-scoped write access there.
- Added moderator-only voice and nickname moderation slash commands:
  - `/set_member_nickname`
  - `/clear_member_nickname`
  - `/voice_mute_member`
  - `/voice_deafen_member`
  - `/voice_disconnect_member`
  - `/voice_move_member`

### Changed

- Expanded `/restore_code` so moderators can restore a 6-digit access code with an existing Discord invite URL/code instead of always generating a fresh invite.
- Updated the web GUI role editor, routing, and navigation to use the new scoped GL.iNet roles instead of the legacy single `Glinet` role.

## [2026-03-23] - Tag Command Consolidation

### Changed

- Replaced one-slash-command-per-tag registration with a single `/tag` slash command that uses autocomplete to select the stored tag response.
- Tag updates no longer require Discord slash-command resyncs for every tag add/remove.
- Updated docs to reflect the new `/tag` selection flow while preserving prefix `!<tag>` and `!list`.

## [2026-03-23] - Fun Commands

### Added

- Added public fun/utility slash commands:
  - `/coin_flip`
  - `/eight_ball`
  - `/meme`
  - `/dad_joke`

## [2026-03-22] - Bot Profile Form Separation

### Changed
- Split `/admin/bot-profile` identity updates into separate actions for guild nickname changes and global username changes.
- Guild nickname updates no longer submit a global username change attempt.
- Added tests to verify nickname-only updates do not trigger global username edits.

## [2026-03-20] - Web Settings Save Hardening

### Changed
- Hardened env-backed web settings saves so read-only or non-writable `WEB_ENV_FILE` paths return a normal flash error instead of a Flask `500`.
- Delayed runtime env mutation until after the web settings file is written successfully, preventing partial in-memory changes when persistence fails.
- Applied the same safe-write behavior to Reddit feed schedule saves, since they use the same env-backed persistence path.
- Docker defaults now point `WEB_ENV_FILE` at `/app/data/web-settings.env` and load that file again on startup so web-edited settings persist across container restarts.
- Updated tests to verify guild settings saves, global settings saves, and read-only env-file failure handling.

## [2026-03-20] - Help Command Refresh

### Changed
- Updated `/sayhi` to use the public bot name `GL.iNet UnOfficial Discord Bot`.
- Updated `/sayhi` to direct users to `/help` for command guidance.
- Expanded `/help` to support command-specific help and wiki links for the relevant command area.

## [2026-03-19] - GL.iNet Beta Program Monitor

### Added
- Guild-scoped GL.iNet beta program subscriptions in the web GUI.
- `/admin/beta-programs` page for mapping the public GL.iNet beta page to Discord text channels.
- Background monitor that posts notifications when beta programs are added to or removed from the GL.iNet beta page.

### Notes
- This watcher is a best-effort public-page monitor built around `https://www.gl-inet.com/beta-testing/#register`.

## [2026-03-17] - LinkedIn Profile Notifications

### Added
- Guild-scoped LinkedIn public profile subscriptions in the web GUI.
- LinkedIn-to-Discord notification monitor for newly detected public profile posts.
- Discord channel dropdown selection for each LinkedIn profile subscription.

## [2026-03-16] - Member Activity Analytics

### Added
- Member activity tracking for guild messages with rolling hourly retention for the last 90 days.
- New private `/stats` slash command for personal activity summaries covering:
  - last 90 days
  - last 30 days
  - last 7 days
  - last 24 hours
- New guild-scoped web admin page at `/admin/member-activity` showing top-20 member activity tables for the same time windows.

### Changed
- Help and wiki docs now include the member activity analytics feature and `/stats` command.
- Member activity retention is now capped at 90 days and the lifetime "Since Joining" view has been removed.
- Member activity views now show exact period totals instead of derived average-rate fields.

## [2026-03-17] - Web User Admin Editing

### Added
- Admins can now edit another web GUI user's:
  - first name
  - last name
  - display name
  - email
- Admins can now reset another web GUI user's password directly from that user's edit section.

## [2026-03-19] - Guild Data Archive and Restore Window

### Added

- When the bot leaves a guild, guild-scoped data is archived for 14 days instead of being discarded immediately.
- If the bot rejoins the exact same guild ID within that 14-day window, the archived guild data is restored automatically.
- Expired archived guild data is purged permanently on startup after the 14-day retention window passes.

## [2026-03-19] - Web GUI Guild Leave Action

### Added

- Admin-only `Remove Bot` action on the server-selection page to make the bot leave a Discord server directly from the web GUI.

## [2026-03-19] - Glinet Web Role Guild Pinning

### Changed

- Glinet web users now auto-select the primary Discord server and go directly to member activity instead of choosing a server manually.
- Added a direct logout button to the top web GUI header on desktop and mobile layouts.

## [2026-03-18] - Smarter Member Activity Backfill Coverage

### Changed

- Member activity backfill now reuses previously completed coverage windows so reruns only scan missing time ranges instead of rereading already indexed periods.

## [2026-03-18] - Canonical Status Route

### Fixed

- Corrected the public observability/status page so `/status` is the canonical route and `/staus` redirects to it for backward compatibility.

## [2026-03-18] - Restore Invite Code Command

### Added

- Added moderator-only `/restore_code` to restore a specific 6-digit role access code and generate a fresh invite link for the selected role.

## [2026-03-17] - Native Role Picker for `/submitrole`

### Changed
- `/submitrole` now uses a native Discord slash-command role parameter instead of waiting for the user to mention a role in a follow-up message.
- The command now validates the selected role before generating the invite link and 6-digit access code.

## [2026-03-17] - Member Activity Backfill Job

### Added
- One-time startup backfill job for member activity history using:
  - `MEMBER_ACTIVITY_BACKFILL_ENABLED`
  - `MEMBER_ACTIVITY_BACKFILL_GUILD_ID`
  - `MEMBER_ACTIVITY_BACKFILL_SINCE`
- Backfill run-state storage so the same completed guild/date range does not replay on every restart.
- Message-level dedupe table for member activity so live collection and backfill do not double-count the same Discord messages.

## [2026-03-17] - Moderator `/random_choice` Command

### Added
- New moderator-only `/random_choice` slash command.
- Random selection excludes members with:
  - configured moderator/admin role IDs
  - named staff roles `Employee`, `Admin`, and `Gl.iNet Moderator`

### Changed
- `/random_choice` now enforces a per-guild 7-day cooldown so the same member cannot be selected twice within that window.

## [2026-03-17] - Member Activity Export

### Added
- ZIP export option at the bottom of `/admin/member-activity`.
- Export archive now includes:
  - one CSV per activity window
  - raw member activity summary CSV
  - raw hourly activity CSV
  - JSON summary manifest

### Changed
- README and wiki pages now consistently document member-activity backfill, export behavior, HTTPS certificate replacement, and the `/random_choice` 7-day cooldown.

## [2026-03-17] - Member Activity Encryption

### Changed
- Member-activity identity fields (`username`, `display_name`) are now encrypted at rest before being written to SQLite.
- Existing plaintext member-activity profile rows are automatically migrated to encrypted storage on first access.
- Added `MEMBER_ACTIVITY_ENCRYPTION_KEY` for deployments that want external key management instead of the generated `${DATA_DIR}/member_activity.key` file.
- Guild-scoped member-activity and random-choice history paths now fail closed on invalid or unmanaged guild IDs instead of falling back to the primary guild.

## [2026-03-16] - Web GUI Publish Configuration

### Added
- New Compose/env controls for explicit web GUI host-side publish overrides:
  - `WEB_HTTP_PUBLISH`
  - `WEB_HTTPS_PUBLISH`

### Changed
- Docker Compose web publish overrides can now be left unset to disable explicit host/IP pinning.
- Documentation now distinguishes same-host proxy-only localhost binding from proxy-on-another-machine access via LAN IP or unrestricted publish plus firewall.

## [2026-03-15] - Dependency Security Update

### Changed
- Upgraded `cryptography` from `46.0.1` to `46.0.5` to address `CVE-2026-26007` / `GHSA-r6ph-v2qm-q3c2`.
- Updated Docker dependency bootstrap to require `cryptography>=46.0.5` during image build.
- Updated the Docker image build to refresh Debian base packages and apply security upgrades for `libc-bin` and `libc6`, addressing `CVE-2026-0861`.

## [2026-03-15] - Feature Parity Merge from WickedYodaDiscordBot

### Added
- Utility slash commands:
  - `/ping`
  - `/sayhi`
  - `/happy`
  - `/shorten`
  - `/expand`
  - `/uptime`
- Guild-scoped web admin page at `/admin/actions` for recent moderation and server-event history.
- Guild-scoped web admin page at `/admin/youtube` for YouTube-channel-to-Discord subscriptions.
- Managed-guild allowlist support via `MANAGED_GUILD_IDS`.
- Verification tooling:
  - `pyproject.toml`
  - `requirements-dev.txt`
  - `scripts/verify.sh`
  - `tests/test_web_admin.py`
- Route aliases:
  - `/status/everything`
  - `/admin/wiki`

### Changed
- The current repository now includes the user-visible feature set that previously existed only in `WickedYodaDiscordBot`.
- Discord members intent can now be toggled through `ENABLE_MEMBERS_INTENT`.
- Utility command response visibility can be controlled through `COMMAND_RESPONSES_EPHEMERAL`.
- Wiki and README references were updated to reflect the merged feature surface and verification workflow.

## [2026-03-15] - Dual Web GUI HTTP/HTTPS Listeners

### Added
- Built-in HTTPS listener for the web GUI on port `8081` alongside HTTP on `8080`.
- Automatic self-signed certificate generation in `${DATA_DIR}/ssl/` when no user-provided TLS files exist.
- Configurable TLS file locations and HTTPS port environment variables.

### Changed
- Docker packaging now exposes both `8080` and `8081`.
- Compose and environment examples now include HTTPS listener variables and port mappings.
- Wiki documentation now describes the generated default certificate and how to replace it with a trusted certificate.

## [2026-03-15] - Multi-Guild Runtime Expansion

### Added
- New `/admin/guild-settings` page in the web GUI for selected-server overrides.
- Per-guild web-managed settings for:
  - bot log channel
  - moderation log channel
  - firmware notification channel
  - self-assign access role

### Changed
- Slash-command sync now runs per joined guild instead of only the primary configured guild.
- Dynamic tag responses are now stored per guild and refreshed per guild.
- Invite-role mappings and 6-digit access codes are now stored per guild.
- Server-event and moderation log routing now resolves per guild before falling back to global environment values.
- Firmware notifications now resolve configured channels across joined guilds instead of assuming a single primary guild.
- Web GUI tag-response editing now uses the selected guild context instead of one global JSON mapping.
- Global environment settings remain shared, but guild-owned settings are now split out from the global settings page.

## [2026-03-15] - Bot Identity Naming

### Changed
- Updated the public project/bot name shown in the docs to `GL.iNet UnOfficial Discord Bot`.
- Updated the web GUI window title suffix to `GL.iNet UnOfficial Discord Bot Dashboard`.
- Updated the web GUI bot-profile username placeholder to `GL.iNet UnOfficial Discord Bot`.

## [2026-03-14] - Web GUI Guild Selection

### Added
- New web GUI server-selection landing page at `/admin`.
- Guild-scoped server dashboard at `/admin/dashboard`.
- Web GUI now lists the Discord servers the bot is in and lets the user select which server to manage.

### Changed
- Web GUI guild-scoped pages now use the selected Discord server context:
  - bot profile server nickname
  - command permissions
  - Reddit feed mappings
  - bulk role CSV assignment
- Command permissions and Reddit feed subscriptions are now stored in SQLite per guild instead of globally.
- Global `.env` settings remain global, but Discord role/channel dropdowns now load from the selected server.

## [2026-03-12] - Search Command Cleanup

### Added
- New OpenWrt forum search commands:
  - `/search_openwrt_forum`
  - `!searchopenwrtforum`
  - returns the top 10 links from `https://forum.openwrt.org/`

### Changed
- Removed the combined all-resources search commands:
  - `/search`
  - `!search`
- Updated command help and wiki docs to reflect the source-specific search model.

## [2026-02-25] - Bot Channel Logging and Env Rename

### Added
- New runtime log file `${LOG_DIR}/bot_log.log` for bot-channel payload auditing.
- `bot_log.log` now records payloads that moderation/server-event handlers send (or attempt to send) to the log channel.
- Web GUI `/admin/logs` dropdown now includes `bot_log.log`.
- Auto-refresh interval dropdowns added to `/staus` and `/admin/logs` with `1`, `5`, `10`, `30`, `60`, and `120` second options.
- Public slash command `/help` with a short capabilities summary and a direct link to the GitHub wiki for advanced options.
- New `BOT_HELP_WIKI_URL` setting support (with GitHub wiki default) for the `/help` command link target.
- New web-admin Reddit feed management page:
  - add subreddit-to-channel mappings
  - choose target Discord text channels from a dropdown
  - enable/disable/delete feed subscriptions
  - set Reddit polling interval from a dropdown (default every 30 minutes)
- New GitHub Actions workflows for integrity and security:
  - `CI Integrity` (critical Ruff checks, Python compile checks, optional pytest discovery)
  - `Dependency Review` (PR dependency risk gate)
  - `Python Vulnerability Scan` (`pip-audit` on requirements)
  - `Secret Scan` (`gitleaks`)
  - `Container Security Scan` (Trivy image scan + SARIF upload + critical gate)
  - `SBOM Generate` (CycloneDX artifact)
  - `OSSF Scorecards` (scheduled security posture reporting)

### Changed
- Renamed settings key from `GENERAL_CHANNEL_ID` to `BOT_LOG_CHANNEL_ID` in bot runtime config and web settings UI.
- Kept backward compatibility by accepting `GENERAL_CHANNEL_ID` as a legacy fallback alias.
- Updated compose/example/wiki/docs references to include `BOT_LOG_CHANNEL_ID` and `bot_log.log`.
- Added `REDDIT_FEED_CHECK_SCHEDULE` to runtime config/docs and wired env changes to restart the Reddit feed monitor loop.
- Updated legal-policy documentation links to the new WickedYoda Terms of Service + Privacy Policy page (`https://wickedyoda.com/?p=3460`).
- Strengthened `/admin/account` password-change validation:
  - current password explicitly required and verified
  - new password must be entered twice and match
  - added client-side mismatch validation before submit
- Normalized `/staus` metric card table alignment:
  - consistent heading spacing
  - fixed label/value column widths
  - right-aligned numeric value column for consistent cross-card formatting
- Centered top header menu controls in the web GUI for consistent navigation alignment.
- Observability metrics now maintain a rolling 24-hour history in memory and display min/avg/max summary on `/staus`.
- Added background observability sampling every 60 seconds with retention pruning at 24 hours.
- Runtime log handling switched to timed rotation with retention controls:
  - default retention `90` days
  - default rotation interval `1` day
  - configurable via `LOG_RETENTION_DAYS` and `LOG_ROTATION_INTERVAL_DAYS`
- Updated packaging dependencies to address vulnerability findings:
  - pinned `wheel` to `0.46.2`
  - pinned `jaraco.context` to `6.1.0`
  - Docker build now upgrades `pip`/`setuptools`/`wheel`/`jaraco.context` before installing app requirements
- Web admin runtime supervision added:
  - auto-restarts web admin when it stops unexpectedly
  - allows up to 5 restarts within 10 minutes
  - when limit is exceeded, halts restarts and posts a critical alert to the bot log channel
  - if Discord loop is not ready yet, alert is queued and delivered on bot `on_ready`
  - after critical alert is posted, container shutdown is scheduled after 10 minutes
- Hardened Docker publish workflows:
  - upgraded action versions (`checkout`, `buildx`, `login`, `build-push`)
  - pull-request builds now validate image build without pushing to registry
- Stabilized `Container Security Scan` workflow:
  - SARIF generation step is non-blocking and uploads when present
  - policy failure now comes only from explicit critical-vulnerability gate
  - Trivy scanning scope limited to vulnerability scanning (`scanners: vuln`)
  - switched Trivy execution to direct CLI (`setup-trivy` + `trivy image`) for deterministic exit-code behavior
- Removed repo-managed `CodeQL` workflow to avoid conflict with GitHub CodeQL default setup.

## [2026-02-23] - Web Admin, Security, and Storage Overhaul

### Added
- Full web-admin account model with admin-created users only (no Discord `/login` flow).
- Reddit search commands:
  - `/search_reddit`
  - `!searchreddit`
  - returns top 5 matching posts from configured subreddit (`REDDIT_SUBREDDIT`, default `r/GlInet`)
- General channel prune commands for moderators:
  - `/prune_messages` (amount 1-500)
  - `!prune` (amount 1-500)
  - skips pinned messages and writes moderation logs
- User profile fields for web accounts:
  - first name
  - last name
  - display name
  - email management with current-password verification
- Self-service password change flow for existing users.
- Web GUI user-role model with two account types:
  - `Admin` (full management/write access)
  - `Read-only` (view-only across admin pages)
- Password visibility toggles in user-create/reset/account forms.
- Optional "keep me signed in" login mode for 5 days.
- Admin web controls for bot profile:
  - bot username
  - server nickname
  - avatar upload
- Admin web controls for command permissions with per-command modes:
  - default policy
  - public
  - disabled
  - custom roles (multi-role selection)
- Web observability page:
  - runtime snapshot cards for CPU, memory, I/O, network, and uptime
  - public read-only status URL at `/staus` (`/admin/observability` redirects)
  - log viewer moved to `/admin/logs` (login required)
  - log viewer supports dropdown selection and latest 500-line refresh
- Moderator slash command `/logs` for recent container error log retrieval (ephemeral).
- Container-wide error log file `data/container_errors.log`.
- Runtime log-level separation:
  - `LOG_LEVEL` for general runtime logging
  - `CONTAINER_LOG_LEVEL` for container error capture
- Reverse-proxy documentation page with common proxy examples:
  - Nginx
  - Caddy
  - Traefik
  - Apache
  - HAProxy

### Changed
- Migrated persistent runtime data to SQLite (`data/bot_data.db`) with WAL mode and tuned pragmas.
- Logging behavior updated for stronger operations auditing:
  - log directory resolution now prefers `/logs` when available
  - added `${LOG_DIR}/web_gui_audit.log` for web GUI interaction audit entries
  - web admin now writes `WEB_AUDIT` request records (method, path, endpoint, status, ip, user, latency)
  - added `LOG_HARDEN_FILE_PERMISSIONS` to enforce restrictive log permissions (`/logs` -> `0700`, log files -> `0600`) where supported
- Improved web-login reliability behind mixed direct/proxy access:
  - CSRF handling now rehydrates login token when missing server-side token and submitted token is present.
  - Session cookie `Secure` flag is now only enforced on effectively HTTPS requests (`request.is_secure` or `X-Forwarded-Proto=https`), preventing HTTP local/proxy lockouts.
- Explicitly pinned the following commands to moderator/admin default access policy (`MODERATOR_ROLE_ID` + `ADMIN_ROLE_ID`), while still allowing override in web GUI command permissions:
  - `add_role_member`
  - `bulk_assign_role_csv`
  - `ban_member`
  - `create_role`
  - `delete_role`
  - `edit_role`
  - `kick_member`
  - `remove_role_member`
  - `timeout_member`
  - `unban_member`
  - `untimeout_member`
- Hardened Reddit search command handling:
  - command now catches runtime/send exceptions and returns a user-safe failure message
  - Reddit result text is sanitized for Discord-safe output encoding
  - search output trimming now enforces a hard Discord-safe max length
- Hardened global slash-command error response behavior:
  - avoids secondary 40060 "Interaction has already been acknowledged" failures
  - returns explicit "command is still syncing" feedback for `CommandNotFound`
- Implemented merge-only legacy import on startup from old `/app/data` files (no overwrite of existing DB rows).
- Expanded moderation capability coverage for member/role operations and web-driven controls.
- Enforced stronger password policy globally:
  - minimum 6 characters
  - maximum 16 characters
  - at least 2 numbers
  - at least 1 uppercase character
  - at least 1 symbol
- Enforced password rotation every 90 days.
- Made session timeout configurable in the web GUI (5-minute steps, 5-30 minutes).
- Updated session handling to support inactivity timeout and remember-login mode together.
- Hardened web request validation for reverse proxies using:
  - `WEB_PUBLIC_BASE_URL`
  - forwarded host handling (`X-Forwarded-Host`, `X-Original-Host`, `Forwarded`)
- Improved local (non-HTTPS localhost) login behavior when secure cookies are enabled.
- Web GUI access model update:
  - read-only users can open all admin pages and navigation options
  - all non-exempt write actions are blocked server-side for read-only users
  - users page now assigns explicit roles (`Admin` / `Read-only`) instead of admin-only toggle language
- Added explicit web login/security decision logging for troubleshooting:
  - origin-policy blocks
  - CSRF validation blocks
  - session-loss warnings after recent successful login (proxy/cookie troubleshooting)
- Improved login page form semantics and field consistency:
  - associated labels (`for`/`id`)
  - password/email autocomplete attributes
  - consistent field sizing and styling
- Firmware monitor update behavior:
  - first-run baseline now captures the current firmware list without sending historical alerts
  - notifications now trigger only for true deltas (new entries or changed existing entries)
  - firmware notifications are now compact summaries instead of long per-entry posts

### Security
- CSRF protection enabled for state-changing requests.
- Same-origin enforcement for state-changing requests with proxy-aware host checks.
- Secure cookie support and strict cookie settings.
- Browser security headers hardened; COOP applied only for trustworthy origins (HTTPS/loopback).
- Added configurable session cookie `SameSite` policy (`WEB_SESSION_COOKIE_SAMESITE`) for reverse-proxy compatibility tuning.
- File permission hardening for sensitive files/directories where supported.
- Removed/blocked clear-text password logging patterns flagged by scanning.

### Ops and Deployment
- Updated `docker-compose.yml` to reflect current runtime/security variables.
- Updated Docker publish workflows to build and push multi-arch images for both `linux/amd64` and `linux/arm64`.
- Added/updated environment examples for new and compatibility variables:
  - `CONTAINER_LOG_LEVEL`
  - `DISCORD_LOG_LEVEL`
  - `WEB_PUBLIC_BASE_URL`
  - `WEB_TRUST_PROXY_HEADERS`
  - `WEB_SESSION_COOKIE_SECURE`
  - `WEB_SESSION_COOKIE_SAMESITE`
  - `WEB_ENFORCE_CSRF`
  - `WEB_ENFORCE_SAME_ORIGIN_POSTS`
  - compatibility aliases documented in `.env.example`
- Updated docs for proxy deployment, security posture, command access, and logging paths.
- Added architecture support guidance in:
  - `README.md`
  - `wiki/Docker-and-Portainer-Deploy.md`

## [2025-07-24] - Invite Tracking Enhancements

### Added
- `/enter_role` modal flow for 6-digit access code entry.
- Docker publish workflow for the `beta` branch.
- Persistent invite data via mounted `data/` volume.
- Automatic role assignment on invite-based joins.

### Changed
- Improved runtime logging and container output handling.
- Fixed syntax/runtime issues in `bot.py`.

## [2025-07-06] - Role Invite Bot Restructure

### Changed
- Reworked invite + code flow to multi-step interaction:
  1. `/submitrole`
  2. role capture
  3. invite/code generation
  4. join-time role assignment via invite mapping
  5. `/enter_role` for existing members

### Added
- Persistent role-code pairing.
- Code generation constraints to avoid long repeated-digit patterns.
- `/getaccess` for default access role assignment.

## [2026-03-20] - Web Session Timeout Options

### Changed
- `WEB_SESSION_TIMEOUT_MINUTES` now supports 5, 10, 15, 20, 30, 45, 60, 90, and 120 minute auto-logout values in the web GUI and env validation.

## [2026-03-20] - Deployment Publish Override Update

### Changed
- Docker/Compose web publish settings now use optional `WEB_HTTP_PUBLISH` and `WEB_HTTPS_PUBLISH` overrides.
- Leaving those values unset disables explicit host/IP pinning, which is the correct mode when the reverse proxy lives on another machine.

## [2025-07-05] - Core Functional Bot Build

### Added
- Dockerized deployment model.
- Initial slash-command access tooling.
- Persistent invite/role tracking files.
- Guild slash-command sync on startup.

## [2025-07-04] - Initial Commit

### Added
- Base Discord bot scaffold.
- `.env` token/guild configuration.
- Initial Dockerfile and CI pipeline.
