# Security Policy

This repository is maintained with a security-first posture for bot runtime, web admin access, and stored operational data.

## Supported Versions

Security updates are provided for:

- `main` branch (latest)
- Most recent tagged release

Older releases are best-effort only and may not receive backported fixes.

## Reporting a Vulnerability

Report vulnerabilities privately to:

- `wicked@wickedyoda.com`

Please include:

- Affected version/commit
- Reproduction steps
- Impact description
- Proposed mitigation (if available)

Do not open public issues for unpatched security vulnerabilities.

## Disclosure Process

- Reports are reviewed privately.
- Fixes are prepared and tested before public disclosure when feasible.
- Public disclosure should happen only after a fix or mitigation is available.

## Security and Privacy Baseline

Aligned with the project legal terms and privacy policy at:

- `https://wickedyoda.com/?p=3460`
  - Posted: March 2, 2026
- Discord Developer Terms of Service:
  - `https://support-dev.discord.com/hc/en-us/articles/8562894815383-Discord-Developer-Terms-of-Service`
- Discord Data Privacy FAQ for Developers:
  - `https://support-dev.discord.com/hc/en-us/articles/8563934450327-Discord-Data-Privacy-FAQ`

Project principles:

- No intentional sale of user data.
- Data use is limited to operational needs (bot/web admin functionality, security, and diagnostics).
- Sensitive data exposure should be minimized in logs, reports, and screenshots.

## Implemented Controls for Discord Security Expectations

This project implements the following controls to align with Discord developer security and privacy expectations:

- Discord platform compliance:
  - Only the privileged intents the bot actually uses are requested, and each is justified below
  - Message content is not used for analytics and is not sold; the moderation-excerpt and
    server-event-log exceptions are disclosed below
  - No user data is sold, and no data is used for advertising or profiling beyond the bot's own features
  - Data-deletion requests are honoured through the process documented in `tos_privacy.md` §22
  - The bot token and every other credential live in `.env`, which is git-ignored;
    `.env.example` and `docker-compose.yml` ship no working credential, no default password
    and no signing secret
- Web-only admin identity lifecycle:
  - No Discord `/login` or `!login` flow for web user creation
  - No public self-signup route
  - Admin-controlled account provisioning and privilege management
- Password and account protections:
  - Password hashing at rest
  - Password complexity policy enforcement
  - Forced password rotation every 90 days
  - Existing users can update password/email/profile fields in `My Account`
  - Login attempt throttling to reduce brute-force risk
- Session and browser protections:
  - CSRF validation on state-changing requests
  - Same-origin checks for POST/PUT/PATCH/DELETE
  - HttpOnly + SameSite session cookies
  - Optional secure session cookie mode for HTTPS proxy deployments
  - Restrictive security headers (CSP, frame deny, no-sniff, referrer policy, cache-control no-store, related cross-origin headers)
- Access control protections:
  - Admin route guards for sensitive web actions
  - Command permission model with default/public/custom role restrictions
  - Multi-role command restriction support in web GUI
  - Forum pages and forum activity export live in a separate `discourse` area that is Owner-only by default
- Data and storage protections:
  - SQLite persistence with WAL mode and foreign key enforcement
  - Merge-only legacy data migration to avoid overwriting existing records
  - Best-effort restrictive permissions for `.env`, data directory, and SQLite files
  - Request upload-size limits for file-based web actions
- Operational hardening:
  - Password hash upgrade path on successful login when stronger hash policy is detected
  - Security-focused documentation maintained in:
    - `SECURITY.md`
    - `wiki/Security-Hardening.md`

## Discord Data Handling

### Privileged intents requested, and why

| Intent | Why it is needed | What would break without it |
|---|---|---|
| `message_content` | The bot's prefix commands (`!help`, `!rules`, moderation helpers) and the automod rules read message text | Every prefix command, and automod, stop working |
| `members` (configurable via `ENABLE_MEMBERS_INTENT`) | Role names, member lookups, and activity attribution by member | Role-based commands, activity rankings and welcome messages lose member context |

Nothing else privileged is requested. `members` can be switched off for deployments that do not need it;
`message_content` cannot, because the command surface is prefix-based.

### What is not stored, and the exceptions

- **Activity analytics store counts, not text.** Message bodies are read in memory to decide whether a
  command or rule applies; no analytics row contains message content.
- **Moderation warnings do contain an excerpt.** When automod or a moderator records a warning, up to
  500 characters of the triggering message are stored in `moderation_warnings` with the matched term and
  case metadata. Clearing a warning sets `cleared_at` — it does **not** delete the row or its excerpt.
  Deletion happens on request (§22) or through direct database maintenance.
- **Server event logging can post content to Discord.** Where an operator configures a log channel,
  deleted-message events are posted there with the message content. That copy is held by the Discord
  server, not by the bot's database.
- **Discord–forum account links store link metadata, not the verification bio.** `/register` reads the
  public forum profile's About Me over HTTPS to confirm that the caller's Discord ID is present, then
  stores the guild ID, Discord user ID, Discord username, forum username, forum user ID, forum display
  name, link status, reviewer and timestamps. The bio text is not stored. Pending links do not join
  activity records; `/unregister` deletes the link and rejected claims are deleted immediately.

### Third-party transfers

No user data is sold. Feature-driven transfers happen only to services the operator configures, and are
described in `tos_privacy.md` §19:

- **Freshdesk** — ticket subject, description, requester name and email
- **Discourse** — public profile lookup (including About Me) for account ownership verification, the
  public forum post or announcement the bot is asked to create, and forum data used by enabled forum
  features
- **Reddit, YouTube, Uptime Kuma** — the specific objects those features read or write, when enabled;
  the read-only Reddit activity report reads public Reddit content or archives without credentials

Each of those services has its own retention and privacy terms; disabling the integration stops the
transfer.

### Retention, as implemented

| Record | Default | Control |
|---|---|---|
| Member-activity hourly counts | 90 days | `MEMBER_ACTIVITY_RECENT_RETENTION_DAYS` |
| Discord–forum account links | Until `/unregister`, moderator removal, or a deletion request | Rejected claims are deleted immediately |
| Operational logs | 30 days | `LOG_RETENTION_DAYS` |
| Moderation warnings (with excerpt) | Until deleted on request or by maintenance | Database; the web list is read-only |
| Guild settings and feature state | Until removed by an administrator | Web GUI |

Activity windows longer than the configured retention are not displayed, so the ranking cannot imply a
history the bot does not hold.

### Deletion requests

`tos_privacy.md` §22 sets out the process: a written request to **wicked@wickedyoda.com** identifying the
Discord user ID. Deletion covers activity records, stored identity fields (including Discord–forum
account links), and moderation rows including their excerpts. Because moderation rows have no in-app
delete control, removal is carried out at the
database level and confirmed in writing. Records under a security investigation or a legal obligation are
retained only for as long as that requirement lasts, and the response says which. Backup archives may
hold a copy for one retention cycle (14 days) before rotation removes it.

## Scope Notes

- Third-party services, plugins, and external platforms (for example Discord and other integrations) have their own security/privacy policies.
- Issues originating in third-party systems should still be reported, and will be triaged for project-side mitigations.
