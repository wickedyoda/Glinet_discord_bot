# Command Reference

This page lists every supported command style, access model, and common usage pattern.

## Access Model Summary

- Public/member commands: usable by normal guild members unless overridden in web admin command permissions.
- Moderator commands: restricted by moderator/admin role gates and command-permissions overrides.
- Web-admin-only actions: not exposed as Discord commands; managed only from web GUI by admin web users.
- Web GUI command overrides can also fully disable a command per guild.

Default role gates are configured with:

- `MODERATOR_ROLE_ID`
- `ADMIN_ROLE_ID`

Per-command overrides are configured in:

- `/admin/command-permissions`

## Role Access and Invite Commands

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `/enter_role` | Slash | Member/Public | none (Interactive Modal) | Opens a Discord popup modal dialog prompting for a 6-digit access code and assigns the mapped role upon submission (ephemeral confirmation). See [Join With an Invite Code](Join-With-Invite-Code.md). |
| `/submitrole` | Slash | Member/Public | `role` | Prompts for a target Discord role in the slash UI, then generates a dedicated invite link + paired 6-digit access code for that role. |
| `/restore_code` | Slash | Moderator | `role`, `code`, optional `invite` | Restores or recreates a specific 6-digit code for a role and either reuses the supplied invite URL/code or generates a fresh invite. |
| `/getaccess` | Slash | Member/Public | none | Assigns the server's configured default access role (`access_role_id`). |

Web variation:

- `/admin/role-access` shows stored invite/code mappings for the selected guild and allows pause, disable, activate, and manual restore/add actions. See [Role Access and Invites](Role-Access-and-Invites.md).

## Bulk CSV Role Assignment

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `/bulk_assign_role_csv` | Slash | Moderator | file + target role | Bulk role assignment from CSV; full result summary |

Web variation:

- `/admin/bulk-role-csv` provides a UI for upload + role select + report output.

## Ticket Commands

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `/ticket-search` | Slash | Tier 1+ | `query` | Search by ticket number or owner email |
| `/ticket-stats` | Slash | Tier 1+ | none | Shows open/closed counts |

All ticket search and stats responses are **ephemeral**; only the command user can see them.

> `/ticket` is not currently registered as a command. The supporting store and
> tier logic live in `app/tickets.py` and are used by the commands above, but
> there is no registered command that opens a new role-tier ticket.

## Freshdesk Ticket Commands

| Command | Type | Default Access | Parameters | Description |
|---|---|---|---|---|
| `/create-ticket` | Slash | Freshdesk Admin | none | Create a Freshdesk ticket via category picker and modal (Name, Email, Subject, Message) |
| `/support-ticket-search` | Slash | Freshdesk Admin | `email`, `ticket_id` (optional) | Search Freshdesk tickets by email and ticket number |
| `/support-ticket-view` | Slash | Freshdesk User or Admin | `ticket_id` | View a single ticket by ID |
| `/support-ticket-categories` | Slash | Freshdesk User or Admin | none | List knowledge-base solution categories |

All Freshdesk command responses are **ephemeral**, and each is rate-limited to one
use per 5 seconds per user. Role restrictions for these commands are configurable
in `/admin/command-permissions` or on `/admin/freshdesk/viewer`.

These commands are registered whether or not Freshdesk is enabled, but they refuse
to run until `FRESHDESK_DOMAIN` (or `FRESHDESK_BASE_URL`) and `FRESHDESK_API_KEY`
are set. `/create-ticket` additionally requires `FRESHDESK_ENABLED=true` and a
resolvable `FRESHDESK_TICKET_TARGET_CHANNEL_ID`.

## Search and Forum Commands

| Command | Type | Default Access | Parameters | Description |
|---|---|---|---|---|
| `/forum` | Slash | Tier 1+ | `query`, `limit` (optional) | Search the GL.iNet community forum |

## Tag and Auto-Reply Commands

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `!list` | Prefix | Member/Public | none | Lists configured tags |
| `!<tag>` | Prefix | Member/Public | tag key | Sends configured tag response |
| `/tag` | Slash | Member/Public | `tag` | Selects a stored tag response with autocomplete and posts it |

## Search Commands

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `/help` | Slash | Member/Public | optional `command` name | Shows overview help or command-specific help plus relevant wiki links |
| `/search_reddit` | Slash | Member/Public | query text | Top 5 matches from configured subreddit (default `r/GlInet`) |
| `!searchreddit` | Prefix | Member/Public | query text | Prefix Reddit search |
| `/search_forum` | Slash | Member/Public | query text | Forum-only results |
| `!searchforum` | Prefix | Member/Public | query text | Prefix forum-only search |
| `/search_openwrt_forum` | Slash | Member/Public | query text | Top 10 matches from [forum.openwrt.org](https://forum.openwrt.org/) |
| `!searchopenwrtforum` | Prefix | Member/Public | query text | Prefix OpenWrt forum search |
| `/search_kvm` | Slash | Member/Public | query text | KVM docs source |
| `!searchkvm` | Prefix | Member/Public | query text | Prefix KVM docs search |
| `/search_iot` | Slash | Member/Public | query text | IoT docs source |
| `!searchiot` | Prefix | Member/Public | query text | Prefix IoT docs search |
| `/search_router` | Slash | Member/Public | query text | Router docs v4 source |
| `!searchrouter` | Prefix | Member/Public | query text | Prefix router docs search |
| `/search_astrowarp` | Slash | Member/Public | query text | AstroWarp docs source (`docs.astrowarp.net`) |
| `!searchastrowarp` | Prefix | Member/Public | query text | Prefix AstroWarp docs search |

## Utility Commands

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `/ping` | Slash | Member/Public | none | Basic bot responsiveness check |
| `/sayhi` | Slash | Member/Public | none | Sends a short greeting and points users to `/help` |
| `/happy` | Slash | Member/Public | none | Sends a random puppy image when enabled |
| `/coin_flip` | Slash | Member/Public | none | Flips a coin |
| `/eight_ball` | Slash | Member/Public | question | Returns a magic 8-ball answer |
| `/meme` | Slash | Member/Public | none | Sends a random meme when the external API responds |
| `/dad_joke` | Slash | Member/Public | none | Sends a dad joke when the external API responds |
| `/shorten` | Slash | Member/Public | `url` | Creates a shortened URL using the configured shortener |
| `/expand` | Slash | Member/Public | shortened URL or code | Expands a shortened URL |
| `/uptime` | Slash | Member/Public | none | Reads the configured uptime/status summary when enabled |
| `/stats` | Slash | Member/Public | none | Sends your private member-activity summary for last 90 days, last 30 days, last 7 days, and last 24 hours |
| `/reminder create` | Slash | Member/Public | `message`, `when`, `repeat`, `channel`, `dm` | Creates a personal reminder; `when` accepts `10m`, `2h`, `1d`, `1w`, or a UTC date/time; supports once/daily/weekly |
| `/reminder list` | Slash | Member/Public | `page` (optional) | Lists your active reminders, 10 per page |
| `/reminder cancel` | Slash | Member/Public | `reminder_id` | Cancels one of your active reminders |

| `/diagnose_log_target` | Slash | Tier 1+ | none | Show the effective guild log channel target for this server |
| `/set_hello_channel` | Slash | Admin | `channel` | Set or disable the hello-only channel |
| `/set_hello_text` | Slash | Admin | `text` | Set the hello-only reply text |
| `/translate_channels_add` | Slash | Admin | `source_channel`, `target_channel`, `target_language`, `source_language`, `enabled` | Add an auto-translate channel mapping |
| `/translate_channels_list` | Slash | Admin | none | List auto-translate channel mappings in this server |
| `/translate_channels_remove` | Slash | Admin | `source_channel`, `target_channel`, `target_language` | Remove an auto-translate channel mapping |

## Country Nickname Commands

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `/country` | Slash | Member/Public | `code` (2 letters) | Applies or replaces nickname country suffix |
| `!country` | Prefix | Member/Public | code | Prefix equivalent |
| `/clear_country` | Slash | Member/Public | none | Removes country suffix |
| `!clearcountry` | Prefix | Member/Public | none | Prefix equivalent |

## Moderation and Role Management Commands

| Command | Type | Default Access | Parameters | Notes |
|---|---|---|---|---|
| `/create_role` | Slash | Moderator | role name + options | Creates role |
| `/edit_role` | Slash | Moderator | role + editable fields | Updates role properties |
| `/delete_role` | Slash | Moderator | role | Deletes role |
| `/add_role_member` | Slash | Moderator | member + role | Adds role to member |
| `!addrolemember` | Prefix | Moderator | member + role | Prefix equivalent |
| `/remove_role_member` | Slash | Moderator | member + role | Removes role from member |
| `!removerolemember` | Prefix | Moderator | member + role | Prefix equivalent |
| `/ban_member` | Slash | Moderator | member + optional reason | Bans member |
| `!banmember` | Prefix | Moderator | member + optional reason | Prefix equivalent |
| `/unban_member` | Slash | Moderator | user + optional reason | Unbans user |
| `!unbanmember` | Prefix | Moderator | user + optional reason | Prefix equivalent |
| `/kick_member` | Slash | Moderator | member + optional reason | Kicks member, uses prune setting |
| `!kickmember` | Prefix | Moderator | member + optional reason | Prefix equivalent |
| `/timeout_member` | Slash | Moderator | member + duration + reason | Applies timeout |
| `!timeoutmember` | Prefix | Moderator | member + duration + reason | Prefix equivalent |
| `/untimeout_member` | Slash | Moderator | member + optional reason | Removes timeout |
| `!untimeoutmember` | Prefix | Moderator | member + optional reason | Prefix equivalent |
| `/set_member_nickname` | Slash | Moderator | member + nickname + optional reason | Sets another member's server nickname |
| `/clear_member_nickname` | Slash | Moderator | member + optional reason | Clears another member's server nickname |
| `/voice_mute_member` | Slash | Moderator | member + `mute` bool + optional reason | Server-mutes or unmutes a member in voice |
| `/voice_deafen_member` | Slash | Moderator | member + `deafen` bool + optional reason | Server-deafens or undeafens a member in voice |
| `/voice_disconnect_member` | Slash | Moderator | member + optional reason | Disconnects a member from voice |
| `/voice_move_member` | Slash | Moderator | member + target voice channel + optional reason | Moves a member between voice channels |
| `/prune_messages` | Slash | Moderator | amount (1-500) | Removes recent messages in current channel (skips pinned) |
| `!prune` | Prefix | Moderator | amount (1-500) | Prefix channel prune |
| `/modlog_test` | Slash | Moderator | none | Sends test log to mod log channel |
| `!modlogtest` | Prefix | Moderator | none | Prefix equivalent |
| `/logs` | Slash | Moderator | optional line count | Returns recent container error lines (ephemeral) |
| `/random_choice` | Slash | Moderator | none | Randomly selects one eligible member, excluding moderator/admin role IDs and named staff roles (`Employee`, `Admin`, `Gl.iNet Moderator`); selected members are ineligible again for 7 days |

## Web-Admin-Only Actions (No Discord Command)

These are intentionally restricted to admin web users:

- Create/delete/promote/demote web users
- Reset web user passwords
- Update bot username and server nickname
- Upload bot avatar
- Change per-command role restrictions
- Change theme/session timeout/security-related web settings
- Edit tag JSON and apply runtime refresh

No `/login` or `!login` Discord command exists for creating web GUI users.

## Common Command Permission Variations

In `/admin/command-permissions`, each command can be set to:

- `default`: uses built-in command access (public vs moderator).
- `public`: opens command to all users.
- `disabled`: turns the command off for that guild.
- `custom_roles`: restricts command to one or more selected Discord roles.

Custom role restriction options:

- Multi-select dropdown with live guild role names.
- Manual role-ID input fallback for roles not returned in catalog.

## Troubleshooting

- Command missing from slash list:
  - Confirm bot startup completed command sync.
  - Confirm command is not disabled by Discord application command settings.
- Prefix command not responding:
  - Confirm message content intent and prefix handler configuration are active.
- Unexpected permission denial:
  - Check `/admin/command-permissions` override for that command.
  - Check `MODERATOR_ROLE_ID` and `ADMIN_ROLE_ID` values.

## Related Pages

- [Role Access and Invites](Role-Access-and-Invites.md)
- [Moderation and Logs](Moderation-and-Logs.md)
- [Web Admin Interface](Web-Admin-Interface.md)
- [Environment Variables](Environment-Variables.md)
