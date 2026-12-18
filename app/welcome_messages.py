from __future__ import annotations

import base64
import binascii
import hashlib
import io
import random

import discord

DEFAULT_WELCOME_CHANNEL_MESSAGE = "Welcome to {guild_name}, {member_mention}."
DEFAULT_WELCOME_DM_MESSAGE = "Welcome to {guild_name}, {member_name}. We're glad you're here."

# Built-in rotation used when a guild has not configured its own channel welcome messages.
# Every entry must only use the placeholders documented in the guild settings page.
DEFAULT_WELCOME_CHANNEL_MESSAGES: tuple[str, ...] = (
    "Signal acquired: {member_mention} just joined {guild_name}. Welcome!",
    "Consider this your DHCP lease on {guild_name}, {member_mention} — reserved indefinitely. Welcome!",
    "Welcome to {guild_name}, {member_mention}! Fast connections, fresh firmware, friendly people — you'll fit right in.",
    "Welcome, {member_mention}! May your uptime be long and your firmware be fresh.",
    "Fresh off the WAN and into {guild_name}: welcome, {member_mention}!",
    "Glad you found us, {member_mention}! There's always a spare port and a seat here in {guild_name}.",
    "New member unlocked: {member_mention}. Welcome to {guild_name}!",
    "New arrival detected in {guild_name}: {member_mention}. Welcome aboard!",
    "Hey {member_mention}, welcome to {guild_name}! Take a look around — there's a thread for every question and a router for every shelf.",
    "{member_mention} has entered the network. Welcome to {guild_name}!",
    "Welcome to {guild_name}, {member_mention}! Good to have you here — let's get you connected.",
    "Welcome to {guild_name}, {member_mention}! Every great network starts with one more connection.",
    "Welcome aboard, {member_mention}! May your packets be plentiful and your ping be low.",
    "Welcome, {member_mention}! {guild_name} just got a little brighter — and our mesh a little stronger.",
    "Welcome to the community, {member_mention}! You're member #{member_count} and officially on the LAN.",
    "Hey {member_mention} — welcome to {guild_name}! Your signal is strong and the community is stronger. 📶",
    "Welcome to {guild_name}, {member_mention}! Grab a drink from the fridge and have a seat — the show is about to start.",
    "Welcome, {member_mention}! Pull up a chair, plug in a router, and make yourself at home in {guild_name}.",
    "A new face in {guild_name}! Welcome, {member_mention} — glad to have you on the mesh.",
    "Welcome, {member_mention}! The kettle's on, the Wi-Fi's connected, and there's a seat with your name on it.",
)



def split_welcome_channel_messages(raw_value) -> list[str]:
    """Turn the newline-separated web setting into a list of message templates."""
    return [line.strip() for line in str(raw_value or "").splitlines() if line.strip()]


def resolve_welcome_channel_messages(settings: dict) -> list[str]:
    """Precedence: configured rotation list, legacy single message, built-in series."""
    messages = split_welcome_channel_messages(settings.get("welcome_channel_messages"))
    if messages:
        return messages
    legacy_message = str(settings.get("welcome_channel_message") or "").strip()
    if legacy_message:
        return [legacy_message]
    return list(DEFAULT_WELCOME_CHANNEL_MESSAGES)


def build_welcome_message(template: str | None, member: discord.Member, *, default_template: str, logger):
    guild = member.guild
    safe_template = str(template or "").strip() or default_template
    mapping = {
        "member_mention": member.mention,
        "member_name": member.name,
        "display_name": member.display_name,
        "guild_name": guild.name,
        "member_count": str(getattr(guild, "member_count", 0) or 0),
        "account_created_at": f"<t:{int(member.created_at.timestamp())}:f>",
    }
    # Literal replacement rather than str.format(): admin-authored text may contain
    # arbitrary braces (JSON, shell snippets), which .format() would reject.
    rendered = safe_template
    for key, value in mapping.items():
        rendered = rendered.replace("{" + key + "}", str(value))
    return rendered


def _rotation_signature(messages: list[str]) -> str:
    return hashlib.sha256("\x1f".join(messages).encode("utf-8")).hexdigest()


def _is_valid_queue(queue, message_count: int) -> bool:
    if not isinstance(queue, list) or not queue:
        return False
    for index in queue:
        if not isinstance(index, int) or isinstance(index, bool):
            return False
        if index < 0 or index >= message_count:
            return False
    return len(set(queue)) == len(queue)


def select_welcome_channel_message(
    settings: dict,
    *,
    load_rotation_state=None,
    save_rotation_state=None,
    rng=None,
    logger=None,
) -> str:
    """Pick the next channel welcome message from a persisted shuffled queue.

    Every message in the list is used once per cycle, in a shuffled order. When the
    queue is exhausted it is reshuffled, avoiding an immediate repeat of the last
    message when more than one exists. The queue is persisted so restarts do not
    reset the rotation.
    """
    messages = resolve_welcome_channel_messages(settings)
    if len(messages) == 1:
        return messages[0]

    rng = rng or random.SystemRandom()
    loader = load_rotation_state or (lambda: None)
    saver = save_rotation_state or (lambda _state: None)
    try:
        state = loader()
    except Exception:
        if logger:
            logger.exception("Failed loading welcome message rotation state; reshuffling.")
        state = {}
    if not isinstance(state, dict):
        state = {}

    signature = _rotation_signature(messages)
    queue = state.get("queue")
    last = state.get("last")
    if state.get("signature") != signature or not _is_valid_queue(queue, len(messages)):
        queue = list(range(len(messages)))
        rng.shuffle(queue)
        if (
            len(queue) > 1
            and isinstance(last, int)
            and not isinstance(last, bool)
            and 0 <= last < len(messages)
            and queue[0] == last
        ):
            swap_with = rng.randrange(1, len(queue))
            queue[0], queue[swap_with] = queue[swap_with], queue[0]

    if not isinstance(queue, list):
        queue = list(range(len(messages)))
    selected_index = queue.pop(0)
    new_state = {"signature": signature, "queue": queue, "last": selected_index}
    try:
        saver(new_state)
    except Exception:
        if logger:
            logger.exception("Failed saving welcome message rotation state; continuing with selected message.")
    return messages[selected_index]


async def send_configured_welcome_messages(
    member: discord.Member,
    *,
    load_guild_settings,
    logger,
    load_rotation_state=None,
    save_rotation_state=None,
    rng=None,
):
    guild = member.guild
    settings = load_guild_settings(guild.id)
    image_payload = None
    image_filename = str(settings.get("welcome_image_filename") or "").strip() or "welcome-image.png"
    image_base64 = str(settings.get("welcome_image_base64") or "").strip()
    if image_base64:
        try:
            image_payload = base64.b64decode(image_base64)
        except (ValueError, binascii.Error):
            logger.warning("Configured welcome image for guild %s is not valid base64; ignoring image.", guild.id)
            image_payload = None

    welcome_channel_id = int(settings.get("welcome_channel_id") or 0)
    if welcome_channel_id > 0:
        welcome_channel = guild.get_channel(welcome_channel_id)
        if isinstance(welcome_channel, discord.TextChannel):
            try:
                channel_template = select_welcome_channel_message(
                    settings,
                    load_rotation_state=load_rotation_state,
                    save_rotation_state=save_rotation_state,
                    rng=rng,
                    logger=logger,
                )
                channel_file = None
                if image_payload and int(settings.get("welcome_channel_image_enabled") or 0) > 0:
                    channel_file = discord.File(io.BytesIO(image_payload), filename=image_filename)
                await welcome_channel.send(
                    build_welcome_message(
                        channel_template,
                        member,
                        default_template=DEFAULT_WELCOME_CHANNEL_MESSAGE,
                        logger=logger,
                    ),
                    file=channel_file,
                )
            except Exception:
                logger.exception(
                    "Failed sending welcome channel message for member %s in guild %s",
                    member.id,
                    guild.id,
                )
        else:
            logger.warning(
                "Configured welcome channel %s is not available as a text channel for guild %s",
                welcome_channel_id,
                guild.id,
            )

    if int(settings.get("welcome_dm_enabled") or 0) > 0:
        try:
            dm_file = None
            if image_payload and int(settings.get("welcome_dm_image_enabled") or 0) > 0:
                dm_file = discord.File(io.BytesIO(image_payload), filename=image_filename)
            await member.send(
                build_welcome_message(
                    settings.get("welcome_dm_message"),
                    member,
                    default_template=DEFAULT_WELCOME_DM_MESSAGE,
                    logger=logger,
                ),
                file=dm_file,
            )
        except discord.Forbidden:
            logger.info("Could not send welcome DM to member %s in guild %s: DMs disabled or blocked", member.id, guild.id)
        except Exception:
            logger.exception("Failed sending welcome DM to member %s in guild %s", member.id, guild.id)
