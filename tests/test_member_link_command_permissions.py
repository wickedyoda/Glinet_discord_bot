"""Member-link commands must keep their permission defaults in both copies.

The permission tables live in both ``bot.py`` and ``app/command_permissions.py``;
the per-command gate reads the bot copy, so a missing entry falls back to public.
These tests pin the new commands to the policy the feature is meant to enforce.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BOT_PY = ROOT / "bot.py"
PERMS_PY = ROOT / "app" / "command_permissions.py"

PUBLIC_KEYS = {"register", "unregister"}
MODERATOR_KEYS = {
    "link_pending",
    "link_approve",
    "link_reject",
    "link_map",
    "link_suggest",
}
ALL_KEYS = PUBLIC_KEYS | MODERATOR_KEYS


def _literal_map(path: Path, name: str) -> dict:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not isinstance(node.value, ast.Dict):
            continue
        if any(isinstance(target, ast.Name) and target.id == name for target in node.targets):
            result = {}
            for key, value in zip(node.value.keys, node.value.values, strict=True):
                if key is None:
                    continue
                result[ast.literal_eval(key)] = ast.unparse(value)
            return result
    raise AssertionError(f"{name} not found in {path}")


@pytest.mark.parametrize("path", [BOT_PY, PERMS_PY])
def test_member_link_command_defaults(path):
    defaults = _literal_map(path, "COMMAND_PERMISSION_DEFAULTS")
    for key in PUBLIC_KEYS:
        assert defaults[key] == "COMMAND_PERMISSION_DEFAULT_POLICY_PUBLIC"
    for key in MODERATOR_KEYS:
        assert defaults[key] == "COMMAND_PERMISSION_DEFAULT_POLICY_MODERATOR_IDS"


@pytest.mark.parametrize("path", [BOT_PY, PERMS_PY])
def test_member_link_commands_are_in_metadata(path):
    metadata = _literal_map(path, "COMMAND_PERMISSION_METADATA")
    for key in sorted(ALL_KEYS):
        assert key in metadata
