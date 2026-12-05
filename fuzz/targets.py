"""Input exercises shared by the fuzz targets and their regression tests.

Keeping the bodies here means a sample input can be replayed in CI without
Atheris, while the ``fuzz_*.py`` wrappers stay thin.
"""

from __future__ import annotations

from app.command_permissions import normalize_command_permission_rule, normalize_role_ids
from app.csv_utils import parse_csv_cells


def exercise_csv_cells(data: bytes) -> None:
    """Parse arbitrary bytes as a member-role spreadsheet export."""
    parse_csv_cells(data)


def exercise_permission_rule(raw_rule: object) -> None:
    """Normalise an arbitrary command-permission rule, as the settings importer would."""
    if isinstance(raw_rule, dict):
        normalize_role_ids(raw_rule.get("role_ids") or raw_rule.get("roles"))
        normalize_command_permission_rule(raw_rule)
        return
    normalize_command_permission_rule(raw_rule)
