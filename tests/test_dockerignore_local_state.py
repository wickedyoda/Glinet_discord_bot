"""The Docker build context must not carry local development state.

``COPY . .`` sends the working tree, not the git index, so anything ignored by
git but present in the checkout still lands in the image. A developer's ``.venv``
did exactly that: it added a second interpreter, a duplicate dependency tree and
a stale ``setuptools`` that the image scanner reported as a HIGH advisory against
a package the image otherwise does not install at all.

These tests pin the exclusions so the context cannot quietly grow again.
"""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCKERIGNORE = ROOT / ".dockerignore"


def _patterns() -> set[str]:
    """Every non-comment .dockerignore line, without the trailing slash."""
    out: set[str] = set()
    for line in DOCKERIGNORE.read_text().splitlines():
        entry = line.strip()
        if not entry or entry.startswith("#") or entry.startswith("!"):
            continue
        out.add(entry.rstrip("/"))
    return out


def test_local_virtualenvs_are_excluded():
    """A venv in the checkout must never become a second interpreter in the image."""
    patterns = _patterns()
    for name in (".venv", "venv", "env", "ENV", ".audit_venv"):
        assert name in patterns, f"{name}/ is not excluded from the build context"


def test_tool_caches_and_scan_artefacts_are_excluded():
    patterns = _patterns()
    for name in (".pytest_cache", ".ruff_cache", ".mypy_cache", "htmlcov", "*.egg-info"):
        assert name in patterns, f"{name} is not excluded from the build context"
    for name in ("bandit-results.json", "semgrep-results.sarif"):
        assert name in patterns, f"{name} is not excluded from the build context"


def test_secrets_and_vcs_metadata_stay_excluded():
    """The exclusions this file already relied on must survive an edit."""
    patterns = _patterns()
    for name in (".env", ".env.*", ".git", "data"):
        assert name in patterns, f"{name} is no longer excluded from the build context"
    assert ".env.example" not in patterns, "the example env file must stay in the context"
