"""CI dependency installs must stay hash-pinned.

Scorecard flagged ``pip install atheris`` in the fuzz workflow: an unpinned
install is the one place a compromised or re-published artifact can enter the
build without changing a lock file. The fuzz dependency now lives in
``requirements-fuzz.txt`` with a hash, and the workflow installs it with
``--require-hashes``.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))


def test_every_workflow_pip_install_is_hash_checked():
    offenders: list[str] = []
    for workflow in WORKFLOWS:
        for number, line in enumerate(workflow.read_text().splitlines(), 1):
            stripped = line.strip()
            if not stripped.startswith("pip install"):
                continue
            if "--require-hashes" in stripped:
                continue
            offenders.append(f"{workflow.name}:{number}: {stripped}")
    assert not offenders, "unhashed pip installs:\n" + "\n".join(offenders)


def test_fuzz_requirements_pin_versions_and_hashes():
    text = (ROOT / "requirements-fuzz.txt").read_text()
    requirements = [
        line
        for line in text.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    joined = "\n".join(requirements)
    # A continuation line carries the hash; check per requirement block.
    for block in re.split(r"\n(?=\S)", joined):
        assert "==" in block, f"unpinned requirement: {block!r}"
        assert "--hash=sha256:" in block, f"unhashed requirement: {block!r}"
