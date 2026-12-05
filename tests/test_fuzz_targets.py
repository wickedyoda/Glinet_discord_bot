"""The fuzz targets must survive the inputs that already broke them once.

Atheris is not installed in the unit-test environment, so the shared exercise
bodies are replayed directly. Anything that crashes here is a bug the fuzzer
would find on its next run.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fuzz.targets import exercise_csv_cells, exercise_permission_rule  # noqa: E402

SAMPLES = [
    b"",
    b"user_id,role\n1,2\n",
    b"\xff\xfe\x00\x00binary",
    b"=cmd|' /C calc'!A0\n" * 3,
    b'"unterminated',
    b"a" * 10_000,
    # Found by the Atheris run on 2026-12-05: a bare CR inside an unquoted
    # field raised _csv.Error because the StringIO was built without newline="".
    b",\t\x00ab;b\r=a;\"ab\t\tb\"b;\t",
]


def test_csv_cells_never_raises():
    for sample in SAMPLES:
        exercise_csv_cells(sample)


def test_permission_rule_never_raises():
    for value in (None, "", "public", [], {}, {"mode": "custom"}):
        exercise_permission_rule(value)
    # Found by the Atheris run on 2026-12-05: a non-string mode reached
    # normalize_permission_mode and raised AttributeError on .strip().
    for value in ({"mode": 1}, {"mode": True}, {"mode": ["public"]}, {"mode": 3.5}):
        exercise_permission_rule(value)
    for value in ({}, {"role_ids": "1,2,3"}, {"roles": [1, "x"]}, {"public": True}):
        exercise_permission_rule(value)
