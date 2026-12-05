"""Atheris target: command-permission rules arrive from JSON, so normalising one
must tolerate any shape an operator can paste into the settings form."""

import sys

import atheris

with atheris.instrument_imports():
    try:
        from fuzz.targets import exercise_permission_rule
    except ImportError:  # running from a flat copy, as the CI job does
        from targets import exercise_permission_rule


def test_one_input(data: bytes) -> None:
    # The first byte picks the shape, so the target reaches the non-dict branches
    # as well: the normaliser is called with raw JSON values, not only with the
    # well-formed dictionaries the GUI produces.
    if not data:
        exercise_permission_rule(None)
        return

    selector = data[0] % 5
    text = data[1:].decode("utf-8", "replace")
    parts = text.split("\x00")

    if selector == 0:
        exercise_permission_rule(None)
    elif selector == 1:
        exercise_permission_rule(text)
    elif selector == 2:
        exercise_permission_rule(int.from_bytes(data[1:5] or b"\x00", "big"))
    elif selector == 3:
        exercise_permission_rule(
            {
                "mode": parts[0][:24],
                "role_ids": (parts + [""])[1][:64],
                "public": bool(data[0] & 1),
            }
        )
    else:
        exercise_permission_rule(
            {
                "mode": int.from_bytes(data[1:3] or b"\x00", "big"),
                "roles": [text[:32], data[1:4].hex()],
                "allowed_roles": None,
            }
        )


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()
