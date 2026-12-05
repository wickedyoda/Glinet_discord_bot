"""Atheris target: command-permission rules arrive from JSON, so normalising one
must tolerate any shape an operator can paste into the settings form."""

import sys

import atheris

try:
    from fuzz.targets import exercise_permission_rule
except ImportError:  # ClusterFuzzLite copies the module flat next to the target
    from targets import exercise_permission_rule


def test_one_input(data: bytes) -> None:
    # Split on NUL rather than using FuzzedDataProvider: its method names have
    # moved between Atheris releases, and this target only needs cheap shape
    # variation, not structured input.
    parts = data.decode("utf-8", "replace").split("\x00")
    padded = parts + [""] * (5 - len(parts))
    exercise_permission_rule(
        {
            "mode": padded[0][:24],
            "role_ids": padded[1][:64],
            "roles": padded[2][:64],
            "allowed_roles": padded[3][:64],
            "public": bool(data and data[0] & 1),
        }
    )


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()
