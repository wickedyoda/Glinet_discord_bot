"""Atheris target: command-permission rules arrive from JSON, so normalising one
must tolerate any shape an operator can paste into the settings form."""

import sys

import atheris

try:
    from fuzz.targets import exercise_permission_rule
except ImportError:  # ClusterFuzzLite copies the module flat next to the target
    from targets import exercise_permission_rule


def test_one_input(data: bytes) -> None:
    provider = atheris.FuzzedDataProvider(data)
    exercise_permission_rule(
        {
            "mode": provider.ConsumeRandomLengthString(24),
            "role_ids": provider.ConsumeRandomLengthString(64),
            "roles": provider.ConsumeRandomLengthString(64),
            "allowed_roles": provider.ConsumeRandomLengthString(64),
            "public": provider.ConsumeBool(),
        }
    )


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()
