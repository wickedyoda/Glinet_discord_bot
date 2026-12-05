"""Atheris target: the CSV/XLSX cell parser must never raise on hostile input."""

import sys

import atheris

try:
    from fuzz.targets import exercise_csv_cells
except ImportError:  # ClusterFuzzLite copies the module flat next to the target
    from targets import exercise_csv_cells


def test_one_input(data: bytes) -> None:
    exercise_csv_cells(data)


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()
