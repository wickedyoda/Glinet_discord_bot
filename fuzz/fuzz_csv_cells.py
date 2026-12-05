"""Atheris target: the CSV/XLSX cell parser must never raise on hostile input."""

import sys

import atheris

# Importing under the instrumentation context is what gives libFuzzer coverage
# feedback from the parser's branches; importing it outside means the fuzzer is
# flying blind and every input looks equally interesting.
with atheris.instrument_imports():
    try:
        from fuzz.targets import exercise_csv_cells
    except ImportError:  # running from a flat copy, as the CI job does
        from targets import exercise_csv_cells


def test_one_input(data: bytes) -> None:
    exercise_csv_cells(data)


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()
