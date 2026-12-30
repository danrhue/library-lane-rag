#!/bin/bash
# Fleetdex test runner. Usage: ./run_tests.sh [unittest args]
# Uses the fleetdex venv python. Exits non-zero on any failure.
cd "$(dirname "$0")"
exec python3 -m unittest discover -s tests -v "$@"