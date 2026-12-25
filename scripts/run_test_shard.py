"""Run one share of the test suite, so several machines can split it.

    uv run python scripts/run_test_shard.py 2/6

Every test outside the ``pg`` tier is dealt out in turn, so the shares cover the suite exactly
once and the slow tests of one file are spread. The ``pg`` tier needs Postgres and runs whole.
"""

import subprocess
import sys
import tempfile
from pathlib import Path


def main() -> int:
    share, of = (int(n) for n in sys.argv[1].split("/"))
    if not 1 <= share <= of:
        sys.exit("usage: run_test_shard.py <share>/<of>, for example 2/6")
    pytest = [sys.executable, "-m", "pytest", "-m", "not pg"]
    collect = [*pytest, "--collect-only", "-q"]
    listing = subprocess.run(collect, capture_output=True, text=True, check=False)
    if listing.returncode != 0:
        sys.exit(listing.stdout + listing.stderr)
    tests = [line for line in listing.stdout.splitlines() if "::" in line]
    mine = tests[share - 1 :: of]
    print(f"share {share} of {of}: {len(mine)} of {len(tests)} tests", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        names = Path(tmp) / "tests.txt"
        names.write_text("\n".join(mine))
        run = [*pytest, "-q", "--durations=5", f"@{names}"]
        return subprocess.run(run, check=False).returncode


if __name__ == "__main__":
    sys.exit(main())
