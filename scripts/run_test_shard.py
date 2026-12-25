"""Run one share of the test suite, so several machines can split it.

    uv run python scripts/run_test_shard.py 2/6 [pytest options]

Every test outside the ``pg`` tier is dealt out in turn, so the shares cover the suite exactly
once and the slow tests of one file are spread. The ``pg`` tier needs Postgres and runs whole.
"""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


class Share:
    """Keeps the tests of one share. Dealt from a sorted list, because some tests are collected
    in another order in each run and the shares are picked on different machines."""

    def __init__(self, share: int, of: int):
        self.share, self.of = share, of

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, config: pytest.Config, items: list[pytest.Item]):
        unstable = [item.nodeid for item in items if " at 0x" in item.nodeid]
        if unstable:
            raise pytest.UsageError(f"give this test an ID without a memory address: {unstable[0]}")
        dealt = sorted(items, key=lambda item: item.nodeid)
        mine = {id(item) for item in dealt[self.share - 1 :: self.of]}
        print(f"\nshare {self.share} of {self.of}: {len(mine)} of {len(items)} tests")
        config.hook.pytest_deselected(items=[i for i in items if id(i) not in mine])
        items[:] = [i for i in items if id(i) in mine]


def main() -> int:
    share, of = (int(n) for n in sys.argv[1].split("/"))
    if not 1 <= share <= of:
        sys.exit("usage: run_test_shard.py <share>/<of>, for example 2/6")
    sys.path.insert(0, str(ROOT))
    options = ["-m", "not pg", "-q", "--durations=5", *sys.argv[2:]]
    return pytest.main(options, plugins=[Share(share, of)])


if __name__ == "__main__":
    sys.exit(main())
