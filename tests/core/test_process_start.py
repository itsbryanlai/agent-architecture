"""Each process of a deployment starts from a module of its own."""

import subprocess
import sys

import pytest


@pytest.mark.parametrize("module", ["agentos.control_api", "agentos.gateway.app", "agentos.worker"])
def test_a_process_can_load_its_own_module_first(module):
    """Fails if modules that import each other keep the console, the gateway or the worker from
    starting; inside this test run they are loaded already, so that takes a process of its own."""
    load = [sys.executable, "-c", f"import {module}"]
    done = subprocess.run(load, capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr
