import subprocess
import sys

import pytest

import run_demo
from config.settings import load_settings


@pytest.mark.parametrize("delay,expected", [(None, [5, 25, 120]), (0, [0, 0, 0]), (12, [12, 12, 12])])
def test_demo_passes_delays_and_tls_flag(monkeypatch, delay, expected):
    calls = []
    terminated = []

    class Process:
        def __init__(self, command, **kwargs):
            self.command = command
            calls.append((command, kwargs))

        def poll(self):
            return None

        def terminate(self):
            terminated.append(self.command)

        def wait(self, **kwargs):
            return 0

    args = ["run_demo.py", "--no-tls", "--workers", "1"]
    if delay is not None:
        args.extend(["--backend-delay", str(delay)])
    monkeypatch.setattr(sys, "argv", args)
    monkeypatch.setattr(run_demo.subprocess, "Popen", Process)
    monkeypatch.setattr(run_demo.signal, "signal", lambda *args: None)
    monkeypatch.setattr(run_demo.time, "sleep", lambda seconds: None)
    assert run_demo.main() == 0
    assert terminated == [command for command, _ in calls]
    assert [int(command[-1]) for command, _ in calls[:3]] == expected
    assert "--no-tls" in calls[-1][0]
    assert not load_settings(calls[-1][0][2:]).tls_enabled


def test_missing_tls_fails_before_workers_start(tmp_path):
    import os
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, TLS_CERT=str(tmp_path / "missing.pem"), TLS_KEY=str(tmp_path / "key.pem"))
    result = subprocess.run([sys.executable, "core/prod_balancer.py"], cwd=root,
                            env=env, capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    assert "explicitly use --no-tls" in result.stderr
