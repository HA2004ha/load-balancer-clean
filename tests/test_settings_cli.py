import os

import pytest

from config.settings import load_settings, parse_backend_spec


@pytest.fixture
def clean_env(monkeypatch):

    for key in list(os.environ):
        if key.startswith(("LB_", "TLS_", "PG_", "REDIS_URL")):
            monkeypatch.delenv(key, raising=False)
    return monkeypatch


def test_defaults_come_from_env_layer(clean_env):
    s = load_settings([])
    assert (s.host, s.port) == ("0.0.0.0", 8443)
    assert s.mode == "l7" and s.algorithm == "least_latency"
    assert s.cache_enabled is True and s.max_inflight == 2000


def test_env_configures_workers_and_algorithm(clean_env):
    clean_env.setenv("LB_WORKERS", "6")
    clean_env.setenv("LB_ALGORITHM", "p2c")
    s = load_settings([])
    assert (s.workers, s.algorithm) == (6, "p2c")


def test_positional_arg_overrides_worker_count(clean_env):
    clean_env.setenv("LB_WORKERS", "8")
    assert load_settings([]).workers == 8
    assert load_settings(["4"]).workers == 4


@pytest.mark.parametrize("flag,expected", [("--l4", "l4"), ("--l7", "l7")])
def test_mode_flag(clean_env, flag, expected):
    assert load_settings([flag]).mode == expected


def test_cache_flag_wins_over_env(clean_env):
    clean_env.setenv("LB_USE_CACHE", "1")
    assert load_settings([]).cache_enabled is True
    assert load_settings(["--no-cache"]).cache_enabled is False
    assert load_settings(["--no-cache", "--cache"]).cache_enabled is True


def test_no_tls_flag_clears_paths(clean_env):
    s = load_settings(["--no-tls"])
    assert s.tls_cert == "" and s.tls_key == ""
    assert s.tls_enabled is False


def test_invalid_mode_is_a_hard_error(clean_env):
    clean_env.setenv("LB_MODE", "l8")
    with pytest.raises(ValueError, match="must be 'l4' or 'l7'"):
        load_settings([])


def test_backend_spec_parses_host_and_port():
    assert parse_backend_spec("127.0.0.1:9001,backend-b:9002") == [
        ("127.0.0.1", 9001), ("backend-b", 9002)]
    with pytest.raises(ValueError, match="expected host:port"):
        parse_backend_spec("noport")


def test_tls_paths_resolve_relative_to_repo_root(clean_env):

    s = load_settings([])
    assert os.path.isabs(s.tls_cert) and s.tls_cert.endswith("deploy/tls/cert.pem")
