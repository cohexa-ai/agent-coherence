# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator`` with a certificate and key: which settings a
start takes, what its worker is told, and the command's own two requests.

A private address cannot be bound on every machine, so in this process
``10.0.0.5`` stands for loopback at the socket: the coordinator, its
certificate and every check of the address see ``10.0.0.5``."""

from __future__ import annotations

import contextlib
import os
import socket
import struct
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from ccs.adapters.claude_code import backend_pin, coordinator_server, lifecycle
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, ensure_coordinator, stop_coordinator
from ccs.adapters.claude_code.server_tls import TlsServerConfig
from ccs.cli import _coherence_client as cc
from ccs.cli import _routed_start, coherence_coordinator
from ccs.core.exceptions import BackendBindRefused, InsecureTransportRefused, RedirectRefused, TlsConfigError
from tests.tls_cert_helpers import CA_EXTENSIONS, OPENSSL, Issued, issue, server_extensions

ROUTED = "10.0.0.5"
LOOPBACK = "127.0.0.1"
CERT_ENV, KEY_ENV = "CCS_SERVE_TLS_CERT_FILE", "CCS_SERVE_TLS_KEY_FILE"
RUN_ONCE = LifecycleConfig(idle_shutdown_sec=0, sweep_interval_sec=0)
START_MODES = pytest.mark.parametrize(
    "mode", [(), ("--no-detach",), ("--_daemonized",)], ids=["detached", "in_process", "worker"]
)
_wait_for_shutdown = lifecycle.wait_for_shutdown


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith(("CCS_SERVE_", "CCS_REMOTE_", "CCS_TLS_", "CCS_REGISTRY_")):
            monkeypatch.delenv(name)


@pytest.fixture(autouse=True)
def _no_worker_serves(monkeypatch: pytest.MonkeyPatch) -> None:
    """A worker this process runs blocks once it serves, so a refusal that is
    lost would hang its test."""
    monkeypatch.setattr(lifecycle, "wait_for_shutdown", lambda _root: pytest.fail("the worker serves"))


@pytest.fixture
def workspace(tmp_path: Path) -> Iterator[Path]:
    root = (tmp_path / "workspace").resolve()
    root.mkdir()
    yield root
    stop_coordinator(root)


@pytest.fixture
def routed(routed_on_its_store: None, monkeypatch: pytest.MonkeyPatch) -> None:
    """The address, with SQLite in the place of a store that may serve it."""
    monkeypatch.setattr(backend_pin, "backend_compares_epoch", lambda _kind: True)


@pytest.fixture
def routed_on_its_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """The address, for a start on the store the environment selects."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    for name in ("bind", "connect"):
        real = getattr(socket.socket, name)

        def on_loopback(self: socket.socket, address: tuple[str, int], real: Callable[..., None] = real) -> None:
            real(self, (LOOPBACK, address[1]) if address[0] == ROUTED else address)

        monkeypatch.setattr(socket.socket, name, on_loopback)


@dataclass(frozen=True)
class _Certs:
    directory: Path
    ca: Issued
    server: Issued

    @property
    def config(self) -> TlsServerConfig:
        return TlsServerConfig(str(self.server.cert), str(self.server.key))

    @property
    def flags(self) -> list[str]:
        return ["--tls-cert", str(self.server.cert), "--tls-key", str(self.server.key)]


@pytest.fixture(scope="module")
def certs(tmp_path_factory: pytest.TempPathFactory) -> _Certs:
    if OPENSSL is None:
        pytest.skip("openssl CLI not on PATH")
    directory = tmp_path_factory.mktemp("certs")
    ca = issue(directory, "ca", CA_EXTENSIONS)
    return _Certs(directory, ca, issue(directory, "server", server_extensions(f"IP:{ROUTED}"), issuer=ca))


@dataclass
class _Spawns:
    """The command lines the command tried to start a worker with."""

    argv: list[list[str]] = field(default_factory=list)

    def worker_args(self) -> list[str]:
        [argv] = self.argv
        return argv[argv.index("--_daemonized"):]


@pytest.fixture
def spawns(monkeypatch: pytest.MonkeyPatch) -> _Spawns:
    seen = _Spawns()
    real_popen = coherence_coordinator.subprocess.Popen

    def popen(argv: list[str], **kwargs: object) -> object:
        if "--_daemonized" not in argv:
            return real_popen(argv, **kwargs)  # openssl
        seen.argv.append(argv)
        raise OSError("no worker in this test")

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", popen)
    return seen


def _run(workspace: Path, *args: str) -> int:
    return coherence_coordinator.main(["--root", str(workspace), *args])


def _refused_line(capsys: pytest.CaptureFixture[str]) -> str:
    """The one line a refusal prints, with nothing on stdout."""
    captured = capsys.readouterr()
    assert captured.out == ""
    assert len(captured.err.splitlines()) == 1, captured.err
    return captured.err


# ----------------------------------------------------------------------
# The settings a start takes
# ----------------------------------------------------------------------


class TestSettings:
    def test_a_start_with_no_tls_setting_spawns_the_worker_as_before(self, workspace: Path, spawns: _Spawns) -> None:
        assert _run(workspace) == 2
        assert spawns.worker_args() == ["--_daemonized", "--root", str(workspace), "--bind-host", LOOPBACK]

    def test_the_worker_gets_the_bind_host_and_both_paths(
        self, workspace: Path, certs: _Certs, spawns: _Spawns, routed: None
    ) -> None:
        assert _run(workspace, "--bind-host", ROUTED, *certs.flags) == 2
        assert spawns.worker_args() == [
            "--_daemonized", "--root", str(workspace), "--bind-host", ROUTED, *certs.flags,
        ]

    def test_a_flag_wins_over_its_variable_and_joins_the_other_one(
        self, workspace: Path, certs: _Certs, spawns: _Spawns, routed: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(CERT_ENV, "/nowhere/server.pem")
        monkeypatch.setenv(KEY_ENV, str(certs.server.key))
        assert _run(workspace, "--bind-host", ROUTED, "--tls-cert", str(certs.server.cert)) == 2
        assert spawns.worker_args()[-4:] == certs.flags

    def test_a_blank_flag_leaves_its_variable_to_count(
        self, workspace: Path, certs: _Certs, spawns: _Spawns, routed: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A start script passes one for a shell variable that is not set."""
        monkeypatch.setenv(CERT_ENV, str(certs.server.cert))
        monkeypatch.setenv(KEY_ENV, str(certs.server.key))
        assert _run(workspace, "--bind-host", ROUTED, "--tls-cert", "", "--tls-key", "") == 2
        assert spawns.worker_args()[-4:] == certs.flags

    def test_a_blank_flag_changes_nothing_on_a_loopback_bind(self, workspace: Path, spawns: _Spawns) -> None:
        assert _run(workspace, "--tls-cert", "", "--tls-key", "") == 2
        assert spawns.worker_args() == ["--_daemonized", "--root", str(workspace), "--bind-host", LOOPBACK]

    def test_a_relative_path_reaches_the_worker_as_an_absolute_one(
        self, workspace: Path, certs: _Certs, spawns: _Spawns, routed: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(certs.directory)
        assert _run(workspace, "--bind-host", ROUTED, "--tls-cert", "server.pem", "--tls-key", "server.key") == 2
        sent = spawns.worker_args()[-4:]
        assert [Path(sent[1]), Path(sent[3])] == [Path.cwd() / "server.pem", Path.cwd() / "server.key"]

    @START_MODES
    @pytest.mark.parametrize("given", ["--tls-cert", "--tls-key", CERT_ENV, KEY_ENV])
    def test_one_setting_without_the_other_is_refused(
        self, workspace: Path, certs: _Certs, spawns: _Spawns, routed: None, monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str], given: str, mode: tuple[str, ...],
    ) -> None:
        monkeypatch.setenv(KEY_ENV if given in ("--tls-cert", CERT_ENV) else CERT_ENV, "")
        if given.startswith("--"):
            args = [given, str(certs.server.cert)]
        else:
            args = []
            monkeypatch.setenv(given, str(certs.server.cert))
        assert _run(workspace, *mode, "--bind-host", ROUTED, *args) == 2
        line = _refused_line(capsys)
        missing = ("--tls-key", KEY_ENV) if given in ("--tls-cert", CERT_ENV) else ("--tls-cert", CERT_ENV)
        assert all(name in line for name in missing)
        assert spawns.argv == []

    @pytest.mark.parametrize("flags", [["--tls-cert"], ["--tls-key"], ["--tls-cert", "--tls-key"]], ids="+".join)
    def test_a_flag_on_a_loopback_bind_is_refused(
        self, workspace: Path, spawns: _Spawns, capsys: pytest.CaptureFixture[str], flags: list[str]
    ) -> None:
        assert _run(workspace, *(part for flag in flags for part in (flag, "/certs/file.pem"))) == 2
        assert "--bind-host" in _refused_line(capsys)
        assert spawns.argv == []

    @pytest.mark.parametrize("value", ["/nowhere/file.pem", "-----BEGIN PRIVATE KEY-----"])
    def test_the_variables_are_not_read_on_a_loopback_bind(
        self, workspace: Path, spawns: _Spawns, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv(CERT_ENV, value)
        monkeypatch.setenv(KEY_ENV, value)
        assert _run(workspace) == 2
        assert spawns.worker_args() == ["--_daemonized", "--root", str(workspace), "--bind-host", LOOPBACK]

    @pytest.mark.parametrize("mode", ["--check-store", "--rotate-secret", "--prepare-for-migration"])
    def test_a_mode_that_starts_nothing_ignores_the_settings(
        self, workspace: Path, spawns: _Spawns, routed: None, monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str], mode: str,
    ) -> None:
        (workspace / ".coherence").mkdir(mode=0o700)
        without = (_run(workspace, mode, "--bind-host", ROUTED), capsys.readouterr())
        monkeypatch.setenv(KEY_ENV, "-----BEGIN PRIVATE KEY-----")
        with_settings = _run(workspace, mode, "--bind-host", ROUTED, "--tls-cert", "/nowhere/server.pem")
        assert (with_settings, capsys.readouterr()) == without
        assert spawns.argv == []


# ----------------------------------------------------------------------
# Refusals of the files
# ----------------------------------------------------------------------


@START_MODES
def test_a_symlinked_key_is_refused_in_every_start_mode(
    workspace: Path, certs: _Certs, tmp_path: Path, spawns: _Spawns, routed: None,
    capsys: pytest.CaptureFixture[str], mode: tuple[str, ...],
) -> None:
    link = tmp_path / "link.key"
    link.symlink_to(certs.server.key)
    args = ["--bind-host", ROUTED, "--tls-cert", str(certs.server.cert), "--tls-key", str(link)]
    assert _run(workspace, *mode, *args) == 2
    line = _refused_line(capsys)
    assert str(link) in line and "symlink" in line
    assert spawns.argv == []
    assert not (workspace / ".coherence" / "state.db").exists()


@pytest.mark.parametrize("first_start", [True, False], ids=["new_workspace", "used_workspace"])
def test_a_worker_leaves_its_refusal_of_the_files_for_its_parent(
    workspace: Path, certs: _Certs, routed: None, capsys: pytest.CaptureFixture[str], first_start: bool
) -> None:
    if not first_start:
        (workspace / ".coherence").mkdir(mode=0o700)
    args = ["--bind-host", ROUTED, "--tls-cert", str(certs.server.cert), "--tls-key", "/nowhere/server.key"]
    assert _run(workspace, "--_daemonized", *args) == 2
    recorded = coherence_coordinator._recorded_refusal(workspace, os.getpid())
    assert recorded is not None and "/nowhere/server.key" in recorded
    assert recorded in _refused_line(capsys)


@pytest.mark.parametrize("mode", ["--no-detach", "--_daemonized"])
def test_files_that_change_after_the_check_are_refused_where_they_are_loaded(
    workspace: Path, certs: _Certs, routed: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], mode: str,
) -> None:
    def refuse(_config: TlsServerConfig) -> None:
        raise TlsConfigError("the TLS key changed", path=str(certs.server.key))

    monkeypatch.setattr(coordinator_server, "load_server_context", refuse)
    assert _run(workspace, mode, "--bind-host", ROUTED, *certs.flags) == 2
    assert "the TLS key changed" in _refused_line(capsys)
    recorded = coherence_coordinator._recorded_refusal(workspace, os.getpid())
    assert recorded == ("the TLS key changed" if mode == "--_daemonized" else None)


@pytest.mark.parametrize("mode", [(), ("--_daemonized",)], ids=["detached", "worker"])
@pytest.mark.parametrize("whole", [True, False], ids=["file", "body_on_one_line"])
def test_a_pasted_key_is_refused_by_the_name_of_its_variable_only(
    workspace: Path, certs: _Certs, spawns: _Spawns, routed: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], mode: tuple[str, ...], whole: bool,
) -> None:
    (workspace / ".coherence").mkdir(mode=0o700)
    lines = certs.server.key.read_text().splitlines()
    pasted = "\n".join(lines) if whole else "".join(lines[1:-1])
    monkeypatch.setenv(CERT_ENV, str(certs.server.cert))
    monkeypatch.setenv(KEY_ENV, pasted)
    assert _run(workspace, *mode, "--bind-host", ROUTED) == 2
    line = _refused_line(capsys)
    recorded = coherence_coordinator._recorded_refusal(workspace, os.getpid()) or ""
    assert KEY_ENV in line
    assert not any(secret in line + recorded for secret in pasted.splitlines())
    assert spawns.argv == []


def test_a_start_on_loopback_refuses_tls_before_it_writes_anything(workspace: Path, certs: _Certs) -> None:
    """A workspace's own clients speak plain HTTP to its loopback coordinator."""
    with pytest.raises(TlsConfigError):
        ensure_coordinator(workspace, config=RUN_ONCE, tls=certs.config)
    assert not (workspace / ".coherence").exists()


# ----------------------------------------------------------------------
# The store behind the address
# ----------------------------------------------------------------------


@START_MODES
def test_a_start_beyond_loopback_on_sqlite_is_refused_before_a_store_opens(
    workspace: Path, certs: _Certs, spawns: _Spawns, routed_on_its_store: None,
    capsys: pytest.CaptureFixture[str], mode: tuple[str, ...],
) -> None:
    assert _run(workspace, *mode, "--bind-host", ROUTED, *certs.flags) == 2
    line = _refused_line(capsys)
    assert "CCS_REGISTRY_URL" in line and "sqlite" in line
    assert spawns.argv == []
    assert not (workspace / ".coherence" / "state.db").exists()
    recorded = coherence_coordinator._recorded_refusal(workspace, os.getpid())
    assert (recorded is not None and recorded in line) if mode == ("--_daemonized",) else recorded is None


def test_a_detached_start_is_refused_over_its_store_with_no_look_into_a_closed_directory(
    workspace: Path, certs: _Certs, spawns: _Spawns, routed_on_its_store: None, capsys: pytest.CaptureFixture[str],
) -> None:
    """The other checks of a detached start are the worker's when this user
    cannot search ``.coherence``; this one needs nothing from there."""
    closed = workspace / ".coherence"
    closed.mkdir(mode=0o600)
    try:
        assert _run(workspace, "--bind-host", ROUTED, *certs.flags) == 2
        assert "CCS_REGISTRY_URL" in _refused_line(capsys)
        assert spawns.argv == []
    finally:
        closed.chmod(0o700)


def test_the_server_itself_refuses_the_store_and_leaves_nothing(
    workspace: Path, certs: _Certs, routed_on_its_store: None
) -> None:
    with pytest.raises(BackendBindRefused) as refused:
        coordinator_server.CoordinatorHTTPServer(workspace, bind_host=ROUTED, tls=certs.config)
    assert refused.value.cause == "config"
    assert list(workspace.iterdir()) == []


def test_the_store_is_refused_by_the_address_and_not_by_the_transport(
    workspace: Path, routed_on_its_store: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(coordinator_server, "assert_serve_transport_acknowledged", lambda *_args, **_kwargs: None)
    with pytest.raises(BackendBindRefused, match="CCS_REGISTRY_URL"):
        ensure_coordinator(workspace, config=RUN_ONCE, bind_host=ROUTED)


# ----------------------------------------------------------------------
# The command's own requests
# ----------------------------------------------------------------------


@pytest.fixture
def serving(workspace: Path, certs: _Certs, routed: None) -> int:
    """The port of a coordinator that serves https on the routed address."""
    port = ensure_coordinator(workspace, config=RUN_ONCE, bind_host=ROUTED, tls=certs.config)
    assert port > 0
    return port


def _status(workspace: Path, certs: _Certs) -> dict[str, object]:
    endpoint = replace(cc.resolve_endpoint(workspace), host=ROUTED, scheme="https", ca_file=str(certs.ca.cert))
    return cc.get(endpoint, "/status")


def test_a_start_in_this_process_serves_https_with_its_certificate(
    workspace: Path, certs: _Certs, routed: None
) -> None:
    assert _run(workspace, "--no-detach", "--bind-host", ROUTED, *certs.flags) == 0
    assert "auth_401_total" in _status(workspace, certs)


def test_the_worker_serves_https_with_its_certificate(
    workspace: Path, certs: _Certs, routed: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    answers: list[dict[str, object]] = []

    def ask_then_stop(root: Path) -> None:
        answers.append(_status(root, certs))
        stop_coordinator(root)
        _wait_for_shutdown(root)

    monkeypatch.setattr(lifecycle, "wait_for_shutdown", ask_then_stop)
    assert _run(workspace, "--_daemonized", "--bind-host", ROUTED, *certs.flags) == 0
    [status] = answers
    assert "auth_401_total" in status


def _drain(workspace: Path) -> int:
    return _run(workspace, "--bind-host", ROUTED, "--prepare-for-migration")


def test_a_drain_reaches_a_coordinator_that_serves_https(
    workspace: Path, certs: _Certs, serving: int, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("CCS_REMOTE_CA_FILE", str(certs.ca.cert))
    assert _drain(workspace) == 0, capsys.readouterr()
    assert "coordinator shutdown clean" in capsys.readouterr().out


def test_the_drain_keeps_the_identity_the_coordinator_is_held_to(
    workspace: Path, certs: _Certs, serving: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CCS_REMOTE_CA_FILE", str(certs.ca.cert))
    sent: list[cc.CoordinatorEndpoint] = []
    monkeypatch.setattr(cc, "post", lambda endpoint, *_args, **_kwargs: sent.append(endpoint) or {})
    _drain(workspace)
    [endpoint] = sent
    local = cc.resolve_endpoint(workspace)
    assert (endpoint.scheme, endpoint.host, endpoint.ca_file) == ("https", ROUTED, str(certs.ca.cert))
    assert (endpoint.port, endpoint.bearer, endpoint.pin) == (local.port, local.bearer, local.pin)


@pytest.mark.parametrize("cause", ["no_ca", "another_ca", "another_address"])
@pytest.mark.parametrize("confirmed", [True, False])
def test_a_drain_that_refuses_the_certificate_says_how_to_stop_the_coordinator(
    workspace: Path, certs: _Certs, tmp_path: Path, routed: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], cause: str, confirmed: bool,
) -> None:
    served = certs.server
    if cause == "another_address":
        served = issue(tmp_path, "elsewhere", server_extensions("IP:10.0.0.6"), issuer=certs.ca)
    if cause != "no_ca":
        ca = issue(tmp_path, "other-ca", CA_EXTENSIONS) if cause == "another_ca" else certs.ca
        monkeypatch.setenv("CCS_REMOTE_CA_FILE", str(ca.cert))
    port = ensure_coordinator(
        workspace, config=RUN_ONCE, bind_host=ROUTED, tls=TlsServerConfig(str(served.cert), str(served.key))
    )
    monkeypatch.setattr(_routed_start, "confirmed_worker_pid", lambda _root: 4242 if confirmed else None)

    assert _drain(workspace) == 2
    line = _refused_line(capsys)
    assert "TLS certificate verification failed" in line and "CCS_REMOTE_CA_FILE" in line
    assert ("`kill 4242`" in line) is confirmed
    assert ("could not be confirmed" in line) is not confirmed
    assert f"{ROUTED}:{port}" in line


@pytest.mark.parametrize("confirmed", [True, False])
def test_a_drain_that_meets_plain_http_says_how_to_stop_the_coordinator(
    workspace: Path, routed: None, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    confirmed: bool,
) -> None:
    """An earlier release can still be serving on the address."""
    monkeypatch.setattr(coordinator_server, "assert_serve_transport_acknowledged", lambda *_args, **_kwargs: None)
    port = ensure_coordinator(workspace, config=RUN_ONCE, bind_host=ROUTED)
    monkeypatch.setattr(_routed_start, "confirmed_worker_pid", lambda _root: 4242 if confirmed else None)

    assert _drain(workspace) == 2
    line = _refused_line(capsys)
    assert "plain HTTP" in line and f"{ROUTED}:{port}" in line
    assert ("`kill 4242`" in line) is confirmed
    assert ("could not be confirmed" in line) is not confirmed


def test_a_drain_with_an_unusable_ca_file_prints_one_line(
    workspace: Path, serving: int, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("CCS_REMOTE_CA_FILE", "/nowhere/ca.pem")
    assert _drain(workspace) == 2
    assert "/nowhere/ca.pem" in _refused_line(capsys)


@pytest.mark.parametrize("refusal", [RedirectRefused(302), InsecureTransportRefused(ROUTED)], ids=lambda e: type(e).__name__)
def test_a_drain_the_client_refuses_prints_one_line(
    workspace: Path, serving: int, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    refusal: Exception,
) -> None:
    def refuse(*_args: object, **_kwargs: object) -> None:
        raise refusal

    monkeypatch.setattr(cc, "post", refuse)
    assert _drain(workspace) == 2
    assert str(refusal) in _refused_line(capsys)


# ----------------------------------------------------------------------
# With the store in Postgres, a start reads /status before it reports a port
# ----------------------------------------------------------------------


@pytest.fixture
def postgres_selected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CCS_REGISTRY_URL", "postgresql://store.example/coherence")
    monkeypatch.setattr(coherence_coordinator, "_precheck_start", lambda *_args: None)


def _own_client_ca(certs: _Certs, tmp_path: Path, cause: str) -> tuple[Issued, str | None]:
    """The certificate a start is given and the CA file this host's own
    requests use, for each way the two do not fit."""
    if cause == "no_ca":
        return certs.server, None
    if cause == "unusable_ca":
        return certs.server, "/nowhere/ca.pem"
    if cause == "another_ca":
        return certs.server, str(issue(tmp_path, "other-ca", CA_EXTENSIONS).cert)
    san = {"another_address": "IP:10.0.0.6", "host_name_only": "DNS:coordinator.example"}[cause]
    return issue(tmp_path, "elsewhere", server_extensions(san), issuer=certs.ca), str(certs.ca.cert)


@pytest.mark.parametrize("cause", ["no_ca", "unusable_ca", "another_ca", "another_address", "host_name_only"])
def test_a_certificate_its_own_host_would_refuse_is_refused_before_a_worker_starts(
    workspace: Path, certs: _Certs, tmp_path: Path, spawns: _Spawns, routed: None, postgres_selected: None,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], cause: str,
) -> None:
    served, ca_file = _own_client_ca(certs, tmp_path, cause)
    if ca_file is not None:
        monkeypatch.setenv("CCS_REMOTE_CA_FILE", ca_file)
    assert _run(workspace, "--bind-host", ROUTED, "--tls-cert", str(served.cert), "--tls-key", str(served.key)) == 2
    assert "CCS_REMOTE_CA_FILE" in _refused_line(capsys)
    assert spawns.argv == []


def test_a_certificate_its_own_host_accepts_starts_a_worker(
    workspace: Path, certs: _Certs, spawns: _Spawns, routed: None, postgres_selected: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CCS_REMOTE_CA_FILE", str(certs.ca.cert))
    assert _run(workspace, "--bind-host", ROUTED, *certs.flags) == 2
    assert len(spawns.argv) == 1


def test_a_start_on_the_default_store_does_not_ask_for_the_ca(
    workspace: Path, certs: _Certs, spawns: _Spawns, routed: None
) -> None:
    assert _run(workspace, "--bind-host", ROUTED, *certs.flags) == 2
    assert len(spawns.argv) == 1


def _report(workspace: Path, port: int) -> int:
    return coherence_coordinator._report_port(coherence_coordinator._Start(workspace, ROUTED, False), port)


def test_the_status_read_uses_https_on_a_routed_address(
    workspace: Path, certs: _Certs, serving: int, postgres_selected: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("CCS_REMOTE_CA_FILE", str(certs.ca.cert))
    assert _report(workspace, serving) == 2
    # The body was read: this coordinator says that its store is not Postgres.
    assert "could not be read" not in _refused_line(capsys)


def test_a_status_read_refused_after_the_start_names_the_cause_and_the_coordinator(
    workspace: Path, certs: _Certs, serving: int, postgres_selected: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(_routed_start, "confirmed_worker_pid", lambda _root: 4242)
    assert _report(workspace, serving) == 2
    line = _refused_line(capsys)
    assert "TLS certificate verification failed" in line
    assert f"{ROUTED}:{serving}" in line and "`kill 4242`" in line


# ----------------------------------------------------------------------
# A coordinator that already answers on the address
# ----------------------------------------------------------------------


class _Answering:
    """A peer on a loopback port that answers each connection with ``answer``,
    then closes it, and keeps what it received."""

    def __init__(self, answer: Callable[[socket.socket], None]) -> None:
        self.received: list[bytes] = []
        self._answer = answer
        self._listener = socket.create_server((LOOPBACK, 0))
        self.port: int = self._listener.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        with contextlib.suppress(OSError):
            while True:
                peer, _ = self._listener.accept()
                with peer, contextlib.suppress(OSError):
                    peer.settimeout(5)
                    self.received.append(peer.recv(1 << 16))
                    self._answer(peer)

    def close(self) -> None:
        # Closing alone does not wake a blocked accept on Linux.
        with contextlib.suppress(OSError):
            self._listener.shutdown(socket.SHUT_RDWR)
        self._listener.close()
        self._thread.join(timeout=5)


@pytest.fixture
def answering() -> Iterator[Callable[[Callable[[socket.socket], None]], _Answering]]:
    peers: list[_Answering] = []

    def start(answer: Callable[[socket.socket], None]) -> _Answering:
        peers.append(_Answering(answer))
        return peers[-1]

    yield start
    for peer in peers:
        peer.close()


def _reset(peer: socket.socket) -> None:
    peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))


@pytest.mark.parametrize("mode", [(), ("--no-detach",)], ids=["detached", "in_process"])
@pytest.mark.parametrize("confirmed", [True, False])
def test_a_start_refuses_beside_a_coordinator_with_another_certificate(
    workspace: Path, certs: _Certs, tmp_path: Path, serving: int, spawns: _Spawns, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], confirmed: bool, mode: tuple[str, ...],
) -> None:
    """A renewed certificate is served only after a restart."""
    monkeypatch.setattr(_routed_start, "confirmed_worker_pid", lambda _root: 4242 if confirmed else None)
    renewed = issue(tmp_path, "renewed", server_extensions(f"IP:{ROUTED}"), issuer=certs.ca)
    args = ["--bind-host", ROUTED, "--tls-cert", str(renewed.cert), "--tls-key", str(renewed.key)]
    assert _run(workspace, *mode, *args) == 2
    line = _refused_line(capsys)
    assert f"{ROUTED}:{serving}" in line and str(renewed.cert) in line and "start again" in line
    assert ("`kill 4242`" in line) is confirmed
    assert ("could not be confirmed" in line) is not confirmed
    assert spawns.argv == []


def test_a_start_that_loses_the_race_to_another_certificate_is_refused(
    workspace: Path, certs: _Certs, tmp_path: Path, routed: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The other start's coordinator appears after this one looked for one."""
    renewed = issue(tmp_path, "renewed", server_extensions(f"IP:{ROUTED}"), issuer=certs.ca)
    real_popen = coherence_coordinator.subprocess.Popen

    def popen(argv: list[str], **kwargs: object) -> object:
        if "--_daemonized" not in argv:
            return real_popen(argv, **kwargs)  # ps
        ensure_coordinator(workspace, config=RUN_ONCE, bind_host=ROUTED, tls=certs.config)
        return SimpleNamespace(pid=os.getpid(), poll=lambda: None)

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", popen)
    args = ["--bind-host", ROUTED, "--tls-cert", str(renewed.cert), "--tls-key", str(renewed.key)]
    assert _run(workspace, *args) == 2
    line = _refused_line(capsys)
    assert "another certificate" in line and str(renewed.cert) in line


def test_a_certificate_that_changed_since_the_check_is_refused_on_one_line(
    workspace: Path, certs: _Certs, serving: int, capsys: pytest.CaptureFixture[str]
) -> None:
    tls = replace(certs.config, cert_file="/nowhere/server.pem")
    start = coherence_coordinator._Start(workspace, ROUTED, False, tls)
    assert coherence_coordinator._report_port(start, serving) == 2
    assert "/nowhere/server.pem" in _refused_line(capsys)


def test_a_start_beside_a_coordinator_with_its_certificate_reports_the_port(
    workspace: Path, certs: _Certs, serving: int, spawns: _Spawns, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(workspace, "--bind-host", ROUTED, *certs.flags) == 0
    assert capsys.readouterr().out == f"port={serving}\n"
    assert spawns.argv == []


def _joined(workspace: Path, certs: _Certs, port: int) -> int:
    start = coherence_coordinator._Start(workspace, ROUTED, False, certs.config)
    return coherence_coordinator._report_port(start, port)


@pytest.mark.parametrize("status", [b"HTTP/1.1 401 Unauthorized", b"HTTP/1.0 503 Busy"], ids=["401", "503"])
def test_a_start_refuses_beside_a_coordinator_that_answers_plain_http(
    workspace: Path, certs: _Certs, routed: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], answering: Callable[..., _Answering], status: bytes,
) -> None:
    monkeypatch.setattr(_routed_start, "confirmed_worker_pid", lambda _root: 4242)
    peer = answering(lambda sock: sock.sendall(status + b"\r\nConnection: close\r\n\r\n"))
    assert _joined(workspace, certs, peer.port) == 2
    line = _refused_line(capsys)
    assert "plain HTTP" in line and f"{ROUTED}:{peer.port}" in line and "`kill 4242`" in line
    assert peer.received and not any(b"authorization" in sent.lower() for sent in peer.received)


def test_a_plain_http_answer_is_read_to_its_end(answering: Callable[..., _Answering]) -> None:
    """A coordinator whose answer is cut off prints an error of its own."""
    ends: list[bytes] = []

    def in_parts(sock: socket.socket) -> None:
        for part in (b"HTTP/1.0 403 Forbidden\r\n", b"Content-Length: 2\r\n\r\n", b"no"):
            sock.sendall(part)
            time.sleep(0.1)
        sock.shutdown(socket.SHUT_WR)
        ends.append(sock.recv(1))

    peer = answering(in_parts)
    assert _routed_start._answers_plain_http((LOOPBACK, peer.port))
    peer.close()
    assert ends == [b""]


def test_a_plain_http_answer_without_an_end_is_not_waited_for(answering: Callable[..., _Answering]) -> None:
    def keep_answering(sock: socket.socket) -> None:
        until = time.monotonic() + 3.0
        while time.monotonic() < until:
            sock.sendall(b"HTTP/1.0 200 OK\r\n" * 1000)

    peer = answering(keep_answering)
    started = time.monotonic()
    assert _routed_start._answers_plain_http((LOOPBACK, peer.port))
    assert time.monotonic() - started < 2.0


@pytest.mark.parametrize(
    "answer",
    [lambda sock: sock.sendall(b"\x15\x03\x03\x00\x02\x02\x28"), lambda _sock: None, _reset],
    ids=["tls_alert", "closes", "resets"],
)
def test_an_answer_that_is_neither_leaves_the_start_as_it_was(
    workspace: Path, certs: _Certs, routed: None, capsys: pytest.CaptureFixture[str],
    answering: Callable[..., _Answering], answer: Callable[[socket.socket], None],
) -> None:
    """A coordinator with every slot taken closes the connection too, so this is
    not read as a wrong one."""
    peer = answering(answer)
    assert _joined(workspace, certs, peer.port) == 0
    assert capsys.readouterr().out == f"port={peer.port}\n"
    assert peer.received and not any(b"authorization" in sent.lower() for sent in peer.received)


def test_a_silent_peer_leaves_the_start_as_it_was(
    workspace: Path, certs: _Certs, routed: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_routed_start, "_ANSWER_TIMEOUT_SEC", 0.2)
    with socket.create_server((LOOPBACK, 0)) as silent:
        assert _joined(workspace, certs, silent.getsockname()[1]) == 0


@START_MODES
@pytest.mark.parametrize("retired", ["CCS_TLS_TERMINATED", "CCS_SERVE_INSECURE"])
def test_a_start_beyond_loopback_without_a_certificate_is_refused_at_once(
    workspace: Path, spawns: _Spawns, routed: None, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], retired: str, mode: tuple[str, ...],
) -> None:
    monkeypatch.setenv(retired, "1")
    started: list[Path] = []
    monkeypatch.setattr(coherence_coordinator, "ensure_coordinator", lambda root, **_kwargs: started.append(root) or -1)
    assert _run(workspace, *mode, "--bind-host", ROUTED) == 2
    assert started == []
    line = _refused_line(capsys)
    assert all(name in line for name in ("--tls-cert", "--tls-key", retired))
    assert spawns.argv == []
    assert not (workspace / ".coherence" / "state.db").exists()
