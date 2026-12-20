"""Unit 1 (R0a): remote-endpoint transport + the default-off cross-host flag.

Verifies the loopback-only local path is byte-unchanged (``host`` defaults to
127.0.0.1) and that a remote host plumbs into ``base_url`` + the ``Host`` header,
plus the default-OFF ``RemoteCoordinatorConfig`` gate.
"""

from __future__ import annotations

import logging
import os

import pytest

from ccs.cli import _coherence_client as cc
from ccs.cli._coherence_client import (
    CoordinatorEndpoint,
    CoordinatorUnavailable,
    RemoteCoordinatorConfig,
    resolve_remote_endpoint,
)
from tests.coherence_link_helpers import call_beside_fifo

# --- CoordinatorEndpoint: local path unchanged, remote host plumbed ---------

def test_endpoint_default_host_is_loopback():
    ep = CoordinatorEndpoint(port=51234, bearer="deadbeef")
    assert ep.host == "127.0.0.1"
    assert ep.base_url == "http://127.0.0.1:51234"


def test_endpoint_positional_construction_still_works():
    # resolve_endpoint builds CoordinatorEndpoint(port=..., bearer=...); the new
    # defaulted host field must not break existing keyword/positional callers.
    ep = CoordinatorEndpoint(8080, "secret")
    assert ep.host == "127.0.0.1"


def test_endpoint_remote_host_in_base_url():
    ep = CoordinatorEndpoint(port=8080, bearer="deadbeef", host="10.0.0.5")
    assert ep.base_url == "http://10.0.0.5:8080"


def test_endpoint_scheme_defaults_to_http():
    # Unit 1 additive field: the default scheme keeps the loopback/plaintext
    # path byte-unchanged.
    ep = CoordinatorEndpoint(port=8080, bearer="deadbeef", host="10.0.0.5")
    assert ep.scheme == "http"
    assert ep.ca_file is None


def test_endpoint_https_scheme_renders_https_base_url():
    ep = CoordinatorEndpoint(
        port=8443, bearer="deadbeef", host="10.0.0.5", scheme="https"
    )
    assert ep.base_url == "https://10.0.0.5:8443"


@pytest.mark.parametrize("method", ["get", "post"])
def test_request_host_header_follows_endpoint_host(monkeypatch, method):
    captured: dict[str, str | None] = {}

    def fake_execute(req):
        captured["host"] = req.get_header("Host")
        return {"ok": True}

    monkeypatch.setattr(cc, "_execute", fake_execute)
    ep = CoordinatorEndpoint(port=8080, bearer="deadbeef", host="10.0.0.5")
    if method == "get":
        cc.get(ep, "/status")
    else:
        cc.post(ep, "/hooks/pre-read", {"path": "x"})
    assert captured["host"] == "10.0.0.5"


# --- resolve_remote_endpoint -----------------------------------------------

def test_resolve_remote_endpoint_builds_endpoint():
    # This test exercises endpoint plumbing for a REMOTE host, not the transport
    # guard — acknowledge the (test-only) plaintext link so the mint is not refused.
    ep = resolve_remote_endpoint(
        "10.0.0.5", 8080, "s3cr3t", env={"CCS_REMOTE_INSECURE": "1"}
    )
    assert (ep.host, ep.port, ep.bearer) == ("10.0.0.5", 8080, "s3cr3t")
    assert ep.base_url == "http://10.0.0.5:8080"


@pytest.mark.parametrize("host,secret", [("", "s"), ("10.0.0.5", "")])
def test_resolve_remote_endpoint_rejects_empty(host, secret):
    with pytest.raises(CoordinatorUnavailable):
        resolve_remote_endpoint(host, 8080, secret)


# --- a bearer that is not printable ASCII text on one line ------------------

_SENTINEL = "SENTINEL0123456789abcdef"
_UNSENDABLE = {
    "cr": f"{_SENTINEL}\rX",
    "lf": f"{_SENTINEL}\nX",
    "crlf": f"{_SENTINEL}\r\nX: y",
    "tab": f"{_SENTINEL}\tX",
    "nul": f"{_SENTINEL}\x00X",
    "delete": f"{_SENTINEL}\x7fX",
    "latin1": f"{_SENTINEL}\u00e9",
    "non_latin1": f"{_SENTINEL}\u20ac",
}
_unsendable = pytest.mark.parametrize("secret", list(_UNSENDABLE.values()), ids=list(_UNSENDABLE))


def _send(endpoint, method):
    if method == "get":
        return cc.get(endpoint, "/status")
    return cc.post(endpoint, "/hooks/pre-read", {"path": "x"})


def _assert_bearer_kept_out(refusal, caplog):
    assert type(refusal) is CoordinatorUnavailable
    assert refusal.__context__ is None and refusal.__cause__ is None
    for text in (str(refusal), repr(refusal.args), repr(vars(refusal))):
        assert _SENTINEL not in text
    for record in caplog.records:
        assert _SENTINEL not in record.getMessage()


@_unsendable
def test_resolve_remote_endpoint_refuses_a_bearer_that_is_not_one_printable_line(caplog, secret):
    with caplog.at_level(logging.DEBUG), pytest.raises(CoordinatorUnavailable) as refused:
        resolve_remote_endpoint("127.0.0.1", 8080, secret, env={})
    assert "printable ASCII" in str(refused.value)
    _assert_bearer_kept_out(refused.value, caplog)


@pytest.mark.parametrize("method", ["get", "post"])
@_unsendable
def test_request_refuses_a_bearer_that_is_not_one_printable_line(monkeypatch, caplog, method, secret):
    sent = []
    monkeypatch.setattr(cc, "_execute", sent.append)
    with caplog.at_level(logging.DEBUG), pytest.raises(CoordinatorUnavailable) as refused:
        _send(CoordinatorEndpoint(port=8080, bearer=secret), method)
    assert sent == []
    assert refused.value.never_sent is True
    _assert_bearer_kept_out(refused.value, caplog)


@pytest.mark.parametrize("method", ["get", "post"])
def test_request_carries_a_printable_bearer_unchanged(monkeypatch, method):
    sent = []
    monkeypatch.setattr(cc, "_execute", lambda req: sent.append(req) or {"ok": True})
    bearer = "Az09 -._~+/=!" * 4
    _send(CoordinatorEndpoint(port=8080, bearer=bearer), method)
    [req] = sent
    expected = {"Authorization": f"Bearer {bearer}", "Host": "127.0.0.1"}
    if method == "post":
        expected["Content-type"] = "application/json"
    assert req.headers == expected


# --- RemoteCoordinatorConfig: default OFF ----------------------------------

def test_flag_off_by_default():
    cfg = RemoteCoordinatorConfig.from_env(env={})
    assert cfg.enabled is False
    assert (cfg.host, cfg.port, cfg.secret) == (None, None, None)


@pytest.mark.parametrize("val", ["1", "true", "TRUE", "yes", "on"])
def test_flag_truthy_enables(val):
    cfg = RemoteCoordinatorConfig.from_env(env={"CCS_REMOTE_COORDINATOR": val})
    assert cfg.enabled is True


@pytest.mark.parametrize("val", ["", "0", "false", "no", "off", "  "])
def test_flag_falsy_stays_off(val):
    cfg = RemoteCoordinatorConfig.from_env(env={"CCS_REMOTE_COORDINATOR": val})
    assert cfg.enabled is False


def test_from_env_parses_host_port_and_secret_file(tmp_path):
    secret_file = tmp_path / "remote.secret"
    secret_file.write_text("  abc123  \n", encoding="utf-8")
    cfg = RemoteCoordinatorConfig.from_env(
        env={
            "CCS_REMOTE_COORDINATOR": "1",
            "CCS_REMOTE_HOST": "10.0.0.5",
            "CCS_REMOTE_PORT": "8080",
            "CCS_REMOTE_SECRET_FILE": str(secret_file),
        }
    )
    assert cfg.enabled is True
    assert (cfg.host, cfg.port, cfg.secret) == ("10.0.0.5", 8080, "abc123")


def test_from_env_missing_secret_file_yields_none(tmp_path):
    cfg = RemoteCoordinatorConfig.from_env(
        env={
            "CCS_REMOTE_COORDINATOR": "1",
            "CCS_REMOTE_SECRET_FILE": str(tmp_path / "nope.secret"),
        }
    )
    assert cfg.enabled is True
    assert cfg.secret is None


def test_from_env_non_numeric_port_is_none():
    cfg = RemoteCoordinatorConfig.from_env(
        env={"CCS_REMOTE_COORDINATOR": "1", "CCS_REMOTE_PORT": "notaport"}
    )
    assert cfg.port is None


def test_secret_file_symlink_is_rejected(tmp_path):
    # Hardening: a symlinked secret file is refused (O_NOFOLLOW) so an attacker
    # who can set CCS_REMOTE_SECRET_FILE cannot repoint it at another file.
    real = tmp_path / "real.secret"
    real.write_text("s3cr3t", encoding="utf-8")
    link = tmp_path / "link.secret"
    link.symlink_to(real)
    cfg = RemoteCoordinatorConfig.from_env(
        env={"CCS_REMOTE_COORDINATOR": "1", "CCS_REMOTE_SECRET_FILE": str(link)}
    )
    assert cfg.secret is None


# --- the remote secret file: regular files only, one printable line --------

_TOKEN = "0123456789abcdef0123456789abcdef"


def _secret_from(path, caplog):
    with caplog.at_level(logging.WARNING, logger=cc.__name__):
        return RemoteCoordinatorConfig.from_env(
            env={"CCS_REMOTE_COORDINATOR": "1", "CCS_REMOTE_SECRET_FILE": str(path)}
        ).secret


def _warnings(caplog):
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


def _secret_file(tmp_path, content: bytes, mode: int = 0o600):
    path = tmp_path / "remote.secret"
    path.write_bytes(content)
    os.chmod(path, mode)
    return path


@pytest.mark.parametrize("linked", [False, True], ids=["fifo", "link_to_fifo"])
def test_fifo_secret_file_is_refused_at_once(tmp_path, caplog, linked):
    fifo = tmp_path / "fifo.secret"
    os.mkfifo(fifo, 0o600)
    path = fifo
    if linked:
        path = tmp_path / "link.secret"
        path.symlink_to(fifo)
    assert call_beside_fifo(lambda: _secret_from(path, caplog), fifo) is None
    [warning] = _warnings(caplog)
    assert ("symlink" if linked else "not a regular file") in warning
    assert warning.count(str(path)) == 1


@pytest.mark.parametrize("kind", ["device", "directory"])
def test_non_regular_secret_file_is_refused(tmp_path, caplog, kind):
    path = tmp_path / "secret-dir" if kind == "directory" else os.devnull
    if kind == "directory":
        path.mkdir()
    elif not os.path.exists(path):
        pytest.skip(f"no {os.devnull} on this platform")
    assert _secret_from(path, caplog) is None
    [warning] = _warnings(caplog)
    assert "not a regular file" in warning
    assert warning.count(str(path)) == 1


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        (_TOKEN[:16].encode() + b"\xff" + _TOKEN[16:].encode(), "not UTF-8"),
        ("\ufeff".encode() + _TOKEN.encode(), "not printable ASCII"),
        (_TOKEN[:16].encode() + b"\n" + _TOKEN[16:].encode(), "not printable ASCII"),
        (b"", "empty"),
    ],
    ids=["not_utf8", "byte_order_mark", "two_lines", "empty"],
)
def test_unusable_secret_is_refused_without_logging_it(tmp_path, caplog, content, reason):
    path = _secret_file(tmp_path, content)
    assert _secret_from(path, caplog) is None
    [warning] = _warnings(caplog)
    assert reason in warning
    assert str(path) in warning
    for record in caplog.records:
        assert all(isinstance(arg, str) for arg in record.args)
        assert _TOKEN[:16] not in record.getMessage()
        assert _TOKEN[16:] not in record.getMessage()


@pytest.mark.parametrize(
    ("mode", "content"), [(0o600, _TOKEN + "\r\n"), (0o600, _TOKEN), (0o644, _TOKEN)]
)
def test_secret_file_is_read(tmp_path, caplog, mode, content):
    path = _secret_file(tmp_path, content.encode(), mode)
    assert _secret_from(path, caplog) == _TOKEN
    warnings = _warnings(caplog)
    if mode == 0o600:
        assert warnings == []
    else:
        [warning] = warnings
        assert "group/world-accessible" in warning and "644" in warning
        assert str(path) in warning and _TOKEN not in warning


def test_secret_pasted_in_place_of_a_path_is_never_logged(tmp_path, caplog, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert _secret_from(_TOKEN, caplog) is None
    [warning] = _warnings(caplog)
    assert "could not be read" in warning
    for record in caplog.records:
        assert _TOKEN not in record.getMessage()


@pytest.mark.skipif(not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root reads a 0o000 file")
@pytest.mark.parametrize("locked", ["file", "directory"])
def test_unreadable_secret_file_gives_the_reason(tmp_path, caplog, locked):
    home = tmp_path / "home"
    home.mkdir()
    path = _secret_file(home, _TOKEN.encode(), 0o000 if locked == "file" else 0o600)
    os.chmod(home, 0o000 if locked == "directory" else 0o700)
    try:
        assert _secret_from(path, caplog) is None
    finally:
        os.chmod(home, 0o700)
    [warning] = _warnings(caplog)
    assert "could not be read" in warning
    assert (str(path) in warning) == (locked == "file")


@pytest.mark.parametrize("env", [{}, {"CCS_REMOTE_SECRET_FILE": "  "}], ids=["unset", "blank"])
def test_no_secret_file_logs_nothing(caplog, env):
    with caplog.at_level(logging.WARNING, logger=cc.__name__):
        cfg = RemoteCoordinatorConfig.from_env(env={"CCS_REMOTE_COORDINATOR": "1", **env})
    assert cfg.secret is None
    assert _warnings(caplog) == []
