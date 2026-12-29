# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A client sends its bearer to a non-loopback host over https only.

The refusal is made twice: where an endpoint is minted, so a wrong setting
fails before any work, and where a request gets its bearer, so an endpoint
built another way is held to it too. ``CCS_REMOTE_INSECURE``, which used to
admit plaintext, admits nothing."""

from __future__ import annotations

import dataclasses
import logging
import socket
from pathlib import Path

import pytest

from ccs.adapters.claude_code.auth import warn_retired_setting
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli import _coherence_client as cc
from ccs.cli._coherence_client import (
    CoordinatorEndpoint,
    CoordinatorUnavailable,
    RemoteCoordinatorConfig,
    resolve_remote_endpoint,
)
from ccs.core.exceptions import CoherenceError, InsecureTransportRefused

RETIRED = "CCS_REMOTE_INSECURE"
LOOPBACK_HOSTS = ["127.0.0.1", "localhost", "::1", "127.0.0.5"]
# Mapped IPv6 forms are routed whatever they map to: the standard library's own
# is_loopback answers differently for them across CPython patch releases.
ROUTED_HOSTS = ["10.0.0.5", "172.28.0.2", "coordinator.internal", "::ffff:8.8.8.8", "::ffff:127.0.0.1", "fd00::5"]
TRUTHY = ["1", "true", "YES", " on "]
FALSY = ["", " ", "0", "false", "no", "off"]


@pytest.fixture(autouse=True)
def _clean_process(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(RETIRED, raising=False)
    warn_retired_setting.cache_clear()


# ----------------------------------------------------------------------
# Where an endpoint is minted
# ----------------------------------------------------------------------


@pytest.mark.parametrize("env", [{}, {RETIRED: "1"}, {RETIRED: "0"}], ids=["unset", "set", "false"])
@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("host", LOOPBACK_HOSTS)
def test_loopback_takes_either_scheme_and_reads_no_acknowledgement(
    host: str, scheme: str, env: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.INFO):
        endpoint = resolve_remote_endpoint(host, 8080, "secret", scheme=scheme, env=env)
    assert (endpoint.host, endpoint.scheme) == (host, scheme)
    assert caplog.records == []


@pytest.mark.parametrize("ack", [None, *TRUTHY, *FALSY])
@pytest.mark.parametrize("host", ROUTED_HOSTS)
def test_a_routed_host_over_http_is_refused_whatever_the_acknowledgement(host: str, ack: str | None) -> None:
    env = {} if ack is None else {RETIRED: ack}
    with pytest.raises(InsecureTransportRefused) as refused:
        resolve_remote_endpoint(host, 8080, "secret", env=env)
    assert refused.value.host == host
    assert (RETIRED in str(refused.value)) is (ack in TRUTHY)


@pytest.mark.parametrize("host", ROUTED_HOSTS)
def test_a_routed_host_over_https_needs_nothing_else(host: str, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO):
        endpoint = resolve_remote_endpoint(host, 8443, "secret", scheme="https", env={})
    assert (endpoint.host, endpoint.scheme) == (host, "https")
    assert caplog.records == []


def test_the_refusal_names_the_settings_that_help() -> None:
    with pytest.raises(InsecureTransportRefused) as refused:
        resolve_remote_endpoint("10.0.0.5", 8080, "topsecret", env={})
    text = str(refused.value)
    assert all(name in text for name in ("10.0.0.5", "CCS_REMOTE_TLS", "CCS_REMOTE_CA_FILE"))
    assert "topsecret" not in text


def test_insecure_transport_refused_is_coherence_error() -> None:
    assert issubclass(InsecureTransportRefused, CoherenceError)


def test_the_acknowledgement_is_read_from_the_process_when_no_env_is_given(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(RETIRED, "1")
    with pytest.raises(InsecureTransportRefused, match=RETIRED):
        resolve_remote_endpoint("10.0.0.5", 8080, "secret")


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize(("host", "secret"), [("10.0.0.5", ""), ("", "secret")], ids=["no_secret", "no_host"])
def test_an_empty_host_or_secret_is_reported_before_the_transport(host: str, secret: str, scheme: str) -> None:
    with pytest.raises(CoordinatorUnavailable):
        resolve_remote_endpoint(host, 8443, secret, scheme=scheme, env={})


def test_the_settings_of_a_client_without_tls_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    monkeypatch.setenv("CCS_REMOTE_HOST", "10.0.0.5")
    monkeypatch.delenv("CCS_REMOTE_TLS", raising=False)
    config = RemoteCoordinatorConfig.from_env()
    assert config.enabled and config.host == "10.0.0.5"
    with pytest.raises(InsecureTransportRefused):
        resolve_remote_endpoint(config.host, config.port or 8080, "secret", scheme=config.scheme)


@pytest.mark.parametrize(
    ("host", "scheme", "expected"),
    [
        ("::1", "http", "http://[::1]:8080"),
        ("2001:db8::1", "https", "https://[2001:db8::1]:8080"),
        ("127.0.0.1", "http", "http://127.0.0.1:8080"),
    ],
)
def test_base_url_brackets_ipv6(host: str, scheme: str, expected: str) -> None:
    assert resolve_remote_endpoint(host, 8080, "secret", scheme=scheme, env={}).base_url == expected


# ----------------------------------------------------------------------
# The retired setting beside https
# ----------------------------------------------------------------------


def test_the_retired_setting_is_named_once_per_process(caplog: pytest.LogCaptureFixture) -> None:
    secret = "topsecret-bearer-value"
    with caplog.at_level(logging.INFO):
        for port in range(8443, 8448):
            resolve_remote_endpoint("10.0.0.5", port, secret, scheme="https", env={RETIRED: "1"})
    [record] = caplog.records
    assert record.levelno == logging.WARNING and RETIRED in record.getMessage()
    assert secret not in caplog.text


@pytest.mark.parametrize("value", FALSY)
def test_a_false_value_of_the_retired_setting_is_not_named(value: str, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO):
        resolve_remote_endpoint("10.0.0.5", 8443, "secret", scheme="https", env={RETIRED: value})
    assert caplog.records == []


# ----------------------------------------------------------------------
# Where a request gets its bearer
# ----------------------------------------------------------------------


@pytest.fixture
def no_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    def connect(_self: socket.socket, address: object) -> None:
        raise AssertionError(f"a connection to {address} was opened")

    monkeypatch.setattr(socket.socket, "connect", connect)


def _request(endpoint: CoordinatorEndpoint, method: str) -> None:
    if method == "get":
        cc.get(endpoint, "/status")
    else:
        cc.post(endpoint, "/hooks/pre-read", {"path": "x"})


@pytest.mark.parametrize("ack", [None, "1"])
@pytest.mark.parametrize("method", ["get", "post"])
def test_a_request_to_a_routed_host_over_http_sends_nothing(
    method: str, ack: str | None, no_connection: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    if ack is not None:
        monkeypatch.setenv(RETIRED, ack)
    built = CoordinatorEndpoint(port=8080, bearer="secret", host="10.0.0.5")
    minted = resolve_remote_endpoint("127.0.0.1", 8080, "secret", env={})
    for endpoint in (built, dataclasses.replace(minted, host="10.0.0.5")):
        with pytest.raises(InsecureTransportRefused):
            _request(endpoint, method)


def test_a_volume_given_a_plaintext_endpoint_sends_nothing(
    tmp_path: Path, no_connection: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    endpoint = CoordinatorEndpoint(port=8080, bearer="secret", host="10.0.0.5")
    with pytest.raises(InsecureTransportRefused):
        CoherentVolume(tmp_path, on_error="strict", remote_endpoint=endpoint)


# ----------------------------------------------------------------------
# The documentation
# ----------------------------------------------------------------------

_DOCS = Path(__file__).resolve().parents[1] / "docs"
_RETIRED = ("CCS_REMOTE_INSECURE", "CCS_SERVE_INSECURE", "CCS_TLS_TERMINATED")


@pytest.mark.parametrize(
    "name", ["--tls-cert", "--tls-key", "CCS_SERVE_TLS_CERT_FILE", "CCS_SERVE_TLS_KEY_FILE", *_RETIRED]
)
def test_the_guide_names_every_setting(name: str) -> None:
    assert name in (_DOCS / "guide.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("document", ["guide.md", "security.md"])
def test_a_retired_setting_is_named_only_as_one_that_does_nothing(document: str) -> None:
    paragraphs = (_DOCS / document).read_text(encoding="utf-8").split("\n\n")
    naming = [paragraph for paragraph in paragraphs if any(name in paragraph for name in _RETIRED)]
    assert naming
    assert [p for p in naming if "no longer do" not in p.replace("\n", " ") and "admit nothing" not in p] == []
