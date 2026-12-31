"""Unit 4 (R1): cross-host bind validation + configurable Host-allowlist.

Function-level, platform-agnostic (a real non-loopback bind is Linux-only and
lives in the netns harness, Unit 5). Covers the explicit-range bind validator,
the derived allowlist, and that a relaxed allowlist still 403s a third host
(the forged-Host logic, R7 #1).
"""

from __future__ import annotations

import pytest

from ccs.adapters.claude_code.auth import (
    build_host_allowlist,
    validate_bind_host,
    verify_host,
)


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost"])
def test_loopback_always_allowed_without_flag(host, monkeypatch):
    monkeypatch.delenv("CCS_REMOTE_COORDINATOR", raising=False)
    validate_bind_host(host)  # no raise


def test_nonloopback_requires_flag(monkeypatch):
    monkeypatch.delenv("CCS_REMOTE_COORDINATOR", raising=False)
    with pytest.raises(ValueError, match="CCS_REMOTE_COORDINATOR"):
        validate_bind_host("10.0.0.5")


@pytest.mark.parametrize("host", ["10.0.0.5", "172.16.3.4", "192.168.1.1"])
def test_private_range_accepted_with_flag(host, monkeypatch):
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    validate_bind_host(host)  # no raise


@pytest.mark.parametrize(
    "host",
    ["0.0.0.0", "127.0.0.2", "169.254.1.1", "100.64.0.1", "8.8.8.8", "notanip"],
)
def test_disallowed_bind_hosts_rejected_even_with_flag(host, monkeypatch):
    """is_private would wrongly admit 0.0.0.0 and 127.0.0.2 — explicit ranges reject."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    with pytest.raises(ValueError):
        validate_bind_host(host)


def test_build_allowlist_loopback_is_default(monkeypatch):
    monkeypatch.delenv("CCS_REMOTE_COORDINATOR", raising=False)
    assert build_host_allowlist("127.0.0.1") == frozenset({"localhost", "127.0.0.1"})


def test_build_allowlist_adds_validated_bind_host(monkeypatch):
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    allow = build_host_allowlist("10.0.0.5")
    assert "10.0.0.5" in allow
    assert {"localhost", "127.0.0.1"} <= allow


def test_relaxed_allowlist_still_rejects_third_host():
    # R7 #1: relaxing to admit the bind host must NOT admit anything else.
    allow = frozenset({"localhost", "127.0.0.1", "10.0.0.5"})
    assert verify_host("10.0.0.5", allow) is True
    assert verify_host("10.0.0.5:8080", allow) is True  # port stripped
    assert verify_host("attacker.example.com", allow) is False
    assert verify_host("10.0.0.6", allow) is False


def test_verify_host_default_allowlist_unchanged():
    assert verify_host("127.0.0.1") is True
    assert verify_host("localhost") is True
    assert verify_host("attacker.example.com") is False
    assert verify_host(None) is False


def test_build_allowlist_adds_validated_ipv6_bind_host(monkeypatch):
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    allow = build_host_allowlist("fc00::1")  # RFC-4193 unique-local
    assert "fc00::1" in allow
    assert {"localhost", "127.0.0.1"} <= allow


def test_verify_host_accepts_bracketed_ipv6():
    """A Host header for an IPv6 bind is bracketed ([addr]:port). The port-strip
    must parse the bracket form, not split on the address's own colons."""
    allow = frozenset({"localhost", "127.0.0.1", "fc00::1"})
    assert verify_host("[fc00::1]:8080", allow) is True
    assert verify_host("[fc00::1]", allow) is True  # no explicit port


def test_verify_host_rejects_other_bracketed_ipv6():
    """Relaxing to admit one IPv6 bind must NOT admit a different IPv6 host."""
    allow = frozenset({"localhost", "127.0.0.1", "fc00::1"})
    assert verify_host("[fc00::2]:8080", allow) is False
    assert verify_host("[::1]:8080", allow) is False  # not in allowlist


def test_verify_host_matches_equivalent_ipv6_spelling():
    """Equivalent IPv6 spellings (expanded vs compressed) resolve to the same
    allowlist entry — matching is on the normalized address, not the raw string."""
    allow = frozenset({"localhost", "127.0.0.1", "fc00::1"})
    assert verify_host("[fc00:0:0:0:0:0:0:1]:8080", allow) is True


def test_verify_host_rejects_malformed_bracket_and_hostname():
    """Fail-closed: a malformed bracket or a DNS-rebind hostname is rejected."""
    allow = frozenset({"localhost", "127.0.0.1", "fc00::1"})
    assert verify_host("[fc00::1", allow) is False  # missing closing bracket
    assert verify_host("[fc00::1]junk:8080", allow) is False  # junk after "]"
    assert verify_host("attacker.example.com", allow) is False  # DNS-rebind guard


@pytest.mark.parametrize(
    "host",
    [
        "[::ffff:127.0.0.1]:8080",  # IPv4-mapped IPv6 must NOT alias 127.0.0.1
        "[fc00::1%eth0]:8080",  # scope id must NOT match the non-scoped entry
        "2130706433",  # integer form of 127.0.0.1
        "0177.0.0.1",  # octal IPv4
        "127.1",  # abbreviated IPv4
        "localhost\r",  # trailing control char (no longer stripped)
    ],
)
def test_verify_host_rejects_ip_aliasing_and_malformed_forms(host):
    """Security: the normalized-IP fallback admits ONLY a host whose canonical IP
    is an allowlist entry — never an aliased/mapped/scoped/alt-radix spelling of
    one, and never a control-char-padded name."""
    allow = frozenset({"localhost", "127.0.0.1", "fc00::1"})
    assert verify_host(host, allow) is False


def test_coordinator_rejects_bad_bind_host(tmp_path, monkeypatch):
    """Constructing a coordinator with a disallowed bind raises at construction."""
    monkeypatch.delenv("CCS_REMOTE_COORDINATOR", raising=False)
    from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer

    with pytest.raises(ValueError):
        CoordinatorHTTPServer(tmp_path, bind_host="10.0.0.5")  # non-loopback, flag off


def test_coordinator_cli_has_bind_host_flag():
    """The coordinator CLI exposes --bind-host (default loopback) so the README's
    documented cross-host command actually works."""
    from ccs.cli.coherence_coordinator import build_parser

    assert build_parser().parse_args([]).bind_host == "127.0.0.1"
    assert build_parser().parse_args(["--bind-host", "10.0.0.5"]).bind_host == "10.0.0.5"


# ---------------------------------------------------------------------------
# A bind beyond loopback is admitted only with a certificate and key. The two
# settings that used to admit plaintext there admit nothing, and loopback reads
# neither.
# ---------------------------------------------------------------------------

from ccs.adapters.claude_code.auth import assert_serve_transport_acknowledged, warn_retired_setting


@pytest.fixture(autouse=True)
def _clean_process(monkeypatch):
    monkeypatch.delenv("CCS_TLS_TERMINATED", raising=False)
    monkeypatch.delenv("CCS_SERVE_INSECURE", raising=False)
    warn_retired_setting.cache_clear()


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost"])
def test_serve_guard_loopback_reads_no_env(host, monkeypatch, caplog):
    """Loopback: the guard returns without reading either env and logs nothing."""
    # Set BOTH to truthy — a loopback bind must ignore them entirely (byte-unchanged).
    monkeypatch.setenv("CCS_TLS_TERMINATED", "1")
    monkeypatch.setenv("CCS_SERVE_INSECURE", "1")
    with caplog.at_level("INFO", logger="ccs.adapters.claude_code.auth"):
        assert_serve_transport_acknowledged(host)  # no raise
    assert caplog.records == []


RETIRED = ("CCS_TLS_TERMINATED", "CCS_SERVE_INSECURE")
_retired_sets = pytest.mark.parametrize(
    "retired", [(), RETIRED[:1], RETIRED[1:], RETIRED], ids=["none", "terminated", "insecure", "both"]
)


@_retired_sets
def test_serve_guard_admits_a_routed_bind_that_serves_tls(retired, monkeypatch, caplog):
    """Each retired setting still set is named once per process: a start that
    waits for its store runs the guard many times."""
    for name in retired:
        monkeypatch.setenv(name, "1")
    with caplog.at_level("INFO"):
        for _ in range(3):
            assert_serve_transport_acknowledged("10.0.0.5", has_tls=True)
    assert [record.levelname for record in caplog.records] == ["WARNING"] * len(retired)
    assert all(name in record.getMessage() for name, record in zip(retired, caplog.records, strict=True))


@_retired_sets
def test_serve_guard_refuses_a_routed_bind_without_tls(retired, monkeypatch, caplog):
    for name in retired:
        monkeypatch.setenv(name, "1")
    with caplog.at_level("INFO"), pytest.raises(ValueError) as refused:
        assert_serve_transport_acknowledged("10.0.0.5")
    message = str(refused.value)
    assert all(name in message for name in ("10.0.0.5", "--tls-cert", "--tls-key"))
    assert [name for name in RETIRED if name in message] == list(retired)
    assert caplog.records == []


@pytest.mark.parametrize("falsey", ["0", "false", "no", "off", "", "  ", "nope"])
def test_serve_guard_falsey_values_behave_as_unset(falsey, monkeypatch, caplog):
    for name in RETIRED:
        monkeypatch.setenv(name, falsey)
    with caplog.at_level("INFO"):
        assert_serve_transport_acknowledged("10.0.0.5", has_tls=True)
    assert caplog.records == []
    with pytest.raises(ValueError) as refused:
        assert_serve_transport_acknowledged("10.0.0.5")
    assert not any(name in str(refused.value) for name in RETIRED)


@_retired_sets
def test_a_routed_coordinator_without_tls_is_not_constructed(retired, tmp_path, monkeypatch):
    """Each retired setting used to let a routed bind answer a bearer sent in
    the clear. Refused before the store opens."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    for name in retired:
        monkeypatch.setenv(name, "1")
    from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer

    with pytest.raises(ValueError, match="--tls-cert"):
        CoordinatorHTTPServer(tmp_path, bind_host="10.0.0.5")
    assert list(tmp_path.iterdir()) == []


# ---------------------------------------------------------------------------
# Regression: degraded-DNS bind stall.
#
# stdlib http.server.HTTPServer.server_bind calls socket.getfqdn(), which
# blocks on the host resolver — measured at 35 s on a macOS workstation with
# a stalled resolver, blowing the coordinator spawn's 10 s reachability window
# (_spawn_detached). The server binds loopback only, so the FQDN is cosmetic;
# _ThreadingHTTPServer.server_bind must never touch socket.getfqdn.
# ---------------------------------------------------------------------------


def test_server_bind_never_calls_getfqdn(monkeypatch):
    """Binding the coordinator's HTTP server must not perform reverse DNS."""
    import http.server as _http_server
    import socket as _socket

    from ccs.adapters.claude_code.coordinator_server import _ThreadingHTTPServer

    def _stalled_resolver(name: str = "") -> str:  # pragma: no cover - fail path
        raise AssertionError(
            "server_bind reached socket.getfqdn — this stalls coordinator "
            "startup past the 10 s spawn window when host DNS is degraded"
        )

    monkeypatch.setattr(_socket, "getfqdn", _stalled_resolver)
    monkeypatch.setattr(_http_server.socket, "getfqdn", _stalled_resolver)

    server = _ThreadingHTTPServer(
        ("127.0.0.1", 0),
        _http_server.BaseHTTPRequestHandler,
        concurrency_limit=4,
    )
    try:
        assert server.server_name == "127.0.0.1"
        assert server.server_port == server.server_address[1] > 0
    finally:
        server.server_close()
