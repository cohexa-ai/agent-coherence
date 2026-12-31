# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What ``agent-coherence-coordinator`` needs beyond loopback: the certificate
and key a start serves with, the endpoint of the command's own requests, and
whether those requests would accept the certificate."""

from __future__ import annotations

import contextlib
import dataclasses
import os
import socket
import ssl
from pathlib import Path

from ccs.adapters.claude_code.auth import is_loopback_host
from ccs.adapters.claude_code.server_tls import (
    TlsServerConfig,
    first_certificate,
    load_server_context,
    refuse_pasted_pem,
)
from ccs.adapters.claude_code.stale_worker import confirmed_worker_pid
from ccs.cli._coherence_client import (
    CoordinatorEndpoint,
    build_tls_context,
    ca_file_setting,
    refuse_served_authority,
    resolve_endpoint,
)
from ccs.core.exceptions import TlsConfigError, TlsVerificationFailed

_CERT_NAMES = ("--tls-cert", "CCS_SERVE_TLS_CERT_FILE")
_KEY_NAMES = ("--tls-key", "CCS_SERVE_TLS_KEY_FILE")
#: Passes over a handshake in memory. TLS 1.2 needs two, TLS 1.3 one.
_HANDSHAKE_TURNS = 4
#: How long the coordinator on an address may take over one answer.
_ANSWER_TIMEOUT_SEC = 2.0
#: Reads of one plain HTTP answer. A coordinator's takes three.
_ANSWER_READS = 8


def serve_tls_config(bind_host: str, cert_flag: str | None, key_flag: str | None) -> TlsServerConfig | None:
    """The certificate and key this start is given, by flag or by variable, or
    None with neither. One without the other raises :class:`TlsConfigError`,
    as does a flag on a loopback bind. The variables are not read there: they
    may be exported for another coordinator, and every session starts one on
    loopback. A blank flag or variable is one not given."""
    if is_loopback_host(bind_host):
        if not cert_flag and not key_flag:
            return None
        raise TlsConfigError(
            f"{_CERT_NAMES[0]} and {_KEY_NAMES[0]} need a non-loopback --bind-host; "
            "a coordinator on loopback serves plain HTTP"
        )
    cert, key = _given_path(_CERT_NAMES, cert_flag), _given_path(_KEY_NAMES, key_flag)
    if cert is None and key is None:
        return None
    if cert is None or key is None:
        flag, variable = _CERT_NAMES if cert is None else _KEY_NAMES
        raise TlsConfigError(
            f"neither {flag} nor {variable} is set; a certificate and its key are given together"
        )
    return TlsServerConfig(cert, key)


def _given_path(names: tuple[str, str], flag_value: str | None) -> str | None:
    """The absolute path a setting gives. Links in it are not resolved: the
    check that refuses a link must still see one."""
    name, value = names[0], flag_value
    if not value:
        name, value = names[1], os.environ.get(names[1], "").strip()
    if not value:
        return None
    refuse_pasted_pem(value, name)
    return str(Path(value).absolute())


def command_endpoint(root: Path, bind_host: str) -> CoordinatorEndpoint:
    """The endpoint of this command's own requests to ``root``'s coordinator.
    One bound beyond loopback listens on that address alone, and serves https
    there."""
    endpoint = resolve_endpoint(root)
    if is_loopback_host(bind_host):
        return endpoint
    return dataclasses.replace(endpoint, host=bind_host, scheme="https", ca_file=ca_file_setting(os.environ))


def refuse_unverifiable_certificate(tls: TlsServerConfig, bind_host: str) -> None:
    """Raise what this command's own https request to the coordinator would
    raise, before there is one: a handshake in memory between the certificate
    and the client's own context."""
    ca_file = ca_file_setting(os.environ)
    client_context = build_tls_context(ca_file)
    to_client, to_server = ssl.MemoryBIO(), ssl.MemoryBIO()
    client = client_context.wrap_bio(to_client, to_server, server_hostname=bind_host)
    server = load_server_context(tls).wrap_bio(to_server, to_client, server_side=True)
    try:
        for _ in range(_HANDSHAKE_TURNS):
            if _has_shaken_hands(client):
                break
            _has_shaken_hands(server)
    except ssl.SSLError as exc:
        raise TlsVerificationFailed(bind_host, getattr(exc, "verify_message", None) or str(exc)) from exc
    if ca_file is not None:
        refuse_served_authority(bind_host, client.getpeercert(binary_form=True), client_context)


def _has_shaken_hands(side: ssl.SSLObject) -> bool:
    try:
        side.do_handshake()
    except ssl.SSLWantReadError:
        return False
    return True


def why_not_this_coordinator(address: tuple[str, int], tls: TlsServerConfig) -> str | None:
    """Why the coordinator that answers on ``address`` is not one that serves
    ``tls``, or None. It is asked for its certificate, then, when it gives none,
    for any answer to plain HTTP; no bearer is sent. An answer that is neither
    is no reason: a coordinator with every slot taken just closes."""
    served = _certificate_on(address)
    if served is None:
        return "speaks plain HTTP" if _answers_plain_http(address) else None
    if served == first_certificate(tls):
        return None
    return f"serves another certificate than {tls.cert_file}, and a new one is served only after a restart"


def why_https_failed(root: Path, endpoint: CoordinatorEndpoint) -> str | None:
    """Why this command's https request to ``endpoint`` got no answer, and how
    to go on, when ``root``'s coordinator speaks plain HTTP there: one started
    by an earlier release. None for any other cause."""
    if endpoint.scheme != "https" or not _answers_plain_http((endpoint.host, endpoint.port)):
        return None
    address = f"{endpoint.host}:{endpoint.port}"
    return f"the coordinator on {address} speaks plain HTTP. {how_to_stop(root, address)}"


def _certificate_on(address: tuple[str, int]) -> bytes | None:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    # Only compared with a file here, never trusted.
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    try:
        with (
            socket.create_connection(address, timeout=_ANSWER_TIMEOUT_SEC) as connection,
            context.wrap_socket(connection) as peer,
        ):
            return peer.getpeercert(binary_form=True)
    except OSError:
        return None


def _answers_plain_http(address: tuple[str, int]) -> bool:
    """Whether an answer from ``address`` starts as HTTP does. It is read to its
    end, within bounds: a coordinator whose answer is cut off prints an error."""
    answer = b""
    with (
        contextlib.suppress(OSError),
        socket.create_connection(address, timeout=_ANSWER_TIMEOUT_SEC) as connection,
    ):
        connection.sendall(b"GET / HTTP/1.0\r\n\r\n")
        for _ in range(_ANSWER_READS):
            if not (chunk := connection.recv(4096)):
                break
            answer += chunk
    return answer.startswith(b"HTTP/")


def how_to_stop(root: Path, address: str) -> str:
    """How to stop the coordinator that serves ``address`` when no request can.
    A ``kill`` is named only for a process confirmed as ``root``'s
    coordinator, since a pid can be used again."""
    pid = confirmed_worker_pid(root)
    if pid is None:
        return f"It could not be confirmed which process serves {address}, so stop that coordinator by hand"
    return f"The coordinator on {address} is pid {pid}; stop it with `kill {pid}`"
