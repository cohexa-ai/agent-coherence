# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What ``agent-coherence-coordinator`` needs beyond loopback: the certificate
and key a start serves with, the endpoint of the command's own requests, and
whether those requests would accept the certificate."""

from __future__ import annotations

import dataclasses
import os
import ssl
from pathlib import Path

from ccs.adapters.claude_code.auth import is_loopback_host
from ccs.adapters.claude_code.server_tls import TlsServerConfig, load_server_context, refuse_pasted_pem
from ccs.adapters.claude_code.stale_worker import confirmed_worker_pid
from ccs.cli._coherence_client import (
    CoordinatorEndpoint,
    build_tls_context,
    refuse_served_authority,
    resolve_endpoint,
)
from ccs.core.exceptions import TlsConfigError, TlsVerificationFailed

_CERT_NAMES = ("--tls-cert", "CCS_SERVE_TLS_CERT_FILE")
_KEY_NAMES = ("--tls-key", "CCS_SERVE_TLS_KEY_FILE")
#: Passes over a handshake in memory. TLS 1.2 needs two, TLS 1.3 one.
_HANDSHAKE_TURNS = 4


def serve_tls_config(bind_host: str, cert_flag: str | None, key_flag: str | None) -> TlsServerConfig | None:
    """The certificate and key this start is given, by flag or by variable, or
    None with neither. One without the other raises :class:`TlsConfigError`,
    as does a flag on a loopback bind. The variables are not read there: they
    may be exported for another coordinator, and every session starts one on
    loopback."""
    if is_loopback_host(bind_host):
        if cert_flag is None and key_flag is None:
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
    if value is None:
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
    return dataclasses.replace(endpoint, host=bind_host, scheme="https", ca_file=_own_ca_file())


def _own_ca_file() -> str | None:
    return os.environ.get("CCS_REMOTE_CA_FILE", "").strip() or None


def refuse_unverifiable_certificate(tls: TlsServerConfig, bind_host: str) -> None:
    """Raise what this command's own https request to the coordinator would
    raise, before there is one: a handshake in memory between the certificate
    and the client's own context."""
    ca_file = _own_ca_file()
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


def how_to_stop(root: Path, address: str) -> str:
    """How to stop the coordinator that serves ``address`` when no request can.
    A ``kill`` is named only for a process confirmed as ``root``'s
    coordinator, since a pid can be used again."""
    pid = confirmed_worker_pid(root)
    if pid is None:
        return f"It could not be confirmed which process serves {address}, so stop that coordinator by hand"
    return f"The coordinator on {address} is pid {pid}; stop it with `kill {pid}`"
