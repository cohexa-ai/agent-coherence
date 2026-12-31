# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A coordinator that serves https itself: the handshake never holds up the
other clients, plaintext gets no answer, and a certificate or key file that
cannot be used is refused before the store opens."""

from __future__ import annotations

import base64
import contextlib
import logging
import os
import socket
import ssl
import stat
import struct
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest
import yaml

import ccs
from ccs.adapters.claude_code import coordinator_server
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import (
    HANDLER_CONCURRENCY_LIMIT,
    CoordinatorHTTPServer,
)
from ccs.adapters.claude_code.server_tls import TlsServerConfig, first_certificate, load_server_context
from ccs.cli import _coherence_client as cc
from ccs.cli._coherence_client import CoordinatorEndpoint, CoordinatorUnavailable, get
from ccs.core.exceptions import TlsConfigError, TlsVerificationFailed
from tests.tls_cert_helpers import (
    CA_EXTENSIONS,
    OPENSSL,
    Issued,
    issue,
    requires_openssl,
    run_openssl,
    server_extensions,
)

LOOPBACK = "127.0.0.1"


def test_openssl_is_installed_where_ci_runs() -> None:
    """Without the command every test below is skipped, and nothing says so."""
    if not os.environ.get("CI"):
        pytest.skip("only CI must have it")
    assert OPENSSL is not None


@dataclass(frozen=True)
class _Certs:
    directory: Path
    ca: Issued
    server: Issued

    @property
    def config(self) -> TlsServerConfig:
        return _config(self.server)


def _config(issued: Issued) -> TlsServerConfig:
    return TlsServerConfig(str(issued.cert), str(issued.key))


@pytest.fixture(scope="module")
def certs(tmp_path_factory: pytest.TempPathFactory) -> _Certs:
    directory = tmp_path_factory.mktemp("certs")
    ca = issue(directory, "ca", CA_EXTENSIONS)
    return _Certs(directory, ca, issue(directory, "server", server_extensions(), issuer=ca))


@contextlib.contextmanager
def _serving(root: Path, tls: TlsServerConfig | None) -> Iterator[CoordinatorHTTPServer]:
    server = CoordinatorHTTPServer(root, port=0, instance_id="test-instance", tls=tls)
    server.serve_in_thread()
    try:
        yield server
    finally:
        server.shutdown()


@pytest.fixture
def https_coordinator(
    tmp_path: Path, certs: _Certs, monkeypatch: pytest.MonkeyPatch
) -> Iterator[CoordinatorHTTPServer]:
    monkeypatch.setattr(coordinator_server, "HANDLER_READ_TIMEOUT_SEC", 1.0)
    with _serving(tmp_path, certs.config) as server:
        yield server


def _endpoint(server: CoordinatorHTTPServer, ca: Issued) -> CoordinatorEndpoint:
    bearer = load_secret(server.coordinator_root)
    assert bearer is not None
    return CoordinatorEndpoint(
        port=server.port, bearer=bearer, host=LOOPBACK, scheme="https", ca_file=str(ca.cert)
    )


def _connect(server: CoordinatorHTTPServer) -> socket.socket:
    return socket.create_connection((LOOPBACK, server.port), timeout=10.0)


def _dispatches(server: CoordinatorHTTPServer, monkeypatch: pytest.MonkeyPatch) -> list[None]:
    """One entry per request that reaches the coordinator's dispatcher."""
    seen: list[None] = []
    acquire = server.acquire_handler_slot
    monkeypatch.setattr(server, "acquire_handler_slot", lambda: seen.append(None) or acquire())
    return seen


def _until(condition, budget_sec: float = 10.0) -> bool:  # type: ignore[no-untyped-def]
    deadline = time.monotonic() + budget_sec
    while not (met := condition()) and time.monotonic() < deadline:
        time.sleep(0.01)
    return bool(met)


def _slots_held(server: CoordinatorHTTPServer) -> int:
    return HANDLER_CONCURRENCY_LIMIT - server._server._concurrency_sem._value


def _received_until_closed(sock: socket.socket) -> bytes:
    """What the coordinator sends before it closes or resets ``sock``."""
    received = b""
    with contextlib.suppress(ConnectionError):
        while chunk := sock.recv(65536):
            received += chunk
    return received


# ----------------------------------------------------------------------
# Requests
# ----------------------------------------------------------------------


@requires_openssl
class TestRequests:
    def test_status_answers_over_verified_https(
        self, https_coordinator: CoordinatorHTTPServer, certs: _Certs
    ) -> None:
        assert "auth_401_total" in cc.get(_endpoint(https_coordinator, certs.ca), "/status")

    def test_a_plaintext_request_gets_no_http_answer_and_reaches_no_route(
        self, https_coordinator: CoordinatorHTTPServer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dispatched = _dispatches(https_coordinator, monkeypatch)
        secret = load_secret(https_coordinator.coordinator_root)
        with _connect(https_coordinator) as sock:
            sock.sendall(f"GET /status HTTP/1.0\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {secret}\r\n\r\n".encode())
            assert b"HTTP/" not in _received_until_closed(sock)
        assert dispatched == []

    def test_a_client_that_trusts_another_ca_sends_nothing(
        self, https_coordinator: CoordinatorHTTPServer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dispatched = _dispatches(https_coordinator, monkeypatch)
        other_ca = issue(tmp_path / "other", "other-ca", CA_EXTENSIONS)
        with pytest.raises(TlsVerificationFailed):
            cc.get(_endpoint(https_coordinator, other_ca), "/status")
        assert dispatched == []

    def test_the_server_accepts_tls_12_or_later_and_asks_for_no_certificate(self, certs: _Certs) -> None:
        context = load_server_context(certs.config)
        assert context.minimum_version == ssl.TLSVersion.TLSv1_2
        assert context.verify_mode == ssl.CERT_NONE

    def test_the_server_writes_no_session_keys(
        self, tmp_path: Path, certs: _Certs, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SSLKEYLOGFILE", str(tmp_path / "keys.log"))
        assert load_server_context(certs.config).keylog_filename is None
        assert not (tmp_path / "keys.log").exists()


# ----------------------------------------------------------------------
# Peers that do not finish their handshake
# ----------------------------------------------------------------------


@requires_openssl
class TestUnfinishedHandshakes:
    def test_a_silent_peer_does_not_hold_up_another_client(
        self, tmp_path: Path, certs: _Certs, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(coordinator_server, "HANDLER_READ_TIMEOUT_SEC", 5.0)
        with _serving(tmp_path, certs.config) as server, _connect(server):
            started = time.monotonic()
            assert _answers(_endpoint(server, certs.ca))
            assert time.monotonic() - started < 2.5

    def test_silent_peers_on_every_slot_and_one_more_do_not_stop_the_coordinator(
        self, tmp_path: Path, certs: _Certs, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The peer past the limit is met in the accept thread, so anything
        that waits on it there stops every client."""
        monkeypatch.setattr(coordinator_server, "HANDLER_READ_TIMEOUT_SEC", 2.0)
        with _serving(tmp_path, certs.config) as server, contextlib.ExitStack() as peers:
            for held in range(1, HANDLER_CONCURRENCY_LIMIT + 1):
                peers.enter_context(_connect(server))
                assert _until(lambda held=held: _slots_held(server) >= held), "a silent peer took no slot"
            past_the_limit = peers.enter_context(_connect(server))
            assert _until(lambda: server._server.handler_concurrency_overflows_total >= 1)
            assert b"HTTP/" not in _received_until_closed(past_the_limit)

            answer = _until(lambda: _answers(_endpoint(server, certs.ca)))
            assert answer, "the coordinator still refused requests past the read timeout"

    def test_a_client_past_the_limit_knows_nothing_was_sent(
        self, tmp_path: Path, certs: _Certs, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(coordinator_server, "HANDLER_READ_TIMEOUT_SEC", 8.0)
        with _serving(tmp_path, certs.config) as server, contextlib.ExitStack() as peers:
            for _ in range(HANDLER_CONCURRENCY_LIMIT):
                peers.enter_context(_connect(server))
            assert _until(lambda: _slots_held(server) == HANDLER_CONCURRENCY_LIMIT)
            with pytest.raises(CoordinatorUnavailable) as refused:
                cc.get(_endpoint(server, certs.ca), "/status")
            assert refused.value.never_sent is True

    def test_a_peer_that_sends_its_hello_byte_by_byte_is_dropped_at_the_read_timeout(
        self, https_coordinator: CoordinatorHTTPServer
    ) -> None:
        record_of_512_bytes = b"\x16\x03\x01\x02\x00" + bytes(512)
        with _connect(https_coordinator) as sock:
            started = time.monotonic()
            sock.settimeout(0.05)
            for byte in record_of_512_bytes:
                try:
                    sock.sendall(bytes([byte]))
                    if sock.recv(1024) == b"":
                        break
                except TimeoutError:
                    continue
                except ConnectionError:
                    break
            assert time.monotonic() - started < 3.0

    @pytest.mark.parametrize("reset", [False, True], ids=["closes", "resets"])
    def test_a_peer_that_leaves_in_the_handshake_frees_its_slot_quietly(
        self, https_coordinator: CoordinatorHTTPServer, capfd: pytest.CaptureFixture[str], reset: bool
    ) -> None:
        sock = _connect(https_coordinator)
        sock.sendall(b"\x16\x03\x01")
        assert _until(lambda: _slots_held(https_coordinator) == 1)
        if reset:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        sock.close()
        assert _until(lambda: _slots_held(https_coordinator) == 0, 0.8), "the slot waited for the read timeout"
        assert capfd.readouterr().err == ""

    @pytest.mark.parametrize("version", [ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3], ids=lambda v: v.name)
    def test_a_client_that_leaves_after_the_handshake_is_not_reported_as_an_error(
        self, https_coordinator: CoordinatorHTTPServer, certs: _Certs, capfd: pytest.CaptureFixture[str],
        version: ssl.TLSVersion,
    ) -> None:
        """A client that refuses the certificate it was shown leaves there."""
        context = ssl.create_default_context(cafile=str(certs.ca.cert))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.maximum_version = version
        with _connect(https_coordinator) as raw, context.wrap_socket(raw, server_hostname="127.0.0.1"):
            pass
        assert _until(lambda: _slots_held(https_coordinator) == 0, 0.8)
        assert capfd.readouterr().err == ""

    def test_a_silent_peer_does_not_hold_up_the_stop(
        self, tmp_path: Path, certs: _Certs, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(coordinator_server, "HANDLER_READ_TIMEOUT_SEC", 10.0)
        with _serving(tmp_path, certs.config) as server, _connect(server):
            assert _until(lambda: _slots_held(server) == 1)
            started = time.monotonic()
            server.shutdown()
            assert time.monotonic() - started < 5.0


def _answers(endpoint: CoordinatorEndpoint) -> bool:
    try:
        return "auth_401_total" in cc.get(endpoint, "/status")
    except CoordinatorUnavailable:
        return False


# ----------------------------------------------------------------------
# The certificate and key files
# ----------------------------------------------------------------------


def _refusal(root: Path, config: TlsServerConfig) -> TlsConfigError:
    """What building a coordinator with ``config`` raises, having opened no
    store."""
    with pytest.raises(TlsConfigError) as raised:
        CoordinatorHTTPServer(root, port=0, tls=config)
    assert not (root / ".coherence" / "state.db").exists()
    return raised.value


def _served_certificate(server: CoordinatorHTTPServer) -> bytes | None:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    with _connect(server) as raw, context.wrap_socket(raw) as peer:
        return peer.getpeercert(binary_form=True)


def _commented_out(pem: bytes) -> bytes:
    return b"".join(b"# " + line for line in pem.splitlines(keepends=True))


def _indented(pem: bytes) -> bytes:
    return b"".join(b"  " + line for line in pem.splitlines(keepends=True))


def _behind_255_characters(pem: bytes) -> bytes:
    return b"#" * 255 + pem


def _copied(source: Path, target: Path, mode: int) -> str:
    target.write_bytes(source.read_bytes())
    target.chmod(mode)
    return str(target)


@requires_openssl
class TestFiles:
    @pytest.mark.parametrize("field", ["cert_file", "key_file"])
    @pytest.mark.parametrize("shape", ["missing", "symlink", "fifo", "directory", "not_pem", "damaged_pem"])
    def test_a_file_that_cannot_be_used_is_refused(
        self, tmp_path: Path, certs: _Certs, field: str, shape: str
    ) -> None:
        path = tmp_path / shape
        if shape == "symlink":
            path.symlink_to(getattr(certs.config, field))
        elif shape == "fifo":
            os.mkfifo(path, 0o600)
        elif shape == "directory":
            path.mkdir(mode=0o700)
        elif shape == "not_pem":
            path.write_text("not a certificate or a key\n")
            path.chmod(0o600)
        elif shape == "damaged_pem":
            label = "CERTIFICATE" if field == "cert_file" else "PRIVATE KEY"
            path.write_text(f"-----BEGIN {label}-----\nAAAA\n-----END {label}-----\n")
            path.chmod(0o600)
        refusal = _refusal(tmp_path / "workspace", replace(certs.config, **{field: str(path)}))
        assert repr(str(path)) in str(refusal)
        assert refusal.path == str(path)

    @pytest.mark.parametrize("mode", [0o640, 0o604, 0o660, 0o644, 0o610])
    def test_a_key_others_can_reach_is_refused(self, tmp_path: Path, certs: _Certs, mode: int) -> None:
        key = _copied(certs.server.key, tmp_path / "server.key", mode)
        refusal = _refusal(tmp_path / "workspace", replace(certs.config, key_file=key))
        assert refusal.path == key
        assert f"{mode:04o}" in str(refusal)

    @pytest.mark.parametrize("mode", [0o664, 0o646])
    def test_a_certificate_others_can_write_is_refused(self, tmp_path: Path, certs: _Certs, mode: int) -> None:
        cert = _copied(certs.server.cert, tmp_path / "server.pem", mode)
        assert _refusal(tmp_path / "workspace", replace(certs.config, cert_file=cert)).path == cert

    def test_a_public_certificate_with_a_private_key_is_accepted(self, tmp_path: Path, certs: _Certs) -> None:
        cert = _copied(certs.server.cert, tmp_path / "server.pem", 0o644)
        key = _copied(certs.server.key, tmp_path / "server.key", 0o400)
        load_server_context(TlsServerConfig(cert, key))

    def test_the_key_of_another_certificate_is_refused(self, tmp_path: Path, certs: _Certs) -> None:
        refusal = _refusal(tmp_path / "workspace", replace(certs.config, key_file=str(certs.ca.key)))
        assert refusal.path == str(certs.ca.key)
        assert "does not belong to the certificate" in str(refusal)

    def test_a_key_of_another_type_is_refused_as_one_that_does_not_belong(self, tmp_path: Path, certs: _Certs) -> None:
        key = tmp_path / "ec.key"
        run_openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(key)], tmp_path)
        key.chmod(0o600)
        refusal = _refusal(tmp_path / "workspace", replace(certs.config, key_file=str(key)))
        assert "does not belong to the certificate" in str(refusal)

    def test_an_encrypted_key_is_refused_without_a_prompt(self, tmp_path: Path, certs: _Certs) -> None:
        """In a process with no terminal and an open stdin, which is where the
        prompt waits for ever."""
        key = tmp_path / "encrypted.key"
        run_openssl(
            ["rsa", "-in", str(certs.server.key), "-aes256", "-passout", "pass:secret", "-out", str(key)], tmp_path
        )
        key.chmod(0o600)
        code = (
            "import sys\n"
            "from ccs.adapters.claude_code.server_tls import TlsServerConfig, load_server_context\n"
            "from ccs.core.exceptions import TlsConfigError\n"
            "try: load_server_context(TlsServerConfig(*sys.argv[1:]))\n"
            "except TlsConfigError as exc: print(exc.path, exc)\n"
        )
        with subprocess.Popen(
            [sys.executable, "-c", code, str(certs.server.cert), str(key)],
            env={**os.environ, "PYTHONPATH": str(Path(ccs.__file__).parents[1])},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True, text=True,
        ) as child:
            assert child.stdout is not None
            try:
                child.wait(timeout=30)
            except subprocess.TimeoutExpired:
                child.kill()
                pytest.fail("the load waited for a passphrase")
            answer = child.stdout.read()
        assert answer.startswith(f"{key} ") and "encrypted" in answer

    @pytest.mark.parametrize("marking", ["CA:TRUE", "CA:FALSE", None])
    def test_a_self_signed_certificate_is_refused(self, tmp_path: Path, marking: str | None) -> None:
        extensions = ["subjectAltName=IP:127.0.0.1"]
        if marking is not None:
            extensions.append(f"basicConstraints=critical,{marking}")
        own = issue(tmp_path, "own", extensions)
        refusal = _refusal(tmp_path / "workspace", _config(own))
        assert refusal.path == str(own.cert)
        assert "self-signed" in str(refusal)

    @pytest.mark.parametrize("disguise", [_commented_out, _indented, _behind_255_characters])
    def test_a_block_the_server_skips_does_not_vouch_for_the_one_it_serves(
        self, tmp_path: Path, certs: _Certs, disguise: Callable[[bytes], bytes]
    ) -> None:
        own = issue(tmp_path, "own", ["subjectAltName=IP:127.0.0.1"])
        own.cert.write_bytes(disguise(certs.server.cert.read_bytes()) + own.cert.read_bytes())
        assert "self-signed" in str(_refusal(tmp_path / "workspace", _config(own)))

    @pytest.mark.parametrize(
        "written",
        [lambda pem: pem.replace(b" CERTIFICATE-", b" TRUSTED CERTIFICATE-"), lambda pem: b"#" * 254 + pem,
         lambda pem: b"#" * 508 + pem],
        ids=["other_label", "behind_254_characters", "behind_508_characters"],
    )
    def test_a_self_signed_certificate_only_the_server_finds_first_is_refused(
        self, tmp_path: Path, certs: _Certs, written: Callable[[bytes], bytes]
    ) -> None:
        """OpenSSL serves the first block with any of its certificate labels, and
        takes a line in pieces of 254 characters."""
        own = issue(tmp_path, "own", ["subjectAltName=IP:127.0.0.1"])
        own.cert.write_bytes(written(own.cert.read_bytes()) + certs.server.cert.read_bytes())
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(own.cert, own.key)
        assert _refusal(tmp_path / "workspace", _config(own)).path == str(own.cert)

    @pytest.mark.parametrize("before", [_commented_out, _indented, lambda _pem: b"\xef\xbb\xbf"],
                             ids=["commented_out", "indented", "byte_order_mark"])
    def test_the_certificate_read_from_the_file_is_the_one_served(
        self, tmp_path: Path, certs: _Certs, before: Callable[[bytes], bytes]
    ) -> None:
        cert = tmp_path / "server.pem"
        cert.write_bytes(before(certs.ca.cert.read_bytes()) + certs.server.cert.read_bytes())
        cert.chmod(0o644)
        config = replace(certs.config, cert_file=str(cert))
        with _serving(tmp_path / "workspace", config) as server:
            assert first_certificate(config) == _served_certificate(server)

    def test_a_certificate_followed_by_its_intermediate_is_accepted(self, tmp_path: Path, certs: _Certs) -> None:
        intermediate = issue(tmp_path, "intermediate", CA_EXTENSIONS, issuer=certs.ca)
        leaf = issue(tmp_path, "leaf", server_extensions(), issuer=intermediate)
        chain = tmp_path / "chain.pem"
        chain.write_bytes(leaf.cert.read_bytes() + intermediate.cert.read_bytes())
        chain.chmod(0o644)
        with _serving(tmp_path / "workspace", TlsServerConfig(str(chain), str(leaf.key))) as server:
            assert _answers(_endpoint(server, certs.ca))

    def test_the_file_checked_is_the_file_served(
        self, tmp_path: Path, certs: _Certs, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Files replaced between the check and the load are not the ones
        loaded."""
        cert = Path(_copied(certs.server.cert, tmp_path / "server.pem", 0o644))
        key = Path(_copied(certs.server.key, tmp_path / "server.key", 0o600))
        other = issue(tmp_path, "other", ["subjectAltName=IP:127.0.0.1"])
        load = ssl.SSLContext.load_cert_chain

        def load_after_a_swap(self: ssl.SSLContext, *args: object, **kwargs: object) -> None:
            other.cert.replace(cert)
            other.key.replace(key)
            load(self, *args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(ssl.SSLContext, "load_cert_chain", load_after_a_swap)
        with _serving(tmp_path / "workspace", TlsServerConfig(str(cert), str(key))) as server:
            assert _answers(_endpoint(server, certs.ca))


# The shortest key there is in PEM: an Ed25519 key of zeros.
_KEY_BODY = "MC4CAQAwBQYDK2VwBCIEI" + "A" * 43
_KEY_PEM = f"-----BEGIN PRIVATE KEY-----\n{_KEY_BODY}\n-----END PRIVATE KEY-----\n"


@pytest.mark.parametrize("field", ["cert_file", "key_file"])
@pytest.mark.parametrize(
    "pasted",
    [_KEY_PEM, _KEY_PEM.replace("\n", " "), f"{_KEY_BODY}\n{_KEY_BODY}", _KEY_BODY, f'"{_KEY_BODY}"',
     f"{_KEY_BODY} {_KEY_BODY}==", base64.b64encode(_KEY_PEM.encode()).decode()],
    ids=["pem", "pem_on_one_line", "body", "body_on_one_line", "body_in_quotes", "body_joined_by_spaces", "pem_in_base64"],
)
def test_a_pasted_key_is_refused_and_not_repeated(field: str, pasted: str) -> None:
    paths = {"cert_file": "/certs/server.pem", "key_file": "/certs/server.key", field: pasted}
    with pytest.raises(TlsConfigError) as raised:
        TlsServerConfig(**paths)
    shown = f"{raised.value} {raised.value.reason} {raised.value.path}"
    assert not any(part.strip('"') in shown for part in pasted.split())


@pytest.mark.parametrize(
    "path",
    ["MAINTAINED/certificates/production/coordinator/server.key", "./MAINTAINED/certificates/production/coordinator/key",
     "/MAINTAINED/certificates/production/coordinator/key", "MC/key"],
)
def test_a_path_is_not_taken_for_a_key(path: str) -> None:
    assert TlsServerConfig("/certs/server.pem", path).key_file == path


def test_the_files_can_be_given_as_path_objects() -> None:
    config = TlsServerConfig(Path("/certs/server.pem"), Path("/certs/server.key"))
    assert config == TlsServerConfig("/certs/server.pem", "/certs/server.key")


def test_a_failed_handshake_is_logged_for_debugging_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, request: pytest.FixtureRequest
) -> None:
    if OPENSSL is None:
        pytest.skip("openssl CLI not on PATH")
    certs = request.getfixturevalue("certs")
    monkeypatch.setattr(coordinator_server, "HANDLER_READ_TIMEOUT_SEC", 1.0)
    with _serving(tmp_path, certs.config) as server, caplog.at_level(logging.DEBUG, logger="ccs"):
        with _connect(server) as sock:
            sock.sendall(b"GET / HTTP/1.0\r\n\r\n")
            _received_until_closed(sock)
        assert _until(lambda: _slots_held(server) == 0)
    handshakes = [record for record in caplog.records if "handshake" in record.getMessage()]
    assert [record.levelno for record in handshakes] == [logging.DEBUG]


# ----------------------------------------------------------------------
# The example's certificate script
# ----------------------------------------------------------------------

_EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "cross_host"


def _mint(*args: str) -> subprocess.CompletedProcess[str]:
    # The umask a shell usually has: the script must not depend on a stricter one.
    return subprocess.run(
        ["bash", str(_EXAMPLE / "mint_certs.sh"), *args], capture_output=True, text=True, umask=0o022
    )


@requires_openssl
class TestExampleCertificates:
    @pytest.fixture
    def minted(self, tmp_path: Path) -> Path:
        directory = tmp_path / "certs"
        result = _mint(str(directory), "127.0.0.1", "10.0.0.5")
        assert result.returncode == 0, result.stderr
        return directory

    def test_a_coordinator_serves_them_and_a_client_with_the_ca_accepts_them(
        self, minted: Path, tmp_path: Path
    ) -> None:
        config = TlsServerConfig(str(minted / "server.pem"), str(minted / "server.key"))
        with _serving(tmp_path / "root", config) as server:
            assert _answers(_endpoint(server, Issued(minted / "ca.pem", minted / "none")))

    def test_an_address_they_do_not_name_is_refused(self, tmp_path: Path) -> None:
        directory = tmp_path / "certs"
        assert _mint(str(directory), "10.0.0.5").returncode == 0
        config = TlsServerConfig(str(directory / "server.pem"), str(directory / "server.key"))
        with _serving(tmp_path / "root", config) as server, pytest.raises(TlsVerificationFailed):
            get(_endpoint(server, Issued(directory / "ca.pem", directory / "none")), "/status")

    def test_only_the_three_files_are_left_and_the_key_is_private(self, minted: Path) -> None:
        modes = {entry.name: stat.S_IMODE(entry.lstat().st_mode) for entry in minted.iterdir()}
        assert modes == {"ca.pem": 0o644, "server.pem": 0o644, "server.key": 0o600}
        assert "PRIVATE KEY" not in (minted / "ca.pem").read_text()

    def test_a_second_run_replaces_the_files(self, minted: Path) -> None:
        before = (minted / "ca.pem").read_bytes()
        assert _mint(str(minted), "127.0.0.1").returncode == 0
        assert (minted / "ca.pem").read_bytes() != before
        assert sorted(entry.name for entry in minted.iterdir()) == ["ca.pem", "server.key", "server.pem"]

    @pytest.mark.parametrize("addresses", [(), ("coordinator.example",)], ids=["none", "a_name"])
    def test_a_run_without_an_ip_address_changes_nothing(self, minted: Path, addresses: tuple[str, ...]) -> None:
        before = {entry.name: entry.read_bytes() for entry in minted.iterdir()}
        result = _mint(str(minted), *addresses)
        assert result.returncode != 0 and result.stderr
        assert {entry.name: entry.read_bytes() for entry in minted.iterdir()} == before


@pytest.mark.parametrize("name", ["CCS_REMOTE_INSECURE", "CCS_SERVE_INSECURE", "CCS_TLS_TERMINATED"])
def test_the_example_uses_no_retired_setting(name: str) -> None:
    files = [path for path in _EXAMPLE.rglob("*") if path.is_file() and "__pycache__" not in path.parts]
    assert files
    assert [path.name for path in files if name in path.read_text(encoding="utf-8")] == []


def _compose_service(name: str) -> dict[str, Any]:
    compose = (_EXAMPLE / "docker" / "docker-compose.yml").read_text(encoding="utf-8")
    return yaml.safe_load(compose)["services"][name]


def test_the_example_gives_the_client_the_ca_certificate_and_no_key() -> None:
    script = (_EXAMPLE / "docker" / "coordinator_entry.sh").read_text(encoding="utf-8")
    into_the_shared_volume = [line.split()[-2:] for line in script.splitlines() if " /ca/" in line]
    assert into_the_shared_volume == [["/tls/ca.pem", "/ca/ca.pem"]]
    assert _compose_service("client")["volumes"] == ["coordstate:/coord:ro", "ca:/ca:ro"]
    assert "/tls" not in " ".join(_compose_service("coordinator")["volumes"])


def test_the_example_keeps_its_state_in_a_store_only_the_coordinator_reaches() -> None:
    store, coordinator, client = map(_compose_service, ("store", "coordinator", "client"))
    socket = "storesocket:/var/run/postgresql"
    assert store["network_mode"] == "none" and "ports" not in store
    assert socket in store["volumes"] and socket in coordinator["volumes"]
    assert "storesocket" not in " ".join(client["volumes"])
    assert coordinator["environment"]["CCS_REGISTRY_URL"].endswith("host=/var/run/postgresql")
    assert "CCS_REGISTRY_URL" not in client["environment"]


def test_the_example_connects_over_https_with_that_certificate() -> None:
    settings = _compose_service("client")["environment"]
    assert (settings["CCS_REMOTE_TLS"], settings["CCS_REMOTE_CA_FILE"]) == ("1", "/ca/ca.pem")
