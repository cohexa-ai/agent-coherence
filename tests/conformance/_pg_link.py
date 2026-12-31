# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A link to the Postgres server that a test can break on purpose. It is not a
test module.

:class:`FaultyLink` is a relay between a registry and the server, on 127.0.0.1
unless it is told another address. It passes one request at a time and the
server's answer to it, and it reads the message frames, so it knows where each
one ends. :meth:`FaultyLink.lose` names one of the store's functions, and the
next request that calls it is lost, in one of the four ways of :class:`Loss`. The
registry sees the link close each time and cannot tell them apart. The next
connection is an ordinary one.

A request names its function only while the driver sends the statement's text. It
stops after a few uses of one statement on one connection, so a test sends a
commit no more than that. A loss that no request met fails the test.

The link is plain unless the relay is given a certificate. With :class:`Tls` it
speaks TLS on both sides, one connection to each, and reads the frames between
them. A login with a password passes, also one bound to the channel as long as the
relay shows the server's own certificate.
"""

from __future__ import annotations

import queue
import re
import socket
import ssl
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:  # which needs pytest, and the relay also runs where there is none
    from tests.conformance._pg_races import RaceStore

_WITHIN_SEC = 30.0
# The frames that end a request: a simple query, a sync, a goodbye.
_LAST_OF_A_REQUEST = b"QSX"
_LAST_OF_AN_ANSWER = b"Z"
_ASKS_FOR_TLS = bytes.fromhex("0000000804d2162f")
# The server's login messages that need no answer: it is done, and its last word.
_NEEDS_NO_ANSWER = (0, 12)


class Loss(Enum):
    """What becomes of a request whose sender sees the link close."""

    ANSWER = "the server did it, and its answer is dropped"
    REQUEST = "it never reaches the server"
    LATE = "it is held back until the test delivers it"
    LINK = "it reaches the server, and the link closes before the server is done"


class Tls(NamedTuple):
    """What the relay shows its client, and what it checks the server against, as paths."""

    certificate: str
    key: str
    ca: str


def _exactly(sock: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


def _frame(sock: socket.socket, *, typed: bool = True) -> bytes:
    """One message, its header included. The first one of a connection has no
    type byte."""
    head = _exactly(sock, 5 if typed else 4)
    return head + _exactly(sock, int.from_bytes(head[-4:], "big") - 4)


def _until(sock: socket.socket, last: bytes) -> bytes:
    """Every message up to one of a type in ``last``, or up to the end of the
    connection."""
    data = b""
    try:
        while True:
            frame = _frame(sock)
            data += frame
            if frame[0] in last:
                return data
    except (EOFError, OSError):
        return data


def _log_in(client: socket.socket, server: socket.socket) -> None:
    """Pass a login through, up to the server's first readiness or its refusal."""
    kind = b""
    while kind not in (b"Z", b"E"):
        frame = _frame(server)
        kind = frame[:1]
        client.sendall(frame)
        if kind == b"R" and int.from_bytes(frame[5:9], "big") not in _NEEDS_NO_ANSWER:
            server.sendall(_frame(client))


def _called(request: bytes) -> list[str]:
    """The store's functions that a request calls. The bind check names all of
    them as text, and calls none of these: a call has its first parameter behind
    the name."""
    return [name.decode() for name in re.findall(rb"\.(\w+)\(\$1", request)]


@dataclass
class _Fault:
    """One request to lose, and what happens before its sender is told."""

    function: str
    loss: Loss
    meanwhile: Callable[[], object] = lambda: None

    def meets(self, request: bytes) -> bool:
        return self.function in _called(request)


@dataclass
class FaultyLink:
    """The relay. ``called`` has every store function that a request named, in
    the order the relay read them, and ``to_lose`` the losses that are still to
    come."""

    server: tuple[str, int]
    listen: str = "127.0.0.1"
    tls: Tls | None = None
    called: list[str] = field(default_factory=list)
    connections: int = 0
    to_lose: list[_Fault] = field(default_factory=list)
    _refusing: bool = False
    _silent: list[socket.socket] | None = None
    _deliver: threading.Event = field(default_factory=threading.Event)
    _late_answers: queue.Queue[bytes] = field(default_factory=queue.Queue)
    _errors: list[BaseException] = field(default_factory=list)

    def __post_init__(self) -> None:
        self._listener = socket.create_server((self.listen, 0))
        self.port = self._listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    # -- what a test asks for ---------------------------------------------------

    def lose(self, function: str, loss: Loss, meanwhile: Callable[[], object] = lambda: None) -> None:
        """Lose the next request that calls ``function``, and run ``meanwhile``
        before its sender sees the link close."""
        self.to_lose.append(_Fault(function, loss, meanwhile))

    def refuse(self) -> None:
        """Close every new connection as soon as it is made."""
        self._refusing = True

    def go_silent(self) -> None:
        """Accept every new connection and answer nothing on it."""
        self._silent = []

    def deliver(self) -> bytes:
        """Send on the request that was held back, and return what the server
        answered to it."""
        self._deliver.set()
        return self.answer_nobody_read()

    def answer_nobody_read(self) -> bytes:
        """What the server answered to the request whose sender is gone."""
        return self._late_answers.get(timeout=_WITHIN_SEC)

    def commits(self) -> list[str]:
        """The calls that decide a commit, or ask about one, in order."""
        return [name for name in self.called if name.startswith("commit_") or name == "cancel_commit"]

    def close(self) -> None:
        # Closing alone does not wake the thread that accepts on Linux, and macOS
        # refuses this.
        with suppress(OSError):
            self._listener.shutdown(socket.SHUT_RDWR)
        self._listener.close()
        self._deliver.set()
        for client in self._silent or []:
            client.close()
        if self._errors:
            raise self._errors[0]

    # -- the relay --------------------------------------------------------------

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            self.connections += 1
            if self._refusing:
                client.close()
                continue
            if self._silent is not None:
                self._silent.append(client)
                continue
            threading.Thread(target=self._serve, args=(client,), daemon=True).start()

    def _serve(self, client: socket.socket) -> None:
        try:
            with self._to_client(client) as client, self._to_server() as server:
                server.sendall(_frame(client, typed=False))
                _log_in(client, server)
                while request := _until(client, _LAST_OF_A_REQUEST):
                    if not self._pass_on(client, server, request):
                        return
        except (EOFError, OSError):
            pass
        except BaseException as error:  # noqa: BLE001 - raised by close, in the test
            self._errors.append(error)

    def _to_client(self, client: socket.socket) -> socket.socket:
        if self.tls is None:
            return client
        if _frame(client, typed=False) != _ASKS_FOR_TLS:
            raise EOFError
        client.sendall(b"S")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(self.tls.certificate, self.tls.key)
        return context.wrap_socket(client, server_side=True)

    def _to_server(self) -> socket.socket:
        server = socket.create_connection(self.server)
        if self.tls is None:
            return server
        server.sendall(_ASKS_FOR_TLS)
        if _exactly(server, 1) != b"S":
            raise EOFError
        context = ssl.create_default_context(cafile=self.tls.ca)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        try:
            return context.wrap_socket(server, server_hostname=self.server[0])
        except ssl.SSLCertVerificationError as error:
            # This relay can never work. ``close`` has to know it before the client's link ends.
            self._errors.append(error)
            raise

    def _pass_on(self, client: socket.socket, server: socket.socket, request: bytes) -> bool:
        """Send the request on and its answer back, or lose it. False ends the
        connection."""
        self.called += _called(request)
        fault = next((fault for fault in self.to_lose if fault.meets(request)), None)
        if fault is None:
            server.sendall(request)
            answer = _until(server, _LAST_OF_AN_ANSWER)
            client.sendall(answer)
            return answer[-6:-5] == _LAST_OF_AN_ANSWER
        self.to_lose.remove(fault)
        self._lose(fault, client, server, request)
        return False

    def _lose(self, fault: _Fault, client: socket.socket, server: socket.socket, request: bytes) -> None:
        if fault.loss in (Loss.ANSWER, Loss.LINK):
            server.sendall(request)
        if fault.loss is Loss.ANSWER:
            _until(server, _LAST_OF_AN_ANSWER)
        fault.meanwhile()
        client.shutdown(socket.SHUT_RDWR)
        client.close()
        if fault.loss is Loss.LATE:
            self._deliver.wait()
            server.sendall(request)
        if fault.loss in (Loss.LATE, Loss.LINK):
            self._late_answers.put(_until(server, _LAST_OF_AN_ANSWER))


@contextmanager
def faulty_link(store: RaceStore) -> Iterator[tuple[RaceStore, FaultyLink]]:
    """The same store reached through a :class:`FaultyLink`, and the link."""
    from psycopg.conninfo import conninfo_to_dict, make_conninfo  # noqa: PLC0415 - the live half needs the extra

    parts = conninfo_to_dict(store.roles.owner_dsn)
    link = FaultyLink((parts["host"], int(parts.get("port") or 5432)))
    # This relay has no certificate, so the link has to be plain.
    plain = {"sslmode": "disable", "gssencmode": "disable"}
    dsn = make_conninfo(store.roles.owner_dsn, host="127.0.0.1", port=link.port, **plain)
    try:
        yield replace(store, roles=replace(store.roles, owner_dsn=dsn)), link
        assert not link.to_lose, "no request met this loss"
    finally:
        link.close()
