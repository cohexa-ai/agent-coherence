# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A packet capture of the link between two hosts, searched for secrets. Not a
test module.

Finding nothing proves little by itself: a capture on the wrong interface, or
one that stopped early, holds no secret either. So the capture must also hold
what is known to have crossed: a made-up bearer sent in the clear before the
first round, another after the last, and a TLS handshake for every request a
client counted.
"""

from __future__ import annotations

import contextlib
import re
import struct
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from tests.two_host._hosts import Host, HostFailed
from tests.two_host._race import CANNOT_TELL, PASSED, REFUTED, Verdict

# Everything between the two hosts, on any port.
FILTER = "tcp and host {first} and host {second}"
_START_WITHIN_SEC, _END_WITHIN_SEC = 30.0, 20.0
# A secret has 48 characters or more, so wherever a packet ends, one side of
# the cut still holds a piece this long.
PIECE = 16
# The first bytes of a client's TLS handshake: a handshake record, a client hello.
_HELLO = "dst host {address} and tcp dst port {port} and tcp[((tcp[12] & 0xf0) >> 2)] = 0x16 and tcp[((tcp[12] & 0xf0) >> 2) + 5] = 0x01"
_BYTE_ORDER = {b"\xd4\xc3\xb2\xa1": "<", b"\xa1\xb2\xc3\xd4": ">"}


@dataclass(frozen=True)
class Known:
    """What to look for: made-up bearers, real secrets, and how many requests
    the clients counted to each coordinator's address and port."""

    decoys: Sequence[str] = field(repr=False)
    secrets: Sequence[str] = field(repr=False)
    requests: Mapping[tuple[str, int], int] = field(repr=False)


@dataclass(frozen=True)
class Captured:
    """What a capture showed, as counts only."""

    packets: int
    shortened: int
    dropped: int
    decoys: int
    secrets: int
    hellos: int
    requests: int


def holds(data: bytes, secret: str) -> bool:
    """Whether any piece of a secret is in the capture."""
    if len(secret) < 3 * PIECE:
        raise ValueError("too short to be found wherever a packet ends")
    return any(secret[at : at + PIECE].encode() in data for at in range(len(secret) - PIECE + 1))


def packet_sizes(data: bytes) -> list[tuple[int, int]]:
    """Each packet's captured and real length, from the file's own records."""
    order, at, sizes = _BYTE_ORDER[data[:4]], 24, []
    while at < len(data):
        kept, real = struct.unpack(f"{order}8xII", data[at : at + 16])
        at += 16 + kept
        sizes.append((kept, real))
    if at != len(data):
        raise HostFailed("the capture ends in the middle of a packet")
    return sizes


def judge(seen: Captured) -> Verdict:
    """A secret in the clear refutes, whatever else is missing."""
    if seen.secrets:
        return Verdict(REFUTED, f"{seen.secrets} secrets crossed the link in the clear")
    if seen.dropped or seen.shortened or not seen.packets:
        return Verdict(CANNOT_TELL, "the capture is not whole")
    if seen.decoys != 2:
        return Verdict(CANNOT_TELL, f"the capture holds {seen.decoys} of the 2 bearers sent in the clear")
    if not 0 < seen.requests <= seen.hellos:
        return Verdict(CANNOT_TELL, f"{seen.hellos} handshakes for {seen.requests} requests")
    return Verdict(PASSED, "")


class Capture:
    """tcpdump on the first host's side of the link. It ends by itself after
    an hour, on a host that nobody can reach any more."""

    def __init__(self, hosts: tuple[Host, Host]) -> None:
        self._host, second = hosts
        self._file, self._ended = f"{self._host.folder}/link.pcap", False
        first, peer = self._host.address.reveal(), second.address.reveal()
        script = f"""
            on=$(ip -o route get {peer} | sed 's/.* dev \\([^ ]*\\).*/\\1/')
            exec sudo -n sh -c 'echo $$ > {self._file}.pid
              exec timeout -s INT 3600 tcpdump -i "$1" -U -s 0 -Z "$2" -w {self._file} "$3"' \\
              sh "$on" "$(id -un)" '{FILTER.format(first=first, second=peer)}'"""
        # Its own session: Ctrl-C is for pytest, which then ends the capture.
        self._process = subprocess.Popen(
            self._host.command(script),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        if not self._listening():
            self.close()
            raise HostFailed(f"{self._host.label}: tcpdump did not start")

    def _listening(self) -> bool:
        """Whether tcpdump says that it began. Others, sudo for one, may speak first."""
        late = threading.Timer(_START_WITHIN_SEC, self._process.kill)
        late.start()
        try:
            with self._host.log.open("ab") as log:
                for line in self._process.stderr:
                    if b"listening on" in line:
                        return True
                    log.write(line)
            return False
        finally:
            late.cancel()

    def _end(self) -> None:
        self._host.run(f"sudo -n kill -INT $(cat {self._file}.pid)", within=_END_WITHIN_SEC)
        self._ended = True

    def stop(self) -> int:
        """Ends the capture: how many packets the kernel dropped."""
        time.sleep(1)  # for what is still under way
        self._end()
        try:
            said = self._process.communicate(timeout=_END_WITHIN_SEC)[1].decode()
        except subprocess.TimeoutExpired:
            raise HostFailed(f"{self._host.label}: tcpdump did not end") from None
        dropped = re.search(r"^(\d+) packets? dropped by kernel", said, re.MULTILINE)
        if not dropped:
            raise HostFailed(f"{self._host.label}: tcpdump did not say what it dropped")
        return int(dropped[1])

    def close(self) -> None:
        """Ends a capture that no test has ended. The process here is only the
        way to the host: that it is gone says nothing about tcpdump."""
        if not self._ended:
            with contextlib.suppress(HostFailed):
                self._end()
        self._process.kill()
        self._process.wait()
        self._process.stderr.close()

    def read(self) -> bytes:
        return self._host.run(f"cat {self._file}")

    def hellos(self, address: str, port: int) -> int:
        """The TLS handshakes that clients began with one coordinator."""
        wanted = _HELLO.format(address=address, port=port)
        return int(self._host.run(f"tcpdump -nr {self._file} '{wanted}' 2>/dev/null | wc -l"))


def examine(capture: Capture, dropped: int, known: Known) -> Captured:
    """The counts of a finished capture."""
    data = capture.read()
    sizes = packet_sizes(data)
    hellos = {to: capture.hellos(*to) for to in known.requests}
    # The scarcer side decides: a surplus on one says nothing about the other.
    to = min(hellos, key=lambda one: hellos[one] - known.requests[one])
    return Captured(
        packets=len(sizes),
        shortened=sum(kept < real for kept, real in sizes),
        dropped=dropped,
        decoys=sum(holds(data, one) for one in known.decoys),
        secrets=sum(holds(data, one) for one in known.secrets),
        hellos=hellos[to],
        requests=known.requests[to],
    )
