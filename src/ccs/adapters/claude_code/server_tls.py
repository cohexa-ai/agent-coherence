# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The certificate and key a coordinator serves https with.

Each file is opened once, never through a link, checked on that descriptor
and loaded through it, so the file checked is the file used. The key must be
private to its owner; the certificate is public and only has to be safe from
other users' writes. Every refusal is a
:class:`~ccs.core.exceptions.TlsConfigError` that names the path.

A certificate issued under its own name is refused: a client trusts the
authority in its CA file, and a certificate that is its own authority leaves
nothing to tell the two apart.
"""

from __future__ import annotations

import codecs
import contextlib
import io
import os
import re
import ssl
import stat
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from ccs.adapters.claude_code.regular_file import LinkRefused, NotRegularFile, open_regular
from ccs.core.exceptions import TlsConfigError

_PEM_MARK = "-----BEGIN"
# A key or certificate on one line without its PEM header, or a whole PEM file in
# base64: the first characters are those of a DER sequence, or of "-----".
_BARE_BASE64 = re.compile(r"(?:M[A-P]|LS0tLS1)[A-Za-z0-9+/]{38,}={0,2}")
# OpenSSL serves the first block with any of its certificate labels, and reads one
# only where it starts a line: a block that is commented out or indented is skipped.
# It takes a longer line in pieces of 254 characters, each a line to it.
_CERTIFICATE_BLOCK = re.compile(
    r"^(?:[^\n]{254})*(?P<pem>-----BEGIN (?P<label>[A-Z0-9 ]*CERTIFICATE)-----.*?^-----END (?P=label)-----)",
    re.DOTALL | re.MULTILINE,
)
#: OpenSSL's reasons for a key that is not the certificate's. It says there is no
#: certificate when the two are of different types.
_NOT_A_PAIR = frozenset({"KEY_VALUES_MISMATCH", "KEY_TYPE_MISMATCH", "NO_CERTIFICATE_ASSIGNED"})
_WRITABLE_BY_OTHERS = 0o022
_ANY_ACCESS_BY_OTHERS = 0o077
_DER_VERSION_TAG = 0xA0


@dataclass(frozen=True)
class TlsServerConfig:
    """The paths of a coordinator's certificate and private key, both PEM. The
    certificate file may go on with the intermediate certificates."""

    cert_file: str
    key_file: str

    def __post_init__(self) -> None:
        for name, setting in (("cert_file", "the TLS certificate setting"), ("key_file", "the TLS key setting")):
            path = os.fspath(getattr(self, name))  # a Path is taken too
            refuse_pasted_pem(path, setting)
            object.__setattr__(self, name, path)


def refuse_pasted_pem(value: str, setting: str) -> None:
    """Refuse a certificate or key given where the path of its file belongs.
    The message names ``setting`` only: ``value`` may be a private key."""
    on_one_line = "".join(value.split()).strip("\"'")
    if "\n" in value or "\r" in value or _PEM_MARK in value or _BARE_BASE64.fullmatch(on_one_line):
        raise TlsConfigError(f"{setting} holds a certificate or a key; give the path of the file instead")


def load_server_context(config: TlsServerConfig) -> ssl.SSLContext:
    """The context a coordinator serves with: TLS 1.2 or later, no client
    certificate asked for. Raises :class:`TlsConfigError` for a file that
    cannot be used."""
    with (
        _opened(config.cert_file, "certificate", _WRITABLE_BY_OTHERS) as cert_fd,
        _opened(config.key_file, "key", _ANY_ACCESS_BY_OTHERS) as key_fd,
    ):
        _refuse_self_issued(config.cert_file, _first_certificate(cert_fd, config.cert_file))
        # Not create_default_context: it also writes session keys to the file
        # SSLKEYLOGFILE names.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        # No session is resumed: a connection carries one request. A ticket that a
        # client leaves unread turns its close into a reset.
        context.num_tickets = 0
        _load_pair(context, config, (cert_fd, key_fd))
        return context


def first_certificate(config: TlsServerConfig) -> bytes:
    """The DER of the certificate a coordinator with ``config`` serves."""
    with _opened(config.cert_file, "certificate", _WRITABLE_BY_OTHERS) as fd:
        return _first_certificate(fd, config.cert_file)


@contextlib.contextmanager
def _opened(path: str, kind: str, refused_bits: int) -> Iterator[int]:
    """A descriptor of the regular file at ``path``, once none of
    ``refused_bits`` is set in its mode."""
    try:
        fd = open_regular(Path(path))
    except OSError as exc:
        raise TlsConfigError(f"the TLS {kind} {path!r} {_why_not_opened(exc)}", path=path) from exc
    try:
        mode = stat.S_IMODE(os.fstat(fd).st_mode)
        if mode & refused_bits:
            advice = "chmod 600 it" if refused_bits == _ANY_ACCESS_BY_OTHERS else "chmod 644 it"
            raise TlsConfigError(
                f"the TLS {kind} {path!r} is open to group or others (mode {mode:04o}); {advice}", path=path
            )
        yield fd
    finally:
        os.close(fd)


def _why_not_opened(exc: OSError) -> str:
    if isinstance(exc, LinkRefused):
        return "is a symlink, and symlinks are refused; name the file itself"
    if isinstance(exc, NotRegularFile):
        return "is not a regular file"
    return f"could not be opened ({exc.strerror or exc})"


def _first_certificate(fd: int, path: str) -> bytes:
    """The DER of the first certificate in the file: the one served."""
    with io.FileIO(fd, closefd=False) as file:
        text = file.readall().removeprefix(codecs.BOM_UTF8).decode("ascii", errors="replace")
    block = _CERTIFICATE_BLOCK.search(text)
    if block is None or block["label"] != "CERTIFICATE":
        raise TlsConfigError(f"the TLS certificate {path!r} holds no PEM certificate", path=path)
    try:
        der = ssl.PEM_cert_to_DER_cert(block["pem"])
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_verify_locations(cadata=der)
    except (ssl.SSLError, ValueError) as exc:
        raise TlsConfigError(f"the TLS certificate {path!r} is not a valid PEM certificate", path=path) from exc
    return der


def _refuse_self_issued(path: str, der: bytes) -> None:
    issuer, subject = _issuer_and_subject(der)
    if issuer == subject:
        raise TlsConfigError(
            f"the TLS certificate {path!r} is self-signed (its issuer is its own subject); serve a "
            "certificate signed by a separate CA, and give clients that CA in CCS_REMOTE_CA_FILE",
            path=path,
        )


def _issuer_and_subject(der: bytes) -> tuple[bytes, bytes]:
    """The issuer and subject names of a certificate, as encoded. The ``ssl``
    module shows them for a verified peer or a CA only, so they are read from
    the DER: serial, algorithm, issuer, validity and subject follow an optional
    version in the certificate's first sequence."""
    at, _ = _der_content(der, 0)
    at, _ = _der_content(der, at)
    if der[at] == _DER_VERSION_TAG:
        _, at = _der_content(der, at)
    fields = []
    for _ in range(5):
        _, end = _der_content(der, at)
        fields.append(der[at:end])
        at = end
    return fields[2], fields[4]


def _der_content(der: bytes, at: int) -> tuple[int, int]:
    """Where the content of the element at ``at`` starts and ends."""
    length = der[at + 1]
    start = at + 2
    if length & 0x80:
        size = length & 0x7F
        length = int.from_bytes(der[start : start + size], "big")
        start += size
    return start, start + length


def _load_pair(context: ssl.SSLContext, config: TlsServerConfig, fds: tuple[int, int]) -> None:
    def refuse_passphrase() -> str:
        # Without a callback OpenSSL prompts, and a start with no terminal waits
        # on that prompt.
        raise TlsConfigError(
            f"the TLS key {config.key_file!r} is encrypted with a passphrase; give a key without one",
            path=config.key_file,
        )

    for fd in fds:
        # Opening /dev/fd/N shares the descriptor's offset on macOS.
        os.lseek(fd, 0, os.SEEK_SET)
    try:
        context.load_cert_chain(f"/dev/fd/{fds[0]}", f"/dev/fd/{fds[1]}", password=refuse_passphrase)
    except ssl.SSLError as exc:
        cause = (
            f"does not belong to the certificate {config.cert_file!r}"
            if exc.reason in _NOT_A_PAIR
            else f"or the certificate chain {config.cert_file!r} cannot be used ({exc.reason or exc})"
        )
        raise TlsConfigError(f"the TLS key {config.key_file!r} {cause}", path=config.key_file) from exc
    except OSError as exc:
        raise TlsConfigError(
            f"the TLS key {config.key_file!r} could not be loaded ({exc.strerror or exc})", path=config.key_file
        ) from exc
