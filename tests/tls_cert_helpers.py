# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Throwaway certificates for the TLS tests, minted with the ``openssl``
command.

Every extension is written out: the ``openssl`` builds a developer may have on
PATH differ in the extensions they add by themselves, and Python 3.13 checks
more of them than 3.11 does."""

from __future__ import annotations

import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest

OPENSSL = shutil.which("openssl")
requires_openssl = pytest.mark.skipif(
    OPENSSL is None, reason="openssl CLI not on PATH (socket TLS tests skipped)"
)

CA_EXTENSIONS = (
    "subjectKeyIdentifier=hash",
    "authorityKeyIdentifier=keyid:always",
    "basicConstraints=critical,CA:TRUE",
    "keyUsage=critical,keyCertSign,cRLSign",
)


def server_extensions(san: str = "IP:127.0.0.1") -> tuple[str, ...]:
    """What a server certificate that every supported Python accepts carries."""
    return (
        "subjectKeyIdentifier=hash",
        "authorityKeyIdentifier=keyid:always",
        "basicConstraints=critical,CA:FALSE",
        "keyUsage=critical,digitalSignature,keyEncipherment",
        "extendedKeyUsage=serverAuth",
        f"subjectAltName={san}",
    )


@dataclass(frozen=True)
class Issued:
    """A certificate and its key, each in a PEM file."""

    cert: Path
    key: Path


def run_openssl(args: Sequence[str], cwd: Path) -> None:
    assert OPENSSL is not None
    subprocess.run([OPENSSL, *args], cwd=cwd, check=True, capture_output=True)


def issue(
    directory: Path, name: str, extensions: Sequence[str], *, issuer: Issued | None = None
) -> Issued:
    """Mint ``name.pem`` and ``name.key`` (mode 0600) in ``directory`` with
    exactly ``extensions``, signed by ``issuer`` or, without one, by itself.
    The subject is ``CN=name``."""
    directory.mkdir(parents=True, exist_ok=True)
    issued = Issued(directory / f"{name}.pem", directory / f"{name}.key")
    config = directory / f"{name}.cnf"
    config.write_text(
        "[req]\ndistinguished_name=dn\nprompt=no\n"
        + ("x509_extensions=extensions\n" if extensions else "")
        + f"[dn]\nCN={name}\n[extensions]\n"
        + "".join(f"{line}\n" for line in extensions),
        encoding="utf-8",
    )
    request = ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", str(issued.key), "-config", str(config)]
    if issuer is None:
        run_openssl([*request, "-x509", "-days", "2", "-out", str(issued.cert)], directory)
    else:
        csr = directory / f"{name}.csr"
        run_openssl([*request, "-out", str(csr)], directory)
        run_openssl(
            ["x509", "-req", "-in", str(csr), "-CA", str(issuer.cert), "-CAkey", str(issuer.key),
             "-CAcreateserial", "-days", "2", "-extfile", str(config), "-extensions", "extensions",
             "-out", str(issued.cert)],
            directory,
        )
    issued.key.chmod(0o600)
    return issued
