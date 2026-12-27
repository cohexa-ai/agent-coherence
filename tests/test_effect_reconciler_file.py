"""The reconciler file: ``.coherence/effect-reconciler.json`` names the one
identity that settles effect-outcome records. Every coordinator start reads it.
No file names no reconciler; a file a start cannot read as exactly one
reconciler refuses the start, and never reads as no reconciler, which would
let any key's owner settle it."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from uuid import UUID

import pytest

from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import (
    CoordinatorHTTPServer,
    _degraded_status_body,
    caller_principal_identity,
)
from ccs.adapters.claude_code.effect_reconciler import read_effect_reconciler
from ccs.core.exceptions import (
    COHERENCE_DIR_REFUSED_REASON,
    COHERENCE_LINK_KIND,
    EFFECT_RECONCILER_INVALID_KIND,
    EFFECT_RECONCILER_ONLY_REASON,
    CoherenceDirRefused,
)
from ccs.core.types import EffectBeginAdmitted, EffectSettled, EffectSettleRefused
from tests.effect_basis_helpers import BasisInput, current_basis
from tests.test_claude_code_coordinator_server import _Client

#: FROZEN duplicates: the file's name and the refusal kind are what an
#: operator and a host match on.
_FILE_NAME = "effect-reconciler.json"
_INVALID_KIND = "effect_reconciler_invalid"

_RECONCILER = caller_principal_identity("4b0d3c52-7f1e-4a39-9d6b-2c8e5f1a7b30")
_WORKER = caller_principal_identity("9e2f6a14-3c5b-4d87-8a1e-6f0b2d4c9e57")
_RAW_SESSION = "4b0d3c52-7f1e-4a39-9d6b-2c8e5f1a7b30"
_DIGEST = "c" * 64


def _file(root: Path) -> Path:
    return root / ".coherence" / _FILE_NAME


def _plant(root: Path, content: bytes) -> Path:
    path = _file(root)
    path.parent.mkdir(mode=0o700, exist_ok=True)
    path.write_bytes(content)
    return path


def _naming(identity: object) -> bytes:
    return json.dumps({"format": 1, "reconciler": identity}).encode()


def _expected_refusal(path: Path, why: str) -> str:
    return (
        f"refusing {path}: {why}, so no coordinator starts. It must hold exactly "
        '{"format": 1, "reconciler": "<identity>"}, the identity being the one '
        "agent-coherence-effect-identity prints for the reconciler's session; "
        "write that, or remove the file to name no reconciler."
    )


_NOT_THE_FORM = "it is not in the form this release reads"

_MALFORMED = [
    ("empty", b""),
    ("not_json", b"{format: 1}"),
    ("not_utf8", b'{"format": 1, "reconciler": "\xff"}'),
    ("an_array", json.dumps(["format", 1]).encode()),
    ("reconciler_missing", b'{"format": 1}'),
    ("format_missing", json.dumps({"reconciler": str(_RECONCILER)}).encode()),
    ("an_extra_key", json.dumps({"format": 1, "reconciler": str(_RECONCILER), "note": "x"}).encode()),
    (
        "a_key_named_twice",
        f'{{"format": 1, "reconciler": "{_WORKER}", "reconciler": "{_RECONCILER}"}}'.encode(),
    ),
    ("a_later_format", json.dumps({"format": 2, "reconciler": str(_RECONCILER)}).encode()),
    ("format_as_text", json.dumps({"format": "1", "reconciler": str(_RECONCILER)}).encode()),
    ("format_as_true", json.dumps({"format": True, "reconciler": str(_RECONCILER)}).encode()),
    ("format_as_a_float", json.dumps({"format": 1.0, "reconciler": str(_RECONCILER)}).encode()),
    ("reconciler_as_a_number", _naming(5)),
    ("reconciler_null", _naming(None)),
    ("not_a_uuid", _naming("the-reconciler")),
    ("a_raw_session_id", _naming(_RAW_SESSION)),
    ("uppercase", _naming(str(_RECONCILER).upper())),
    ("undashed", _naming(_RECONCILER.hex)),
    ("braced", _naming("{" + str(_RECONCILER) + "}")),
    ("urn", _naming(_RECONCILER.urn)),
]


def test_no_file_names_no_reconciler(tmp_path: Path) -> None:
    assert read_effect_reconciler(tmp_path) is None
    (tmp_path / ".coherence").mkdir()
    assert read_effect_reconciler(tmp_path) is None


@pytest.mark.parametrize(
    "content",
    [_naming(str(_RECONCILER)), _naming(str(_RECONCILER)) + b"\n", b' {\n "reconciler": "%s",\n "format": 1\n}\n'
     % str(_RECONCILER).encode()],
    ids=["one_line", "with_a_newline", "spread_over_lines"],
)
def test_a_file_names_the_identity_it_holds(tmp_path: Path, content: bytes) -> None:
    _plant(tmp_path, content)

    assert read_effect_reconciler(tmp_path) == _RECONCILER


@pytest.mark.parametrize("content", [case[1] for case in _MALFORMED], ids=[case[0] for case in _MALFORMED])
def test_a_file_not_in_its_one_form_refuses_with_fixed_text(tmp_path: Path, content: bytes) -> None:
    """Fixed text, the same for every malformed file: it names the file and
    the form, and never repeats what the file holds. A raw session id (a
    version-4 UUID) is refused, and the text names the verb that prints the
    identity to write instead."""
    path = _plant(tmp_path, content)

    with pytest.raises(CoherenceDirRefused) as caught:
        read_effect_reconciler(tmp_path)

    assert (caught.value.reason, caught.value.kind, caught.value.path) == (
        COHERENCE_DIR_REFUSED_REASON, _INVALID_KIND, str(path),
    )
    assert str(caught.value) == _expected_refusal(path, _NOT_THE_FORM)


def test_a_file_past_its_size_cap_refuses_unread(tmp_path: Path) -> None:
    padded = _naming(str(_RECONCILER)) + b" " * 256
    path = _plant(tmp_path, padded)

    with pytest.raises(CoherenceDirRefused) as caught:
        read_effect_reconciler(tmp_path)

    assert caught.value.kind == _INVALID_KIND
    assert str(caught.value) == _expected_refusal(path, "it is larger than 256 bytes")


def test_a_directory_in_place_of_the_file_refuses(tmp_path: Path) -> None:
    path = _file(tmp_path)
    path.mkdir(parents=True)

    with pytest.raises(CoherenceDirRefused) as caught:
        read_effect_reconciler(tmp_path)

    assert caught.value.kind == _INVALID_KIND
    assert str(caught.value) == _expected_refusal(path, "it is not a regular file")


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file whatever its mode")
def test_a_file_this_user_cannot_read_refuses(tmp_path: Path) -> None:
    path = _plant(tmp_path, _naming(str(_RECONCILER)))
    path.chmod(0)
    try:
        with pytest.raises(CoherenceDirRefused) as caught:
            read_effect_reconciler(tmp_path)
    finally:
        path.chmod(0o600)

    assert caught.value.kind == _INVALID_KIND
    assert str(caught.value) == _expected_refusal(path, "it could not be read")


def test_a_link_in_place_of_the_file_refuses_as_a_link_and_is_not_followed(tmp_path: Path) -> None:
    target = tmp_path / "elsewhere.json"
    target.write_bytes(_naming(str(_RECONCILER)))
    path = _file(tmp_path)
    path.parent.mkdir()
    path.symlink_to(target)

    with pytest.raises(CoherenceDirRefused) as caught:
        read_effect_reconciler(tmp_path)

    assert (caught.value.kind, caught.value.path) == (COHERENCE_LINK_KIND, str(path))
    assert str(caught.value).startswith(f"refusing {path}: it is a symlink")


def test_the_kind_joins_the_start_refusal_kinds() -> None:
    assert EFFECT_RECONCILER_INVALID_KIND == _INVALID_KIND


def test_a_coordinator_over_a_malformed_file_refuses_before_it_opens_its_store(tmp_path: Path) -> None:
    """A start that cannot read the file as one reconciler serves nothing:
    no store, no secret, no port."""
    path = _plant(tmp_path, b'{"format": 1}')

    with pytest.raises(CoherenceDirRefused) as caught:
        server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
        server.shutdown()

    assert (caught.value.kind, caught.value.path) == (_INVALID_KIND, str(path))
    assert sorted(os.listdir(path.parent)) == [_FILE_NAME]


def _status_flags(server: CoordinatorHTTPServer) -> list[object]:
    """``effect_reconciler_named`` at every ``/status`` tier, then on the
    degraded body."""
    client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))
    operator = {"Coherence-Local-Operator": "true"}
    answers = [
        client.get("/status"),
        client.get("/status?detail=metrics"),
        client.get("/status?detail=full", headers_override=operator),
    ]
    assert [status for status, _ in answers] == [200, 200, 200], answers
    flags = [body.get("effect_reconciler_named", "absent") for _, body in answers]
    return [*flags, _degraded_status_body(server, "minimal").get("effect_reconciler_named", "absent")]


def _serve(root: Path) -> CoordinatorHTTPServer:
    server = CoordinatorHTTPServer(root, port=0, instance_id="test-instance")
    server.serve_in_thread()
    return server


def test_each_start_reads_the_file_again_and_status_says_whether_one_is_named(tmp_path: Path) -> None:
    """The service settles with the identity the file names, ``/status`` says
    a reconciler is named at every tier and never which one, and a restart
    after the file is removed names none."""
    _plant(tmp_path, _naming(str(_RECONCILER)))
    named = _serve(tmp_path)
    try:
        assert named.service.effect_reconciler == _RECONCILER
        assert _status_flags(named) == [True, True, True, True]
        _, full = _Client("127.0.0.1", named.port, load_secret(tmp_path)).get(
            "/status?detail=full", headers_override={"Coherence-Local-Operator": "true"},
        )
        assert str(_RECONCILER) not in json.dumps(full)
    finally:
        named.shutdown()

    _file(tmp_path).unlink()
    unnamed = _serve(tmp_path)
    try:
        assert unnamed.service.effect_reconciler is None
        assert _status_flags(unnamed) == [False, False, False, False]
    finally:
        unnamed.shutdown()


def test_a_coordinator_whose_file_names_a_reconciler_lets_only_it_settle(tmp_path: Path) -> None:
    """The service a served coordinator builds carries the file's identity:
    the owner's own settle is refused, the reconciler's is taken."""
    _plant(tmp_path, _naming(str(_RECONCILER)))
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    try:
        basis = current_basis(server.registry, BasisInput("notes.md"))
        begun = server.service.effect_begin(
            "invoice-42", payload_digest=_DIGEST, basis_members=basis, caller=_WORKER, begun_at=time.time(),
        )
        assert isinstance(begun, EffectBeginAdmitted), begun

        settled_by = {
            caller: server.service.effect_settle(
                "invoice-42", caller=caller, settled_as="rejected", evidence_digest=_DIGEST, settled_at=time.time(),
            )
            for caller in (_WORKER, _RECONCILER)
        }
    finally:
        server.shutdown()

    assert isinstance(settled_by[_WORKER], EffectSettleRefused)
    assert settled_by[_WORKER].reason == EFFECT_RECONCILER_ONLY_REASON
    assert isinstance(settled_by[_RECONCILER], EffectSettled)
    assert settled_by[_RECONCILER].record.settled_by == _RECONCILER


def test_an_identity_is_a_version_5_uuid() -> None:
    """The control for the raw-session case above: the identity the file
    names is the one the principal verifies, a version-5 UUID, and a raw
    Claude Code session id is version 4."""
    assert _RECONCILER.version == 5
    assert UUID(_RAW_SESSION).version == 4
