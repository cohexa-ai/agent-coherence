# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-effect-identity``, ``-settle`` and ``-record``: the
reconciler's verbs on the effect-outcome record.

| Console script                      | Coordinator route             |
|-------------------------------------|-------------------------------|
| ``agent-coherence-effect-identity`` | none                          |
| ``agent-coherence-effect-settle``   | ``POST /hooks/effect-settle`` |
| ``agent-coherence-effect-record``   | ``POST /hooks/effect-record`` |

A workspace names its reconciler in ``.coherence/effect-reconciler.json``;
while one is named, only it settles a key. ``identity`` takes no session: it
mints a new session id for the reconciler and prints it, the identity that
session's principal binds to, and the line to write into that file. So an
operator never names an agent's own session, whose hooks keep a principal in
the same directory.

``settle`` and ``record`` act as the session ``--session`` names, which they
require. There is no fallback to ``CLAUDE_CODE_SESSION_ID``, so an agent's
shell never acts as the reconciler by accident. The session id is written
lowercase: an uppercase spelling of the same UUID derives another identity.
Each verb presents the session's stored caller principal as the handoff
verbs do (:func:`~ccs.cli._coherence_client.post_with_stored_principal`):
the session's first run creates its mint nonce and claims the principal,
both kept under ``.coherence/``. Neither verb starts a coordinator.

Exit codes:

- 0: done. The key was settled, or its record read.
- 1: usage. A bad command line, no ``--session``, a session id, key or
  evidence digest outside its form, or not in a git repository. Nothing is
  sent.
- 2: refused (a typed reason, a key with no record among them), the
  coordinator unreachable, TLS failed, any other HTTP error, an answer the
  coordinator could not confirm, or an ``ok`` answer this tool cannot read as
  the key's (for a settle, in the outcome and with the evidence sent).
- 4: this coordinator does not serve the verb.

3 is not used: it is the status self-test's.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, NoReturn

from ccs.adapters.claude_code.coordinator_server import caller_principal_identity
from ccs.adapters.claude_code.effect_reconciler import EFFECT_RECONCILER_FORMAT
from ccs.adapters.claude_code.resolver import find_coordinator_root
from ccs.cli._coherence_client import (
    NODE_BACKEND,
    NOT_A_JSON_OBJECT_LINE,
    CoordinatorUnavailable,
    coordinator_backend,
    err,
    escape_nonprintable,
    http_error_line,
    http_status_from_error,
    post_with_stored_principal,
    redirect_refused_line,
    resolve_endpoint,
)
from ccs.core.effect_wire import record_answer_from_wire, settle_outcome_from_wire
from ccs.core.exceptions import (
    CallerPrincipalRefused,
    EffectInputInvalid,
    RedirectRefused,
    TlsConfigError,
    TlsVerificationFailed,
)
from ccs.core.types import (
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_REJECTED,
    EffectRecord,
    EffectSettled,
    check_effect_key,
    check_evidence_digest,
)

EXIT_DONE = 0
EXIT_USAGE = 1
EXIT_FAILED = 2
EXIT_NOT_SERVED = 4

_EPILOG = (
    "exit codes: 0 done; 1 usage (nothing sent); 2 refused, coordinator unreachable, "
    "HTTP error, unconfirmed or unreadable; 4 this coordinator does not serve the verb"
)

_PYTHON_ONLY = "the effect-record routes are served by the Python coordinator only"

_SESSION_FORM = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

_NO_SESSION = (
    "pass --session <the reconciler's session id>, as agent-coherence-effect-identity printed it; "
    "this verb never acts as the session CLAUDE_CODE_SESSION_ID names"
)

_NOT_THE_SESSION_FORM = (
    "--session must be a session id written as a dashed lowercase UUID: an uppercase "
    "spelling of the same UUID derives another identity"
)


@dataclass(frozen=True)
class _Verb:
    """One verb that posts as a session: its name, what its request adds to
    ``session_id`` and ``key``, the word its refusal line uses, how a taken
    answer is reported, the decoder that reads the record out of the
    coordinator's own taken answer (raising ``ValueError`` for any other),
    and what its line says of a taken answer that does not answer the
    request."""

    name: str
    description: str
    request: Callable[[argparse.Namespace], dict[str, Any]]
    refused: str
    done: Callable[[_Verb, str, dict[str, Any]], None]
    decode: Callable[[object], EffectRecord | None]
    unanswered: str

    @property
    def prog(self) -> str:
        return f"agent-coherence-effect-{self.name}"

    @property
    def route(self) -> str:
        return f"/hooks/effect-{self.name}"

    def say(self, message: str) -> None:
        print(f"{self.prog}: {message}", flush=True)

    def complain(self, message: str) -> None:
        err(f"{self.prog}: {message}")


class _UsageParser(argparse.ArgumentParser):
    """An ``ArgumentParser`` whose usage error exits 1: argparse's own exit 2 is
    what these verbs answer for a coordinator failure."""

    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(EXIT_USAGE, f"{self.prog}: error: {message}\n")


def _session_parser(verb: _Verb) -> _UsageParser:
    parser = _UsageParser(prog=verb.prog, description=verb.description, epilog=_EPILOG)
    parser.add_argument("key", help="The effect's key, 1 to 255 UTF-8 bytes with no NUL.")
    parser.add_argument(
        "--session", default=None, metavar="SESSION_ID",
        help="Required. The reconciler's session id, as agent-coherence-effect-identity printed it.",
    )
    parser.add_argument(
        "--root", type=Path, default=None,
        help="Override the coordinator root (default: walk up from cwd to git root).",
    )
    return parser


def _input_refusal(args: argparse.Namespace) -> str | None:
    """Why the command line cannot be sent, or ``None``. A key or digest
    refusal is its fixed text, never the value."""
    if args.session is None:
        return _NO_SESSION
    if _SESSION_FORM.match(args.session) is None:
        return _NOT_THE_SESSION_FORM
    try:
        check_effect_key(args.key)
        if getattr(args, "evidence_digest", None) is not None:
            check_evidence_digest(args.evidence_digest)
    except EffectInputInvalid as exc:
        return str(exc)
    return None


def _run(verb: _Verb, parser: _UsageParser, argv: Sequence[str] | None) -> int:
    args = parser.parse_args(argv)
    refusal = _input_refusal(args)
    if refusal is not None:
        parser.print_usage(sys.stderr)
        verb.complain(refusal)
        return EXIT_USAGE
    root = args.root if args.root is not None else find_coordinator_root()
    if root is None:
        verb.complain("not in a git repository")
        return EXIT_USAGE
    if coordinator_backend(Path(root)) == NODE_BACKEND:
        verb.complain(
            f"this coordinator does not serve {verb.name}: the workspace runs the "
            f"Node coordinator (backend={NODE_BACKEND} in its pid file); {_PYTHON_ONLY}"
        )
        return EXIT_NOT_SERVED
    verb.say(f"acting as session agent {caller_principal_identity(args.session)}")
    payload = {"session_id": args.session, "key": args.key, **verb.request(args)}
    answer = _send(verb, Path(root), payload)
    return answer if isinstance(answer, int) else _report(verb, payload, answer)


def _send(verb: _Verb, root: Path, payload: dict[str, Any]) -> dict[str, Any] | int:
    """POST the verb presenting the session's stored principal: the answer,
    or the exit code of a failure already reported."""
    try:
        endpoint = resolve_endpoint(root)
        answer = post_with_stored_principal(endpoint, root, verb.route, payload, report=verb.complain)
    except (CoordinatorUnavailable, CallerPrincipalRefused, TlsVerificationFailed, TlsConfigError) as exc:
        verb.complain(escape_nonprintable(exc))
        return EXIT_FAILED
    except RedirectRefused as exc:
        verb.complain(redirect_refused_line(exc))
        return EXIT_FAILED
    except urllib.error.HTTPError as exc:
        return _http_failure(verb, exc)
    if not isinstance(answer, dict):
        verb.complain(NOT_A_JSON_OBJECT_LINE)
        return EXIT_FAILED
    return answer


def _http_failure(verb: _Verb, exc: urllib.error.HTTPError) -> int:
    """A non-2xx answer to the verb route itself; its 404 is the coordinator
    not serving the verb."""
    if exc.code == 404:
        verb.complain(
            f"this coordinator does not serve {verb.name} "
            f"(POST {verb.route} answered HTTP 404); {_PYTHON_ONLY}"
        )
        return EXIT_NOT_SERVED
    verb.complain(http_error_line(exc.code, http_status_from_error(exc)))
    return EXIT_FAILED


def _field(fields: object, key: str) -> str:
    """``fields[key]``, escaped, or ``?`` when absent."""
    value = fields.get(key) if isinstance(fields, dict) else None
    return "?" if value is None else escape_nonprintable(value)


def _report(verb: _Verb, request: dict[str, Any], answer: dict[str, Any]) -> int:
    """A taken answer's lines and exit 0; a refused, unconfirmed or
    unanswering one's line and exit 2. Only ``ok: true`` with a record that
    answers ``request`` is taken."""
    shown = escape_nonprintable(request["key"])
    if answer.get("degraded") is True:
        verb.complain(
            f"{shown}: the coordinator could not confirm the {verb.name} ({_field(answer, 'reason')}); "
            "its outcome is unknown: read the key with agent-coherence-effect-record before acting again"
        )
        return EXIT_FAILED
    if answer.get("ok") is not True:
        record = answer.get("record")
        state = f", state {_field(record, 'state')}" if isinstance(record, dict) else ""
        verb.complain(f"{shown}: {verb.refused} ({_field(answer, 'reason')}{state})")
        return EXIT_FAILED
    if not _answers(verb, request, answer):
        verb.complain(f"{shown}: {verb.unanswered}")
        return EXIT_FAILED
    verb.done(verb, shown, answer.get("record"))
    return EXIT_DONE


def _answers(verb: _Verb, request: dict[str, Any], answer: dict[str, Any]) -> bool:
    """Whether a taken answer is one the coordinator's own answer to
    ``request`` could be: a record this build reads, of the key asked about,
    and for a settle in the outcome and with the evidence digest sent."""
    try:
        record = verb.decode(answer)
    except ValueError:
        return False
    asked = {
        "key": request["key"],
        "state": request.get("settled_as"),
        "evidence_digest": request.get("evidence_digest"),
    }
    return record is not None and all(
        value is None or getattr(record, name) == value for name, value in asked.items()
    )


def _settled_record(wire: object) -> EffectRecord:
    """The record of a taken settle answer, or ``ValueError``."""
    outcome = settle_outcome_from_wire(wire)
    if not isinstance(outcome, EffectSettled):
        raise ValueError("a settle answer that is not taken")
    return outcome.record


def _settled(verb: _Verb, shown: str, record: object) -> None:
    verb.say(
        f"settled {shown} as {_field(record, 'state')} "
        f"(owner {_field(record, 'owner')}, settled by {_field(record, 'settled_by')})"
    )


def _record_read(verb: _Verb, shown: str, record: object) -> None:
    """One line of the record's state and parties, one of its digests, and one
    per basis member."""
    verb.say(
        f"{shown}: state {_field(record, 'state')}, owner {_field(record, 'owner')}, "
        f"begun at {_field(record, 'begun_at')}, settled by {_field(record, 'settled_by')} "
        f"at {_field(record, 'settled_at')}"
    )
    verb.say(
        f"{shown}: payload digest {_field(record, 'payload_digest')}, "
        f"evidence digest {_field(record, 'evidence_digest')}"
    )
    basis = record.get("basis") if isinstance(record, dict) else None
    for member in basis if isinstance(basis, list) else []:
        verb.say(f"{shown}: basis {_field(member, 'path')} at version {_field(member, 'version')}")


def _settle_request(args: argparse.Namespace) -> dict[str, Any]:
    settled_as = EFFECT_STATE_CONFIRMED if args.confirmed else EFFECT_STATE_REJECTED
    return {"settled_as": settled_as, "evidence_digest": args.evidence_digest}


def _no_more(args: argparse.Namespace) -> dict[str, Any]:
    return {}


_SETTLE = _Verb(
    "settle",
    "Settle an effect's key, as the workspace's reconciler, with the outcome found in the outside "
    "system: --rejected only when it did not happen and cannot still happen. When you cannot "
    "tell, do not settle it.",
    _settle_request,
    "not settled",
    _settled,
    _settled_record,
    "the coordinator's answer holds no settle of this key, in the outcome and with the evidence "
    "sent, that this tool can read; the settle may have landed: read the key with "
    "agent-coherence-effect-record before settling again",
)
_RECORD = _Verb(
    "record",
    "Read an effect key's record, as one named session.",
    _no_more,
    "no record",
    _record_read,
    record_answer_from_wire,
    "the coordinator's answer holds no record of this key that this tool can read "
    "(a coordinator of another build?)",
)


def settle_main(argv: Sequence[str] | None = None) -> int:
    """``agent-coherence-effect-settle``: settle a key ``--confirmed`` or
    ``--rejected``, with the digest of the evidence that decided it."""
    parser = _session_parser(_SETTLE)
    outcome = parser.add_mutually_exclusive_group(required=True)
    outcome.add_argument(
        "--confirmed", action="store_true",
        help="The effect was applied. Do not settle one the outside system has only accepted or queued: "
        "it can still fail.",
    )
    outcome.add_argument(
        "--rejected", action="store_true",
        help="The effect was not applied and cannot still be: no worker that may fire it is still "
        "running (a process, thread or task), no call already sent can still land, and a lookup that "
        "found nothing shows every write the outside system has applied, which a search or a list "
        "that can lag behind does not.",
    )
    parser.add_argument(
        "--evidence-digest", required=True, metavar="SHA256_HEX",
        help="The lowercase SHA-256 hex digest of the evidence the outcome was decided on.",
    )
    return _run(_SETTLE, parser, argv)


def record_main(argv: Sequence[str] | None = None) -> int:
    """``agent-coherence-effect-record``: print a key's record."""
    return _run(_RECORD, _session_parser(_RECORD), argv)


def identity_main(argv: Sequence[str] | None = None) -> int:
    """``agent-coherence-effect-identity``: mint a reconciler session and print
    it, its identity and the reconciler file's line naming that identity."""
    prog = "agent-coherence-effect-identity"
    _UsageParser(
        prog=prog, epilog="exit codes: 0 done; 1 usage",
        description="Mint a new session for the workspace's effect reconciler and print what to write.",
    ).parse_args(argv)
    session = str(uuid.uuid4())
    identity = str(caller_principal_identity(session))
    line = json.dumps({"format": EFFECT_RECONCILER_FORMAT, "reconciler": identity})
    print(f"{prog}: session {session}", flush=True)
    print(f"{prog}: identity {identity}", flush=True)
    print(f"{prog}: write to .coherence/effect-reconciler.json: {line}", flush=True)
    print(f"{prog}: run agent-coherence-effect-settle and -record with --session {session}", flush=True)
    return EXIT_DONE
