# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's extended reads: an agent's holdings, the names under a
prefix, an artifact's update time and its last writer, each one
tenant-scoped statement; the fold-bucket peers, which a store that keeps
names exact never has; and the status snapshot, every part of it read by one
statement."""

from __future__ import annotations

import json
import string
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, NamedTuple
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._transfers import _transfer_record
from ccs.coordinator.postgres._wire import _Call, _key, _Kind, _uuid
from ccs.coordinator.registry_protocol import (
    ReclamationSlot,
    StatusSnapshot,
    TransferRecord,
    transfer_record_live,
)
from ccs.core.states import MESIState

_SQL_HELD_BY_AGENT = (
    "SELECT artifact_id FROM {sch}.agent_states WHERE tenant_id = %s AND agent = %s AND state = ANY(%s::text[])"
)
_SQL_ALL_NAMES = "SELECT name FROM {sch}.artifacts WHERE tenant_id = %s"
# SQLite's LIKE matches an ASCII letter in either case, so each name's ASCII
# letters are lowered here as the pattern's are before it is sent; the name
# equal to the prefix is matched exactly, as SQLite's = matches it.
_SQL_NAMES_UNDER = (
    "SELECT name FROM {sch}.artifacts WHERE tenant_id = %s AND ("
    "translate(name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') LIKE %s ESCAPE '\\' "
    "OR name = %s)"
)
_SQL_UPDATED_AT = (
    "SELECT extract(epoch FROM updated_at)::float8 FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s"
)
_SQL_LAST_WRITER = "SELECT last_writer_id FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s"
# Every part of the answer in one statement. Each part names the tenant
# itself: the heartbeat part lists agents that have no state row, so no join
# on the agent rows could scope it. A part whose flag is off reads nothing.
_SQL_STATUS_SNAPSHOT = (
    "SELECT jsonb_build_object("
    "'artifacts', (SELECT coalesce(jsonb_agg(jsonb_build_array(artifact_id, name, version, last_writer_id, "
    "extract(epoch FROM updated_at)::float8, owner_generation)), '[]') "
    "FROM {sch}.artifacts WHERE tenant_id = %s), "
    "'states', (SELECT coalesce(jsonb_agg(jsonb_build_array(artifact_id, agent, state, last_reclaim_trigger, "
    "last_reclaim_tick, granted_at_tick)), '[]') "
    "FROM {sch}.agent_states WHERE tenant_id = %s AND (%s::text[] IS NULL OR agent = ANY(%s::text[]))), "
    "'transfers', (SELECT coalesce(jsonb_agg(jsonb_build_array(to_jsonb(t) - 'tenant_id', a.version)), '[]') "
    "FROM {sch}.transfer_records t JOIN {sch}.artifacts a "
    "ON a.tenant_id = t.tenant_id AND a.artifact_id = t.artifact_id WHERE t.tenant_id = %s AND %s), "
    "'heartbeats', (SELECT coalesce(jsonb_agg(jsonb_build_array(agent, last_tick)), '[]') "
    "FROM {sch}.heartbeats WHERE tenant_id = %s AND %s))::text"
)

# The prefixes that name the whole workspace, as the SQLite registry reads them.
_WHOLE_WORKSPACE = ("", ".", "./")
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def _under_pattern(prefix: str) -> str:
    """The LIKE pattern of the names under ``prefix`` as a directory: a
    trailing slash ignored, its wildcards and escape escaped, and its ASCII
    letters lowered to meet the statement's lowering of each name."""
    directory = prefix.rstrip("/") + "/"
    escaped = directory.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return (escaped + "%").translate(_ASCII_LOWER)


class _StatusFlags(NamedTuple):
    """Which optional parts a status answer carries."""

    transfers: bool
    reclamations: bool
    grant_detail: bool


@dataclass
class _StatusParts:
    """The parts of one status answer; a part whose flag is off stays empty."""

    artifacts: dict[UUID, dict[str, Any]]
    states: dict[UUID, dict[UUID, MESIState]]
    transfers: dict[UUID, tuple[TransferRecord, bool]] = field(default_factory=dict)
    reclaims: dict[UUID, dict[UUID, ReclamationSlot]] = field(default_factory=dict)
    granted: dict[UUID, dict[UUID, int]] = field(default_factory=dict)
    heartbeats: dict[UUID, int] = field(default_factory=dict)

    def add_agent_row(self, row: list[Any], flags: _StatusFlags) -> None:
        artifact_hex, agent_hex, state, trigger, reclaim_tick, granted_at = row
        artifact_id, agent = UUID(hex=artifact_hex), UUID(hex=agent_hex)
        held = self.states.get(artifact_id)
        # Only the artifacts in the answer carry state maps, as on the SQLite
        # registry: no foreign key ties an agent row to its artifact here.
        if held is None:
            return
        held[agent] = MESIState[state]
        if flags.reclamations and trigger is not None:
            self.reclaims.setdefault(artifact_id, {})[agent] = (trigger, reclaim_tick)
        if flags.grant_detail and granted_at is not None:
            self.granted.setdefault(artifact_id, {})[agent] = granted_at

    def answer(self, flags: _StatusFlags) -> StatusSnapshot:
        """The shipped shape: two elements, three with the transfers, four
        with the reclaim slots and five with the grant detail, each element at
        its own position whatever the other flags."""
        if flags.grant_detail:
            detail = (self.granted, self.heartbeats)
            return (self.artifacts, self.states, self.transfers, self.reclaims, detail)
        if flags.reclamations:
            return (self.artifacts, self.states, self.transfers, self.reclaims)
        if flags.transfers:
            return (self.artifacts, self.states, self.transfers)
        return (self.artifacts, self.states)


def _epoch(seconds: float | None) -> float | None:
    # A whole number of seconds comes back from the document as an int.
    return None if seconds is None else float(seconds)


def _status_artifacts(rows: list[list[Any]], flags: _StatusFlags) -> dict[UUID, dict[str, Any]]:
    artifacts: dict[UUID, dict[str, Any]] = {}
    for artifact_hex, name, version, last_writer, updated_at, owner_generation in rows:
        row = {"name": name, "version": version, "last_writer_id": _uuid(last_writer), "updated_at": _epoch(updated_at)}
        if flags.grant_detail:
            row["owner_generation"] = owner_generation
        artifacts[UUID(hex=artifact_hex)] = row
    return artifacts


def _status_transfer(row: list[Any]) -> tuple[UUID, tuple[TransferRecord, bool]]:
    """One record keyed by its artifact, judged live against the version of
    the artifact row it was read with."""
    stored, version = row
    record = _transfer_record(stored)
    return record.artifact_id, (record, transfer_record_live(record, version))


def _status_parts(document: dict[str, Any], flags: _StatusFlags) -> _StatusParts:
    artifacts = _status_artifacts(document["artifacts"], flags)
    parts = _StatusParts(artifacts, {artifact_id: {} for artifact_id in artifacts})
    for row in document["states"]:
        parts.add_agent_row(row, flags)
    parts.transfers = dict(map(_status_transfer, document["transfers"]))
    parts.heartbeats = {UUID(hex=agent): tick for agent, tick in document["heartbeats"]}
    return parts


class _SnapshotMixin(_ConnectionMixin):
    """The SQLite-extended reads and the status snapshot."""

    def artifacts_held_by_agent(self, agent_id: UUID, states: Iterable[MESIState]) -> list[UUID]:
        """The artifacts on which the agent's row is in one of ``states``;
        none for no states."""
        rows = self._read(_SQL_HELD_BY_AGENT, _key(agent_id), [state.name for state in states])
        return [UUID(hex=artifact) for (artifact,) in rows]

    def artifact_names_under_prefix(self, prefix: str) -> list[str]:
        """Every name for ``""``, ``"."`` and ``"./"``. Otherwise the names
        under ``prefix`` as a directory, a trailing slash ignored, ``%`` and
        ``_`` taken literally and ASCII letters in either case, as SQL
        ``LIKE`` matches them on the SQLite registry, and the name equal to
        ``prefix`` without its trailing slash, matched exactly."""
        if prefix in _WHOLE_WORKSPACE:
            rows = self._read(_SQL_ALL_NAMES)
        else:
            rows = self._read(_SQL_NAMES_UNDER, _under_pattern(prefix), prefix.rstrip("/"))
        return [name for (name,) in rows]

    def get_artifact_updated_at(self, artifact_id: UUID) -> float | None:
        """When the artifact was last registered or written, by the server's
        clock, in seconds since the epoch; None when this tenant has no such
        artifact."""
        rows = self._read(_SQL_UPDATED_AT, _key(artifact_id))
        return rows[0][0] if rows else None

    def last_writer_for(self, artifact_id: UUID) -> UUID | None:
        """The agent whose commit landed last, or None before any has or when
        this tenant has no such artifact."""
        rows = self._read(_SQL_LAST_WRITER, _key(artifact_id))
        return _uuid(rows[0][0]) if rows else None

    def fold_bucket_peers(self, artifact_id: UUID) -> list[UUID]:
        """No peers: this store keeps names exactly as given and builds no
        fold index, so no artifact shares a fold bucket. Answered without the
        store, so without the lock."""
        return []

    def status_snapshot(
        self,
        *,
        agent_ids: Iterable[UUID] | None = None,
        include_transfers: bool = False,
        include_reclamations: bool = False,
        include_grant_detail: bool = False,
    ) -> StatusSnapshot:
        """The artifact rows and the state maps, with the parts each flag adds,
        in the shapes the SQLite registry answers, every part read by one
        statement where that registry reads them under one lock hold. The
        statement is not offered as a consistent read of several artifacts
        across hosts. ``agent_ids`` scopes the state maps, reclaim slots and
        grant ticks to the named agents, an empty iterable to none; the
        artifact rows, transfer records and heartbeats are never scoped.
        ``updated_at`` is the server's clock in seconds since the epoch."""
        flags = _StatusFlags(include_transfers, include_reclamations, include_grant_detail)
        return _status_parts(self._status_document(agent_ids, flags), flags).answer(flags)

    def _status_document(self, agent_ids: Iterable[UUID] | None, flags: _StatusFlags) -> dict[str, Any]:
        tenant = self._config.tenant
        scope = None if agent_ids is None else [_key(agent) for agent in agent_ids]
        params = (tenant, tenant, scope, scope, tenant, flags.transfers, tenant, flags.grant_detail)
        ((document,),) = self._run(_Call(_Kind.READ, None, self._sql(_SQL_STATUS_SNAPSHOT), params))
        return json.loads(document)
