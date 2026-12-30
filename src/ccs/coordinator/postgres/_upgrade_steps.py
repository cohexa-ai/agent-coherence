# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The steps that move a store's schema forward, a leaf of this package.

Each step takes the schema from the version before it to its own. It carries
only what creating or replacing the functions cannot do: a new table, a
function to drop because its header changed (Postgres replaces a function in
place only while its parameter names, defaults and result stay the same), or a
change to stored data. The functions themselves are re-created for every
upgrade by the script :mod:`ccs.coordinator.postgres.provisioning` renders.

A step's text is frozen: it creates a table as its version shipped it, never
through the family's renderer. A later change to that table is a later step's,
so rendering it here would create the changed table early and leave the later
step with nothing it expects. Every statement is idempotent, and every step
runs whatever version the store is at.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class UpgradeStep:
    """One step: the version it ends at, the tables that version adds, their
    frozen DDL, and the functions of earlier versions it drops, each written
    as ``name(argument types)``."""

    version: int
    tables: tuple[str, ...] = ()
    ddl: str = ""
    dropped: tuple[str, ...] = ()

    def render(self, sch: str) -> str:
        """The step for the schema ``sch``. The DDL holds braces of its own,
        so only the schema's placeholder is replaced."""
        drops = (f"DROP FUNCTION IF EXISTS {sch}.{signature};" for signature in self.dropped)
        return "\n".join(part for part in (*drops, self.ddl.replace("{sch}", sch)) if part)


_EFFECT_RECORDS_V2 = """\
-- Effect records: the intent to run an effect named by a caller's key, then
-- the outcome reconciled for it. A key with no row was never begun; a row is
-- never deleted, and once settled it never changes. Only digests are kept,
-- never a payload or evidence body. The basis is the canonical text every
-- registry stores, never jsonb, so its bytes and digest match theirs. No
-- foreign key: a record outlives the artifacts its basis names. The calling
-- role cannot read this table; a record comes back only from the functions
-- below, by naming its key, and nothing here lists keys.
CREATE TABLE IF NOT EXISTS {sch}.effect_records (
    tenant_id       text NOT NULL,
    key             text NOT NULL,
    key_sha256      text NOT NULL,
    payload_digest  text NOT NULL,
    state           text NOT NULL,
    owner           text NOT NULL,
    basis           text NOT NULL,
    basis_digest    text NOT NULL,
    begun_at        double precision NOT NULL,
    settled_at      double precision,
    settled_by      text,
    evidence_digest text,
    PRIMARY KEY (tenant_id, key),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (key_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (payload_digest ~ '^[0-9a-f]{64}$'),
    CHECK (basis_digest ~ '^[0-9a-f]{64}$'),
    CHECK (evidence_digest ~ '^[0-9a-f]{64}$'),
    CHECK (owner ~ '^[0-9a-f]{32}$'),
    CHECK (settled_by ~ '^[0-9a-f]{32}$'),
    CHECK (state IN ('confirmed', 'rejected', 'unknown')),
    CHECK (begun_at NOT IN ('NaN', 'Infinity', '-Infinity')),
    CHECK (settled_at NOT IN ('NaN', 'Infinity', '-Infinity')),
    CHECK (state <> 'unknown' OR num_nulls(settled_at, settled_by, evidence_digest) = 3),
    CHECK (state = 'unknown' OR num_nulls(settled_at, settled_by, evidence_digest) = 0)
);"""

_FORGOTTEN_AGENTS_V3 = """\
-- Forgotten agents: when each agent's records were last forgotten, by the
-- store's clock, so a sweep can end a SHARED grant that landed while the
-- forget ran. No foreign key: an agent is not an artifact. The calling role
-- cannot read this table.
CREATE TABLE IF NOT EXISTS {sch}.forgotten_agents (
    tenant_id    text NOT NULL,
    agent        text NOT NULL,
    forgotten_at bigint NOT NULL,
    PRIMARY KEY (tenant_id, agent),
    CHECK (tenant_id <> '__ccs_store__')
);"""

_COORDINATOR_EPOCH_V4 = """\
-- The coordinator epoch: one number per tenant, which only rises. A
-- coordinator's first bind to a tenant writes the row, and advance_epoch alone
-- moves it. No foreign key: the number is the tenant's, not an artifact's. The
-- calling role cannot read this table.
CREATE TABLE IF NOT EXISTS {sch}.coordinator_epochs (
    tenant_id text NOT NULL,
    epoch     bigint NOT NULL,
    PRIMARY KEY (tenant_id),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (epoch > 0)
);

-- Coordinator epoch advances: for each one the number it set, the reason its
-- caller gave, the login that called and the store's clock. A row is never
-- changed and never removed. The calling role cannot read this table.
CREATE TABLE IF NOT EXISTS {sch}.epoch_advances (
    tenant_id   text NOT NULL,
    epoch       bigint NOT NULL,
    reason      text NOT NULL,
    advanced_by text NOT NULL,
    advanced_at bigint NOT NULL,
    PRIMARY KEY (tenant_id, epoch),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (reason ~ '[^[:space:]]' AND char_length(reason) <= 500)
);"""

# Every function of an earlier version that moves an artifact's version, as each
# of those versions calls it. The ones that replace them take the coordinator
# epoch a commit names, or have another name, so a coordinator left running
# through the upgrade fails at its next commit instead of landing one that
# compares nothing.
_COMMITS_BEFORE_V5 = (
    "decide_commit_cas(text, text, text, bigint, text, text, bigint)",
    "commit_cas(text, text, text, bigint, text, text, bigint)",
    "commit_cas_if_basis(text, text, text, bigint, text, text, bigint, text[], bigint[])",
    "commit_all(text, text, text[], bigint[], text[], bigint[], text[])",
    "commit_held(text, text, text, text, bigint, text, bigint, text)",
    "set_artifact_and_content(text, text, text, text, bigint, text, bigint, text, text)",
)

UPGRADE_STEPS = (
    UpgradeStep(version=2, tables=("effect_records",), ddl=_EFFECT_RECORDS_V2),
    UpgradeStep(version=3, tables=("forgotten_agents",), ddl=_FORGOTTEN_AGENTS_V3),
    UpgradeStep(version=4, tables=("coordinator_epochs", "epoch_advances"), ddl=_COORDINATOR_EPOCH_V4),
    UpgradeStep(version=5, dropped=_COMMITS_BEFORE_V5),
)
