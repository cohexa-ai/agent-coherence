# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tracked-artifact policy — decide whether a given path is coordinated.

Per plan KTD-8: the coordinator watches a narrow set of paths by default
(``CLAUDE.md``, ``AGENTS.md``, anything under ``docs/{specs,plans,brainstorms}/``,
``plan.md|task.md|spec.md`` at any depth). Users can add patterns via
``.coherence/tracked.yaml`` and remove patterns via ``.coherence/ignored.yaml``.

Design constraints:

- **Loaded once at coordinator startup** (per scope-guardian review). Hot-reload
  on mtime was removed as speculative optimization. Pattern changes take effect
  on coordinator restart, which is cheap given idle-shutdown + lazy re-spawn.
- **Path-traversal guard** (per security-lens review): patterns containing
  ``..`` components or starting with ``/`` are rejected with WARNING and skipped.
  A single bad entry shouldn't disable the whole policy.
- **Cross-language friendly defaults**: defaults shouldn't false-positive in
  Node, Rust, Django, or other-language repos. ``test_defaults`` pins sample
  paths from those ecosystems, and names that only end in a default file
  name, such as ``myplan.md``.
- All policy decisions key on **parent-repo-relative** paths (KTD-7 normalization
  happens upstream in the hook handler).
- **A strict path stays enforced for the coordinator's lifetime** (#261). A
  path that is tracked and matches a strict pattern is never untracked by an
  ignored pattern (strict wins over ignore, at load and after every reload),
  the ``/policy/track`` and ``/policy/untrack`` hot reloads
  (:meth:`TrackedArtifactPolicy.reloaded`) never drop a strict or user-added
  pattern while strict patterns are live, and ``/policy/untrack`` refuses an
  entry that would cover a strict path (:meth:`TrackedArtifactPolicy.strict_patterns_covering`).
  The one way to stop enforcing a strict path is to restart the coordinator
  without its strict entry.
- **Every spelling of a file meets the same globs** on a disk that folds names
  (``caseless``, ``nfd``). A file name matches a pattern when any of its
  readings does: the pattern as written against the name as requested, tidied
  (:func:`ccs.core.path_fold.tidy_path`), and as typed; the pattern as written
  against the spelling the disk stores, when the coordinator has one; and the
  pattern with its literal characters and classes folded against the folded
  name. A disk that folds nothing uses the first two readings alone, so
  folding only ever adds matches. A key, a name that is not a workspace file,
  is matched as requested only (:class:`PolicyMatchContext`).
"""

from __future__ import annotations

import fnmatch
import json
import logging
import os
import re
import stat
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Callable, Iterable, Iterator, Literal, NamedTuple, Sequence, cast

import yaml

from ccs.adapters.claude_code.regular_file import ReadStatus, read_regular_file
from ccs.core.disk_spelling import native_spelling, resolve_links
from ccs.core.path_fold import (
    FoldingProfile,
    FoldProfile,
    code_points_folding_to,
    exceeds_fold_limit,
    fold_code_point,
    policy_fold,
    policy_fold_text,
    tidy_path,
)

logger = logging.getLogger(__name__)

NameKind = Literal["file", "key"]


@dataclass(frozen=True)
class PolicyMatchContext:
    """What the coordinator knows about a name it asks the policy about: the
    fold profile of the workspace disk, whether the name is a file or a key,
    and, for a file, the spelling the disk stores it under (relative to the
    workspace root) when the coordinator has one. The default is a file on a
    disk that folds nothing, which is how every name was matched before."""

    profile: FoldProfile = "none"
    kind: NameKind = "file"
    disk_spelling: str | None = None


UNFOLDED_FILE = PolicyMatchContext()


STRICT_MODE_PATH_WARN_THRESHOLD: int = 50
"""v0.2 KTD-O footgun guard: if ``strict_mode_paths`` matches more than this
many tracked artifacts, the policy emits a one-shot WARNING via
:meth:`TrackedArtifactPolicy.warn_if_strict_threshold_exceeded`. The caller
(coordinator service after artifact registration / status snapshot) invokes
the check at runtime — the policy module itself cannot enumerate tracked
artifacts at load time because the artifact set lives in SQLite, not on disk
as concrete paths. Guards against an operator typing ``**`` in
``strict_mode.yaml`` and silently locking down the whole workspace."""


DEFAULT_TRACKED_PATTERNS: tuple[str, ...] = (
    # Repo-root coordination files
    "CLAUDE.md",
    "AGENTS.md",
    # Spec/plan/brainstorm directories
    "docs/specs/**/*.md",
    "docs/plans/**/*.md",
    "docs/brainstorms/**/*.md",
    # Conventional coordination filenames at any depth
    "**/plan.md",
    "**/task.md",
    "**/spec.md",
)
"""Patterns the policy module ships with by default. ``**/plan.md`` is a file
named ``plan.md`` at any depth, never ``myplan.md``."""


UNTRACK_STRICT_PATH_REASON: str = "untrack_strict_path"
"""Typed reason ``POST /policy/untrack`` answers (HTTP 409, nothing written)
when an entry would untrack a path the live policy puts in strict mode (#261).
The body names, per refused entry, the strict patterns it covers. A client
classifies the refusal by equality on this value, never by the ``error`` text.
Untracking a strict path takes a coordinator restart without the strict entry:
a hot reload never narrows strict enforcement."""


def _compile_glob_pattern(pattern: str) -> Callable[[str], bool] | None:
    """PERF-2 / finding #16: pre-compile a ``**``-containing glob pattern into
    a matcher at construction time. Returns None for patterns without ``**``
    (those use fnmatch at match-time with no string-build overhead)."""
    if "**" not in pattern:
        return None
    # One parser for the ``**`` grammar: the matcher is built from the same
    # tokens the strict-coverage overlap search reads (#261).
    tokens = _glob_tokens(pattern)
    if sum(token[0] in _SKIPPABLE_RUN_KINDS for token in tokens) > _REGEX_RUN_LIMIT:
        return partial(_tokens_match, tokens)
    regex = _glob_regex(tokens)
    return lambda path: regex.match(path) is not None


def _glob_regex(tokens: list[tuple]) -> re.Pattern[str]:
    """The regex a ``**`` pattern's tokens spell."""
    parts = [_TOKEN_REGEX.get(token[0]) or re.escape(token[1]) for token in tokens]
    return re.compile("^" + "".join(parts) + "$")


@dataclass
class TrackedArtifactPolicy:
    """Decide whether a parent-repo-relative path is coordinated.

    Construct via :meth:`load`, never directly — the loader applies the
    path-traversal guard and reads optional YAML overrides.
    """

    coordinator_root: Path
    tracked_patterns: tuple[str, ...] = DEFAULT_TRACKED_PATTERNS
    ignored_patterns: tuple[str, ...] = ()
    user_added_patterns: tuple[str, ...] = field(default_factory=tuple)
    strict_mode_paths: tuple[str, ...] = field(default_factory=tuple)
    """v0.2 KTD-O: glob patterns that opt selected tracked artifacts into
    strict mode. An artifact is in strict mode iff it is in the tracked set
    AND matches at least one strict_mode_paths glob. Empty tuple → no
    artifacts in strict mode (back-compatible with v0.1 / v0.1.1, where
    every tracked artifact is warn-mode by default). Loaded from
    ``.coherence/strict_mode.yaml`` (parallel to tracked.yaml /
    ignored.yaml); same path-traversal guard applies."""
    rejected_patterns: tuple[tuple[str, str], ...] = field(default_factory=tuple)
    """Patterns rejected by the path-traversal guard, with reason. Surfaced
    by :meth:`rejected` for status/debug visibility."""

    # PERF-2 / finding #16: pre-compiled matcher cache for ``**`` patterns.
    # Built in __post_init__ so the cost is paid exactly once at load time.
    _compiled_patterns: dict[str, Callable[[str], bool]] = field(
        default_factory=dict, repr=False, compare=False
    )
    # Patterns already logged as reaching their files through a link, shared
    # with every policy reloaded from this one so each is logged once.
    _linked_prefixes_logged: set[str] = field(
        default_factory=set, repr=False, compare=False
    )
    # What the strict-coverage check (strict_patterns_covering) reads from the
    # strict and tracked patterns as written, built once in __post_init__: an
    # untrack request or the spawn diagnostic decides every entry against the
    # same patterns, and re-reading them per entry cost more than the search.
    _coverage: "_CoverageView" = field(init=False, repr=False, compare=False)
    # The patterns with their literals folded, and the coverage view built from
    # them, per folding profile: built on first use, since a policy loaded on a
    # disk that folds nothing never needs them. Each is built whole and then
    # stored, so a handler thread never reads a half-built one.
    _folded_patterns: dict[str, "_FoldedPatterns"] = field(
        default_factory=dict, init=False, repr=False, compare=False
    )
    _folded_coverage: dict[str, "_CoverageView"] = field(
        default_factory=dict, init=False, repr=False, compare=False
    )
    # KTD-O one-shot threshold-warning guard. Reset on every reload() so a
    # post-track policy swap can re-emit the warning if the operator widened
    # the strict-mode glob in a hot-reload path.
    _strict_threshold_warning_emitted: bool = field(
        default=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        """Pre-compile all ``**``-containing patterns across all pattern sets,
        and index the strict and tracked patterns for the coverage check."""
        for p in self._all_patterns():
            if p not in self._compiled_patterns:
                compiled = _compile_glob_pattern(p)
                if compiled is not None:
                    self._compiled_patterns[p] = compiled
        self._coverage = self._build_coverage("none")

    def _all_patterns(self) -> Iterator[str]:
        yield from self.tracked_patterns
        yield from self.ignored_patterns
        yield from self.user_added_patterns
        yield from self.strict_mode_paths

    @classmethod
    def load(cls, coordinator_root: Path | str) -> "TrackedArtifactPolicy":
        """Load policy: defaults + ``.coherence/tracked.yaml`` opt-in +
        ``.coherence/ignored.yaml`` opt-out + ``.coherence/strict_mode.yaml``
        v0.2 opt-in (KTD-O). All YAML files are optional. Patterns failing
        the path-traversal guard are rejected with WARNING. Each tracked or
        strict pattern whose literal segments pass through a link is logged
        (:meth:`_log_linked_prefixes`)."""
        policy = cls._read(coordinator_root)
        policy._log_linked_prefixes()
        overridden = policy.ignored_patterns_overridden_by_strict()
        if overridden:
            logger.warning(
                "ignored pattern(s) %s cover paths in strict mode; strict wins, so "
                "those paths stay tracked and enforced (#261). To stop enforcing a "
                "strict path, remove its entry from .coherence/strict_mode.yaml and "
                "restart the coordinator.",
                _excerpt_list(overridden),
            )
        return policy

    @classmethod
    def read_quietly(cls, coordinator_root: Path | str) -> "TrackedArtifactPolicy":
        """The policy :meth:`load` reads, logging nothing. A hook client prints
        only its answer, and with no logging configured a warning would reach
        stderr on every hook; the coordinator reports these diagnostics when it
        loads the same files."""
        was_disabled = logger.disabled
        logger.disabled = True
        try:
            return cls._read(coordinator_root)
        finally:
            logger.disabled = was_disabled

    @classmethod
    def _read(
        cls, coordinator_root: Path | str, linked_prefixes_logged: set[str] | None = None
    ) -> "TrackedArtifactPolicy":
        """Read the policy files without :meth:`load`'s diagnostics; a hot
        reload (:meth:`reloaded`) passes the patterns already logged as
        reaching their files through a link."""
        root = Path(coordinator_root).resolve()
        rejected: list[tuple[str, str]] = []

        added = _load_yaml_patterns(root / ".coherence" / "tracked.yaml", rejected)
        ignored = _load_yaml_patterns(root / ".coherence" / "ignored.yaml", rejected)
        strict = _load_yaml_patterns(root / ".coherence" / "strict_mode.yaml", rejected)
        return cls(
            coordinator_root=root,
            tracked_patterns=DEFAULT_TRACKED_PATTERNS,
            ignored_patterns=tuple(ignored),
            user_added_patterns=tuple(added),
            strict_mode_paths=tuple(strict),
            rejected_patterns=tuple(rejected),
            _linked_prefixes_logged=set() if linked_prefixes_logged is None else linked_prefixes_logged,
        )

    def _matches_tracked(self, name: "_NameReadings") -> bool:
        return self._readings_match(name, self.tracked_patterns) or self._readings_match(
            name, self.user_added_patterns
        )

    def _matches_strict(self, name: "_NameReadings") -> bool:
        return bool(self.strict_mode_paths) and self._readings_match(name, self.strict_mode_paths)

    def _readings_match(self, name: "_NameReadings", patterns: tuple[str, ...]) -> bool:
        """Whether any reading of ``name`` matches any of ``patterns``, one of
        this policy's pattern sets."""
        # PERF-2 / finding #16: pass pre-compiled cache so _glob_match skips
        # the string-build loop for ``**`` patterns.
        cache = self._compiled_patterns
        as_written = (name.requested, name.as_typed, name.on_disk)
        if any(reading is not None and matches_any(reading, patterns, cache) for reading in as_written):
            return True
        if name.folded is None:
            return False
        folded = self._folded_patterns_for(name.folded.profile)
        return matches_any(name.folded.text, (folded.text_of[p] for p in patterns), folded.compiled)

    def _folded_patterns_for(self, profile: FoldingProfile) -> "_FoldedPatterns":
        folded = self._folded_patterns.get(profile)
        if folded is None:
            folded = _fold_patterns(self._all_patterns(), profile)
            self._folded_patterns[profile] = folded
        return folded

    def is_tracked(self, parent_relative_path: str, context: PolicyMatchContext = UNFOLDED_FILE) -> bool:
        """Return True if the given parent-repo-relative path is coordinated.

        Algorithm: path is tracked if it matches any default OR user-added
        pattern, AND does not match any ignored pattern — unless it also
        matches a strict pattern: strict wins over ignore (#261). An ignore
        pattern, however broad (``**``), and however it arrived (a leftover
        ``ignored.yaml`` at spawn or ``/policy/untrack`` at runtime), never
        silently drops a strict path onto the untracked fast path, where a read
        reports version 0 and a CAS commit is accepted at any expected version.
        For every path no strict pattern matches, ignore wins ties as before.

        Tracked, ignored and strict patterns all meet the name under the same
        readings (``context``; without one, a file on a disk that folds
        nothing), so a spelling an ignored pattern reaches is still held by a
        strict pattern that reaches any other.
        """
        name = _readings_of(parent_relative_path, context)
        if name is None:
            # Absolute path or .. traversal — never tracked.
            return False
        if not self._matches_tracked(name):
            return False
        if not self._readings_match(name, self.ignored_patterns):
            return True
        return self._matches_strict(name)

    def is_strict_mode(
        self, parent_relative_path: str, context: PolicyMatchContext = UNFOLDED_FILE
    ) -> bool:
        """v0.2 KTD-O: return True iff the path is in strict mode.

        Strict-mode contract: a path is in strict mode iff it is in the
        tracked set (a default or user-added pattern) AND matches at least one
        strict_mode_paths glob. Intersection semantics — never applies to a
        path no tracked pattern matches, even when a strict_mode pattern would
        match it. An ignored pattern does not take a path out of strict mode
        (see :meth:`is_tracked`). Empty strict_mode_paths short-circuits to
        False (back-compat with v0.1.1).

        Hooks gate strict-mode behavior (``permissionDecision: "deny"``) on
        this method only; the v0.1.1 warn-mode allow path is preserved for
        every artifact that returns False here. Every pattern meets the name
        under each of its readings, as in :meth:`is_tracked`."""
        if not self.strict_mode_paths:
            # Fast path — no strict-mode opt-in; v0.1.1 behavior preserved.
            return False
        name = _readings_of(parent_relative_path, context)
        if name is None:
            return False
        return self._matches_tracked(name) and self._matches_strict(name)

    def strict_patterns_covering(self, pattern: str, profile: FoldProfile = "none") -> tuple[str, ...]:
        """The strict patterns under which ``pattern`` — a path or a glob, as
        ``/policy/untrack`` receives it — matches at least one path this policy
        puts in strict mode: some path matches ``pattern``, a strict pattern,
        and a tracked (default or user-added) pattern at once.

        Decided on the glob languages themselves, so an entry spelled
        differently from the strict pattern is still caught: ``data/**`` and
        ``**`` both cover a strict ``data/*.json``; ``notes/**`` covers nothing
        when no tracked pattern reaches ``notes/``. A literal strict path (no
        ``*``, ``?`` or ``[``) is decided exactly by matching it, in time linear
        in the path. A strict glob is decided by a product search
        (:func:`_globs_intersect`) on its own budget of
        :data:`GLOB_INTERSECT_PATTERN_BUDGET` steps, drawn from one
        :data:`GLOB_INTERSECT_CALL_BUDGET` for the entry. Every approximation
        errs toward "covers" (a refusal, never a silent untrack): a character
        class too wide to enumerate cheaply counts as any one character, a
        strict glob whose own budget runs out counts as covered, and once the
        entry's budget runs out so does every strict pattern not yet decided
        and not ruled out by literal prefixes and suffixes. Empty when no
        strict path is covered, which is always the case with no strict
        patterns.

        On a folding ``profile`` the search runs as written first, then again
        with both sides folded (:func:`_fold_glob_literals`) for each strict
        pattern not yet covered, under the same budgets: a name still matches
        a pattern as written, so the search as written keeps every refusal it
        makes, and the folded search only adds refusals."""
        return self.strict_patterns_covering_each((pattern,), profile)[0]

    def strict_patterns_covering_each(
        self, patterns: Sequence[str], profile: FoldProfile = "none"
    ) -> tuple[tuple[str, ...], ...]:
        """:meth:`strict_patterns_covering` for each of ``patterns``, in order:
        one ``/policy/untrack`` request, decided under one
        :data:`GLOB_INTERSECT_REQUEST_BUDGET` so its cost is bounded however
        many entries it carries. Each entry still has its own
        :data:`GLOB_INTERSECT_CALL_BUDGET`. Once the request's budget runs
        out, every later entry counts as covering each strict pattern its
        literal ends do not rule out, so a request of costly entries is
        refused rather than held past the client's timeout."""
        request_budget = _SearchBudget(GLOB_INTERSECT_REQUEST_BUDGET)
        return tuple(
            self._strict_patterns_covering_within(
                p, _SearchBudget(GLOB_INTERSECT_CALL_BUDGET, parent=request_budget), profile
            )
            for p in patterns
        )

    def _strict_patterns_covering_within(
        self, pattern: str, call_budget: "_SearchBudget", profile: FoldProfile
    ) -> tuple[str, ...]:
        if not self.strict_mode_paths:
            return ()
        covered = tuple(_iter_covered(self._coverage, _entry_glob(pattern), call_budget))
        if profile == "none":
            return covered
        folded = self._folded_coverage_for(profile)
        undecided = folded._replace(strict=tuple(s for s in folded.strict if s.source not in covered))
        reported = {*covered, *_iter_covered(undecided, _entry_glob(pattern, profile), call_budget)}
        return tuple(p for p in self.strict_mode_paths if p in reported)

    def _build_coverage(self, profile: FoldProfile) -> "_CoverageView":
        """The strict and tracked patterns the coverage search reads under
        ``profile``: as written for ``none``, folded
        (:func:`_fold_glob_literals`) for a folding profile. Each glob reports
        the pattern as written."""
        text_of = None if profile == "none" else self._folded_patterns_for(profile).text_of
        return _CoverageView(
            # A literal strict path no tracked pattern reaches puts nothing in
            # strict mode (an intersection), so no entry can cover it.
            strict=tuple(
                _coverage_glob(s, text_of)
                for s in self.strict_mode_paths
                if not _is_literal_glob(s) or self._matches_tracked(_literal_readings(s, profile))
            ),
            tracked=tuple(
                _coverage_glob(t, text_of) for t in _union(self.user_added_patterns, self.tracked_patterns)
            ),
        )

    def _folded_coverage_for(self, profile: FoldingProfile) -> "_CoverageView":
        view = self._folded_coverage.get(profile)
        if view is None:
            view = self._build_coverage(profile)
            self._folded_coverage[profile] = view
        return view

    def ignored_patterns_overridden_by_strict(self) -> tuple[str, ...]:
        """Ignored patterns that cover a strict path, which strict therefore
        overrides (:meth:`is_tracked`). Logged once at :meth:`load` (spawn),
        not on hot reloads, so an operator learns that the ignore entry does
        not untrack those paths. Every entry is decided under one
        :data:`GLOB_INTERSECT_DIAGNOSTIC_BUDGET`, so a large or pathological
        ``ignored.yaml`` cannot hold up the spawn, and an entry stops at the
        first strict pattern it covers. Once the budget runs out, the
        remaining entries that a strict pattern might cover are reported as
        overridden, erring toward the warning."""
        total = _SearchBudget(GLOB_INTERSECT_DIAGNOSTIC_BUDGET)
        return tuple(
            p
            for p in self.ignored_patterns
            if next(_iter_covered(self._coverage, _entry_glob(p), total), None) is not None
        )

    def reloaded(self) -> "TrackedArtifactPolicy":
        """Re-read the policy files for a hot reload (``/policy/track``,
        ``/policy/untrack``) without narrowing strict enforcement (#261).

        Ignored patterns are taken from disk as they are; they cannot untrack
        a strict path anyway. While this policy has strict patterns, every
        strict and user-added pattern it carries is kept even if the file on
        disk no longer lists it — strict mode needs both — so a hand-edited
        ``strict_mode.yaml`` or ``tracked.yaml`` followed by any track or
        untrack cannot end enforcement mid-run. Additions on disk still take
        effect. Without strict patterns a reload reads the files verbatim, as
        before. A pattern that newly reaches its files through a link is
        logged."""
        fresh = TrackedArtifactPolicy._read(self.coordinator_root, self._linked_prefixes_logged)
        reloaded = self._merged_with(fresh)
        reloaded._log_linked_prefixes()
        return reloaded

    def _merged_with(self, fresh: "TrackedArtifactPolicy") -> "TrackedArtifactPolicy":
        if not self.strict_mode_paths:
            return fresh
        return TrackedArtifactPolicy(
            coordinator_root=fresh.coordinator_root,
            tracked_patterns=fresh.tracked_patterns,
            ignored_patterns=fresh.ignored_patterns,
            user_added_patterns=_union(self.user_added_patterns, fresh.user_added_patterns),
            strict_mode_paths=_union(self.strict_mode_paths, fresh.strict_mode_paths),
            rejected_patterns=fresh.rejected_patterns,
            _linked_prefixes_logged=self._linked_prefixes_logged,
        )

    def _log_linked_prefixes(self) -> None:
        """Log, once, each tracked or strict pattern whose literal segments
        pass through a link inside the workspace, a fully literal pattern's
        last one included: the hook client follows a link, so its Read, Edit
        and Write reach the coordinator under the target's path, which a
        pattern written against the link's path does not match. An ignored
        pattern that misses only leaves more coordinated, so ignored patterns
        are not checked.

        Strict patterns come first, so a pattern both strict and tracked is
        named as strict. Each label names at most MAX_ENTRY_WARNINGS patterns
        a call and counts the rest in one line, so no number of tracked
        patterns leaves a strict one unnamed. Every pattern counts as logged,
        named or not."""
        labelled = (
            ("strict", self.strict_mode_paths),
            ("tracked", _union(self.tracked_patterns, self.user_added_patterns)),
        )
        for label, patterns in labelled:
            linked = self._newly_linked(patterns)
            for pattern, link in linked[:MAX_ENTRY_WARNINGS]:
                target = _link_target_of(self.coordinator_root, link)
                subject = f"{label} pattern {quoted_excerpt(pattern)}"
                logger.warning("%s", _linked_pattern_message(subject, link, target))
            if len(linked) > MAX_ENTRY_WARNINGS:
                logger.warning(
                    "%d more %s patterns go through a link inside the workspace, so they do not cover "
                    "a Read, Edit or Write through it",
                    len(linked) - MAX_ENTRY_WARNINGS, label,
                )

    def _newly_linked(self, patterns: Iterable[str]) -> list[tuple[str, str]]:
        """Each of ``patterns`` not logged before whose literal segments pass
        through a link, with that link, in order; each is marked as logged."""
        linked: list[tuple[str, str]] = []
        for pattern in patterns:
            if pattern in self._linked_prefixes_logged:
                continue
            link = _first_linked_segment(self.coordinator_root, _literal_segments(pattern))
            if link is None:
                continue
            self._linked_prefixes_logged.add(pattern)
            linked.append((pattern, link))
        return linked

    def count_strict_mode_matches(self, candidate_paths: Iterable[str]) -> int:
        """Count how many of ``candidate_paths`` are in strict mode.

        Used by the coordinator service (after registry status snapshot) to
        feed :meth:`warn_if_strict_threshold_exceeded` without forcing the
        policy module to know about the registry."""
        return sum(1 for p in candidate_paths if self.is_strict_mode(p))

    def warn_if_strict_threshold_exceeded(
        self,
        candidate_paths: Iterable[str],
        threshold: int = STRICT_MODE_PATH_WARN_THRESHOLD,
    ) -> bool:
        """v0.2 KTD-O footgun guard. One-shot WARNING emitter.

        Returns True if a warning was emitted (count > threshold) on this
        invocation. Subsequent calls return False until policy reload —
        guards against log-spam under repeated /status calls. The caller is
        the coordinator service; it invokes this after enumerating tracked
        artifacts so the count is concrete rather than glob-derived."""
        if self._strict_threshold_warning_emitted:
            return False
        count = self.count_strict_mode_matches(candidate_paths)
        if count > threshold:
            logger.warning(
                "strict_mode_paths matches %d tracked artifacts (> threshold %d). "
                "Verify .coherence/strict_mode.yaml is not over-broad — e.g., "
                "a literal '**' pattern silently opts the entire workspace into "
                "strict mode (permissionDecision: 'deny' on stale reads).",
                count,
                threshold,
            )
            self._strict_threshold_warning_emitted = True
            return True
        return False

    def rejected(self) -> Sequence[tuple[str, str]]:
        """Return (pattern, reason) pairs rejected by the path-traversal guard."""
        return self.rejected_patterns

    def summary(self, *, include_patterns: bool = False) -> dict[str, object]:
        """Compact summary for the ``/status`` endpoint and CLI display.

        The counts are always present. With ``include_patterns`` the four
        pattern lists (``tracked_patterns``, ``user_added_patterns``,
        ``ignored_patterns``, ``strict_mode_patterns``) are added: they are what
        a client checks its own declared globs against, and ``/status`` asks for
        them only in the operator view, since a pattern list is the operator's
        directory layout. A count alone let a volume whose globs differed from
        the spawner's pass its attach check (#190)."""
        summary: dict[str, object] = {
            "coordinator_root": str(self.coordinator_root),
            "default_pattern_count": len(self.tracked_patterns),
            "user_added_pattern_count": len(self.user_added_patterns),
            "ignored_pattern_count": len(self.ignored_patterns),
            "strict_mode_pattern_count": len(self.strict_mode_paths),
            "rejected_pattern_count": len(self.rejected_patterns),
        }
        if include_patterns:
            summary.update({
                "tracked_patterns": list(self.tracked_patterns),
                "user_added_patterns": list(self.user_added_patterns),
                "ignored_patterns": list(self.ignored_patterns),
                "strict_mode_patterns": list(self.strict_mode_paths),
            })
        return summary


# ----------------------------------------------------------------------
# Internals
# ----------------------------------------------------------------------


def _union(first: tuple[str, ...], second: tuple[str, ...]) -> tuple[str, ...]:
    """Order-preserving union: ``first``, then what ``second`` adds."""
    return tuple(dict.fromkeys((*first, *second)))


# Glob tokens. For a ``**`` pattern they are the matcher's own grammar:
# _compile_glob_pattern builds its regex from them (a ``**/`` that starts a
# segment and has more pattern after it -> zero or more whole directories;
# any other ``**`` -> any run, a following ``/`` swallowed; ``*`` -> a run
# without ``/``; ``?`` -> one char but ``/``; every other char, ``[``
# included, literal). Any other pattern goes to fnmatch.fnmatchcase, which the
# tokens mirror for the overlap search (``*`` -> any run, ``/`` included;
# ``?`` -> any one char; ``[...]`` a class); a differential test against
# matches_any pins that mirror.
_ANY_RUN = "any_run"
_DIR_RUN = "dir_run"
_SEG_RUN = "seg_run"
_ANY_ONE = "any_one"
_SEG_ONE = "seg_one"
_LIT = "lit"
_CLASS = "class"
_TOKEN_REGEX = {_ANY_RUN: ".*", _DIR_RUN: "(?:.*/)?", _SEG_RUN: "[^/]*", _SEG_ONE: "[^/]"}
_RUN_KINDS = (_ANY_RUN, _SEG_RUN)
_SKIPPABLE_RUN_KINDS = (_ANY_RUN, _DIR_RUN, _SEG_RUN)
"""Runs the automaton may skip on entering: each may match nothing, and a
directory run zero directories."""
_LINE_RUN_KINDS = (_ANY_RUN, _DIR_RUN)
"""Runs whose regex is built on ``.``, which stops at a newline."""
_REGEX_RUN_LIMIT = 2
"""Runs (``*`` or ``**``) a ``**`` pattern may hold and still be matched by
its regex. The regex backtracks into every run, so a failing match costs up
to the path's length to the power of its runs: two runs take about a
millisecond on a 1,024-character path, three took 330 ms, and an accepted
``'**' * 12 + 'Z'`` in ignored.yaml held every hook for seconds. A pattern
over the limit is matched by :func:`_tokens_match`, linear in the path."""
_CLASS_MEMBER_LIMIT = 64
"""Characters a class may enumerate before it is approximated as any one
character. Every member joins the search alphabet, and every explored state
walks the whole alphabet, so an unbounded class made one untrack entry cost
minutes."""
_FOLDED_CLASS_MEMBER_LIMIT = 2 * _CLASS_MEMBER_LIMIT
"""Characters a class of a folded pattern (:func:`_fold_glob_literals`) may
enumerate. The fold adds at most one member per member to a class of at most
:data:`_CLASS_MEMBER_LIMIT`, so the search still reads a class the fold grew
member by member, as it reads the class as written: read as any one
character, it covered names no spelling of the class holds."""


def _class_close(pattern: str, start: int) -> int:
    """Where the class opened just before ``start`` closes, or -1 when it does
    not: fnmatch skips a leading ``!``, then a leading ``]``, before looking
    for ``]``. The tokens and the literal fold read classes by this one rule,
    so a folded pattern keeps every class the pattern as written has."""
    j = start
    if j < len(pattern) and pattern[j] == "!":
        j += 1
    if j < len(pattern) and pattern[j] == "]":
        j += 1
    # find, not a character loop: an entry of many unterminated '[' rescans
    # the rest of the pattern once per '['.
    return pattern.find("]", j)


def _glob_tokens(pattern: str, member_limit: int = _CLASS_MEMBER_LIMIT) -> list[tuple]:
    return _double_star_tokens(pattern) if "**" in pattern else _fnmatch_tokens(pattern, member_limit)


def _double_star_tokens(pattern: str) -> list[tuple]:
    tokens: list[tuple] = []
    i = 0
    while i < len(pattern):
        c = pattern[i]
        if c == "*" and i + 1 < len(pattern) and pattern[i + 1] == "*":
            # A ``**/`` that starts a segment, with more pattern after it,
            # spans whole directories: ``**/plan.md`` must not match
            # ``myplan.md``. One that ends the pattern (``docs/**/``) keeps
            # reaching every file below, so it stays a run.
            starts_segment = i == 0 or pattern[i - 1] == "/"
            dirs_only = starts_segment and pattern[i + 2 : i + 3] == "/" and i + 3 < len(pattern)
            tokens.append((_DIR_RUN,) if dirs_only else (_ANY_RUN,))
            i += 2
            if i < len(pattern) and pattern[i] == "/":
                i += 1
        elif c == "*":
            tokens.append((_SEG_RUN,))
            i += 1
        elif c == "?":
            tokens.append((_SEG_ONE,))
            i += 1
        else:
            tokens.append((_LIT, c))
            i += 1
    return tokens


def _fnmatch_tokens(pattern: str, member_limit: int) -> list[tuple]:
    tokens: list[tuple] = []
    i = 0
    while i < len(pattern):
        c = pattern[i]
        i += 1
        if c == "*":
            tokens.append((_ANY_RUN,))
        elif c == "?":
            tokens.append((_ANY_ONE,))
        elif c == "[":
            # fnmatch.translate: an unterminated '[' is a literal '['.
            j = _class_close(pattern, i)
            if j < 0:
                tokens.append((_LIT, "["))
                continue
            negated, members, _ = _read_class(pattern[i:j], member_limit)
            i = j + 1
            # For a class too wide to enumerate, any one character accepts
            # more than the class does, never less, in either polarity (a
            # negated class accepts '/' too): approximate toward "intersects".
            tokens.append((_ANY_ONE,) if members is None else (_CLASS, negated, members))
        else:
            tokens.append((_LIT, c))
    return tokens


class _ClassReading(NamedTuple):
    """A class body as :func:`_read_class` reads it."""

    negated: bool
    members: frozenset[str] | None
    """The characters it names, or None when that is more than the limit."""
    has_reversed_range: bool
    """Whether it holds a range from a higher character to a lower one, which
    names none here. fnmatch drops such a range together with both its ends,
    so a ``!`` right after it can lead what is left and negate it: fnmatch
    reads ``[z-a!X]`` as ``[^X]``, not as the members ``!`` and ``X``."""


def _read_class(body: str, member_limit: int = _CLASS_MEMBER_LIMIT) -> _ClassReading:
    """A class body, the text between ``[`` and the ``]`` :func:`_class_close`
    finds, read as fnmatch.translate reads it, but for a reversed range
    (:attr:`_ClassReading.has_reversed_range`): whether a leading ``!``
    negates it, and the characters it names, up to ``member_limit``. A
    leading ``]`` is a member, ``lo-hi`` names every character from lo to hi,
    and a ``-`` that ends the body is a member. The tokens and the class fold
    both read a class here, so the coverage search and the folded pattern
    agree on it."""
    negated = body.startswith("!")
    chars = body[1:] if negated else body
    members: set[str] = set()
    has_reversed_range = False
    k = 0
    while k < len(chars):
        if k + 2 < len(chars) and chars[k + 1] == "-":
            lo, hi = chars[k], chars[k + 2]
            if ord(hi) - ord(lo) >= member_limit:
                return _ClassReading(negated, None, has_reversed_range)
            has_reversed_range = has_reversed_range or hi < lo
            members.update(chr(o) for o in range(ord(lo), ord(hi) + 1))
            k += 3
        else:
            members.add(chars[k])
            k += 1
        if len(members) > member_limit:
            return _ClassReading(negated, None, has_reversed_range)
    return _ClassReading(negated, frozenset(members), has_reversed_range)


def _token_accepts(token: tuple, ch: str | None) -> bool:
    """Whether ``token`` consumes ``ch``; ``None`` stands for every character
    no pattern names (not ``/``)."""
    kind = token[0]
    if kind in (_ANY_RUN, _DIR_RUN, _ANY_ONE):
        return True
    if kind in (_SEG_RUN, _SEG_ONE):
        return ch != "/"
    if kind == _LIT:
        return ch == token[1]
    negated, members = token[1], token[2]
    return (ch not in members) if negated else (ch in members)


def _closure(states: frozenset[int], tokens: list[tuple]) -> frozenset[int]:
    """``states`` as entered, with every state a run skips to."""
    out = set(states)
    stack = list(states)
    while stack:
        i = stack.pop()
        if i < len(tokens) and tokens[i][0] in _SKIPPABLE_RUN_KINDS and i + 1 not in out:
            out.add(i + 1)
            stack.append(i + 1)
    return frozenset(out)


def _advance(states: frozenset[int], tokens: list[tuple], ch: str | None) -> frozenset[int]:
    entered: set[int] = set()
    # A directory run that has read part of a name stays in it without
    # skipping: it may leave only through the ``/`` that ends a directory.
    inside_dir_run: set[int] = set()
    for i in states:
        if i >= len(tokens) or not _token_accepts(tokens[i], ch):
            continue
        kind = tokens[i][0]
        if kind == _DIR_RUN:
            inside_dir_run.add(i)
            if ch == "/":
                entered.add(i + 1)
        else:
            entered.add(i if kind in _RUN_KINDS else i + 1)
    return _closure(frozenset(entered), tokens) | inside_dir_run


def _tokens_match(
    tokens: list[tuple], path: str, budget: "_SearchBudget | None" = None
) -> bool:
    """Whether ``path`` matches the ``**`` pattern ``tokens`` exactly as its
    regex (:func:`_glob_regex`) does, in time linear in the path: the token
    automaton stepped one character at a time, never backtracking. The
    regex's own rules carry over: ``.*`` stops at a newline, and ``$`` also
    matches before a final one. Each character is charged to ``budget``,
    when one is given, at the size of the state it leaves."""
    end = len(tokens)
    states = _closure(frozenset({0}), tokens)
    for i, ch in enumerate(path):
        if budget is not None:
            budget.spend(1 + len(states))
        if ch == "\n":
            if i == len(path) - 1 and end in states:
                return True
            states = frozenset(j for j in states if j == end or tokens[j][0] not in _LINE_RUN_KINDS)
        states = _advance(states, tokens, ch)
        if not states:
            return False
    return end in states


GLOB_INTERSECT_PATTERN_BUDGET: int = 200_000
"""Search steps one strict glob may take in
:meth:`TrackedArtifactPolicy.strict_patterns_covering` before it counts as
covered. A step is one automaton state carried across one character (just
under a microsecond), so the cost is bounded whatever the patterns' alphabet.
The costliest ordinary decision measured takes about 65,000 steps (the
three-segment ``**/archive/*/*/*.md`` against a strict ``**/plans/*/*/*.md``);
a star-heavy entry runs out and is refused."""

GLOB_INTERSECT_CALL_BUDGET: int = 2_000_000
"""Search steps one untrack entry may take across all strict patterns. An
ordinary entry against 45 multi-segment strict globs (``**/old/*/*.json``
against ``**/svc<i>/*/*.json``) takes about 550,000."""

GLOB_INTERSECT_REQUEST_BUDGET: int = 4_000_000
"""Search steps one ``/policy/untrack`` request may take across all its
entries (:meth:`TrackedArtifactPolicy.strict_patterns_covering_each`): about
3.5 s, inside the CLI's 6 s timeout, so a request of costly entries is
refused with the typed reason rather than reported as an unavailable
coordinator."""

GLOB_INTERSECT_DIAGNOSTIC_BUDGET: int = 2_000_000
"""Search steps the spawn-time override diagnostic
(:meth:`TrackedArtifactPolicy.ignored_patterns_overridden_by_strict`) may take
across every ignored entry: it runs before the coordinator binds its port."""


class _BudgetExhausted(Exception):
    """A bounded glob search ran out of steps."""


class _SearchBudget:
    """Search steps left, drawn from ``parent`` too when one is given."""

    __slots__ = ("remaining", "parent")

    def __init__(self, steps: int, parent: "_SearchBudget | None" = None) -> None:
        self.remaining = steps
        self.parent = parent

    def spend(self, steps: int) -> None:
        self.remaining -= steps
        if self.remaining < 0:
            raise _BudgetExhausted
        if self.parent is not None:
            self.parent.spend(steps)


class _Glob(NamedTuple):
    """A pattern with what the strict-coverage check reads from it.
    ``pattern`` is the text searched and matched, the pattern as written or
    with its literals folded; ``source`` is the pattern as written, which the
    check reports."""

    pattern: str
    tokens: list[tuple]
    affixes: tuple[str, str]
    source: str

    @classmethod
    def of(cls, pattern: str, source: str | None = None) -> "_Glob":
        return cls._of(pattern, _glob_tokens(pattern), source)

    @classmethod
    def folded(cls, text: str, source: str) -> "_Glob":
        """The folded ``text`` of the pattern or entry ``source``, tokenized
        under :data:`_FOLDED_CLASS_MEMBER_LIMIT`."""
        return cls._of(text, _glob_tokens(text, _FOLDED_CLASS_MEMBER_LIMIT), source)

    @classmethod
    def _of(cls, pattern: str, tokens: list[tuple], source: str | None) -> "_Glob":
        return cls(pattern, tokens, _literal_affixes(tokens), pattern if source is None else source)


class _CoverageView(NamedTuple):
    """The strict globs an untrack entry is checked against, and the tracked
    globs a strict glob must share a path with."""

    strict: tuple[_Glob, ...]
    tracked: tuple[_Glob, ...]


class _CoverageSearch(NamedTuple):
    tracked: tuple[_Glob, ...]
    budget: _SearchBudget


def _coverage_glob(pattern: str, text_of: dict[str, str] | None) -> _Glob:
    """``pattern`` as the coverage search reads it: as written, or by its
    folded text when ``text_of`` maps it."""
    return _Glob.of(pattern) if text_of is None else _Glob.folded(text_of[pattern], pattern)


def _entry_glob(pattern: str, profile: FoldProfile = "none") -> _Glob:
    """An untrack entry as a glob. Paths are matched with a leading "./"
    stripped, so an entry spelled that way names the same paths; the entry is
    not tidied, so the search reads it as written. On a folding ``profile``
    it is folded (:func:`_fold_glob_literals`), as the strict and tracked
    patterns it is searched against are, and uncached, so a client cannot
    grow a cache."""
    entry = _strip_leading_dot_slash(pattern) or pattern
    return _Glob.of(entry) if profile == "none" else _Glob.folded(_fold_glob_literals(entry, profile), entry)


def _iter_covered(view: _CoverageView, entry: _Glob, budget: _SearchBudget) -> Iterator[str]:
    """The strict patterns of ``view``, as written, under which ``entry``
    matches a path in strict mode."""
    search = _CoverageSearch(view.tracked, budget)
    for strict in view.strict:
        if _entry_covers_strict(entry, strict, search):
            yield strict.source


def _entry_covers_strict(entry: _Glob, strict: _Glob, search: _CoverageSearch) -> bool:
    """Whether ``entry`` covers a path ``strict`` puts in strict mode; out of
    budget counts as covers."""
    # A path both match carries both literal prefixes and suffixes; if they do
    # not nest, the strict pattern is exactly not covered, at no cost.
    if not _affixes_nest([entry.affixes, strict.affixes]):
        return False
    try:
        if _is_literal_glob(strict.pattern):
            # Its language is the one path (tracked: the index keeps no other),
            # so matching it decides it exactly.
            return _matches_charged(entry, strict.pattern, search.budget)
        return _strict_glob_covered(entry, strict, search)
    except _BudgetExhausted:
        return True


def _strict_glob_covered(entry: _Glob, strict: _Glob, search: _CoverageSearch) -> bool:
    # Only a tracked pattern whose literal ends nest with the entry's and the
    # strict glob's can share a path with both; with none, the strict glob is
    # exactly not covered, at no search cost.
    tracked = [t for t in search.tracked if _affixes_nest([entry.affixes, strict.affixes, t.affixes])]
    if not tracked:
        return False
    # A budget per strict glob, so one costly pattern (or many cheap ones)
    # never decides the others: a shared budget marked every pattern after the
    # point it ran out as covering.
    budget = _SearchBudget(GLOB_INTERSECT_PATTERN_BUDGET, parent=search.budget)
    return _globs_intersect((entry.tokens, strict.tokens), budget) and any(
        _globs_intersect((entry.tokens, strict.tokens, t.tokens), budget) for t in tracked
    )


def _is_literal_glob(pattern: str) -> bool:
    """True when ``pattern`` matches exactly one path, itself."""
    return not any(c in pattern for c in "*?[")


def _literal_run(tokens: Iterable[tuple]) -> str:
    run: list[str] = []
    for token in tokens:
        if token[0] != _LIT:
            break
        run.append(token[1])
    return "".join(run)


def _literal_affixes(tokens: list[tuple]) -> tuple[str, str]:
    """The literal prefix and suffix every path matching ``tokens`` carries."""
    return _literal_run(tokens), _literal_run(reversed(tokens))[::-1]


def _affixes_nest(affixes: list[tuple[str, str]]) -> bool:
    """False when no path can carry every literal prefix and suffix: the
    prefixes must each start the longest one, the suffixes each end theirs.
    Exact as a necessary condition, so it rules a search out, never in."""
    longest_prefix = max((a[0] for a in affixes), key=len)
    longest_suffix = max((a[1] for a in affixes), key=len)
    return all(longest_prefix.startswith(a[0]) for a in affixes) and all(
        longest_suffix.endswith(a[1]) for a in affixes
    )


def _matches_charged(entry: _Glob, path: str, budget: _SearchBudget) -> bool:
    """Whether ``path`` matches ``entry`` (:func:`matches_any`), charged to
    ``budget``."""
    if "**" in entry.pattern:
        return _tokens_match(entry.tokens, path, budget)
    # fnmatch's regex holds each run in an atomic group, so it never
    # backtracks into an earlier run.
    budget.spend(1 + len(path))
    return fnmatch.fnmatchcase(path, entry.pattern)


def _globs_intersect(token_lists: Sequence[list[tuple]], budget: _SearchBudget) -> bool:
    """True when some non-empty path matches every pattern ``token_lists``
    spells (:func:`_glob_tokens`) under this module's matching rules
    (:func:`matches_any`).

    A product of the patterns' automata searched over an alphabet of every
    character the patterns name, ``/``, and one stand-in for every other
    character. Exact for ``*``, ``**`` and ``?``; a class wider than
    :data:`_CLASS_MEMBER_LIMIT` characters (:data:`_FOLDED_CLASS_MEMBER_LIMIT`
    in a folded pattern) is approximated so it accepts more, never less. Each
    transition is charged to ``budget`` at the size of the state it leaves;
    running out raises :class:`_BudgetExhausted`, which every caller counts as
    "intersects"."""
    # Most pairs an untrack check meets (``.log`` against ``.json``, ``svc3/``
    # against ``svc7/``) fail on their literal ends: settled without a search.
    if not _affixes_nest([_literal_affixes(t) for t in token_lists]):
        return False
    alphabet: set[str] = {"/"}
    for tokens in token_lists:
        for token in tokens:
            if token[0] == _LIT:
                alphabet.add(token[1])
            elif token[0] == _CLASS:
                alphabet.update(token[2])
    # Sorted: a set's order is hash-randomized per process, and the order
    # decides which states a bounded search reaches first, so the same entry
    # could be refused on one coordinator run and accepted on the next. None
    # stands for every character no pattern names.
    ordered: list[str | None] = [*sorted(alphabet), None]
    start = tuple(_closure(frozenset({0}), t) for t in token_lists)
    seen = {start}
    frontier = [start]
    while frontier:
        state = frontier.pop()
        step = 1 + sum(len(s) for s in state)
        for ch in ordered:
            budget.spend(step)
            nxt = tuple(_advance(s, t, ch) for s, t in zip(state, token_lists))
            if not all(nxt):
                continue
            if all(len(t) in s for s, t in zip(nxt, token_lists)):
                return True
            if nxt not in seen:
                seen.add(nxt)
                frontier.append(nxt)
    return False


def _normalize_relative(p: str, kind: NameKind = "file") -> str | None:
    """Normalize a relative name for matching. A file is tidied first
    (:func:`ccs.core.path_fold.tidy_path`: repeated ``/`` and ``.`` segments
    dropped, as the kernel reads them), so ``.//data/x.txt`` meets the globs
    ``data/x.txt`` meets. A key keeps its exact name. Returns None if the name
    is absolute, contains ``..`` components, or is empty."""
    return _strip_leading_dot_slash(tidy_path(p) if kind == "file" else p)


def _strip_leading_dot_slash(p: str) -> str | None:
    """Return the path with leading ``./`` stripped, or None if the path
    is absolute or contains ``..`` components (defense-in-depth even
    though the hook handler also normalizes upstream)."""
    if not p:
        return None
    # P1 ce-review fix (kieran-python + correctness convergence): use
    # removeprefix, NOT lstrip. lstrip strips a SET of characters {".", "/"}
    # so ".env" → "env", ".gitignore" → "gitignore", silently making dotfile
    # patterns in tracked.yaml unmatchable. removeprefix strips the literal
    # "./" prefix only (Python 3.9+).
    cleaned = p.removeprefix("./")
    if not cleaned:
        # Pure "." or "./"; not a file path.
        return None
    if p.startswith("/"):
        return None
    if ".." in Path(cleaned).parts:
        return None
    return cleaned


# ----------------------------------------------------------------------
# The readings a name is matched under
# ----------------------------------------------------------------------


class _FoldedName(NamedTuple):
    text: str
    profile: FoldingProfile


class _NameReadings(NamedTuple):
    """The readings of one name; a pattern any of them matches matches the
    name. ``requested``: tidied for a file, exact for a key. ``as_typed``: a
    file before tidying, when that differs, so a glob written with ``//`` or
    ``/./`` keeps matching a request typed the same way. ``on_disk``: as the
    disk stores it, on a folding disk, when the coordinator has it.
    ``folded``: the name folded, for the patterns folded the same way."""

    requested: str
    as_typed: str | None = None
    on_disk: str | None = None
    folded: _FoldedName | None = None


def _readings_of(name: str, context: PolicyMatchContext) -> _NameReadings | None:
    """The readings of ``name`` under ``context``, or None when it is not a
    relative name."""
    requested = _normalize_relative(name, context.kind)
    if requested is None:
        return None
    typed = _strip_leading_dot_slash(name) if context.kind == "file" else None
    as_typed = typed if typed != requested else None
    profile = _folding_profile_of(requested, context)
    if profile is None:
        return _NameReadings(requested, as_typed)
    folded = _FoldedName(policy_fold(requested, profile), profile)
    return _NameReadings(requested, as_typed, context.disk_spelling, folded)


def _folding_profile_of(name: str, context: PolicyMatchContext) -> FoldingProfile | None:
    """The profile a name's disk and folded readings apply under, or None when
    it is read as requested only: a key is an exact name, a disk that folds
    nothing keeps every spelling apart in policy as well, and a name over the
    fold limit is never folded (the coordinator refuses such a path, so only a
    Bash or Grep token gets here, matched as typed)."""
    if context.kind == "key" or context.profile == "none" or exceeds_fold_limit(name):
        return None
    return context.profile


def _literal_readings(path: str, profile: FoldProfile) -> _NameReadings:
    """A literal strict path's readings for the coverage search: as written,
    the way the search reads it, and folded where its characters stand."""
    if profile == "none":
        return _NameReadings(path)
    return _NameReadings(path, folded=_FoldedName(policy_fold_text(path, profile), profile))


class _FoldedPatterns(NamedTuple):
    """A policy's patterns with their literals folded for one profile:
    ``text_of`` maps each pattern as written to its folded text, and
    ``compiled`` holds the matchers of the folded ``**`` patterns."""

    text_of: dict[str, str]
    compiled: dict[str, Callable[[str], bool]]


def _fold_patterns(patterns: Iterable[str], profile: FoldingProfile) -> _FoldedPatterns:
    text_of = {pattern: _fold_glob_literals(pattern, profile) for pattern in patterns}
    compiled = {}
    for folded in text_of.values():
        matcher = _compile_glob_pattern(folded)
        if matcher is not None:
            compiled[folded] = matcher
    return _FoldedPatterns(text_of, compiled)


def _fold_glob_literals(pattern: str, profile: FoldingProfile) -> str:
    """``pattern`` with each run of literal characters folded where it stands
    and, in a pattern without ``**``, each ``[...]`` class folded
    (:func:`_fold_class`); ``*`` and ``?`` stay as written (with ``**``,
    ``[`` is a literal). No fold produces ``* ? [ ] ! / -``, so the folded
    pattern parses into the same wildcards and classes, but for a class that
    becomes ``?``, and the same matcher reads it. Not tidied: tidying the
    lone ``.`` in ``*.*`` would change what the pattern matches."""
    has_classes = "**" not in pattern
    parts: list[str] = []
    literal_start = i = 0
    while i < len(pattern):
        end = _wildcard_end(pattern, i, has_classes)
        if end is None:
            i += 1
            continue
        wildcard = pattern[i:end]
        folded = _fold_class(wildcard, profile) if wildcard.startswith("[") else wildcard
        parts += [policy_fold_text(pattern[literal_start:i], profile), folded]
        literal_start = i = end
    parts.append(policy_fold_text(pattern[literal_start:], profile))
    return "".join(parts)


def _fold_class(text: str, profile: FoldingProfile) -> str:
    """The class ``text`` (``[...]``) as the folded name meets it: it accepts
    a folded character exactly when the class as written accepts a spelling
    that folds to it, so every spelling of a file gets the answer one of them
    gets. Copied as written when that already holds, and, as a stated limit,
    when the class is too wide to enumerate or holds a reversed range, which
    fnmatch can read otherwise than its members say. A member that folds to
    several code points adds nothing: a class meets one character."""
    negated, members, has_reversed_range = _read_class(text[1:-1])
    if members is None or has_reversed_range:
        return text
    folded = _members_only_they_spell(members, profile) if negated else _members_and_folds(members, profile)
    if folded == members:
        return text
    if not folded:
        # Only a negated class shrinks. One that refuses no folded character
        # is fnmatch's '?', which accepts any one, '/' included, as it does.
        return "?"
    return _class_text(folded, negated)


def _members_and_folds(members: frozenset[str], profile: FoldingProfile) -> frozenset[str]:
    """A positive class's members with the one-code-point fold of each."""
    folds = (fold_code_point(member, profile) for member in members)
    return members | {fold for fold in folds if fold is not None}


def _members_only_they_spell(members: frozenset[str], profile: FoldingProfile) -> frozenset[str]:
    """The members of a negated class the folded name must still not carry:
    those no code point outside the class folds to. A folded name holds only
    folded characters, so a member some outside spelling folds to stands for
    a file the class as written accepts under that spelling."""
    return frozenset(member for member in members if code_points_folding_to(member, profile) <= members)


def _class_text(members: frozenset[str], negated: bool) -> str:
    """The one spelling both coordinators write for a class of ``members``:
    no ranges, ``]`` first and ``-`` last, where neither closes the class nor
    makes a range, and every other member once, in code point order. In a
    positive class a leading ``!`` would negate it, so ``!`` moves after every
    other member, before any ``-``; no fold makes ``!``, so a class the fold
    changed always has another member to lead with."""
    middle = sorted(members - {"]", "-"})
    if not negated and "]" not in members and middle[:1] == ["!"]:
        middle = [*middle[1:], "!"]
    head = "]" if "]" in members else ""
    tail = "-" if "-" in members else ""
    return f"[{'!' if negated else ''}{head}{''.join(middle)}{tail}]"


def _wildcard_end(pattern: str, at: int, has_classes: bool) -> int | None:
    """Where the wildcard or class starting at ``at`` ends, or None when the
    character there is a literal."""
    if pattern[at] in "*?":
        return at + 1
    if pattern[at] == "[" and has_classes:
        close = _class_close(pattern, at + 1)
        return None if close < 0 else close + 1
    return None


# ----------------------------------------------------------------------
# Patterns whose literal segments pass through a link
# ----------------------------------------------------------------------


class _LinkTarget(NamedTuple):
    """Where a link inside the workspace leads: ``path``, its target relative
    to the root, or None when the target is outside the workspace;
    ``resolves`` is False for a dangling or looping link."""

    path: str | None
    resolves: bool = True


#: Resolvers in the order the hook client tries them: links followed with the
#: typed case kept, then the disk's own spelling for a path the first leaves
#: outside the root.
_LINK_RESOLVERS: tuple[Callable[[str], str], ...] = (resolve_links, native_spelling)


def _literal_segments(pattern: str) -> list[str]:
    """The literal segments of ``pattern`` a link can sit on: its literal
    directories, and its last segment as well when the whole pattern is
    literal, since that segment then names one entry, which can be a link to
    a file."""
    segments = _literal_run(_glob_tokens(pattern)).split("/")
    named = segments if _is_literal_glob(pattern) else segments[:-1]
    return [segment for segment in named if segment not in ("", ".")]


def _first_linked_segment(root: Path, segments: Sequence[str]) -> str | None:
    for depth in range(1, len(segments) + 1):
        prefix = "/".join(segments[:depth])
        entry = _lstat_if_readable(root / prefix)
        if entry is not None and stat.S_ISLNK(entry.st_mode):
            return prefix
        # Past a missing entry or a file, no link further down is on any path.
        if entry is None or not stat.S_ISDIR(entry.st_mode):
            return None
    return None


def _lstat_if_readable(path: Path) -> os.stat_result | None:
    """``lstat`` of ``path``, or None when it cannot be read. The link check
    only informs, so a name the disk refuses (too long, under an unreadable
    directory, holding a NUL from a hand-edited policy file) must not stop the
    coordinator starting or a policy reloading."""
    try:
        return os.lstat(path)
    except (OSError, ValueError):
        return None


def _link_target_of(root: Path, link: str) -> _LinkTarget:
    """The workspace path the hook client sends for ``link``: its target
    relative to the root, none when the target is outside the workspace (the
    client then sends nothing), or unresolved for a dangling or looping
    link."""
    for resolve in _LINK_RESOLVERS:
        try:
            target = os.path.relpath(resolve(str(root / link)), resolve(str(root)))
        except OSError:
            return _LinkTarget(None, resolves=False)
        if target != os.pardir and not target.startswith(os.pardir + os.sep) and not os.path.isabs(target):
            return _LinkTarget("" if target == os.curdir else target)
    return _LinkTarget(None)


def _quoted(text: str) -> str:
    """``text`` in double quotes for a log line: JSON's quoting, then each
    character :meth:`str.isprintable` rejects written as ``repr`` writes it,
    without the quotes, as the console scripts print a coordinator answer.
    JSON escapes only the C0 controls, so without this a line break, a
    terminal control, a bidi control or a lone surrogate in an entry would
    split, drive or reorder the line, or fail the handler writing it.
    Printable text, non-ASCII letters included, stays as written."""
    return _printable(json.dumps(text, ensure_ascii=False))


def _printable(text: str) -> str:
    if text.isprintable():
        return text
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in text)


def _linked_pattern_message(subject: str, link: str, target: _LinkTarget) -> str:
    """The log line for a pattern (``subject``) that passes through ``link``,
    by where its target lies."""
    head = f"{subject} goes through the link {quoted_excerpt(link)}"
    if not target.resolves:
        return (
            f"{head} inside the workspace, which does not resolve. The hook client sends nothing for a "
            "Read, Edit or Write through it until its target exists, then follows it to the target's "
            "path, which this entry does not match; name the target to cover them."
        )
    if target.path is None:
        return (
            f"{head}, whose target is outside the workspace. A Read, Edit or Write through it is not "
            "coordinated at all: the hook client sends nothing for a path outside the workspace, so no "
            "rewrite of this entry covers them."
        )
    return (
        f"{head} inside the workspace. The hook client follows the link, so a Read, Edit or Write "
        f"through it reaches the coordinator under the path of its target {quoted_excerpt(target.path)}, "
        "which this entry does not match; name the target to cover them."
    )


def matches_any(
    path: str,
    patterns: Iterable[str],
    compiled: dict[str, Callable[[str], bool]] | None = None,
) -> bool:
    """Glob-match path against a list of patterns. A pattern without ``**``
    matches as ``fnmatch.fnmatchcase`` does. In one with ``**``, a ``**/``
    that starts a segment and has more pattern after it matches zero or more
    whole directories, any other ``**`` matches any run of characters, ``*``
    a run within one segment, and ``?`` one character but ``/``.

    PERF-2 / finding #16: ``compiled`` is an optional pre-compiled pattern
    cache (keyed by pattern string). When provided, ``**`` patterns skip the
    string-build loop and use the cached matcher directly."""
    posix_path = path.replace("\\", "/")
    for pattern in patterns:
        if _glob_match(posix_path, pattern, compiled):
            return True
    return False


def _glob_match(
    path: str,
    pattern: str,
    compiled: dict[str, Callable[[str], bool]] | None = None,
) -> bool:
    """Match a posix-style path against a glob pattern supporting ``**``.

    PERF-2 / finding #16: when ``compiled`` is provided, ``**`` patterns use
    the pre-compiled matcher directly, skipping the string-build loop."""
    # Without ``**``, fnmatch decides, and its ``*`` and ``?`` also match
    # ``/``. With it, the pattern's tokens decide (:func:`_double_star_tokens`).
    if "**" not in pattern:
        return fnmatch.fnmatchcase(path, pattern)
    # Fast path: use the pre-compiled pattern if available.
    if compiled is not None and pattern in compiled:
        return compiled[pattern](path)
    # Slow path (called without a cache, e.g. from tests): build on the fly.
    matcher = _compile_glob_pattern(pattern)
    return matcher is not None and matcher(path)


# Everything yaml.safe_load raises for a policy file it cannot build, measured
# over the core tags and malformed values with PyYAML 6.0: YAMLError for the
# syntax; from the safe constructors, ValueError (``!!int x``, an impossible
# date such as 2026-13-45), LookupError (an empty ``!!int`` or ``!!float``
# raises IndexError, ``!!bool x`` raises KeyError), AttributeError
# (``!!timestamp x``) and ArithmeticError (the float constructor's
# OverflowError); and RecursionError for deep nesting, which load_policy_yaml
# keeps from being reached. Each means the file loads as no entries; the
# loader and the policy writer share the tuple.
POLICY_LOAD_ERRORS: tuple[type[Exception], ...] = (
    yaml.YAMLError, ValueError, LookupError, AttributeError, ArithmeticError, RecursionError,
)

# How deep a policy file's collections may nest. A policy file is a flat list.
# PyYAML's composer recurses once per level, so a deeper file ran it into the
# interpreter's recursion limit, and any collection the cycle collector ran
# there failed the finalizers it called (#696).
MAX_POLICY_NESTING = 64

#: The largest policy file, in bytes, the loader reads and the policy writers
#: write. A larger file loads as no entries, and the writers refuse it.
MAX_POLICY_YAML_BYTES = 64 * 1024

#: The most characters a policy file's scalars may hold in all, each alias
#: counted as the text it stands for. A file within the size cap passes this
#: only through aliases, since no other YAML form yields more characters than
#: the bytes it is written in.
MAX_POLICY_TEXT_CHARS = 64 * 1024

#: How many characters of a rejected entry are recorded and logged; a longer
#: entry is recorded as its head and its full length.
POLICY_EXCERPT_CHARS = 200

#: How many characters of the parser's problem text a warning or a refusal
#: quotes; longer than any problem the policy pre-scan raises itself.
POLICY_PROBLEM_CHARS = 300

#: How many rejected entries of one policy file are logged one by one per
#: load; the rest are counted in one line.
MAX_ENTRY_WARNINGS = 10


def policy_bytes_too_large(text: str) -> bool:
    """Whether ``text``, written as UTF-8, is past the policy size cap: the
    same ``>`` the capped read applies, so a file of exactly the cap reads and
    writes everywhere."""
    return len(text.encode("utf-8")) > MAX_POLICY_YAML_BYTES


def _excerpt_list(patterns: Sequence[str]) -> str:
    named = ", ".join(quoted_excerpt(pattern) for pattern in patterns[:MAX_ENTRY_WARNINGS])
    rest = len(patterns) - MAX_ENTRY_WARNINGS
    return f"{named} and {rest} more" if rest > 0 else named


def policy_excerpt(text: str) -> str:
    """``text`` as a rejected entry records it: whole when it is at most
    POLICY_EXCERPT_CHARS characters, else its head and its full length. The
    head is cut before anything is built from it."""
    if len(text) <= POLICY_EXCERPT_CHARS:
        return text
    return f"{text[:POLICY_EXCERPT_CHARS]}... ({len(text)} characters in all)"


def quoted_excerpt(text: str) -> str:
    """``text`` as a log line quotes it: :func:`_quoted` of at most
    POLICY_EXCERPT_CHARS characters, then its full length when it was cut."""
    if len(text) <= POLICY_EXCERPT_CHARS:
        return _quoted(text)
    return f"{_quoted(text[:POLICY_EXCERPT_CHARS])}... ({len(text)} characters in all)"


def policy_yaml_problem(exc: Exception) -> str:
    """Where and why a policy body did not load, as a warning or a refusal
    says it: `` near line L, column C: <problem>``, or ``: <problem>`` when
    the error has no mark. The problem is the parser's own, which quotes file
    content with ``repr``, or a safe constructor's first line after its type
    name; it is cut to POLICY_PROBLEM_CHARS characters, and anything not
    printable is escaped."""
    mark = getattr(exc, "problem_mark", None)
    where = f" near line {mark.line + 1}, column {mark.column + 1}" if mark is not None else ""
    return f"{where}: {_bounded_problem(exc)}"


def _bounded_problem(exc: Exception) -> str:
    problem = getattr(exc, "problem", None)
    if problem is None:
        first_line = (str(exc).splitlines() or [""])[0]
        # A safe constructor's own error (KeyError 'x' for ``!!bool x``) reads
        # as nothing without its type.
        problem = first_line if isinstance(exc, yaml.YAMLError) else f"{type(exc).__name__}: {first_line}"
    if len(problem) > POLICY_PROBLEM_CHARS:
        problem = f"{problem[:POLICY_PROBLEM_CHARS]}..."
    return _printable(problem)


def load_policy_yaml(data: str | bytes) -> object:
    """``yaml.safe_load`` for a policy body, but a body nested deeper than
    MAX_POLICY_NESTING, one that aliases a list or mapping, one that declares
    a tag handle with a %TAG directive, or one whose scalars hold more than
    MAX_POLICY_TEXT_CHARS characters with each alias written out raises
    YAMLError before the composer starts. PyYAML's parser
    does not recurse, so counting its events is safe at any depth. An alias of
    a collection is refused because it can build a value nested deeper than
    the events show (a chain of lists each holding the one before, or a list
    holding itself); without one, the value is a tree no deeper than the
    events. An alias of a string still loads, and counts as the text it
    stands for."""
    _scan_policy_events(data)
    return yaml.safe_load(data)


def policy_scan_problem(data: str | bytes) -> str | None:
    """Where and why the pre-scan in :func:`load_policy_yaml` refuses
    ``data``, as :func:`policy_yaml_problem` words it, or None when the scan
    admits it or the parser stops first."""
    try:
        _scan_policy_events(data)
    except PolicyScanRefusal as exc:
        return policy_yaml_problem(exc)
    except yaml.YAMLError:
        return None
    return None


class PolicyScanRefusal(yaml.MarkedYAMLError):
    """A policy body the pre-scan refuses before the composer starts: it
    parses, but holds what a policy file may not."""


def _scan_policy_events(data: str | bytes) -> None:
    loader = yaml.SafeLoader(data)
    try:
        scan = _PolicyEventScan()
        while loader.check_event():
            scan.see(loader.get_event())
    finally:
        loader.dispose()


@dataclass
class _PolicyEventScan:
    depth: int = 0
    text_chars: int = 0
    collection_anchors: set[str] = field(default_factory=set)
    anchored_chars: dict[str, int] = field(default_factory=dict)

    def see(self, event: yaml.Event) -> None:
        if isinstance(event, yaml.CollectionStartEvent):
            self._open(event)
        elif isinstance(event, yaml.CollectionEndEvent):
            self.depth -= 1
        elif isinstance(event, yaml.ScalarEvent):
            self._count(len(event.value), event)
            if event.anchor is not None:
                self.anchored_chars[event.anchor] = len(event.value)
        elif isinstance(event, yaml.AliasEvent):
            if event.anchor in self.collection_anchors:
                raise _scan_refusal(f"*{policy_excerpt(event.anchor)} aliases a list or mapping", event)
            self._count(self.anchored_chars.get(event.anchor, 0), event)
        elif isinstance(event, yaml.DocumentStartEvent) and event.tags:
            # A declared handle stands for its prefix in every tag written
            # with it, so the default handles alone keep a node's tag within a
            # fixed multiple of the text that wrote it.
            raise _scan_refusal("a %TAG directive is not allowed in a policy file", event)

    def _open(self, event: yaml.CollectionStartEvent) -> None:
        self.depth += 1
        if self.depth > MAX_POLICY_NESTING:
            raise _scan_refusal(f"collections nest deeper than {MAX_POLICY_NESTING} levels", event)
        if event.anchor is not None:
            self.collection_anchors.add(event.anchor)

    def _count(self, chars: int, event: yaml.Event) -> None:
        self.text_chars += chars
        if self.text_chars > MAX_POLICY_TEXT_CHARS:
            raise _scan_refusal(
                f"the text it holds, aliases written out, is longer than {MAX_POLICY_TEXT_CHARS} characters",
                event,
            )


def _scan_refusal(problem: str, event: yaml.Event) -> PolicyScanRefusal:
    return PolicyScanRefusal(problem=problem, problem_mark=event.start_mark)


def policy_file_name(yaml_path: Path) -> str:
    """How a refusal and a rejected entry name a policy file:
    ``.coherence/tracked.yaml``, as the Node coordinator names it."""
    return f"{yaml_path.parent.name}/{yaml_path.name}"


def _read_policy_file(yaml_path: Path, rejected: list[tuple[str, str]]) -> bytes | None:
    """The policy file's bytes, or None when it loads as no entries: silently
    when it is absent or not a regular file, and recorded in ``rejected`` when
    it is a symlink, larger than MAX_POLICY_YAML_BYTES or cannot be read.

    Never read through a link (#498). A start refuses one, so a link met here
    was put there while the coordinator ran (a checkout, say), and a reload
    must not load the entries of the file it names."""
    result = read_regular_file(yaml_path, max_bytes=MAX_POLICY_YAML_BYTES)
    if result.status is ReadStatus.READ:
        return result.data
    name = policy_file_name(yaml_path)
    if result.status is ReadStatus.LINK:
        logger.warning("%s is a symlink; it loads as no entries", str(yaml_path))
        rejected.append((name, "a symlink, so the file loads as no entries"))
    elif result.status is ReadStatus.TOO_LARGE:
        logger.warning("%s is larger than %d bytes; it loads as no entries", str(yaml_path), MAX_POLICY_YAML_BYTES)
        rejected.append((name, f"larger than {MAX_POLICY_YAML_BYTES} bytes, so the file loads as no entries"))
    elif result.status is ReadStatus.UNREADABLE:
        logger.warning("could not read %s; falling back to defaults: %s", str(yaml_path), str(result.error))
        rejected.append((name, "could not be read, so the file loads as no entries"))
    return None


def _load_yaml_patterns(
    yaml_path: Path, rejected: list[tuple[str, str]]
) -> list[str]:
    """Read a YAML file containing a list of pattern strings. Apply the
    path-traversal guard. Returns the surviving patterns; mutates the
    ``rejected`` list with (pattern, reason) for each rejection.

    Missing file, or not a regular file → empty list (not an error).
    Malformed YAML → empty list + WARNING (do not crash hooks).
    Non-list top-level → empty list + WARNING.
    Symlink → empty list + WARNING, its target unread (#498).
    Larger than MAX_POLICY_YAML_BYTES → empty list + WARNING, the file
    unread past the cap.

    A file that exists but loads as no entries is also recorded in
    ``rejected``, named by its ``.coherence/`` path, so ``/status`` reports a
    non-zero ``rejected_pattern_count``: a detached coordinator sends the
    WARNING to /dev/null, and a strict path whose tracked entry was lost
    with the file otherwise looked configured (#284).
    """
    data = _read_policy_file(yaml_path, rejected)
    if data is None:
        return []

    name = policy_file_name(yaml_path)
    try:
        # Bytes, not text: PyYAML decodes them as UTF-8 (UTF-16 by BOM) whatever
        # the locale, as the writer encodes, and undecodable bytes are a YAML
        # error here instead of an exception out of every hook.
        raw = load_policy_yaml(data)
    except POLICY_LOAD_ERRORS as exc:
        logger.warning(
            "malformed YAML at %s; falling back to defaults. The parser stopped%s",
            str(yaml_path), policy_yaml_problem(exc),
        )
        rejected.append((name, "not valid YAML, so the file loads as no entries"))
        return []

    if raw is None:
        return []
    if not isinstance(raw, list):
        type_name = type(raw).__name__
        logger.warning("%s top-level must be a list of patterns; got %s. Ignoring.", str(yaml_path), type_name)
        rejected.append((name, f"top level is {type_name}, not a list, so the file loads as no entries"))
        return []
    return _surviving_patterns(raw, yaml_path, rejected)


class _Rejection(NamedTuple):
    recorded: str
    reason: str
    shown: str


def _surviving_patterns(items: list[object], yaml_path: Path, rejected: list[tuple[str, str]]) -> list[str]:
    """The entries of ``items`` that are strings passing the path guard, in
    file order. Every other entry is recorded in ``rejected``; the first
    MAX_ENTRY_WARNINGS are logged one by one and the rest in one count, so a
    load logs a fixed number of lines per file."""
    surviving: list[str] = []
    refused = 0
    for item in items:
        rejection = _rejection_of(item)
        if rejection is None:
            surviving.append(cast(str, item))
            continue
        rejected.append((rejection.recorded, rejection.reason))
        refused += 1
        if refused <= MAX_ENTRY_WARNINGS:
            logger.warning("rejecting pattern in %s (%s): %s", str(yaml_path), rejection.reason, rejection.shown)
    if refused > MAX_ENTRY_WARNINGS:
        logger.warning(
            "rejecting %d more patterns in %s; /status counts every rejected pattern",
            refused - MAX_ENTRY_WARNINGS, str(yaml_path),
        )
    return surviving


def _rejection_of(item: object) -> _Rejection | None:
    """None for an entry the policy keeps. A non-string entry is described by
    its type name and never converted, so no value can stop a load; a string
    the path guard refuses is recorded as a bounded excerpt."""
    if not isinstance(item, str):
        type_name = type(item).__name__
        label = f"<{type_name}>"
        return _Rejection(label, f"non-string pattern ({type_name})", label)
    reason = _validate_pattern(item)
    if reason is None:
        return None
    return _Rejection(policy_excerpt(item), reason, quoted_excerpt(item))


def _validate_pattern(pattern: str) -> str | None:
    """Path-traversal guard. Returns None if pattern is acceptable, else
    a short reason string."""
    if not pattern:
        return "empty pattern"
    if pattern.startswith("/"):
        return "absolute path"
    # Split on both unix and windows separators to be safe; we only support
    # unix-style patterns in v0.1 but reject windows-style traversal too.
    parts = pattern.replace("\\", "/").split("/")
    if ".." in parts:
        return "contains '..' (path traversal)"
    return None
