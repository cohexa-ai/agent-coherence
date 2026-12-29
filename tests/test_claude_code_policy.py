# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for TrackedArtifactPolicy (plan Unit 3).

Covers:
- Default-pattern matching across language ecosystems (cross-repo benchmark
  precursor — Unit 8 will do the 1000-path version against real samples)
- opt-in via tracked.yaml, opt-out via ignored.yaml
- Path-traversal guard rejecting absolute paths and `..` components
- Malformed YAML / unreadable files degrade gracefully
"""

from __future__ import annotations

import logging
import os
import threading
from pathlib import Path

import pytest
import yaml

from ccs.adapters.claude_code.policy import (
    DEFAULT_TRACKED_PATTERNS,
    MAX_ENTRY_WARNINGS,
    MAX_POLICY_TEXT_CHARS,
    MAX_POLICY_YAML_BYTES,
    POLICY_EXCERPT_CHARS,
    POLICY_PROBLEM_CHARS,
    TrackedArtifactPolicy,
    load_policy_yaml,
    policy_bytes_too_large,
    policy_excerpt,
    policy_yaml_problem,
    quoted_excerpt,
)
from tests.coherence_link_helpers import plant_link, release_fifo


@pytest.fixture
def root(tmp_path: Path) -> Path:
    (tmp_path / ".coherence").mkdir()
    return tmp_path


# --------------------------------------------------------------------
# Default-pattern behavior
# --------------------------------------------------------------------


@pytest.mark.parametrize(
    "path,expected_tracked",
    [
        # Defaults that SHOULD match
        ("CLAUDE.md", True),
        ("AGENTS.md", True),
        ("docs/specs/foo.md", True),
        ("docs/specs/deep/nested/spec.md", True),
        ("docs/plans/2026-05-13-001-feat.md", True),
        ("docs/brainstorms/idea.md", True),
        ("plan.md", True),
        ("spec.md", True),
        ("task.md", True),
        ("subdir/plan.md", True),
        ("a/b/plan.md", True),
        ("a/b/c/spec.md", True),
        # A name that only ends in a conventional filename is not that file
        ("myplan.md", False),
        ("implementation_plan.md", False),
        ("a/myplan.md", False),
        ("mytask.md", False),
        ("docs/myspec.md", False),
        # Cross-language ecosystem files that MUST NOT match defaults
        ("README.md", False),
        ("src/main.py", False),
        ("package.json", False),
        ("node_modules/some-pkg/plan.md", True),  # plan.md at any depth — tracked by design
        ("Cargo.toml", False),
        ("src/lib.rs", False),
        ("models/user.py", False),
        ("requirements.txt", False),
        ("Dockerfile", False),
        ("CONTRIBUTING.md", False),
        (".github/workflows/ci.yml", False),
        ("docs/api/v1.md", False),  # docs/api/ is not in defaults
        ("docs/getting-started.md", False),  # docs/ root not in defaults
        ("scripts/build.sh", False),
        ("tests/test_foo.py", False),
    ],
)
def test_defaults(root: Path, path: str, expected_tracked: bool) -> None:
    policy = TrackedArtifactPolicy.load(root)
    assert policy.is_tracked(path) is expected_tracked, (
        f"path {path!r}: expected tracked={expected_tracked}, "
        f"got {policy.is_tracked(path)} (patterns: {DEFAULT_TRACKED_PATTERNS})"
    )


# --------------------------------------------------------------------
# tracked.yaml opt-in
# --------------------------------------------------------------------


def test_opt_in_via_tracked_yaml(root: Path) -> None:
    (root / ".coherence" / "tracked.yaml").write_text(
        "- src/important/*.py\n- runbook.md\n"
    )
    policy = TrackedArtifactPolicy.load(root)
    assert policy.is_tracked("src/important/foo.py")
    assert policy.is_tracked("runbook.md")
    # Defaults still apply
    assert policy.is_tracked("CLAUDE.md")
    # Unrelated paths still untracked
    assert not policy.is_tracked("src/main.py")


# --------------------------------------------------------------------
# ignored.yaml opt-out
# --------------------------------------------------------------------


def test_opt_out_via_ignored_yaml(root: Path) -> None:
    (root / ".coherence" / "ignored.yaml").write_text("- docs/brainstorms/**/*.md\n")
    policy = TrackedArtifactPolicy.load(root)
    # Default match suppressed by ignore
    assert not policy.is_tracked("docs/brainstorms/draft.md")
    # Other defaults unaffected
    assert policy.is_tracked("CLAUDE.md")
    assert policy.is_tracked("docs/specs/foo.md")


def test_ignore_wins_over_tracked(root: Path) -> None:
    """Ignore patterns override opt-in patterns (defensive default)."""
    (root / ".coherence" / "tracked.yaml").write_text("- src/special/*.py\n")
    (root / ".coherence" / "ignored.yaml").write_text("- src/special/*.py\n")
    policy = TrackedArtifactPolicy.load(root)
    assert not policy.is_tracked("src/special/foo.py")


# --------------------------------------------------------------------
# Dotfile paths — regression coverage for ce-review P1 finding #1
# --------------------------------------------------------------------
#
# Before the fix at policy.py:136, _normalize_relative used p.lstrip("./")
# which strips a SET of characters {".", "/"}, silently mangling dotfile
# paths (.env → env, .gitignore → gitignore). A user-added dotfile pattern
# in tracked.yaml stored as ".env" but normalized to "env" on is_tracked()
# check, making it unmatchable. The fix uses removeprefix("./") which only
# strips the literal "./" prefix.
#
# These parametrize entries would have caught the bug had they existed.


@pytest.mark.parametrize("dotfile_path", [
    ".env",
    ".gitignore",
    ".hidden/plan.md",
    ".coherence/state.db",
    "subdir/.env",
])
def test_dotfile_paths_track_correctly_when_added(root: Path, dotfile_path: str) -> None:
    """A user-added dotfile pattern in tracked.yaml must match the same
    dotfile path on is_tracked() — verifies the removeprefix fix on
    _normalize_relative."""
    (root / ".coherence" / "tracked.yaml").write_text(f"- {dotfile_path}\n")
    policy = TrackedArtifactPolicy.load(root)
    assert policy.is_tracked(dotfile_path), (
        f"dotfile {dotfile_path!r} added to tracked.yaml but is_tracked() returns False "
        f"— check _normalize_relative's prefix-stripping (must NOT use lstrip)"
    )


# --------------------------------------------------------------------
# Path-traversal guard (security-lens review)
# --------------------------------------------------------------------


def test_traversal_pattern_rejected(root: Path) -> None:
    """tracked.yaml with `../../.env` or `/etc/passwd` patterns must be
    rejected by the loader and not applied."""
    (root / ".coherence" / "tracked.yaml").write_text(
        "- '../../.env'\n- '/etc/passwd'\n- 'CLAUDE.md'\n"
    )
    policy = TrackedArtifactPolicy.load(root)
    # The good pattern in the same file still applies
    assert policy.is_tracked("CLAUDE.md")
    # The malicious patterns were rejected and recorded
    rejections = {p for p, _ in policy.rejected()}
    assert "../../.env" in rejections
    assert "/etc/passwd" in rejections
    # And they don't sneak through is_tracked() either
    assert not policy.is_tracked("../../.env")
    assert not policy.is_tracked("/etc/passwd")


def test_absolute_path_never_tracked(root: Path) -> None:
    """A path beginning with `/` is never tracked, even if some pattern
    would match its tail. is_tracked operates on parent-repo-relative paths."""
    policy = TrackedArtifactPolicy.load(root)
    assert not policy.is_tracked("/etc/CLAUDE.md")
    assert not policy.is_tracked("/Users/x/repo/plan.md")


def test_traversal_in_query_path_never_tracked(root: Path) -> None:
    """A query path containing `..` is never tracked, regardless of patterns."""
    policy = TrackedArtifactPolicy.load(root)
    assert not policy.is_tracked("../escapee/CLAUDE.md")
    assert not policy.is_tracked("docs/../../secret/CLAUDE.md")


# --------------------------------------------------------------------
# YAML degradation
# --------------------------------------------------------------------


def test_missing_yaml_files_use_defaults(root: Path) -> None:
    # No tracked.yaml, no ignored.yaml — just defaults.
    policy = TrackedArtifactPolicy.load(root)
    assert policy.is_tracked("CLAUDE.md")
    assert policy.user_added_patterns == ()
    assert policy.ignored_patterns == ()


def test_malformed_yaml_warns_and_uses_defaults(root: Path, caplog: pytest.LogCaptureFixture) -> None:
    (root / ".coherence" / "tracked.yaml").write_text("- valid\n- ['unterminated\n")
    policy = TrackedArtifactPolicy.load(root)
    assert "malformed YAML" in caplog.text or "could not read" in caplog.text
    # Defaults still apply
    assert policy.is_tracked("CLAUDE.md")
    # No user-added patterns from the malformed file
    assert policy.user_added_patterns == ()


def test_non_list_top_level_rejected(root: Path, caplog: pytest.LogCaptureFixture) -> None:
    (root / ".coherence" / "tracked.yaml").write_text("just-a-string\n")
    policy = TrackedArtifactPolicy.load(root)
    assert "must be a list of patterns" in caplog.text
    assert policy.user_added_patterns == ()


@pytest.mark.parametrize(
    ("file_name", "content", "says"),
    [
        ("tracked.yaml", "- runbook.md\n- *.md\n", "not valid YAML"),
        ("ignored.yaml", "- runbook.md\n- *.md\n", "not valid YAML"),
        ("strict_mode.yaml", "- data/**\n- *.md\n", "not valid YAML"),
        ("tracked.yaml", "just-a-string\n", "not a list"),
        ("tracked.yaml", b"- caf\xe9.md\n", "not valid YAML"),
        ("tracked.yaml", "- runbook.md\n- 2026-13-45\n", "not valid YAML"),
        ("tracked.yaml", "- runbook.md\n- !!bool x\n", "not valid YAML"),
        ("strict_mode.yaml", "- data/**\n- !!timestamp x\n", "not valid YAML"),
        ("ignored.yaml", "- runbook.md\n- !!int\n", "not valid YAML"),
        ("tracked.yaml", "[" * 65 + "]" * 65 + "\n", "not valid YAML"),
    ],
)
def test_a_policy_file_that_loads_as_no_entries_is_counted_as_rejected(
    root: Path, file_name: str, content: str | bytes, says: str
) -> None:
    """#284: a policy file that loads as no entries is reported as one rejected
    entry naming the file, so /status shows a non-zero rejected_pattern_count.
    Before, the only signal was a WARNING a detached coordinator sends to
    /dev/null, and /status read as a healthy workspace with no user patterns.
    Read as UTF-8 whatever the locale: bytes that are not UTF-8, an impossible
    date, a core tag on a value it cannot take and deep nesting are a file
    that does not load, not an exception out of the loader."""
    target = root / ".coherence" / file_name
    if isinstance(content, bytes):
        target.write_bytes(content)
    else:
        target.write_text(content)
    policy = TrackedArtifactPolicy.load(root)
    assert policy.summary()["rejected_pattern_count"] == 1
    [(pattern, reason)] = policy.rejected()
    assert pattern == f".coherence/{file_name}"
    assert says in reason and "loads as no entries" in reason


def test_a_deeply_nested_policy_file_is_refused_before_the_parser_recurses(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """#696: a policy file nested deeper than 64 levels is refused by counting
    the parser's events, which does not recurse, before PyYAML's recursive
    composer runs. Running the composer into the interpreter's recursion limit
    left a garbage collection there free to fail the finalizers it called."""
    (root / ".coherence" / "tracked.yaml").write_text("[" * 2000 + "]" * 2000 + "\n")
    policy = TrackedArtifactPolicy.load(root)
    assert policy.summary()["rejected_pattern_count"] == 1
    assert "collections nest deeper than 64 levels" in caplog.text
    assert "recursion" not in caplog.text


def test_a_policy_file_that_aliases_a_list_is_refused_before_it_builds_deep_nesting(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """An alias of a list or mapping can build a value nested far deeper than
    the file's own nesting, a chain of lists each holding the one before, or a
    list holding itself, with no deep nesting for the cap to count. Such a file
    is refused the same way, before the value is built."""
    chain = ["- &l0 [a.md]"] + [f"- &l{i} [*l{i - 1}]" for i in range(1, 2000)]
    (root / ".coherence" / "tracked.yaml").write_text("\n".join(chain) + "\n")
    policy = TrackedArtifactPolicy.load(root)
    assert policy.summary()["rejected_pattern_count"] == 1
    [(pattern, reason)] = policy.rejected()
    assert pattern == ".coherence/tracked.yaml" and "not valid YAML" in reason
    assert "aliases a list or mapping" in caplog.text


def test_a_policy_file_that_aliases_a_list_holding_itself_is_refused(root: Path) -> None:
    (root / ".coherence" / "tracked.yaml").write_text("- &loop [*loop]\n")
    policy = TrackedArtifactPolicy.load(root)
    [(_, reason)] = policy.rejected()
    assert "not valid YAML" in reason


@pytest.mark.parametrize(
    "body",
    [
        "- &a [x.md]\n- &a y.md\n- *a\n",
        "- &a y.md\n- &a [x.md]\n- *a\n",
        "- &a {k: v}\n- {<<: *a}\n",
    ],
    ids=["list_then_string", "string_then_list", "merge_key"],
)
def test_an_alias_of_a_name_that_anchored_a_list_or_mapping_is_refused(body: str) -> None:
    """An alias whose name anchored a list or mapping anywhere before it is
    refused, whichever node the name anchored last, and a merge key's value
    is an alias like any other."""
    with pytest.raises(yaml.YAMLError, match="aliases a list or mapping"):
        load_policy_yaml(body)


def test_aliases_count_toward_the_text_bound_across_documents() -> None:
    """A later document's aliases count as the text their names anchored in
    an earlier one, so splitting a body into documents does not reset the
    bound."""
    body = f'- &s "{"x" * 1024}"\n---\n' + "- *s\n" * 64
    with pytest.raises(yaml.YAMLError, match="aliases written out"):
        load_policy_yaml(body)


def test_a_policy_file_that_aliases_a_string_still_loads(root: Path) -> None:
    (root / ".coherence" / "tracked.yaml").write_text('- &doc "runbook.md"\n- *doc\n')
    policy = TrackedArtifactPolicy.load(root)
    assert policy.rejected() == ()
    assert policy.user_added_patterns == ("runbook.md", "runbook.md")


def test_a_policy_file_nested_64_levels_deep_is_not_refused_for_its_nesting(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The cap refuses only what is deeper than 64 levels: a file at the cap
    parses, and whatever it is refused for is not its nesting."""
    (root / ".coherence" / "tracked.yaml").write_text("[" * 64 + "]" * 64 + "\n")
    policy = TrackedArtifactPolicy.load(root)
    assert "nest deeper than" not in caplog.text
    assert all("not valid YAML" not in reason for _, reason in policy.rejected())


def test_a_policy_file_is_decoded_by_its_bytes_not_the_locale(root: Path) -> None:
    """The loader hands PyYAML the file's bytes, which it decodes as UTF-8, or
    as UTF-16 by a byte-order mark, whatever the locale, so the loader reads
    the encoding the writer writes. Reading text in the locale's encoding
    could load a different pattern from the one written, or none."""
    (root / ".coherence" / "tracked.yaml").write_bytes(
        "- runbook.md\n- café.md\n".encode("utf-16")
    )
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ("runbook.md", "café.md")
    assert policy.rejected() == ()


@pytest.mark.skipif(
    not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root reads a mode-000 file"
)
def test_an_unreadable_policy_file_is_counted_as_rejected(root: Path) -> None:
    """A policy file that exists but cannot be read loads as no entries too,
    and is reported the same way."""
    target = root / ".coherence" / "tracked.yaml"
    target.write_text("- runbook.md\n")
    target.chmod(0)
    try:
        policy = TrackedArtifactPolicy.load(root)
    finally:
        target.chmod(0o600)
    assert policy.rejected() == (
        (".coherence/tracked.yaml", "could not be read, so the file loads as no entries"),
    )


@pytest.mark.parametrize("shape", ["existing", "dangling", "to_fifo"])
def test_a_linked_policy_file_loads_as_no_entries_and_is_counted_as_rejected(
    root: Path, caplog: pytest.LogCaptureFixture, shape: str
) -> None:
    """#498: a policy file that is a symlink loads as no entries, whatever it
    names, and is reported as one rejected entry naming it, with a WARNING. A
    start refuses the link; this is the load a reload makes after a checkout put
    one there. The load runs on a thread and the FIFO is released whatever
    happens, so a regression fails here instead of hanging the suite.

    Prevents a reload reading the entries of the file a link names, and a link to
    a FIFO or to nothing loading silently as an empty file."""
    coherence_dir = root / ".coherence"
    target = plant_link(coherence_dir, "tracked.yaml", shape)
    if shape == "existing":
        target.write_text("- runbook.md\n")
    loaded: list[TrackedArtifactPolicy] = []
    worker = threading.Thread(target=lambda: loaded.append(TrackedArtifactPolicy.load(root)), daemon=True)
    try:
        worker.start()
        worker.join(timeout=10)
    finally:
        if shape == "to_fifo":
            release_fifo(target)
        worker.join(timeout=5)

    [policy] = loaded
    assert policy.user_added_patterns == ()
    assert policy.rejected() == ((".coherence/tracked.yaml", "a symlink, so the file loads as no entries"),)
    assert f"{root.resolve() / '.coherence' / 'tracked.yaml'} is a symlink; it loads as no entries" in caplog.text


def test_non_string_pattern_in_list_rejected(root: Path) -> None:
    (root / ".coherence" / "tracked.yaml").write_text("- 42\n- runbook.md\n")
    policy = TrackedArtifactPolicy.load(root)
    # The bad entry is rejected; the good one survives.
    assert policy.is_tracked("runbook.md")
    assert policy.rejected() == (("<int>", "non-string pattern (int)"),)


# --------------------------------------------------------------------
# Path normalization
# --------------------------------------------------------------------


def test_leading_dot_slash_normalized(root: Path) -> None:
    policy = TrackedArtifactPolicy.load(root)
    assert policy.is_tracked("./CLAUDE.md")
    assert policy.is_tracked("./docs/specs/foo.md")


def test_empty_path_not_tracked(root: Path) -> None:
    policy = TrackedArtifactPolicy.load(root)
    assert not policy.is_tracked("")


# --------------------------------------------------------------------
# Summary
# --------------------------------------------------------------------


def test_summary_includes_counts(root: Path) -> None:
    (root / ".coherence" / "tracked.yaml").write_text("- runbook.md\n- '/etc/passwd'\n")
    (root / ".coherence" / "ignored.yaml").write_text("- docs/brainstorms/**/*.md\n")
    policy = TrackedArtifactPolicy.load(root)
    summary = policy.summary(include_patterns=True)
    assert summary["default_pattern_count"] == len(DEFAULT_TRACKED_PATTERNS)
    assert summary["user_added_pattern_count"] == 1  # runbook.md
    assert summary["ignored_pattern_count"] == 1  # docs/brainstorms/**/*.md
    assert summary["rejected_pattern_count"] == 1  # /etc/passwd
    assert summary["user_added_patterns"] == ["runbook.md"]


def test_summary_user_added_patterns_empty_by_default(root: Path) -> None:
    policy = TrackedArtifactPolicy.load(root)
    summary = policy.summary(include_patterns=True)
    assert summary["user_added_patterns"] == []


# --------------------------------------------------------------------
# Bounded text from a policy file
# --------------------------------------------------------------------

#: The longest a quoted excerpt can be: every kept character written as an
#: escape of at most ten characters, the quotes, and the length marker.
MAX_QUOTED_EXCERPT = 10 * POLICY_EXCERPT_CHARS + 64


def test_a_short_entry_is_recorded_whole() -> None:
    assert policy_excerpt("runbook.md") == "runbook.md"
    assert policy_excerpt("x" * POLICY_EXCERPT_CHARS) == "x" * POLICY_EXCERPT_CHARS


def test_a_long_entry_is_recorded_as_its_head_and_its_length() -> None:
    text = "ab" * 5000
    assert policy_excerpt(text) == f"{text[:POLICY_EXCERPT_CHARS]}... (10000 characters in all)"


@pytest.mark.parametrize("char", ["\n", "\x1b", "\x7f", "\x85", "\x9b", "\u2028", "\u202e", "\ud800"])
def test_a_quoted_entry_escapes_every_character_that_is_not_printable(char: str) -> None:
    """A log line quotes an entry so that nothing in it can break the line,
    drive a terminal, reorder the text or fail the handler writing it."""
    quoted = quoted_excerpt(f"a{char}b.md")
    assert quoted.isprintable()
    assert char not in quoted
    assert quoted.startswith('"a') and quoted.endswith('b.md"')


def test_a_quoted_entry_writes_each_escape_as_repr_does() -> None:
    assert quoted_excerpt("é\n\x9b\u202e") == '"é\\n\\x9b\\u202e"'


def test_a_quoted_entry_keeps_printable_text_as_written() -> None:
    assert quoted_excerpt('café "x".md') == '"café \\"x\\".md"'


def test_a_long_quoted_entry_is_its_quoted_head_and_its_length() -> None:
    quoted = quoted_excerpt("\x1b" * 10_000)
    assert quoted.endswith("... (10000 characters in all)")
    assert quoted.isprintable()
    assert len(quoted) <= MAX_QUOTED_EXCERPT


def test_a_parser_problem_is_cut_and_keeps_where_the_parser_stopped() -> None:
    mark = yaml.Mark("tracked.yaml", 0, 2, 4, None, None)
    problem = policy_yaml_problem(yaml.MarkedYAMLError(problem="p" * 10_000, problem_mark=mark))
    assert problem.startswith(" near line 3, column 5: ppp")
    assert len(problem) <= POLICY_PROBLEM_CHARS + 32


def test_a_constructor_error_is_named_by_its_type_and_first_line() -> None:
    assert policy_yaml_problem(ValueError("bad value\nmore")) == ": ValueError: bad value"


def test_a_parser_problem_escapes_what_is_not_printable() -> None:
    assert policy_yaml_problem(ValueError("a\x1bb\u202ec")) == ": ValueError: a\\x1bb\\u202ec"


def test_the_policy_size_cap_admits_64_kib_and_refuses_one_byte_more() -> None:
    assert MAX_POLICY_YAML_BYTES == 65536
    assert not policy_bytes_too_large("x" * 65536)
    assert policy_bytes_too_large("x" * 65537)
    assert policy_bytes_too_large("é" * 32769)


#: The longest a load's log line can be: a few quoted excerpts, a policy
#: file's path under the test's temporary directory, and fixed words.
MAX_LOG_LINE = 4 * MAX_QUOTED_EXCERPT + 2000


def _write_policy(root: Path, body: str, name: str = "tracked.yaml") -> Path:
    target = root / ".coherence" / name
    target.write_text(body, encoding="utf-8")
    return target


def _padded_to(body: str, size: int) -> str:
    """``body`` followed by a YAML comment that makes it ``size`` bytes."""
    return body + "#" * (size - len(body.encode("utf-8")) - 1) + "\n"


def _assert_bounded_log(records: list[logging.LogRecord]) -> None:
    for record in records:
        assert all(isinstance(arg, (str, int)) for arg in record.args or ())
        assert len(record.getMessage()) <= MAX_LOG_LINE


def test_a_policy_file_over_the_size_cap_loads_as_no_entries(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A committed policy file larger than 64 KiB is not read: it loads as no
    entries and is counted as one rejected entry naming the file."""
    target = _write_policy(root, _padded_to("- runbook.md\n", MAX_POLICY_YAML_BYTES + 1))
    assert target.stat().st_size == MAX_POLICY_YAML_BYTES + 1
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ()
    assert policy.summary()["rejected_pattern_count"] == 1
    assert policy.rejected() == (
        (".coherence/tracked.yaml", "larger than 65536 bytes, so the file loads as no entries"),
    )
    assert f"{target.resolve()} is larger than 65536 bytes; it loads as no entries" in caplog.text


def test_a_policy_file_of_exactly_the_size_cap_loads_every_entry(root: Path) -> None:
    target = _write_policy(root, _padded_to("- runbook.md\n", MAX_POLICY_YAML_BYTES))
    assert target.stat().st_size == MAX_POLICY_YAML_BYTES
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ("runbook.md",)
    assert policy.rejected() == ()


def test_a_policy_file_that_grows_past_the_size_cap_while_read_loads_as_no_entries(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read stops one byte past the cap whatever size the file had when
    it was opened. The growth is stood in for by an ``fstat`` that reports
    the size of the file's first line."""
    _write_policy(root, _padded_to("- runbook.md\n", MAX_POLICY_YAML_BYTES + 1))
    real_fstat = os.fstat

    def fstat_before_growth(fd: int) -> os.stat_result:
        fields = list(real_fstat(fd))
        fields[6] = len("- runbook.md\n")  # st_size
        return os.stat_result(fields)

    monkeypatch.setattr(os, "fstat", fstat_before_growth)
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ()
    [(_, reason)] = policy.rejected()
    assert reason == "larger than 65536 bytes, so the file loads as no entries"


def test_a_non_string_entry_is_recorded_by_its_type_name(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A list entry holding other entries is recorded as ``<list>``, however
    much text its items hold, and the entries around it still load."""
    item = "x" * 1000
    aliases = ", ".join(["*s"] * 60)
    _write_policy(root, f'- &s "{item}"\n- [{aliases}]\n- runbook.md\n')
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == (item, "runbook.md")
    assert policy.rejected() == (("<list>", "non-string pattern (list)"),)
    _assert_bounded_log(caplog.records)


class _Textless(int):
    """An entry value that no conversion to text succeeds on."""

    def __str__(self) -> str:
        raise ValueError("no text form")

    __repr__ = __str__

    def __format__(self, spec: str) -> str:
        raise ValueError("no text form")


def test_a_non_string_entry_is_never_converted_to_text(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Recording a non-string entry never converts its value, so no value can
    stop the policy loading: an entry whose value has no text form is
    recorded by its type name like any other."""
    construct_int = yaml.SafeLoader.yaml_constructors["tag:yaml.org,2002:int"]
    monkeypatch.setitem(
        yaml.SafeLoader.yaml_constructors,
        "tag:yaml.org,2002:int",
        lambda loader, node: _Textless(construct_int(loader, node)),
    )
    _write_policy(root, "- 7\n- runbook.md\n")
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ("runbook.md",)
    assert policy.rejected() == (("<_Textless>", "non-string pattern (_Textless)"),)


def _float_constructor_overflows(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make PyYAML's safe float constructor raise OverflowError, as it does
    for a value it cannot represent as a float."""

    def overflow(loader: yaml.SafeLoader, node: yaml.Node) -> float:
        raise OverflowError("out of range")

    monkeypatch.setitem(yaml.SafeLoader.yaml_constructors, "tag:yaml.org,2002:float", overflow)


@pytest.mark.parametrize("file_name", ["tracked.yaml", "ignored.yaml", "strict_mode.yaml"])
def test_a_policy_file_holding_a_value_the_float_constructor_cannot_build_loads_as_no_entries(
    root: Path, monkeypatch: pytest.MonkeyPatch, file_name: str
) -> None:
    """A value the safe float constructor cannot build stops the file loading
    as any other constructor failure does: the file loads as no entries and
    counts as one rejected entry naming it, never as an exception out of the
    loader or the quiet read the hook client makes."""
    _float_constructor_overflows(monkeypatch)
    (root / ".coherence" / file_name).write_text("- data/**\n- 1.5\n")
    policy = TrackedArtifactPolicy.load(root)
    [(pattern, reason)] = policy.rejected()
    assert pattern == f".coherence/{file_name}"
    assert "not valid YAML" in reason and "loads as no entries" in reason
    assert TrackedArtifactPolicy.read_quietly(root).rejected() == policy.rejected()


def test_rejected_entries_are_recorded_as_excerpts_and_logged_up_to_a_fixed_count(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Each rejected entry is recorded as a bounded excerpt and still counted,
    and a file's rejected entries are logged one by one only up to a fixed
    count, then counted in one line."""
    long_entry = "/" + "a" * 1999
    _write_policy(root, f'- &r "{long_entry}"\n' + "- *r\n" * 30)
    policy = TrackedArtifactPolicy.load(root)
    excerpt = f"{long_entry[:POLICY_EXCERPT_CHARS]}... (2000 characters in all)"
    assert policy.rejected() == ((excerpt, "absolute path"),) * 31
    assert policy.summary()["rejected_pattern_count"] == 31
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == MAX_ENTRY_WARNINGS + 1
    assert "21 more" in warnings[-1]
    _assert_bounded_log(caplog.records)


def test_a_long_rejected_entry_is_logged_as_an_excerpt(root: Path, caplog: pytest.LogCaptureFixture) -> None:
    long_entry = "/" + "a" * 20_000
    _write_policy(root, f'- "{long_entry}"\n')
    policy = TrackedArtifactPolicy.load(root)
    assert policy.summary()["rejected_pattern_count"] == 1
    [message] = [r.getMessage() for r in caplog.records]
    assert "(20001 characters in all)" in message
    _assert_bounded_log(caplog.records)


def test_a_rejected_entry_is_logged_on_one_line(root: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A rejected entry is logged with every character that is not printable
    escaped, C1 and bidi controls included."""
    _write_policy(root, '- "/runbook\\n.md"\n- "/a\\x1b[2Jb"\n- "/c\\x9bd"\n- "/e\\u202ef"\n')
    TrackedArtifactPolicy.load(root)
    messages = [r.getMessage() for r in caplog.records]
    assert len(messages) == 4
    assert all(message.isprintable() for message in messages)


def test_a_malformed_policy_file_logs_a_bounded_parser_problem(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The warning for a file that is not valid YAML quotes where and why the
    parser stopped, cut to a fixed length."""
    _write_policy(root, f"- !{'t' * 60000} x\n")
    policy = TrackedArtifactPolicy.load(root)
    [(_, reason)] = policy.rejected()
    assert "not valid YAML" in reason
    [record] = [r for r in caplog.records if "malformed YAML" in r.getMessage()]
    assert "near line 1" in record.getMessage()
    _assert_bounded_log(caplog.records)


def _aliased_policy(item_chars: int, copies: int, tail: str = "") -> str:
    """A policy body with one string entry of ``item_chars`` characters and
    ``copies`` entries that alias it, then ``tail``."""
    return f'- &s "{"x" * item_chars}"\n' + "- *s\n" * copies + tail


def test_a_policy_file_whose_text_with_aliases_written_out_is_too_long_loads_as_no_entries(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The characters a policy file's scalars hold are counted with each
    alias written out, before any entry is built; past the bound the file is
    not valid YAML and loads as no entries."""
    _write_policy(root, _aliased_policy(1024, 64))
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ()
    assert policy.rejected() == (
        (".coherence/tracked.yaml", "not valid YAML, so the file loads as no entries"),
    )
    assert f"longer than {MAX_POLICY_TEXT_CHARS} characters" in caplog.text
    _assert_bounded_log(caplog.records)


def test_a_policy_file_whose_text_with_aliases_written_out_is_at_the_bound_loads(root: Path) -> None:
    _write_policy(root, _aliased_policy(1024, 63))
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ("x" * 1024,) * 64
    assert policy.rejected() == ()


def test_one_character_past_the_text_bound_is_refused(root: Path) -> None:
    _write_policy(root, _aliased_policy(1024, 63, tail="- y\n"))
    policy = TrackedArtifactPolicy.load(root)
    [(_, reason)] = policy.rejected()
    assert "not valid YAML" in reason


def test_the_text_bound_counts_mapping_keys_and_values(root: Path) -> None:
    """Every scalar counts, wherever it sits, so a file the size cap admits
    builds no more text than the bound."""
    _write_policy(root, f'- &s "{"x" * 1024}"\n' + "- {*s: *s}\n" * 32)
    policy = TrackedArtifactPolicy.load(root)
    [(_, reason)] = policy.rejected()
    assert "not valid YAML" in reason


def test_a_policy_file_that_declares_a_tag_handle_loads_as_no_entries(
    root: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A policy file uses YAML's default tag handles only: one that declares
    its own with a %TAG directive is not valid YAML and loads as no entries,
    before any node is built."""
    _write_policy(root, "%TAG !e! tag:example.com,2000:\n---\n- !e!a runbook.md\n- plan.md\n")
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ()
    assert policy.rejected() == (
        (".coherence/tracked.yaml", "not valid YAML, so the file loads as no entries"),
    )
    assert "%TAG" in caplog.text


def test_a_policy_file_with_a_yaml_version_directive_still_loads(root: Path) -> None:
    _write_policy(root, "%YAML 1.1\n---\n- runbook.md\n- !!str 2026-01-01\n")
    policy = TrackedArtifactPolicy.load(root)
    assert policy.user_added_patterns == ("runbook.md", "2026-01-01")
    assert policy.rejected() == ()


def test_a_refusal_names_a_long_anchor_as_an_excerpt(root: Path, caplog: pytest.LogCaptureFixture) -> None:
    """The refusal of an alias of a list names its anchor as an excerpt, so
    the reason survives the cut of the parser's problem text."""
    anchor = "a" * 5000
    _write_policy(root, f"- &{anchor} [x.md]\n- *{anchor}\n")
    policy = TrackedArtifactPolicy.load(root)
    [(_, reason)] = policy.rejected()
    assert "not valid YAML" in reason
    assert "aliases a list or mapping" in caplog.text
    _assert_bounded_log(caplog.records)
