# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Check a release tag against the package version, and classify the release.

The release workflow runs this on every ``v*`` tag before it builds or
publishes anything. It fails when the tag does not name the package version,
and when that version is a development release (``.devN``): a dev build is a
snapshot of an unreleased branch, not something to publish. Any other version
passes. A pre-release (``aN``, ``bN``, ``rcN``) is reported as one, so the
workflow can mark the GitHub release as a pre-release. PyPI still receives it,
and pip installs it only when asked (``--pre`` or an exact pin).

It also decides whether the GitHub release is marked Latest: only a final
release at or above every final ``vX.Y.Z`` tag of the repository is. The tags
are read from GitHub, not from the checkout, which is shallow, and they
include a newer line that is tagged but not yet released, so a fix on an
older support line leaves the newer line Latest even when both are tagged
close together. The release workflow decides this after the PyPI publish, in a
job of its own that can only read the repository, just before the job that
creates the GitHub release, not when it builds: the PyPI publish between the
two can wait for hours. When the tags cannot be read, or do not include the release's own
tag, the release is not marked Latest and a ``::warning::`` says so.

With ``--support-line``, it checks instead that a support-line branch
(``release/X.Y.x``) keeps the stored formats of its base release ``vX.Y.0``:
the SQLite store's ``user_version`` and the Postgres schema's
``schema_version()``, and the schema objects the SQL in each store's source
creates, drops or changes: tables and their columns, indexes, triggers,
views, types, sequences, functions and procedures with their parameters and
result, and a drop or rename of any of them or of a column. Those are read
statically from the string literals of the source files, docstrings left
out, so adding, dropping or renaming one of them without a version bump is
caught too. The reading goes by name: a definition changed under the same
name, such as a column's type, a constraint, an index's columns, a view's
query or a function's body, is not compared, and where the source fills a
name in when it runs, the placeholder is compared. A support line never
takes a store migration, so a user can move along the line without
migrating their store.

With ``--check-stored-formats``, a patch release, any tag above ``vX.Y.0``
on its line (``v0.17.1``, ``v0.8.4.1``, ``v0.17.1rc1``, and ``v0.17.0.1``
or ``v0.17.0.post1`` on ``v0.17.0`` itself), is held to the same rule
against ``vX.Y.0``, wherever it was tagged; the line's first release,
``vX.Y.0`` or a pre-release of it, has nothing to compare. When the
checkout lacks ``vX.Y.0``, the tool fetches that one tag from ``origin``,
and refuses when it still cannot read it. A store change therefore ships
in a minor release.

With ``--check-ancestry``, the tag's commit must be on ``main`` or on the
tag's own ``release/X.Y.x`` line. GitHub's compare API answers (through
``gh``, against ``--repo``): ``identical`` or ``behind`` means on the
branch. A line GitHub does not have is one the commit is not on; any other
failed or unreadable answer, a missing repository included, is a refusal
that says it could not tell.

Usage:
    RELEASE_TAG=v0.15.0 python tools/check_release_tag.py
    python tools/check_release_tag.py --tag v0.15.0rc1
    python tools/check_release_tag.py --tag v0.15.0 --no-latest
    python tools/check_release_tag.py --tag v0.17.1 --no-latest --check-stored-formats --check-ancestry
    python tools/check_release_tag.py --support-line release/0.17.x

When ``GITHUB_OUTPUT`` is set, a successful tag check appends
``prerelease=true|false`` and, unless ``--no-latest`` is given,
``latest=true|false`` to it for later steps and jobs; a refused tag writes
nothing. The tag and compare lookups run ``gh`` against ``--repo``
(default: ``$GITHUB_REPOSITORY``). With no repository the tags are not
looked up and the release is not marked Latest, while ``--check-ancestry``
refuses.
"""

from __future__ import annotations

import argparse
import ast
import fnmatch
import os
import posixpath
import re
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote

from packaging.version import InvalidVersion, Version

_REPO_ROOT = Path(__file__).resolve().parents[1]
_PACKAGE_INIT = _REPO_ROOT / "src" / "ccs" / "__init__.py"
_VERSION_LINE = re.compile(r'^__version__\s*=\s*"([^"]+)"', re.MULTILINE)
_SUPPORT_LINE = re.compile(r"^release/(\d+)\.(\d+)\.x$")
_LOOKUP_TIMEOUT_SEC = 60

#: Every stored format a support line pins: (label, file, constant). The
#: constant is read from the file's text, at the base tag and in the tree.
STORED_FORMATS: tuple[tuple[str, str, str], ...] = (
    ("SQLite store user_version", "src/ccs/coordinator/sqlite_registry.py", "SCHEMA_USER_VERSION"),
    ("Postgres schema_version()", "src/ccs/coordinator/postgres/_vocab.py", "SCHEMA_VERSION"),
)

#: Every store's schema: (label, source files). The schema objects the SQL
#: in those files creates, drops or changes are read from their string
#: literals, at the base tag and in the tree. A ``*`` matches within one
#: directory: the Postgres statements are spread over its modules.
STORE_SCHEMAS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("SQLite store schema", ("src/ccs/coordinator/sqlite_registry.py",)),
    ("Postgres schema", ("src/ccs/coordinator/postgres/*.py",)),
)


class ReleaseTagError(ValueError):
    """The tag must not be released; the message says why."""


@dataclass(frozen=True)
class ReleaseKind:
    """What the tag releases."""

    version: str
    is_prerelease: bool


def read_package_version(package_init: Path) -> str:
    """Return ``__version__`` as written in ``package_init``."""
    match = _VERSION_LINE.search(package_init.read_text())
    if match is None:
        raise ReleaseTagError(f"Could not find __version__ in {package_init}")
    return match.group(1)


def classify_release(tag: str, version: str) -> ReleaseKind:
    """Return the release ``tag`` makes, or raise ``ReleaseTagError``.

    A dev release is refused before the pre-release question is asked,
    because ``packaging`` counts a dev release as a pre-release too.
    """
    expected_tag = f"v{version}"
    if tag != expected_tag:
        raise ReleaseTagError(
            f"Release tag {tag} does not match package version {version} "
            f"(expected {expected_tag})"
        )
    try:
        parsed = Version(version)
    except InvalidVersion as exc:
        raise ReleaseTagError(f"Package version {version} is not a valid PEP 440 version") from exc
    if parsed.is_devrelease:
        raise ReleaseTagError(
            f"Release tag {tag} names a development version ({version}). "
            "Set the release version in src/ccs/__init__.py before tagging."
        )
    return ReleaseKind(version=version, is_prerelease=parsed.is_prerelease)


def fetch_release_tags(repo: str) -> list[str] | None:
    """Every tag name of ``repo`` on GitHub, or None when they cannot be read."""
    if shutil.which("gh") is None:
        return None
    try:
        proc = subprocess.run(  # noqa: S603 - fixed argv, repo is passed as one argument
            ["gh", "api", "--paginate", f"repos/{repo}/tags?per_page=100", "--jq", ".[].name"],
            capture_output=True,
            text=True,
            timeout=_LOOKUP_TIMEOUT_SEC,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return proc.stdout.split() if proc.returncode == 0 else None


def release_tag_version(tag: str) -> Version | None:
    """The version a ``vX.Y.Z`` release tag names, or None for any other tag.

    Only the canonical form counts, with at least three release numbers: the
    repository's early ``v01``..``v03`` tags would otherwise read as versions
    1 to 3 and rank above every real release.
    """
    if not tag.startswith("v"):
        return None
    try:
        version = Version(tag[1:])
    except InvalidVersion:
        return None
    return version if str(version) == tag[1:] and len(version.release) >= 3 else None


def newest_final_release(tags: Iterable[str]) -> Version | None:
    """The highest final release among ``tags``; pre-releases and dev releases do not count."""
    finals = [v for v in map(release_tag_version, tags) if v is not None and not v.is_prerelease]
    return max(finals, default=None)


def is_latest_release(kind: ReleaseKind, tags: Sequence[str] | None) -> bool:
    """Whether ``kind`` is final and at or above every final release in ``tags``.

    Unknown is not latest: no tag list, or one without the release's own tag,
    which a list read after the tag was pushed always has.
    """
    if kind.is_prerelease or tags is None or f"v{kind.version}" not in tags:
        return False
    newest = newest_final_release(tags)
    return newest is None or Version(kind.version) >= newest


def support_line_base_tag(branch: str) -> str:
    """The release a ``release/X.Y.x`` branch was cut at: ``vX.Y.0``."""
    match = _SUPPORT_LINE.match(branch)
    if match is None:
        raise ReleaseTagError(f"{branch} names no support line (expected release/X.Y.x)")
    return f"v{match.group(1)}.{match.group(2)}.0"


def read_stored_format_versions(read_file: Callable[[str], str | None]) -> dict[str, int | None]:
    """Each stored format's version; None where ``read_file`` finds no file.

    A file that exists without its constant raises: the check must not read
    a renamed constant as a store the release does not have.
    """
    versions: dict[str, int | None] = {}
    for label, path, constant in STORED_FORMATS:
        text = read_file(path)
        if text is None:
            versions[label] = None
            continue
        match = re.search(rf"^{constant}\s*=\s*(\d+)\s*$", text, re.MULTILINE)
        if match is None:
            raise ReleaseTagError(f"Could not find {constant} in {path}")
        versions[label] = int(match.group(1))
    return versions


# ---------------------------------------------------------------------------
# The schema objects a store's source creates, drops or changes
# ---------------------------------------------------------------------------

_SQL_IDENT = r"[A-Za-z_{][\w{}$]*"
_SQL_QUOTED = r'"(?:[^"]|"")*"|`[^`]*`|\[[^\]]*\]'
_SQL_PART = rf"(?:{_SQL_IDENT}|{_SQL_QUOTED})"
_SQL_TOKEN = re.compile(
    rf"""
    (?P<skip>\s+|--[^\n]*|/\*.*?\*/|'(?:[^']|'')*')
  | (?P<name>{_SQL_PART}(?:\s*\.\s*{_SQL_PART})*)
  | (?P<punct>.)
    """,
    re.VERBOSE | re.DOTALL,
)
#: Words that end a statement's shape where a name was expected: ``CREATE
#: TABLE IF NOT EXISTS`` with nothing after it names no table called IF.
_SQL_NOT_A_NAME = frozenset({"IF", "NOT", "EXISTS", "ON", "ONLY", "ADD", "COLUMN", "TABLE", "INDEX", "AS"})
#: An element of a table's column list that starts with one of these is a
#: table constraint, not a column.
_SQL_CONSTRAINT = frozenset({"CONSTRAINT", "PRIMARY", "FOREIGN", "UNIQUE", "CHECK", "EXCLUDE", "LIKE"})
#: Words that may come between ``CREATE`` and the kind of object, in order.
_SQL_CREATE_MODIFIERS = ("TEMP", "TEMPORARY", "UNLOGGED", "MATERIALIZED", "RECURSIVE", "CONSTRAINT")
#: Objects read by name alone, and routines, read with their signature.
_SQL_NAMED_KINDS = ("TRIGGER", "VIEW", "TYPE", "SEQUENCE")
_SQL_ROUTINE_KINDS = ("FUNCTION", "PROCEDURE")
_SQL_DROP_KINDS = ("TABLE", "INDEX", *_SQL_ROUTINE_KINDS, *_SQL_NAMED_KINDS)
#: Words that end a routine's ``RETURNS`` clause.
_SQL_ROUTINE_OPTIONS = frozenset(
    "LANGUAGE AS BEGIN RETURN RETURNS IMMUTABLE STABLE VOLATILE STRICT CALLED SECURITY EXTERNAL SET PARALLEL "
    "COST ROWS WINDOW LEAKPROOF NOT SUPPORT TRANSFORM".split()
)

_SqlToken = tuple[str, str]


def _sql_name(token: _SqlToken | None) -> str | None:
    """The object a name token names: its last dotted part, unquoted, lower case."""
    if token is None or token[0] != "name":
        return None
    last = re.findall(_SQL_PART, token[1])[-1]
    if last[0] in '"`[':
        return last[1:-1].replace('""', '"').lower()
    return None if token[1].upper() in _SQL_NOT_A_NAME else last.lower()


def _is_word(token: _SqlToken | None, words: Iterable[str]) -> bool:
    return token is not None and token[0] == "name" and token[1].upper() in words


class _SqlCursor:
    """A position in one SQL text's tokens; comments and literals are skipped."""

    def __init__(self, sql: str) -> None:
        self._tokens = [(m.lastgroup or "", m.group()) for m in _SQL_TOKEN.finditer(sql) if m.lastgroup != "skip"]
        self._at = 0

    def peek(self) -> _SqlToken | None:
        return self._tokens[self._at] if self._at < len(self._tokens) else None

    def advance(self) -> _SqlToken | None:
        token = self.peek()
        if token is not None:
            self._at += 1
        return token

    def take(self, *words: str) -> bool:
        """Step over ``words`` when they come next, in order."""
        ahead = self._tokens[self._at : self._at + len(words)]
        if len(ahead) == len(words) and all(_is_word(t, (w,)) for t, w in zip(ahead, words, strict=True)):
            self._at += len(words)
            return True
        return False

    def name(self) -> str | None:
        """Step over the name that comes next and return it, if one does."""
        name = _sql_name(self.peek())
        if name is not None:
            self._at += 1
        return name

    def parenthesized(self) -> list[list[_SqlToken]]:
        """The top-level comma-separated elements of the ``( ... )`` that
        comes next, stepped over; none when no parenthesis comes next."""
        if self.peek() != ("punct", "("):
            return []
        self.advance()
        elements: list[list[_SqlToken]] = [[]]
        depth = 1
        while (token := self.advance()) is not None:
            depth += {"(": 1, ")": -1}.get(token[1], 0) if token[0] == "punct" else 0
            if depth == 0:
                break
            if depth == 1 and token == ("punct", ","):
                elements.append([])
            else:
                elements[-1].append(token)
        return elements

    def comma(self) -> bool:
        """Step over a comma when one comes next."""
        if self.peek() == ("punct", ","):
            self.advance()
            return True
        return False

    def until(self, words: Iterable[str]) -> list[_SqlToken]:
        """Step over the tokens before the next of ``words``, or a statement's end."""
        taken: list[_SqlToken] = []
        while (token := self.peek()) is not None and token != ("punct", ";") and not _is_word(token, words):
            taken.append(token)
            self.advance()
        return taken

    def next_action(self) -> bool:
        """Step to the action after the next top-level comma; False at a
        statement's end."""
        depth = 0
        while (token := self.advance()) is not None:
            if token[0] != "punct":
                continue
            depth += {"(": 1, ")": -1}.get(token[1], 0)
            if depth == 0 and token[1] in ",;":
                return token[1] == ","
        return False


def _create_table(cursor: _SqlCursor, objects: set[str]) -> None:
    cursor.take("IF", "NOT", "EXISTS")
    table = cursor.name()
    if table is None:
        return
    objects.add(f"table {table}")
    for element in cursor.parenthesized():
        if element and not _is_word(element[0], _SQL_CONSTRAINT):
            column = _sql_name(element[0])
            if column is not None:
                objects.add(f"column {table}.{column}")


def _create_index(cursor: _SqlCursor, objects: set[str]) -> None:
    cursor.take("CONCURRENTLY")
    cursor.take("IF", "NOT", "EXISTS")
    # An unnamed index (``CREATE INDEX ON t (c)``) has no name to compare.
    index = None if _is_word(cursor.peek(), ("ON",)) else cursor.name()
    if index is not None:
        objects.add(f"index {index}")


def _take_kind(cursor: _SqlCursor, kinds: Iterable[str]) -> str | None:
    """Step over the first of ``kinds`` that comes next; it, lower case."""
    return next((kind.lower() for kind in kinds if cursor.take(kind)), None)


def _sql_text(tokens: Iterable[_SqlToken]) -> str:
    return " ".join(token.lower() for _, token in tokens)


def _parameters(cursor: _SqlCursor) -> str:
    """The ``( ... )`` that comes next, as written; empty when none does."""
    elements = cursor.parenthesized()
    return "(" + ", ".join(map(_sql_text, elements)) + ")" if elements else ""


def _routine_signature(cursor: _SqlCursor) -> str:
    """A routine's parameters and what it returns, as written. Postgres
    knows a function by its parameter types; a binding also depends on the
    parameter names and the result. The body is not read."""
    parameters = _parameters(cursor)
    if not cursor.take("RETURNS"):
        return parameters
    returned = "table " + _parameters(cursor) if cursor.take("TABLE") else _sql_text(cursor.until(_SQL_ROUTINE_OPTIONS))
    return f"{parameters} returns {returned}"


def _create(cursor: _SqlCursor, objects: set[str]) -> None:
    cursor.take("OR", "REPLACE")
    for word in _SQL_CREATE_MODIFIERS:
        cursor.take(word)
    if cursor.take("TABLE"):
        _create_table(cursor, objects)
    elif cursor.take("UNIQUE", "INDEX") or cursor.take("INDEX"):
        _create_index(cursor, objects)
    elif kind := _take_kind(cursor, _SQL_ROUTINE_KINDS):
        name = cursor.name()
        if name is not None:
            objects.add(f"{kind} {name}{_routine_signature(cursor)}")
    elif kind := _take_kind(cursor, _SQL_NAMED_KINDS):
        cursor.take("IF", "NOT", "EXISTS")
        name = cursor.name()
        if name is not None:
            objects.add(f"{kind} {name}")


def _drop(cursor: _SqlCursor, objects: set[str]) -> None:
    cursor.take("MATERIALIZED")
    kind = _take_kind(cursor, _SQL_DROP_KINDS)
    cursor.take("CONCURRENTLY")
    cursor.take("IF", "EXISTS")
    while kind is not None and (name := cursor.name()) is not None:
        objects.add(f"drop {kind} {name}{_parameters(cursor) if kind in ('function', 'procedure') else ''}")
        if not cursor.comma():
            return


def _column_after(cursor: _SqlCursor, *optional: str) -> str | None:
    """The column an ``ALTER TABLE`` action names next, past ``COLUMN`` and
    ``optional`` words; None when the action is on a constraint."""
    cursor.take("COLUMN")
    cursor.take(*optional)
    return None if _is_word(cursor.peek(), _SQL_CONSTRAINT) else cursor.name()


def _renamed(cursor: _SqlCursor, table: str) -> str | None:
    if cursor.take("TO"):
        return f"rename table {table} to {cursor.name()}"
    column = _column_after(cursor)
    if column is None:
        return None
    cursor.take("TO")
    return f"rename column {table}.{column} to {cursor.name()}"


def _alter_table_action(cursor: _SqlCursor, table: str) -> str | None:
    """The object one ``ALTER TABLE`` action adds, drops, renames or alters."""
    if cursor.take("ADD"):
        column = _column_after(cursor, "IF", "NOT", "EXISTS")
        return None if column is None else f"column {table}.{column}"
    if cursor.take("DROP"):
        column = _column_after(cursor, "IF", "EXISTS")
        return None if column is None else f"drop column {table}.{column}"
    if cursor.take("ALTER"):
        column = _column_after(cursor)
        return None if column is None else f"alter column {table}.{column}"
    return _renamed(cursor, table) if cursor.take("RENAME") else None


def _alter_table(cursor: _SqlCursor, objects: set[str]) -> None:
    cursor.take("IF", "EXISTS")
    cursor.take("ONLY")
    table = cursor.name()
    while table is not None:
        found = _alter_table_action(cursor, table)
        if found is not None:
            objects.add(found)
        if not cursor.next_action():
            return


def schema_objects_in_sql(sql: str) -> set[str]:
    """The schema objects the statements in ``sql`` create, drop or change:
    tables (``table t``) with their columns (``column t.c``); named indexes
    (``index i``), triggers, views, types and sequences; functions and
    procedures with their parameters and result (``function f(p text)
    returns bigint``); ``DROP`` of any of these (``drop table t``); and an
    ``ALTER TABLE`` that adds, drops, renames or alters a column or renames
    the table (``column t.c``, ``drop column t.c``, ``rename column t.a to
    b``, ``alter column t.c``, ``rename table t to u``). Names only: a
    definition that changes under the same name, such as a column's type, a
    constraint, an index's columns, a view's query or a function's body, is
    not read."""
    objects: set[str] = set()
    cursor = _SqlCursor(sql)
    while cursor.peek() is not None:
        if cursor.take("CREATE"):
            _create(cursor, objects)
        elif cursor.take("DROP"):
            _drop(cursor, objects)
        elif cursor.take("ALTER", "TABLE"):
            _alter_table(cursor, objects)
        else:
            cursor.advance()
    return objects


def _joined_text(node: ast.JoinedStr) -> str:
    """An f-string's text, each replacement field kept as ``{its_source}``."""
    text: list[str] = []
    for part in node.values:
        if isinstance(part, ast.FormattedValue):
            text.append("{" + re.sub(r"\W", "_", ast.unparse(part.value)) + "}")
        elif isinstance(part, ast.Constant):
            text.append(str(part.value))
    return "".join(text)


def _code_strings(source: str) -> list[str]:
    """Every string literal of a Python module but its prose: a string that
    stands alone as a statement, a docstring included, documents; comments
    are not in the syntax tree at all."""
    tree = ast.parse(source)
    prose = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
    # The pieces of an f-string are read once, as the whole f-string.
    pieces = {
        id(part)
        for node in ast.walk(tree)
        if isinstance(node, ast.JoinedStr)
        for part in ast.walk(node)
        if part is not node
    }
    strings: list[str] = []
    for node in ast.walk(tree):
        if id(node) in prose or id(node) in pieces:
            continue
        if isinstance(node, ast.JoinedStr):
            strings.append(_joined_text(node))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            strings.append(node.value)
    return strings


def schema_objects_in_python(source: str) -> set[str]:
    """The schema objects the SQL in a Python module's string literals creates."""
    objects: set[str] = set()
    for text in _code_strings(source):
        objects |= schema_objects_in_sql(text)
    return objects


# ---------------------------------------------------------------------------
# Reading the stored formats of a tree: the checkout, or a tag
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SourceFiles:
    """One tree's files: ``read`` one path (None when absent), and
    ``list_dir`` the files directly in one directory. ``name`` says which
    tree, for messages."""

    name: str
    read: Callable[[str], str | None]
    list_dir: Callable[[str], list[str]]


@dataclass(frozen=True)
class StoredFormats:
    """Each store's format version (None: no such store), and each store's
    schema objects (None: no source for that store)."""

    versions: dict[str, int | None]
    schemas: dict[str, frozenset[str] | None]


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """Run git in ``root``; it never prompts, and a git that cannot run refuses."""
    try:
        return subprocess.run(  # noqa: S603 - fixed git argv
            ["git", "-C", str(root), *args],
            capture_output=True,
            text=True,
            check=False,
            timeout=_LOOKUP_TIMEOUT_SEC,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ReleaseTagError(f"Could not run git {args[0]}: {exc}") from exc


def tree_files(root: Path) -> SourceFiles:
    """The checkout's working tree."""

    def read(path: str) -> str | None:
        file = root / path
        return file.read_text(encoding="utf-8") if file.is_file() else None

    def list_dir(directory: str) -> list[str]:
        folder = root / directory
        return [f"{directory}/{p.name}" for p in folder.iterdir() if p.is_file()] if folder.is_dir() else []

    return SourceFiles("the checkout", read, list_dir)


def _has_tag(root: Path, tag: str) -> bool:
    return _git(root, "rev-parse", "--verify", "--quiet", f"refs/tags/{tag}^{{commit}}").returncode == 0


def tag_files(root: Path, tag: str) -> SourceFiles:
    """The tree of ``tag``, which the checkout must already hold."""
    if not _has_tag(root, tag):
        raise ReleaseTagError(f"Base tag {tag} is not in this checkout; fetch it and run again")

    def read(path: str) -> str | None:
        if _git(root, "cat-file", "-e", f"{tag}:{path}").returncode != 0:
            return None
        shown = _git(root, "show", f"{tag}:{path}")
        if shown.returncode != 0:
            raise ReleaseTagError(f"Could not read {path} at {tag}: {shown.stderr.strip()}")
        return shown.stdout

    def list_dir(directory: str) -> list[str]:
        listed = _git(root, "ls-tree", tag, "--", f"{directory}/")
        if listed.returncode != 0:
            raise ReleaseTagError(f"Could not list {directory} at {tag}: {listed.stderr.strip()}")
        entries = (line.split("\t", 1) for line in listed.stdout.splitlines())
        return [path for meta, path in entries if meta.split()[1] == "blob"]

    return SourceFiles(tag, read, list_dir)


def _schema_of(files: SourceFiles, paths: list[str]) -> frozenset[str]:
    """The objects ``paths`` create. Refuses a source it reads no table from:
    the schema moved out of the files read, or the reading broke, and either
    way the check would see nothing."""
    objects: set[str] = set()
    for path in paths:
        try:
            objects |= schema_objects_in_python(files.read(path) or "")
        except SyntaxError as exc:
            raise ReleaseTagError(f"Could not parse {path} in {files.name}: {exc}") from exc
    if not any(item.startswith("table ") for item in objects):
        raise ReleaseTagError(f"Found no CREATE TABLE in {', '.join(paths)} in {files.name}")
    return frozenset(objects)


def read_store_schemas(files: SourceFiles) -> dict[str, frozenset[str] | None]:
    """Each store's schema objects; None where the tree has no source for it."""
    schemas: dict[str, frozenset[str] | None] = {}
    for label, patterns in STORE_SCHEMAS:
        paths = sorted(
            path
            for pattern in patterns
            for path in files.list_dir(posixpath.dirname(pattern))
            if fnmatch.fnmatchcase(path, pattern)
        )
        schemas[label] = _schema_of(files, paths) if paths else None
    return schemas


def read_stored_formats(files: SourceFiles) -> StoredFormats:
    return StoredFormats(read_stored_format_versions(files.read), read_store_schemas(files))


#: One difference: what moved, its state at the base tag, its state in the tree.
_Move = tuple[str, str, str]


def _count(objects: frozenset[str] | None) -> str:
    return "absent" if objects is None else f"{len(objects)} schema objects"


def _schema_moves(label: str, at_base: frozenset[str] | None, in_tree: frozenset[str] | None) -> list[_Move]:
    if at_base is None or in_tree is None:
        return [(f"{label}:", _count(at_base), _count(in_tree))] if at_base != in_tree else []
    added = [(f"{label}: {item}", "absent", "present") for item in sorted(in_tree - at_base)]
    removed = [(f"{label}: {item}", "present", "absent") for item in sorted(at_base - in_tree)]
    return added + removed


def _format_moves(at_base: StoredFormats, in_tree: StoredFormats) -> list[_Move]:
    moves = [
        (f"{label}:", str(at_base.versions[label]), str(in_tree.versions[label]))
        for label in at_base.versions
        if at_base.versions[label] != in_tree.versions[label]
    ]
    for label in at_base.schemas:
        moves += _schema_moves(label, at_base.schemas[label], in_tree.schemas[label])
    return moves


def compare_stored_formats(root: Path, base_tag: str, where: str) -> list[str]:
    """One line per stored format, or schema object, the checkout (named
    ``where``) moved from ``base_tag``."""
    at_base = read_stored_formats(tag_files(root, base_tag))
    in_tree = read_stored_formats(tree_files(root))
    return [
        f"{what} {before} at {base_tag}, {after} on {where}"
        for what, before, after in _format_moves(at_base, in_tree)
    ]


def check_support_line(root: Path, branch: str) -> tuple[str, list[str]]:
    """The base tag, and one line per stored format the branch moved."""
    base_tag = support_line_base_tag(branch)
    return base_tag, compare_stored_formats(root, base_tag, branch)


def release_base_tag(tag: str) -> str | None:
    """The release a patch release keeps the stored formats of: ``vX.Y.0``
    for any tag above it on its line (``v0.17.1``, ``v0.8.4.1``,
    ``v0.17.1rc1``, and ``v0.17.0.1`` and ``v0.17.0.post1`` on ``v0.17.0``
    itself); None for the line's first release, ``vX.Y.0`` or a
    pre-release of it, which sorts below it."""
    version = Version(tag.removeprefix("v"))
    base = Version(f"{version.major}.{version.minor}.0")
    return f"v{base}" if version > base else None


def _fetch_tag(root: Path, tag: str) -> None:
    """Fetch ``tag`` from origin unless the checkout holds it. The release
    checkout is shallow, so one commit is enough; a depth-limited fetch into
    a full clone would make it shallow, so there the fetch takes no depth."""
    if _has_tag(root, tag):
        return
    shallow = _git(root, "rev-parse", "--is-shallow-repository").stdout.strip() == "true"
    depth = ["--depth=1"] if shallow else []
    fetched = _git(root, "fetch", "--no-tags", *depth, "origin", f"+refs/tags/{tag}:refs/tags/{tag}")
    if not _has_tag(root, tag):
        reason = fetched.stderr.strip().splitlines()[-1:] or ["no answer"]
        raise ReleaseTagError(f"Base tag {tag} is not in this checkout and could not be fetched: {reason[0]}")


def check_release_formats(root: Path, tag: str) -> tuple[str | None, list[str]]:
    """The base tag, and one line per stored format the release moved from
    it; no base tag, and nothing compared, for a line's first release."""
    base_tag = release_base_tag(tag)
    if base_tag is None:
        return None, []
    _fetch_tag(root, base_tag)
    return base_tag, compare_stored_formats(root, base_tag, tag)


# ---------------------------------------------------------------------------
# A release tag is on main or on its own release/X.Y.x line
# ---------------------------------------------------------------------------

#: GitHub's compare statuses, for a head compared with a base branch: the
#: head is on the branch when the branch is level with it or past it.
_ON_BRANCH = frozenset({"identical", "behind"})
_OFF_BRANCH = frozenset({"ahead", "diverged"})
#: The answer for a base branch GitHub does not have (HTTP 404).
NO_SUCH_BRANCH = "no-such-branch"


def fetch_compare_status(repo: str, base: str, head: str) -> str | None:
    """GitHub's status of commit ``head`` compared with branch ``base``:
    identical, behind, ahead or diverged; ``NO_SUCH_BRANCH`` when GitHub
    answers 404; None when it cannot tell."""
    if shutil.which("gh") is None:
        return None
    # The branch is named by its full ref, because a bare name also matches a
    # tag of that name; the slashes are sent encoded, so the ref stays one
    # path segment.
    endpoint = f"repos/{repo}/compare/{quote(f'refs/heads/{base}', safe='')}...{head}"
    try:
        proc = subprocess.run(  # noqa: S603 - fixed argv, each value is one argument
            ["gh", "api", endpoint, "--jq", ".status"],
            capture_output=True,
            text=True,
            timeout=_LOOKUP_TIMEOUT_SEC,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return NO_SUCH_BRANCH if "HTTP 404" in proc.stderr else None
    status = proc.stdout.strip()
    return status if status in _ON_BRANCH | _OFF_BRANCH else None


def _tag_commit(root: Path, tag: str) -> str:
    resolved = _git(root, "rev-parse", "--verify", "--quiet", f"refs/tags/{tag}^{{commit}}")
    if resolved.returncode != 0:
        raise ReleaseTagError(f"Release tag {tag} is not in this checkout: could not tell which commit it names")
    return resolved.stdout.strip()


def check_tag_ancestry(root: Path, tag: str, repo: str | None) -> str:
    """The branch the tag's commit is on: ``main``, or else the tag's own
    ``release/X.Y.x`` line. Refuses a commit on neither, and refuses when it
    cannot tell; a missing line is one the commit is not on, but GitHub
    must know ``main``."""
    if not repo:
        raise ReleaseTagError("No repository to check the tag's commit against: pass --repo or set GITHUB_REPOSITORY")
    commit = _tag_commit(root, tag)
    version = Version(tag.removeprefix("v"))
    line = f"release/{version.major}.{version.minor}.x"
    for branch in ("main", line):
        status = fetch_compare_status(repo, branch, commit)
        if status in _ON_BRANCH:
            return branch
        if status is None:
            raise ReleaseTagError(
                f"Could not tell whether {tag} ({commit}) is on {branch}: GitHub's comparison of "
                f"{repo} could not be read. Run the release again once GitHub answers."
            )
        if status == NO_SUCH_BRANCH and branch == "main":
            raise ReleaseTagError(
                f"Could not tell whether {tag} ({commit}) is on main: {repo} on GitHub has no "
                "such comparison, so it lacks main or this commit. Push the commit, then tag it."
            )
    raise ReleaseTagError(
        f"{tag} ({commit}) is on neither main nor {line}: a release tag must be on main "
        "or on its own release/X.Y.x line."
    )


def _moved_error(where: str, base_tag: str, moved: list[str], rule: str) -> ReleaseTagError:
    lines = [f"{where} changes a stored format of {base_tag}:", *(f"  {line}" for line in moved), rule]
    return ReleaseTagError("\n".join(lines))


def _write_step_output(kind: ReleaseKind, *, latest: bool | None) -> None:
    """Append the outputs; ``latest`` None (not decided) writes no ``latest=`` line."""
    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        return
    with open(output_path, "a", encoding="utf-8") as output:
        output.write(f"prerelease={'true' if kind.is_prerelease else 'false'}\n")
        if latest is not None:
            output.write(f"latest={'true' if latest else 'false'}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--tag",
        default=os.environ.get("RELEASE_TAG"),
        help="release tag, e.g. v0.15.0 (default: $RELEASE_TAG)",
    )
    parser.add_argument("--package-init", type=Path, default=_PACKAGE_INIT)
    parser.add_argument(
        "--repo",
        default=os.environ.get("GITHUB_REPOSITORY"),
        help="owner/name whose release tags are compared (default: $GITHUB_REPOSITORY)",
    )
    parser.add_argument(
        "--no-latest",
        action="store_true",
        help="check the tag only; leave the Latest decision to a later run, made just before the release is created",
    )
    parser.add_argument(
        "--support-line",
        metavar="BRANCH",
        help="check that BRANCH (release/X.Y.x) keeps the stored formats of vX.Y.0, and nothing else",
    )
    parser.add_argument(
        "--check-stored-formats",
        action="store_true",
        help="refuse a patch release (any tag above vX.Y.0) whose stored formats differ from vX.Y.0's",
    )
    parser.add_argument(
        "--check-ancestry",
        action="store_true",
        help="refuse a tag whose commit is on neither main nor its own release/X.Y.x line (reads --repo)",
    )
    parser.add_argument("--repo-root", type=Path, default=_REPO_ROOT, help=argparse.SUPPRESS)
    return parser


def _main_support_line(root: Path, branch: str) -> int:
    try:
        base_tag, moved = check_support_line(root, branch)
        if moved:
            raise _moved_error(branch, base_tag, moved, "A support line takes no store migration.")
    except ReleaseTagError as exc:
        print(exc, file=sys.stderr)
        return 1
    print(f"{branch} keeps every stored format of {base_tag}")
    return 0


def _check_release_formats(root: Path, tag: str) -> None:
    base_tag, moved = check_release_formats(root, tag)
    if base_tag is None:
        print(f"{tag} is the first release of its line: no stored formats to compare")
        return
    if moved:
        rule = f"A patch release keeps the stored formats of {base_tag}: a store change ships in a minor release."
        raise _moved_error(tag, base_tag, moved, rule)
    print(f"{tag} keeps every stored format of {base_tag}")


def _decide_latest(kind: ReleaseKind, repo: str | None) -> bool:
    if kind.is_prerelease:
        return False
    tag = f"v{kind.version}"
    # A cannot-tell answer is an annotation: it also keeps the release off
    # the MCP Registry, which publishes only the Latest release.
    if not repo:
        print("::warning::No repository to read release tags from: not marked Latest")
        return False
    tags = fetch_release_tags(repo)
    if tags is None:
        print(f"::warning::Could not read the tags of {repo}: {tag} is not marked Latest")
        return False
    if tag not in tags:
        print(f"::warning::The tags of {repo} do not include {tag}: not marked Latest")
        return False
    if not is_latest_release(kind, tags):
        print(f"Below the newest release tag v{newest_final_release(tags)}: not marked Latest")
        return False
    print(f"At or above every release tag of {repo}: marked Latest")
    return True


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.support_line:
        return _main_support_line(args.repo_root, args.support_line)
    if not args.tag:
        print("No release tag given: pass --tag or set RELEASE_TAG", file=sys.stderr)
        return 1
    try:
        kind = classify_release(args.tag, read_package_version(args.package_init))
        label = "a pre-release" if kind.is_prerelease else "a final release"
        print(f"Release tag {args.tag} matches package version {kind.version}, {label}")
        if args.check_stored_formats:
            _check_release_formats(args.repo_root, args.tag)
        if args.check_ancestry:
            print(f"{args.tag} is on {check_tag_ancestry(args.repo_root, args.tag, args.repo)}")
    except ReleaseTagError as exc:
        print(exc, file=sys.stderr)
        return 1
    latest = None if args.no_latest else _decide_latest(kind, args.repo)
    _write_step_output(kind, latest=latest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
