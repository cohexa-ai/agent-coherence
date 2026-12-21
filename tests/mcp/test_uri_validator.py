"""Unit 3 — URI→coordinator-key validation (traversal + TOCTOU guard).

The validator front-runs the adapter: it turns a client path into a safe
workspace-relative key, or rejects it. Coverage: the happy normalisation, the
dotfile-preservation regression (removeprefix vs lstrip), traversal/absolute/
control/backslash rejection, the `.coherence/**` info-disclosure surface, and
real symlink escapes (file + dir), with a within-root symlink allowed.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

import ccs.adapters.claude_code.state_dir as state_dir
from ccs.core.exceptions import WORKSPACE_STATE_FILE_LINK_KIND, WorkspacePathRefused
from ccs.mcp.uri import UriValidationError, resolve_link_key, validate_uri

_RESOLVED_STATE_TEXT = "path resolves into coordinator state (.coherence/**) via a symlink"
_KEY_STATE_TEXT = "path targets coordinator state (.coherence/**) and is not a user artifact"

# --- happy + canonicalisation ------------------------------------------------


@pytest.mark.parametrize(
    "uri, expected",
    [
        ("data/notes.md", "data/notes.md"),
        ("./data/x", "data/x"),  # leading './' stripped
        ("data//notes.md", "data/notes.md"),  # repeated slash canonicalised
        ("data/sub/", "data/sub"),  # trailing slash canonicalised
        # The kernel opens these as the name with its '.' segments and extra
        # slashes dropped, so they key that same file.
        (".//data/x", "data/x"),
        ("././data/x", "data/x"),
        ("data/./x", "data/x"),
    ],
)
def test_valid_uri_normalises_to_key(tmp_path: Path, uri: str, expected: str) -> None:
    assert validate_uri(uri, root=tmp_path) == expected


@pytest.mark.parametrize("uri", [".env", "subdir/.env", "a/.gitignore"])
def test_dotfiles_preserved_exactly(tmp_path: Path, uri: str) -> None:
    """The removeprefix-not-lstrip regression: a dotfile must NOT lose its dot
    (lstrip('./') would turn '.env' into 'env', silently untracking it)."""
    assert validate_uri(uri, root=tmp_path) == uri


# --- rejection: traversal / absolute / control / backslash -------------------


@pytest.mark.parametrize(
    "uri",
    [
        "../escape",
        "a/../../escape",
        "/abs/path",
        "\\windows\\path",  # leading backslash
        "..\\escape",  # backslash traversal
        "data/\x00bad",  # NUL control char
        "data/\x1bbad",  # ESC control char
        "data/\x7fbad",  # DEL control char
        "",  # empty
    ],
)
def test_unsafe_uri_rejected(tmp_path: Path, uri: str) -> None:
    with pytest.raises(UriValidationError):
        validate_uri(uri, root=tmp_path)


def test_non_string_uri_rejected(tmp_path: Path) -> None:
    with pytest.raises(UriValidationError):
        validate_uri(42, root=tmp_path)  # type: ignore[arg-type]


def test_overlong_uri_rejected(tmp_path: Path) -> None:
    with pytest.raises(UriValidationError):
        validate_uri("a/" * 700, root=tmp_path)  # exceeds MAX_PATH_LEN (1024)


# --- rejection: .coherence/** info-disclosure surface ------------------------


@pytest.mark.parametrize(
    "uri",
    [
        ".coherence",
        ".coherence/state.db",
        ".coherence/state.db-wal",
        ".coherence/server.pid",
        ".coherence/hook.secret",
        ".coherence/tracked.yaml",
        ".coherence/ignored.yaml",
        ".coherence/strict_mode.yaml",
        ".coherence/audit.log",
        "./.coherence/state.db",
        ".//.coherence/state.db",
        ".COHERENCE/state.db",  # case-variant maps to the same dir on case-insensitive FS
    ],
)
def test_coherence_state_paths_rejected(tmp_path: Path, uri: str) -> None:
    with pytest.raises(UriValidationError):
        validate_uri(uri, root=tmp_path)


@pytest.mark.parametrize("uri", ["data/.coherence/x", "data/.Coherence/hook.secret", "a/b/.COHERENCE", "a/.coherence"])
def test_a_state_directory_below_the_root_is_refused_in_any_letter_case(tmp_path: Path, uri: str) -> None:
    """A ``.coherence`` at any depth may hold another coordinator's state, so
    every component is held to the rule, not only the first."""
    with pytest.raises(UriValidationError) as refused:
        validate_uri(uri, root=tmp_path)

    assert str(refused.value) == _KEY_STATE_TEXT


def test_a_link_to_a_state_directory_below_the_root_is_refused(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    (ws / "data").mkdir(parents=True)
    (ws / "sub" / ".CoHerence").mkdir(parents=True)
    (ws / "sub" / ".CoHerence" / "hook.secret").write_text("secret")
    (ws / "data" / "lnk").symlink_to("../sub/.CoHerence", target_is_directory=True)

    with pytest.raises(UriValidationError) as refused:
        validate_uri("data/lnk/hook.secret", root=ws)

    assert str(refused.value) == _RESOLVED_STATE_TEXT


# --- symlink escapes (real filesystem) ---------------------------------------


def test_symlink_out_file_rejected(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("secret")
    (ws / "link.txt").symlink_to(outside)
    with pytest.raises(UriValidationError):
        validate_uri("link.txt", root=ws)


def test_symlink_out_dir_rejected(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    (outside_dir / "f.txt").write_text("x")
    (ws / "sub").symlink_to(outside_dir, target_is_directory=True)
    with pytest.raises(UriValidationError):
        validate_uri("sub/f.txt", root=ws)


def test_symlink_within_root_allowed(tmp_path: Path) -> None:
    """A symlink whose target stays INSIDE root is contained → allowed. The
    validator's security job is preventing ESCAPE; the within-root
    version-tracking ambiguity is out of v1 scope. (Note: a regular file swapped
    for an out-of-root symlink AFTER validation is the accepted same-uid TOCTOU
    residual — O_NOFOLLOW adapter open is v1.1.)"""
    ws = tmp_path / "ws"
    (ws / "data").mkdir(parents=True)
    (ws / "data" / "real.txt").write_text("x")
    (ws / "data" / "alias.txt").symlink_to(ws / "data" / "real.txt")
    assert validate_uri("data/alias.txt", root=ws) == "data/alias.txt"


# --- a link resolved to the file it names, as a volume's read resolves it ------


def _workspace_with_a_real_file(tmp_path: Path) -> Path:
    ws = tmp_path / "ws"
    (ws / "data").mkdir(parents=True)
    (ws / "data" / "real.txt").write_text("x")
    return ws


def test_a_link_inside_the_root_resolves_to_the_file_it_names(tmp_path: Path) -> None:
    ws = _workspace_with_a_real_file(tmp_path)
    (ws / "data" / "alias.txt").symlink_to("real.txt")
    (ws / "sub").symlink_to(ws / "data", target_is_directory=True)

    assert resolve_link_key("data/alias.txt", root=ws) == "data/real.txt"
    assert resolve_link_key("sub/real.txt", root=ws) == "data/real.txt"


def test_a_path_with_no_link_resolves_to_itself_whether_or_not_it_exists(tmp_path: Path) -> None:
    ws = _workspace_with_a_real_file(tmp_path)

    assert resolve_link_key("data/real.txt", root=ws) == "data/real.txt"
    assert resolve_link_key("data/new.txt", root=ws) == "data/new.txt"


def test_a_root_reached_through_a_link_resolves_relative_to_the_real_root(tmp_path: Path) -> None:
    """The volume resolves its own root first, so a key is relative to the
    real directory, not to the link the root was named by."""
    ws = _workspace_with_a_real_file(tmp_path)
    (ws / "data" / "alias.txt").symlink_to("real.txt")
    (tmp_path / "ws-link").symlink_to(ws, target_is_directory=True)

    assert resolve_link_key("data/alias.txt", root=tmp_path / "ws-link") == "data/real.txt"


@pytest.mark.parametrize("target", ["../.coherence/hook.secret", ".."])
def test_a_link_into_coordinator_state_or_onto_the_root_is_refused_once_resolved(
    tmp_path: Path, target: str
) -> None:
    """``validate_uri`` checks the name the client sent; a link inside the
    root can still lead into ``.coherence/`` or onto the root itself, so the
    resolved name is checked again."""
    ws = _workspace_with_a_real_file(tmp_path)
    (ws / ".coherence").mkdir()
    (ws / "data" / "c.md").symlink_to(target)

    with pytest.raises(UriValidationError):
        resolve_link_key("data/c.md", root=ws)


@pytest.mark.parametrize(
    "links", [{"loop.md": "loop.md"}, {"a.md": "b.md", "b.md": "a.md"}], ids=["self", "two-link-cycle"]
)
def test_a_link_that_loops_is_refused_with_fixed_text_on_every_python(tmp_path: Path, links: dict) -> None:
    """``Path.resolve`` raises ``RuntimeError`` naming the absolute path on
    some versions and returns the link on others; either would leave a tool
    with no typed answer, so a loop is the one refusal everywhere."""
    ws = _workspace_with_a_real_file(tmp_path)
    for name, target in links.items():
        (ws / "data" / name).symlink_to(target)
    first = f"data/{next(iter(links))}"

    with pytest.raises(UriValidationError) as refused:
        resolve_link_key(validate_uri(first, root=ws), root=ws)

    assert str(refused.value) == "path is a symlink loop"


def test_a_dangling_link_resolves_to_the_name_it_points_at(tmp_path: Path) -> None:
    """A link to a file not written yet is not a loop: it names that file."""
    ws = _workspace_with_a_real_file(tmp_path)
    (ws / "data" / "next.md").symlink_to("later.md")

    assert resolve_link_key("data/next.md", root=ws) == "data/later.md"


def test_new_nonexistent_file_allowed(tmp_path: Path) -> None:
    """A write target that does not exist yet validates (realpath resolves the
    existing prefix and stays within root)."""
    assert validate_uri("data/brand_new.txt", root=tmp_path) == "data/brand_new.txt"


def test_symlink_to_coherence_dir_rejected(tmp_path: Path) -> None:
    """A within-root symlink whose target RESOLVES into .coherence must be rejected
    even though its key (parts[0]) is not '.coherence' and it stays within root —
    otherwise the coordinator secret/state is readable through the symlink."""
    ws = tmp_path / "ws"
    ws.mkdir()
    coherence = ws / ".coherence"
    coherence.mkdir()
    (coherence / "hook.secret").write_text("secret")
    (ws / "data").symlink_to(coherence, target_is_directory=True)
    with pytest.raises(UriValidationError):
        validate_uri("data/hook.secret", root=ws)


@pytest.mark.parametrize("state_exists", [True, False], ids=["state-present", "state-not-yet-made"])
@pytest.mark.parametrize(
    ("link", "target", "uri", "refusal"),
    [
        ("data/upper.md", "../.COHERENCE/hook.secret", "data/upper.md", _RESOLVED_STATE_TEXT),
        ("data/mixed.md", "../.Coherence/tracked.yaml", "data/mixed.md", _RESOLVED_STATE_TEXT),
        ("state", ".COHERENCE", "state/hook.secret", _RESOLVED_STATE_TEXT),
        ("self", ".", "self/.COHERENCE/hook.secret", _KEY_STATE_TEXT),
        ("up", "..", "up/ws/.Coherence/hook.secret", _KEY_STATE_TEXT),
        ("data/abs.md", "{ws}/.Coherence/hook.secret", "data/abs.md", _RESOLVED_STATE_TEXT),
    ],
    ids=["file-upper", "file-mixed", "directory", "link-to-root", "link-above-root", "absolute"],
)
def test_a_link_into_coordinator_state_is_refused_in_any_letter_case(
    tmp_path: Path, state_exists: bool, link: str, target: str, uri: str, refusal: str
) -> None:
    """A key naming ``.coherence`` is refused in any letter case, because a
    case-insensitive disk maps every spelling to the one directory; the name a
    link resolves to is held to the same rule. Before the directory exists, a
    write through such a link would create it. A key that itself carries the
    state name, at any depth, is refused before its links are resolved."""
    ws = tmp_path / "ws"
    (ws / "data").mkdir(parents=True)
    if state_exists:
        (ws / ".coherence").mkdir()
        (ws / ".coherence" / "hook.secret").write_text("secret")
    (ws / link).symlink_to(target.format(ws=ws.resolve()))

    with pytest.raises(UriValidationError) as refused:
        validate_uri(uri, root=ws)

    assert str(refused.value) == refusal


@pytest.mark.parametrize("target", ["../.coherence-notes/plan.md", "../coherence/plan.md", "../notes/.COHERENCE.md"])
def test_a_link_to_a_name_that_only_resembles_coordinator_state_is_allowed(tmp_path: Path, target: str) -> None:
    """Only a component that is ``.coherence`` in some letter case is state; a
    neighbour with a similar name is an ordinary workspace file."""
    ws = tmp_path / "ws"
    (ws / "data").mkdir(parents=True)
    (ws / "data" / "alias.md").symlink_to(target)

    assert validate_uri("data/alias.md", root=ws) == "data/alias.md"


# --- another name for a state file --------------------------------------------


@pytest.fixture
def linked_workspace(tmp_path: Path) -> Path:
    """A workspace with one state file and one ordinary file."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "hook.secret").write_bytes(b"state")
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "a.md").write_bytes(b"workspace")
    return tmp_path


_STATE_FILE_LINK_TEXT = str(WorkspacePathRefused(WORKSPACE_STATE_FILE_LINK_KIND))


@pytest.mark.parametrize("uri", ["data/t.md", "data/lnk"])
def test_another_name_for_a_state_file_is_refused_with_the_volume_text(linked_workspace: Path, uri: str) -> None:
    """Named directly, or through a link that leads to it."""
    os.link(linked_workspace / ".coherence" / "hook.secret", linked_workspace / "data" / "t.md")
    os.symlink("t.md", linked_workspace / "data" / "lnk")

    with pytest.raises(UriValidationError) as refused:
        validate_uri(uri, root=linked_workspace)

    assert str(refused.value) == _STATE_FILE_LINK_TEXT
    assert refused.value.__context__ is None


def test_an_ordinary_hard_linked_file_or_a_missing_one_is_a_key(linked_workspace: Path) -> None:
    os.link(linked_workspace / "data" / "a.md", linked_workspace / "data" / "b.md")

    assert validate_uri("data/b.md", root=linked_workspace) == "data/b.md"
    assert validate_uri("data/new.md", root=linked_workspace) == "data/new.md"


def test_a_file_with_one_name_is_never_compared(linked_workspace: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def no_listing(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("the state directory was listed")

    monkeypatch.setattr(state_dir.os, "scandir", no_listing)

    assert validate_uri("data/a.md", root=linked_workspace) == "data/a.md"


def test_a_resolved_link_key_is_checked_for_another_name_too(linked_workspace: Path) -> None:
    os.link(linked_workspace / ".coherence" / "hook.secret", linked_workspace / "data" / "t.md")
    os.symlink("t.md", linked_workspace / "data" / "lnk")

    with pytest.raises(UriValidationError, match="hard link"):
        resolve_link_key("data/lnk", root=linked_workspace)
