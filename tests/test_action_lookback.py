# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-action-lookback``: exit codes, the counts it reports, and what it never shows.

Every fixture value (operation ID, record key, input name, outcome, version)
carries the prefix ``zq-``, which no report field or message contains, so a
search for the prefix finds any value that leaked. Leak checks bind the search
to a boolean before asserting, so a failure message never prints what leaked.
"""

from __future__ import annotations

import errno
import io
import json
import os
import signal
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import pytest

from ccs.cli import action_lookback as lookback

REPO = Path(__file__).resolve().parents[1]
PROG = "agent-coherence-action-lookback"
ACTIONS_HEADER = "operation_id,record_key,decided_at,fired_at,outcome\n"
CHANGES_HEADER = "input,record_key,changed_at,version\n"
SMALL_ACTIONS = ACTIONS_HEADER + "zq-op-1,zq-acct-1,2026-01-10T10:00:00Z,2026-01-10T11:00:00Z,zq-sent-1\n"
SMALL_CHANGES = CHANGES_HEADER + "zq-limit,zq-acct-1,2026-01-10T10:30:00Z,zq-v-1\n"
SPAN = ["--history-since", "2026-01-01T00:00:00Z", "--history-until", "2026-02-01T00:00:00Z"]


def _write(path: Path, content: str | bytes, *, bom: bool = False, crlf: bool = False) -> Path:
    if isinstance(content, str):
        content = (content.replace("\n", "\r\n") if crlf else content).encode("utf-8")
    path.write_bytes((b"\xef\xbb\xbf" if bom else b"") + content)
    return path


def _files(tmp_path: Path, actions: str | bytes = SMALL_ACTIONS, changes: str | bytes = SMALL_CHANGES) -> list[str]:
    actions_path = _write(tmp_path / "actions.csv", actions)
    changes_path = _write(tmp_path / "changes.csv", changes)
    return ["--actions", str(actions_path), "--changes", str(changes_path)]


def _run(capsys: pytest.CaptureFixture[str], argv: list[str]) -> tuple[int, str, str]:
    try:
        code = lookback.main(argv)
    except SystemExit as exc:
        code = exc.code
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def _assert_no_fixture_value(*texts: str) -> None:
    leaked = any("zq-" in text for text in texts)
    assert not leaked, "a fixture value reached stdout or stderr"


def _assert_stderr(err: str, expected: str) -> None:
    matches = err == f"{PROG}: {expected}\n"
    assert matches, f"stderr is not the fixed message {expected!r}"


# --- usage errors -------------------------------------------------------------------------------


@pytest.mark.parametrize("extra", [
    pytest.param([], id="no-input-declared"),
    pytest.param(["--input", "zq-limit", "--history-since", "2026-01-01T00:00:00Z"], id="since-without-until"),
    pytest.param(["--input", "zq-limit", "--history-until", "2026-02-01T00:00:00Z"], id="until-without-since"),
    pytest.param(["--input", "zq-limit", "--history-since", "soon", "--history-until", "2026-02-01T00:00:00Z"],
                 id="unparseable-since"),
    pytest.param(["--input", "zq-limit", "--global-input", "zq-limit"], id="one-name-under-both-flags"),
    pytest.param(["--input", "zq-limit", "--input", " zq-limit "], id="one-name-declared-twice"),
    pytest.param(["--input", " "], id="empty-name"),
    pytest.param(["--input", "zq-limit", "--incl"], id="abbreviated-flag"),
    pytest.param(["--input", "zq-limit", "--history-since", "0001-01-01T00:00:00+01:00",
                  "--history-until", "2026-02-01T00:00:00Z"], id="since-with-no-utc-form"),
    pytest.param(["--input", "zq-limit", "--history-since", "2026-01-01T00:00:00",
                  "--history-until", "2026-02-01T00:00:00Z"], id="since-without-offset"),
    pytest.param(["--input", "zq-limit", "zq-stray"], id="stray-value"),
    pytest.param(["zq-first", "--input", "zq-limit"], id="stray-value-first"),
    pytest.param(["--input", "zq-limit", "--", "zq-stray"], id="stray-value-after-double-dash"),
    pytest.param(["--input", "zq-limit", "--include-names=zq-yes"], id="value-for-a-flag-that-takes-none"),
    pytest.param(["--input", "zq-limit", "--zq-flag=zq-value"], id="unknown-flag-with-a-value"),
    pytest.param(["--inp=zq-limit"], id="abbreviated-flag-with-a-value"),
    pytest.param(["--input", "zq-limit", "-zq-x"], id="unknown-short-flag"),
])
def test_usage_errors_exit_2_with_nothing_on_stdout(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], extra: list[str],
) -> None:
    code, out, err = _run(capsys, _files(tmp_path) + extra)
    assert code == 2
    is_empty = out == ""
    assert is_empty, "stdout is not empty"
    _assert_no_fixture_value(err)


@pytest.mark.parametrize(("extra", "reason"), [
    pytest.param(["--input", "zq-limit", "zq-stray"], "unrecognized arguments", id="stray-value"),
    pytest.param(["--input", "zq-limit", "--zq-flag=zq-value"], "unrecognized arguments", id="unknown-flag"),
    pytest.param(["--input", "zq-limit", "--include-names=zq-yes"], "argument --include-names: invalid value",
                 id="value-for-a-flag-that-takes-none"),
    pytest.param([], "declare at least one input with --input or --global-input", id="own-message"),
    pytest.param(["--input"], "argument --input: expected one argument", id="flag-without-its-value"),
    pytest.param(["--input", "zq-limit", "--history-since", "soon", "--history-until", "2026-02-01T00:00:00Z"],
                 "argument --history-since: not a time with an offset, such as 2026-01-01T00:00:00Z",
                 id="span-flag-type-error"),
])
def test_a_usage_error_names_flags_but_never_a_typed_value(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], extra: list[str], reason: str,
) -> None:
    code, out, err = _run(capsys, _files(tmp_path) + extra)
    assert code == 2
    assert out == ""
    matches = err.splitlines()[-1] == f"{PROG}: error: {reason}"
    assert matches, f"the usage error is not {reason!r}"


def test_a_usage_error_prints_the_usage_then_one_error_line(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, _, err = _run(capsys, _files(tmp_path) + ["--input", "zq-limit", "zq-stray"])
    assert code == 2
    is_argparse_layout = err == lookback._parser().format_usage() + f"{PROG}: error: unrecognized arguments\n"
    assert is_argparse_layout, "a usage error does not print the usage, then one error line"


def test_a_missing_required_flag_is_named(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, err = _run(capsys, ["--input", "zq-limit"])
    assert code == 2
    assert out == ""
    matches = err.splitlines()[-1] == f"{PROG}: error: the following arguments are required: --actions, --changes"
    assert matches, "the usage error does not name the missing flags"


def test_span_flags_accept_every_offset_form(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    span = ["--history-since", "2026-01-01 00:00:00-05", "--history-until", "2026-02-01T00:00+0000"]
    code, out, err = _run(capsys, _files(tmp_path) + ["--input", "zq-limit"] + span)
    assert code == 0
    assert err == ""


def test_the_console_script_is_declared() -> None:
    project = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["scripts"][PROG] == "ccs.cli.action_lookback:console_main"


# --- unreadable input files ---------------------------------------------------------------------


HEADERLESS_ACTIONS = "zq-op-1,zq-acct-1,2026-01-10T10:00:00Z,2026-01-10T11:00:00Z,zq-sent-1\n"
UNTERMINATED_QUOTE = (ACTIONS_HEADER
                      + "zq-op-1,zq-acct-1,2026-01-10T10:00:00Z,2026-01-10T11:00:00Z,zq-sent-1\n"
                      + 'zq-op-2,"zq-acct-2,2026-01-11T10:00:00Z,2026-01-11T11:00:00Z,zq-sent-2\n'
                      + "zq-op-3,zq-acct-3,2026-01-12T10:00:00Z,2026-01-12T11:00:00Z,zq-sent-3\n"
                      + "zq-op-4,zq-acct-4,2026-01-13T10:00:00Z,2026-01-13T11:00:00Z,zq-sent-4\n")


@pytest.mark.parametrize(("actions", "changes", "expected"), [
    pytest.param(
        "operation_id,record_key,decided_at,fired_at\n".encode() + b"zq-op-1,zq-caf\xe9,x,y\n", SMALL_CHANGES,
        "actions file: is not UTF-8 text", id="latin-1-bytes"),
    pytest.param(HEADERLESS_ACTIONS, SMALL_CHANGES, "actions file: has no operation_id column", id="no-header-row"),
    pytest.param(SMALL_ACTIONS, "input,record_key\nzq-limit,zq-acct-1\n", "changes file: has no changed_at column",
                 id="changes-column-missing"),
    pytest.param("operation_id,record_key,decided_at,fired_at,Record_Key\n", SMALL_CHANGES,
                 "actions file: repeats a header name", id="repeated-header"),
    pytest.param(SMALL_ACTIONS + "zq-op-2,zq-acct-2,2026-01-11T10:00:00Z\n", SMALL_CHANGES,
                 "actions file: has a row with the wrong number of fields at line 3", id="short-row"),
    pytest.param(SMALL_ACTIONS, CHANGES_HEADER + "zq-limit,zq-acct-1,2026-01-10T10:30:00Z,zq-v-1,zq-extra\n",
                 "changes file: has a row with the wrong number of fields at line 2", id="long-row"),
    pytest.param(UNTERMINATED_QUOTE, SMALL_CHANGES, "actions file: has malformed CSV quoting at line 5",
                 id="unterminated-quote"),
    pytest.param("operation_id,record_key,decided_at,fired_at,payload\n"
                 + "zq-op-1,zq-acct-1,2026-01-10T10:00:00Z,2026-01-10T11:00:00Z," + "x" * 200_000 + "\n",
                 SMALL_CHANGES, "actions file: has a field longer than the CSV field limit at line 2",
                 id="field-over-the-limit"),
])
def test_an_unreadable_file_exits_4_naming_its_role_and_a_fixed_reason(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], actions: str | bytes, changes: str, expected: str,
) -> None:
    code, out, err = _run(capsys, _files(tmp_path, actions, changes) + ["--input", "zq-limit"])
    assert code == 4
    is_empty = out == ""
    assert is_empty, "stdout is not empty"
    _assert_no_fixture_value(err)
    _assert_stderr(err, expected)


def test_a_missing_actions_file_exits_4(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    argv = _files(tmp_path) + ["--input", "zq-limit"]
    argv[1] = str(tmp_path / "absent.csv")
    code, out, err = _run(capsys, argv)
    assert code == 4
    assert out == ""
    _assert_stderr(err, "actions file: cannot be read")


def test_a_directory_given_as_the_changes_file_exits_4(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    argv = _files(tmp_path) + ["--input", "zq-limit"]
    argv[3] = str(tmp_path)
    code, out, err = _run(capsys, argv)
    assert code == 4
    assert out == ""
    _assert_stderr(err, "changes file: cannot be read")


def test_a_trailing_blank_line_is_skipped(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    flags = ["--input", "zq-limit"] + SPAN
    (tmp_path / "plain").mkdir()
    (tmp_path / "padded").mkdir()
    code, plain, _ = _run(capsys, _files(tmp_path / "plain", SMALL_ACTIONS) + flags)
    assert code == 0
    code, padded, err = _run(capsys, _files(tmp_path / "padded", SMALL_ACTIONS + "\r\n") + flags)
    assert code == 0
    assert err == ""
    assert padded == plain


@pytest.mark.parametrize("role", ["actions", "changes"])
@pytest.mark.parametrize(("lead", "bom"), [
    pytest.param("\n", False, id="blank-line"),
    pytest.param("\r\n", False, id="crlf-blank-line"),
    pytest.param("\n\n", False, id="two-blank-lines"),
    pytest.param("\n", True, id="blank-line-after-a-byte-order-mark"),
])
def test_blank_lines_before_the_header_are_skipped(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], role: str, lead: str, bom: bool,
) -> None:
    flags = ["--input", "zq-limit"] + SPAN
    (tmp_path / "plain").mkdir()
    (tmp_path / "padded").mkdir()
    code, plain, _ = _run(capsys, _files(tmp_path / "plain") + flags)
    assert code == 0
    padded_files = _files(tmp_path / "padded")
    original = SMALL_ACTIONS if role == "actions" else SMALL_CHANGES
    _write(tmp_path / "padded" / f"{role}.csv", lead + original, bom=bom)
    code, padded, err = _run(capsys, padded_files + flags)
    assert code == 0
    assert err == ""
    assert padded == plain


def test_a_bad_row_after_a_leading_blank_line_names_its_own_line(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    actions = "\n" + SMALL_ACTIONS + "zq-op-2,zq-acct-2,2026-01-11T10:00:00Z\n"
    code, out, err = _run(capsys, _files(tmp_path, actions) + ["--input", "zq-limit"])
    assert code == 4
    assert out == ""
    _assert_stderr(err, "actions file: has a row with the wrong number of fields at line 4")


def test_a_first_line_of_spaces_is_a_row_and_is_read_as_the_header(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    code, out, err = _run(capsys, _files(tmp_path, "   \n" + SMALL_ACTIONS) + ["--input", "zq-limit"])
    assert code == 4
    assert out == ""
    _assert_stderr(err, "actions file: has no operation_id column")


def test_blank_header_cells_name_columns_that_are_not_used(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    actions = ("operation_id,record_key,decided_at,fired_at,,\n"
               "zq-op-1,zq-acct-1,2026-01-10T10:00:00Z,2026-01-10T11:00:00Z,,\n")
    changes = "input,,record_key,,changed_at\nzq-limit,zq-x,zq-acct-1,zq-y,2026-01-10T10:30:00Z\n"
    report = _report(capsys, _files(tmp_path, actions, changes) + ["--input", "zq-limit"] + SPAN)
    assert report["inputs"][0]["changed"] == 1


# --- internal errors ----------------------------------------------------------------------------


def test_an_internal_error_exits_1_naming_only_the_error_type(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(_report: object) -> str:
        raise RuntimeError("zq-acct-1")

    monkeypatch.setattr(lookback, "_render", fail)
    code, out, err = _run(capsys, _files(tmp_path) + ["--input", "zq-limit"])
    assert code == 1
    is_empty = out == ""
    assert is_empty, "stdout is not empty"
    _assert_no_fixture_value(err)
    _assert_stderr(err, "internal error (RuntimeError)")


# --- closed streams and Ctrl-C, in a child process ----------------------------------------------

# A closed stdout, a reader that left and an interrupt act at interpreter exit, which an in-process call to
# ``main`` never reaches. The child runs the function pyproject declares for the command.
CONSOLE_RUN = r"""
import importlib, sys
sys.path.insert(0, sys.argv.pop(1))
module, _, name = sys.argv.pop(1).partition(":")
sys.exit(getattr(importlib.import_module(module), name)())
"""
# A runner started with SIGINT ignored, such as a background job, passes that on, and Python then installs no
# interrupt handler, so the child would ignore the signal. This installs the handler a start from a terminal gets.
WITH_INTERRUPT_HANDLER = "import signal\nsignal.signal(signal.SIGINT, signal.default_int_handler)\n"
POSIX_ONLY = pytest.mark.skipif(os.name != "posix", reason="closes descriptors with a POSIX shell and sends SIGINT")


def _console_argv(argv: list[str], prelude: str = "") -> list[str]:
    entry = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))["project"]["scripts"][PROG]
    return [sys.executable, "-I", "-S", "-B", "-c", prelude + CONSOLE_RUN, str(REPO / "src"), entry, *argv]


def _with_closed(fd: int, argv: list[str]) -> list[str]:
    return ["/bin/sh", "-c", f'exec "$@" {fd}>&-', "sh", *argv]


@POSIX_ONLY
def test_a_closed_stdout_exits_1_with_one_fixed_line(tmp_path: Path) -> None:
    argv = _console_argv(_files(tmp_path) + ["--input", "zq-limit"])
    result = subprocess.run(_with_closed(1, argv), stderr=subprocess.PIPE, text=True, timeout=120)
    assert result.returncode == 1
    _assert_stderr(result.stderr, "cannot write the report to stdout")


@POSIX_ONLY
def test_a_reader_that_left_before_the_report_exits_1_with_one_fixed_line(tmp_path: Path) -> None:
    read_end, write_end = os.pipe()
    os.close(read_end)
    try:
        child = subprocess.Popen(_console_argv(_files(tmp_path) + ["--input", "zq-limit"]), stdout=write_end,
                                 stderr=subprocess.PIPE, text=True)
    finally:
        os.close(write_end)
    try:
        _, err = child.communicate(timeout=120)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    assert child.returncode == 1
    _assert_stderr(err, "cannot write the report to stdout")


@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_help_exits_0_with_only_the_help_text_on_stdout(capsys: pytest.CaptureFixture[str], flag: str) -> None:
    code, out, err = _run(capsys, [flag])
    assert code == 0
    assert out == lookback._parser().format_help()
    assert err == ""


@POSIX_ONLY
@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_help_whose_reader_left_exits_0_with_nothing_on_stderr(flag: str) -> None:
    """argparse drops the write error, but the bytes stay buffered, and Python's flush of them at exit would
    end the run with 120."""
    read_end, write_end = os.pipe()
    os.close(read_end)
    try:
        result = subprocess.run(_console_argv([flag]), stdout=write_end, stderr=subprocess.PIPE, text=True,
                                timeout=120)
    finally:
        os.close(write_end)
    assert (result.returncode, result.stderr) == (0, "")


@POSIX_ONLY
@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_help_with_stdout_closed_exits_0_with_nothing_on_stderr(flag: str) -> None:
    result = subprocess.run(_with_closed(1, _console_argv([flag])), stderr=subprocess.PIPE, text=True, timeout=120)
    assert (result.returncode, result.stderr) == (0, "")


def test_print_help_to_a_given_stream_writes_there(capsys: pytest.CaptureFixture[str]) -> None:
    given = io.StringIO()
    lookback._parser().print_help(given)
    assert given.getvalue() == lookback._parser().format_help()
    assert capsys.readouterr().out == ""


@POSIX_ONLY
def test_a_closed_stderr_keeps_stdout_empty_when_a_file_cannot_be_read(tmp_path: Path) -> None:
    actions = SMALL_ACTIONS + "zq-op-2,zq-acct-2,2026-01-11T10:00:00Z\n"
    argv = _console_argv(_files(tmp_path, actions) + ["--input", "zq-limit"])
    result = subprocess.run(_with_closed(2, argv), stdout=subprocess.PIPE, text=True, timeout=120)
    assert result.returncode == 4
    is_empty = result.stdout == ""
    assert is_empty, "stdout is not empty"


@POSIX_ONLY
@pytest.mark.parametrize(
    "extra",
    [["--input", "zq-limit", "zq-stray"], [], ["--input", "zq-limit", "--include-names=zq-yes"]],
    ids=["stray-value", "no-input", "value-for-a-flag-that-takes-none"],
)
def test_a_usage_error_with_stderr_closed_keeps_stdout_empty(tmp_path: Path, extra: list[str]) -> None:
    argv = _console_argv(_files(tmp_path) + extra)
    result = subprocess.run(_with_closed(2, argv), stdout=subprocess.PIPE, text=True, timeout=120)
    assert result.returncode == 2
    is_empty = result.stdout == ""
    assert is_empty, "stdout is not empty"


def _run_with_reader_gone(argv: list[str], streams: str) -> subprocess.CompletedProcess[str]:
    """Run ``argv`` with ``streams`` ("stderr" or "both") on a pipe whose reader left before the run."""
    read_end, write_end = os.pipe()
    os.close(read_end)
    stderr = subprocess.STDOUT if streams == "both" else write_end
    stdout = write_end if streams == "both" else subprocess.PIPE
    try:
        return subprocess.run(argv, stdout=stdout, stderr=stderr, text=True, timeout=120)
    finally:
        os.close(write_end)


@POSIX_ONLY
def test_a_reader_that_left_both_streams_exits_1(tmp_path: Path) -> None:
    # The shape of `command 2>&1 | head`: the failure line meets the same closed pipe as the report.
    result = _run_with_reader_gone(_console_argv(_files(tmp_path) + ["--input", "zq-limit"]), "both")
    assert result.returncode == 1


@POSIX_ONLY
@pytest.mark.parametrize(
    ("actions", "extra", "code"),
    [
        (SMALL_ACTIONS + "zq-op-2,zq-acct-2,2026-01-11T10:00:00Z\n", ["--input", "zq-limit"], 4),
        (SMALL_ACTIONS, ["--input", "zq-limit", "zq-stray"], 2),
    ],
    ids=["unreadable-file", "usage-error"],
)
def test_a_reader_that_left_stderr_keeps_the_exit_code(
    tmp_path: Path, actions: str, extra: list[str], code: int
) -> None:
    result = _run_with_reader_gone(_console_argv(_files(tmp_path, actions) + extra), "stderr")
    assert result.returncode == code
    is_empty = result.stdout == ""
    assert is_empty, "stdout is not empty"


def _open_once_read(fifo: Path, child: subprocess.Popen[str]) -> int:
    """Open ``fifo`` to write once ``child`` holds it open to read: from then on the child is inside the run."""
    deadline = time.monotonic() + 60
    while True:
        try:
            return os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        except OSError as exc:  # ENXIO: no reader yet
            if exc.errno != errno.ENXIO or child.poll() is not None or time.monotonic() > deadline:
                raise
        time.sleep(0.01)


def _feed_until_read(writer: int) -> None:
    """Send empty lines, which the command skips, until the child has read some of them. Until its first read the
    child is still opening the file, and Python can drop an interrupt that lands in the codec import there."""
    unsent, deadline = 4 * 65536, time.monotonic() + 60  # more than a pipe holds, so sending it all needs a reader
    while unsent:
        try:
            unsent -= os.write(writer, b"\n" * unsent)
        except BlockingIOError:
            assert time.monotonic() < deadline, "the child opened the file and never read it"
            time.sleep(0.01)


def _interrupt_a_run(tmp_path: Path, stderr: int) -> tuple[int, str, str | None]:
    """Send SIGINT to a run blocked inside the command; return its exit status, stdout and stderr."""
    # The actions file is a FIFO that never gets a header row, so the child waits on it until the signal.
    fifo = tmp_path / "actions.csv"
    os.mkfifo(fifo)
    changes = _write(tmp_path / "changes.csv", SMALL_CHANGES)
    argv = _console_argv(["--actions", str(fifo), "--changes", str(changes), "--input", "zq-limit"],
                         WITH_INTERRUPT_HANDLER)
    child = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=stderr, text=True)
    try:
        writer = _open_once_read(fifo, child)
        try:
            _feed_until_read(writer)
            child.send_signal(signal.SIGINT)
        finally:
            # A signal that lands just before a read blocks is handled only once that read returns, so end it.
            os.close(writer)
        out, err = child.communicate(timeout=120)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    return child.returncode, out, err


@POSIX_ONLY
def test_ctrl_c_prints_one_line_and_ends_the_run_by_sigint(tmp_path: Path) -> None:
    returncode, out, err = _interrupt_a_run(tmp_path, subprocess.PIPE)
    assert returncode == -signal.SIGINT
    assert out == ""
    _assert_stderr(err or "", "interrupted")


@POSIX_ONLY
def test_ctrl_c_ends_the_run_by_sigint_when_stderr_cannot_take_the_line(tmp_path: Path) -> None:
    read_end, write_end = os.pipe()
    os.close(read_end)
    try:
        returncode, out, _ = _interrupt_a_run(tmp_path, write_end)
    finally:
        os.close(write_end)
    assert returncode == -signal.SIGINT
    assert out == ""


# --- the known-answer fixture -------------------------------------------------------------------
#
# Every expected number below was derived by hand from the classification rules, row by row; none
# was produced by running the command. Actions (a1-a14, in file order):
#   a1  decided 10:00Z (written -0500), fired 11:00Z; limit row at 10:30Z     -> changed (limit)
#   a2  no limit row for its key, policy row elsewhere                         -> no input changed
#   a3  limit row exactly at fired_at                                          -> limit at a boundary
#   a4-a8  decided blank / fired blank / no offset / a key in a time column / fired before decided
#   a9  decided before the declared history starts                             -> both inputs: starts after
#   a10 same operation ID as a1; policy row at 09:00Z inside 08:00Z-09:30Z    -> changed (policy)
#   a11 identical to a2                                                        -> no input changed
#   a12 blank operation ID; a blank-key limit row inside its interval          -> limit: key missing
#   a13 its key has a limit row with a blank time                              -> limit: time unreadable
#   a14 fired after the declared history ends; its key holds a quoted comma    -> both inputs: ends before

KNOWN_ACTIONS = ACTIONS_HEADER + (
    "zq-op-1,zq-acct-1,2026-01-10T05:00:00-0500,2026-01-10T11:00:00Z,zq-sent-1\n"
    "zq-op-2,zq-acct-2,2026-01-11T10:00:00Z,2026-01-11T11:00:00Z,zq-sent-2\n"
    "zq-op-3,zq-acct-3,2026-01-12T10:00:00Z,2026-01-12T11:00:00Z,zq-sent-3\n"
    "zq-op-4,zq-acct-4,,2026-01-12T12:00:00Z,zq-sent-4\n"
    "zq-op-5,zq-acct-5,2026-01-12T13:00:00Z,,zq-sent-5\n"
    "zq-op-6,zq-acct-6,2026-01-13 10:00:00,2026-01-13T11:00:00Z,zq-sent-6\n"
    "zq-op-7,zq-acct-7,zq-acct-7,2026-01-13T12:00:00Z,zq-sent-7\n"
    "zq-op-8,zq-acct-8,2026-01-16T11:00:00Z,2026-01-16T10:00:00Z,zq-sent-8\n"
    "zq-op-9,zq-acct-9,2025-12-31T23:00:00Z,2026-01-01T01:00:00Z,zq-sent-9\n"
    "zq-op-1,zq-acct-1,2026-01-20T10:00:00+02:00,2026-01-20 09:30:00+00,zq-sent-10\n"
    "zq-op-2,zq-acct-2,2026-01-11T10:00:00Z,2026-01-11T11:00:00Z,zq-sent-2\n"
    ",zq-acct-12,2026-01-14T10:00:00Z,2026-01-14T11:00:00Z,zq-sent-12\n"
    "zq-op-13,zq-acct-13,2026-01-15T10:00:00Z,2026-01-15T11:00:00Z,zq-sent-13\n"
    'zq-op-14,"zq-acct,14",2026-01-31T23:00:00Z,2026-02-01T01:00:00Z,zq-sent-14\n'
)
KNOWN_CHANGES = CHANGES_HEADER + (
    "zq-limit,zq-acct-1,2026-01-10T10:30:00Z,zq-v-1\n"
    "zq-limit,zq-acct-3,2026-01-12T11:00:00Z,zq-v-2\n"
    "zq-policy,,2026-01-20T04:00:00-05,zq-v-3\n"
    "zq-limit,,2026-01-14T10:30:00Z,zq-v-4\n"
    "zq-limit,zq-acct-13,,zq-v-5\n"
    "zq-limit,zq-acct-99,2026-01-05T00:00:00Z,zq-v-6\n"
    "zq-other,zq-acct-2,2026-01-11T10:30:00Z,zq-v-7\n"
)
KNOWN_FLAGS = ["--input", "zq-limit", "--global-input", "zq-policy"]
NO_INPUT_REASONS = {
    "record_key_missing": 0, "history_not_declared": 0, "history_starts_after_decision": 0,
    "history_ends_before_fire": 0, "change_time_without_offset": 0, "change_time_unreadable": 0,
    "change_key_missing": 0, "change_at_boundary": 0,
}
EXPECTED_WITH_SPAN = {
    "format_version": 1,
    "actions": {
        "total": 14,
        "with_interval": 9,
        "fired_after_a_declared_input_changed": 2,
        "no_declared_input_changed": 2,
        "cannot_tell": 10,
        "cannot_tell_by_reason": {
            "decided_at_missing": 1, "fired_at_missing": 1, "timestamp_without_offset": 1,
            "timestamp_unreadable": 1, "fired_before_decided": 1, "input_cannot_tell": 5,
        },
        "first_fired_at": "2026-01-01T01:00:00Z",
        "last_fired_at": "2026-02-01T01:00:00Z",
    },
    "history": {"since": "2026-01-01T00:00:00Z", "until": "2026-02-01T00:00:00Z"},
    "inputs": [
        {
            "label": "input_1", "global": False, "change_rows": 5, "change_rows_matching_no_action": 1,
            "actions_with_a_change_row": 4, "changed": 1, "unchanged": 3, "cannot_tell": 5,
            "cannot_tell_by_reason": {
                **NO_INPUT_REASONS, "history_starts_after_decision": 1, "history_ends_before_fire": 1,
                "change_time_unreadable": 1, "change_key_missing": 1, "change_at_boundary": 1,
            },
        },
        {
            "label": "input_2", "global": True, "change_rows": 1, "change_rows_matching_no_action": None,
            "actions_with_a_change_row": None, "changed": 1, "unchanged": 6, "cannot_tell": 2,
            "cannot_tell_by_reason": {
                **NO_INPUT_REASONS, "history_starts_after_decision": 1, "history_ends_before_fire": 1,
            },
        },
    ],
    "change_rows_for_undeclared_inputs": 1,
    "repeats": {
        "operation_ids_fired_more_than_once": 2, "extra_fires": 2, "rows_without_operation_id": 1,
        "identical_rows": 1,
    },
}
EXPECTED_WITHOUT_SPAN = {
    **EXPECTED_WITH_SPAN,
    "actions": {
        **EXPECTED_WITH_SPAN["actions"],
        "no_declared_input_changed": 0,
        "cannot_tell": 12,
        "cannot_tell_by_reason": {**EXPECTED_WITH_SPAN["actions"]["cannot_tell_by_reason"], "input_cannot_tell": 7},
    },
    "history": None,
    "inputs": [
        {**EXPECTED_WITH_SPAN["inputs"][0], "unchanged": 0, "cannot_tell": 8,
         "cannot_tell_by_reason": {**NO_INPUT_REASONS, "history_not_declared": 8}},
        {**EXPECTED_WITH_SPAN["inputs"][1], "unchanged": 0, "cannot_tell": 8,
         "cannot_tell_by_reason": {**NO_INPUT_REASONS, "history_not_declared": 8}},
    ],
}


def _known_files(tmp_path: Path, actions: str = KNOWN_ACTIONS, changes: str = KNOWN_CHANGES) -> list[str]:
    actions_path = _write(tmp_path / "actions.csv", actions, bom=True, crlf=True)
    changes_path = _write(tmp_path / "changes.csv", changes)
    return ["--actions", str(actions_path), "--changes", str(changes_path)]


def _clean_run(capsys: pytest.CaptureFixture[str], argv: list[str]) -> str:
    code, out, err = _run(capsys, argv)
    assert code == 0
    is_empty = err == ""
    assert is_empty, "stderr is not empty"
    return out


def _report(capsys: pytest.CaptureFixture[str], argv: list[str]) -> dict:
    return json.loads(_clean_run(capsys, argv))


def _assert_invariants(report: dict) -> None:
    actions = report["actions"]
    classes = actions["fired_after_a_declared_input_changed"] + actions["no_declared_input_changed"]
    assert classes + actions["cannot_tell"] == actions["total"]
    assert sum(actions["cannot_tell_by_reason"].values()) == actions["cannot_tell"]
    for entry in report["inputs"]:
        assert entry["changed"] + entry["unchanged"] + entry["cannot_tell"] == actions["with_interval"]
        assert sum(entry["cannot_tell_by_reason"].values()) == entry["cannot_tell"]


@pytest.mark.parametrize(("span", "expected"), [
    pytest.param(SPAN, EXPECTED_WITH_SPAN, id="span-declared"),
    pytest.param([], EXPECTED_WITHOUT_SPAN, id="no-span"),
])
def test_the_known_answer_fixture_gives_the_hand_derived_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], span: list[str], expected: dict,
) -> None:
    out = _clean_run(capsys, _known_files(tmp_path) + KNOWN_FLAGS + span)
    assert json.loads(out) == expected
    assert out == json.dumps(expected, indent=2) + "\n"
    _assert_invariants(json.loads(out))


def test_rows_in_reverse_order_give_a_byte_identical_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def reverse(text: str) -> str:
        header, *rows = text.splitlines(keepends=True)
        return header + "".join(reversed(rows))

    (tmp_path / "forward").mkdir()
    (tmp_path / "reversed").mkdir()
    forward = _clean_run(capsys, _known_files(tmp_path / "forward") + KNOWN_FLAGS + SPAN)
    backward = _clean_run(capsys, _known_files(
        tmp_path / "reversed", reverse(KNOWN_ACTIONS), reverse(KNOWN_CHANGES)) + KNOWN_FLAGS + SPAN)
    assert backward == forward


def test_a_header_only_actions_file_reports_zero_actions(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = _report(capsys, _known_files(tmp_path, ACTIONS_HEADER) + KNOWN_FLAGS + SPAN)
    assert report["actions"] == {
        "total": 0, "with_interval": 0, "fired_after_a_declared_input_changed": 0, "no_declared_input_changed": 0,
        "cannot_tell": 0,
        "cannot_tell_by_reason": {
            "decided_at_missing": 0, "fired_at_missing": 0, "timestamp_without_offset": 0,
            "timestamp_unreadable": 0, "fired_before_decided": 0, "input_cannot_tell": 0,
        },
        "first_fired_at": None, "last_fired_at": None,
    }
    assert [(entry["changed"], entry["unchanged"], entry["cannot_tell"]) for entry in report["inputs"]] == [
        (0, 0, 0), (0, 0, 0)]
    _assert_invariants(report)


# --- one rule at a time -------------------------------------------------------------------------


def _input_reasons(report: dict, position: int = 0) -> dict[str, int]:
    entry = report["inputs"][position]
    found = {reason: count for reason, count in entry["cannot_tell_by_reason"].items() if count}
    for result in ("changed", "unchanged"):
        if entry[result]:
            found[result] = entry[result]
    return found


def _one_action(record_key: str, decided: str, fired: str, operation_id: str = "zq-op-1") -> str:
    return f"{operation_id},{record_key},{decided},{fired},zq-sent\n"


def _change(name: str, record_key: str, changed: str) -> str:
    return f"{name},{record_key},{changed},zq-v\n"


def _lookback(tmp_path: Path, capsys: pytest.CaptureFixture[str], actions: str, changes: str,
              flags: list[str]) -> dict:
    return _report(capsys, _files(tmp_path, ACTIONS_HEADER + actions, CHANGES_HEADER + changes) + flags)


BOTH_KINDS = [
    pytest.param("--input", "zq-limit", "zq-acct-1", id="per-record"),
    pytest.param("--global-input", "zq-policy", "", id="global"),
]


@pytest.mark.parametrize(("flag", "name", "record_key"), BOTH_KINDS)
def test_a_change_at_the_decision_time_is_at_a_boundary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], flag: str, name: str, record_key: str,
) -> None:
    report = _lookback(tmp_path, capsys,
                       _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                       _change(name, record_key, "2026-01-10T10:00:00Z"),
                       [flag, name] + SPAN)
    assert _input_reasons(report) == {"change_at_boundary": 1}
    assert report["actions"]["cannot_tell_by_reason"]["input_cannot_tell"] == 1


@pytest.mark.parametrize(("changed", "expected"), [
    pytest.param("2026-01-10T10:00:01Z", "changed", id="a-second-after-the-decision"),
    pytest.param("2026-01-10T10:59:59Z", "changed", id="a-second-before-the-fire"),
    pytest.param("2026-01-10T09:59:59Z", "unchanged", id="a-second-before-the-decision"),
    pytest.param("2026-01-10T11:00:01Z", "unchanged", id="a-second-after-the-fire"),
])
def test_a_change_a_second_from_either_end_falls_on_its_own_side(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], changed: str, expected: str,
) -> None:
    report = _lookback(tmp_path, capsys,
                       _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                       _change("zq-limit", "zq-acct-1", changed), ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(report) == {expected: 1}


def test_a_span_from_the_decision_to_the_end_of_the_fire_covers_the_action(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    span = ["--history-since", "2026-01-10T10:00:00Z", "--history-until", "2026-01-10T11:00:01Z"]
    report = _lookback(tmp_path, capsys, _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                       "", ["--input", "zq-limit"] + span)
    assert _input_reasons(report) == {"unchanged": 1}


def test_a_fire_a_second_before_its_decision_is_fired_before_decided(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    report = _lookback(tmp_path, capsys, _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T09:59:59Z"),
                       "", ["--input", "zq-limit"] + SPAN)
    reasons = report["actions"]["cannot_tell_by_reason"]
    assert {reason: count for reason, count in reasons.items() if count} == {"fired_before_decided": 1}


def test_a_change_written_to_the_minute_ties_with_a_time_written_to_a_second_inside_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    # Each change's minute starts before the decision's or the fire's second does.
    actions = (_one_action("zq-acct-1", "2026-01-10T10:00:30Z", "2026-01-10T11:00:00Z")
               + _one_action("zq-acct-2", "2026-01-11T10:00:00Z", "2026-01-11T11:00:30Z", "zq-op-2"))
    changes = (_change("zq-limit", "zq-acct-1", "2026-01-10T10:00Z")
               + _change("zq-limit", "zq-acct-2", "2026-01-11T11:00Z"))
    report = _lookback(tmp_path, capsys, actions, changes, ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(report) == {"change_at_boundary": 2}


def test_a_fraction_of_a_second_covers_only_its_last_digit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    # The decision at .2 covers [.2, .3), so a change at .5 falls after it.
    report = _lookback(tmp_path, capsys,
                       _one_action("zq-acct-1", "2026-01-10T10:00:00.2Z", "2026-01-10T11:00:00.25Z"),
                       _change("zq-limit", "zq-acct-1", "2026-01-10T10:00:00.5Z"), ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(report) == {"changed": 1}
    assert report["actions"]["first_fired_at"] == "2026-01-10T11:00:00.250000Z"


@pytest.mark.parametrize("span", [pytest.param(SPAN, id="span-declared"), pytest.param([], id="no-span")])
def test_a_header_only_changes_file_is_cannot_tell_only_without_a_span(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], span: list[str],
) -> None:
    report = _lookback(tmp_path, capsys, _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                       "", ["--input", "zq-limit"] + span)
    assert _input_reasons(report) == ({"unchanged": 1} if span else {"history_not_declared": 1})


@pytest.mark.parametrize(("flag", "name", "record_key"), BOTH_KINDS)
def test_change_rows_written_latest_first_are_still_found(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], flag: str, name: str, record_key: str,
) -> None:
    changes = _change(name, record_key, "2026-01-10T12:00:00Z") + _change(name, record_key, "2026-01-10T10:30:00Z")
    report = _lookback(tmp_path, capsys, _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                       changes, [flag, name] + SPAN)
    assert _input_reasons(report) == {"changed": 1}


def test_repeated_change_rows_are_each_counted_and_tie_once(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    changes = (_change("zq-limit", "zq-acct-1", "2026-01-10T11:00Z") * 200
               + _change("zq-policy", "", "2026-01-10T11:00Z") * 200)
    report = _lookback(tmp_path, capsys, _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:30Z"),
                       changes, ["--input", "zq-limit", "--global-input", "zq-policy"] + SPAN)
    assert [_input_reasons(report, position) for position in (0, 1)] == [{"change_at_boundary": 1}] * 2
    assert [entry["change_rows"] for entry in report["inputs"]] == [200, 200]


def test_the_change_index_keeps_a_repeated_span_once() -> None:
    # Every action inside the span's minute would walk each repeat again.
    span = lookback.Span(0, 60_000_000)
    index = lookback._ChangeIndex(lookback.Declared("zq-limit", is_global=False))
    for _ in range(3):
        index.add("zq-acct-1", span)
        index.add("", span)
    index.sort()
    kept_once = index.by_key == {"zq-acct-1": [span]} and index.shared == [span]
    assert kept_once, "a repeated span was kept more than once"
    assert index.change_rows == 6


def test_padded_record_keys_and_operation_ids_match_after_trimming(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    actions = (_one_action(" zq-acct-1 ", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z", " zq-op-1")
               + _one_action("zq-acct-2", "2026-01-11T10:00:00Z", "2026-01-11T11:00:00Z", "zq-op-1 "))
    report = _lookback(tmp_path, capsys, actions, _change("zq-limit", "zq-acct-1", "2026-01-10T10:30:00Z"),
                       ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(report) == {"changed": 1, "unchanged": 1}
    assert report["repeats"]["operation_ids_fired_more_than_once"] == 1


def test_a_change_inside_the_minute_a_time_is_written_to_is_at_a_boundary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    actions = (_one_action("zq-acct-1", "2026-01-10T10:00Z", "2026-01-10T11:00:00Z")
               + _one_action("zq-acct-2", "2026-01-11T10:00:00Z", "2026-01-11T11:00Z", "zq-op-2"))
    changes = (_change("zq-limit", "zq-acct-1", "2026-01-10T10:00:30Z")
               + _change("zq-limit", "zq-acct-2", "2026-01-11T11:00:30Z"))
    report = _lookback(tmp_path, capsys, actions, changes, ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(report) == {"change_at_boundary": 2}


def test_the_same_instant_under_different_offsets_compares_equal(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    report = _lookback(tmp_path, capsys,
                       _one_action("zq-acct-1", "2026-01-10T07:00:00Z", "2026-01-10T08:00:00Z"),
                       _change("zq-limit", "zq-acct-1", "2026-01-10T10:00:00+02:00"),
                       ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(report) == {"change_at_boundary": 1}


def test_a_change_time_without_an_offset_is_cannot_tell(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    actions = (_one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z")
               + _one_action("zq-acct-2", "2026-01-11T10:00:00Z", "2026-01-11T11:00:00Z", "zq-op-2"))
    (tmp_path / "keyed").mkdir()
    (tmp_path / "blank-key").mkdir()
    keyed = _lookback(tmp_path / "keyed", capsys, actions, _change("zq-limit", "zq-acct-1", "2026-01-10 10:30:00"),
                      ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(keyed) == {"change_time_without_offset": 1, "unchanged": 1}
    blank_key = _lookback(tmp_path / "blank-key", capsys, actions, _change("zq-limit", "", "2026-01-10 10:30:00"),
                          ["--input", "zq-limit"] + SPAN)
    assert _input_reasons(blank_key) == {"change_time_without_offset": 2}


def test_input_names_match_after_trimming_and_without_case_folding(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    changes = (_change(" zq-limit ", "zq-acct-1", "2026-01-10T10:30:00Z")
               + _change("zq-Limit", "zq-acct-1", "2026-01-10T10:40:00Z"))
    report = _lookback(tmp_path, capsys, _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                       changes, ["--input", "zq-limit"] + SPAN)
    assert report["inputs"][0]["change_rows"] == 1
    assert _input_reasons(report) == {"changed": 1}
    assert report["change_rows_for_undeclared_inputs"] == 1


def test_input_labels_follow_the_command_line_order_across_both_flags(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    report = _lookback(tmp_path, capsys, _one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                       "", ["--global-input", "zq-policy", "--input", "zq-limit"] + SPAN)
    assert [(entry["label"], entry["global"]) for entry in report["inputs"]] == [
        ("input_1", True), ("input_2", False)]


def test_blank_operation_ids_are_counted_apart_and_never_as_a_repeat(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    actions = (_one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z", "")
               + _one_action("zq-acct-2", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z", ""))
    report = _lookback(tmp_path, capsys, actions, "", ["--input", "zq-limit"] + SPAN)
    assert report["repeats"] == {
        "operation_ids_fired_more_than_once": 0, "extra_fires": 0, "rows_without_operation_id": 2,
        "identical_rows": 0,
    }


def test_rows_that_differ_only_in_outcome_are_a_repeat_but_not_identical(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    row = "zq-op-1,zq-acct-1,2026-01-10T10:00:00Z,2026-01-10T11:00:00Z,"
    report = _lookback(tmp_path, capsys, row + "zq-sent-a\n" + row + "zq-sent-b\n", "",
                       ["--input", "zq-limit"] + SPAN)
    assert report["repeats"] == {
        "operation_ids_fired_more_than_once": 1, "extra_fires": 1, "rows_without_operation_id": 0,
        "identical_rows": 0,
    }


@pytest.mark.parametrize("span", [pytest.param(SPAN, id="span-declared"), pytest.param([], id="no-span")])
def test_an_action_without_a_record_key_is_cannot_tell_for_a_per_record_input_only(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], span: list[str],
) -> None:
    changes = (_change("zq-limit", "", "2026-01-10T10:30:00Z")
               + _change("zq-policy", "", "2026-01-10T10:30:00Z"))
    report = _lookback(tmp_path, capsys, _one_action("", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"), changes,
                       ["--input", "zq-limit", "--global-input", "zq-policy"] + span)
    assert _input_reasons(report, 0) == {"record_key_missing": 1}
    assert _input_reasons(report, 1) == {"changed": 1}


@pytest.mark.parametrize(("flag", "name", "record_key"), [
    pytest.param("--input", "zq-limit", "", id="blank-key-row-of-a-per-record-input"),
    pytest.param("--global-input", "zq-policy", "zq-acct-1", id="row-of-a-global-input"),
])
def test_a_row_without_a_time_that_could_apply_to_every_action_makes_each_cannot_tell(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], flag: str, name: str, record_key: str,
) -> None:
    actions = (_one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z")
               + _one_action("zq-acct-2", "2026-01-11T10:00:00Z", "2026-01-11T11:00:00Z", "zq-op-2"))
    report = _lookback(tmp_path, capsys, actions, _change(name, record_key, ""), [flag, name] + SPAN)
    assert _input_reasons(report) == {"change_time_unreadable": 2}


@pytest.mark.parametrize(("actions", "changes", "span", "expected"), [
    pytest.param(_one_action("zq-acct-1", "2026-01-10 10:00:00", "zq-acct-1"), "", SPAN,
                 {"action": "timestamp_without_offset"}, id="no-offset-before-unreadable"),
    pytest.param(_one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"), "",
                 ["--history-since", "2026-01-10T10:30:00Z", "--history-until", "2026-01-10T10:40:00Z"],
                 {"input": "history_starts_after_decision"}, id="starts-after-before-ends-before"),
    pytest.param(_one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                 _change("zq-limit", "zq-acct-1", "") + _change("zq-limit", "", "2026-01-10T10:30:00Z")
                 + _change("zq-limit", "zq-acct-1", "2026-01-10T11:00:00Z"), SPAN,
                 {"input": "change_time_unreadable"}, id="unreadable-before-key-missing-and-boundary"),
    pytest.param(_one_action("zq-acct-1", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
                 _change("zq-limit", "zq-acct-1", "2026-01-10 10:30:00") + _change("zq-limit", "zq-acct-1", ""),
                 SPAN, {"input": "change_time_without_offset"}, id="no-offset-before-unreadable-change"),
])
def test_the_first_reason_that_applies_is_the_one_counted(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], actions: str, changes: str, span: list[str],
    expected: dict[str, str],
) -> None:
    report = _lookback(tmp_path, capsys, actions, changes, ["--input", "zq-limit"] + span)
    if "action" in expected:
        reasons = report["actions"]["cannot_tell_by_reason"]
        assert {reason: count for reason, count in reasons.items() if count} == {expected["action"]: 1}
    else:
        assert _input_reasons(report) == {expected["input"]: 1}


@pytest.mark.parametrize("decided", [
    pytest.param("zq-acct-1", id="record-key"),
    pytest.param("0001-01-01T00:00:00+01:00", id="before-year-1-in-utc"),
    pytest.param("9999-12-31T23:59:59-05:00", id="after-year-9999-in-utc"),
    pytest.param("2026-02-30T10:00:00Z", id="no-such-day"),
])
def test_a_time_cell_that_cannot_be_read_makes_the_action_cannot_tell(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], decided: str,
) -> None:
    actions = (_one_action("zq-acct-1", decided, "2026-01-10T11:00:00Z")
               + _one_action("zq-acct-2", "2026-01-10T10:00:00Z", decided, "zq-op-2"))
    report = _lookback(tmp_path, capsys, actions, "", ["--input", "zq-limit"] + SPAN)
    assert report["actions"]["cannot_tell_by_reason"]["timestamp_unreadable"] == 2



# --- names only on request, and nothing outside the standard library ---------------------------


@pytest.mark.parametrize("span", [pytest.param(SPAN, id="span-declared"), pytest.param([], id="no-span")])
def test_a_default_report_names_no_fixture_value(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], span: list[str],
) -> None:
    code, out, err = _run(capsys, _known_files(tmp_path) + KNOWN_FLAGS + span)
    assert code == 0
    _assert_no_fixture_value(out, err)


def test_include_names_adds_input_names_changed_actions_and_repeated_ids_only(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    report = _report(capsys, _known_files(tmp_path) + KNOWN_FLAGS + SPAN + ["--include-names"])
    named = [(entry.get("name"), entry.get("changed_actions")) for entry in report["inputs"]]
    first_change = [{"operation_id": "zq-op-1", "record_key": "zq-acct-1"}]
    names_match = named == [("zq-limit", first_change), ("zq-policy", first_change)]
    assert names_match, "the inputs do not carry their declared names and changed actions"
    ids_match = report["repeats"].get("operation_ids") == ["zq-op-1", "zq-op-2"]
    assert ids_match, "the repeats do not list the repeated operation IDs"
    text = json.dumps(report)
    other_values = any(value in text for value in ("zq-sent", "zq-v-", "zq-other", "zq-acct-99"))
    assert not other_values, "an outcome, a version or an uncounted name reached the report"
    counts_only = {**report, "inputs": [{key: value for key, value in entry.items()
                                         if key not in ("name", "changed_actions")} for entry in report["inputs"]],
                   "repeats": {key: value for key, value in report["repeats"].items() if key != "operation_ids"}}
    same_counts = counts_only == EXPECTED_WITH_SPAN
    assert same_counts, "--include-names changed a count"


def test_a_non_ascii_name_is_escaped_in_the_report(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    out = _clean_run(capsys, _files(
        tmp_path, ACTIONS_HEADER + _one_action("zq-caf\u00e9", "2026-01-10T10:00:00Z", "2026-01-10T11:00:00Z"),
        CHANGES_HEADER + _change("zq-limit", "zq-caf\u00e9", "2026-01-10T10:30:00Z"),
    ) + ["--input", "zq-limit", "--include-names"] + SPAN)
    escaped = "zq-caf\\u00e9" in out and out.isascii()
    assert escaped, "the record key is not written as an ASCII escape"


ISOLATED_RUN = r"""
import json, os, sys

WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
FORBIDDEN = ("socket.", "subprocess.", "os.system", "os.exec", "os.spawn", "os.posix_spawn", "os.fork",
             "os.rename", "os.remove", "os.rmdir", "os.mkdir", "os.truncate", "os.link", "os.symlink", "shutil.")
events = []

def audit(event, args):
    if event.startswith(FORBIDDEN):
        events.append(event)
    elif event == "open":
        mode, flags = args[1], args[2]
        writes = isinstance(flags, int) and flags & WRITE_FLAGS
        if writes or (isinstance(mode, str) and set(mode) & set("wax+")):
            events.append("open for writing")

sys.addaudithook(audit)
sys.path.insert(0, sys.argv[1])
from ccs.cli import action_lookback
code = action_lookback.main(sys.argv[2:])
loaded = {name.partition(".")[0] for name in sys.modules}
foreign = sorted(loaded - set(sys.stdlib_module_names) - {"ccs", "__main__"})
print(json.dumps({"code": code, "events": events, "foreign": foreign}), file=sys.stderr)
"""


def test_a_run_imports_only_the_standard_library_and_opens_no_socket_or_file_for_writing(tmp_path: Path) -> None:
    # A child process, because an audit hook cannot be removed once added; -S keeps site-packages off the path,
    # so any import from outside the standard library fails.
    argv = _known_files(tmp_path) + KNOWN_FLAGS + SPAN
    result = subprocess.run([sys.executable, "-I", "-S", "-B", "-c", ISOLATED_RUN, str(REPO / "src"), *argv],
                            capture_output=True, text=True, timeout=120, cwd=tmp_path)
    assert result.returncode == 0
    audit = json.loads(result.stderr.splitlines()[-1])
    assert audit == {"code": 0, "events": [], "foreign": []}
    assert json.loads(result.stdout) == EXPECTED_WITH_SPAN
