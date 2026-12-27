# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-action-lookback`` — count past actions that fired after a declared input changed.

Usage::

    agent-coherence-action-lookback --actions ACTIONS --changes CHANGES
        [--input NAME]... [--global-input NAME]...
        [--history-since TIME --history-until TIME] [--include-names]

``ACTIONS`` is a CSV export with one row per fired action and at least the
columns ``operation_id``, ``record_key``, ``decided_at`` and ``fired_at``.
``CHANGES`` is a CSV export of input changes with at least the columns
``input``, ``record_key`` and ``changed_at``. Empty lines are skipped, before
the header row as between rows; a line of spaces is a row. ``docs/guide.md``
describes the files, the flags and the report. The command reads those two
files and nothing else, opens no network connection, writes no file, and
prints one JSON report of counts to stdout. Input names, operation IDs and
record keys appear in it only with ``--include-names``.

Exit codes:

- ``0`` the report was written, whatever the counts. ``-h`` and ``--help``
  also exit ``0``, even when stdout cannot take the help text.
- ``1`` internal error: an unexpected failure inside the command. stderr names
  only the error's type, and stdout stays empty. Also ``1`` when stdout cannot
  take the report, because it is closed or its reader left: stderr then says
  ``cannot write the report to stdout``, and a reader that left may already
  hold the start of the report. Discard stdout on any exit but ``0``.
- ``2`` usage error (from argparse). stderr names flags only, never a value or
  an argument the command does not take.
- ``4`` an input file could not be read: missing or unreadable, not UTF-8,
  malformed CSV quoting, a field longer than the CSV field limit (131,072
  characters), a required column missing, a header name repeated, or a row
  with the wrong number of fields. stderr names the file's role and the
  reason, never a cell, and stdout stays empty.

On POSIX systems Ctrl-C prints ``interrupted`` to stderr and ends the command
by SIGINT, as Python ends on an uncaught interrupt, so a shell reports ``130``.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import json
import os
import re
import signal
import sys
from bisect import bisect_left
from collections import Counter
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from operator import attrgetter
from pathlib import Path
from typing import IO, NamedTuple, NoReturn

EXIT_INTERNAL_ERROR = 1
EXIT_UNREADABLE = 4
FORMAT_VERSION = 1
ACTION_COLUMNS = ("operation_id", "record_key", "decided_at", "fired_at")
CHANGE_COLUMNS = ("input", "record_key", "changed_at")
ACTION_REASONS = ("decided_at_missing", "fired_at_missing", "timestamp_without_offset", "timestamp_unreadable",
                  "fired_before_decided", "input_cannot_tell")
INPUT_REASONS = ("record_key_missing", "history_not_declared", "history_starts_after_decision",
                 "history_ends_before_fire", "change_time_without_offset", "change_time_unreadable",
                 "change_key_missing", "change_at_boundary")
CHANGED = "changed"
UNCHANGED = "unchanged"
_PROG = "agent-coherence-action-lookback"
_NO_INPUT = "declare at least one input with --input or --global-input"
_EMPTY_NAME = "an input name is empty"
_REPEATED_NAME = "declare each input name once"
_SPAN_PAIR = "give --history-since and --history-until together"
_NOT_A_TIME = "not a time with an offset, such as 2026-01-01T00:00:00Z"
_OWN_USAGE_ERRORS = frozenset({_NO_INPUT, _EMPTY_NAME, _REPEATED_NAME, _SPAN_PAIR})
# argparse messages built only from this parser's flags and texts. Any other message may quote what was typed.
_FLAGS_ONLY_ERROR = re.compile(
    r"the following arguments are required: --[a-z-]+(?:, --[a-z-]+)*"
    rf"|argument --[a-z-]+: (?:expected one argument|{re.escape(_NOT_A_TIME)})"
)
_FLAG_PREFIX = re.compile(r"argument --[a-z-]+: ")

BLANK = "blank"
NAIVE = "naive"
UNREADABLE = "unreadable"
_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?P<seconds>:\d{2}(?:\.(?P<fraction>\d{1,9}))?)?"
    r"(?P<offset>Z|[+-]\d{2}(?::?[0-5]\d)?)?",
    re.ASCII,  # without it, \d also matches digits from other scripts
)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MICROSECOND = timedelta(microseconds=1)
_MINUTE_SPAN = 60_000_000
_LONGEST_SPAN = _MINUTE_SPAN
_start = attrgetter("start")


class Span(NamedTuple):
    """The stretch of time a written timestamp stands for, in microseconds since 1970 UTC: ``[start, end)``."""

    start: int
    end: int


@dataclass(frozen=True)
class Declared:
    """An input named on the command line; a global input has one value for every record."""

    name: str
    is_global: bool


@dataclass(frozen=True)
class _Table:
    columns: dict[str, int]
    rows: list[list[str]]


@dataclass(frozen=True)
class _Action:
    operation_id: str
    record_key: str
    decided: Span | str
    fired: Span | str


@dataclass(frozen=True)
class _History:
    since: int
    until: int


@dataclass
class _ChangeIndex:
    """One declared input's change rows, sorted by start so each action's checks are a bisect away."""

    declared: Declared
    change_rows: int = 0
    keyed_rows: Counter[str] = field(default_factory=Counter)
    by_key: dict[str, list[Span]] = field(default_factory=dict)
    shared: list[Span] = field(default_factory=list)
    naive_keys: set[str] = field(default_factory=set)
    unreadable_keys: set[str] = field(default_factory=set)
    shared_naive: bool = False
    shared_unreadable: bool = False

    def add(self, record_key: str, time: Span | str) -> None:
        self.change_rows += 1
        if self.declared.is_global or not record_key:
            self._add_shared(time)
        else:
            self._add_keyed(record_key, time)

    def _add_shared(self, time: Span | str) -> None:
        """A row that could apply to every action: any row of a global input, or a row with a blank key."""
        if isinstance(time, Span):
            self.shared.append(time)
        elif time == NAIVE:
            self.shared_naive = True
        else:
            self.shared_unreadable = True

    def _add_keyed(self, record_key: str, time: Span | str) -> None:
        self.keyed_rows[record_key] += 1
        if isinstance(time, Span):
            self.by_key.setdefault(record_key, []).append(time)
        elif time == NAIVE:
            self.naive_keys.add(record_key)
        else:
            self.unreadable_keys.add(record_key)

    def sort(self) -> None:
        # Only whether a span is present counts, and each repeat of one would be walked again for every action.
        self.shared = sorted(set(self.shared))
        self.by_key = {key: sorted(set(spans)) for key, spans in self.by_key.items()}

    def applying(self, record_key: str) -> list[Span]:
        return self.shared if self.declared.is_global else self.by_key.get(record_key, [])


@dataclass
class _Tally:
    inputs: list[Counter[str]]
    changed: list[list[_Action]]
    actions: Counter[str] = field(default_factory=Counter)
    with_interval: list[_Action] = field(default_factory=list)


class _Unreadable(Exception):
    """An input file the command cannot read. The message is fixed text: never a path, a header or a cell."""

    def __init__(self, role: str, reason: str, line: int | None = None) -> None:
        where = "" if line is None else f" at line {line}"
        super().__init__(f"{role} file: {reason}{where}")


class _Unwritable(Exception):
    pass


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = _parse_args(argv)
        _write_stdout(_render(_report(args)) + "\n")
    except _Unreadable as exc:
        _say(str(exc))
        return EXIT_UNREADABLE
    except _Unwritable:
        _say("cannot write the report to stdout")
        return EXIT_INTERNAL_ERROR
    except Exception as exc:
        # Python's own traceback prints the exception's message, and a message can quote a cell.
        _say(f"internal error ({type(exc).__name__})")
        return EXIT_INTERNAL_ERROR
    return 0


def console_main() -> int:
    """The console script: ``main``, ending on Ctrl-C with one line instead of a traceback."""
    try:
        return main()
    except KeyboardInterrupt:
        _say("interrupted")
        if os.name != "posix":
            raise
        # End by SIGINT, as Python ends on an uncaught interrupt, so a shell still reports 130.
        signal.signal(signal.SIGINT, signal.SIG_DFL)
        os.kill(os.getpid(), signal.SIGINT)
        raise


def _write_stdout(text: str) -> None:
    stream = sys.stdout
    if stream is None:
        # Descriptor 1 was closed before the run started, and print() would drop the text without an error.
        raise _Unwritable
    try:
        stream.write(text)
        stream.flush()
    except OSError:
        # Drop the unwritten bytes: Python flushes sys.stdout again at exit, and a failure there exits 120.
        sys.stdout = None
        raise _Unwritable from None


def _say(message: str) -> None:
    _write_stderr(f"{_PROG}: {message}\n")


def _write_stderr(text: str) -> None:
    stream = sys.stderr
    if stream is None:
        # Descriptor 2 was closed before the run started, and print(file=None) would write to stdout instead.
        return
    try:
        stream.write(text)
    except OSError:
        # As for stdout: drop the unwritten bytes, or Python's flush of sys.stderr at exit fails and exits 120.
        sys.stderr = None


class _Parser(argparse.ArgumentParser):
    def print_help(self, file: IO[str] | None = None) -> None:
        # argparse's own print_help() leaves help a dead stdout refused buffered for the flush at exit, which
        # then exits 120, and writes it to stderr when stdout is closed.
        if file is not None:
            super().print_help(file)
            return
        with contextlib.suppress(_Unwritable):
            _write_stdout(self.format_help())

    def error(self, message: str) -> NoReturn:
        # argparse's own error() prints the usage with print_usage(sys.stderr), which writes to stdout when
        # stderr is closed, and leaves bytes a dead stderr refused buffered for the flush at exit.
        _write_stderr(self.format_usage())
        _say(f"error: {_usage_reason(message)}")
        self.exit(2)


def _usage_reason(message: str) -> str:
    if message in _OWN_USAGE_ERRORS or _FLAGS_ONLY_ERROR.fullmatch(message):
        return message
    if message.startswith("unrecognized arguments"):
        return "unrecognized arguments"
    flag = _FLAG_PREFIX.match(message)
    return f"{flag[0]}invalid value" if flag else "invalid arguments"


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(
        prog=_PROG, allow_abbrev=False,
        description="Count past actions that fired after a declared input changed between decision and fire.",
    )
    parser.add_argument("--actions", required=True, type=Path, metavar="PATH", help="CSV export of fired actions")
    parser.add_argument("--changes", required=True, type=Path, metavar="PATH", help="CSV export of input changes")
    parser.add_argument("--input", dest="declared", action="append", type=_record_input, metavar="NAME",
                        help="an input kept per record (repeatable)")
    parser.add_argument("--global-input", dest="declared", action="append", type=_global_input, metavar="NAME",
                        help="an input with one value for every record (repeatable)")
    parser.add_argument("--history-since", type=_history_time, metavar="TIME",
                        help="the changes file holds every change of every declared input from this time")
    parser.add_argument("--history-until", type=_history_time, metavar="TIME",
                        help="... up to this time")
    parser.add_argument("--include-names", action="store_true",
                        help="add input names, operation IDs and record keys from your exports to the report")
    return parser


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = _parser()
    args = parser.parse_args(argv)
    names = [item.name for item in args.declared or []]
    if not names:
        parser.error(_NO_INPUT)
    if "" in names:
        parser.error(_EMPTY_NAME)
    if len(set(names)) != len(names):
        parser.error(_REPEATED_NAME)
    if (args.history_since is None) != (args.history_until is None):
        parser.error(_SPAN_PAIR)
    return args


def _record_input(text: str) -> Declared:
    return Declared(text.strip(), is_global=False)


def _global_input(text: str) -> Declared:
    return Declared(text.strip(), is_global=True)


def _history_time(text: str) -> int:
    span = read_time(text)
    if not isinstance(span, Span):
        raise argparse.ArgumentTypeError(_NOT_A_TIME)
    return span.start


def read_time(cell: str) -> Span | str:
    """Read a timestamp cell: the span its written precision covers, or ``BLANK``, ``NAIVE`` or ``UNREADABLE``."""
    text = cell.strip()
    if not text:
        return BLANK
    match = _TIMESTAMP.fullmatch(text)
    if match is None:
        return UNREADABLE
    if match["offset"] is None:
        return NAIVE
    try:
        instant = datetime.fromisoformat(text).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        # OverflowError: the value parses but has no UTC form inside years 1-9999.
        return UNREADABLE
    start = (instant - _EPOCH) // _MICROSECOND
    return Span(start, start + _precision(match))


def _precision(match: re.Match[str]) -> int:
    """Microseconds one unit of the time's last written digit covers; 7-9 fraction digits cut to one."""
    if match["seconds"] is None:
        return _MINUTE_SPAN
    return 10 ** (6 - min(len(match["fraction"] or ""), 6))


def _read_table(path: Path, role: str, required: tuple[str, ...]) -> _Table:
    try:
        with open(path, encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle, strict=True)
            try:
                header = next((row for row in reader if row), [])
                columns = _columns(header, role, required)
                # The header's own width: blank column names collapse into one key of ``columns``.
                return _Table(columns, list(_rows(reader, role, len(header))))
            except csv.Error as exc:
                raise _Unreadable(role, _csv_reason(exc), reader.line_num) from None
    except UnicodeDecodeError:
        # No line number: a streaming decode fails hundreds of lines before the line that holds the bytes.
        raise _Unreadable(role, "is not UTF-8 text") from None
    except OSError:
        raise _Unreadable(role, "cannot be read") from None


def _csv_reason(error: csv.Error) -> str:
    # The error's text is matched, never printed: another csv error's text can quote the file.
    if str(error).startswith("field larger than field limit"):
        return "has a field longer than the CSV field limit"
    return "has malformed CSV quoting"


def _columns(header: list[str], role: str, required: tuple[str, ...]) -> dict[str, int]:
    names = [name.strip().lower() for name in header]
    for name in required:
        if name not in names:
            # Name the missing column, never a found header: a header-less export holds data in that row.
            raise _Unreadable(role, f"has no {name} column")
    named = [name for name in names if name]
    if len(set(named)) != len(named):
        raise _Unreadable(role, "repeats a header name")
    return {name: index for index, name in enumerate(names)}


def _rows(reader: Iterator[list[str]], role: str, width: int) -> Iterator[list[str]]:
    for row in reader:
        if not row:
            continue
        if len(row) != width:
            raise _Unreadable(role, "has a row with the wrong number of fields", reader.line_num)
        yield row


def _action(row: list[str], columns: dict[str, int]) -> _Action:
    operation_id, record_key, decided, fired = (row[columns[name]] for name in ACTION_COLUMNS)
    return _Action(operation_id.strip(), record_key.strip(), read_time(decided), read_time(fired))


def _index_changes(table: _Table, declared: list[Declared]) -> tuple[list[_ChangeIndex], int]:
    """One index per declared input, in declaration order, and the count of rows for undeclared inputs."""
    indexes = {item.name: _ChangeIndex(item) for item in declared}
    undeclared = 0
    name_at, key_at, time_at = (table.columns[name] for name in CHANGE_COLUMNS)
    for row in table.rows:
        index = indexes.get(row[name_at].strip())
        if index is None:
            undeclared += 1
        else:
            index.add(row[key_at].strip(), read_time(row[time_at]))
    for index in indexes.values():
        index.sort()
    return list(indexes.values()), undeclared


def _action_reason(action: _Action) -> str | None:
    decided, fired = action.decided, action.fired
    if decided == BLANK:
        return "decided_at_missing"
    if fired == BLANK:
        return "fired_at_missing"
    if NAIVE in (decided, fired):
        return "timestamp_without_offset"
    if UNREADABLE in (decided, fired):
        return "timestamp_unreadable"
    if fired.end <= decided.start:
        return "fired_before_decided"
    return None


def _input_result(index: _ChangeIndex, action: _Action, history: _History | None) -> str:
    applying = index.applying(action.record_key)
    if _inside(applying, action.decided.end, action.fired.start):
        return CHANGED
    return _input_reason(index, action, history, applying) or UNCHANGED


def _input_reason(index: _ChangeIndex, action: _Action, history: _History | None, applying: list[Span]) -> str | None:
    decided, fired, record_key = action.decided, action.fired, action.record_key
    per_record = not index.declared.is_global
    if per_record and not record_key:
        return "record_key_missing"
    if history is None:
        return "history_not_declared"
    if history.since > decided.start:
        return "history_starts_after_decision"
    if history.until < fired.end:
        return "history_ends_before_fire"
    if index.shared_naive or record_key in index.naive_keys:
        return "change_time_without_offset"
    if index.shared_unreadable or record_key in index.unreadable_keys:
        return "change_time_unreadable"
    if per_record and _overlaps(index.shared, decided.start, fired.end):
        return "change_key_missing"
    if _overlaps(applying, decided.start, decided.end) or _overlaps(applying, fired.start, fired.end):
        return "change_at_boundary"
    return None


def _inside(spans: list[Span], after: int, before: int) -> bool:
    """Whether a span lies wholly inside ``[after, before)``."""
    index = bisect_left(spans, after, key=_start)
    while index < len(spans) and spans[index].start < before:
        if spans[index].end <= before:
            return True
        index += 1
    return False


def _overlaps(spans: list[Span], start: int, end: int) -> bool:
    """Whether a span overlaps ``[start, end)``."""
    index = bisect_left(spans, start - _LONGEST_SPAN, key=_start)
    while index < len(spans) and spans[index].start < end:
        if spans[index].end > start:
            return True
        index += 1
    return False


def _tally(actions: list[_Action], indexes: list[_ChangeIndex], history: _History | None) -> _Tally:
    tally = _Tally(inputs=[Counter() for _ in indexes], changed=[[] for _ in indexes])
    for action in actions:
        reason = _action_reason(action)
        if reason is not None:
            tally.actions[reason] += 1
            continue
        tally.with_interval.append(action)
        results = [_input_result(index, action, history) for index in indexes]
        for counts, changed, result in zip(tally.inputs, tally.changed, results):
            counts[result] += 1
            if result == CHANGED:
                changed.append(action)
        tally.actions[_action_class(results)] += 1
    return tally


def _action_class(results: list[str]) -> str:
    if CHANGED in results:
        return CHANGED
    if all(result == UNCHANGED for result in results):
        return UNCHANGED
    return "input_cannot_tell"


def _report(args: argparse.Namespace) -> dict[str, object]:
    action_table = _read_table(args.actions, "actions", ACTION_COLUMNS)
    change_table = _read_table(args.changes, "changes", CHANGE_COLUMNS)
    actions = [_action(row, action_table.columns) for row in action_table.rows]
    indexes, undeclared = _index_changes(change_table, args.declared)
    history = None if args.history_since is None else _History(args.history_since, args.history_until)
    tally = _tally(actions, indexes, history)
    record_keys = {action.record_key for action in actions}
    inputs = [_input_section(position, index, tally, record_keys) for position, index in enumerate(indexes)]
    if args.include_names:
        inputs = [{**section, **_input_names(index, changed)}
                  for section, index, changed in zip(inputs, indexes, tally.changed)]
    return {
        "format_version": FORMAT_VERSION,
        "actions": _actions_section(actions, tally),
        "history": None if history is None else {"since": _format(history.since), "until": _format(history.until)},
        "inputs": inputs,
        "change_rows_for_undeclared_inputs": undeclared,
        "repeats": _repeats(action_table.rows, actions, args.include_names),
    }


def _actions_section(actions: list[_Action], tally: _Tally) -> dict[str, object]:
    reasons = {reason: tally.actions[reason] for reason in ACTION_REASONS}
    fired = [action.fired.start for action in actions if isinstance(action.fired, Span)]
    return {
        "total": len(actions),
        "with_interval": len(tally.with_interval),
        "fired_after_a_declared_input_changed": tally.actions[CHANGED],
        "no_declared_input_changed": tally.actions[UNCHANGED],
        "cannot_tell": sum(reasons.values()),
        "cannot_tell_by_reason": reasons,
        "first_fired_at": _format(min(fired)) if fired else None,
        "last_fired_at": _format(max(fired)) if fired else None,
    }


def _input_section(position: int, index: _ChangeIndex, tally: _Tally, record_keys: set[str]) -> dict[str, object]:
    counts = tally.inputs[position]
    reasons = {reason: counts[reason] for reason in INPUT_REASONS}
    keyed = index.keyed_rows
    per_record = not index.declared.is_global
    return {
        "label": f"input_{position + 1}",
        "global": index.declared.is_global,
        "change_rows": index.change_rows,
        "change_rows_matching_no_action":
            sum(count for key, count in keyed.items() if key not in record_keys) if per_record else None,
        "actions_with_a_change_row":
            sum(1 for action in tally.with_interval if action.record_key in keyed) if per_record else None,
        "changed": counts[CHANGED],
        "unchanged": counts[UNCHANGED],
        "cannot_tell": sum(reasons.values()),
        "cannot_tell_by_reason": reasons,
    }


def _input_names(index: _ChangeIndex, changed: list[_Action]) -> dict[str, object]:
    pairs = sorted((action.operation_id, action.record_key) for action in changed)
    return {
        "name": index.declared.name,
        "changed_actions": [{"operation_id": operation_id, "record_key": key} for operation_id, key in pairs],
    }


def _repeats(rows: list[list[str]], actions: list[_Action], include_names: bool) -> dict[str, object]:
    fires = Counter(action.operation_id for action in actions if action.operation_id)
    repeated = sorted(operation_id for operation_id, count in fires.items() if count > 1)
    section: dict[str, object] = {
        "operation_ids_fired_more_than_once": len(repeated),
        "extra_fires": sum(fires[operation_id] - 1 for operation_id in repeated),
        "rows_without_operation_id": sum(1 for action in actions if not action.operation_id),
        "identical_rows": len(rows) - len({tuple(row) for row in rows}),
    }
    if include_names:
        section["operation_ids"] = repeated
    return section


def _format(micros: int) -> str:
    instant = (_EPOCH + micros * _MICROSECOND).replace(tzinfo=None)
    return instant.isoformat(timespec="microseconds" if instant.microsecond else "seconds") + "Z"


def _render(report: dict[str, object]) -> str:
    return json.dumps(report, indent=2)


if __name__ == "__main__":
    sys.exit(console_main())
