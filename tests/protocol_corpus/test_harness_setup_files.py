# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Setup files: UTF-8 on disk, and repeated segments for large state files.

``apply_setup`` writes each ``files`` entry under the workspace. An entry is a
string, or a list of ``[text, repeat]`` segments joined in order, so a fixture
can state a file past 64 KiB in one line. Text is written as UTF-8 whatever
the host's default encoding, so fixtures can hold characters outside the Basic
Multilingual Plane.

Not marked ``protocol_corpus``: none of this needs a Node build, so it runs
in the default suite."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from tests.protocol_corpus import harness

_ASTRAL = "\U0001F600 and \U00010348 and \U0002070E"


def _write(workspace: Path, files: dict[str, Any]) -> None:
    harness.apply_setup(workspace, {"files": files})


def _can_encode(text: str, encoding: str) -> bool:
    try:
        text.encode(encoding)
    except UnicodeEncodeError:
        return False
    return True


def test_segments_write_the_joined_text_with_the_exact_byte_length(
    tmp_path: Path,
) -> None:
    segments = [['- "', 1], ["a", 65532], ['"\n', 1]]

    _write(tmp_path, {"state/big.yaml": segments})

    raw = (tmp_path / "state" / "big.yaml").read_bytes()
    assert len(raw) == 65537, len(raw)
    assert raw == b'- "' + b"a" * 65532 + b'"\n'


def test_segments_join_in_order_and_repeat_each_text(tmp_path: Path) -> None:
    _write(tmp_path, {"f.txt": [["ab", 2], ["-", 1], ["c", 3]]})

    assert (tmp_path / "f.txt").read_bytes() == b"abab-ccc"


def test_a_plain_string_file_still_writes_exactly_as_before(tmp_path: Path) -> None:
    _write(tmp_path, {"nested/dir/plain.txt": "line one\nline two\n"})

    assert (tmp_path / "nested" / "dir" / "plain.txt").read_bytes() == (
        b"line one\nline two\n"
    )


def test_an_astral_string_file_round_trips_as_utf_8(tmp_path: Path) -> None:
    _write(tmp_path, {"astral.txt": _ASTRAL})

    raw = (tmp_path / "astral.txt").read_bytes()
    assert raw == _ASTRAL.encode("utf-8")
    assert raw.decode("utf-8") == _ASTRAL


def test_an_astral_segment_file_round_trips_as_utf_8(tmp_path: Path) -> None:
    _write(tmp_path, {"astral.txt": [[_ASTRAL, 2]]})

    assert (tmp_path / "astral.txt").read_bytes() == (_ASTRAL * 2).encode("utf-8")


def test_astral_text_is_utf_8_even_when_the_default_encoding_is_not(
    tmp_path: Path,
) -> None:
    """A write that leaves the encoding to the host passes on a UTF-8 machine,
    so run it where the default cannot write this text: ASCII under the C
    locale, or the ANSI code page on Windows. Control: that environment really
    does give such a default, or this test would prove nothing."""
    env = {
        **os.environ,
        "LC_ALL": "C",
        "PYTHONUTF8": "0",
        "PYTHONCOERCECLOCALE": "0",
    }
    probe = subprocess.run(
        [sys.executable, "-c", "import locale; print(locale.getpreferredencoding(False))"],
        capture_output=True, text=True, env=env, timeout=60,
    )
    default_encoding = probe.stdout.strip()
    assert default_encoding and not _can_encode(_ASTRAL, default_encoding), (
        probe.stdout, probe.stderr,
    )
    script = (
        "from pathlib import Path\n"
        "from tests.protocol_corpus import harness\n"
        f"harness.apply_setup(Path({str(tmp_path)!r}), "
        "{'files': {'astral.txt': '\\U0001F600 and \\U00010348 and \\U0002070E'}})\n"
    )

    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True, text=True, cwd=harness.REPO_ROOT, env=env, timeout=60,
    )

    assert proc.returncode == 0, proc.stderr
    assert (tmp_path / "astral.txt").read_bytes().decode("utf-8") == _ASTRAL


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param(42, id="not-a-string-or-list"),
        pytest.param({"a": 1}, id="dict"),
        pytest.param([5], id="bare-segment-not-a-list"),
        pytest.param([["ok", 1], None], id="null-segment-after-a-good-one"),
        pytest.param([["a"]], id="segment-too-short"),
        pytest.param([["a", 1, 1]], id="segment-too-long"),
        pytest.param([[1, 1]], id="text-not-a-string"),
        pytest.param([["a", "2"]], id="repeat-not-an-int"),
        pytest.param([["a", 1.0]], id="repeat-a-float"),
        pytest.param([["a", 0]], id="repeat-zero"),
        pytest.param([["a", -1]], id="repeat-negative"),
        pytest.param([["a", True]], id="repeat-a-bool"),
        pytest.param([["ok", 1], ["a", 0]], id="bad-segment-after-a-good-one"),
    ],
)
def test_a_malformed_segment_list_is_refused_naming_the_file_key(
    tmp_path: Path, bad: Any
) -> None:
    with pytest.raises(ValueError) as refused:
        _write(tmp_path, {"state/broken.yaml": bad})

    assert "state/broken.yaml" in str(refused.value), str(refused.value)
    assert not (tmp_path / "state" / "broken.yaml").exists()
