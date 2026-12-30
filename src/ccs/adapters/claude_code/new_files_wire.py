# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Files a batch expects to be new, on the session routes.

A session registers every path it is opened over, so its cut says version 1 of a
file nobody has made and of one somebody read once. A client that means to
create a file says so twice:

- ``/session/begin`` takes ``must_be_new``, some of the paths of its read set,
  and answers ``new_files``, one word for each. That is advice: it lets a batch
  that cannot land be refused early, and in its own words;
- a write of ``/session/commit_all`` takes ``must_be_new: true``. The store then
  decides, in the step that commits, and refuses the batch when content has been
  recorded for that file.

A coordinator of an earlier release ignores both keys, and gives no
``new_files``. A client takes that as no answer, never as a yes.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any

from ccs.core.types import Artifact

MUST_BE_NEW_FIELD = "must_be_new"
NEW_FILES_KEY = "new_files"

FILE_IS_NEW = "new"
FILE_IS_RECORDED = "recorded"
FILE_IS_UNTRACKED = "untracked"


def read_new_paths(body: Mapping[str, Any], read_set: Collection[str]) -> frozenset[str] | str:
    """The paths a session's opener expects to be new, or the 400 text."""
    paths = body.get(MUST_BE_NEW_FIELD, [])
    if not isinstance(paths, list) or not all(isinstance(path, str) for path in paths):
        return f"{MUST_BE_NEW_FIELD} must be a list of repo-relative path strings"
    if not set(paths) <= set(read_set):
        return f"{MUST_BE_NEW_FIELD} names a path that is not in read_set"
    return frozenset(paths)


def read_new_mark(write: Mapping[str, Any]) -> bool | str:
    """Whether one write of a batch must make its file, or the 400 text."""
    mark = write.get(MUST_BE_NEW_FIELD, False)
    return mark if isinstance(mark, bool) else f"{MUST_BE_NEW_FIELD} of a write must be true or false"


def file_state(artifact: Artifact | None, *, is_tracked: bool) -> str:
    """What the coordinator knows of a path a session has just registered. The
    first version with no content is what registering alone leaves, also after a
    batch that did not land, so it is still no file."""
    if not is_tracked:
        return FILE_IS_UNTRACKED
    is_new = artifact is not None and artifact.version == 1 and not artifact.content_hash
    return FILE_IS_NEW if is_new else FILE_IS_RECORDED
