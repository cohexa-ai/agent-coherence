# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The bring-your-own-substrate examples call what their classes have.

The guide and ``docs/usage/byo-substrate.md`` (which also carries the
overview that used to sit in the README) each show
``CoherentRow`` or ``CoherentObject`` code. An example that calls a method its
class does not have, or passes a keyword its constructor does not take, fails
on a reader's first run
([#649](https://github.com/Cohexa-ai/agent-coherence/issues/649)). These tests
parse every ``python`` block in those sections and check each import, each
constructor call, and each method called on a name bound to one of the classes
against the code. They also check every ``Class.member`` the sections' prose
names.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import re
from pathlib import Path

import pytest

from ccs.adapters.coherent_object import CoherentObject
from ccs.adapters.coherent_row import CoherentRow
from ccs.adapters.substrate import _CHANGE_IS_MADE, CoordinatedSubstrate, SubstrateCoordinatorSession

_REPO = Path(__file__).resolve().parents[1]

_CLASSES: dict[str, type] = {
    cls.__name__: cls
    for cls in (CoherentRow, CoherentObject, CoordinatedSubstrate, SubstrateCoordinatorSession)
}

# Each file, and the heading of its section (None: the whole file).
_SECTIONS: tuple[tuple[str, str | None], ...] = (
    ("docs/guide.md", "## BYO substrate bindings (`CoherentRow`, `CoherentObject`)"),
    ("docs/usage/byo-substrate.md", None),
)

_PYTHON_BLOCK = re.compile(r"^```python\n(.*?)^```", re.MULTILINE | re.DOTALL)
_ANY_BLOCK = re.compile(r"^```([^\n]*)\n(.*?)^```", re.MULTILINE | re.DOTALL)
_CONSTRUCTS_A_CLASS = re.compile(r"\b(?:" + "|".join(_CLASSES) + r")\(")
_PROSE_MEMBER = re.compile(r"`(" + "|".join(_CLASSES) + r")\.([A-Za-z_]\w*)")


def _section(relpath: str, heading: str | None) -> str:
    """The section's text, up to the next top-level heading."""
    text = (_REPO / relpath).read_text(encoding="utf-8")
    if heading is None:
        return text
    assert f"\n{heading}\n" in text, f"{relpath} has no {heading!r} section"
    return text.split(f"\n{heading}\n", 1)[1].split("\n## ", 1)[0]


def _blocks() -> list[tuple[str, str]]:
    """Every ``python`` block in the sections, with an id naming where it is."""
    return [
        (f"{relpath}#{index}", match.group(1))
        for relpath, heading in _SECTIONS
        for index, match in enumerate(_PYTHON_BLOCK.finditer(_section(relpath, heading)))
    ]


def _constructed(node: ast.AST) -> type | None:
    """The class a ``Class(...)`` call constructs, if it is one of ours."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        return _CLASSES.get(node.func.id)
    return None


def _bound_names(tree: ast.AST) -> dict[str, type]:
    """Each name the block binds to an instance of one of the classes, by
    constructing it or by assigning a name already bound, in source order.
    A name assigned anything else is dropped."""
    bound: dict[str, type] = {}
    assigns = sorted((n for n in ast.walk(tree) if isinstance(n, ast.Assign)), key=lambda n: n.lineno)
    for node in assigns:
        cls = _constructed(node.value)
        if cls is None and isinstance(node.value, ast.Name):
            cls = bound.get(node.value.id)
        for name in (t.id for t in node.targets if isinstance(t, ast.Name)):
            if cls is None:
                bound.pop(name, None)
            else:
                bound[name] = cls
    return bound


def _binding_problem(signature: inspect.Signature, call: ast.Call, label: str) -> list[str]:
    """Whether the call's arguments bind to ``signature``; values are not checked."""
    if any(isinstance(arg, ast.Starred) for arg in call.args) or any(
        kw.arg is None for kw in call.keywords
    ):
        return []
    try:
        signature.bind(*call.args, **{kw.arg: kw.value for kw in call.keywords})
    except TypeError as exc:
        return [f"{label}: {exc}"]
    return []


def _instance_signature(method: object) -> inspect.Signature:
    """The signature an instance call sees: ``self`` already bound."""
    signature = inspect.signature(method)
    params = list(signature.parameters.values())
    if params and params[0].name == "self":
        return signature.replace(parameters=params[1:])
    return signature


def _method_problems(call: ast.Call, bound: dict[str, type]) -> list[str]:
    """A method called on a bound instance, or a member named on a class."""
    func = call.func
    if not (isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name)):
        return []
    owner = bound.get(func.value.id) or _CLASSES.get(func.value.id)
    if owner is None:
        return []
    if not hasattr(owner, func.attr):
        return [f"{owner.__name__} has no {func.attr!r} (line {call.lineno})"]
    if func.value.id not in bound:
        return []
    signature = _instance_signature(getattr(owner, func.attr))
    return _binding_problem(signature, call, f"{owner.__name__}.{func.attr}(...)")


def _import_problems(node: ast.ImportFrom) -> list[str]:
    module = importlib.import_module(node.module or "")
    return [f"{node.module} has no {a.name!r}" for a in node.names if not hasattr(module, a.name)]


def _problems(source: str) -> list[str]:
    """Everything in one block that does not exist or does not bind."""
    tree = ast.parse(source)
    bound = _bound_names(tree)
    problems: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            problems += _import_problems(node)
        if not isinstance(node, ast.Call):
            continue
        cls = _constructed(node)
        if cls is not None:
            problems += _binding_problem(inspect.signature(cls), node, f"{cls.__name__}(...)")
        problems += _method_problems(node, bound)
    return problems


_BLOCKS = _blocks()


@pytest.mark.parametrize("source", [s for _, s in _BLOCKS], ids=[i for i, _ in _BLOCKS])
def test_each_example_calls_only_what_its_class_has(source: str) -> None:
    problems = _problems(source)
    assert not problems, "\n".join(problems)


@pytest.mark.parametrize("relpath", [p for p, _ in _SECTIONS])
def test_each_section_shows_a_binding_this_test_can_see(relpath: str) -> None:
    """Each section constructs a binding in a block, so the check above never
    passes on a section whose examples it no longer finds."""
    blocks = [s for i, s in _BLOCKS if i.startswith(f"{relpath}#")]
    constructed = {
        cls
        for source in blocks
        for node in ast.walk(ast.parse(source))
        if (cls := _constructed(node)) is not None
    }
    assert constructed & {CoherentRow, CoherentObject}, f"{relpath}: no binding constructed"


@pytest.mark.parametrize("relpath,heading", _SECTIONS, ids=[p for p, _ in _SECTIONS])
def test_every_block_that_constructs_a_class_is_tagged_python(relpath: str, heading: str | None) -> None:
    """A block tagged ``py`` or left untagged would drop out of the checks above
    without failing them."""
    untagged = [
        tag or "(no tag)"
        for tag, body in _ANY_BLOCK.findall(_section(relpath, heading))
        if tag.strip() != "python" and _CONSTRUCTS_A_CLASS.search(body)
    ]
    assert not untagged, f"{relpath}: blocks that construct a class are tagged {untagged}"


@pytest.mark.parametrize("relpath,heading", _SECTIONS, ids=[p for p, _ in _SECTIONS])
def test_prose_names_only_members_the_classes_have(relpath: str, heading: str | None) -> None:
    named = _PROSE_MEMBER.findall(_section(relpath, heading))
    missing = sorted({f"{cls}.{member}" for cls, member in named if not hasattr(_CLASSES[cls], member)})
    assert not missing, f"{relpath} names members that do not exist: {missing}"


def test_the_recovery_steps_quote_the_words_the_errors_use() -> None:
    """The first step after a ``CommitUnconfirmed`` goes by those words."""
    steps = _section("docs/usage/byo-substrate.md", None).split("### After a `CommitUnconfirmed`\n", 1)[1]

    assert _CHANGE_IS_MADE.startswith("The change is made")
    assert "`The change is made`" in steps.split("\n2. ", 1)[0]
