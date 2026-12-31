# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The public-API manifest of ``ccs``, computed from the installed package.

A tool that checks code built on this package computes this manifest from the
installed package, with :func:`build_manifest` or
``python -m ccs.testing.public_api``, to tell the public ``ccs`` names from
internal ones and to find calls to registry members that change stored state.
The generator reads source files and imports nothing else from ``ccs``: it
works on a wheel install, where the sources ship in ``site-packages``, as on a
source tree, and none of the package's optional dependencies need be
installed. The manifest holds two things:

``modules``
    Every public module and the names it makes public. A module is public when
    no part of its dotted name starts with ``_``. Its public names are its
    ``__all__`` when it declares one, which must be a literal list of strings,
    and otherwise every name it defines at top level (function, class or
    assignment) that does not start with ``_``. Imported names are not public
    unless ``__all__`` lists them. This is the PEP 8 rule for public
    interfaces, read from the source without importing it.

``registry_writer_members``
    The registry members that can change stored state, named so a check can
    refuse calls to them. They are read from the reference registry,
    ``SqliteArtifactRegistry``: a public member is a writer when it, or a
    method or module-level function in ``sqlite_registry.py`` it reaches, calls
    the read-only guard (``_guard_writable``), opens a write transaction
    (``_durable_txn``), or holds a statement that writes (``INSERT INTO``,
    ``UPDATE ... SET``, ``DELETE FROM`` and the like), written inline or held
    in a module-level or class-level string constant it names (a class-level
    one read through ``self``, ``cls`` or the class name), whether the
    constant is a literal, an f-string, a ``+`` of them, or a template
    filled with ``%`` or ``.format()``. A member the registry protocols
    declare but the reference registry does not define counts as a writer,
    since nothing shows it only reads. Calls into other
    modules are not followed, nor are constants imported from them, and a
    statement kept in a dict, list or tuple is not read.

Usage::

    python -m ccs.testing.public_api                  # print the manifest as JSON
    python -m ccs.testing.public_api --output PATH    # write it to PATH instead
    python -m ccs.testing.public_api --src-root DIR   # read DIR/ccs, not the installed package

Exit status: 0 when the manifest was printed or written; 1 when the sources
cannot be read as a public surface or the output file cannot be written, with
the reason on stderr and nothing on stdout; 2 when the arguments are not
understood.

Stdlib only.
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from collections.abc import Iterator, Sequence
from pathlib import Path

__all__ = [
    "ManifestError",
    "build_manifest",
    "main",
    "public_modules",
    "registry_writer_members",
    "render",
]

_FORMAT = 1
_EXIT_OK = 0
_EXIT_FAILED = 1  # argparse exits 2 on arguments it does not understand

_REFERENCE_REGISTRY = ("ccs/coordinator/sqlite_registry.py", "SqliteArtifactRegistry")
_REGISTRY_PROTOCOLS = (
    "ccs/coordinator/registry_protocol.py",
    (
        "RegistryBase",
        "SqliteExtended",
        "ForeignWriteDetection",
        "EffectRecordStore",
        "EffectLeaseStore",
        "LivenessSweepStore",
        "CoordinatorEpochStore",
        "WriteAcquireStore",
        "HeldCommitStore",
    ),
)
_WRITE_EVIDENCE_ATTRIBUTES = frozenset({"_guard_writable", "_durable_txn"})
# The names a method reads the reference registry's class-level constants through.
_CLASS_RECEIVERS = frozenset({"self", "cls", _REFERENCE_REGISTRY[1]})
_WRITE_SQL = re.compile(
    r"\b(insert\s+(or\s+\w+\s+)?into|update\s+\w+\s+set|delete\s+from|replace\s+into"
    r"|create\s+(table|index|unique|trigger|view)|drop\s+(table|index|trigger|view)"
    r"|alter\s+table|begin\s+(immediate|exclusive|deferred)|pragma\s+user_version\s*=)\b",
    re.IGNORECASE,
)


class ManifestError(ValueError):
    """The sources cannot be read as a public surface; the message says where."""


def _installed_src_root() -> Path:
    """The directory that holds the ``ccs`` package this module ships in."""
    return Path(__file__).resolve().parents[2]


def _parse_file(path: Path, label: str) -> ast.Module:
    try:
        return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, UnicodeDecodeError, SyntaxError) as exc:
        raise ManifestError(f"{label}: cannot be read: {exc}") from exc


def _module_name(src_root: Path, path: Path) -> str | None:
    parts = list(path.relative_to(src_root).with_suffix("").parts)
    if parts[-1] == "__init__":
        parts.pop()
    if not parts or any(part.startswith("_") for part in parts):
        return None
    return ".".join(parts)


def _top_level_statements(body: list[ast.stmt]) -> Iterator[ast.stmt]:
    """Top-level statements, including those inside a top-level ``if`` or ``try``."""
    for node in body:
        yield node
        if isinstance(node, ast.If):
            yield from _top_level_statements(node.body + node.orelse)
        elif isinstance(node, ast.Try):
            branches = node.body + node.orelse + node.finalbody
            for handler in node.handlers:
                branches += handler.body
            yield from _top_level_statements(branches)


def _string_list(node: ast.expr | None, module: str) -> list[str]:
    if isinstance(node, (ast.List, ast.Tuple)) and all(
        isinstance(item, ast.Constant) and isinstance(item.value, str) for item in node.elts
    ):
        return [item.value for item in node.elts]  # type: ignore[union-attr]
    raise ManifestError(f"{module}: __all__ must be a literal list of names")


def _declared_all(tree: ast.Module, module: str) -> list[str] | None:
    names: list[str] | None = None
    for node in _top_level_statements(tree.body):
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id == "__all__" for t in targets):
                names = _string_list(node.value, module)
        elif isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name) and node.target.id == "__all__":
            names = (names or []) + _string_list(node.value, module)
        elif (
            isinstance(node, ast.Expr)
            and isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Attribute)
            and isinstance(node.value.func.value, ast.Name)
            and node.value.func.value.id == "__all__"
        ):
            if node.value.func.attr != "extend" or len(node.value.args) != 1:
                raise ManifestError(f"{module}: __all__ is changed in a way this cannot read")
            names = (names or []) + _string_list(node.value.args[0], module)
    return names


def _defined_names(tree: ast.Module) -> list[str]:
    names: list[str] = []
    for node in _top_level_statements(tree.body):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.append(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                elements = target.elts if isinstance(target, ast.Tuple) else [target]
                names.extend(e.id for e in elements if isinstance(e, ast.Name))
    return names


def public_modules(src_root: Path) -> dict[str, list[str]]:
    """Each public module under ``src_root/ccs`` and its sorted public names."""
    modules: dict[str, list[str]] = {}
    for path in sorted((src_root / "ccs").rglob("*.py")):
        module = _module_name(src_root, path)
        if module is None:
            continue
        tree = _parse_file(path, module)
        declared = _declared_all(tree, module)
        names = declared if declared is not None else _defined_names(tree)
        modules[module] = sorted({name for name in names if declared is not None or not name.startswith("_")})
    return modules


def _parse(src_root: Path, relative: str) -> ast.Module:
    path = src_root / relative
    if not path.is_file():
        raise ManifestError(f"{relative} is missing")
    return _parse_file(path, relative)


def _class(tree: ast.Module, name: str, relative: str) -> ast.ClassDef:
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == name:
            return node
    raise ManifestError(f"{relative} defines no class {name}")


def _functions(body: list[ast.stmt]) -> dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
    return {node.name: node for node in body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}


def _sql_text(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(part.value if isinstance(part, ast.Constant) else "x" for part in node.values)
    return None


def _constant_text(node: ast.AST, known: dict[str, str]) -> str | None:
    """The text of a string literal, an f-string, a name bound to one, a ``+``
    of them, or a template filled with ``%`` or ``.format()``.

    In a ``+`` with text on one side, an operand this cannot read stands in as
    ``x``, as a formatted value in an f-string does, so the readable part still
    counts. A filled template is read as the template."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _constant_text(node.left, known), _constant_text(node.right, known)
        if left is None and right is None:
            return None
        return ("x" if left is None else left) + ("x" if right is None else right)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mod):
        return _constant_text(node.left, known)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "format":
        return _constant_text(node.func.value, known)
    if isinstance(node, ast.Name):
        return known.get(node.id)
    return _sql_text(node)


def _string_constants(body: list[ast.stmt], known: dict[str, str]) -> dict[str, str]:
    """Names this body binds to string text. A name bound more than once keeps
    every text it was given, so a statement held by any binding still counts."""
    texts: dict[str, str] = {}
    for node in _top_level_statements(body):
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            text = _constant_text(node.value, {**known, **texts})
            for target in (t for t in targets if isinstance(t, ast.Name) and text is not None):
                texts[target.id] = f"{texts[target.id]}\n{text}" if target.id in texts else text
    return texts


def _loaded_constant(node: ast.AST) -> str | None:
    """The key a load of a module-level (``NAME``) or class-level constant is
    held under; a class-level one is read through ``self``, ``cls`` or the
    registry class's own name, and kept as ``self.NAME``."""
    if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
        return node.id
    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id in _CLASS_RECEIVERS:
        return f"self.{node.attr}"
    return None


def _without_docstring(function: ast.FunctionDef | ast.AsyncFunctionDef) -> list[ast.stmt]:
    body = function.body
    if body and isinstance(body[0], ast.Expr) and _sql_text(body[0].value) is not None:
        return body[1:]
    return body


def _scan(
    function: ast.FunctionDef | ast.AsyncFunctionDef, module_functions: set[str], constants: dict[str, str]
) -> tuple[bool, set[str]]:
    """Whether ``function`` itself shows a write, and the names it reaches."""
    writes = False
    reaches: set[str] = set()
    for node in (inner for statement in _without_docstring(function) for inner in ast.walk(statement)):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "self":
            reaches.add(f"self.{node.attr}")
            writes = writes or node.attr in _WRITE_EVIDENCE_ATTRIBUTES
        elif isinstance(node, ast.Name) and node.id in module_functions:
            reaches.add(node.id)
        key = _loaded_constant(node)
        text = _sql_text(node) if key is None else constants.get(key)
        if text is not None and _WRITE_SQL.search(text):
            writes = True
    return writes, reaches


def _protocol_members(src_root: Path) -> set[str]:
    relative, names = _REGISTRY_PROTOCOLS
    tree = _parse(src_root, relative)
    members: set[str] = set()
    for name in names:
        members |= set(_functions(_class(tree, name, relative).body))
    return {member for member in members if not member.startswith("_")}


def registry_writer_members(src_root: Path) -> list[str]:
    """Sorted public registry members that can change stored state."""
    relative, class_name = _REFERENCE_REGISTRY
    tree = _parse(src_root, relative)
    module_functions = _functions(tree.body)
    function_names = set(module_functions)
    registry = _class(tree, class_name, relative)
    methods = _functions(registry.body)
    module_constants = _string_constants(tree.body, {})
    constants = {
        **module_constants,
        **{f"self.{name}": text for name, text in _string_constants(registry.body, module_constants).items()},
    }
    graph: dict[str, tuple[bool, set[str]]] = {
        **{name: _scan(fn, function_names, constants) for name, fn in module_functions.items()},
        **{f"self.{name}": _scan(fn, function_names, constants) for name, fn in methods.items()},
    }
    writers = {node for node, (writes, _) in graph.items() if writes}
    grown = True
    while grown:
        grown = False
        for node, (_, reaches) in graph.items():
            if node not in writers and reaches & writers:
                writers.add(node)
                grown = True
    public = {name for name in methods if not name.startswith("_")}
    unproven = _protocol_members(src_root) - public
    return sorted({name for name in public if f"self.{name}" in writers} | unproven)


def build_manifest(src_root: Path | None = None) -> dict[str, object]:
    """The manifest of the ``ccs`` package under ``src_root``.

    ``src_root`` is the directory that holds the ``ccs`` package; by default,
    the one this module was imported from, so an installed wheel is read from
    ``site-packages``.
    """
    root = _installed_src_root() if src_root is None else Path(src_root)
    if not (root / "ccs").is_dir():
        raise ManifestError(f"{root} holds no ccs package")
    return {
        "about": (
            "Public names of each public ccs module, and the registry members that can "
            "change stored state. Computed from the package sources by ccs.testing.public_api."
        ),
        "format": _FORMAT,
        "modules": public_modules(root),
        "registry_writer_members": registry_writer_members(root),
    }


def render(manifest: dict[str, object]) -> str:
    """The manifest as stable JSON text: sorted keys, one trailing newline."""
    return json.dumps(manifest, indent=1, sort_keys=True) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ccs.testing.public_api",
        description="Print the public-API manifest of the installed ccs package as JSON.",
    )
    parser.add_argument("--output", type=Path, help="write the manifest to this file instead of stdout")
    parser.add_argument(
        "--src-root", type=Path, help="read the ccs package in this directory instead of the installed one"
    )
    args = parser.parse_args(argv)
    try:
        text = render(build_manifest(args.src_root))
    except ManifestError as exc:
        print(exc, file=sys.stderr)
        return _EXIT_FAILED
    if args.output is None:
        sys.stdout.write(text)
        return _EXIT_OK
    try:
        args.output.write_text(text, encoding="utf-8")
    except OSError as exc:
        print(f"cannot write {args.output}: {exc}", file=sys.stderr)
        return _EXIT_FAILED
    return _EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
