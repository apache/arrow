# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Extract docstrings from the pyarrow runtime and insert them into stub files.

Usage:
    python scripts/update_stub_docstrings.py <install_prefix> <source_dir>
"""

import argparse
import ast
import importlib
import importlib.machinery
import inspect
import os
import shutil
import sys
import tempfile
from pathlib import Path


def _get_docstring(parent, name):
    """Return (runtime_obj, cleaned_docstring) for `name` on `parent`."""
    if isinstance(parent, type) and name.startswith("__") and not name.endswith("__"):
        lookup = f"_{parent.__name__.lstrip('_')}{name}"
    else:
        lookup = name

    try:
        obj = inspect.getattr_static(parent, lookup)
    except AttributeError:
        return None, None
    if isinstance(obj, (staticmethod, classmethod)):
        obj = obj.__func__

    doc = getattr(obj, "__doc__", None)
    if not isinstance(doc, str):
        return obj, None

    # Skip boilerplate docstrings inherited from `object` or `type(obj)`.
    if isinstance(parent, type) and name in object.__dict__:
        if doc == getattr(object.__dict__[name], "__doc__", None):
            return obj, None
    if obj is not type and doc == getattr(type(obj), "__doc__", None):
        return obj, None

    cleaned = inspect.cleandoc(doc)
    # Strip Cython's embedded signature only from the stub docstring.
    doc_lines = cleaned.splitlines()
    parent_name = getattr(parent, "__name__", None)
    qualname = getattr(obj, "__qualname__", None)
    prefixes = tuple(
        f"{prefix}("
        for prefix in (
            name,
            name.strip("_") if name.startswith("__") and name.endswith("__") else None,
            f"{parent_name}.{name}" if parent_name else None,
            qualname,
        )
        if prefix
    )
    if (
        doc_lines
        and doc_lines[0].startswith(prefixes)
        and (len(doc_lines) == 1 or doc_lines[1] == "")
    ):
        cleaned = "\n".join(doc_lines[2:]).strip()

    return obj, (cleaned or None)


def _format_docstring(doc, indent):
    """Format a cleaned docstring as an indented triple-quoted string literal."""
    if not all(c in ("\n", "\t") or c.isprintable() for c in doc):
        return f"{indent}{doc!r}"

    escaped = doc.replace("\\", "\\\\")
    if '"""' not in escaped:
        quote = '"""'
    elif "'''" not in escaped:
        quote = "'''"
    else:
        return f"{indent}{doc!r}"

    if escaped.endswith(quote[0]):
        escaped = escaped[:-1] + "\\" + escaped[-1]
    if "\n" not in escaped:
        return f"{indent}{quote}{escaped}{quote}"

    body = "\n".join(
        f"{indent}{line}" if line else "" for line in escaped.splitlines()
    )
    return f"{indent}{quote}\n{body}\n{indent}{quote}"


def _indent(line):
    return line[:len(line) - len(line.lstrip(" \t"))]


def _first_line(stmt):
    first = stmt.decorator_list[0] if getattr(stmt, "decorator_list", None) else stmt
    return first.lineno - 1


def _is_ellipsis(node):
    return (
        isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and node.value.value is Ellipsis
    )


def _is_str_stmt(node):
    return (
        isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and isinstance(node.value.value, str)
    )


def _is_clone_signature(stmt):
    return (
        isinstance(stmt, ast.Assign)
        and len(stmt.targets) == 1
        and isinstance(stmt.targets[0], ast.Name)
        and isinstance(stmt.value, ast.Call)
        and isinstance(stmt.value.func, ast.Name)
        and stmt.value.func.id == "_clone_signature"
    )


def _strip_docstrings(tree):
    """Return an AST dump with docstrings and ellipsis-only bodies stripped."""
    def strip_suite(body):
        if body and _is_str_stmt(body[0]):
            body = body[1:]
        result = []
        i = 0
        while i < len(body):
            stmt = body[i]
            if isinstance(stmt, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                stmt.body = strip_suite(stmt.body)
                if len(stmt.body) == 1 and _is_ellipsis(stmt.body[0]):
                    stmt.body = []
                result.append(stmt)
            else:
                result.append(stmt)
                if (
                    _is_clone_signature(stmt)
                    and i + 1 < len(body)
                    and _is_str_stmt(body[i + 1])
                ):
                    i += 1
            i += 1
        return result

    tree.body = strip_suite(tree.body)
    return ast.dump(tree)


def _add_docstrings_to_source(source, runtime_module, *, include_module_doc=True):
    """Insert runtime docstrings into stub `source` without reformatting it."""
    tree = ast.parse(source)
    lines = source.splitlines(keepends=True)
    edits = []  # (start_line, end_line, replacement_lines)
    added = 0

    def insert_def_doc(node, doc):
        nonlocal added
        body0 = node.body[0]
        idx = _first_line(body0)
        raw = lines[idx].encode("utf-8")
        before = raw[:body0.col_offset].decode("utf-8")

        if before.rstrip().endswith(":"):
            if len(node.body) != 1 or not _is_ellipsis(body0):
                return
            after = raw[body0.end_col_offset:].decode("utf-8")
            if not after.endswith("\n"):
                after += "\n"
            indent = _indent(lines[node.lineno - 1]) + "    "
            edits.append((idx, idx + 1, [
                f"{before.rstrip()}{after}",
                f"{_format_docstring(doc, indent)}\n",
            ]))
        else:
            doc_line = f"{_format_docstring(doc, _indent(lines[idx]))}\n"
            if len(node.body) == 1 and _is_ellipsis(body0):
                edits.append((idx, idx + 1, [doc_line]))
            else:
                edits.append((idx, idx, [doc_line]))
        added += 1

    def visit_suite(body, parent):
        nonlocal added
        seen_funcs = set()
        for i, stmt in enumerate(body):
            next_stmt = body[i + 1] if i + 1 < len(body) else None
            if isinstance(stmt, ast.ClassDef):
                obj, doc = _get_docstring(parent, stmt.name)
                if obj is None:
                    continue
                if doc and ast.get_docstring(stmt, clean=False) is None:
                    insert_def_doc(stmt, doc)
                visit_suite(stmt.body, obj)
            elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if stmt.name in seen_funcs:
                    continue
                seen_funcs.add(stmt.name)
                _, doc = _get_docstring(parent, stmt.name)
                if doc and ast.get_docstring(stmt, clean=False) is None:
                    insert_def_doc(stmt, doc)
            elif _is_clone_signature(stmt) and not (
                next_stmt is not None and _is_str_stmt(next_stmt)
            ):
                _, doc = _get_docstring(parent, stmt.targets[0].id)
                if doc:
                    end_idx = stmt.end_lineno
                    if not lines[end_idx - 1].endswith("\n"):
                        lines[end_idx - 1] += "\n"
                    indent = _indent(lines[stmt.lineno - 1])
                    edits.append((end_idx, end_idx, [
                        f"{_format_docstring(doc, indent)}\n",
                    ]))
                    added += 1

    mod_doc = getattr(runtime_module, "__doc__", None) if include_module_doc else None
    if isinstance(mod_doc, str) and ast.get_docstring(tree, clean=False) is None:
        cleaned = inspect.cleandoc(mod_doc)
        if cleaned:
            idx = _first_line(tree.body[0]) if tree.body else len(lines)
            edits.append((idx, idx, [f"{_format_docstring(cleaned, '')}\n\n"]))
            added += 1

    visit_suite(tree.body, runtime_module)

    for start, end, replacement in sorted(
        edits, key=lambda e: (e[0], e[1]), reverse=True
    ):
        lines[start:end] = replacement

    updated = "".join(lines)
    updated_tree = ast.parse(updated)
    if _strip_docstrings(tree) != _strip_docstrings(updated_tree):
        raise RuntimeError(
            f"Docstring injection altered stub AST for {runtime_module.__name__}"
        )
    return updated, added


def _module_name_for_stub(stub_file, stubs_dir):
    parts = list(stub_file.relative_to(stubs_dir).with_suffix("").parts)
    if parts[0] == "__lib":
        return "pyarrow.lib"
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join(["pyarrow", *parts])


def _unbuilt_optional_extension(exc, pyarrow_dir):
    """Return the missing optional PyArrow extension if its binary is absent."""
    # Modules such as pyarrow.acero raise their own ImportError when the
    # extension is missing; the ModuleNotFoundError is the context of that.
    while exc is not None and not isinstance(exc, ModuleNotFoundError):
        exc = exc.__cause__ or exc.__context__
    missing = getattr(exc, "name", None) or ""
    if not missing.startswith("pyarrow._") and missing != "pyarrow.gandiva":
        return None
    ext_name = missing.removeprefix("pyarrow.")
    is_built = any(
        (pyarrow_dir / f"{ext_name}{suffix}").exists()
        for suffix in importlib.machinery.EXTENSION_SUFFIXES
    )
    return None if is_built else missing


def add_docstrings_to_stubs(stubs_dir):
    """Update all stub files in stubs_dir with docstrings from the pyarrow runtime."""
    stubs_dir = Path(stubs_dir)
    import pyarrow.lib

    pyarrow_dir = Path(pyarrow.lib.__file__).resolve().parent
    print(f"Adding docstrings to the stubs in {stubs_dir} from {pyarrow.lib.__file__}")

    total = 0
    lib_docs = 0
    for stub_file in sorted(stubs_dir.rglob("*.pyi")):
        # cffi.pyi only declares variables, so avoid a build dependency on cffi.
        if stub_file.name in ("_stubs_typing.pyi", "cffi.pyi"):
            continue

        rel = stub_file.relative_to(stubs_dir)
        # Importing pyarrow.tests.util would require pytest at build time.
        if rel.parts[0] == "tests":
            continue

        module_name = _module_name_for_stub(stub_file, stubs_dir)
        try:
            runtime_module = importlib.import_module(module_name)
        except ImportError as exc:
            missing = _unbuilt_optional_extension(exc, pyarrow_dir)
            if missing is None:
                raise
            print(f"  {rel} -> skipped (optional extension {missing} not built)")
            continue

        source = stub_file.read_text(encoding="utf-8")
        is_split_lib = rel.parts[0] == "__lib"
        updated, count = _add_docstrings_to_source(
            source, runtime_module, include_module_doc=not is_split_lib
        )
        stub_file.write_text(updated, encoding="utf-8")
        print(f"  {rel} -> {module_name} ({count})")
        total += count
        if module_name == "pyarrow.lib":
            lib_docs += count

    if lib_docs == 0:
        raise RuntimeError("Docstring injection produced no docstrings for pyarrow.lib")
    return total


def _link_or_copy(source, destination):
    # Prefer symlinks (faster, no disk use) but fall back to copying when the
    # filesystem doesn't support them (e.g. Docker volumes, network mounts).
    if sys.platform != "win32":
        try:
            os.symlink(source, destination)
            return
        except OSError:
            pass

    if source.is_dir():
        shutil.copytree(source, destination, symlinks=(sys.platform != "win32"))
    else:
        shutil.copy2(source, destination)


def _create_importable_pyarrow(pyarrow_pkg, source_dir, install_pyarrow_dir):
    """
    Assemble an importable pyarrow package inside a temporary directory.

    During wheel builds the .py sources and compiled binary artifacts live in
    separate trees (source checkout vs CMake install prefix). This function
    symlinks (or copies) both into pyarrow_pkg folder so that a plain
    ``import pyarrow`` works and docstrings can be extracted at build time.
    """
    source_pyarrow = source_dir / "pyarrow"
    if not source_pyarrow.exists():
        raise FileNotFoundError(f"PyArrow source package not found: {source_pyarrow}")

    for source_path in sorted(source_pyarrow.iterdir()):
        if source_path.suffix == ".py":
            _link_or_copy(source_path, pyarrow_pkg / source_path.name)
        elif source_path.is_dir() and not source_path.name.startswith((".", "__")):
            _link_or_copy(source_path, pyarrow_pkg / source_path.name)

    for artifact in sorted(install_pyarrow_dir.iterdir()):
        if not artifact.is_file() or artifact.suffix == ".pyi":
            continue

        destination = pyarrow_pkg / artifact.name
        if not destination.exists():
            _link_or_copy(artifact, destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("install_prefix", type=Path,
                        help="CMAKE_INSTALL_PREFIX used by wheel build")
    parser.add_argument("source_dir", type=Path,
                        help="PyArrow source directory")
    args = parser.parse_args()

    install_prefix = args.install_prefix.resolve()
    source_dir = args.source_dir.resolve()
    install_pyarrow_dir = install_prefix / "pyarrow"
    if not install_pyarrow_dir.exists():
        install_pyarrow_dir = install_prefix

    if not any(install_pyarrow_dir.rglob("*.pyi")):
        print("No .pyi files found in install tree, skipping docstring injection")
        sys.exit(0)

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        pyarrow_pkg = Path(tmpdir) / "pyarrow"
        pyarrow_pkg.mkdir()
        _create_importable_pyarrow(pyarrow_pkg, source_dir, install_pyarrow_dir)

        # Use only the standard finders: the import hook of an editable PyArrow
        # install takes precedence over sys.path and would import that build.
        sys.meta_path[:] = [
            importlib.machinery.BuiltinImporter,
            importlib.machinery.FrozenImporter,
            importlib.machinery.PathFinder,
        ]
        sys.path.insert(0, tmpdir)
        add_docstrings_to_stubs(install_pyarrow_dir)
