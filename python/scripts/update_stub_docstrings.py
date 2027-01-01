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
Add runtime docstrings to wheel stubs, then handle Cython and compute aliases.

Usage:
    python scripts/update_stub_docstrings.py <install_prefix> <source_dir>
"""

import ast
from contextlib import contextmanager
import importlib
import importlib.machinery
import importlib.util
from itertools import pairwise
import os
from pathlib import Path
import re
import sys
from textwrap import dedent
from types import GetSetDescriptorType
from unittest.mock import patch


def _clean_docstring(obj, doc):
    """Remove Cython-generated signatures and attribute declarations."""
    if not doc.strip() or doc.strip() == "None":
        return None

    target = obj.fget if isinstance(obj, property) else obj
    name = getattr(target, "__name__", "")
    if name and isinstance(obj, GetSetDescriptorType) and re.fullmatch(
        rf"{re.escape(name)}: (?:[\w.]+|'\w+')", doc.strip()
    ):
        return None

    header, _, body = doc.partition("\n\n")
    # An inherited method's header can name the base class. Cython also
    # spells some special methods without underscores, e.g. float(self).
    match = re.fullmatch(r"(?:\w+\.)*(\w+)\(.*\)(?: -> .+)?", header.strip())
    names = {name}
    if name.startswith("__") and name.endswith("__"):
        names.add(name.strip("_"))
    if match and match[1] in names:
        return dedent(body).strip() or None
    return doc


@contextmanager
def _filter_runtime_docstrings(add_docstrings):
    original = add_docstrings.get_runtime_docstring

    def filtered(runtime):
        # Restore the original during extraction so its recursive comparison
        # against type(obj).__doc__ operates on unmodified docstrings.
        with patch.object(add_docstrings, "get_runtime_docstring", original):
            doc = original(runtime)
        return None if doc is None else _clean_docstring(runtime.inner, doc)

    with patch.object(add_docstrings, "get_runtime_docstring", filtered):
        yield


def _add_compute_alias_docstrings(source, compute):
    # docstring-adder skips functions assigned to names. Compute aliases
    # share a signature, but each has its own runtime documentation.
    lines = source.split("\n")
    for stmt, following in pairwise([*ast.parse(source).body, None]):
        match stmt, following:
            case _, ast.Expr(value=ast.Constant(value=str())):
                continue
            case ast.Assign(
                targets=[ast.Name(id=name)],
                value=ast.Call(func=ast.Name(id="_clone_signature")),
            ), _:
                doc = getattr(compute, name).__doc__
                if doc and doc.strip() != "None":
                    expr = ast.Expr(value=ast.Constant(value=doc))
                    literal = ast.unparse(ast.Module(body=[expr], type_ignores=[]))
                    lines[stmt.end_lineno - 1] += "\n" + literal
    return "\n".join(lines)


def _load_pyarrow(stubs_dir, source_dir):
    """Load pyarrow combining built extensions in stubs_dir with .py sources."""
    source_pyarrow = source_dir / "pyarrow"
    if not source_pyarrow.exists():
        raise FileNotFoundError(f"PyArrow source package not found: {source_pyarrow}")
    if hasattr(os, "add_dll_directory"):
        os.add_dll_directory(str(stubs_dir))

    # Use only the standard finders so an editable PyArrow install cannot
    # shadow the built extensions in stubs_dir.
    sys.meta_path[:] = [
        importlib.machinery.BuiltinImporter,
        importlib.machinery.FrozenImporter,
        importlib.machinery.PathFinder,
    ]
    spec = importlib.util.spec_from_file_location(
        "pyarrow",
        source_pyarrow / "__init__.py",
        submodule_search_locations=[str(stubs_dir), str(source_pyarrow)],
    )
    pkg = importlib.util.module_from_spec(spec)
    sys.modules["pyarrow"] = pkg
    spec.loader.exec_module(pkg)

    import pyarrow.compute as pc
    import pyarrow.lib as lib
    if Path(lib.__file__).parent.resolve() != stubs_dir:
        raise RuntimeError(f"Expected built PyArrow in {stubs_dir}, got {lib.__file__}")
    if Path(pc.__file__).parent.resolve() not in (stubs_dir, source_pyarrow):
        raise RuntimeError(f"Unexpected pyarrow.compute location: {pc.__file__}")
    return lib


_OPTIONAL_IMPORTS = {
    "pyarrow._cuda": "pyarrow._cuda",
    "pyarrow.cuda": "pyarrow._cuda",
    "pyarrow.gandiva": "pyarrow.gandiva",
    "pyarrow.cffi": "cffi",
}


def _import_module(module_name, stubs_dir):
    if module_name == "pyarrow._stubs_typing":
        return None
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name != _OPTIONAL_IMPORTS.get(module_name):
            raise
        print(f"Skipping {module_name}: {exc}", flush=True)
        return None

    if isinstance(module.__loader__, importlib.machinery.ExtensionFileLoader):
        if Path(module.__file__).parent.resolve() != stubs_dir.resolve():
            raise RuntimeError(
                f"Expected built extension in {stubs_dir}, got {module.__file__}"
            )
    return module


def _update_stub(path, module, context):
    import add_docstrings

    source = path.read_text(encoding="utf-8")
    updated = add_docstrings.transform(
        source,
        module,
        module_name=module.__name__,
        stub_file_path=path,
        typeshed_client_context=context,
        blacklisted_objects=frozenset(),
    )
    if module.__name__ == "pyarrow.compute":
        updated = _add_compute_alias_docstrings(updated, module)
    if updated != source:
        add_docstrings.check_no_destructive_changes(path, source, updated)
        path.write_text(updated, encoding="utf-8")


def _verify_core_docstrings(stubs_dir):
    checks = [
        ("lib.pyi", ast.ClassDef, "Array"),
        ("_compute.pyi", ast.ClassDef, "Expression"),
        ("compute.pyi", ast.FunctionDef, "add"),
    ]
    for rel_path, node_type, symbol in checks:
        tree = ast.parse((stubs_dir / rel_path).read_text(encoding="utf-8"))
        if not any(
            ast.get_docstring(node)
            for node in tree.body
            if isinstance(node, node_type) and node.name == symbol
        ):
            raise RuntimeError(
                f"docstring-adder did not add docstring for {symbol} in {rel_path}"
            )


def main(install_prefix, source_dir):
    # Import lazily before restricting sys.meta_path so unit tests run
    # without docstring-adder installed.
    import add_docstrings
    import typeshed_client

    install_prefix = install_prefix.resolve()
    source_dir = source_dir.resolve()
    stubs_dir = install_prefix / "pyarrow"
    if not stubs_dir.exists():
        stubs_dir = install_prefix
    if stubs_dir.name != "pyarrow":
        raise RuntimeError(f"The stubs must be in a pyarrow directory: {stubs_dir}")

    lib = _load_pyarrow(stubs_dir, source_dir)
    print(f"Adding docstrings to {stubs_dir} from {lib.__file__}", flush=True)

    context = typeshed_client.get_search_context(
        typeshed=None,
        search_path=[stubs_dir.parent],
        version=sys.version_info[:2],
    )
    with _filter_runtime_docstrings(add_docstrings):
        for module_name, path in typeshed_client.get_all_stub_files(context):
            if not path.is_relative_to(stubs_dir):
                continue
            module = _import_module(module_name, stubs_dir)
            if module is not None:
                _update_stub(path, module, context)

    _verify_core_docstrings(stubs_dir)


if __name__ == "__main__":
    install_prefix, source_dir = map(Path, sys.argv[1:])
    main(install_prefix, source_dir)
