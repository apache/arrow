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

"""Add runtime docstrings to wheel stubs without Cython's signature headers."""

import ast
from importlib.machinery import PathFinder
from itertools import pairwise
from pathlib import Path
import re
import sys
from types import GetSetDescriptorType
from unittest.mock import patch


def _strip_signature(obj, doc):
    if not doc or doc == "None":
        return None
    # docstring-adder calls get_runtime_docstring recursively, so it compares
    # the raw instance docstring with the filtered class docstring. Compare
    # the two raw docstrings instead.
    if not isinstance(obj, type) and doc == getattr(type(obj), "__doc__", None):
        return None
    # Cython can expose a public attribute's declaration as its only docstring.
    if isinstance(obj, GetSetDescriptorType) and re.fullmatch(
        rf"{re.escape(obj.__name__)}: (?:\w+(?:\.\w+)*|'\w+')", doc
    ):
        return None

    header, _, body = doc.partition("\n\n")
    match = re.fullmatch(r"([\w.]+)\(.*\)(?: -> .+)?", header)
    if not match:
        return doc

    if isinstance(obj, property):
        obj = obj.fget
    name = getattr(obj, "__name__", "")
    names = {name, getattr(obj, "__qualname__", None)}
    if name.startswith("__") and name.endswith("__"):
        # Cython spells __float__ as float(self), for example.
        names.add(name.strip("_"))
    return (body or None) if match[1] in names else doc


def _add_compute_alias_docstrings(source, quote):
    # docstring-adder skips functions assigned to names. Compute aliases
    # share a signature, but each has its own runtime documentation.
    import pyarrow.compute as pc

    lines = source.split("\n")
    for stmt, following in pairwise([*ast.parse(source).body, None]):
        match stmt, following:
            case _, ast.Expr(value=ast.Constant(value=str())):
                continue
            case ast.Assign(
                targets=[ast.Name(id=name)],
                value=ast.Call(func=ast.Name(id="_clone_signature")),
            ), _:
                func = getattr(pc, name, None)
                if func is not None and func.__doc__:
                    lines[stmt.end_lineno - 1] += "\n" + quote(func.__doc__)
    return "\n".join(lines)


def main(import_root, stubs_dir):
    import add_docstrings

    # Never fill gaps in the staged package from an editable installation.
    class StagedPyArrow:
        @staticmethod
        def find_spec(fullname, path, target=None):
            if fullname == "pyarrow":
                path = [import_root]
            elif not fullname.startswith("pyarrow."):
                return None
            spec = PathFinder.find_spec(fullname, path, target)
            if spec is None:
                raise ModuleNotFoundError(
                    f"No module named {fullname!r}", name=fullname
                )
            return spec

    sys.meta_path.insert(0, StagedPyArrow)
    import pyarrow.lib
    print(f"Adding docstrings to the stubs in {stubs_dir} from {pyarrow.lib.__file__}")

    # Filter only the text copied by docstring-adder. Sphinx and help() need
    # the embedded signatures on the runtime objects.
    original = add_docstrings.get_runtime_docstring

    def get_runtime_docstring(runtime):
        return _strip_signature(runtime.inner, original(runtime))

    with patch.object(add_docstrings, "get_runtime_docstring", get_runtime_docstring):
        try:
            add_docstrings._main(["--packages", stubs_dir])
        except SystemExit as exc:
            if exc.code:
                raise

    compute = Path(stubs_dir) / "compute.pyi"
    source = compute.read_text(encoding="utf-8")
    updated = _add_compute_alias_docstrings(
        source, add_docstrings.triple_quoted_docstring
    )
    add_docstrings.check_no_destructive_changes(compute, source, updated)
    compute.write_text(updated, encoding="utf-8")

    tree = ast.parse((Path(stubs_dir) / "lib.pyi").read_text(encoding="utf-8"))
    if not any(
        ast.get_docstring(node)
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "Array"
    ):
        raise RuntimeError("docstring-adder did not add docstrings to lib.pyi")


if __name__ == "__main__":
    main(*sys.argv[1:])
