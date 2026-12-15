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

import ast
import importlib.util
import shutil
import textwrap
import types
from pathlib import Path
from typing import Any

import pytest

PYTHON_DIR = Path(__file__).resolve().parents[1]
SCRIPT_PATH = PYTHON_DIR / "scripts" / "update_stub_docstrings.py"


def _load_script() -> Any:
    spec = importlib.util.spec_from_file_location("update_stub_docstrings", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_docstring_insertion() -> None:
    mod = _load_script()

    runtime = types.ModuleType("demo")
    runtime.__doc__ = "Module docstring."

    class AttrFirst:
        """AttrFirst class doc.\n\n        Includes \\d+ regex and trailing quote "."""

        def __init__(self) -> None:
            pass

        def keys(self) -> list[str]:
            """AttrFirst.keys(self)\n\nReturn keys."""
            return []

        def sig_only(self) -> None:
            """AttrFirst.sig_only(self)"""

        @property
        def size(self) -> int:
            """Return size."""
            return 0

        @size.setter
        def size(self, v: int) -> None:
            pass

        @staticmethod
        def helper() -> None:
            """Static helper."""

        @classmethod
        def make(cls) -> "AttrFirst":
            """Class constructor."""
            return cls()

        def __secret(self) -> None:
            """Mangled doc."""

    class InlineEmpty:
        '''Inline empty doc with """ triple quotes.'''

    class BlockEmpty:
        """Block empty doc with \"\"\" and ''' both."""

    def multi(a: Any, b: Any) -> Any:
        """multi(a, b)\n\nFirst line.\n\nParameters\n----------\na : int\n"""
        return a

    def cloned(a: Any, b: Any) -> Any:
        """Cloned function doc."""
        return a

    setattr(runtime, "AttrFirst", AttrFirst)
    setattr(runtime, "InlineEmpty", InlineEmpty)
    setattr(runtime, "BlockEmpty", BlockEmpty)
    setattr(runtime, "multi", multi)
    setattr(runtime, "cloned", cloned)

    stub = textwrap.dedent("""\
        # Licensed to Apache
        from typing import ClassVar, overload

        class AttrFirst:
            __hash__: ClassVar[None]  # type: ignore[assignment]
            def __init__(self) -> None: ...
            def keys(self) -> list[str]: ...  # type: ignore[override]  # noqa: E501
            def sig_only(self) -> None: ...
            @property
            def size(self) -> int: ...
            @size.setter
            def size(self, v: int) -> None: ...
            @staticmethod
            def helper() -> None: ...
            @classmethod
            def make(
                cls,
            ) -> AttrFirst: ...
            def __secret(self) -> None: ...

        class InlineEmpty: ...  # stub
        class BlockEmpty:
            ...

        @overload
        def multi(a: int, b: int) -> int: ...
        @overload
        def multi(a: str, b: str) -> str: ...
        cloned = _clone_signature(multi)""").rstrip("\n")

    out, added = mod._add_docstrings_to_source(stub, runtime)
    assert added == 11
    assert out.startswith("# Licensed to Apache\n")
    assert "# type: ignore[override]  # noqa: E501" in out
    assert "# type: ignore[assignment]" in out
    assert "# stub" in out

    tree = ast.parse(out)
    assert ast.get_docstring(tree) == "Module docstring."

    classes = {n.name: n for n in tree.body if isinstance(n, ast.ClassDef)}
    assert (
        ast.get_docstring(classes["AttrFirst"])
        == 'AttrFirst class doc.\n\nIncludes \\d+ regex and trailing quote ".'
    )
    assert (
        ast.get_docstring(classes["InlineEmpty"])
        == 'Inline empty doc with """ triple quotes.'
    )
    assert (
        ast.get_docstring(classes["BlockEmpty"])
        == 'Block empty doc with """ and \'\'\' both.'
    )

    methods: dict[str, list[str | None]] = {}
    for node in classes["AttrFirst"].body:
        if isinstance(node, ast.FunctionDef):
            methods.setdefault(node.name, []).append(ast.get_docstring(node))
    assert methods == {
        "__init__": [None],
        "keys": ["Return keys."],
        "sig_only": [None],
        "size": ["Return size.", None],
        "helper": ["Static helper."],
        "make": ["Class constructor."],
        "__secret": ["Mangled doc."],
    }

    multis = [
        ast.get_docstring(n)
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name == "multi"
    ]
    assert multis == ["First line.\n\nParameters\n----------\na : int", None]

    # Cloned function docstring is inserted right after the assignment.
    last_two = tree.body[-2:]
    assert isinstance(last_two[0], ast.Assign)
    assert isinstance(last_two[1], ast.Expr)
    assert isinstance(last_two[1].value, ast.Constant)
    assert last_two[1].value.value == "Cloned function doc."

    # Idempotent on a second pass.
    out2, added2 = mod._add_docstrings_to_source(out, runtime)
    assert added2 == 0
    assert out2 == out


@pytest.mark.parametrize(
    "mutated",
    [
        "def f(x: str) -> int:\n    '''doc'''\nclass C:\n    a: int\nx = 1\n",
        "def f(x: int) -> int: ...\nclass C:\n    '''doc'''\nx = 1\n",
        "def f(x: int) -> int: ...\nclass C:\n    a: int\nx = 1\n'''stray'''\n",
    ],
)
def test_strip_docstrings_detects_ast_changes(mutated: str) -> None:
    mod = _load_script()
    original = "def f(x: int) -> int: ...\nclass C:\n    a: int\nx = 1\n"
    assert mod._strip_docstrings(ast.parse(original)) != mod._strip_docstrings(
        ast.parse(mutated)
    )


def test_add_docstrings_rejects_corrupted_ast(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _load_script()
    runtime = types.ModuleType("demo")

    def f() -> None:
        """Doc."""

    setattr(runtime, "f", f)
    monkeypatch.setattr(mod, "_format_docstring", lambda doc, indent: f"{indent}x = 1")
    with pytest.raises(RuntimeError, match="altered stub AST"):
        mod._add_docstrings_to_source("def f() -> None: ...\n", runtime)


def test_add_docstrings_to_pyarrow_stubs(tmp_path: Path) -> None:
    mod = _load_script()
    stubs_copy = tmp_path / "pyarrow"
    shutil.copytree(PYTHON_DIR / "pyarrow-stubs", stubs_copy)

    total = mod.add_docstrings_to_stubs(stubs_copy)
    assert total > 0

    array_tree = ast.parse((stubs_copy / "__lib" / "array.pyi").read_text("utf-8"))
    array_cls = next(
        n for n in array_tree.body if isinstance(n, ast.ClassDef) and n.name == "Array"
    )
    array_doc = ast.get_docstring(array_cls)
    assert array_doc is not None
    assert not array_doc.startswith("Array(")

    compute_tree = ast.parse((stubs_copy / "compute.pyi").read_text("utf-8"))
    add_fn = next(
        n
        for n in compute_tree.body
        if isinstance(n, ast.FunctionDef) and n.name == "add"
    )
    assert ast.get_docstring(add_fn) is not None

    # Verify _clone_signature assignments also receive docstrings.
    clone_docs: dict[str, str] = {}
    for prev, curr in zip(compute_tree.body, compute_tree.body[1:]):
        if (
            isinstance(prev, ast.Assign)
            and len(prev.targets) == 1
            and isinstance(prev.targets[0], ast.Name)
            and isinstance(curr, ast.Expr)
            and isinstance(curr.value, ast.Constant)
            and isinstance(curr.value.value, str)
        ):
            clone_docs[prev.targets[0].id] = curr.value.value
    assert "multiply" in clone_docs
    assert "Multiply" in clone_docs["multiply"]

    # Every modified stub file parses cleanly.
    for stub_file in stubs_copy.rglob("*.pyi"):
        ast.parse(stub_file.read_text("utf-8"))
