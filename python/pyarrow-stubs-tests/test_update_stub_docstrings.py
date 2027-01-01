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
import functools
import importlib.util
import shutil
import sys
import textwrap
import types
from importlib.machinery import EXTENSION_SUFFIXES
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
        """Class doc with \\d+ regex and trailing quote "."""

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
        '''Doc with """ triple quotes.'''

    class BlockEmpty:
        """Doc with \"\"\" and ''' both."""

    def multi(a: Any, b: Any) -> Any:
        """multi(a, b)\n\nFirst line.\n\nDetails."""
        return a

    @functools.wraps(multi)
    def wrapped(a: Any, b: Any) -> Any:
        return multi(a, b)

    wrapped.__doc__ = "Wrapper docstring."

    def cloned(a: Any, b: Any) -> Any:
        """Cloned function doc."""
        return a

    for name, obj in (
        ("AttrFirst", AttrFirst),
        ("InlineEmpty", InlineEmpty),
        ("BlockEmpty", BlockEmpty),
        ("multi", multi),
        ("wrapped", wrapped),
        ("cloned", cloned),
    ):
        setattr(runtime, name, obj)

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
        def wrapped(a: Any, b: Any) -> Any: ...
        cloned = _clone_signature(multi)""").rstrip("\n")

    out, added = mod._add_docstrings_to_source(stub, runtime)
    assert added == 12
    assert out.startswith("# Licensed to Apache\n")
    for comment in (
        "# type: ignore[override]  # noqa: E501",
        "# type: ignore[assignment]",
        "# stub",
    ):
        assert comment in out

    tree = ast.parse(out)
    assert ast.get_docstring(tree) == "Module docstring."

    classes = {n.name: n for n in tree.body if isinstance(n, ast.ClassDef)}
    assert {name: ast.get_docstring(cls) for name, cls in classes.items()} == {
        "AttrFirst": 'Class doc with \\d+ regex and trailing quote ".',
        "InlineEmpty": 'Doc with """ triple quotes.',
        "BlockEmpty": 'Doc with """ and \'\'\' both.',
    }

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

    funcs: dict[str, list[str | None]] = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            funcs.setdefault(node.name, []).append(ast.get_docstring(node))
    assert funcs == {
        "multi": ["First line.\n\nDetails.", None],
        "wrapped": ["Wrapper docstring."],
    }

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


def test_cython_constructor_signature() -> None:
    import pyarrow.csv as csv

    # Sphinx reads the constructor signature from the runtime docstring.
    runtime_doc = csv.ReadOptions.__doc__
    assert runtime_doc is not None and runtime_doc.startswith("ReadOptions(")
    _, stub_doc = _load_script()._get_docstring(csv, "ReadOptions")
    assert stub_doc == runtime_doc.split("\n\n", 1)[1]


def test_cython_signature_only() -> None:
    import pyarrow as pa
    import pyarrow.csv as csv

    mod = _load_script()
    assert mod._get_docstring(csv.ReadOptions, "validate")[1] is None
    assert mod._get_docstring(pa.FloatScalar, "__float__")[1] is None


@pytest.mark.parametrize(
    "module_name, extension",
    [
        ("pyarrow._acero", "_acero"),
        ("pyarrow.acero", "_acero"),
        ("pyarrow.gandiva", "gandiva"),
    ],
)
def test_unbuilt_optional_extension(
    module_name: str, extension: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mod = _load_script()
    missing = f"pyarrow.{extension}"
    monkeypatch.delitem(sys.modules, module_name, raising=False)
    monkeypatch.setitem(sys.modules, missing, None)
    with pytest.raises(ImportError) as exc_info:
        importlib.import_module(module_name)

    (tmp_path / f"{extension}.pyx").touch()
    assert mod._unbuilt_optional_extension(exc_info.value, tmp_path) == missing
    # An extension that is built but fails to import is an error.
    (tmp_path / f"{extension}{EXTENSION_SUFFIXES[0]}").touch()
    assert mod._unbuilt_optional_extension(exc_info.value, tmp_path) is None


def test_unbuilt_optional_extension_explicit_cause(tmp_path: Path) -> None:
    exc = ImportError()
    exc.__cause__ = ModuleNotFoundError(name="pyarrow._acero")
    assert _load_script()._unbuilt_optional_extension(exc, tmp_path) == "pyarrow._acero"


def test_docstrings_without_cffi(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delitem(sys.modules, "pyarrow.cffi", raising=False)
    monkeypatch.setitem(sys.modules, "cffi", None)
    (tmp_path / "cffi.pyi").write_text("c_source: str\n", encoding="utf-8")
    (tmp_path / "lib.pyi").write_text("class Array: ...\n", encoding="utf-8")

    assert _load_script().add_docstrings_to_stubs(tmp_path) > 0


def test_add_docstrings_to_pyarrow_stubs(tmp_path: Path) -> None:
    mod = _load_script()
    stubs_copy = tmp_path / "pyarrow"
    shutil.copytree(PYTHON_DIR / "pyarrow-stubs", stubs_copy)

    assert mod.add_docstrings_to_stubs(stubs_copy) > 0

    array_tree = ast.parse((stubs_copy / "__lib" / "array.pyi").read_text("utf-8"))
    array_cls = next(
        n for n in array_tree.body if isinstance(n, ast.ClassDef) and n.name == "Array"
    )
    array_doc = ast.get_docstring(array_cls)
    assert array_doc is not None and not array_doc.startswith("Array(")

    compute_tree = ast.parse((stubs_copy / "compute.pyi").read_text("utf-8"))
    add_fn = next(
        n
        for n in compute_tree.body
        if isinstance(n, ast.FunctionDef) and n.name == "add"
    )
    assert ast.get_docstring(add_fn) is not None

    clone_docs = {
        prev.targets[0].id: curr.value.value
        for prev, curr in zip(compute_tree.body, compute_tree.body[1:])
        if (
            isinstance(prev, ast.Assign)
            and len(prev.targets) == 1
            and isinstance(prev.targets[0], ast.Name)
            and isinstance(curr, ast.Expr)
            and isinstance(curr.value, ast.Constant)
            and isinstance(curr.value.value, str)
        )
    }
    assert "Multiply" in clone_docs["multiply"]
