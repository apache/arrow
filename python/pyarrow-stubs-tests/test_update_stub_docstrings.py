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
import importlib
import importlib.machinery
from pathlib import Path
import runpy
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pa_csv
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
_script = runpy.run_path(str(SCRIPTS / "update_stub_docstrings.py"))
_clean_docstring = _script["_clean_docstring"]
_filter_runtime_docstrings = _script["_filter_runtime_docstrings"]
_import_module = _script["_import_module"]


def test_compute_alias_docstrings() -> None:
    add_docs = _script["_add_compute_alias_docstrings"]
    source = "sin = _clone_signature(ln)\ncos = _clone_signature(ln)\n"
    updated = add_docs(source, pc)
    sin, sin_doc, cos, cos_doc = ast.parse(updated).body
    assert isinstance(sin_doc, ast.Expr) and isinstance(cos_doc, ast.Expr)
    assert ast.literal_eval(sin_doc.value) == pc.sin.__doc__
    assert ast.literal_eval(cos_doc.value) == pc.cos.__doc__
    assignments = ast.Module(body=[sin, cos], type_ignores=[])
    assert ast.dump(assignments) == ast.dump(ast.parse(source))
    assert add_docs(updated, pc) == updated


def test_cython_constructor_signature() -> None:
    # Sphinx reads the constructor signature from the runtime docstring.
    doc = pa.BufferReader.__doc__
    assert doc is not None and doc.startswith("BufferReader(")
    assert _clean_docstring(pa.BufferReader, doc) == doc.split("\n\n", 1)[1].strip()


@pytest.mark.parametrize(
    "obj, doc, expected",
    [
        (pa.FloatScalar.__float__, "", None),
        (pa.FloatScalar.__float__, "   \n\t", None),
        (pa.FloatScalar.__float__, "None", None),
        (pa.FloatScalar.__float__, "__float__: object", "__float__: object"),
        (pa.FloatScalar.__float__, "float(self)", None),
        (
            pa.FloatScalar.__float__,
            "FloatScalar.__float__(self)\n\nReturn a float.",
            "Return a float.",
        ),
        (
            pa.FloatScalar.__float__,
            "float(self) returns a float.",
            "float(self) returns a float.",
        ),
        (
            pa.FloatScalar.__float__,
            "other(self)\n\nDetails.",
            "other(self)\n\nDetails.",
        ),
        (
            pa.ListArray.value_lengths,
            (
                "BaseListArray.value_lengths(self)\n\n"
                "        Return the lengths.\n\n"
                "        Returns\n"
                "        -------\n"
                "        lengths : Int32Array\n"
            ),
            "Return the lengths.\n\nReturns\n-------\nlengths : Int32Array",
        ),
        (
            pa.lib._RecordBatchFileReader.__dict__["get_record_batch"],
            "_RecordBatchFileReader.get_batch(self, int i)\n\nRead a record batch.",
            "Read a record batch.",
        ),
        (pa_csv.ReadOptions.__dict__["encoding"], "encoding: object", None),
        (
            pa_csv.ReadOptions.__dict__["encoding"],
            "encoding: pyarrow._csv.ReadOptions",
            None,
        ),
        (pa_csv.ReadOptions.__dict__["encoding"], "encoding: 'int64_t'", None),
        (
            pa_csv.ReadOptions.__dict__["encoding"],
            "encoding: character encoding",
            "encoding: character encoding",
        ),
        (property(None), "Write-only.", "Write-only."),
    ],
)
def test_clean_docstring(obj: object, doc: str, expected: str | None) -> None:
    assert _clean_docstring(obj, doc) == expected


def test_clean_docstring_property() -> None:
    def num_rows(self: object) -> int:
        return 0

    assert (
        _clean_docstring(property(num_rows), "RowGroupInfo.num_rows(self)") is None
    )
    assert (
        _clean_docstring(
            property(num_rows),
            "RowGroupInfo.num_rows(self)\n\nReturn the number of rows.",
        )
        == "Return the number of rows."
    )


def test_filter_runtime_docstrings_preserves_original_recursion() -> None:
    seen_inside_original: list[object] = []

    class Dummy:
        """Dummy(x)\n\nType docstring."""

    instance = Dummy()

    def fake_get_runtime_docstring(runtime: SimpleNamespace) -> str | None:
        seen_inside_original.append(fake_module.get_runtime_docstring)
        obj = runtime.inner
        doc = getattr(obj, "__doc__", None)
        if not isinstance(doc, str):
            return None
        if obj is not type and doc == fake_module.get_runtime_docstring(
            SimpleNamespace(inner=type(obj))
        ):
            return None
        return doc

    fake_module = SimpleNamespace(get_runtime_docstring=fake_get_runtime_docstring)
    with _filter_runtime_docstrings(fake_module):
        assert (
            fake_module.get_runtime_docstring(SimpleNamespace(inner=instance))
            is None
        )
        assert (
            fake_module.get_runtime_docstring(SimpleNamespace(inner=Dummy))
            == "Type docstring."
        )
    assert fake_module.get_runtime_docstring is fake_get_runtime_docstring
    assert all(fn is fake_get_runtime_docstring for fn in seen_inside_original)


def test_import_module_optional_and_origin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stubs_dir = tmp_path / "build" / "pyarrow"
    stubs_dir.mkdir(parents=True)
    stale_dir = tmp_path / "source" / "pyarrow"
    stale_dir.mkdir(parents=True)

    assert _import_module("pyarrow._stubs_typing", stubs_dir) is None

    def missing(missing_name: str):
        def _fake_import(name: str):
            raise ModuleNotFoundError(f"No module named {missing_name!r}",
                                      name=missing_name)
        return _fake_import

    monkeypatch.setattr(importlib, "import_module", missing("cffi"))
    assert _import_module("pyarrow.cffi", stubs_dir) is None

    monkeypatch.setattr(importlib, "import_module", missing("pyarrow.lib"))
    with pytest.raises(ModuleNotFoundError):
        _import_module("pyarrow.cffi", stubs_dir)

    monkeypatch.setattr(importlib, "import_module", missing("pyarrow._csv"))
    with pytest.raises(ModuleNotFoundError):
        _import_module("pyarrow._csv", stubs_dir)

    built_ext = SimpleNamespace(
        __file__=str(stubs_dir / "_csv.so"),
        __loader__=importlib.machinery.ExtensionFileLoader(
            "pyarrow._csv", str(stubs_dir / "_csv.so")
        ),
    )
    monkeypatch.setattr(importlib, "import_module", lambda name: built_ext)
    assert _import_module("pyarrow._csv", stubs_dir) is built_ext

    stale_ext = SimpleNamespace(
        __file__=str(stale_dir / "_compute.so"),
        __loader__=importlib.machinery.ExtensionFileLoader(
            "pyarrow._compute", str(stale_dir / "_compute.so")
        ),
    )
    monkeypatch.setattr(importlib, "import_module", lambda name: stale_ext)
    with pytest.raises(RuntimeError, match="Expected built extension"):
        _import_module("pyarrow._compute", stubs_dir)


@pytest.mark.parametrize(
    "source",
    [
        'class C:\n    num_rows: int\n    """num_rows(self)"""\n',
        'NA: NullScalar\n"""NullScalar()"""\n',
        'class C:\n    flag: int | None\n    """None"""\n',
        'add = _clone_signature(sub)\n',
    ],
)
def test_wheel_validate_rejects_bad_attribute_docstrings(source: str) -> None:
    validator_path = (
        SCRIPTS.parents[1] / "ci" / "scripts" / "python_wheel_validate_contents.py"
    )
    if not validator_path.exists():
        pytest.skip("ci/scripts/python_wheel_validate_contents.py not available")
    validate = runpy.run_path(str(validator_path))["_validate_stub_docstrings"]
    with pytest.raises(AssertionError):
        validate("test.pyi", source)
