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
Check the type stubs against the PyArrow runtime with mypy's stubtest.

Usage:
    python scripts/run_stubtest.py [--wheel WHEEL] [stubtest options]

By default, checks the stubs in pyarrow-stubs/ against the installed PyArrow.
With --wheel, checks the stubs in a built wheel against the modules in the
same wheel, without installing it; the wheel builds do this.

Stubs that aren't written yet are skipped (--ignore-missing-stub), and the
known mismatches are listed in pyarrow-stubs-tests/stubtest_allowlist.txt.
Pass --generate-allowlist to print the entries for the current mismatches.
"""

import argparse
import contextlib
import importlib
import importlib.machinery
import shutil
import sys
import tempfile
import zipfile
from pathlib import Path

from mypy import stubtest

PYTHON_DIR = Path(__file__).resolve().parents[1]
STUBS_DIR = PYTHON_DIR / "pyarrow-stubs"
ALLOWLIST = PYTHON_DIR / "pyarrow-stubs-tests" / "stubtest_allowlist.txt"


def _import_pyarrow_from(path):
    # Use only the standard finders so an editable PyArrow install's import
    # hook cannot shadow the wheel extracted into `path`.
    sys.meta_path[:] = [
        importlib.machinery.BuiltinImporter,
        importlib.machinery.FrozenImporter,
        importlib.machinery.PathFinder,
    ]
    sys.path.insert(0, str(path))
    import pyarrow
    if Path(pyarrow.__file__).parent.resolve() != (path / "pyarrow").resolve():
        raise RuntimeError(f"Imported pyarrow from {pyarrow.__file__} "
                           f"instead of {path}")


def _mypy_config_for_wheel(tmpdir):
    # Wheel builds don't install optional stub packages; keep the global
    # pyproject.toml strict and only ignore missing imports for --wheel runs.
    config = tmpdir / "pyproject.toml"
    base = (PYTHON_DIR / "pyproject.toml").read_text(encoding="utf-8")
    override = (
        '\n[[tool.mypy.overrides]]\n'
        'module = ["cffi", "pandas", "pandas.*", "scipy", "scipy.*"]\n'
        'ignore_missing_imports = true\n'
    )
    config.write_text(base + override, encoding="utf-8")
    return config


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__, add_help=False)
    parser.add_argument("--wheel", type=Path,
                        help="check the stubs and modules of this wheel")
    args, stubtest_args = parser.parse_known_args(argv)

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        tmpdir = Path(tmpdir)
        stubs_dir = STUBS_DIR
        if args.wheel:
            runtime_dir = tmpdir / "runtime"
            with zipfile.ZipFile(args.wheel) as wheel:
                wheel.extractall(runtime_dir)
            _import_pyarrow_from(runtime_dir)
            stubs_dir = runtime_dir / "pyarrow"

        extra_allowlist_entries = []
        if (stubs_dir / "__lib").is_dir():
            # In the source tree, pyarrow.lib stubs are split into the
            # stub-only pyarrow.__lib package, one module per .pxi file.
            # Alias those modules to pyarrow.lib so stubtest can import them.
            import pyarrow.lib

            for stub in (stubs_dir / "__lib").glob("*.pyi"):
                name = "pyarrow.__lib"
                if stub.stem != "__init__":
                    name += f".{stub.stem}"
                sys.modules[name] = pyarrow.lib
            # The pyarrow.__lib modules are checked against pyarrow.lib,
            # which has no __all__.
            extra_allowlist_entries.append(
                r"pyarrow\.__lib\.[a-z]+\.__all__"
            )

        # mypy doesn't look for "-stubs" packages in its search path, so give
        # it the stubs under the name of the package, without the sources of
        # the modules that don't have stubs, e.g. pyarrow/fs.py: stubtest would
        # check those as if they were stubs. Run it from the directory with
        # the stubs, as mypy searches the working directory too.
        mypy_dir = tmpdir / "stubs"
        for stub in stubs_dir.rglob("*.pyi"):
            destination = mypy_dir / "pyarrow" / stub.relative_to(stubs_dir)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(stub, destination)

        if sys.version_info < (3, 12):
            # Classes that support the buffer protocol only have a __buffer__
            # method from Python 3.12 on (PEP 688), while the stubs declare it
            # for every version, like typeshed does. Unused entries fail
            # stubtest, so this can't be in the allowlist file.
            extra_allowlist_entries.append(
                r"pyarrow\.(lib|__lib\.[a-z]+)\.[A-Za-z0-9_]+\.__buffer__"
            )
        # Modules that aren't always built or importable: pyarrow is usually
        # built without CUDA, the wheels are built without Gandiva, and
        # pyarrow.cffi needs cffi, which the wheel builds don't install. Skip
        # the ones that are missing; otherwise allow the __init__ of their
        # Cython extension types, which takes (*args, **kwargs) at runtime.
        # Unused entries fail stubtest, so these can't be in the allowlist
        # file either.
        optional_modules = [
            ("pyarrow._cuda", r"pyarrow\._?cuda",
             r"pyarrow\._cuda\."
             r"(BufferReader|BufferWriter|CudaBuffer|HostBuffer)\.__init__"),
            ("pyarrow.gandiva", r"pyarrow\.gandiva",
             r"pyarrow\.gandiva\.(Condition|Configuration|Filter|"
             r"FunctionSignature|Node|Projector|SelectionVector)\.__init__"),
            ("pyarrow.cffi", r"pyarrow\.cffi", None),
        ]
        for module, if_missing, if_present in optional_modules:
            try:
                importlib.import_module(module)
            except ImportError:
                extra_allowlist_entries.append(if_missing)
            else:
                if if_present:
                    extra_allowlist_entries.append(if_present)

        extra_allowlist = tmpdir / "allowlist.txt"
        extra_allowlist.write_text(
            "\n".join(extra_allowlist_entries) + "\n", encoding="utf-8"
        )

        mypy_config = (
            _mypy_config_for_wheel(tmpdir)
            if args.wheel
            else PYTHON_DIR / "pyproject.toml"
        )
        options = stubtest.parse_options([
            "pyarrow",
            "--ignore-missing-stub",
            # Every Cython extension type is a disjoint base (PEP 800).
            "--ignore-disjoint-bases",
            "--allowlist", str(ALLOWLIST),
            "--allowlist", str(extra_allowlist),
            "--mypy-config-file", str(mypy_config),
            *stubtest_args,
        ])
        with contextlib.chdir(mypy_dir):
            return stubtest.test_stubs(options)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
