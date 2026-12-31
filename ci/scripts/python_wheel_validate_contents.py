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

import argparse
import ast
from itertools import pairwise
from pathlib import Path
import re
import zipfile


def _validate_stub_docstrings(filename, source):
    tree = ast.parse(source, filename=filename)
    count = 0
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef,
                             ast.AsyncFunctionDef, ast.ClassDef)):
            doc = ast.get_docstring(node)
            if doc is not None:
                assert doc != "None", (
                    f"Literal 'None' docstring in {filename}:{node.body[0].lineno}"
                )
                if isinstance(node, ast.ClassDef):
                    assert not doc.startswith(f"{node.name}("), (
                        f"Embedded constructor signature for {node.name} in {filename}"
                    )
                count += 1

        # Attribute docstrings are string literals following an assignment.
        if isinstance(node, (ast.Module, ast.ClassDef)):
            suites = (node.body,)
        elif isinstance(node, ast.If):
            suites = (node.body, node.orelse)
        else:
            continue
        for suite in suites:
            for stmt, following in pairwise([*suite, None]):
                doc = None
                if (isinstance(following, ast.Expr)
                        and isinstance(following.value, ast.Constant)
                        and isinstance(following.value.value, str)):
                    doc = following.value.value.strip()
                match stmt:
                    case ast.Assign(
                        value=ast.Call(func=ast.Name(id="_clone_signature"))
                    ):
                        assert doc and doc != "None", (
                            f"Missing compute alias docstring in "
                            f"{filename}:{stmt.lineno}"
                        )
                    case ast.AnnAssign(
                        target=ast.Name(id=name), annotation=ann
                    ) if doc is not None:
                        prefixes = (
                            (f"{name}(", f"{ann.id}(")
                            if isinstance(ann, ast.Name)
                            else (f"{name}(",)
                        )
                        assert doc != "None" and not doc.startswith(prefixes), (
                            f"Invalid attribute docstring in "
                            f"{filename}:{following.lineno}"
                        )
    return count


def validate_wheel(path):
    p = Path(path)
    wheels = list(p.glob('*.whl'))
    error_msg = f"{len(wheels)} wheels found but only 1 expected ({wheels})"
    assert len(wheels) == 1, error_msg
    with zipfile.ZipFile(wheels[0]) as wheel_zip:
        outliers = [
            info.filename for info in wheel_zip.filelist if not re.match(
                r'(pyarrow/|pyarrow-[-.\w\d]+\.dist-info/|pyarrow\.libs/)', info.filename
            )
        ]
        assert not outliers, f"Unexpected contents in wheel: {sorted(outliers)}"
        for filename in ('LICENSE.txt', 'NOTICE.txt'):
            assert any(
                info.filename.split("/")[-1] == filename for info in wheel_zip.filelist
            ), f"{filename} is missing from the wheel."

        assert "pyarrow/py.typed" in wheel_zip.namelist(), (
            "pyarrow/py.typed is missing from the wheel."
        )

        source_root = Path(__file__).resolve().parents[2]
        stubs_dir = source_root / "python" / "pyarrow-stubs"
        assert stubs_dir.exists(), f"Stub source directory not found: {stubs_dir}"

        # __lib/*.pyi are merged into lib.pyi at build time and excluded from wheels.
        expected_stub_files = {
            f"pyarrow/{stub_file.relative_to(stubs_dir).as_posix()}"
            for stub_file in stubs_dir.rglob("*.pyi")
            if "__lib" not in stub_file.relative_to(stubs_dir).parts
        }

        wheel_stub_files = {
            info.filename
            for info in wheel_zip.filelist
            if info.filename.startswith("pyarrow/") and info.filename.endswith(".pyi")
        }

        assert wheel_stub_files == expected_stub_files, (
            "Wheel .pyi files differ from python/pyarrow-stubs.\n"
            f"Missing in wheel: {sorted(expected_stub_files - wheel_stub_files)}\n"
            f"Unexpected in wheel: {sorted(wheel_stub_files - expected_stub_files)}"
        )

        counts = {
            name: _validate_stub_docstrings(name, wheel_zip.read(name).decode("utf-8"))
            for name in wheel_stub_files
        }
        print(f"Found {sum(counts.values())} docstring(s) in wheel stubs.")
        for required in (
            "pyarrow/lib.pyi",
            "pyarrow/_compute.pyi",
            "pyarrow/compute.pyi",
        ):
            assert counts[required], f"No docstrings found in wheel {required}"

    print(f"The wheel: {wheels[0]} seems valid.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", type=str, required=True,
                        help="Directory where wheel is located")
    args = parser.parse_args()
    validate_wheel(args.path)


if __name__ == '__main__':
    main()
