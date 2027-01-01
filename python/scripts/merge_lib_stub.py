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

"""Merge the stubs for individual .pxi files into one stub for pyarrow.lib."""

import ast
from pathlib import Path
import sys


def _section_only(stmt):
    """Imports between sections and their individual export lists."""
    match stmt:
        case ast.ImportFrom(module=str(module)):
            return (
                module in ("pyarrow.lib", "pyarrow.__lib")
                or module.startswith("pyarrow.__lib.")
            )
        case ast.Assign(targets=[ast.Name(id="__all__")]):
            return True
    return False


def _section(path):
    source = path.read_text(encoding="utf-8")
    lines = source.splitlines(keepends=True)
    # Delete whole statements from the end to preserve line numbers and
    # the original text of everything else, including type ignores.
    for stmt in reversed(ast.parse(source, filename=str(path)).body):
        if _section_only(stmt):
            del lines[stmt.lineno - 1:stmt.end_lineno]
    return "".join(lines).rstrip()


def merge_lib_stub(stubs_dir):
    sections = sorted((stubs_dir / "__lib").glob("*.pyi"))
    sections = [path for path in sections if path.name != "__init__.pyi"]
    sections.append(stubs_dir / "lib.pyi")
    return "\n\n".join(_section(path) for path in sections) + "\n"


if __name__ == "__main__":
    stubs_dir, output = map(Path, sys.argv[1:])
    output.write_text(merge_lib_stub(stubs_dir), encoding="utf-8")
