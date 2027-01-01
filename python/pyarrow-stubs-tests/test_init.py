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

import pyarrow as pa
import pyarrow.lib as lib

from _check import assert_type, check


def test_version() -> None:
    check(assert_type(pa.__version__, str), str)


def test_top_level_functions() -> None:
    check(assert_type(pa.have_libhdfs(), bool), bool)
    check(assert_type(pa.get_include(), str), str)
    check(assert_type(pa.get_libraries(), list[str]), list)
    check(assert_type(pa.get_library_dirs(), list[str]), list)


def test_lib_functions() -> None:
    count = check(assert_type(pa.cpu_count(), int), int)
    check(assert_type(pa.set_cpu_count(count), None), type(None))
    check(assert_type(pa.is_opentelemetry_enabled(), bool), bool)
    check(assert_type(lib.is_threading_enabled(), bool), bool)


def test_lib_constants() -> None:
    check(assert_type(lib.Type_INT64, int), int)
    check(assert_type(lib.UnionMode_DENSE, int), int)
