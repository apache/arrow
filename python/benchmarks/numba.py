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

"""Compiled (Numba) code reading and building Arrow arrays, per type."""

from typing import ClassVar

import pyarrow as pa
from benchmarks.numba_common import N, dense_values, numba_module, require, values

READ_TYPES = {
    "int8": pa.int8(), "int16": pa.int16(),
    "int32": pa.int32(), "int64": pa.int64(),
    "uint8": pa.uint8(), "uint16": pa.uint16(),
    "uint32": pa.uint32(), "uint64": pa.uint64(),
    "float32": pa.float32(), "float64": pa.float64(),
    "date32": pa.date32(), "date64": pa.date64(),
    "time32_s": pa.time32("s"), "time64_us": pa.time64("us"),
    "timestamp_us": pa.timestamp("us"), "duration_s": pa.duration("s"),
    "bool": pa.bool_(),
    "decimal128": pa.decimal128(20, 2),
    "string": pa.string(), "large_string": pa.large_string(),
    "binary": pa.binary(), "large_binary": pa.large_binary(),
    "fixed_size_binary": pa.binary(8),
}

BUILD_TYPES = {
    "int8": "Int8Builder", "int16": "Int16Builder",
    "int32": "Int32Builder", "int64": "Int64Builder",
    "uint8": "UInt8Builder", "uint16": "UInt16Builder",
    "uint32": "UInt32Builder", "uint64": "UInt64Builder",
    "float32": "Float32Builder", "float64": "Float64Builder",
    "bool": "BoolBuilder",
    "string": "StringBuilder", "large_string": "LargeStringBuilder",
    "binary": "BinaryBuilder", "large_binary": "LargeBinaryBuilder",
}

BYTES_BUILDERS = ("string", "binary", "large_string", "large_binary")


class NumbaRead:
    """Read one array of every supported type, element by element."""

    param_names: ClassVar[list[str]] = ["arrow_type"]
    params: ClassVar[list[list[str]]] = [sorted(READ_TYPES)]

    def setup(self, arrow_type):
        nb = numba_module()
        from pyarrow.numba import string_len
        from pyarrow.numba._utils import _is_var_width

        self.array = pa.array(values(arrow_type), type=READ_TYPES[arrow_type])

        if arrow_type == "bool":
            @nb.njit
            def scan(a):
                n = 0
                for i in range(len(a)):
                    if a[i] is not None and a[i]:
                        n += 1
                return n
        elif pa.types.is_decimal(READ_TYPES[arrow_type]):
            @nb.njit
            def scan(a):
                total = 0
                for i in range(len(a)):
                    v = a[i]
                    if v is not None:
                        high, low = v
                        total += low
                return total
        elif _is_var_width(READ_TYPES[arrow_type]):
            @nb.njit
            def scan(a):
                n = 0
                for i in range(len(a)):
                    v = a[i]
                    if v.valid:
                        n += string_len(v)
                return n
        else:
            @nb.njit
            def scan(a):
                total = 0
                nulls = 0
                for i in range(len(a)):
                    if a[i] is None:
                        nulls += 1
                    else:
                        total += a[i]
                return total, nulls

        self.func = scan
        self.func(self.array)          # compile outside the measured region

    def time_read(self, arrow_type):
        self.func(self.array)


class NumbaBuild:
    """Append one million values of every builder type, then finish."""

    param_names: ClassVar[list[str]] = ["arrow_type"]
    params: ClassVar[list[list[str]]] = [sorted(BUILD_TYPES)]

    def setup(self, arrow_type):
        nb = numba_module()
        import pyarrow.numba as apn

        builder_cls = getattr(apn, BUILD_TYPES[arrow_type])

        if arrow_type in BYTES_BUILDERS:
            @nb.njit
            def build(n):
                b = builder_cls()
                b.reserve(n)
                for i in range(n):
                    if i % 3:
                        b.append(b"abcdefgh")
                    else:
                        b.append(None)
                return b.finish()
        elif arrow_type == "bool":
            @nb.njit
            def build(n):
                b = builder_cls()
                b.reserve(n)
                for i in range(n):
                    if i % 3:
                        b.append(i % 2 == 0)
                    else:
                        b.append(None)
                return b.finish()
        else:
            # one append per element, no arithmetic in the loop: the append
            # (reserve check, cast, store) is what is being measured
            @nb.njit
            def build(n):
                b = builder_cls()
                b.reserve(n)
                for i in range(n):
                    if i % 3:
                        b.append(i)
                    else:
                        b.append(None)
                return b.finish()

        self.func = build
        self.func(16)                  # compile outside the measured region

    def time_build(self, arrow_type):
        self.func(N)


class NumbaBuildBulk:
    """Append one million values of every fixed-width type in one batch.

    Bytes types are absent because a bulk append needs one length per
    element, not a flat array.
    """

    param_names: ClassVar[list[str]] = ["arrow_type"]
    params: ClassVar[list[list[str]]] = [
        sorted(t for t in BUILD_TYPES if t not in BYTES_BUILDERS)
    ]

    def setup(self, arrow_type):
        require("bulk_builders")
        nb = numba_module()
        import pyarrow.numba as apn

        builder_cls = getattr(apn, BUILD_TYPES[arrow_type])
        self.values = dense_values()

        if arrow_type == "bool":
            @nb.njit
            def build(values):
                b = builder_cls()
                b.append_many(values)
                return b.finish()

            self.func = build
            self.arg = self.values % 3 == 0
        else:
            @nb.njit
            def build(values):
                b = builder_cls()
                b.append_many(values)
                return b.finish()

            self.func = build
            self.arg = self.values.astype(arrow_type)

        self.func(self.arg[:16])       # compile outside the measured region

    def time_build(self, arrow_type):
        self.func(self.arg)
