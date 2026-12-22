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

from typing import TYPE_CHECKING

import pytest

import pyarrow as pa
from pyarrow.compute import field

from _check import assert_type, check

# PyArrow can be built without Acero.
pytest.importorskip("pyarrow._acero")

from pyarrow.acero import (  # noqa: E402
    AggregateNodeOptions,
    AsofJoinNodeOptions,
    Declaration,
    FilterNodeOptions,
    HashJoinNodeOptions,
    TableSourceNodeOptions,
)


def test_declaration() -> None:
    table = pa.table({"a": [1, 2]})
    decl = Declaration("table_source", TableSourceNodeOptions(table))
    check(assert_type(decl, Declaration), Declaration)
    check(assert_type(decl.to_table(), pa.Table), pa.Table)

    decl_filtered = Declaration(
        "filter",
        options=FilterNodeOptions(field('a') > 1),
        inputs=[decl]
    )
    check(assert_type(decl_filtered, Declaration), Declaration)
    check(assert_type(decl_filtered.to_table(), pa.Table), pa.Table)

    if TYPE_CHECKING:
        TableSourceNodeOptions(table.to_batches()[0])  # type: ignore[arg-type]


def test_aggregate() -> None:
    aggr_opts = AggregateNodeOptions([(["a"], "sum", None, "a_sum")])
    check(assert_type(aggr_opts, AggregateNodeOptions), AggregateNodeOptions)

    aggr_opts = AggregateNodeOptions([(("a", ), "sum", None, "a_sum")])
    check(assert_type(aggr_opts, AggregateNodeOptions), AggregateNodeOptions)


def test_join() -> None:
    hash_opts = HashJoinNodeOptions("inner", left_keys=0, right_keys=["a", 1])
    check(assert_type(hash_opts, HashJoinNodeOptions), HashJoinNodeOptions)

    asof_opts = AsofJoinNodeOptions(
        left_on=0, left_by=[1], right_on="a", right_by=1, tolerance=1)
    check(assert_type(asof_opts, AsofJoinNodeOptions), AsofJoinNodeOptions)
