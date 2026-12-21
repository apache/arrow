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

from collections.abc import Callable, Iterable, Sequence
from typing import Any, Protocol

class _DocStringComponents(Protocol):
    _docstring_components: list[str | Callable[..., Any]]

def doc(
    *docstrings: str | _DocStringComponents | Callable[..., Any] | None, **params: Any
) -> Callable[[Any], Any]: ...
def product(seq: Iterable[int]) -> int: ...
def get_contiguous_span(
    shape: Sequence[int], strides: Sequence[int] | None, itemsize: int
) -> tuple[int, int]: ...
def find_free_port() -> int: ...
def guid() -> str: ...
def download_tzdata_on_windows() -> None: ...
