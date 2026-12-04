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
Arrow Flight RPC support for PyArrow wheels.

pyarrow imports this package itself, from pyarrow.flight. Importing it
directly is not needed.
"""

import ctypes
import glob
import os
import sys
from importlib.metadata import version as _dist_version

# libarrow_flight depends on libarrow, which ships in the pyarrow wheel.
# Importing pyarrow first loads libarrow into the process, so the dynamic
# loader resolves that dependency by SONAME.
import pyarrow

__version__ = _dist_version("pyarrow-flight")

# libarrow_flight is built from the same sources as pyarrow's extensions and
# only works with that exact build. A patch release keeps the library file
# names, so a mismatch would still load: compare the full version.
# pyarrow.flight checks this too before importing this package; this check
# covers importing it directly.
if __version__ != pyarrow.__version__:
    raise ImportError(
        f"pyarrow-flight {__version__} requires pyarrow {__version__}, but "
        f"pyarrow {pyarrow.__version__} is installed. Install matching "
        f"versions with 'pip install \"pyarrow-flight=={pyarrow.__version__}\"'"
    )

if sys.platform == "win32":
    _pattern = "arrow_flight.dll"
elif sys.platform == "darwin":
    _pattern = "libarrow_flight.*.dylib"
else:
    _pattern = "libarrow_flight.so.*"

# Keep a reference so the library stays loaded for the process lifetime.
_libarrow_flight = ctypes.CDLL(
    glob.glob(os.path.join(os.path.dirname(__file__), _pattern))[0],
    mode=ctypes.RTLD_GLOBAL,
)
