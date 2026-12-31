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
S3, GCS and Azure filesystem support for PyArrow wheels.

pyarrow imports this package itself, from pyarrow.fs. Importing it directly
is not needed.
"""

import ctypes
import glob
import os
import sys
from importlib.metadata import version as _dist_version

# These libraries depend on libarrow, which ships in the pyarrow wheel.
# Importing pyarrow first loads libarrow into the process, so the dynamic
# loader resolves that dependency by SONAME.
import pyarrow

__version__ = _dist_version("pyarrow-cloudfs")

# The libraries are built from the same sources as pyarrow's extensions and
# only work with that exact build. A patch release keeps the library file
# names, so a mismatch would still load: compare the full version.
# pyarrow.fs checks this too before importing this package; this check covers
# importing it directly.
if __version__ != pyarrow.__version__:
    raise ImportError(
        f"pyarrow-cloudfs {__version__} requires pyarrow {__version__}, but "
        f"pyarrow {pyarrow.__version__} is installed. Install matching "
        f"versions with 'pip install \"pyarrow-cloudfs=={pyarrow.__version__}\"'"
    )


def _pattern(name):
    if sys.platform == "win32":
        return f"{name}.dll"
    elif sys.platform == "darwin":
        return f"lib{name}.*.dylib"
    else:
        return f"lib{name}.so.*"


_here = os.path.dirname(__file__)

# Keep references so the libraries stay loaded for the process lifetime.
# A library missing from the wheel is skipped: the build options
# PYARROW_CLOUDFS_S3, PYARROW_CLOUDFS_GCS and PYARROW_CLOUDFS_AZURE decide
# which ones ship.
_libraries = {}
for _name in ("arrow_s3", "arrow_gcs", "arrow_azure"):
    _matches = glob.glob(os.path.join(_here, _pattern(_name)))
    if _matches:
        _libraries[_name] = ctypes.CDLL(_matches[0], mode=ctypes.RTLD_GLOBAL)
