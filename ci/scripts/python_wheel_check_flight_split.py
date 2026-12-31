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

# Check Flight against the pyarrow-flight split.
#
# Usage: python_wheel_check_flight_split.py missing|mismatch|installed
#
# missing: run with pyarrow installed but not pyarrow-flight. Importing
#   pyarrow.flight must fail with a message pointing at pyarrow-flight.
# mismatch: run with pyarrow installed but not pyarrow-flight. Installs an
#   empty pyarrow-flight of another version, checks that importing
#   pyarrow.flight fails with the command to install the matching version
#   without importing pyarrow._flight, then uninstalls it again.
# installed: run with both installed. pyarrow.flight must import and a server
#   must start, which needs libarrow_flight and the gRPC it bundles.

import subprocess
import sys
import tempfile

from python_wheel_empty_wheel import MISMATCHED_VERSION, write_empty_wheel

mode = sys.argv[1]

if mode == "mismatch":
    pip = [sys.executable, "-m", "pip"]
    with tempfile.TemporaryDirectory() as directory:
        wheel_path = write_empty_wheel(directory, "pyarrow-flight",
                                       MISMATCHED_VERSION)
        subprocess.run(pip + ["install", "--no-deps", wheel_path], check=True)
    try:
        # A fresh interpreter, so pyarrow.flight runs its check at import.
        subprocess.run([sys.executable, __file__, "mismatch-check"], check=True)
    finally:
        subprocess.run(pip + ["uninstall", "--yes", "pyarrow-flight"],
                       check=True)
elif mode == "mismatch-check":
    import pyarrow
    expected = f"pyarrow-flight=={pyarrow.__version__}"
    try:
        import pyarrow.flight  # noqa: F401
    except ImportError as e:
        assert expected in str(e), e
    else:
        raise AssertionError("pyarrow.flight available with a mismatched "
                             "pyarrow-flight")
    # The extension must not have been imported: its RPATH would let the
    # loader pick up the mismatched library.
    assert "pyarrow._flight" not in sys.modules
elif mode == "missing":
    try:
        import pyarrow.flight  # noqa: F401
    except ImportError as e:
        assert "pyarrow-flight" in str(e), e
    else:
        raise AssertionError("pyarrow.flight available without pyarrow-flight")
elif mode == "installed":
    import pyarrow.flight as flight
    server = flight.FlightServerBase("grpc://localhost:0")
    assert server.port > 0, server.port
    server.shutdown()
else:
    raise ValueError(f"unknown mode: {mode}")

print(f"Checked {mode}: Flight")
