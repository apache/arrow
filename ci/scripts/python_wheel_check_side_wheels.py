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

# Check that pyarrow warns without the pyarrow-cloudfs and pyarrow-flight
# side wheels ("missing") and doesn't with them installed ("installed").
#
# Usage: python_wheel_check_side_wheels.py {missing,installed}

import subprocess
import sys

import pyarrow

assert pyarrow.build_info.use_side_wheels

expect_warning = sys.argv[1] == "missing"
for code in ["import pyarrow.flight",
             "import pyarrow.fs; pyarrow.fs.S3FileSystem(region='us-east-1')"]:
    result = subprocess.run(
        [sys.executable, "-W", "error::FutureWarning", "-c", code])
    warned = result.returncode != 0
    # Expect the warning only if side wheels are missing
    assert warned == expect_warning, f"{code!r}: warned={warned}"
