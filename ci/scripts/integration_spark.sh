#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# exit on any error
set -eu

if [ "$#" -lt 1 ]; then
  echo "Usage: $0 <spark_dir>"
  exit 1
fi

spark_dir=${1}

# Use old behavior that always dropped timezones.
export PYARROW_IGNORE_TIMEZONE=1

export MAVEN_OPTS="-Xss256m -Xmx2g -XX:ReservedCodeCacheSize=1g -Dorg.slf4j.simpleLogger.defaultLogLevel=warn"
export MAVEN_OPTS="${MAVEN_OPTS} -Dorg.slf4j.simpleLogger.log.org.apache.maven.cli.transfer.Slf4jMavenTransferListener=warn"

pushd "${spark_dir}"
  echo "Building Spark"

  # Build Spark only
  build/mvn -B -DskipTests -Phive package

  # Run pyarrow related Python tests only
  spark_python_tests=(
    "pyspark.sql.tests.arrow.test_arrow"
    "pyspark.sql.tests.arrow.test_arrow_cogrouped_map"
    "pyspark.sql.tests.arrow.test_arrow_grouped_map"
    "pyspark.sql.tests.arrow.test_arrow_map"
    "pyspark.sql.tests.arrow.test_arrow_python_udf"
    "pyspark.sql.tests.pandas.test_pandas_grouped_map"
    "pyspark.sql.tests.pandas.test_pandas_map"
    "pyspark.sql.tests.pandas.test_pandas_cogrouped_map"
    "pyspark.sql.tests.pandas.test_pandas_udf"
    "pyspark.sql.tests.pandas.test_pandas_udf_scalar"
    "pyspark.sql.tests.pandas.test_pandas_udf_grouped_agg"
    "pyspark.sql.tests.pandas.test_pandas_udf_window")

  (echo "Testing PySpark:"; IFS=$'\n'; echo "${spark_python_tests[*]}")
  python/run-tests --testnames "$(IFS=,; echo "${spark_python_tests[*]}")" --python-executables python
popd
