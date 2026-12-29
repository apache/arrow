<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

## Python side wheel library with Cloud FileSystem support for PyArrow

[![pypi](https://img.shields.io/pypi/v/pyarrow-cloudfs.svg)](https://pypi.org/project/pyarrow-cloudfs/)

Starting with PyArrow 29.0.0 you need `pyarrow-cloudfs` to use Amazon S3,
Google Cloud Storage or Microsoft Azure Blob Storage.

In PyArrow 28.x this package is an empty placeholder.

## Installing

Depending on your requirements you can install with pip:

```shell
pip install "pyarrow[s3]"
pip install "pyarrow[gcs]"
pip install "pyarrow[azure]"
```

## Development

See [Python Development][1] in the documentation subproject.

[1]: https://arrow.apache.org/docs/developers/python/index.html
