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

## Python side wheel library with Flight RPC support for PyArrow

[![pypi](https://img.shields.io/pypi/v/pyarrow-flight.svg)](https://pypi.org/project/pyarrow-flight/)

Starting with PyArrow 29.0.0 you need `pyarrow-flight` to use Arrow Flight RPC.

In PyArrow 28.x this package is an empty placeholder.

## Installing

Depending on your requirements you can install with pip:

```shell
pip install "pyarrow[flight]"
```

## Development

See [Python Development][1] in the documentation subproject.

[1]: https://arrow.apache.org/docs/developers/python/index.html
