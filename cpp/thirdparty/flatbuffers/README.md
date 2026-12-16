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

This directory contains a vendored version of Flatbuffers (v26.12.11),
with mechanical changes to put its symbols in a private namespace:

```console
sed -i 's/namespace flatbuffers [{]/namespace arrow_vendored_private::flatbuffers {/g' thirdparty/flatbuffers/include/flatbuffers/*.h
```

and the following addition at the top of `flatbuffers.h`:
```c++
// Move this vendored copy of flatbuffers to a private namespace,
// but continue to access it through the "flatbuffers" alias.
namespace arrow_vendored_private::flatbuffers {
}  // namespace arrow_vendored_private::flatbuffers
namespace flatbuffers = arrow_vendored_private::flatbuffers;
```
