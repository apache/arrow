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

cmake_minimum_required(VERSION 3.25)

# Nothing is compiled, but Arrow's CMake packages expect a language enabled.
project(pyarrow_flight LANGUAGES CXX)

find_package(ArrowFlight REQUIRED)

# Install libarrow_flight under the name pyarrow's arrow_python_flight looks
# it up by: its SONAME on Linux, its install name on macOS, the DLL name on
# Windows. The naming matches bundle_arrow_lib in python/CMakeLists.txt.
get_filename_component(lib_real "${ARROW_FLIGHT_SHARED_LIB}" REALPATH)
get_filename_component(lib_name "${ARROW_FLIGHT_SHARED_LIB}" NAME_WE)
if(MSVC)
  set(installed_name "${lib_name}${CMAKE_SHARED_LIBRARY_SUFFIX}")
elseif(APPLE)
  set(installed_name "${lib_name}.${ARROW_SO_VERSION}${CMAKE_SHARED_LIBRARY_SUFFIX}")
else()
  set(installed_name "${lib_name}${CMAKE_SHARED_LIBRARY_SUFFIX}.${ARROW_SO_VERSION}")
endif()
install(FILES "${lib_real}"
        DESTINATION pyarrow_flight
        RENAME "${installed_name}")
if(MSVC)
  # The import library, previously bundled in the pyarrow wheel, for C++
  # extensions that link against Arrow Flight.
  install(FILES "${ARROW_FLIGHT_IMPORT_LIB}"
          DESTINATION pyarrow_flight
          RENAME "${lib_name}.lib")
endif()
