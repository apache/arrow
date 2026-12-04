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
project(pyarrow_cloudfs LANGUAGES CXX)

# Which libraries to ship. The wheel build scripts pass the same ARROW_S3,
# ARROW_GCS and ARROW_AZURE values they build Arrow C++ with, so this wheel
# ships exactly what the pyarrow wheel leaves out.
option(PYARROW_CLOUDFS_S3 "Ship libarrow_s3" ON)
option(PYARROW_CLOUDFS_GCS "Ship libarrow_gcs" ON)
option(PYARROW_CLOUDFS_AZURE "Ship libarrow_azure" ON)

# Install one Arrow library under the name pyarrow's extensions look it up by:
# its SONAME on Linux, its install name on macOS, the DLL name on Windows.
# The naming matches bundle_arrow_lib in python/CMakeLists.txt.
function(pyarrow_cloudfs_install_lib shared_lib import_lib)
  get_filename_component(lib_real "${shared_lib}" REALPATH)
  get_filename_component(lib_name "${shared_lib}" NAME_WE)
  if(MSVC)
    set(installed_name "${lib_name}${CMAKE_SHARED_LIBRARY_SUFFIX}")
  elseif(APPLE)
    set(installed_name "${lib_name}.${ARROW_SO_VERSION}${CMAKE_SHARED_LIBRARY_SUFFIX}")
  else()
    set(installed_name "${lib_name}${CMAKE_SHARED_LIBRARY_SUFFIX}.${ARROW_SO_VERSION}")
  endif()
  install(FILES "${lib_real}"
          DESTINATION pyarrow_cloudfs
          RENAME "${installed_name}")
  if(MSVC)
    # The import library, previously bundled in the pyarrow wheel, for C++
    # extensions that link against these libraries.
    install(FILES "${import_lib}"
            DESTINATION pyarrow_cloudfs
            RENAME "${lib_name}.lib")
  endif()
endfunction()

if(PYARROW_CLOUDFS_S3)
  find_package(ArrowS3 REQUIRED)
  pyarrow_cloudfs_install_lib("${ARROW_S3_SHARED_LIB}" "${ARROW_S3_IMPORT_LIB}")
endif()
if(PYARROW_CLOUDFS_GCS)
  find_package(ArrowGcs REQUIRED)
  pyarrow_cloudfs_install_lib("${ARROW_GCS_SHARED_LIB}" "${ARROW_GCS_IMPORT_LIB}")
endif()
if(PYARROW_CLOUDFS_AZURE)
  find_package(ArrowAzure REQUIRED)
  pyarrow_cloudfs_install_lib("${ARROW_AZURE_SHARED_LIB}" "${ARROW_AZURE_IMPORT_LIB}")
endif()
