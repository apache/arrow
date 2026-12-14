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

ARG FROM=debian:forky
FROM ${FROM}

RUN \
  echo "debconf debconf/frontend select Noninteractive" | \
    debconf-set-selections

RUN \
  echo 'APT::Install-Recommends "false";' > \
    /etc/apt/apt.conf.d/disable-install-recommends

RUN \
  sed \
    -i'' \
    -e 's/main$/main contrib non-free/g' \
    /etc/apt/sources.list.d/debian.sources

# Set from LINUX_PACKAGES_ROLLING_IMAGE_REVISION in .env. Changing it
# invalidates the cached apt layer below.
ARG ROLLING_IMAGE_REVISION
ARG DEBUG
RUN \
  quiet=$([ "${DEBUG}" = "yes" ] || echo "-qq") && \
  apt update ${quiet} && \
  apt install -y -V ${quiet} \
    base-files \
    build-essential \
    ccache \
    clang \
    cmake \
    debhelper \
    devscripts \
    gi-docgen \
    git \
    libboost-filesystem-dev \
    libbrotli-dev \
    libbz2-dev \
    libc-ares-dev \
    libcurl4-openssl-dev \
    libfaketime \
    libgirepository1.0-dev \
    libglib2.0-doc \
    libgmock-dev \
    libgoogle-glog-dev \
    libgrpc++-dev \
    libgtest-dev \
    liblz4-dev \
    libmimalloc-dev \
    libopentelemetry-proto-dev \
    libprotobuf-dev \
    libprotoc-dev \
    libre2-dev \
    libsnappy-dev \
    libssl-dev \
    libthrift-dev \
    liburiparser-dev \
    libutf8proc-dev \
    libxml2-dev \
    libxxhash-dev \
    libzstd-dev \
    llvm-dev \
    locales-all \
    lsb-release \
    meson \
    ninja-build \
    nlohmann-json3-dev \
    opentelemetry-cpp-dev \
    pkg-config \
    protobuf-compiler-grpc \
    python3-dev \
    python3-pip \
    rapidjson-dev \
    tzdata \
    valac \
    zlib1g-dev && \
  # Ensure updating symlinks in /usr/lib/ccache/
  update-ccache-symlinks && \
  if apt list | grep '^nvidia-cuda-toolkit/'; then \
    apt install -y -V ${quiet} nvidia-cuda-toolkit; \
  fi && \
  apt clean

# nvidia-cuda-toolkit was removed from Debian forky amd64, so disable the
# CUDA packages via the pkg.apache-arrow.nocuda build profile.See GH-50090.
# Once nvidia-cuda-toolkit is re-added to Debian forky, this can be removed.
ENV DEB_BUILD_PROFILES=pkg.apache-arrow.nocuda
