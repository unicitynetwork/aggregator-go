# Test runner image for scripts/test-in-docker.sh: the toolchain and C
# libraries the tests need, matching the CI runners. It holds no source: the
# checkout is mounted at run time, so code changes need no rebuild.
#
# CI runs on ubuntu-latest (24.04) with Go 1.25 from actions/setup-go and
# installs RocksDB from apt for the rocksdb-tagged tests. The same apt
# packages are used here.
ARG GO_IMAGE=golang:1.25
ARG BASE_IMAGE=ubuntu:24.04

FROM ${GO_IMAGE} AS go

FROM ${BASE_IMAGE}

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      g++ \
      gcc \
      git \
      libbz2-dev \
      liblz4-dev \
      librocksdb-dev \
      libsnappy-dev \
      libzstd-dev \
      make \
      procps \
      zlib1g-dev && \
    rm -rf /var/lib/apt/lists/*

COPY --from=go /usr/local/go /usr/local/go

ENV PATH=/usr/local/go/bin:$PATH \
    CGO_ENABLED=1
