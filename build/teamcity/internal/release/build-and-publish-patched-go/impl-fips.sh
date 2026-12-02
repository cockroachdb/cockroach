#!/usr/bin/env bash

# Copyright 2023 The Cockroach Authors.
#
# Use of this software is governed by the CockroachDB Software License
# included in the /LICENSE file.


set -xeuo pipefail

GO_FIPS_REPO=https://github.com/golang-fips/go
GO_FIPS_COMMIT=12327118900b0833266189a293cba8ad674901c1
GOCOMMIT=$(grep -v ^# /bootstrap/commit.txt | head -n1)

# Install build dependencies
yum install git golang golang-bin openssl openssl-devel -y
# Red Hat's Go defaults GOFIPS140 to "certified", which rejects the purego
# build tag that make.bash uses to build the bootstrap toolchain. This only
# affects the bootstrap Go; the FIPS toolchain built here uses OpenSSL.
export GOFIPS140=off
cat /etc/os-release
go version
openssl version -a
git config --global user.name "golang-fips ci"
git config --global user.email "<>"

mkdir /workspace
cd /workspace
git clone $GO_FIPS_REPO go
cd go
git checkout $GO_FIPS_COMMIT
# Delete a patch that we don't want. This shouldn't be necessary when we upgrade
# to Ubuntu 24.04. Without this removal, attempting to run the binary on our
# current build infrastructure results in the following error:
#     version `GLIBC_2.32' not found (required by external/go_sdk_fips/bin/go)
rm ./patches/017-fix-linkage.patch
# This patch doesn't apply on Go 1.23.6, but all the files are test-only, so
# they shouldn't make a difference for the purpose of building the SDK.
# When golang-fips supports Go 1.23.6, this line can be deleted.
rm ./patches/023-crypto-tls-fix-config-time.patch
# Lower the requirements in case we need to bootstrap with an older Go version
sed -i "s/go mod tidy/go mod tidy -go=1.16/g" scripts/create-secondary-patch.sh
GOLANG_REPO=https://github.com/cockroachdb/go.git ./scripts/full-initialize-repo.sh "$GOCOMMIT"
# Setup re-vendors std's dependencies from the module proxy, which reverts
# our fork's changes to vendored packages (e.g. the x/net/idna fix for
# CVE-2026-39821). golang-fips only adds its own module to src/vendor, so
# restore golang.org/x from the fork commit.
git -C go checkout "$GOCOMMIT" -- src/vendor/golang.org
cd go/src
# add a special version modifier so we can explicitly use it in bazel
sed -i '1 s/$/fips/' ../VERSION
./make.bash -v
cd ../..
GOVERS=$(go/bin/go env GOVERSION)
GOOS=$(go/bin/go env GOOS)
GOARCH=$(go/bin/go env GOARCH)
tar cf - go | gzip -9 > /artifacts/$GOVERS.$GOOS-$GOARCH.tar.gz

sha256sum /artifacts/$GOVERS.$GOOS-$GOARCH.tar.gz
