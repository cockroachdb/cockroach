#!/usr/bin/env bash

# Copyright 2020 The Cockroach Authors.
#
# Use of this software is governed by the CockroachDB Software License
# included in the /LICENSE file.

# Custom builds are made by the custom-build GitHub Actions workflow
# (.github/workflows/custom-build.yml). This script no longer tags anything; it
# only prints how to request a build.

cat << 'EOF'
Custom builds are made by GitHub Actions. To request one, open a PR whose head
is the commit to build (a draft is fine), and comment on it:

  /custom-build [id=<build id>] [sha=<full 40-character head commit SHA>]

- id defaults to `git describe --tags` of the commit. It must look like
  vMAJOR.MINOR.PATCH[-SUFFIX], not end in -fips or -noble, and not be used by
  an earlier build.
- sha is required on PRs from forks, and must be the PR's head commit.
- The commenter needs write access to cockroachlabs/cockroach.

The build reports back on the PR with links to its binaries and docker images.
With write access you can also start one directly:

  gh workflow run custom-build.yml --repo cockroachlabs/cockroach --ref master \
    -f sha=<full commit SHA> [-f id=<build id>]

Supported trees: master, 26.4, 26.3, and 26.2, 25.4 and 25.2 trees that include
the GitHub custom-build backport. Older trees are refused; until the TeamCity
build is retired, build those by pushing a tag, which TeamCity picks up:

  git push git@github.com:cockroachlabs/cockroach.git <sha>:refs/tags/custombuild-<build id>

See the one-off builds wiki page for the rest of the process:

  https://cockroachlabs.atlassian.net/wiki/spaces/ENG/pages/846299518/One-Off+Builds+A+How+To
EOF
