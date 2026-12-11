#!/usr/bin/env bash

# Copyright 2026 The Cockroach Authors.
#
# Use of this software is governed by the CockroachDB Software License
# included in the /LICENSE file.

# GitHub Actions wrapper that generates the release's OpenVEX document and
# uploads it to the staged release bucket next to the SBOM.
#
# Releases built with a patched Go SDK from cockroachdb/go ship the fork's
# crl/security-fixes.yaml in GOROOT. The release-eng vex tool (built into
# the artifacts dir by the workflow) turns it into statements for the
# stdlib CVEs the fork fixes, so scanners stop flagging them. The document
# names the stdlib itself rather than an image, so it only belongs next to
# the release it describes. On 24.3 the SDK is upstream Go plus
# build-and-publish-patched-go/diff.patch, so the manifest is there only
# once diff.patch adds it.
#
# Best effort: the workflow turns a failure here into a warning.

set -euo pipefail

dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$dir/build/teamcity-support.sh"        # for $root, tc_start_block

summary="${GITHUB_STEP_SUMMARY:-/dev/null}"

tc_start_block "Variable Setup"
version=$(grep -v "^#" "$root/pkg/build/version.txt" | head -n1)
if ! echo "${version}" | grep -E -o '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[-.0-9A-Za-z]+)?$'; then
  echo "Invalid version \"${version}\". Must be of the format \"vMAJOR.MINOR.PATCH(-PRERELEASE)?\"."
  exit 1
fi

if [[ -z "${DRY_RUN:-}" ]]; then
  gcs_bucket="cockroach-release-artifacts-staged-prod"
else
  gcs_bucket="cockroach-release-artifacts-staged-dryrun"
fi

vex_file="cockroach@${version}.openvex.json"
tc_end_block "Variable Setup"

tc_start_block "Find the Go security-fixes manifest"
# Prints "<output_base>/external/<repo>/ROOT:1:1: source file @go_sdk//:ROOT".
sdk_root_file=$(cd "$root" && bazel query --output=location @go_sdk//:ROOT | cut -d: -f1)
manifest="$(dirname "$sdk_root_file")/crl/security-fixes.yaml"
if [[ ! -f "$manifest" ]]; then
  echo "::warning title=No OpenVEX document::The patched Go SDK has no crl/security-fixes.yaml (diff.patch predates it); skipping VEX."
  echo "No OpenVEX document: this release's Go SDK has no \`crl/security-fixes.yaml\`." >> "$summary"
  exit 0
fi
echo "Using $manifest"
tc_end_block "Find the Go security-fixes manifest"

tc_start_block "Generate VEX"
log=$(mktemp)
vex_args=(
  generate
  -manifest "$manifest"
  -unscoped
  -id "https://binaries.cockroachdb.com/${vex_file}"
  -o "$root/artifacts/${vex_file}"
)
# The vulnerability database only fills in IDs the manifest leaves out, so
# a document without it beats none.
if ! "$root/artifacts/vex" "${vex_args[@]}" 2>&1 | tee "$log"; then
  echo "Retrying without the Go vulnerability database."
  "$root/artifacts/vex" "${vex_args[@]}" -no-vulndb 2>&1 | tee "$log"
  echo "::warning title=OpenVEX without the Go vulnerability database::${vex_file} was generated with -no-vulndb; IDs missing from the manifest are not filled in."
  printf '> [!WARNING]\n> %s was generated without the Go vulnerability database, so IDs missing from the manifest are not filled in.\n\n' "\`${vex_file}\`" >> "$summary"
fi
tc_end_block "Generate VEX"

tc_start_block "Upload VEX"
gcloud storage cp "$root/artifacts/${vex_file}" "gs://${gcs_bucket}/"
tc_end_block "Upload VEX"

statements=$(grep -c '"vulnerability":' "$root/artifacts/${vex_file}" || true)
{
  echo "Staged OpenVEX document \`${vex_file}\` with ${statements} statements."
  if grep -q '^warning: ' "$log"; then
    echo
    echo "Generator warnings:"
    sed -n 's/^warning: /- /p' "$log"
  fi
} >> "$summary"
