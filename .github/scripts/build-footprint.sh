#!/usr/bin/env bash
#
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
#
# Measure what building the crates costs, and fail when a change grows it.
#
# Each build in build-footprint-baselines.sh runs from scratch in its own
# container with no network and a fixed number of jobs. A docs.rs build is
# capped at the 6 GiB docs.rs gives a crate; any other build at what the runner
# can spare, since there the cap only stops a runaway build. For each one this records peak anonymous memory (what an
# OOM kill is decided on; the cgroup total also counts page cache, which the
# kernel reclaims first), the size of the target directory, and the wall time of
# the cargo command. A build that fails or is OOM-killed fails the check, and so
# does one that exceeds its baseline by more than the tolerance. Numbers are
# only comparable on the same runner type, which is why the baselines come from
# CI.
#
# A `docs.rs <crate>` build takes its flags from that crate's
# [package.metadata.docs.rs] and sets DOCS_RS=1 as docs.rs does; it runs on the
# pinned stable toolchain rather than docs.rs's nightly.
#
# Dependencies resolve when this runs, as in the other CI jobs, so a dependency
# release can move a number on every open PR at once; the resolved lockfile is
# left at $FOOTPRINT_LOCKFILE for comparison.
#
# Usage: build-footprint.sh [name-filter]
# Needs docker and jq. Writes a table to $GITHUB_STEP_SUMMARY when it is set.
# With FOOTPRINT_RECORD=1 it checks nothing and prints BUILDS entries holding
# the measured values, to paste into the baselines file.

set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd "$here/../.." && pwd)
# shellcheck source=build-footprint-baselines.sh
source "$here/build-footprint-baselines.sh"

filter=${1:-}
record=${FOOTPRINT_RECORD:-0}
docs_cap_mib=${FOOTPRINT_DOCS_CAP_MIB:-6144}
build_cap_mib=${FOOTPRINT_BUILD_CAP_MIB:-12288}
jobs=${FOOTPRINT_JOBS:-8}
memory_tolerance=${FOOTPRINT_MEMORY_TOLERANCE_PCT:-20}
disk_tolerance=${FOOTPRINT_DISK_TOLERANCE_PCT:-20}
time_tolerance=${FOOTPRINT_TIME_TOLERANCE_PCT:-50}
base_image=${FOOTPRINT_BASE_IMAGE:-rust:1.95-bookworm}
work_dir=$(mktemp -d "${RUNNER_TEMP:-/tmp}/build-footprint.XXXXXX")
lockfile=${FOOTPRINT_LOCKFILE:-$work_dir/Cargo.lock}
image=hudi-rs-build-footprint
registry=hudi-rs-build-footprint-registry
container=hudi-rs-build-footprint-$$

trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT

trim() { local s=$1; s=${s#"${s%%[![:space:]]*}"}; echo "${s%"${s##*[![:space:]]}"}"; }

# The toolchain rust-toolchain.toml pins is installed into the image, so no
# timed build downloads one. clang because docs.rs has it: its absence must not
# be what keeps a build small here.
channel=$(sed -n 's/^channel *= *"\(.*\)"/\1/p' "$repo_root/rust-toolchain.toml")
docker build -q -t "$image" - >/dev/null <<EOF
FROM $base_image
RUN apt-get update -qq && apt-get install -y -qq clang libclang-dev protobuf-compiler \
    >/dev/null && rm -rf /var/lib/apt/lists/*
RUN rustup toolchain install $channel --profile minimal -c rustfmt,clippy
EOF
docker volume create "$registry" >/dev/null

# The sources are copied in rather than built from the mount, so no target
# directory or lockfile on the host leaks into a measurement. Dependencies are
# resolved and downloaded once, outside the timed builds.
copy_sources='mkdir /work && tar -C /src --exclude=./target --exclude=./.git -cf - . | tar -C /work -xf - && cd /work'
docker run --rm -v "$repo_root:/src:ro" -v "$registry:/usr/local/cargo/registry" -v "$work_dir:/out" \
  "$image" bash -euo pipefail -c "$copy_sources && cargo generate-lockfile -q && cargo fetch -q && cp Cargo.lock /out/"
[ "$lockfile" = "$work_dir/Cargo.lock" ] || cp "$work_dir/Cargo.lock" "$lockfile"

docker run --rm --network none -v "$repo_root:/src:ro" -v "$registry:/usr/local/cargo/registry" "$image" \
  bash -euo pipefail -c "$copy_sources && cargo metadata --no-deps --format-version 1 --offline" >"$work_dir/metadata.json"
docs_rs_flags() {
  jq -r --arg name "$1" '
    .packages[] | select(.name == $name) | .metadata.docs.rs // error("\($name) has no docs.rs metadata") |
    (if .["all-features"] then "--all-features " else "" end)
    + (if .["no-default-features"] then "--no-default-features " else "" end)
    + (if ((.features // []) | length) > 0 then "--features " + (.features | join(",")) else "" end)' \
    "$work_dir/metadata.json"
}

limit() { echo $(( $1 + $1 * $2 / 100 )); }
floor() { echo $(( $1 - $1 * $2 / 100 )); }

rows=()
recorded=()
failures=0
for entry in "${BUILDS[@]}"; do
  IFS='|' read -r name build base_mib base_target_mib base_secs <<<"$entry"
  name=$(trim "$name"); build=$(trim "$build")
  base_mib=$(trim "$base_mib"); base_target_mib=$(trim "$base_target_mib"); base_secs=$(trim "$base_secs")
  if [ -n "$filter" ] && [[ "$name" != *"$filter"* ]]; then continue; fi

  envs=()
  cap_mib=$build_cap_mib
  if [[ "$build" == docs.rs\ * ]]; then
    cap_mib=$docs_cap_mib
    crate=${build#docs.rs }
    cmd="doc --lib --no-deps -p $crate $(docs_rs_flags "$crate")"
    envs=(-e "RUSTDOCFLAGS=--cfg docsrs" -e DOCS_RS=1)
  else
    cmd=$build
  fi
  echo ">>> $name: cargo $cmd"

  docker rm -f "$container" >/dev/null 2>&1 || true
  set +e
  out=$(docker run --name "$container" --network none --memory="${cap_mib}m" --memory-swap="${cap_mib}m" \
    -v "$repo_root:/src:ro" -v "$registry:/usr/local/cargo/registry" -v "$lockfile:/lock/Cargo.lock:ro" \
    -e CARGO_TARGET_DIR=/target -e CARGO_BUILD_JOBS="$jobs" -e CARGO_INCREMENTAL=0 ${envs[@]+"${envs[@]}"} \
    "$image" bash -uo pipefail -c "
      $copy_sources && cp /lock/Cargo.lock . || exit 1
      echo 0 > /tmp/peak
      ( peak=0; while sleep 0.2; do
          anon=\$(awk '/^anon /{print \$2}' /sys/fs/cgroup/memory.stat)
          if [ -n \"\$anon\" ] && [ \"\$anon\" -gt \"\$peak\" ]; then peak=\$anon; echo \$peak > /tmp/peak; fi
        done ) &
      start=\$(date +%s)
      cargo $cmd --locked --offline -q
      rc=\$?
      echo \"RESULT \$(cat /tmp/peak) \$(du -sb /target | cut -f1) \$(( \$(date +%s) - start )) \$(awk '/^oom_kill /{print \$2}' /sys/fs/cgroup/memory.events)\"
      exit \$rc" 2>&1)
  rc=$?
  set -e
  oom_flag=$(docker inspect -f '{{.State.OOMKilled}}' "$container" 2>/dev/null || echo false)

  result=$(grep '^RESULT ' <<<"$out" | tail -n 1 || true)
  read -r _ anon_bytes target_bytes secs oom_kills <<<"$result"
  numeric=1
  for v in "${anon_bytes:-}" "${target_bytes:-}" "${secs:-}" "${oom_kills:-}"; do
    [[ "$v" =~ ^[0-9]+$ ]] || numeric=0
  done
  if [ "$oom_flag" = "true" ] || [ "${oom_kills:-0}" != "0" ] || [ "$rc" -ne 0 ] || [ "$numeric" -ne 1 ] ||
    [ "$anon_bytes" -eq 0 ]; then
    echo "$out" | tail -n 30
    if [ "$oom_flag" = "true" ] || [ "${oom_kills:-0}" != "0" ]; then
      why="OOM-killed at ${cap_mib} MiB"
    elif [ "$rc" -ne 0 ]; then
      why="failed (exit $rc)"
    else
      why="not measured (no memory sample)"
    fi
    echo "::error::$name $why"
    rows+=("| $name | $why | | | |")
    failures=$((failures + 1))
    continue
  fi
  mib=$((anon_bytes / 1048576)); target_mib=$((target_bytes / 1048576))
  if [ "$record" = "1" ]; then
    echo "    memory $mib MiB, target $target_mib MiB, time ${secs}s"
    recorded+=("  \"$name | $build | $mib | $target_mib | $secs\"")
    continue
  fi

  verdicts=()
  check() { # metric value baseline tolerance unit
    if [ "$2" -gt "$(limit "$3" "$4")" ]; then
      echo "::error::$name: $1 $2 $5 is over its baseline $3 $5 + $4%"
      verdicts+=("$1 over"); failures=$((failures + 1))
    elif [ "$2" -lt "$(floor "$3" "$4")" ]; then
      echo "::notice::$name: $1 $2 $5 is well under its baseline $3 $5; lower the baseline to keep the gain"
    fi
  }
  check memory "$mib" "$base_mib" "$memory_tolerance" MiB
  check disk "$target_mib" "$base_target_mib" "$disk_tolerance" MiB
  check time "$secs" "$base_secs" "$time_tolerance" s
  verdict=ok
  if [ "${#verdicts[@]}" -ne 0 ]; then verdict=$(IFS=,; echo "${verdicts[*]}"); fi
  printf '    memory %s MiB (baseline %s), target %s MiB (baseline %s), time %ss (baseline %ss): %s\n' \
    "$mib" "$base_mib" "$target_mib" "$base_target_mib" "$secs" "$base_secs" "$verdict"
  rows+=("| $name | $verdict | $mib / $base_mib | $target_mib / $base_target_mib | $secs / $base_secs |")
done

if [ "$record" = "1" ]; then
  echo "BUILDS=("
  if [ "${#recorded[@]}" -ne 0 ]; then printf '%s\n' "${recorded[@]}"; fi
  echo ")"
  exit "$failures"
fi

table="| Build | Result | Peak memory MiB (now / baseline) | Target dir MiB | Time s |
|---|---|---|---|---|"
if [ "${#rows[@]}" -ne 0 ]; then table+=$'\n'$(printf '%s\n' "${rows[@]}"); fi
table+="

Tolerance over baseline: memory ${memory_tolerance}%, disk ${disk_tolerance}%, time ${time_tolerance}%. ${jobs} jobs; ${docs_cap_mib} MiB cap for docs.rs builds, ${build_cap_mib} MiB for others."
echo
echo "$table"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  { echo "## Build footprint"; echo; echo "$table"; } >>"$GITHUB_STEP_SUMMARY"
fi

if [ "$failures" -ne 0 ]; then
  echo "FAILED: $failures problem(s). If this PR grows a build on purpose, raise its baseline in"
  echo "build-footprint-baselines.sh. If main fails the same way, a dependency release moved it:"
  echo "compare the resolved lockfile and re-record the baselines on main."
  exit 1
fi
