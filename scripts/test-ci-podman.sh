#!/usr/bin/env bash
set -euo pipefail
fixture="$(mktemp -d)"
# Short on purpose: podman refuses runroots over 50 characters.
roots="$(mktemp -d /tmp/cpt.XXXXXX)"
trap 'rm -rf -- "$fixture" "$roots"' EXIT
mkdir -p "$fixture/bin"
cat >"$fixture/bin/podman" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[[ "$1" == --cgroup-manager=cgroupfs && "$2" == --root && "$4" == --runroot ]]
[[ ${#5} -le 50 && "$XDG_RUNTIME_DIR" == "${5%/runroot}/runtime" ]]
[[ "$CONTAINERS_STORAGE_CONF" == "${5%/runroot}/storage.conf" ]]
if [[ "$3" == "$CONDUCTOR_CI_IMAGE_STORE" ]]; then
  # The runner image store, opened only to seed it.
  grep -qxF "graphroot = \"$3\"" "$CONTAINERS_STORAGE_CONF"
  echo "seed-runroot $5" >>"$STUB_LOG"
  case "$6 ${7:-}" in
    "image exists") grep -qxF "$8" "$3/stub-images" 2>/dev/null ;;
    "pull --quiet")
      [[ -z "${STUB_PULL_FAILS:-}" ]] || exit 1
      printf '%s\n' "$8" >>"$3/stub-images"
      echo "pull $8" >>"$STUB_LOG"
      ;;
    *) exit 1 ;;
  esac
  exit
fi
[[ "$3" == "$CONDUCTOR_PODMAN_ROOT/storage" && "$5" == "$CONDUCTOR_PODMAN_ROOT/runroot" ]]
# Every call, the reset included, uses the network folder of this root only.
[[ "$CONTAINERS_CONF_OVERRIDE" == "$CONDUCTOR_PODMAN_ROOT/containers.conf" ]]
grep -qxF "network_config_dir = \"$CONDUCTOR_PODMAN_ROOT/networks\"" "$CONTAINERS_CONF_OVERRIDE"
[[ "$(stat -c %a "$CONDUCTOR_PODMAN_ROOT/networks")" == 700 ]]
runroot="$5"
shift 5
if [[ "$1" == --storage-opt ]]; then
  # Only a root prepared with --image reads the runner image store.
  [[ "$2" == "overlay.imagestore=$(cat "$CONDUCTOR_PODMAN_ROOT/image-store")" ]]
  echo "store $2 for $CONDUCTOR_PODMAN_ROOT" >>"$STUB_LOG"
  shift 2
else
  [[ ! -e "$CONDUCTOR_PODMAN_ROOT/image-store" ]]
fi
case "$1" in
  info) printf '%s\n' "$runroot" ;;
  ps) cat "$CONDUCTOR_PODMAN_ROOT/stub-containers" 2>/dev/null || true ;;
  rm) echo "rm ${*: -1} in $CONDUCTOR_PODMAN_ROOT" >>"$STUB_LOG" ;;
  system) [[ "$2" == reset && "$3" == --force ]] && echo "reset $CONDUCTOR_PODMAN_ROOT" >>"$STUB_LOG" ;;
  *) exit 1 ;;
esac
STUB
chmod 700 "$fixture/bin/podman"
export PATH="$fixture/bin:$PATH"
export RUNNER_TEMP="$fixture/estate-actions-runner-with-a-path-longer-than-fifty-characters/_work/_temp"
export GITHUB_RUN_ID=123456789012 GITHUB_RUN_ATTEMPT=1 GITHUB_JOB=build_container_arm64
export CONDUCTOR_PODMAN_ROOT_BASE="$roots"
export CONDUCTOR_CI_IMAGE_STORE="$fixture/image-store"
export STUB_LOG="$fixture/podman.log"
touch "$STUB_LOG"
wrapper="$(dirname "$0")/ci-podman.sh"
digest_a="docker.io/library/postgres@sha256:$(printf 'a%.0s' {1..64})"
digest_b="docker.io/library/postgres@sha256:$(printf 'b%.0s' {1..64})"

prepare() {
  export GITHUB_ENV="$fixture/env-$1"
  shift
  bash "$wrapper" --prepare "$@" >"$GITHUB_ENV.out"
  set -a
  # shellcheck disable=SC1090
  source "$GITHUB_ENV"
  set +a
  [[ "$(stat -c %a "$CONDUCTOR_PODMAN_ROOT")" == 700 ]]
  [[ "$(tail -n 1 "$GITHUB_ENV.out")" == "$CONDUCTOR_PODMAN_ROOT/runroot" ]]
  grep -qxF "run=$GITHUB_RUN_ID" "$CONDUCTOR_PODMAN_ROOT/conductor-job"
  grep -qxF "job=$GITHUB_JOB" "$CONDUCTOR_PODMAN_ROOT/conductor-job"
}

# Long runner paths, job isolation and scoped cleanup.
prepare 1
first="$CONDUCTOR_PODMAN_ROOT"
prepare 2
second="$CONDUCTOR_PODMAN_ROOT"
[[ "$first" != "$second" ]]
[[ ! -e "$second/image-store" ]]
printf 'conductor-ci-pg-1-1\n' >"$second/stub-containers"
bash "$wrapper" --cleanup
[[ ! -e "$second" && -d "$first" ]]
grep -qxF "rm conductor-ci-pg-1-1 in $second" "$STUB_LOG"
grep -qxF "reset $second" "$STUB_LOG"
CONDUCTOR_PODMAN_ROOT="$fixture" bash "$wrapper" --cleanup && exit 1
[[ -d "$fixture" ]]
printf 'Long runner paths, job isolation and scoped cleanup passed\n'

# Orphan sweep: only this script's roots, only once their job has gone and
# they are older than the orphan age.
sleep 0 &
dead_pid=$!
wait "$dead_pid"
stat_fields="$(cat /proc/$$/stat)"
stat_fields="${stat_fields##*) }"
read -r -a stat_array <<<"$stat_fields"
live_start="${stat_array[19]}"
fake_root() { # name worker_pid worker_start age
  local root="$roots/$1"
  mkdir -p "$root/storage" "$root/runroot" "$root/runtime"
  printf 'run=9\nattempt=1\njob=rust\nworker_pid=%s\nworker_start=%s\n' "$2" "$3" >"$root/conductor-job"
  touch -d "@$(($(date +%s) - $4))" "$root/conductor-job"
  printf 'conductor-ci-pg-9-1\nconductor-release-build-x\n' >"$root/stub-containers"
}
fake_root cp.deadAndOld01 "$dead_pid" 1 10800
fake_root cp.aliveAndOld1 "$$" "$live_start" 10800
fake_root cp.deadButNew01 "$dead_pid" 1 600
fake_root cp.unrecorded01 "" "" 10800
mkdir -p "$roots/cp.otherRepo001/storage"
touch -d '1 day ago' "$roots/cp.otherRepo001"
ln -s "$roots/cp.deadAndOld01" "$roots/cp.symlinked001"
unset CONDUCTOR_PODMAN_ROOT
bash "$wrapper" --sweep >"$fixture/sweep.out"
[[ ! -e "$roots/cp.deadAndOld01" ]]
grep -qxF "rm conductor-ci-pg-9-1 in $roots/cp.deadAndOld01" "$STUB_LOG"
grep -q "rm conductor-release-build-x" "$STUB_LOG" && exit 1
grep -qxF "reset $roots/cp.deadAndOld01" "$STUB_LOG"
for kept in cp.aliveAndOld1 cp.deadButNew01 cp.unrecorded01 cp.otherRepo001 "$(basename "$first")"; do
  [[ -d "$roots/$kept" ]]
done
grep -q "keeping $roots/cp.unrecorded01" "$fixture/sweep.out"
# --prepare sweeps too, before it creates the job's root.
fake_root cp.deadAndOld02 "$dead_pid" 1 10800
prepare 3
[[ ! -e "$roots/cp.deadAndOld02" && -d "$CONDUCTOR_PODMAN_ROOT" ]]
printf 'Orphan sweep passed\n'

# Runner image store: pulled once per digest, then read-only to job roots.
prepare 4 --image "$digest_a"
grep -qxF "store overlay.imagestore=$CONDUCTOR_CI_IMAGE_STORE for $CONDUCTOR_PODMAN_ROOT" "$STUB_LOG"
[[ "$(stat -c %a "$CONDUCTOR_CI_IMAGE_STORE")" == 700 ]]
prepare 5 --image "$digest_a"
[[ "$(grep -c "^pull " "$STUB_LOG")" == 1 ]]
grep -q "already holds" "$GITHUB_ENV.out"
roots_before="$(find "$roots" -maxdepth 1 -name 'cp.*' | wc -l)"
GITHUB_ENV="$fixture/env-6" STUB_PULL_FAILS=1 bash "$wrapper" --prepare --image "$digest_b" \
  >"$fixture/pull-fails.out" 2>&1 && exit 1
grep -q "::error::could not pull" "$fixture/pull-fails.out"
GITHUB_ENV="$fixture/env-7" bash "$wrapper" --prepare --image docker.io/library/postgres:16 \
  >"$fixture/tag-only.out" 2>&1 && exit 1
grep -q "pinned by digest" "$fixture/tag-only.out"
[[ "$(find "$roots" -maxdepth 1 -name 'cp.*' | wc -l)" == "$roots_before" ]]
# The store's run root and runtime directory stay fixed: Podman records them.
[[ "$(grep '^seed-runroot ' "$STUB_LOG" | sort -u)" == "seed-runroot $roots/cs-$(id -u)/runroot" ]]
[[ "$(stat -c %a "$roots/cs-$(id -u)")" == 700 ]]
printf 'Runner image store passed\n'
