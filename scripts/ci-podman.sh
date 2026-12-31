#!/usr/bin/env bash
# Every invocation uses the same private store; never inherit runner-wide libpod state.
#
#   --prepare [--image REF@sha256:DIGEST]...
#       Remove this repository's orphaned job roots, then create the job's
#       private root. Each --image is first made present in the runner's
#       image store (pulled by digest once per runner host and user), which
#       the job's root then reads as a read-only additional image store.
#   --cleanup   Remove the job's root and its containers.
#   --sweep     Only remove orphaned job roots (--prepare also does this).
#   Anything else is passed to Podman inside the job's root.
set -euo pipefail

# Job roots live directly under this directory. Podman rejects runroots
# longer than 50 characters; RUNNER_TEMP on the estate already exceeds that.
root_base="${CONDUCTOR_PODMAN_ROOT_BASE:-/var/tmp}"
# A job root is an orphan once its runner job has gone and it is older than
# this many seconds: the operator's limit for a CI job holding a database.
orphan_age_seconds="${CONDUCTOR_CI_ORPHAN_AGE_SECONDS:-7200}"
self="$(realpath "$0")"

# Field N (N >= 3) of /proc/PID/stat; the command name may hold spaces.
proc_stat_field() {
  local field="$2" stat
  stat="$(cat "/proc/$1/stat" 2>/dev/null)" || return 1
  stat="${stat##*) }"
  # shellcheck disable=SC2086
  set -- $stat
  local index=$((field - 2))
  printf '%s\n' "${!index}"
}

process_start() { proc_stat_field "$1" 22; }

# "PID START" of the runner job process this script runs under, if any.
runner_worker() {
  local pid=$$
  while [[ "$pid" =~ ^[0-9]+$ && "$pid" -gt 1 ]]; do
    if [[ "$(cat "/proc/$pid/comm" 2>/dev/null)" == Runner.Worker ]]; then
      printf '%s %s\n' "$pid" "$(process_start "$pid")"
      return
    fi
    pid="$(proc_stat_field "$pid" 4)" || return 0
  done
}

marker_value() {
  local key="$1" file="$2" line
  while IFS= read -r line; do
    if [[ "$line" == "$key="* ]]; then
      printf '%s\n' "${line#*=}"
      return
    fi
  done <"$file"
}

is_job_root_path() {
  [[ "${1%/*}" == "$root_base" && "${1##*/}" =~ ^cp\.[[:alnum:]]{12}$ ]]
}

# Remove one job root: its database containers by name (logged), then the
# rest through Podman's own reset, which can delete files owned by the user
# namespace's subordinate ids, then the directory.
remove_root() (
  root="$1"
  export CONDUCTOR_PODMAN_ROOT="$root"
  export CONTAINERS_STORAGE_CONF="$root/storage.conf"
  export XDG_RUNTIME_DIR="$root/runtime"
  export REGISTRY_AUTH_FILE="$root/auth.json"
  export CONTAINERS_CONF_OVERRIDE="$root/containers.conf"
  # A root left by an older version of this script has no settings yet.
  write_podman_settings "$root"
  while IFS= read -r name; do
    if [[ "$name" == conductor-ci-pg-* ]]; then
      echo "removing container ${name}"
      "$self" rm -f -t 0 "$name" >/dev/null || echo "::warning::could not remove container ${name}"
    fi
  done < <("$self" ps -a --format '{{.Names}}' 2>/dev/null || true)
  "$self" system reset --force
  rm -rf -- "$root"
)

# Podman settings for the job root ROOT. Network definitions do not follow
# --root: rootless Podman keeps them in one folder under ~/.config for all
# jobs of the runner user, and the "system reset" of one job then deletes the
# networks of a job that is still running. Each root gets its own folder.
write_podman_settings() {
  mkdir -p "$1/networks"
  chmod 700 "$1/networks"
  cat >"$1/containers.conf" <<EOF
[network]
network_config_dir = "$1/networks"
EOF
}

# Remove job roots this script created whose runner job has gone. Roots
# without this script's marker belong to other repositories' CI (they share
# the cp. prefix) and are never touched; nor is a root whose runner job was
# not recorded, because its liveness cannot then be checked.
sweep() {
  local root marker age worker_pid worker_start now
  now="$(date +%s)"
  for root in "$root_base"/cp.*; do
    is_job_root_path "$root" || continue
    [[ -d "$root" && ! -L "$root" && "$(stat -c %u "$root")" == "$(id -u)" ]] || continue
    [[ "$root" != "${CONDUCTOR_PODMAN_ROOT:-}" ]] || continue
    marker="$root/conductor-job"
    [[ -f "$marker" && ! -L "$marker" ]] || continue
    age=$((now - $(stat -c %Y "$marker")))
    ((age >= orphan_age_seconds)) || continue
    worker_pid="$(marker_value worker_pid "$marker")"
    worker_start="$(marker_value worker_start "$marker")"
    if [[ ! "$worker_pid" =~ ^[0-9]+$ ]]; then
      echo "::warning::keeping ${root} (${age}s old): its runner job was not recorded, so it may still be running"
      continue
    fi
    if [[ "$(process_start "$worker_pid" 2>/dev/null || true)" == "$worker_start" ]]; then
      continue
    fi
    echo "::warning::removing orphaned job root ${root} (${age}s old) left by run $(marker_value run "$marker") attempt $(marker_value attempt "$marker") job $(marker_value job "$marker")"
    remove_root "$root" || echo "::warning::could not fully remove ${root}"
  done
}

# Make IMAGE (pinned by digest) present in the runner's image store. Only
# this function writes the store, under an exclusive lock; job roots read it
# as a read-only additional store, so a host pulls each digest once.
seed_image() {
  local image="$1" state status=0
  if [[ ! "$image" =~ ^[a-z0-9][a-z0-9./_-]*@sha256:[0-9a-f]{64}$ ]]; then
    echo "::error::--image needs a reference pinned by digest (name@sha256:...), got: ${image}" >&2
    return 1
  fi
  # Podman records the store's run root and runtime directory in the store
  # and refuses other paths later, so they are fixed per user. They stay
  # short: Podman rejects run roots longer than 50 characters.
  state="$root_base/cs-$(id -u)"
  mkdir -p "$image_store" "$state"
  local dir
  for dir in "$image_store" "$state"; do
    if [[ ! -d "$dir" || -L "$dir" || "$(stat -c %u "$dir")" != "$(id -u)" ]]; then
      echo "::error::${dir} must be a directory owned by this user" >&2
      return 1
    fi
    chmod 700 "$dir"
  done
  exec 9>"${image_store}.lock"
  flock 9
  mkdir -p "$state/runtime" "$state/runroot"
  chmod 700 "$state/runtime" "$state/runroot"
  cat >"$state/storage.conf" <<EOF
[storage]
driver = "overlay"
runroot = "${state}/runroot"
graphroot = "${image_store}"
EOF
  local store_podman=(env XDG_RUNTIME_DIR="$state/runtime" CONTAINERS_STORAGE_CONF="$state/storage.conf"
    REGISTRY_AUTH_FILE="$state/auth.json" podman --cgroup-manager=cgroupfs
    --root "$image_store" --runroot "$state/runroot")
  if "${store_podman[@]}" image exists "$image"; then
    echo "runner image store already holds ${image}; no registry request"
  else
    echo "::notice::seeding the runner image store with ${image}: one anonymous registry pull for this host"
    if ! "${store_podman[@]}" pull --quiet "$image" >/dev/null; then
      echo "::error::could not pull ${image} into the runner image store; see the error above (anonymous Docker Hub pulls are rate-limited per address)" >&2
      status=1
    fi
  fi
  local pause="$state/runtime/libpod/tmp/pause.pid"
  if [[ -f "$pause" ]]; then kill "$(cat "$pause")" 2>/dev/null || true; fi
  flock -u 9
  exec 9>&-
  return "$status"
}

case "${1:-}" in
  --sweep)
    sweep
    exit
    ;;
  --prepare)
    : "${RUNNER_TEMP:?}" "${GITHUB_ENV:?}" "${GITHUB_RUN_ID:?}" "${GITHUB_RUN_ATTEMPT:?}" "${GITHUB_JOB:?}"
    shift
    images=()
    while (($#)); do
      if [[ "$1" != --image || $# -lt 2 ]]; then
        echo "usage: $0 --prepare [--image REF@sha256:DIGEST]..." >&2
        exit 2
      fi
      images+=("$2")
      shift 2
    done
    sweep
    if ((${#images[@]})); then
      image_store="${CONDUCTOR_CI_IMAGE_STORE:-${XDG_DATA_HOME:-${HOME:?}/.local/share}/conductor-ci/images}"
      for image in "${images[@]}"; do seed_image "$image"; done
    fi
    # mktemp also keeps parallel jobs isolated.
    task_root="$(mktemp -d "$root_base/cp.XXXXXXXXXXXX")"
    mkdir -p "${task_root}/runtime" "${task_root}/runroot" "${task_root}/storage"
    chmod 700 "${task_root}" "${task_root}/runtime" "${task_root}/runroot" "${task_root}/storage"
    read -r worker_pid worker_start < <(runner_worker; echo) || true
    printf 'run=%s\nattempt=%s\njob=%s\nworker_pid=%s\nworker_start=%s\n' \
      "$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT" "$GITHUB_JOB" "${worker_pid:-}" "${worker_start:-}" \
      >"${task_root}/conductor-job"
    cat >"${task_root}/storage.conf" <<EOF
[storage]
driver = "overlay"
runroot = "${task_root}/runroot"
graphroot = "${task_root}/storage"
[storage.options.overlay]
mount_program = "/usr/bin/fuse-overlayfs"
EOF
    write_podman_settings "$task_root"
    if ((${#images[@]})); then
      printf '%s\n' "$image_store" >"${task_root}/image-store"
    fi
    test -x /usr/bin/fuse-overlayfs
    export XDG_RUNTIME_DIR="${task_root}/runtime"
    export CONTAINERS_STORAGE_CONF="${task_root}/storage.conf"
    export REGISTRY_AUTH_FILE="${task_root}/auth.json"
    export CONTAINERS_CONF_OVERRIDE="${task_root}/containers.conf"
    export CONDUCTOR_PODMAN_ROOT="${task_root}"
    printf 'XDG_RUNTIME_DIR=%s\nCONTAINERS_STORAGE_CONF=%s\nREGISTRY_AUTH_FILE=%s\nCONTAINERS_CONF_OVERRIDE=%s\nCONDUCTOR_PODMAN_ROOT=%s\n' \
      "$XDG_RUNTIME_DIR" "$CONTAINERS_STORAGE_CONF" "$REGISTRY_AUTH_FILE" "$CONTAINERS_CONF_OVERRIDE" "$CONDUCTOR_PODMAN_ROOT" >>"$GITHUB_ENV"
    printf 'CONTAINER_RUNTIME=%s\nCONTAINER_RUNTIME_ARGS=\n' "$self" >>"$GITHUB_ENV"
    "$0" info --format '{{.Store.RunRoot}}'
    exit
    ;;
esac
: "${CONTAINERS_STORAGE_CONF:?Run --prepare before using Podman}"
: "${XDG_RUNTIME_DIR:?}"
: "${CONDUCTOR_PODMAN_ROOT:?}"
export CONTAINERS_CONF_OVERRIDE="${CONDUCTOR_PODMAN_ROOT}/containers.conf"
if [[ "${1:-}" == --cleanup ]]; then
  is_job_root_path "$CONDUCTOR_PODMAN_ROOT"
  [[ -d "$CONDUCTOR_PODMAN_ROOT" && ! -L "$CONDUCTOR_PODMAN_ROOT" ]]
  [[ "$(stat -c %u "$CONDUCTOR_PODMAN_ROOT")" == "$(id -u)" ]]
  [[ "$CONTAINERS_STORAGE_CONF" == "$CONDUCTOR_PODMAN_ROOT/storage.conf" ]]
  [[ "$XDG_RUNTIME_DIR" == "$CONDUCTOR_PODMAN_ROOT/runtime" ]]
  remove_root "$CONDUCTOR_PODMAN_ROOT"
  exit
fi
# With --root given, Podman ignores storage.conf's driver options, so a
# root prepared with --image gets the runner image store as an option here.
store_options=()
if [[ -f "${CONDUCTOR_PODMAN_ROOT}/image-store" ]]; then
  store_options=(--storage-opt "overlay.imagestore=$(cat "${CONDUCTOR_PODMAN_ROOT}/image-store")")
fi
exec podman --cgroup-manager=cgroupfs --root "${CONDUCTOR_PODMAN_ROOT}/storage" \
  --runroot "${CONDUCTOR_PODMAN_ROOT}/runroot" "${store_options[@]}" "$@"
