#!/usr/bin/env bash
# A disposable Postgres server for the database tests, run in the job's
# private Podman root.
#
#   image   print the pinned image reference
#   start   start the server, wait until it accepts connections, and export
#           CONDUCTOR_TEST_DATABASE_URL through GITHUB_ENV
#   stop    remove the server's container
#
# Run `scripts/ci-podman.sh --prepare --image "$(scripts/ci-postgres.sh image)"`
# first: start never pulls, so a missing image fails the job instead of
# reaching the registry or skipping the database tests.
set -euo pipefail

# postgres:16, pinned by its multi-architecture index digest (the index
# lists linux/amd64 and linux/arm64/v8 among others).
image="docker.io/library/postgres@sha256:8c56a5f8982cf54400049fdfa1887ac6c3894f9a3c2e1c96646a69a7b9751084"

case "${1:-}" in
  image)
    printf '%s\n' "$image"
    exit
    ;;
  start | stop) ;;
  *)
    echo "usage: $0 image|start|stop" >&2
    exit 2
    ;;
esac

runtime="${CONTAINER_RUNTIME:?Run scripts/ci-podman.sh --prepare first}"
root="${CONDUCTOR_PODMAN_ROOT:?Run scripts/ci-podman.sh --prepare first}"
name_file="$root/conductor-ci-pg"

if [[ "$1" == stop ]]; then
  [[ -f "$name_file" ]] || exit 0
  name="$(cat "$name_file")"
  "$runtime" rm --force --ignore -t 0 "$name" >/dev/null
  rm -f -- "$name_file"
  echo "removed ${name}"
  exit
fi

: "${GITHUB_ENV:?}" "${GITHUB_RUN_ID:?}" "${GITHUB_RUN_ATTEMPT:?}"
name="conductor-ci-pg-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
if ! "$runtime" image exists "$image"; then
  echo "::error::${image} is in none of the job's image stores; run scripts/ci-podman.sh --prepare --image first" >&2
  exit 1
fi
password="$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')"
if [[ ! "$password" =~ ^[0-9a-f]{48}$ ]]; then
  echo "::error::could not generate a database password" >&2
  exit 1
fi
echo "::add-mask::${password}"
printf '%s\n' "$name" >"$name_file"
# The password reaches the container through the environment, never argv.
# fsync is off: the server and its data are discarded with the job.
POSTGRES_PASSWORD="$password" "$runtime" run -d --pull=never --name "$name" \
  --network=slirp4netns -p 127.0.0.1::5432 \
  -e POSTGRES_PASSWORD -e POSTGRES_DB=conductor \
  "$image" -c fsync=off -c synchronous_commit=off -c full_page_writes=off >/dev/null

# The image's initialisation server listens on no TCP address, so this
# succeeds only once the final server is up.
until "$runtime" exec "$name" pg_isready -q -h 127.0.0.1 -p 5432 -U postgres -d conductor; do
  if [[ "$("$runtime" inspect -f '{{.State.Running}}' "$name")" != true ]]; then
    echo "::error::the Postgres container exited before accepting connections" >&2
    "$runtime" logs "$name" 2>&1 | tail -n 50 >&2
    exit 1
  fi
  sleep 1
done

mapping="$("$runtime" port "$name" 5432/tcp | head -n 1)"
port="${mapping##*:}"
if [[ "${mapping%:*}" != 127.0.0.1 || ! "$port" =~ ^[0-9]+$ ]]; then
  echo "::error::unexpected port mapping for Postgres: ${mapping}" >&2
  exit 1
fi
if ! (exec 3<>"/dev/tcp/127.0.0.1/${port}"); then
  echo "::error::Postgres is not reachable from the runner at 127.0.0.1:${port}" >&2
  exit 1
fi
printf 'CONDUCTOR_TEST_DATABASE_URL=postgres://postgres:%s@127.0.0.1:%s/conductor\n' \
  "$password" "$port" >>"$GITHUB_ENV"
"$runtime" exec "$name" postgres --version
echo "Postgres ${name} is ready on 127.0.0.1:${port}"
