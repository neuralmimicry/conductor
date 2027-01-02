#!/usr/bin/env bash
# Starts a Conductor image with made-up settings and checks that a second
# program of the same user can read neither the environment nor the memory of
# any process in the container.
#
#   test-image-environment.sh <image>
#
# No network and no database are needed: Conductor hides itself before it
# connects, and waits for the database long enough for this look.
set -euo pipefail

image="${1:?usage: test-image-environment.sh <image>}"
runtime="${CONTAINER_RUNTIME:-podman}"
name="conductor-environment-$$"
planted="made-up-$$-value"

cleanup() { "$runtime" rm -f "$name" >/dev/null 2>&1 || true; }
trap cleanup EXIT

"$runtime" run -d --name "$name" --network=none \
  -e "CONDUCTOR_ADMIN_TOKEN=$planted" \
  -e "CONDUCTOR_DATABASE_URL=postgres://conductor:$planted@127.0.0.1:1/conductor" \
  "$image" >/dev/null

# The look, as the image's own user. It names every process that it can read.
look='
  seen=0; readable=""
  for folder in /proc/[0-9]*; do
    pid=${folder#/proc/}
    [ "$pid" = "$$" ] && continue
    [ "$(cut -d" " -f4 "$folder/stat" 2>/dev/null)" = "$$" ] && continue
    program=$(cat "$folder/comm" 2>/dev/null) || continue
    seen=$((seen + 1))
    if cat "$folder/environ" >/dev/null 2>&1; then readable="$readable environ:$program"; fi
    if (exec 3<"$folder/mem") 2>/dev/null; then readable="$readable mem:$program"; fi
  done
  echo "processes=$seen first=$(cat /proc/1/comm) user=$(id -u) readable=${readable# }"
'
result=""
for _ in $(seq 100); do
  result="$("$runtime" exec "$name" sh -c "$look")" || break
  [[ "$result" == *"first=conductor "* ]] && break
  sleep 0.1
done
echo "$result"
if [[ "$result" != *"first=conductor "* || "$result" != *"processes=1 "* ]]; then
  echo "expected exactly one process, conductor itself, as the first of the container" >&2
  "$runtime" logs "$name" 2>&1 | tail -5 >&2
  exit 2
fi
if [[ "$result" == *"user=0 "* ]]; then
  echo "the image runs as root, which may read everything" >&2
  exit 2
fi
if [[ "$result" != *"readable=" ]]; then
  echo "another program of the same user can read Conductor's environment or memory" >&2
  exit 1
fi
echo "no process of the container can be read by another program of the same user"
