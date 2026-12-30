#!/usr/bin/env bash
# Check the migrations directory against the rules sqlx enforces at startup.
#
# sqlx keys applied migrations by version number and stores a checksum of
# each file. Conductor refuses to start (VersionMismatch / VersionMissing)
# when a database has applied a version whose file now differs or is gone.
# The repository cannot see a live database, but every commit on the base
# branch is released, so the base branch stands in for "may be applied":
#
#   1. no two files share a version number;
#   2. a file that is new relative to the base has a version above every
#      version on the base (a lower number would be skipped or collide on
#      databases that already moved past it);
#   3. a file on the base is not edited (its checksum is recorded);
#   4. a file on the base is not removed, unless the base itself holds that
#      version twice (removing or renumbering one copy is the repair).
#
# Usage: scripts/check-migrations.sh [BASE_REF]   (default: origin/main)
# With no usable base ref only rule 1 is checked.
set -euo pipefail

base_ref="${1:-origin/main}"
dir="migrations"
status=0

version_of() {
    local name="${1##*/}"
    local prefix="${name%%_*}"
    if [[ ! "$prefix" =~ ^[0-9]+$ ]]; then
        echo "::error file=$1::migration name must start with a number: $name" >&2
        return 1
    fi
    echo "$((10#$prefix))"
}

declare -A head_versions=()
while IFS= read -r file; do
    v="$(version_of "$file")" || { status=1; continue; }
    if [[ -n "${head_versions[$v]:-}" ]]; then
        echo "::error file=$file::migration version $v is used by both ${head_versions[$v]} and $file" >&2
        status=1
    fi
    head_versions[$v]="$file"
done < <(find "$dir" -maxdepth 1 -type f -name '*.sql' | LC_ALL=C sort)

if ! git rev-parse -q --verify "${base_ref}^{commit}" >/dev/null; then
    echo "check-migrations: base ref ${base_ref} not available; only checked uniqueness" >&2
    exit "$status"
fi

declare -A base_files=()
declare -A base_count=()
base_max=0
while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    v="$(version_of "$file")" || continue
    base_files["$file"]="$v"
    base_count[$v]=$(( ${base_count[$v]:-0} + 1 ))
    if (( v > base_max )); then
        base_max="$v"
    fi
done < <(git ls-tree --name-only "${base_ref}" -- "$dir/" | grep -E '\.sql$' || true)

for file in "${!base_files[@]}"; do
    v="${base_files[$file]}"
    if [[ ! -f "$file" ]]; then
        if (( ${base_count[$v]} > 1 )); then
            continue
        fi
        echo "::error file=$file::released migration $file was removed; databases that applied version $v will refuse to start" >&2
        status=1
        continue
    fi
    if ! git diff --quiet "${base_ref}" -- "$file"; then
        echo "::error file=$file::released migration $file was edited; its recorded checksum will no longer match" >&2
        status=1
    fi
done

while IFS= read -r file; do
    if [[ -n "${base_files[$file]:-}" ]]; then
        continue
    fi
    v="$(version_of "$file")" || continue
    if (( v <= base_max )); then
        echo "::error file=$file::new migration $file has version $v, not above the base's highest version $base_max" >&2
        status=1
    fi
done < <(find "$dir" -maxdepth 1 -type f -name '*.sql' | LC_ALL=C sort)

exit "$status"
