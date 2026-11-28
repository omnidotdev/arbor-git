#!/bin/sh
# Enable reflogs (core.logAllRefUpdates=always) on every existing bare
# repository under the arbor-git storage path, so a bad ref update stays
# recoverable. Repositories created by arbor-git now get this at creation;
# this covers the ones made before that.
#
# Dry run by default: it only reports what it would change. Take a backup of
# the volume first, then pass --apply to write the setting. Only the one
# config key is touched; no ref, object or history is modified.
#
# Run inside the arbor-git container, for example:
#   kubectl exec -i -n fractal-arbor deploy/arbor-git -- sh -s < scripts/enable-reflogs.sh
#   kubectl exec -i -n fractal-arbor deploy/arbor-git -- sh -s -- --apply < scripts/enable-reflogs.sh

set -eu

apply=false
for arg in "$@"; do
  case "$arg" in
    --apply) apply=true ;;
    *)
      echo "usage: enable-reflogs.sh [--apply]" >&2
      exit 2
      ;;
  esac
done

root="${STORAGE_PATH:-/var/lib/arbor-git}"
if [ ! -d "$root" ]; then
  echo "storage path $root not found" >&2
  exit 1
fi

if $apply; then
  echo "APPLY: setting core.logAllRefUpdates=always under $root"
else
  echo "DRY RUN (pass --apply to write): repositories under $root"
fi

total=0
pending=0
for repo in "$root"/*/*.git; do
  [ -f "$repo/HEAD" ] || continue
  total=$((total + 1))
  current=$(git --git-dir "$repo" config --get core.logAllRefUpdates || true)
  if [ "$current" = "always" ]; then
    echo "ok       ${repo#"$root"/}"
    continue
  fi
  pending=$((pending + 1))
  if $apply; then
    git --git-dir "$repo" config core.logAllRefUpdates always
    echo "enabled  ${repo#"$root"/} (was: ${current:-unset})"
  else
    echo "would set ${repo#"$root"/} (now: ${current:-unset})"
  fi
done

if $apply; then
  echo "done: $pending of $total repositories updated"
else
  echo "dry run: $pending of $total repositories would be updated"
fi
