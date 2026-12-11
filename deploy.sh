#!/usr/bin/env bash
# ONE command updates BoilerMind on the VM: pull the newest code (this script included), back up,
# rebuild, recreate the container, show the result. Uses docker compose (stack visible in Portainer).
#
#   ~/pythons/dockers/Time_and_Sun_Boiler/deploy.sh              # update the branch checked out now
#   ~/pythons/dockers/Time_and_Sun_Boiler/deploy.sh <branch>     # switch to <branch> first
#
# Env overrides: NAME=boilermind  PORT=8080  TZ_NAME=Asia/Jerusalem  BACKUP_DIR=~/boiler-backups  KEEP=10
set -euo pipefail

SELF="$(readlink -f "$0")"
cd "$(dirname "$SELF")"
NAME="${NAME:-boilermind}"
PORT="${PORT:-8080}"
TZ_NAME="${TZ_NAME:-Asia/Jerusalem}"
BACKUP_DIR="${BACKUP_DIR:-$HOME/boiler-backups}"
KEEP="${KEEP:-10}"
STAMP="$(date +%F_%H%M%S)"

if [ -z "${DEPLOY_REEXEC:-}" ]; then            # step 1: get the newest code, then re-run the (maybe new) script
    echo "🟡 Updating the code"
    git fetch origin
    [ -n "${1:-}" ] && git checkout "$1"
    git pull --ff-only origin "$(git rev-parse --abbrev-ref HEAD)"
    echo "🟢 Now on $(git rev-parse --abbrev-ref HEAD) @ $(git rev-parse --short HEAD)"
    DEPLOY_REEXEC=1 exec "$SELF" "$@"
fi

[ -f boiler.env ] || { echo "🔴 boiler.env not found here (secrets file). Run from the app folder." >&2; exit 1; }
[ -d data ] || { echo "🔴 data/ not found here. Run from the app folder." >&2; exit 1; }

echo "🟡 1/3  Backing up data/ and boiler.env"
mkdir -p "$BACKUP_DIR"
BACKUP="$BACKUP_DIR/boiler-$STAMP.tgz"
# the container runs as root, so files it wrote in data/ can be root-owned. Then back up from inside a
# throw-away container (no sudo needed, works from the update service too); plain sudo is the last resort.
if ! ( umask 077; tar czf "$BACKUP" data boiler.env ) 2>/dev/null; then
    rm -f "$BACKUP"
    echo "🟡 Some files in data/ are owned by root (written by the container): backing up through Docker"
    if docker image inspect "$NAME" >/dev/null 2>&1 && docker run --rm --entrypoint sh -v "$PWD:/w" -w /w "$NAME" \
           -c "umask 077 && tar czf .backup.tmp data boiler.env && chown $(id -u):$(id -g) .backup.tmp" 2>/dev/null; then
        mv .backup.tmp "$BACKUP"
    else
        rm -f .backup.tmp
        sudo tar czf "$BACKUP" data boiler.env
        sudo chown "$(id -u):$(id -g)" "$BACKUP" && chmod 600 "$BACKUP"
    fi
fi
echo "🟢 Backup: $BACKUP ($(du -h "$BACKUP" | cut -f1))"

echo "🟡 2-3/3  Rebuilding and recreating via compose (data/ is mounted, nothing is lost)"
export BUILD_BRANCH="$(git rev-parse --abbrev-ref HEAD)" BUILD_COMMIT="$(git rev-parse --short HEAD)"
export PORT TZ_NAME
# remove a container not created by compose (one-time migration from plain docker run)
if [ -n "$(docker ps -aq -f name="^${NAME}$")" ] && \
   [ -z "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$NAME" 2>/dev/null)" ]; then
    docker rm -f "$NAME" >/dev/null
fi
docker compose up -d --build
sleep 6

ls -1t "$BACKUP_DIR"/boiler-*.tgz 2>/dev/null | tail -n +$((KEEP + 1)) | xargs -r rm -f

if [ "$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null)" = "true" ]; then
    echo "🟢 Running. Last log lines:"; docker logs --tail 15 "$NAME"
    echo "   Dashboard: http://$(hostname -I | awk '{print $1}'):$PORT  (Ctrl+F5 in the browser)"
else
    echo "🔴 The container is NOT running. Logs:"; docker logs --tail 40 "$NAME" 2>&1 || true
    echo "   Your backup is safe: $BACKUP"; exit 1
fi
