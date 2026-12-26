#!/bin/sh
# Smoke check of the main compose: build it, start it with dummy settings and
# verify that everything is up and the health endpoints answer.
#
# It runs as a separate compose project with its own volumes and removes them
# afterwards. compose.yaml fixes the container names and ports, so it cannot run
# next to a working installation: Docker then refuses to start it.
set -eu
cd "$(dirname "$0")"

BACKUP_HOST_DIR="$(mktemp -d)"
export BACKUP_HOST_DIR

compose() {
    docker compose -p realclimate-smoke --env-file smoke.env \
        -f compose.yaml -f compose.smoke.yaml "$@"
}

cleanup() {
    status=$?
    if [ "$status" -ne 0 ]; then
        compose ps -a || true
        compose logs --no-color --tail 40 || true
    fi
    compose down --volumes --remove-orphans || true
    rm -rf "$BACKUP_HOST_DIR" 2> /dev/null || true
    exit "$status"
}
trap cleanup EXIT

# Retry a command for up to about three minutes.
retry() {
    attempts=0
    until "$@"; do
        attempts=$((attempts + 1))
        if [ "$attempts" -ge 90 ]; then
            echo "Gave up waiting for: $*" >&2
            return 1
        fi
        sleep 2
    done
}

# Every monitored service sends heartbeats, as the dashboard sees them.
all_services_alive() {
    curl -fsS http://localhost:8090/api/monitoring 2> /dev/null | python3 -c '
import json, sys
report = json.load(sys.stdin)
states = {s["service"]: s["state"] for s in report["services"]}
print("Heartbeats:", states)
sys.exit(not (states and set(states.values()) == {"ok"}))
'
}

# Running without restarts (and healthy where a health check exists), or, for
# the one-shot containers, finished successfully.
check_containers() {
    failed=0
    for service in $(compose config --services); do
        container="$(compose ps -a -q "$service")"
        if [ -z "$container" ]; then
            echo "$service: no container" >&2
            failed=1
            continue
        fi
        state="$(docker inspect --format \
            '{{.State.Status}} {{.State.ExitCode}} {{.RestartCount}} {{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}}' \
            "$container")"
        echo "$service: $state"
        case "$service" in
            kafka_certs | kafka_init) expected="exited 0 0 -" ;;
            kafka | postgres | redis) expected="running 0 0 healthy" ;;
            *) expected="running 0 0 -" ;;
        esac
        if [ "$state" != "$expected" ]; then
            echo "$service: expected '$expected'" >&2
            failed=1
        fi
    done
    return "$failed"
}

compose up --detach --build
retry curl -fsS http://localhost:8090/api/health
echo
retry curl -fsS http://localhost:8080/actuator/health
echo
retry all_services_alive
# A crash loop needs a moment to show up in the restart counters.
sleep 15
check_containers
all_services_alive
echo "Smoke check passed."
