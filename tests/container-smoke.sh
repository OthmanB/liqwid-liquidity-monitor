#!/usr/bin/env bash
set -euo pipefail

if (( $# != 0 )); then
  printf 'Usage: bash tests/container-smoke.sh\n' >&2
  exit 2
fi
umask 077
image=liqwid-liquidity-monitor:smoke
runtime="$(mktemp -d)"
compose=(docker compose -p "liqwid-smoke-$$" -f compose.yaml -f "$runtime/compose.smoke.yaml")
ntfy=("${compose[@]}" -f compose.ntfy.yaml)
export MONITOR_RUNTIME_DIR="$runtime" MONITOR_UID="$(id -u)" MONITOR_GID="$(id -g)"
unset DOCKER_DEFAULT_PLATFORM
cleanup() {
  local status=$?
  timeout 30 "${compose[@]}" down --remove-orphans || status=1
  rm -rf -- "$runtime"
  exit "$status"
}
trap cleanup EXIT
cat > "$runtime/compose.smoke.yaml" <<YAML
services:
  monitor:
    image: $image
    build: .
    pull_policy: never
    extra_hosts: ["v2.api.liqwid.finance=127.0.0.1"]
YAML
mkdir "$runtime/state" "$runtime/fixture-state"
cp config/monitor.example.yaml "$runtime/monitor.yaml"

timeout 300 "${compose[@]}" build monitor
case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) printf 'Unexpected runner architecture\n' >&2; exit 1 ;;
esac
[[ "$(timeout 20 docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image")" == "linux/$arch" ]]

monitor() {
  timeout 20 docker run --rm --network none --user "$MONITOR_UID:$MONITOR_GID" \
    --mount "type=bind,source=$runtime/monitor.yaml,target=/monitor.yaml,readonly" \
    --mount "type=bind,source=$runtime/fixture-state,target=/state,readonly" \
    "$image" "$@"
}

monitor --help
status=0
result="$(monitor health --config /monitor.yaml --state-dir /state)" || status=$?
if [[ "$status" != 1 ]]; then
  printf 'Expected health exit 1 without a heartbeat; got %s: %s\n' "$status" "$result" >&2
  exit 1
fi
jq -e '.healthy == false and .issues == ["heartbeat_missing"]' <<<"$result"

now="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
jq -n --arg now "$now" '{
  market_id: "USDC", api: "valid", delivery: "disabled",
  last_valid_at: $now, source_updated_at: $now, heartbeat_at: $now,
  api_failure_since: null, last_confirmed_source_at: $now, next_api_attempt_at: $now,
  market_status: "no known market-level block", reason: null, delivery_reason: null
}' > "$runtime/fixture-state/health.json"
monitor health --config /monitor.yaml --state-dir /state |
  jq -e '.healthy == true and .market_id == "USDC" and .delivery == "disabled"'

timeout 60 "${compose[@]}" up -d --no-build
port="${MONITOR_METRICS_PORT:-9809}"
[[ "$(timeout 20 "${compose[@]}" port monitor 9809)" == "127.0.0.1:$port" ]]
body=''
ready=false
for _ in {1..20}; do
  if body="$(timeout 3 curl -fsS "http://127.0.0.1:$port/metrics")" &&
     grep -q 'liqwid_monitor_build_info{version=' <<<"$body" &&
     grep -q 'liqwid_monitor_scrape_server_up{market="USDC"} 1' <<<"$body" &&
     grep -q 'liqwid_monitor_api_status{market="USDC",api="invalid"} 1' <<<"$body" &&
     grep -q 'liqwid_monitor_api_polls_total{market="USDC",result="invalid"} [1-9]' <<<"$body" &&
     [[ -f "$runtime/state/health.json" ]]; then
    ready=true
    break
  fi
  sleep 1
done
if ! "$ready"; then
  printf 'Metrics never reported an invalid upstream poll; last body:\n%s\n' "$body" >&2
  timeout 20 "${compose[@]}" logs monitor >&2 || true
  exit 1
fi
grep -E 'liqwid_monitor_(build_info|scrape_server_up|api_status|api_polls_total)' <<<"$body"
jq -e '.market_id == "USDC" and .delivery == "disabled"' "$runtime/state/health.json"
[[ ! -e "$runtime/ntfy.token" ]]
printf 'Observe-only Compose passed without a token file\n'

status=0
error="$(timeout 30 "${ntfy[@]}" run --rm --no-deps --entrypoint python monitor -c 'pass' 2>&1)" || status=$?
if (( status == 0 || status >= 124 )) || [[ "$error" != *ntfy.token* || -e "$runtime/ntfy.token" ]]; then
  printf 'Expected missing ntfy.token bind failure; got exit %s:\n%s\n' "$status" "$error" >&2
  exit 1
fi
printf 'Missing ntfy token bind rejected\n'
printf '%s\n' 'synthetic-token-for-offline-tests' > "$runtime/ntfy.token"
chmod 0600 "$runtime/ntfy.token"
timeout 30 "${ntfy[@]}" run --rm --no-deps --entrypoint python monitor -c \
  'from liqwid_liquidity_monitor.notifications import load_token; assert load_token() == "synthetic-token-for-offline-tests"'
printf 'Synthetic ntfy token bind loaded offline\n'
