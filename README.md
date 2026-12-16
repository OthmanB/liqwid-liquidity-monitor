# Liqwid liquidity monitor

A read-only monitor for Liqwid markets. It reports fresh, validated **market-level withdrawal liquidity** from Liqwid's public API. This is not your wallet balance, the amount you can actually withdraw, or a guarantee. Positive alerts flag opportunities above thresholds you choose; they are not instructions to withdraw or warnings that liquidity is low.

An upstream error means liquidity is **unknown**, not zero. A delayed alert can arrive after the liquidity is gone. Check the observation timestamp and verify current conditions in the [official Liqwid app](https://app.liqwid.finance/) before acting.

The monitor does not connect to a wallet, use a browser extension, handle keys or seed phrases, sign, or submit transactions. Never paste a recovery phrase into any setup step. This is an independent community project, not affiliated with Liqwid.

## Start without notifications

Use a running Docker Engine with Docker Compose on Linux, or Docker Desktop on Intel or Apple Silicon macOS. GitHub Actions builds the AMD64 and ARM64 image and publishes it to GitHub Container Registry. No local build or registry login is needed. Run from this repository's root as a non-root user with Docker access:

```sh
umask 077
mkdir -p runtime/state
if [ ! -e runtime/monitor.yaml ]; then
  cp config/monitor.example.yaml runtime/monitor.yaml
fi
export MONITOR_UID="$(id -u)" MONITOR_GID="$(id -g)"
docker compose pull
docker compose run --rm --no-deps monitor probe --config /run/liqwid/monitor.yaml
docker compose up -d
```

`probe` checks the configured market and exits nonzero if the source cannot be validated. The default setup needs no token file. To update, use the Compose file from the new version, run `docker compose pull`, then `docker compose up -d`.

```sh
docker compose logs -f monitor
docker compose exec monitor python -m liqwid_liquidity_monitor health --config /run/liqwid/monitor.yaml --state-dir /var/lib/liqwid
curl -fsS http://127.0.0.1:9809/metrics
docker compose down
```

`health` exits nonzero when the recorded monitor state is unhealthy. The metrics endpoint and Compose healthcheck show that the exporter is reachable, not that the market data is fresh or that a phone received an alert. The host port is loopback-only. If `9809` is already in use, export a free `MONITOR_METRICS_PORT` before running Compose and use that port in the `curl` command. Keep the container-side metrics YAML fixed (`enabled: true`, `listen_address: 0.0.0.0`, `port: 9809`, `path: /metrics`).

State stays in `runtime/state` across restarts and `down`. Never reuse it for a different market or a changed alert threshold configuration; use a fresh state directory. Keep the host awake and Docker running for timely alerts. Set `MONITOR_UID` and `MONITOR_GID` again in new shells before running Compose commands.

## Optional private ntfy alerts

Reserve a **private HTTPS** topic, hosted or self-hosted, that denies anonymous reads **and** writes. Hosted private reservations can require a plan. Use a dedicated publisher credential and authenticated subscribers. See [ntfy configuration](https://docs.ntfy.sh/config/) and [ntfy publishing authentication](https://docs.ntfy.sh/publish/#authentication).

Test both access rules with no credentials. Replace the example origin and topic with your own; the origin has no topic path or trailing slash. The POST can deliver the harmless test text below if write access is misconfigured.

```sh
NTFY_ORIGIN='https://ntfy.example.invalid'
NTFY_TOPIC='your-topic-name'
curl -q -sS -o /dev/null -w '%{http_code}\n' "$NTFY_ORIGIN/$NTFY_TOPIC/json?poll=1"
curl -q -sS -o /dev/null -w '%{http_code}\n' --data 'Anonymous ACL check (not a liquidity alert)' "$NTFY_ORIGIN/$NTFY_TOPIC"
```

Proceed only if **each** returns `401` or `403`. In `runtime/monitor.yaml`, set `notifications.enabled: true`, `notifications.server` to that HTTPS origin, and `notifications.topic` to the same topic name. Keep the topic name local; don't commit the runtime YAML.

The `alerts` amounts are quoted decimals in whole token units (for example, `"300"`, not base units). Choose a `minimum_liquidity` for the first alert and a lower `rearm_liquidity`; liquidity falling below the rearm level lets the next qualifying opportunity alert again. During an opportunity, a `material_increase` over the last delivered amount or an escalation to `high_priority_liquidity` can trigger another alert. Leave `full_exit_target: null` unless you explicitly want a separate market-liquidity milestone. It does not measure what you can exit.

Enter the publisher token in Bash. Use the token file as the only credential source. Never put the token in YAML, shell arguments, Git, or screenshots.

```bash
(
  umask 077
  printf 'ntfy publisher token: ' >&2
  IFS= read -r -s ntfy_token || exit 1
  printf '\n' >&2
  printf '%s\n' "$ntfy_token" > runtime/ntfy.token && chmod 600 runtime/ntfy.token || exit 1
  unset ntfy_token
)
```

Run the explicit test, which does not represent a liquidity event:

```sh
docker compose -f compose.yaml -f compose.ntfy.yaml run --rm --no-deps monitor test-notification --config /run/liqwid/monitor.yaml
```

Provider acceptance is not receipt. Confirm the test on the subscriber device before relying on alerts. If the token is absent, unreadable, or empty, or the topic is not private, stop and fix the setup rather than bypassing the checks.

```sh
docker compose -f compose.yaml -f compose.ntfy.yaml up -d
docker compose -f compose.yaml -f compose.ntfy.yaml logs -f monitor
docker compose -f compose.yaml -f compose.ntfy.yaml exec monitor python -m liqwid_liquidity_monitor health --config /run/liqwid/monitor.yaml --state-dir /var/lib/liqwid
docker compose -f compose.yaml -f compose.ntfy.yaml down
```

Keep both `-f` flags on later lifecycle commands in alert mode.

## Other markets

| Example | Market | Host metrics port |
| --- | --- | --- |
| `config/monitor.example.yaml` | `USDC` (`wanUSDC`) | `9809` |
| `config/monitor.usdcx.example.yaml` | `USDCx` | `9810` |
| `config/monitor.usdm.example.yaml` | `USDM` | `9811` |
| `config/monitor.djed.example.yaml` | `DJED` | `9812` |

To run USDCx alongside the default USDC monitor, use a separate shell at the repository root:

```sh
umask 077
export MONITOR_UID="$(id -u)" MONITOR_GID="$(id -g)"
export MONITOR_RUNTIME_DIR=./runtime/usdcx MONITOR_METRICS_PORT=9810
mkdir -p "$MONITOR_RUNTIME_DIR/state"
if [ ! -e "$MONITOR_RUNTIME_DIR/monitor.yaml" ]; then
  cp config/monitor.usdcx.example.yaml "$MONITOR_RUNTIME_DIR/monitor.yaml"
fi
docker compose -p liqwid-usdcx pull
docker compose -p liqwid-usdcx run --rm --no-deps monitor probe --config /run/liqwid/monitor.yaml
docker compose -p liqwid-usdcx up -d
```

For USDM, use `./runtime/usdm`, host port `9811`, project `-p liqwid-usdm`, and `config/monitor.usdm.example.yaml` in the same steps.

For DJED, use `./runtime/djed`, host port `9812`, project `-p liqwid-djed`, and `config/monitor.djed.example.yaml`. Liqwid's API flagged DJED as delisting when this example was verified. Check its current status in the [official Liqwid app](https://app.liqwid.finance/market/DJED); a liquidity reading does not mean you can withdraw.

Keep the per-project environment and `-p` on every Compose command for that project, including `logs`, `exec`, and `down`. If you enable ntfy for an additional project, edit its own `monitor.yaml`, write `ntfy.token` in that project's runtime directory, and use both `-f` flags with its `-p` and environment. Never point two monitors at the same state directory.

## License

[MIT](LICENSE).
