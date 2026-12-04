# Reproduce the portfolio demo

Use a disposable Compose project. The fixture uses synthetic orders and a separate broker build that returns a deliberate HTTP 500 for one reserved `.invalid` URL after verifying the outbound signature. Every event, file append, lease, history transition, audit entry and metric comes from EventCore. The fixture avoids network dependencies and exercises the worker's retry policy. Use the default Compose file for the normal HTTPS transport.

## 1. Start from a clean checkout

Requirements are Docker Engine with Compose v2, Python 3.12 or later and port 8080 available on loopback. Stop other local processes using that port before starting the demo. From the repository root:

~~~bash
umask 077
python - <<'PY'
import base64, secrets
with open('.portfolio.env', 'x') as config:
    for name, value in {
        'POSTGRES_PASSWORD': secrets.token_hex(24),
        'BOOTSTRAP_EMAIL': 'portfolio@example.com',
        'BOOTSTRAP_PASSWORD': secrets.token_hex(24),
        'COOKIE_SECURE': 'false',
        'WEBHOOK_ENCRYPTION_KEY': base64.b64encode(secrets.token_bytes(32)).decode(),
        'DEMO_WEBHOOK_SECRET': secrets.token_hex(32),
    }.items():
        config.write(f'{name}={value}\n')
PY

export COMPOSE_PROJECT_NAME=eventcore-portfolio
dc() { docker compose --env-file .portfolio.env -f compose.yaml -f compose.portfolio.yaml "$@"; }
dc up --build -d --wait --wait-timeout 180
curl --fail http://127.0.0.1:8080/ready
set -a
source .portfolio.env
set +a
~~~

Open **http://127.0.0.1:8080/**. Sign in with the generated bootstrap password and the workspace **portfolio-demo**. Keep credentials out of screenshots, videos, and shared shell transcripts. The workspace name identifies the synthetic environment.

## 2. Seed and verify operations

~~~bash
PYTHONPATH=packages/sdk-python python scripts/portfolio_demo.py before
~~~

The script logs in through the session API, creates a time-limited API key, provisions the fixture, and revokes its key on exit. Run the before phase once per fresh demo project. Event content, partition placement, offsets and assertions are deterministic. The broker generates IDs and timestamps.

| Step | Observe |
| --- | --- |
| Create streams and group | **Topics** shows two partitions for `orders` and `orders.archive`, plus the one-partition `notifications` stream. **Consumer Groups** shows `billing` on `orders`. |
| Publish ten orders | **Event Explorer** shows five orders per partition. Their offsets start at zero and the exclusive watermark is five. Inspect the synthetic payload and source header. |
| Consume, commit a prefix and interrupt a member | The SDK pulls five events per partition. It commits next offset 2 on partition 0 and leaves partition 1 unchanged. The second member receives exactly the uncommitted suffix for partition 0 and all five original partition 1 events. The stale acknowledgment returns 409. |
| Fail a webhook | The signed synthetic notification receives HTTP 500 twice. **Webhooks** records sending, retry, terminal failure and DLQ routing. **Dead Letter Queue** exposes the original event, failure reason, attempts and resolution controls. |
| Replay and export | The runner copies both fixed partition snapshots to `orders.archive`. The copied envelopes have source provenance headers. The original ten records are in `.portfolio-demo/orders.jsonl`. The console can export an individual bounded page or replay a page with confirmation. |
| Review metrics | **Overview** shows node readiness and workspace inventory. **Monitoring** begins sampling when opened. A rate appears after at least two samples. `.portfolio-demo/before.prom` records the original scrape. |

An optional manual operator run can resolve the DLQ record. **Retry** appends a new event to the original topic and the unchanged fixture fails again. **Discard** marks the retained DLQ row resolved. If you retry, run that operation after the scripted restart assertions, which assume exactly two failed attempts.

## 3. Restart and check persistence

~~~bash
dc restart api
dc up -d --wait --wait-timeout 90
PYTHONPATH=packages/sdk-python python scripts/portfolio_demo.py after
~~~

The second phase checks the original event IDs and exported bytes, next offsets 2 and 0, the exact redelivered suffix, reset process-local append counters, and preserved durable webhook outcomes. It writes `.portfolio-demo/after.prom`.

## Capture and repeat

On a seeded fresh demo, run the browser workflow before the restart stage. It signs in before capturing, checks workspace views, downloads JSONL, confirms and audits a logical discard, and saves six PNGs.

~~~bash
npm install --prefix scripts/browser --no-save --no-package-lock --ignore-scripts playwright@1.51.1
./scripts/browser/node_modules/.bin/playwright install ffmpeg
RECORD_PORTFOLIO=1 node scripts/browser/portfolio.mjs
~~~

The browser workflow uses installed Google Chrome by default. The video starts after login and saves to `.portfolio-demo/walkthrough.webm`. CI bundles it with the screenshots, metrics and test output. PNGs go in `docs/images/portfolio/`.

To repeat with fresh volumes, stop this isolated project with `dc down -v` and start it again with `dc up --build -d --wait`. The volume removal discards the synthetic log and database state for this Compose project. Preserve any captured evidence before rerunning.
