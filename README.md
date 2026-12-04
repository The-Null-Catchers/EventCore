# EventCore

EventCore is a self-hosted event streaming engine and operations console. Publish and inspect retained events, monitor consumer checkpoints, recover failed webhook deliveries, and replay data into another topic from one workspace.

The Go broker owns segmented disk logs. PostgreSQL stores authentication, committed offsets, delivery state and audit metadata. One process coordinates the broker and delivery worker.

[Run the portfolio demo](docs/PORTFOLIO_DEMO.md) · [Developer guide](docs/DEVELOPER_GUIDE.md) · [API reference](docs/API.md) · [Architecture case study](docs/CASE_STUDY.md) · [Verification evidence](docs/PORTFOLIO_EVIDENCE.md)

## Operations console

Open **http://127.0.0.1:8080/** after startup. Sign in with the bootstrap workspace, email and password. The Overview and Monitoring screens require workspace admin access. The sidebar follows the signed-in role and the API enforces every permission.

The console covers topic creation and partition bounds, bounded event inspection and JSONL export, replay, single and batch publishing, group offsets and leases, audited DLQ decisions, webhook history and API keys.

![EventCore Overview showing real broker health and workspace metrics in the synthetic portfolio demo](docs/images/portfolio/overview.png)

[All six screenshots and the walkthrough](docs/PORTFOLIO_EVIDENCE.md#capture-environment-and-limits)

## What works

- Topic creation, immutable partition counts and workspace-isolated namespaces.
- Keyed FNV-1a 64-bit partition assignment; unkeyed round-robin routing.
- Ordered per-partition offsets, length-prefixed CRC32 records, segment rotation and fsync-before-ack.
- Exclusive process lock on the data directory, restart recovery, repair of an incomplete active tail and refusal of complete-record corruption.
- Single and bounded, non-atomic batch publication; durable bounded producer idempotency; optional JSON Schema 2020-12 validation on event `data`. External schema references are prohibited.
- Fenced consumer groups, deterministic partition assignment, membership expiry, batch acknowledgments, explicit processed-prefix commits, nack/redelivery, visibility leases and durable next-offset commits.
- Safe group resets when no members are active; bounded timestamp/range replay cursors, copy to another topic with source provenance, and paginated JSONL export.
- Time/size retention of sealed segments and explicit HTTP 416 for offsets that have been removed.
- HTTPS webhooks with HMAC timestamp signatures, encrypted secrets/custom headers, persistent attempt state and transactional history, bounded exponential retry with Retry-After, terminal-error classification, delivery logs, pause/resume and durable DLQ routing.
- Bounded SSE streams using disk cursors and notification channels, with connection limits and slow-client write deadlines.
- PostgreSQL-backed bcrypt login, HttpOnly sessions, CSRF tokens, backend role checks, scoped expiring API keys, revocation and rate limits.
- Python SDK/CLI and typed TypeScript SDK; safe GET retries, explicit mutation failures and fenced batch acknowledgments.
- Disk-capacity admission checks, partition failure fencing and truthful readiness.
- Prometheus-format publication/consumption/disk/uptime metrics, structured logs, health/readiness endpoints, non-root containers and automated CI.

## Architecture

```mermaid
flowchart TD
  Console["Same-origin browser console"] --> API
  SDK["SDK / CLI"] --> API["Authenticated Go API"]
  API --> Broker["Single broker engine"]
  API --> PG["PostgreSQL metadata"]
  Broker --> Log["Segmented disk logs"]
  Broker --> Groups["Fenced consumer groups"]
  Groups --> PG
  Groups --> Pull["Pull consumers"]
  Groups --> Hooks["Webhook delivery"]
  Hooks --> DLQ["DLQ topic"]
  Log --> SSE["Bounded SSE cursors"]
```

The broker, coordinator and delivery worker share one process intentionally. There is one authoritative broker, no replication and no failover. Do not start a second API instance against the same database/data set. The disk lock protects processes sharing the same directory, and a PostgreSQL session advisory lock rejects a second process sharing metadata. These are single-process startup guards, not replicated cluster leadership.

## Run locally

Requirements: Docker Engine and Compose v2. Copy `.env.example` to `.env`. Generate independent credentials:

```bash
python - <<'PY'
import secrets, base64
print('POSTGRES_PASSWORD=' + secrets.token_hex(24))
print('BOOTSTRAP_PASSWORD=' + secrets.token_hex(24))
print('WEBHOOK_ENCRYPTION_KEY=' + base64.b64encode(secrets.token_bytes(32)).decode())
PY
```

Put the generated values in `.env`, set `COOKIE_SECURE=false` **only for local HTTP**, and run:

```bash
docker compose up --build -d --wait
curl --fail http://127.0.0.1:8080/ready
```

Production requires a TLS reverse proxy, `COOKIE_SECURE=true`, encrypted backups of **both** log and metadata volumes, and restricted access to the host. The default Compose binding is loopback. The bootstrap password creates an owner only when that email does not exist; changing it does not reset an existing password. Remove bootstrap credentials from the deployed environment after provisioning (adjust Compose accordingly). Keep the encryption key stable or existing webhook secrets will be unreadable.

Login with `POST /v1/auth/login` and the bootstrap email/password/workspace. Retain the session cookie and send `X-CSRF-Token` on cookie-authenticated mutations. Create an API key using `POST /v1/keys`. Its raw value is returned once. See [API reference](docs/API.md).

```bash
python -m pip install -e packages/sdk-python
export EVENTCORE_URL=http://localhost:8080
export EVENTCORE_API_KEY='your-created-key'
eventcore topics create orders --partitions 4
eventcore publish orders --type order.created --key customer_123 --idempotency-key checkout-123 --data '{"order_id":"123"}'
```

Use an admin key to create topics and groups; give application producers only `topic:orders:produce`, and consumers `topic:orders:consume`. `topic:orders:read` permits retained-range inspection and SSE. Dashboard browser credentials belong in cookies, never localStorage.

## Delivery guarantees

Durable acknowledgment means the append completed and `fsync` returned successfully on the configured filesystem. Actual power-loss durability depends on the filesystem, host and disk honoring synchronization. Publication failures after a write may be ambiguous; the SDKs never retry publication automatically. Supply `idempotency_key` to explicitly retry the same event safely while its receipt is retained: the broker returns the original receipt with `deduplicated:true` and rejects changed content with HTTP 409. Deduplication is scoped to workspace/topic and bounded to the newest 4,096 idempotent event receipts per topic, 24 hours, and the event’s retained lifetime. Receipts are reconstructed from the checksummed log after restart. After any boundary expires, a retry can append again. See [API details](docs/API.md).

Group offsets mean **the next event to process**. `next_offset=100` and `committed=70` gives `lag=30`. A batch ack commits all events in that partition batch, so applications must finish the entire batch first. For partial processing, call the delivery’s `commit(next_offset)` (Python) or `commit(nextOffset)` (JS). This saves only the processed prefix, releases the lease and redelivers the suffix with a new token on the next pull. A nack or expired visibility lease causes redelivery. Ownership changes invalidate outstanding tokens and generations; clients must rejoin on HTTP 409. Processed side effects may repeat during crashes or rebalances. Applications should use event IDs for sink deduplication.

Webhook attempts are persisted before the network operation. A successful HTTP delivery is recorded before acknowledging the source event; terminal failure is appended durably to `<topic>.DLQ` before acknowledging. A crash between external delivery/DLQ append and the metadata update can produce duplicates. **At-least-once; never exactly-once.** SSE is a cursor-based observation transport and does not commit consumer-group offsets. Resume with `Last-Event-ID`; retain your cursor outside EventCore.

Retention removes only complete sealed segments. The active segment stays, so byte limits are approximate, divided across partitions and may be exceeded by active segments. Lagging groups are not silently fast-forwarded; stop their members and reset explicitly if retention has removed their offset.

## Validation

```bash
go test -race ./...
go vet ./...
npm ci --prefix packages/sdk-js
npm test --prefix packages/sdk-js
PYTHONPATH=packages/sdk-python python -m unittest discover -s packages/sdk-python/tests -v
```

Set `TEST_DATABASE_URL` for real PostgreSQL tests; without it those tests **skip**, rather than replacing PostgreSQL with a mock. CI runs these tests with PostgreSQL and separately starts Docker Compose, publishes 10,000 events using the Python SDK, checks offsets/key ordering/lag/two-member assignment, stops a member, drains and commits, restarts the broker and replays 10,001 retained events. It also copies a timestamp-filtered snapshot to an archive topic and checks safe page retry within the bounded idempotency window. The HTTP-500/retry/DLQ integration test injects a failing HTTP transport; a real external webhook endpoint test remains a release requirement.

See the [developer guide](docs/DEVELOPER_GUIDE.md) for working Python and TypeScript publishing, consumption, partial commit, replay, export and signed webhook examples.

Read [storage format](docs/STORAGE.md), [acceptance coverage and release gaps](docs/STATUS.md), and [security and operational limits](docs/SECURITY.md). Benchmarks are reproducible with `go test -bench . -benchmem ./internal/storage`; report your own filesystem and fsync behavior. No Kafka-scale throughput claim is made.

## Scope and release status

EventCore is a single-node development build. Disk and PostgreSQL backups, HTTPS ingress, restricted host access and ready checks are part of operating it. Application effects can repeat under at-least-once delivery. Read the [operational boundaries and release checklist](docs/STATUS.md) and [ADRs](docs/adr/README.md).

## Portfolio roadmap

See the [repository-specific portfolio roadmap](PORTFOLIO_ROADMAP.md) for priorities, acceptance criteria, demo scope, and release evidence. This complements the existing implementation and status documentation.
