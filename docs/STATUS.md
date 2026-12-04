# Implementation and release status

EventCore includes the single-process Go broker, PostgreSQL metadata, disk-backed event streams and a same-origin operations console. The current portfolio branch starts at `8668f8555fdf381e7cf176ad5bfe672ca2dd43b7`. See [portfolio evidence](PORTFOLIO_EVIDENCE.md) for checks against specific revisions.

## Evidence

| Scenario | Evidence |
|---|---|
| Segments rotate and recover sequential offsets | Go storage restart test |
| Acknowledged append survives SIGKILL without graceful Close | Subprocess crash/recovery test |
| Concurrent producers preserve contiguous offsets | 20 producers, 1,000 events, race detector |
| Torn tail repaired; complete checksum corruption rejected | Storage corruption tests |
| Retention preserves offsets across restart | Storage retention test |
| Key routing and unkeyed balancing | Broker tests + SDK acceptance script |
| Group assignment, stale-generation/lease rejection, redelivery | Coordinator tests with two members and expiring leases |
| Failed metadata commit does not advance offsets | Coordinator failure-injection test |
| Partial commit → suffix redelivery → restart; stale tokens rejected | Coordinator recovery/fencing tests, scoped HTTP tests, SDK tests; Docker acceptance exercises partial commits |
| Authentication, CSRF, scopes and workspace isolation | HTTP API tests |
| Optional schema persists and blocks invalid data/external refs | Broker schema test |
| HTTP 500 → bounded retries → durable DLQ → source commit | Webhook integration test using injected HTTP transport |
| DLQ retry/discard, concurrent resolution, ambiguous prepare, restart recovery and retention pins | Disk/outbox fault tests, HTTP authorization/audit tests, PostgreSQL integration, webhook failure → DLQ → retry → successful delivery |
| Webhook history atomicity, legacy backfill, cursor paging, encrypted headers, terminal/retry policy and interrupted sends | PostgreSQL rollback/pagination tests, HTTP redaction/scoping tests, worker status/backoff/failure tests |
| Real append counters, lag/leases/retention loss, workspace metric isolation and durable webhook rollups | Broker/coordinator/API tests plus transactional PostgreSQL history tests |
| Encryption and SSRF address rules | Webhook security tests |
| SDK publication does not blindly retry ambiguous failures | JS/Python SDK tests |
| Bounded timestamp replay, unchanged source, scoped copying and partial-failure retry | Storage/API/SDK tests; Docker acceptance copies 10,001 retained events to archive |
| Concurrent duplicate publication, conflict detection, bounded index, retention and crash recovery | Disk broker race tests; SIGKILL receipt recovery; scoped API and SDK tests |
| Real PostgreSQL sessions, keys and committed offsets | Environment-gated test; executed by CI |
| Docker Compose → 10,000 SDK events → two members → rebalance → restart → replay | Dedicated GitHub Actions acceptance job |

CI runs PostgreSQL and Docker Compose acceptance separately from local tests that use real disk logs and injected dependencies. Refer to the run results for the revision being reviewed.

## Verified external run

[CI run 37240421722](https://github.com/The-Null-Catchers/EventCore/actions/runs/37240421722) passed all three jobs on 2026-10-04 UTC at commit `9058364`: backend race/vet tests against PostgreSQL, JS/Python SDK tests and dependency audit, and Docker Compose acceptance with 10,000 initial events plus restart/reset/replay of 10,001. The earlier service-health quoting failure was fixed before this passing run. Subsequent hardening commits must pass their own CI before these results can be attributed to their exact SHA.

The acceptance job uploads `broker-restart-evidence` after both phases pass. It contains the acceptance output, checkout and source SHAs, run details, and Docker versions. For a release, use the passing push run whose checkout SHA matches the tag and attach that run's evidence. It covers one broker and at-least-once delivery.

## Required before tagging v0.1.0

1. Confirm release checks and artifacts for the exact tag SHA, including an HTTPS webhook acceptance run outside the synthetic fixture.
2. Verify backup and restore in the intended deployment, review image digest pins and dependency scanning, and settle licensing and contributor attribution.
3. Review topic lifecycle and schema versioning, workspace/member administration, password reset and history lifetime quotas before broad self-service operation.
4. Review transport/API scope for the release. WebSocket consumers, full OpenAPI, persistent replay jobs, event import and async SDK parity remain future work.

## Operational boundaries

- One broker process, one metadata database, one writable data volume. No clustering, replication or failover.
- Bounded producer idempotency (4,096 receipts/topic, 24 hours, retained log lifetime); at-least-once group and webhook semantics; no exactly-once or transactional producer guarantee.
- SQL commits and file appends are distinct durable boundaries. Publication/HTTP/DLQ uncertainty can cause duplicates.
- Group assignments use sorted member IDs and partition `id % member_count`; joins/leaves/expiry advance the generation and invalidate in-flight leases. Membership is intentionally ephemeral across broker restart, committed offsets are durable.
- API request limits are in-process, reset at restart and do not coordinate multiple nodes. Batch requests count as one request; their length and total body size are bounded separately.
- Default leases are 30 seconds. Applications must finish/ack within that time or expect redelivery. There is no explicit lease extension endpoint yet.
- Topic quotas exist; group count and PostgreSQL attempt/session history still need lifetime quotas/cleanup. Metadata health failures stop startup/readiness and prevent commits.
- SSE is an observer cursor, not a consumer-group acknowledgement channel. Filters scan a bounded page; `next_offset` reflects scanned events, not just matched events.
