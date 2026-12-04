# EventCore portfolio evidence

Base revision `8668f8555fdf381e7cf176ad5bfe672ca2dd43b7`. The feature branch is `portfolio/eventcore-completion`. CI artifacts include the checkout and source SHAs. For pull requests, the checkout may be GitHub's merge-test commit.

## Verification

The starting SHA passed the existing backend, SDK and acceptance jobs. [Baseline CI](https://github.com/The-Null-Catchers/EventCore/actions/runs/47330665922)

| Check | Result |
| --- | --- |
| Go format, vet and full race suite with PostgreSQL | Passed, including storage recovery, fencing, scoped inventories, audit attempt reads and webhook history. |
| SDKs | 10 TypeScript tests passed, 16 Python tests passed, and npm audit reported zero vulnerabilities. |
| Standard Compose acceptance | Started healthy, published 10,000 SDK events, rebalanced two members, restarted, restored offsets and copied 10,001 events. |
| Console | Type and syntax checks, four unit tests, Go production build and real browser E2E passed. Browser coverage includes login, JSONL download, confirmed DLQ discard, audit read-back, topic creation, publish and batch validation, key revocation, mobile layout and logout. |
| Synthetic Compose demo | Passed before and after restart. Ten orders, checkpoint 2, exact suffix redelivery, HTTP 409 for stale acknowledgment, two signed fixture failures and a retained DLQ record, 10 archive copies, matching JSONL digest and durable webhook metrics. |

The full capture run passed all four jobs for `67ce105ea9ce6fef1068e7cf615bdce60f59a231`. Logs and artifacts contain the actual commands and results. [GitHub CI run 61](https://github.com/The-Null-Catchers/EventCore/actions/runs/47339393321)

Local Go 1.25 verification used the pinned dependency tags and commit from GitHub through an external modfile. The normal and demo builds, vet and the race suite with the loopback SSE test omitted passed. The full local SSE and SDK redirect tests require loopback sockets, which the local sandbox denied. The GitHub backend and SDK jobs ran those checks with sockets available.

## Controlled benchmark

Local source corresponds to `40df364cc476d5a501a2ca21fe47d035c5414ebe` (same source tree as GitHub `67ce105ea9ce6fef1068e7cf615bdce60f59a231`). Go 1.25.0, Intel Core i5-1035G1, 8 logical CPUs, Linux btrfs with the benchmark temporary directory on the workspace filesystem. The harness runs publication and consumption directly on the broker and coordinator, and replay through the in-process HTTP handler. Group metadata uses the test store and does not include PostgreSQL commit latency.

Two topics, one partition per topic, one serial producer, 1,024 bytes of JSON data per record, 100 warmup appends, 1,000 timed writes, and ten 100-event consume and replay pages. This is one controlled workload on one machine. Page percentiles are coarse with ten samples.

| Operation | Events/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| Durable publish | 672.31 | 1.46 ms | 1.74 ms | 1.93 ms |
| Pull and acknowledge per batch | 7,005.30 | 13.27 ms | 24.59 ms | 24.59 ms |
| Copy one replay page | 558.36 | 178.99 ms | 200.84 ms | 200.84 ms |

Source segment growth was 1,195,988 bytes. The slow group accumulated a lag of 1,000 and drained to zero. A second pull did not return a leased partition. The pressure probe raised the admission reserve above available capacity. It got one expected rejection and left partition bounds unchanged. The timed workload had zero unexpected errors.

Run again with:

```bash
mkdir -p .portfolio-demo/benchmark-tmp
TMPDIR="$PWD/.portfolio-demo/benchmark-tmp" EVENTCORE_BENCHMARK=1 \
  go test -count=1 -v -run '^TestPortfolioWorkload$' ./internal/api
```

## Capture environment and limits

| Screen | Capture |
| --- | --- |
| Overview | [overview.png](images/portfolio/overview.png) |
| Topic management | [topics.png](images/portfolio/topics.png) |
| Event Explorer | [explorer.png](images/portfolio/explorer.png) |
| Consumer Groups | [groups.png](images/portfolio/groups.png) |
| Dead Letter Queue | [dlq.png](images/portfolio/dlq.png) |
| Monitoring | [monitoring.png](images/portfolio/monitoring.png) |

Screenshots come from genuine Chromium views of a local Compose instance in the synthetic `portfolio-demo` workspace. The browser captures after sign-in. The test writes PNGs to `docs/images/portfolio/` and a WebM walkthrough to `.portfolio-demo/walkthrough.webm`. The six stills were generated on 2026-12-04 by the passing run above and committed with their original PNG bytes. The approximately 66-second walkthrough is in the evidence archive alongside JSONL, Prometheus snapshots and benchmark logs. [Download the CI evidence archive](https://github.com/The-Null-Catchers/EventCore/actions/runs/47339393321/artifacts/15843192212)

The standard worker signs and records requests inside the delivery path and returns a deterministic 500 after signature verification. Use a real HTTPS endpoint in the intended deployment to validate DNS, TLS and outbound connectivity. The benchmark covers broker mechanics and fsync on the measured host. It does not measure tenant capacity, network delays, external durability, or failover.

[Demo instructions](PORTFOLIO_DEMO.md) · [Release blockers](STATUS.md)
