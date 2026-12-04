# EventCore portfolio evidence

Base revision `8668f8555fdf381e7cf176ad5bfe672ca2dd43b7`. The feature branch is `portfolio/eventcore-completion`. CI artifacts include the checkout and source SHAs. For pull requests, the checkout may be GitHub's merge-test commit.

## Verification

The starting SHA passed the existing backend, SDK and acceptance jobs. [Baseline CI](https://github.com/The-Null-Catchers/EventCore/actions/runs/47330665922)

| Check | Result |
| --- | --- |
| Go format, vet and full race suite with PostgreSQL | Passed on CI at `4da959da77bb7cf001e69c0d051f8b7cc29bd0da`. [Backend workflow](https://github.com/The-Null-Catchers/EventCore/actions/runs/47337165378/job/145055384501) |
| TypeScript SDK and Python SDK, including redirect refusal, mutation behavior, idempotency and prefix commit | Passed on CI at the same revision. [SDK workflow](https://github.com/The-Null-Catchers/EventCore/actions/runs/47337165378/job/145055384204) |
| Default image, Compose readiness, 10,000-event restart and replay scenario | Passed on CI at the same revision. [Broker acceptance workflow](https://github.com/The-Null-Catchers/EventCore/actions/runs/47337165378/job/145055384495) |
| Browser module type checks, syntax checks, unit tests and production Go build | Passed on CI at the same revision. |
| Synthetic Compose before phase | Passed on CI at the same revision. Ten orders, partial commit and stale acknowledgment, signed fixture failure with retry and DLQ, archive replay and JSONL export. The browser stage initially hit an unsupported FFmpeg build on Ubuntu 26.04. The browser job now uses Ubuntu 24.04. [Initial console workflow](https://github.com/The-Null-Catchers/EventCore/actions/runs/47337165378/job/145055384716) |

Local Go 1.25 verification used the pinned dependency tags and commit from GitHub through an external modfile. The normal and demo builds, vet and the race suite with the loopback SSE test omitted passed. The full local SSE and SDK redirect tests require loopback sockets, which the local sandbox denied. The GitHub backend and SDK jobs ran those checks with sockets available.

## Controlled benchmark

Local source corresponds to `550cb4a9ec24de6fe5972e92242101e06fc73e33` (same source tree as GitHub `4da959da77bb7cf001e69c0d051f8b7cc29bd0da`). Go 1.25.0, Intel Core i5-1035G1, 8 logical CPUs, Linux btrfs. The harness runs publication and consumption directly on the broker and coordinator, and replay through the in-process HTTP handler. Group metadata uses the test store and does not include PostgreSQL commit latency.

Two topics, one partition per topic, one serial producer, 1,024 bytes of JSON data per record, 100 warmup appends, 1,000 timed writes, and ten 100-event consume and replay pages. This is one controlled workload on one machine. Page percentiles are coarse with ten samples.

| Operation | Events/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| Durable publish | 9,475.61 | 85.54 µs | 130.04 µs | 535.57 µs |
| Pull and acknowledge per batch | 4,044.41 | 21.46 ms | 38.87 ms | 38.87 ms |
| Copy one replay page | 1,965.73 | 46.90 ms | 83.38 ms | 83.38 ms |

Source segment growth was 1,195,984 bytes. The slow group accumulated a lag of 1,000 and drained to zero. A second pull did not return a leased partition. The pressure probe raised the admission reserve above available capacity. It got one expected rejection and left partition bounds unchanged. The timed workload had zero unexpected errors.

Run again with:

```bash
EVENTCORE_BENCHMARK=1 go test -count=1 -v -run '^TestPortfolioWorkload$' ./internal/api
```

## Capture environment and limits

Screenshots come from genuine Chromium views of a local Compose instance in the synthetic `portfolio-demo` workspace. The browser captures after sign-in. The test writes PNGs to `docs/images/portfolio/` and a WebM walkthrough to `.portfolio-demo/walkthrough.webm`. Use the CI artifact for the exact captured revision.

The tagged fixture signs and records webhook requests inside the delivery path and returns a deterministic 500 after signature verification. Use a real HTTPS endpoint in the intended deployment to validate DNS, TLS and outbound connectivity. The benchmark covers broker mechanics and fsync on the measured host. It does not measure tenant capacity, network delays, external durability, or failover.

[Demo instructions](PORTFOLIO_DEMO.md) · [Release blockers](STATUS.md)
