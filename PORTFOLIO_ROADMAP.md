# EventCore portfolio roadmap

EventCore focuses on an inspectable single-node broker. Partition records remain on disk and PostgreSQL stores metadata, offsets and delivery decisions.

## Implemented portfolio scope

- Embedded console for topics, records, producers, consumer groups, replay, webhook delivery, DLQ decisions, API keys and monitoring.
- Synthetic order demo with partial commit, suffix redelivery, failed signed delivery, archive copy, JSONL export and restart assertions.
- Browser tests and evidence capture, Go verification with PostgreSQL, SDK tests and bounded synthetic performance measurements.
- Central glossary, ADRs, case study, developer guide and operations documentation.

[Demo](docs/PORTFOLIO_DEMO.md) · [Verification evidence](docs/PORTFOLIO_EVIDENCE.md) · [Current implementation status](docs/STATUS.md)

## Release milestones

- Verify the exact candidate revision against the full CI workflow and retain the evidence bundle.
- Validate backup/restore and signed HTTPS delivery using the intended external network configuration.
- Resolve licensing and attribution, and record release-specific limits and operating requirements.
- Publish a tag or deploy only after project-owner authorization.

Topic deletion, schema lifecycle, user provisioning and asynchronous transport are follow-up projects. Multi-node placement and failover require a separate storage and coordination architecture.
