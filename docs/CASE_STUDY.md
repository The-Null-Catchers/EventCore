# EventCore case study

An event-driven service needs to publish changes once and let each downstream system advance at its own pace. EventCore gives a self-hosted team a durable ordered log, inspectable consumer checkpoints and a path for recovering failed deliveries. The portfolio follows a synthetic order workflow through publishing, partial consumption, webhook failure, archive replay and restart.

## Write and recover a partition

A keyed publication hashes the key with FNV-1a and maps it to a fixed partition. Unkeyed writes use a process-local round-robin counter. Under the partition mutex, the broker assigns the next offset and writes a length-prefixed, checksummed record. The receipt follows fsync. On restart recovery rebuilds segment bounds and the bounded producer receipt index from the log. It repairs an incomplete active tail and refuses complete checksum corruption. Partition append failures fence uncertain writes until recovery.

PostgreSQL keeps group progress and operations metadata. A generic SQL event table would move append traffic, payload retention and queries into the same failure and resource domain as authentication and checkpoints. A replicated broker would require a different ownership and storage protocol. EventCore's process and data volumes form one failure domain.

## Consume with a checkpoint

The coordinator sorts live member IDs and assigns a partition using its number modulo the number of members. Each partition pull holds a lease tied to a generation and token. When a member leaves or expires, the next generation fences the earlier owner. Consumer checkpoints represent the next offset. If a batch contains offsets 0–4 and the consumer finishes 0 and 1, it commits 2. The uncommitted suffix begins at 2, even if the earlier process had started processing it.

Retention can advance the oldest retained offset independently of a checkpoint. Lag includes offsets that are now unavailable. The console displays unavailable records and permits a confirmed reset only when the broker accepts the inactive group and retained bounds.

## Recover delivery and replay retained events

A webhook attempt writes intent before performing the signed HTTPS request. Retry schedules, errors and outcomes persist. Unknown results matter because a receiver may have applied a side effect before an interruption. Terminal failures produce a retained envelope in the DLQ. An administrator can inspect the original event and recorded attempts, discard the DLQ item logically, or republish through a recoverable prepared decision.

The Event Explorer pins an exclusive snapshot end and advances by scanned offsets, including pages with zero filter matches. JSONL export preserves original identities. Replay to another topic gives each copy a fresh identity and source provenance. The prepared DLQ outbox and replay receipt limits address different failure boundaries. External handlers still need application-level idempotency.

## Operate within a workspace

Cookie mutations require CSRF. Server authorization evaluates the principal's role or scoped key in its workspace. The console uses the same broker origin, renders event data as text and keeps issued secrets in the current view only. Webhook delivery enforces HTTPS, public DNS/IP checks and redirect refusal in the default build.

The operations console samples process and durable counters through the workspace metrics endpoint. Publish counters, uptime and memberships reset with the process. Offsets, recorded delivery outcomes and retained logs survive restart when both stores remain available. The filesystem is node-wide, and a consistently captured disk/database backup is the recovery unit.

[Architecture decisions](adr/README.md) · [Reproduce the demo](PORTFOLIO_DEMO.md) · [Evidence](PORTFOLIO_EVIDENCE.md)
