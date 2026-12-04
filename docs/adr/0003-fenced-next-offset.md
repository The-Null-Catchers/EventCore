# 0003. At-least-once delivery with fenced next-offset commits

Date: 2026-12-04

Status: Accepted

## Context

Consumers can fail after processing only part of a fetched partition batch. Membership changes can leave an earlier consumer holding a stale delivery.

## Decision and rationale

Assign partitions deterministically to sorted member IDs. Fence settlements with a generation and a partition lease token. Commit the exclusive next offset in PostgreSQL only after processing a contiguous prefix. Release the lease on success so a subsequent pull can return the uncommitted suffix.

## Alternatives considered

Committing individual event IDs would require sparse state and gap management. Committing when issuing a pull would lose work on consumer interruption. Exactly-once external side effects would require coordination with each sink.

## Consequences and risks

Applications must handle duplicate side effects. Retention can overtake the committed offset and requires a conscious reset. Startup advances generations and reloads durable checkpoints.

## Related references

[Consumption API](../API.md#consume-and-commit), [glossary](../GLOSSARY.md)
