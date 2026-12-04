# 0001. Segmented disk log with PostgreSQL metadata

Date: 2026-12-04

Status: Accepted

## Context

Partition ordering, recovery and retention need a stable append sequence. Sessions, scopes, consumer checkpoints and delivery metadata need transactional updates and workspace constraints.

## Decision and rationale

Append framed CRC32 records to partition segment files. Synchronize the append before returning a receipt. Store durable group state, security and webhook metadata in PostgreSQL. Persist topic configuration alongside its partitions.

## Alternatives considered

A PostgreSQL event table would couple append traffic and retention to the metadata database. A single file per partition would complicate prefix retention. Keeping all metadata in the local log would require custom transactional indexes and credential handling.

## Consequences and risks

The system has two durability boundaries. Take consistent backups while the broker is quiesced. Recovery rejects complete corrupt records. Reads can scan within a segment, and PostgreSQL outage can prevent checkpointing.

## Related references

[Storage format](../STORAGE.md), [case study](../CASE_STUDY.md)
