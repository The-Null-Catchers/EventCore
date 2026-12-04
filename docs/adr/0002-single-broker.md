# 0002. One broker process per data set

Date: 2026-12-04

Status: Accepted

## Context

The storage engine owns local segment files, and the coordinator owns live consumer memberships and leases in memory.

## Decision and rationale

Place the API, broker, coordinator and webhook worker in one authoritative process. Use filesystem locking and a PostgreSQL advisory lock to guard startup against accidental duplicate writers.

## Alternatives considered

Active-active brokers would require a separate replicated storage and ownership protocol. A primary/standby deployment would require recovery and fencing across hosts as well as a clear failover policy.

## Consequences and risks

A broker restart interrupts service, invalidates leases and restores committed offsets. Durability depends on the host, disk and database. Plan backup and restart around a single gateway.

## Related references

[Storage](../STORAGE.md), [status](../STATUS.md)
