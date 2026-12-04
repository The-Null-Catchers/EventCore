# 0004. Persist delivery outcomes and prepare recoverable DLQ writes

Date: 2026-12-04

Status: Accepted

## Context

External network requests and file appends cannot commit atomically with PostgreSQL. A crash can leave EventCore uncertain whether a receiver applied a side effect or a disk append completed.

## Decision and rationale

Persist webhook attempt intent before the request. Save each outcome and rollup in the same SQL transaction. After terminal failure write the DLQ envelope before acknowledging the source. For administrative retry, prepare an exact candidate and offset, append via the broker, and complete the saved decision from the receipt.

## Alternatives considered

Sending before recording intent would hide interruptions. Writing a retry and a final decision independently would allow an interrupted operator retry to append again without a durable recovery signal.

## Consequences and risks

Unknown outcomes remain visible and may lead to duplicate external effects. Pending administrative retries pin relevant records and are reconciled before serving. Recovery fails closed if disk and metadata disagree.

## Related references

[Storage recovery](../STORAGE.md#prepared-dlq-appends), [webhook policy](../API.md#webhook-delivery-policy-and-history)
