# Architecture decision records

Record design choices that affect failure semantics, interface compatibility, or operations. For a changed decision, add a new record and link it from the superseded record. Preserve the prior reasoning.

| ADR | Decision | Status |
| --- | --- | --- |
| [0001](0001-segmented-event-log.md) | Segmented disk log with PostgreSQL metadata | Accepted |
| [0002](0002-single-broker.md) | One broker process per data set | Accepted |
| [0003](0003-fenced-next-offset.md) | At-least-once delivery with fenced next-offset commits | Accepted |
| [0004](0004-delivery-outcomes-and-outbox.md) | Persist delivery outcomes and prepare recoverable DLQ writes | Accepted |
| [0005](0005-same-origin-console.md) | Embed the console in the broker HTTP process | Accepted |
