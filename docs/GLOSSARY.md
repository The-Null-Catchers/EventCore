# EventCore glossary

| Term | Definition |
| --- | --- |
| Broker | The single EventCore process that owns the event logs and runs the API, consumer coordinator and webhook worker. |
| Topic | A named workspace stream with a fixed partition count and optional retention and payload schema. |
| Partition | One independently ordered append-only log within a topic. |
| Event | A retained envelope with broker-assigned ID, partition, offset and timestamp, plus producer type, key, headers and JSON data. |
| Offset | A partition-local position. An event has its own offset. A committed offset identifies the next event to process. |
| High watermark | The partition's exclusive next append offset. Retention never moves it backward. |
| Consumer group | A named durable checkpoint per topic that assigns partitions to members and tracks their progress. |
| Consumer member | A consumer instance identified by a unique ID within its group. Its membership expires unless renewed. |
| Generation | The group's fencing epoch. Membership changes and broker recovery can advance it and invalidate previous delivery tokens. |
| Lease | A time-limited claim on one partition delivery by a member in a generation. |
| Acknowledgment | A successful publication receipt or, in consumer context, a fenced acknowledgment that commits the full delivered partition batch. |
| Processed-prefix commit | A fenced commit through the last contiguous processed event. The submitted value is that event's offset plus one. The uncommitted suffix can be redelivered. |
| Redelivery | A later delivery of an event whose prior delivery did not commit its offset. |
| Idempotency key | A producer-supplied workspace-and-topic key that returns the original receipt for identical content while the bounded receipt remains available. |
| Segment | A file holding a contiguous run of checksummed partition records. Retention removes sealed segments from the oldest end. |
| Retention | Age and size policies that remove eligible sealed segments independently of consumer progress. |
| Replay | A bounded scan of retained offsets, or an explicit copy from that scan into another topic. Copying assigns new event identities and preserves source provenance. |
| Dead Letter Queue (DLQ) | A reserved `<topic>.DLQ` stream containing failed webhook envelopes and original event context. Resolution records are durable metadata. |
| Transactional outbox | Persisted intent or state written before a side effect so recovery can reconcile progress. EventCore uses prepared PostgreSQL decisions for DLQ retry appends. |
| Webhook signature | An HMAC-SHA256 digest over the timestamp, a period and the exact raw request body, represented as `v1=<hex>`. |
| At-least-once delivery | An uncommitted event can be delivered again after errors, leases, or restarts. Retention can remove unprocessed events, and external effects may repeat. |
| Workspace | The authorization and namespace boundary for topics, groups, API keys and metadata. The filesystem and process are shared. |
| API scope | An API key grant for a topic operation, workspace-wide administration, or workspace metrics reads. |
