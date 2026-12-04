# EventCore developer guide

Use the URL printed by your local deployment and an environment-issued API key. Create `orders`, `orders.archive`, and an earliest-start `billing` group in the console. For these examples the key needs read, produce and consume on `orders` and produce on `orders.archive`. Use a fresh demo topic or a unique run/member ID for repeated experiments. Configure the final URL directly because the clients reject redirects.

## Python

Use `PYTHONPATH=packages/sdk-python` or install the SDK into an isolated Python environment.

```python
import os
from eventcore import EventCore, EventCoreError

client = EventCore(os.environ["EVENTCORE_URL"], os.environ["EVENTCORE_API_KEY"])
event = client.publish("orders", "order.created", {"order_id": "demo-010"})
payload = {"order_id": "demo-011"}
first = client.publish("orders", "order.created", payload, idempotency_key="demo-011")
same = client.publish("orders", "order.created", payload, idempotency_key="demo-011")
assert same["id"] == first["id"] and same["deduplicated"]

member = "python-worker"
group = "billing"
epoch = client.join("orders", group, member)["epoch"]
try:
    for delivery in client.pull("orders", group, member, epoch, limit=10):
        first = delivery.events[0]
        # Persist this event's application effect using first["id"] as the sink key.
        print(first["id"], first["data"])
        delivery.commit(first["offset"] + 1)
    # The next pull returns the uncommitted suffix with fresh tokens.
    for delivery in client.pull("orders", group, member, epoch, limit=10):
        print("Remaining offsets", [event["offset"] for event in delivery.events])
        delivery.nack()  # The example leaves these events uncommitted.
except EventCoreError as error:
    if error.status == 409:
        # Abandon old delivery tokens. A later iteration must rejoin before pulling.
        print("Generation or lease changed. Rejoin to read the durable checkpoint.")
    else:
        raise
finally:
    client.request("POST", client.group_path("orders", group) + "/leave", {"member": member})
```

## TypeScript SDK

Run `npm ci --prefix packages/sdk-js && npm run build --prefix packages/sdk-js`. Save the snippet as a module at the repository root. It can also be used in a TypeScript project that imports the SDK declarations.

```js
import {EventCore, EventCoreError} from "./packages/sdk-js/dist/index.js";

const baseUrl = process.env.EVENTCORE_URL;
const apiKey = process.env.EVENTCORE_API_KEY;
if (!baseUrl || !apiKey) throw new Error("Set EVENTCORE_URL and EVENTCORE_API_KEY");
const client = new EventCore({baseUrl, apiKey});
await client.publish("orders", {type: "order.created", data: {order_id: "demo-020"}});
const input = {type: "order.created", data: {order_id: "demo-021"}, idempotency_key: "demo-021"};
const original = await client.publish("orders", input);
const duplicate = await client.publish("orders", input);
if (duplicate.id !== original.id || !duplicate.deduplicated) throw new Error("Receipt mismatch");

const member = "js-worker";
const epoch = (await client.join("orders", "billing", member)).epoch;
try {
  for (const delivery of await client.pull("orders", "billing", member, epoch, 10)) {
    const [event] = delivery.events;
    // Persist the application effect with event.id as the deduplication key.
    console.log(event.id, event.data);
    await delivery.commit(event.offset + 1);
  }
  for (const delivery of await client.pull("orders", "billing", member, epoch, 10)) {
    console.log("Remaining offsets", delivery.events.map((event) => event.offset));
    await delivery.nack();
  }
} catch (error) {
  if (!(error instanceof EventCoreError) || error.status !== 409) throw error;
  console.error("Discard the old lease. Rejoin and read the durable checkpoint.");
} finally {
  await client.request("POST", client.groupPath("orders", "billing") + "/leave", {member});
}
```

A publish 409 means changed content conflicts with an existing idempotency key. Compare the intended content to the original, and use a new key only for a deliberately new event. A consumer 409 means the generation or delivery lease cannot settle the offset. Read the checkpoint after rejoining. If a mutation loses its response, check broker state and decide explicitly before repeating it. Partial completion of non-atomic batches and replay pages is possible.

## Replay and export a retained range

Get the oldest retained offset from `GET /v1/topics/orders`. Scan a bounded partition page and keep the returned `end_offset` for the whole replay. A filtered page may return zero events and still advance its cursor.

```python
partition, offset = 0, 0  # Replace zero with the oldest offset if retention advanced.
try:
    page = client.scan("orders", partition, offset, limit=50)
    while True:
        copied = client.replay("orders", "orders.archive", "demo-copy-python",
                               partition, offset, page["end_offset"], limit=50)
        if copied["done"]:
            break
        offset = copied["next_offset"]
except EventCoreError as error:
    if error.status == 416:
        print("Choose new retained bounds. Do not silently skip an expired range.")
    else:
        raise
```

```js
let offset = 0; // Replace zero with the oldest retained offset if needed.
try {
  const firstPage = await client.scan("orders", {partition: 0, offset, limit: 50});
  for (;;) {
    const page = await client.replay("orders", {
      partition: 0, offset, end_offset: firstPage.end_offset, limit: 50,
      target: "orders.archive", replay_id: "demo-copy-js",
    });
    if (page.done) break;
    offset = page.next_offset;
  }
} catch (error) {
  if (!(error instanceof EventCoreError) || error.status !== 416) throw error;
  console.error("The cursor fell outside retained bounds. Inspect the partition before restarting.");
}
```

The export route returns raw JSONL and cursor headers. The following shell command exports a single bounded page. Continue with `X-EventCore-Next-Offset` and the original `X-EventCore-End-Offset` until `X-EventCore-Done` is true. The Python demo script also exports through the raw HTTP endpoint.

```bash
curl --fail --silent --show-error --dump-header export.headers \
  --header "Authorization: Bearer $EVENTCORE_API_KEY" \
  "$EVENTCORE_URL/v1/topics/orders/export?partition=0&offset=0&limit=50" \
  --output orders.jsonl
```

## Receive a signed webhook

Use an HTTPS endpoint, enforce a receiver-side body limit, read the raw bytes once, and verify signature and freshness before parsing JSON. After verification, deduplicate using the event ID before writing downstream effects. The same signed event can arrive again.

```python
import hmac
import time

def verify(secret: str, timestamp: str, signature: str, raw: bytes) -> bool:
    if not timestamp or not timestamp.isascii() or not timestamp.isdecimal():
        return False
    if len(timestamp) > 12 or abs(time.time() - int(timestamp)) > 300:
        return False
    expected = "v1=" + hmac.new(secret.encode(), timestamp.encode() + b"." + raw, "sha256").hexdigest()
    return signature.isascii() and hmac.compare_digest(signature, expected)
```

```js
import {createHmac, timingSafeEqual} from "node:crypto";

function verify(secret, timestamp, signature, raw) {
  if (!/^\d{1,12}$/.test(timestamp) || Math.abs(Date.now() / 1000 - Number(timestamp)) > 300) return false;
  if (!/^v1=[a-f0-9]{64}$/.test(signature)) return false;
  const expected = "v1=" + createHmac("sha256", secret).update(timestamp + ".").update(raw).digest("hex");
  return timingSafeEqual(Buffer.from(signature), Buffer.from(expected));
}
```

Bind `timestamp` and `signature` to `X-EventCore-Timestamp` and `X-EventCore-Signature`. Return HTTP 2xx after durable processing. See the full [delivery policy](API.md#webhook-delivery-policy-and-history).
