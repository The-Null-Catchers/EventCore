"""Run the synthetic portfolio against the isolated Compose demo, before and after restart."""
import hashlib
import http.cookiejar
import json
import os
from pathlib import Path
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

from eventcore import EventCore, EventCoreError

BASE = os.getenv("EVENTCORE_URL", "http://127.0.0.1:8080").rstrip("/")
WORKSPACE = "portfolio-demo"
ARTIFACTS = Path(os.getenv("DEMO_ARTIFACTS", ".portfolio-demo"))
STATE = ARTIFACTS / "state.json"
GROUP = "/v1/topics/orders/groups/billing"


def bootstrap():
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def post(path, data, csrf=None):
        headers = {"Content-Type": "application/json"}
        if csrf:
            headers["X-CSRF-Token"] = csrf
        request = urllib.request.Request(BASE + path, json.dumps(data).encode(), headers)
        with opener.open(request, timeout=15) as response:
            return json.load(response)

    session = post("/v1/auth/login", {"workspace": WORKSPACE, "email": os.environ["BOOTSTRAP_EMAIL"],
                                     "password": os.environ["BOOTSTRAP_PASSWORD"]})
    issued = post("/v1/keys", {"name": "Portfolio demo", "scopes": ["admin"],
                               "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()},
                  session["csrf_token"])
    post("/v1/auth/logout", {}, session["csrf_token"])
    return EventCore(BASE, issued["token"]), issued["id"]


def fetch(client, path):
    headers = {"Authorization": "Bearer " + client.api_key}
    with urllib.request.urlopen(urllib.request.Request(BASE + path, headers=headers), timeout=10) as response:
        return response.read()


def event_ids(batch):
    return [event["id"] for event in batch.events]


def wait_for_delivery(client, subscription, event_id):
    ends = time.monotonic() + 40
    history = "/v1/webhooks/" + subscription + "/history?event_id=" + event_id
    while time.monotonic() < ends:
        seen = [row["attempt"] for row in client.request("GET", history)["entries"]]
        if any(item["status"] == "dlq" for item in seen):
            assert any(item["status"] == "retry" and item["http_status"] == 500 for item in seen)
            assert any(item["status"] == "failed" and item["http_status"] == 500 for item in seen)
            return
        time.sleep(0.5)
    raise AssertionError("fixture did not produce expected HTTP 500, retry and DLQ history")


def before(client):
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    for topic, partitions in [("orders", 2), ("orders.archive", 2), ("notifications", 1)]:
        client.request("POST", "/v1/topics", {"name": topic, "partitions": partitions,
                                             "description": "Synthetic portfolio fixture"})
    client.request("POST", "/v1/topics/orders/groups", {"name": "billing", "start": "earliest"})
    events = [client.publish("orders", "order.created", {"order_id": f"ORDER-{index:03}", "total_cents": index * 125},
                             headers={"source": "portfolio-demo"}, idempotency_key=f"order-{index:03}")
              for index in range(1, 11)]
    assert [(event["partition"], event["offset"]) for event in events] == [(n % 2, n // 2) for n in range(10)]
    bounds = client.request("GET", "/v1/topics/orders")["partitions"]
    assert [(p["oldest_offset"], p["next_offset"], p["events"]) for p in bounds] == [(0, 5, 5), (0, 5, 5)]
    print("PASS: login, topic and group creation, 10 orders across two partitions with offsets 0–4")
    epoch = client.join("orders", "billing", "billing-a")["epoch"]
    pulled = {item.batch["partition"]: item for item in client.pull("orders", "billing", "billing-a", epoch)}
    original = [event["id"] for event in events[::2]]
    assert event_ids(pulled[0]) == original
    pulled[0].commit(2)
    # The old member exits with partition 1 unacknowledged. A new member takes ownership.
    client.request("POST", GROUP + "/leave", {"member": "billing-a"})
    replacement = client.join("orders", "billing", "billing-b")["epoch"]
    batches = {item.batch["partition"]: item for item in client.pull("orders", "billing", "billing-b", replacement)}
    assert event_ids(batches[0]) == original[2:]
    assert event_ids(batches[1]) == event_ids(pulled[1])
    try:
        pulled[1].ack()
        raise AssertionError("stale delivery unexpectedly acknowledged")
    except EventCoreError as error:
        assert error.status == 409
    print("PASS: committed next offset 2, interrupted member, exact suffix redelivery, stale ack returned 409")

    client.request("POST", "/v1/webhooks", {"topic": "notifications",
        "url": "https://receiver.eventcore.invalid/orders", "secret": os.environ["DEMO_WEBHOOK_SECRET"],
        "max_attempts": 2, "delay_seconds": 1})
    subscriptions = client.request("GET", "/v1/webhooks")
    hook, = [subscription for subscription in subscriptions if subscription["topic"] == "notifications"]
    assert "secret" not in hook and "headers" not in hook
    failed = client.publish("notifications", "notification.queued", {"order_id": "ORDER-010"})
    wait_for_delivery(client, hook["id"], failed["id"])
    dead, = client.request("GET", "/v1/topics/notifications.DLQ/dead-letters?partition=0&offset=0")["entries"]
    assert dead["event"]["data"]["original_event"]["id"] == failed["id"]
    print("PASS: signature verified by synthetic receiver, HTTP 500 retried, failure retained in DLQ")

    # Use both partitions of a fixed snapshot, preserving each source ID on export.
    exported = bytearray()
    for partition in range(2):
        result = client.replay("orders", "orders.archive", "portfolio-archive", partition, 0, 5, limit=5)
        assert result["done"] and len(result["receipts"]) == 5
        exported.extend(fetch(client, f"/v1/topics/orders/export?partition={partition}&offset=0&end_offset=5&limit=5"))
    lines = [json.loads(line) for line in exported.splitlines()]
    assert {event["id"] for event in lines} == {event["id"] for event in events}
    (ARTIFACTS / "orders.jsonl").write_bytes(exported)
    metrics = fetch(client, "/metrics")
    assert b'webhook_delivery_total{outcome="failure"} 2' in metrics and b'events_published_total 22' in metrics
    (ARTIFACTS / "before.prom").write_bytes(metrics)
    STATE.write_text(json.dumps({"partition_zero": original, "digest": hashlib.sha256(exported).hexdigest()}))
    print("PASS: replayed 10 events, exported 10 genuine JSONL records and captured live metrics")


def after(client):
    state = json.loads(STATE.read_text())
    group = client.request("GET", GROUP)
    assert group["offsets"] == {"0": 2, "1": 0} and group["members"] == []
    page = client.scan("orders", 0, 0)
    assert [event["id"] for event in page["events"]] == state["partition_zero"]
    exported = b"".join(fetch(client, f"/v1/topics/orders/export?partition={p}&offset=0&end_offset=5&limit=5") for p in range(2))
    assert hashlib.sha256(exported).hexdigest() == state["digest"]
    epoch = client.join("orders", "billing", "billing-restart")["epoch"]
    batches = {item.batch["partition"]: item for item in client.pull("orders", "billing", "billing-restart", epoch)}
    assert event_ids(batches[0]) == state["partition_zero"][2:]
    client.request("POST", GROUP + "/leave", {"member": "billing-restart"})
    metrics = fetch(client, "/metrics")
    assert b"events_published_total 0\n" in metrics
    assert b'webhook_delivery_total{outcome="failure"} 2' in metrics
    (ARTIFACTS / "after.prom").write_bytes(metrics)
    print("PASS: restart preserved retained event IDs, JSONL digest, checkpoint and durable webhook outcomes")


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("before", "after"):
        raise SystemExit("Usage: portfolio_demo.py before|after")
    connection, key_id = bootstrap()
    try:
        {"before": before, "after": after}[sys.argv[1]](connection)
    finally:
        connection.request("DELETE", "/v1/keys/" + key_id)

