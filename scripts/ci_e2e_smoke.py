"""End-to-end RetailFlow smoke test for isolated CI deployments."""

import json
import os
import time
import urllib.request
import uuid

from pymongo import MongoClient

from integration.queue import bucket_for


WAREHOUSE_ID = "wh-north"
PRODUCT_ID = "p01"
QUANTITY = 1

UPSTREAM_URL = "http://127.0.0.1:8001"

TIMEOUT_SECONDS = 90


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


def submit_order(payload):

    request = urllib.request.Request(
        f"{UPSTREAM_URL}/api/orders",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-Service-Token": os.environ["UPSTREAM_API_TOKEN"],
        },
        method="POST",
    )

    with urllib.request.urlopen(
        request,
        timeout=15,
    ) as response:

        require(
            response.status == 202,
            f"Unexpected HTTP status: {response.status}",
        )

        return json.loads(response.read())


def wait_for(
    collection,
    query,
    description,
    deadline,
    field=None,
    expected_value=None,
):

    last_document = None

    while time.monotonic() < deadline:

        last_document = collection.find_one(
            query,
            {"_id": 0},
        )

        if last_document is not None:

            if last_document.get("status") == "DEAD":
                raise RuntimeError(
                    f"{description}: message entered DEAD state"
                )

            if field is None:
                print(f"PASS: {description}")
                return last_document

            if last_document.get(field) == expected_value:
                print(f"PASS: {description}")
                return last_document

        time.sleep(1)

    last_status = (
        last_document.get(field)
        if last_document is not None and field
        else None
    )

    raise RuntimeError(
        f"Timeout waiting for {description}; "
        f"last observed value: {last_status}"
    )


def main():

    # Prevent accidental execution without explicit CI opt-in.
    require(
        os.getenv("RETAILFLOW_CI_E2E") == "1",
        "End-to-end smoke test must be explicitly enabled",
    )

    started = time.monotonic()

    external_order_id = (
        f"CI-SMOKE-{uuid.uuid4().hex}"
    )

    payload = {
        "external_order_id": external_order_id,
        "order": {
            "customer": "RetailFlow CI Smoke Test",
            "warehouse_id": WAREHOUSE_ID,
            "channel": "Online",
            "items": [
                {
                    "product_id": PRODUCT_ID,
                    "quantity": QUANTITY,
                }
            ],
        },
    }

    with MongoClient(
        os.environ["MONGODB_URI"],
        serverSelectionTimeoutMS=5000,
    ) as client:

        upstream = client["retailflow_upstream"]
        core = client["retailflow_core"]
        downstream = client["retailflow_downstream"]

        # --------------------------------------
        # 1. Verify available inventory
        # --------------------------------------

        inventory = core.inventory.find_one({
            "warehouse_id": WAREHOUSE_ID,
            "product_id": PRODUCT_ID,
        })

        require(
            inventory is not None,
            "Seeded inventory not found",
        )

        available = (
            inventory["on_hand"]
            - inventory.get("reserved", 0)
        )

        require(
            available >= QUANTITY,
            "Insufficient inventory for smoke test",
        )

        print("PASS: Required inventory is available")

        # --------------------------------------
        # 2. Submit a new upstream order
        # --------------------------------------

        result = submit_order(payload)

        require(
            result.get("duplicate") is False,
            "New order unexpectedly marked duplicate",
        )

        event_id = result["event_id"]
        correlation_id = result["correlation_id"]

        print("PASS: Upstream API accepted the order")
        print("External order ID:", external_order_id)
        print("Source event ID:", event_id)
        print("Correlation ID:", correlation_id)

        # --------------------------------------
        # 3. Verify request idempotency
        # --------------------------------------

        duplicate = submit_order(payload)

        require(
            duplicate.get("duplicate") is True,
            "Repeated request was not identified as duplicate",
        )

        require(
            duplicate["event_id"] == event_id,
            "Duplicate request generated a different event ID",
        )

        require(
            duplicate["correlation_id"] == correlation_id,
            "Duplicate request changed correlation ID",
        )

        print("PASS: Duplicate request handled correctly")

        deadline = time.monotonic() + TIMEOUT_SECONDS

        # --------------------------------------
        # 4. Verify upstream publishing
        # --------------------------------------

        source_event = wait_for(
            upstream.message_queue,
            {
                "id": event_id,
                "kind": "KAFKA_SOURCE",
            },
            "Upstream event published to Kafka",
            deadline,
            field="status",
            expected_value="SENT",
        )

        expected_bucket = bucket_for(
            source_event["aggregate_id"]
        )

        require(
            source_event.get("queue_bucket") == expected_bucket,
            "Invalid queue bucket assignment",
        )

        require(
            source_event.get("last_error") is None,
            "Upstream event contains a publishing error",
        )

        require(
            source_event["correlation_id"] == correlation_id,
            "Upstream correlation ID mismatch",
        )

        print("PASS: Queue bucket verified")
        print("Queue bucket:", expected_bucket)
        print("Publisher lane:", expected_bucket % 3)

        # --------------------------------------
        # 5. Verify core Kafka processing
        # --------------------------------------

        inbox = wait_for(
            core.inbox,
            {"event_id": event_id},
            "Core consumer applied Kafka event",
            deadline,
            field="status",
            expected_value="APPLIED",
        )

        require(
            inbox["correlation_id"] == correlation_id,
            "Core inbox correlation ID mismatch",
        )

        print("Kafka partition:", inbox["partition_id"])
        print("Kafka offset:", inbox["kafka_offset"])

        # --------------------------------------
        # 6. Verify external order mapping
        # --------------------------------------

        mapping = wait_for(
            core.external_orders,
            {"correlation_id": correlation_id},
            "Core external order mapping created",
            deadline,
        )

        order_id = mapping["order_id"]

        require(
            mapping["external_order_id"] == external_order_id,
            "External order mapping mismatch",
        )

        # --------------------------------------
        # 7. Verify core business order
        # --------------------------------------

        order = wait_for(
            core.orders,
            {"id": order_id},
            "Core business order confirmed",
            deadline,
            field="status",
            expected_value="CONFIRMED",
        )

        require(
            order["warehouse_id"] == WAREHOUSE_ID,
            "Core warehouse mismatch",
        )

        # --------------------------------------
        # 8. Verify HTTP delivery
        # --------------------------------------

        delivery = wait_for(
            core.message_queue,
            {
                "kind": "HTTP_DOWNSTREAM",
                "correlation_id": correlation_id,
                "aggregate_id": order_id,
            },
            "Downstream HTTP delivery completed",
            deadline,
            field="status",
            expected_value="SENT",
        )

        # --------------------------------------
        # 9. Verify downstream receipt
        # --------------------------------------

        receipt = wait_for(
            downstream.delivery_receipts,
            {"event_id": delivery["id"]},
            "Downstream delivery receipt applied",
            deadline,
            field="outcome",
            expected_value="APPLIED",
        )

        require(
            receipt["correlation_id"] == correlation_id,
            "Downstream receipt correlation ID mismatch",
        )

        # --------------------------------------
        # 10. Verify downstream order snapshot
        # --------------------------------------

        received_order = wait_for(
            downstream.received_orders,
            {"order_id": order_id},
            "Downstream order confirmed",
            deadline,
            field="status",
            expected_value="CONFIRMED",
        )

        snapshot = received_order["payload"]

        require(
            received_order["correlation_id"] == correlation_id,
            "Downstream order correlation ID mismatch",
        )

        require(
            received_order["external_order_id"] == external_order_id,
            "Downstream external order ID mismatch",
        )

        require(
            snapshot["total_minor"] == order["total_minor"],
            "Order total differs between services",
        )

        require(
            received_order["version"] == order["version"],
            "Order version differs between services",
        )

        require(
            len(snapshot["items"]) == 1
            and snapshot["items"][0]["product_id"] == PRODUCT_ID
            and snapshot["items"][0]["quantity"] == QUANTITY,
            "Downstream order item mismatch",
        )

        print("PASS: Downstream payload consistency verified")

        # --------------------------------------
        # 11. Verify duplicate protection
        # --------------------------------------

        checks = [
            (
                upstream.purchase_orders,
                {"external_order_id": external_order_id},
                "Upstream purchase orders",
            ),
            (
                upstream.message_queue,
                {
                    "kind": "KAFKA_SOURCE",
                    "correlation_id": correlation_id,
                },
                "Upstream Kafka events",
            ),
            (
                core.external_orders,
                {"correlation_id": correlation_id},
                "Core order mappings",
            ),
            (
                core.orders,
                {"id": order_id},
                "Core business orders",
            ),
            (
                downstream.received_orders,
                {"order_id": order_id},
                "Downstream received orders",
            ),
        ]

        for collection, query, description in checks:

            count = collection.count_documents(query)

            require(
                count == 1,
                f"{description}: expected 1, found {count}",
            )

            print(f"PASS: {description} count = 1")

        elapsed = time.monotonic() - started

        print("\n======================================")
        print("RETAILFLOW END-TO-END SMOKE TEST PASSED")
        print("======================================")
        print("Order ID:", order_id)
        print("Correlation ID:", correlation_id)
        print(f"Elapsed seconds: {elapsed:.2f}")


if __name__ == "__main__":
    main()