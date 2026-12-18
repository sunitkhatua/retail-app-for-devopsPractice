"""Kafka inbox, deduplication, transactional processing and downstream outbox."""
import uuid
from datetime import datetime, timezone
from pydantic import ValidationError
from app.domain import DomainError, create_order, event, order_detail
from app.security import timestamp
from integration.contracts import OrderCreated,OrderSnapshot
from integration.queue import enqueue


def queue_snapshot(tx,order_id):
    order=order_detail(tx,order_id)
    ext=tx.one("external_orders",{"order_id":order_id})
    event_id=uuid.uuid4()
    correlation=uuid.UUID(ext["correlation_id"]) if ext else uuid.uuid5(uuid.NAMESPACE_URL,"retailflow:"+order_id)
    snapshot=OrderSnapshot(event_id=event_id,correlation_id=correlation,occurred_at=datetime.now(timezone.utc),
        order_id=order_id,order_no=order["order_no"],external_order_id=ext["external_order_id"] if ext else None,
        status=order["status"],version=order["version"],customer=order["customer"],
        warehouse_id=order["warehouse_id"],total_minor=order["total_minor"],items=order["items"])
    enqueue(tx,"HTTP_DOWNSTREAM",order_id,str(correlation),snapshot.model_dump(mode="json"),str(event_id))
    return str(event_id)


def ingest(db,topic,partition,offset,raw):
    """Database commit precedes offset commit in the Kafka consumer."""
    raw=bytes(raw or b"")
    decoded=raw[:262144].decode("utf-8",errors="replace")
    receipt_id=str(uuid.uuid4())
    order_event=None
    reason=None
    try:
        if len(raw)>262144:
            raise ValueError("payload exceeds 256 KiB")
        order_event=OrderCreated.model_validate_json(raw)
    except (ValidationError,ValueError):
        reason="Invalid or unsupported event schema"

    event_id=str(order_event.event_id) if order_event else None
    correlation=str(order_event.correlation_id) if order_event else str(uuid.uuid4())

    def process(tx, rejection=None):
        event_key=event_id
        failure=rejection or reason
        position=dict(topic=topic,partition_id=partition,kafka_offset=offset)
        existing=tx.one("inbox",position)
        if existing:
            return {"outcome":"DUPLICATE_OFFSET","order_id":existing["order_id"],"correlation_id":existing["correlation_id"]}
        prior=tx.one("inbox",{"event_id":event_key}) if event_key else None
        if prior:
            try:
                same=OrderCreated.model_validate_json(prior["raw_payload"])==order_event
            except ValidationError:
                same=False
            if same:
                return {"outcome":"DUPLICATE_EVENT","order_id":prior["order_id"],"correlation_id":prior["correlation_id"]}
            failure="Event ID reused for a different payload"
            event_key=None
        order_id=None
        if not failure:
            key=dict(source=order_event.source,external_order_id=order_event.external_order_id)
            if tx.one("external_orders",key):
                raise DomainError("External order ID already processed with another event")
            order_id=create_order(tx,order_event.order,None)
            tx.insert("external_orders",dict(**key,order_id=order_id,correlation_id=correlation))
            queue_snapshot(tx,order_id)
            event(tx,None,"KAFKA_INGESTED",f"Applied upstream order {order_event.external_order_id}",order_id)
        tx.insert("inbox",dict(**position,receipt_id=receipt_id,event_id=event_key,correlation_id=correlation,
            raw_payload=decoded,status="REJECTED" if failure else "APPLIED",error=failure,
            order_id=order_id,received_at=timestamp()))
        if failure:
            enqueue(tx,"KAFKA_DLQ",receipt_id,correlation,{"schema_version":1,"event_type":"retail.ingestion.rejected",
                      "receipt_id":receipt_id,"correlation_id":correlation,"event_id":event_key,
                      "topic":topic,"partition":partition,"offset":offset,"reason":failure,"raw_payload":decoded})
            return {"outcome":"REJECTED","reason":failure,"correlation_id":correlation}
        return {"outcome":"APPLIED","order_id":order_id,"correlation_id":correlation}
    try:
        return db.run(process)
    except DomainError as exc:
        # The entire business transaction was aborted. Persist the rejection in
        # a fresh transaction, rechecking deduplication before writing the DLQ.
        return db.run(lambda tx: process(tx, str(exc)))
