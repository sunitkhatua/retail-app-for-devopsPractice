"""Upstream service: capture partner orders and write a transactional Kafka outbox."""
import hashlib
import os
import uuid
from datetime import datetime, timezone
from fastapi import Depends, HTTPException, Query
from app.domain import DomainError
from app.security import timestamp
from integration.contracts import OrderCreated, UpstreamOrder, canonical
from integration.queue import enqueue, list_queue, replay, summary
from integration.service_http import auth_dependency, service_app
from integration.settings import service_db


def capture(tx,data,source):
    request_hash=hashlib.sha256(canonical(data.model_dump(mode="json")).encode()).hexdigest()
    existing=tx.one("purchase_orders",{"external_order_id":data.external_order_id})
    if existing:
        if existing["request_hash"]!=request_hash:
            raise DomainError("External ID already used for a different order")
        return {"event_id":existing["event_id"],"external_order_id":data.external_order_id,
                "correlation_id":existing["correlation_id"],"duplicate":True}
    event=OrderCreated(event_id=uuid.uuid4(),correlation_id=uuid.uuid4(),occurred_at=datetime.now(timezone.utc),
                       source=source,external_order_id=data.external_order_id,order=data.order)
    body=event.model_dump(mode="json")
    tx.insert("purchase_orders",dict(external_order_id=data.external_order_id,request_hash=request_hash,
        event_id=str(event.event_id),correlation_id=str(event.correlation_id),payload=body,created_at=timestamp()))
    enqueue(tx,"KAFKA_SOURCE",data.external_order_id,str(event.correlation_id),body,str(event.event_id))
    return {"event_id":str(event.event_id),"external_order_id":data.external_order_id,
            "correlation_id":str(event.correlation_id),"duplicate":False}


def with_queue(tx,row):
    queue=tx.one("message_queue",{"id":row["event_id"]})
    return dict(row,publish_status=queue["status"],attempts=queue["attempts"],last_error=queue["last_error"])


def create_app(db=None,token=None):
    db=db or service_db("upstream")
    token=os.getenv("UPSTREAM_API_TOKEN") if token is None else token
    app=service_app("RetailFlow Upstream",db,"purchase_orders")
    auth=auth_dependency(token)
    source=os.getenv("UPSTREAM_SOURCE_NAME","upstream-store")

    @app.post("/api/orders",status_code=202,dependencies=[Depends(auth)])
    def submit(data: UpstreamOrder):
        return db.run(lambda tx: capture(tx,data,source))

    @app.get("/api/orders",dependencies=[Depends(auth)])
    def list_orders(limit:int=Query(default=100,ge=1,le=200)):
        with db.transaction() as tx:
            rows=tx.find("purchase_orders",fields=["external_order_id","event_id","correlation_id","created_at"],
                         sort=[("created_at",-1)],limit=limit)
            return [with_queue(tx,row) for row in rows]

    @app.get("/api/orders/{external_id}",dependencies=[Depends(auth)])
    def details(external_id:str):
        with db.transaction() as tx:
            row=tx.one("purchase_orders",{"external_order_id":external_id})
            if not row:
                raise HTTPException(404,"Order not found")
            row.pop("request_hash",None)
            return with_queue(tx,row)

    @app.get("/api/outbox",dependencies=[Depends(auth)])
    def outbox():
        with db.transaction() as tx:
            return {"summary":summary(tx),"items":list_queue(tx)}

    @app.post("/api/outbox/{event_id}/replay",dependencies=[Depends(auth)])
    def retry(event_id:str):
        if not replay(db,event_id):
            raise HTTPException(409,"Only DEAD messages can be replayed")
        return {"status":"PENDING"}

    return app


app=create_app()
