"""Independent downstream service with durable delivery receipts and monotonic order projection."""
import hashlib
import os
from fastapi import Depends, Header, HTTPException, Query
from app.domain import DomainError
from app.security import timestamp
from integration.contracts import OrderSnapshot, canonical
from integration.service_http import auth_dependency, service_app
from integration.settings import service_db


def receive(tx,snapshot):
    body=snapshot.model_dump(mode="json")
    digest=hashlib.sha256(canonical(body).encode()).hexdigest()
    event_id=str(snapshot.event_id)
    now=timestamp()
    receipt=tx.one("delivery_receipts",{"event_id":event_id})
    if receipt:
        if receipt["payload_hash"]!=digest:
            raise DomainError("Idempotency key already used with a different payload")
        return {"event_id":event_id,"outcome":receipt["outcome"],"duplicate":True,"version":snapshot.version}
    key={"order_id":snapshot.order_id}
    existing=tx.one("received_orders",key)
    outcome="STALE"
    if not existing or existing["version"]<snapshot.version:
        tx.update("received_orders",key,{"$set":dict(**key,external_order_id=snapshot.external_order_id,
            order_no=snapshot.order_no,status=snapshot.status,version=snapshot.version,payload=body,
            correlation_id=str(snapshot.correlation_id),updated_at=now)},upsert=True)
        outcome="APPLIED"
    tx.insert("delivery_receipts",dict(event_id=event_id,payload_hash=digest,order_id=snapshot.order_id,
        correlation_id=str(snapshot.correlation_id),version=snapshot.version,outcome=outcome,received_at=now))
    return {"event_id":event_id,"outcome":outcome,"duplicate":False,"version":snapshot.version}


def create_app(db=None,token=None,failure=None):
    db=db or service_db("downstream")
    token=os.getenv("DOWNSTREAM_API_TOKEN") if token is None else token
    failure=os.getenv("DOWNSTREAM_FAILURE_MODE","none") if failure is None else failure
    app=service_app("RetailFlow Downstream",db,"received_orders")
    auth=auth_dependency(token)

    @app.post("/api/shipments/events",dependencies=[Depends(auth)])
    def delivery(snapshot:OrderSnapshot,idempotency_key:str=Header(default="",alias="Idempotency-Key")):
        if str(snapshot.event_id)!=idempotency_key:
            raise HTTPException(400,"Idempotency-Key must match event_id")
        if failure=="unavailable":
            raise HTTPException(503,"Simulated downstream maintenance")
        if failure=="reject":
            raise HTTPException(422,"Simulated downstream contract rejection")
        return db.run(lambda tx: receive(tx,snapshot))

    @app.get("/api/orders",dependencies=[Depends(auth)])
    def orders(limit:int=Query(default=100,ge=1,le=200)):
        with db.transaction() as tx:
            return tx.find("received_orders",fields=["order_id","external_order_id","order_no","status","version",
                           "correlation_id","updated_at"],sort=[("updated_at",-1)],limit=limit)

    @app.get("/api/orders/{order_id}",dependencies=[Depends(auth)])
    def order(order_id:str):
        with db.transaction() as tx:
            row=tx.one("received_orders",{"order_id":order_id})
            if not row:
                raise HTTPException(404,"Order not found")
            return row

    @app.get("/api/receipts",dependencies=[Depends(auth)])
    def receipts(limit:int=Query(default=100,ge=1,le=200)):
        with db.transaction() as tx:
            return tx.find("delivery_receipts",fields=["event_id","order_id","correlation_id","version","outcome",
                           "received_at"],sort=[("received_at",-1)],limit=limit)


    return app


app=create_app()
