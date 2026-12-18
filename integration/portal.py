"""Operations portal APIs. Proxy only explicitly allow-listed operations to service APIs."""
import uuid
import os
import httpx
from fastapi import APIRouter,Depends,HTTPException,Query
from integration.queue import list_queue,replay,summary
from integration.contracts import UpstreamOrder


def remote(service,path,method="GET",data=None):
    url=os.getenv(service.upper()+"_BASE_URL")
    token=os.getenv(service.upper()+"_API_TOKEN")
    if not url or not token:
        raise HTTPException(503,f"{service} connection not configured")
    try:
        with httpx.Client(timeout=8,follow_redirects=False) as client:
            response=client.request(method,url.rstrip("/")+path,headers={"X-Service-Token":token},json=data)
    except httpx.HTTPError:
        raise HTTPException(502,f"{service} unavailable")
    if not response.is_success:
        raise HTTPException(response.status_code if response.status_code in (400,404,409,422,429,503) else 502,
                            f"{service} returned HTTP {response.status_code}")
    try:
        return response.json()
    except ValueError:
        raise HTTPException(502,f"{service} invalid response")


def router(db,identity,mutation):
    r=APIRouter(prefix="/api/integration",tags=["integration"])

    @r.get("/summary")
    def stats(_user=Depends(identity)):
        with db.transaction() as tx:
            return {"inbox":tx.groups("inbox","status"),
                    "queue":summary(tx),
                    "external_count":tx.count("external_orders")}

    @r.get("/inbox")
    def inbox(status:str="",limit:int=Query(default=100,ge=1,le=200),_user=Depends(identity)):
        with db.transaction() as tx:
            return tx.find("inbox",{"status":status} if status else {},
                ["receipt_id","event_id","correlation_id","topic","partition_id","kafka_offset","status","error",
                 "order_id","received_at"],[("received_at",-1)],limit=limit)

    @r.get("/inbox/{receipt_id}")
    def inbox_item(receipt_id:str,_user=Depends(identity)):
        with db.transaction() as tx:
            row=tx.one("inbox",{"receipt_id":receipt_id})
            if not row:
                raise HTTPException(404,"Inbox receipt not found")
            return row

    @r.get("/outbox")
    def outbox(status:str="",kind:str="",limit:int=Query(default=100,ge=1,le=200),_user=Depends(identity)):
        with db.transaction() as tx:
            return list_queue(tx,limit,status,kind)

    @r.post("/outbox/{event_id}/replay")
    def retry(event_id:str,_user=Depends(mutation)):
        if not replay(db,event_id):
            raise HTTPException(409,"Only DEAD queue items may be replayed")
        return {"status":"PENDING"}

    @r.get("/trace/{correlation_id}")
    def trace(correlation_id:str,_user=Depends(identity)):
        with db.transaction() as tx:
            query={"correlation_id":correlation_id}
            return {"inbox":tx.find("inbox",query,["receipt_id","event_id","status","error","received_at","order_id"]),
                 "outbox":tx.find("message_queue",query,["id","kind","status","attempts","last_error","updated_at"]),
                 "mapping":tx.find("external_orders",query,["source","external_order_id","order_id"])}

    @r.get("/upstream/orders")
    def upstream_orders(_user=Depends(identity)):
        return remote("upstream","/api/orders")

    @r.post("/upstream/orders",status_code=202)
    def submit_upstream(data:UpstreamOrder,_user=Depends(mutation)):
        return remote("upstream","/api/orders",method="POST",data=data.model_dump(mode="json"))

    @r.post("/upstream/outbox/{event_id}/replay")
    def upstream_retry(event_id:uuid.UUID,_user=Depends(mutation)):
        return remote("upstream",f"/api/outbox/{event_id}/replay",method="POST")

    @r.get("/downstream/orders")
    def downstream_orders(_user=Depends(identity)):
        return remote("downstream","/api/orders")

    @r.get("/downstream/receipts")
    def downstream_receipts(_user=Depends(identity)):
        return remote("downstream","/api/receipts")

    @r.get("/reconciliation")
    def reconciliation(_user=Depends(identity)):
        # Compare latest core version to downstream projection for up to 200 recent external orders.
        remote_rows=remote("downstream","/api/orders?limit=200")
        indexed={row["order_id"]:row for row in remote_rows}
        with db.transaction() as tx:
            mapping={x["order_id"]:x for x in tx.find("external_orders")}
            recent=tx.find("orders",{"id":{"$in":list(mapping)}},
                           ["id","order_no","status","version"],[("updated_at",-1)],limit=200)
            for row in recent:
                x=mapping[row["id"]]
                row.update(external_order_id=x["external_order_id"],correlation_id=x["correlation_id"])
        for row in recent:
            target=indexed.get(row["id"])
            row["downstream_version"]=target["version"] if target else None
            row["comparison"]="MATCHED" if target and target["version"]==row["version"] and target["status"]==row["status"] else "LAGGING" if target and target["version"]<row["version"] else "MISMATCH" if target else "NOT_IN_SAMPLE"
        return recent

    return r
