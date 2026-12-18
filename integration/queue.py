"""Durable at-least-once queue with lease recovery, retry and operator replay."""
import uuid
from datetime import datetime, timedelta, timezone
from app.security import timestamp


def enqueue(tx, kind, aggregate_id, correlation_id, payload, event_id=None):
    event_id=event_id or str(uuid.uuid4())
    now=timestamp()
    tx.insert("message_queue", dict(id=event_id,kind=kind,aggregate_id=aggregate_id,
        correlation_id=correlation_id,payload=payload,status="PENDING",attempts=0,
        next_attempt_at=now,created_at=now,updated_at=now,lease_token=None,lease_until=None,last_error=None))
    return event_id


def claim(db,kind,lease_seconds=120):
    now=timestamp()
    token=str(uuid.uuid4())
    until=timestamp(datetime.now(timezone.utc)+timedelta(seconds=lease_seconds))
    def lease(tx):
        row=tx.one("message_queue",{"kind":kind,"$or":[
            {"status":{"$in":["PENDING","RETRY"]},"next_attempt_at":{"$lte":now}},
            {"status":"SENDING","lease_until":{"$lte":now}}]},sort=[("created_at",1),("id",1)])
        if row is None:
            return None
        changes=dict(status="SENDING",lease_token=token,lease_until=until,updated_at=now)
        tx.update("message_queue",{"id":row["id"]},{"$set":changes,"$inc":{"attempts":1}})
        row.update(changes,attempts=row["attempts"]+1)
        return row
    return db.run(lease)


def finish(db,row,error=None,permanent=False,limit=7):
    now=timestamp()
    dead=permanent or row["attempts"]>=limit
    state="SENT" if error is None else "DEAD" if dead else "RETRY"
    delay=min(300,2**min(row["attempts"],8))
    next_at=timestamp(datetime.now(timezone.utc)+timedelta(seconds=delay))
    return db.run(lambda tx: tx.update("message_queue",
        {"id":row["id"],"lease_token":row["lease_token"],"status":"SENDING"},
        {"$set":dict(status=state,next_attempt_at=next_at,last_error=str(error)[:500] if error else None,
                     lease_token=None,lease_until=None,updated_at=now)}))


def replay(db,event_id):
    return db.run(lambda tx: tx.update("message_queue",{"id":event_id,"status":"DEAD"},
        {"$set":dict(status="PENDING",attempts=0,next_attempt_at=timestamp(),
                     updated_at=timestamp(),lease_token=None,lease_until=None,last_error=None)}))


def summary(tx):
    return tx.groups("message_queue","kind","status")


def list_queue(tx,limit=100,status=None,kind=None):
    query={}
    if status: query["status"]=status
    if kind: query["kind"]=kind
    return tx.find("message_queue",query,["id","kind","aggregate_id","correlation_id","status","attempts",
        "next_attempt_at","last_error","created_at","updated_at"],[("created_at",-1)],limit=limit)


def payload(row):
    return row["payload"]
