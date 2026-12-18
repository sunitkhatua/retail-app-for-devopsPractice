"""Send committed order snapshots from the database to downstream HTTPS/HTTP API."""
from integration.contracts import canonical
import logging
import httpx
from app.config import Settings
from integration.queue import claim, finish
from integration.settings import env_required
from integration.worker import WorkerLoop

LOG=logging.getLogger("retailflow.delivery")


def deliver_one(db,client,url,token):
    row=claim(db,"HTTP_DOWNSTREAM")
    if not row:
        return False
    try:
        response=client.post(url.rstrip("/")+"/api/shipments/events",
            content=canonical(row["payload"]).encode(),headers={"Content-Type":"application/json",
            "X-Service-Token":token,"Idempotency-Key":row["id"],"X-Correlation-ID":row["correlation_id"]})
        if 200<=response.status_code<300:
            ack=response.json()
            if ack.get("event_id")!=row["id"] or ack.get("outcome") not in ("APPLIED","STALE"):
                finish(db,row,error="Invalid downstream acknowledgement")
            else:
                finish(db,row)
                LOG.info("Delivered event=%s correlation=%s",row["id"],row["correlation_id"])
        else:
            retryable=response.status_code in (408,425,429) or response.status_code>=500
            finish(db,row,error=f"Downstream HTTP {response.status_code}",permanent=not retryable)
    except (httpx.HTTPError,ValueError) as error:
        finish(db,row,error=type(error).__name__)
    return True


def main():
    db=Settings.from_env().database()
    with httpx.Client(timeout=httpx.Timeout(10.0,connect=3.0),follow_redirects=False) as client:
        url=env_required("DOWNSTREAM_BASE_URL")
        token=env_required("DOWNSTREAM_API_TOKEN")
        WorkerLoop("downstream-delivery").run(lambda:deliver_one(db,client,url,token))


if __name__=="__main__":
    main()
