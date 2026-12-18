"""Common cooperative worker shutdown and queue publishing."""
from integration.contracts import canonical
import logging
import signal
import threading
from integration.queue import claim, finish

LOG=logging.getLogger("retailflow.worker")


class WorkerLoop:
    def __init__(self,name):
        self.stop=threading.Event()
        self.name=name

    def run(self,tick):
        logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
        for sig in (signal.SIGINT,signal.SIGTERM):
            signal.signal(sig,lambda *_:self.stop.set())
        LOG.info("%s starting",self.name)
        while not self.stop.is_set():
            try:
                if not tick():
                    self.stop.wait(1)
            except Exception:
                LOG.exception("%s iteration failed",self.name)
                self.stop.wait(2)
        LOG.info("%s stopped",self.name)


def publish_one(db,kind,publisher):
    row=claim(db,kind)
    if not row:
        return False
    try:
        publisher.send(row["aggregate_id"],canonical(row["payload"]),row["correlation_id"])
    except Exception as exc:
        # Broker/transport exception details may contain internal connection metadata.
        LOG.warning("Publish attempt failed event=%s attempt=%s error_type=%s",row["id"],row["attempts"],type(exc).__name__)
        finish(db,row,error=type(exc).__name__)
    else:
        finish(db,row)
        LOG.info("Published event=%s correlation=%s",row["id"],row["correlation_id"])
    return True
