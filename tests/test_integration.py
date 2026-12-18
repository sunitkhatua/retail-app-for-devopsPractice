"""Isolated integration test suite. Kafka transport is injected, downstream HTTP in-process."""
import json
import unittest
import uuid
from datetime import datetime, timedelta, timezone
import httpx
from fastapi.testclient import TestClient
from app.db import SCHEMA
from tests.document_backend import make_test_db, cleanup
from app.seed import seed_catalog
from app.domain import Transition,Status,move_order
from upstream.main import create_app as upstream_app
from downstream.main import create_app as downstream_app
from integration.schema import CORE_SCHEMA,UPSTREAM_SCHEMA,DOWNSTREAM_SCHEMA
from integration.core import ingest,queue_snapshot
from integration.queue import claim,finish,replay,summary
from integration.worker import publish_one
from integration.delivery import deliver_one
from integration.contracts import OrderSnapshot
from app.security import timestamp


class RecordingPublisher:
    def __init__(self,fail=False):
        self.messages=[]
        self.fail=fail
    def send(self,key,payload,correlation):
        if self.fail:
            raise RuntimeError("broker unavailable")
        self.messages.append((key,payload,correlation))


class HTTPAdapter:
    """Use a real FastAPI TestClient without external network."""
    def __init__(self,app):
        self.client=TestClient(app)
    def post(self,url,**kwargs):
        return self.client.post(httpx.URL(url).raw_path.decode(),**kwargs)


class EnterpriseTests(unittest.TestCase):
    def setUp(self):
        self.core=make_test_db()
        self.up=make_test_db()
        self.down=make_test_db()
        for db in (self.core,self.up,self.down): self.addCleanup(cleanup,db)
        self.core.initialize({**SCHEMA,**CORE_SCHEMA});self.up.initialize(UPSTREAM_SCHEMA);self.down.initialize(DOWNSTREAM_SCHEMA)
        with self.core.transaction(write=True) as tx:seed_catalog(tx)
        self.source=TestClient(upstream_app(self.up,"upstream-test-token"))
        self.downstream=downstream_app(self.down,"downstream-test-token")
        self.headers={"X-Service-Token":"upstream-test-token"}

    def tearDown(self):
        self.source.close()

    def submit(self,external="EXT-001",qty=2):
        return self.source.post("/api/orders",headers=self.headers,json={"external_order_id":external,"order":{
            "customer":"Test Customer","warehouse_id":"wh-east","channel":"Online","items":[{"product_id":"p01","quantity":qty}]}})

    def publish(self):
        pub=RecordingPublisher()
        self.assertTrue(publish_one(self.up,"KAFKA_SOURCE",pub))
        self.assertEqual(len(pub.messages),1)
        return pub.messages[0][1].encode()

    def order(self):
        with self.core.transaction() as tx:
            return tx.one("orders")

    def queue(self,db,kind):
        with db.transaction() as tx:return tx.one("message_queue",{"kind":kind},sort=[("created_at",1)])

    def force_due(self,db):
        with db.transaction(write=True) as tx:tx.update_many("message_queue",{},{"$set":{"next_attempt_at":"2000-01-01T00:00:00+00:00"}})

    def test_full_event_flow(self):
        submitted=self.submit();self.assertEqual(submitted.status_code,202,submitted.text)
        raw=self.publish()
        receipt=ingest(self.core,"orders",0,1,raw)
        self.assertEqual(receipt["outcome"],"APPLIED")
        order=self.order()
        self.assertEqual(order["total_minor"],116000)
        self.assertEqual(order["status"],"CONFIRMED")
        self.assertTrue(deliver_one(self.core,HTTPAdapter(self.downstream),"http://downstream","downstream-test-token"))
        self.assertEqual(self.queue(self.core,"HTTP_DOWNSTREAM")["status"],"SENT")
        with self.down.transaction() as tx:
            projection=tx.one("received_orders")
            self.assertEqual(projection["order_id"],order["id"])
            self.assertEqual(projection["version"],1)

    def test_duplicate_upstream_request_and_conflicting_request(self):
        a=self.submit().json();b=self.submit().json()
        self.assertEqual(a["event_id"],b["event_id"])
        self.assertTrue(b["duplicate"])
        self.assertEqual(self.submit(qty=3).status_code,409)
        with self.up.transaction() as tx:self.assertEqual(tx.count("message_queue"),1)

    def test_duplicate_kafka_event_does_not_create_second_order(self):
        self.submit();raw=self.publish()
        self.assertEqual(ingest(self.core,"orders",2,10,raw)["outcome"],"APPLIED")
        self.assertEqual(ingest(self.core,"orders",2,10,raw)["outcome"],"DUPLICATE_OFFSET")
        self.assertEqual(ingest(self.core,"orders",2,11,raw)["outcome"],"DUPLICATE_EVENT")
        with self.core.transaction() as tx:
            self.assertEqual(tx.count("orders"),1)
            self.assertEqual(tx.one("inventory",{"warehouse_id":"wh-east","product_id":"p01"})["reserved"],2)

    def test_event_id_conflict_is_rejected(self):
        self.submit();raw=self.publish()
        ingest(self.core,"orders",0,0,raw)
        data=json.loads(raw);data["order"]["customer"]="Conflicting mutation"
        self.assertEqual(ingest(self.core,"orders",0,1,json.dumps(data).encode())["outcome"],"REJECTED")
        self.assertEqual(self.queue(self.core,"KAFKA_DLQ")["status"],"PENDING")

    def test_invalid_json_goes_to_durable_dlq(self):
        result=ingest(self.core,"orders",0,0,b"{bad-json")
        self.assertEqual(result["outcome"],"REJECTED")
        pub=RecordingPublisher()
        self.assertTrue(publish_one(self.core,"KAFKA_DLQ",pub))
        body=json.loads(pub.messages[0][1])
        self.assertEqual(body["offset"],0)
        self.assertIn("Invalid",body["reason"])

    def test_business_failure_keeps_inbox_and_no_order(self):
        self.submit(qty=1000);raw=self.publish()
        result=ingest(self.core,"orders",0,1,raw)
        self.assertEqual(result["outcome"],"REJECTED")
        self.assertIsNone(self.order())
        with self.core.transaction() as tx:
            self.assertEqual(tx.one("inventory",{"warehouse_id":"wh-east","product_id":"p01"})["reserved"],0)
            self.assertEqual(tx.one("inbox")["status"],"REJECTED")

    def test_unsupported_schema(self):
        self.submit();raw=json.loads(self.publish());raw["schema_version"]=2
        self.assertEqual(ingest(self.core,"orders",0,1,json.dumps(raw).encode())["outcome"],"REJECTED")

    def test_transient_kafka_error_can_recover(self):
        self.submit()
        publish_one(self.up,"KAFKA_SOURCE",RecordingPublisher(True))
        self.assertEqual(self.queue(self.up,"KAFKA_SOURCE")["status"],"RETRY")
        self.force_due(self.up);self.publish()
        self.assertEqual(self.queue(self.up,"KAFKA_SOURCE")["status"],"SENT")

    def test_delivery_retry_dead_and_manual_replay(self):
        self.submit();ingest(self.core,"orders",0,1,self.publish())
        broken=HTTPAdapter(downstream_app(self.down,"downstream-test-token",failure="unavailable"))
        for _ in range(7):
            self.force_due(self.core)
            self.assertTrue(deliver_one(self.core,broken,"http://downstream","downstream-test-token"))
        row=self.queue(self.core,"HTTP_DOWNSTREAM")
        self.assertEqual(row["status"],"DEAD")
        self.assertEqual(row["attempts"],7)
        self.assertTrue(replay(self.core,row["id"]))
        self.assertTrue(deliver_one(self.core,HTTPAdapter(self.downstream),"http://downstream","downstream-test-token"))
        self.assertEqual(self.queue(self.core,"HTTP_DOWNSTREAM")["status"],"SENT")

    def test_http_contract_rejection_is_terminal(self):
        self.submit();ingest(self.core,"orders",0,1,self.publish())
        broken=HTTPAdapter(downstream_app(self.down,"downstream-test-token",failure="reject"))
        deliver_one(self.core,broken,"http://downstream","downstream-test-token")
        self.assertEqual(self.queue(self.core,"HTTP_DOWNSTREAM")["status"],"DEAD")

    def test_duplicate_http_and_out_of_order_snapshot(self):
        self.submit();ingest(self.core,"orders",0,1,self.publish())
        oid=self.order()["id"]
        v1=self.queue(self.core,"HTTP_DOWNSTREAM")["payload"]
        with self.core.transaction(write=True) as tx:
            move_order(tx,oid,Transition(status=Status.PICKING,version=1),None)
            v2_id=queue_snapshot(tx,oid)
            v2=tx.one("message_queue",{"id":v2_id})["payload"]
        client=TestClient(self.downstream)
        def send(data):
            return client.post("/api/shipments/events",headers={"X-Service-Token":"downstream-test-token",
                "Idempotency-Key":data["event_id"]},json=data)
        self.assertEqual(send(v2).json()["outcome"],"APPLIED")
        self.assertEqual(send(v1).json()["outcome"],"STALE")
        self.assertTrue(send(v2).json()["duplicate"])
        changed=dict(v2);changed["customer"]="Conflicting replay"
        self.assertEqual(send(changed).status_code,409)
        with self.down.transaction() as tx:self.assertEqual(tx.one("received_orders")["version"],2)

    def test_worker_expired_lease_recovered(self):
        self.submit()
        first=claim(self.up,"KAFKA_SOURCE")
        self.assertIsNone(claim(self.up,"KAFKA_SOURCE"))
        with self.up.transaction(write=True) as tx:tx.update_many("message_queue",{},{"$set":{"lease_until":"2000-01-01T00:00:00+00:00"}})
        second=claim(self.up,"KAFKA_SOURCE")
        self.assertNotEqual(first["lease_token"],second["lease_token"])
        self.assertFalse(finish(self.up,first))
        self.assertTrue(finish(self.up,second))

    def test_service_tokens_required(self):
        self.assertEqual(self.source.get("/api/orders").status_code,401)
        self.assertEqual(TestClient(self.downstream).get("/api/orders").status_code,401)

    def test_receipt_requires_matching_idempotency_key(self):
        self.submit();ingest(self.core,"orders",0,1,self.publish())
        body=self.queue(self.core,"HTTP_DOWNSTREAM")["payload"]
        response=TestClient(self.downstream).post("/api/shipments/events",
              json=body,headers={"X-Service-Token":"downstream-test-token","Idempotency-Key":"wrong"})
        self.assertEqual(response.status_code,400)

    def test_different_event_same_external_order_rejected(self):
        self.submit();raw=self.publish()
        self.assertEqual(ingest(self.core,"orders",0,1,raw)["outcome"],"APPLIED")
        body=json.loads(raw);body["event_id"]=str(uuid.uuid4())
        self.assertEqual(ingest(self.core,"orders",0,2,json.dumps(body).encode())["outcome"],"REJECTED")


if __name__=="__main__":
    unittest.main()
