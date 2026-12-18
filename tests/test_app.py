"""Developer-owned functional/regression tests; no CI configuration included."""
from concurrent.futures import ThreadPoolExecutor
import unittest
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import SCHEMA
from tests.document_backend import make_test_db, cleanup
from integration.schema import CORE_SCHEMA
from app.main import create_app
from app.seed import add_user, seed_catalog, seed_orders
from app.domain import DomainError, NewOrder, create_order


class RetailFlowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = make_test_db()
        cls.app = create_app(Settings("mongodb://localhost","unused",False,1),db=cls.db)
        cls.db.initialize({**SCHEMA,**CORE_SCHEMA})
        with cls.app.state.db.transaction(write=True) as tx:
            cls.admin = add_user(tx,"operator@example.test","Test Operator","operator","dev-test-password-only")
            cls.viewer = add_user(tx,"viewer@example.test","Read Only","viewer","dev-viewer-password-only")
            seed_catalog(tx)
        cls.client = TestClient(cls.app)
        response = cls.client.post("/api/auth/login",json={"email":"operator@example.test","password":"dev-test-password-only"})
        assert response.status_code==200, response.text
        cls.csrf={"X-CSRF-Token":response.json()["csrf"]}

    @classmethod
    def tearDownClass(cls):
        cls.client.close()
        cleanup(cls.db)

    def stock(self,product="p01",warehouse="wh-east"):
        rows=self.client.get("/api/inventory",params={"warehouse":warehouse}).json()
        return next(x for x in rows if x["product_id"]==product)

    def order(self, items=None):
        return self.client.post("/api/orders",headers=self.csrf,json={
            "customer":"Test Customer","warehouse_id":"wh-east","channel":"Online",
            "items":items or [{"product_id":"p01","quantity":2}]})

    def move(self,order,target,version):
        return self.client.patch(f"/api/orders/{order}/status",headers=self.csrf,
            json={"status":target,"version":version})

    def test_health_and_metrics(self):
        self.assertEqual(self.client.get("/health/live").status_code,200)
        self.assertEqual(self.client.get("/health/ready").status_code,200)
        self.assertIn("retailflow_http_requests_total",self.client.get("/metrics").text)

    def test_static_application(self):
        response=self.client.get("/")
        self.assertEqual(response.status_code,200)
        self.assertIn("retailflow-core",response.text)
        self.assertEqual(self.client.get("/openapi.json").status_code,200)
        self.assertIn("frame-ancestors 'none'",response.headers["Content-Security-Policy"])

    def test_unauthenticated_requests_blocked(self):
        with TestClient(self.app) as client:
            self.assertEqual(client.get("/api/orders").status_code,401)

    def test_bad_login(self):
        with TestClient(self.app) as client:
            response=client.post("/api/auth/login",json={"email":"operator@example.test","password":"wrong"})
            self.assertEqual(response.status_code,401)

    def test_csrf_required(self):
        response=self.client.post("/api/orders",json={"customer":"CSRF Test","warehouse_id":"wh-east","channel":"Online","items":[{"product_id":"p01","quantity":1}]})
        self.assertEqual(response.status_code,403)

    def test_viewer_cannot_write(self):
        with TestClient(self.app) as client:
            login=client.post("/api/auth/login",json={"email":"viewer@example.test","password":"dev-viewer-password-only"})
            self.assertEqual(login.status_code,200)
            self.assertEqual(client.get("/api/inventory").status_code,200)
            response=client.post("/api/orders",headers={"X-CSRF-Token":login.json()["csrf"]},json={"customer":"Viewer","warehouse_id":"wh-east","channel":"Store","items":[{"product_id":"p01","quantity":1}]})
            self.assertEqual(response.status_code,403)

    def test_order_reserves_stock_and_stock_releases_on_cancel(self):
        initial=self.stock()
        response=self.order()
        self.assertEqual(response.status_code,201,response.text)
        order=response.json()
        self.assertEqual(order["total_minor"],116000)
        self.assertEqual(self.stock()["reserved"],initial["reserved"]+2)
        cancelled=self.move(order["id"],"CANCELLED",1)
        self.assertEqual(cancelled.status_code,200)
        self.assertEqual(self.stock()["reserved"],initial["reserved"])
        self.assertEqual(self.stock()["on_hand"],initial["on_hand"])

    def test_shipping_reduces_physical_stock(self):
        before=self.stock()
        order=self.order().json()
        self.assertEqual(self.move(order["id"],"PICKING",1).status_code,200)
        self.assertEqual(self.move(order["id"],"SHIPPED",2).status_code,200)
        self.assertEqual(self.stock()["on_hand"],before["on_hand"]-2)
        self.assertEqual(self.stock()["reserved"],before["reserved"])
        self.assertEqual(self.move(order["id"],"DELIVERED",3).status_code,200)

    def test_invalid_transition_rejected(self):
        order=self.order().json()
        self.assertEqual(self.move(order["id"],"DELIVERED",1).status_code,409)
        self.assertEqual(self.move(order["id"],"CANCELLED",1).status_code,200)

    def test_optimistic_concurrency(self):
        order=self.order().json()
        self.assertEqual(self.move(order["id"],"PICKING",1).status_code,200)
        self.assertEqual(self.move(order["id"],"CANCELLED",1).status_code,409)
        self.assertEqual(self.move(order["id"],"CANCELLED",2).status_code,200)

    def test_failed_order_rolls_back_all_reservations(self):
        before=self.stock()
        response=self.order([{"product_id":"p01","quantity":1},{"product_id":"missing","quantity":1}])
        self.assertEqual(response.status_code,404)
        self.assertEqual(self.stock()["reserved"],before["reserved"])

    def test_insufficient_stock(self):
        before=self.stock()
        quantity=min(1000,before["available"]+1)
        response=self.order([{"product_id":"p01","quantity":quantity}])
        self.assertEqual(response.status_code,409)
        self.assertEqual(self.stock()["reserved"],before["reserved"])

    def test_inventory_adjustment(self):
        before=self.stock()
        response=self.client.post("/api/inventory/wh-east/p01/adjust",headers=self.csrf,
            json={"quantity":5,"reason":"Test receipt"})
        self.assertEqual(response.status_code,200)
        self.assertEqual(self.stock()["on_hand"],before["on_hand"]+5)
        too_much=self.client.post("/api/inventory/wh-east/p01/adjust",headers=self.csrf,
            json={"quantity":-100000,"reason":"Invalid adjustment"})
        self.assertEqual(too_much.status_code,409)

    def test_filter_and_dashboard(self):
        response=self.client.get("/api/orders",params={"q":"Test Customer","size":1})
        self.assertEqual(response.status_code,200)
        self.assertGreaterEqual(response.json()["total"],0)
        summary=self.client.get("/api/dashboard").json()
        self.assertEqual(len(summary["trend"]),7)
        self.assertGreaterEqual(summary["low_stock"],0)

    def test_logout_invalidates_session(self):
        with TestClient(self.app) as client:
            result=client.post("/api/auth/login",json={"email":"viewer@example.test","password":"dev-viewer-password-only"})
            self.assertEqual(client.post("/api/auth/logout",headers={"X-CSRF-Token":result.json()["csrf"]}).status_code,200)
            self.assertEqual(client.get("/api/auth/me").status_code,401)

    def test_concurrent_orders_do_not_oversell(self):
        db=make_test_db();self.addCleanup(cleanup,db)
        db.initialize()
        with db.transaction(write=True) as tx:
            actor=add_user(tx,"concurrency@example.test","Concurrency","operator","concurrency-test-only")
            seed_catalog(tx)
            tx.update("inventory",{"warehouse_id":"wh-east","product_id":"p01"},{"$set":{"on_hand":5,"reserved":0}})
        body=NewOrder(customer="Concurrent buyer",warehouse_id="wh-east",channel="Online",
                      items=[{"product_id":"p01","quantity":4}])
        def place():
            try:
                db.run(lambda tx: create_order(tx,body,actor))
                return "success"
            except DomainError:
                return "rejected"
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(lambda _:place(),range(2)))
        self.assertCountEqual(results,["success","rejected"])
        with db.transaction() as tx:
            row=tx.one("inventory",{"warehouse_id":"wh-east","product_id":"p01"},["on_hand","reserved"])
            self.assertEqual(row,{"on_hand":5,"reserved":4})

    def test_readiness_fails_before_schema_initialization(self):
        db=make_test_db();self.addCleanup(cleanup,db)
        app=create_app(Settings("mongodb://localhost","unused",False,1),db=db)
        with TestClient(app) as client:
            self.assertEqual(client.get("/health/live").status_code,200)
            self.assertEqual(client.get("/health/ready").status_code,503)

    def test_demo_seed(self):
        db=make_test_db();self.addCleanup(cleanup,db);db.initialize()
        with db.transaction(write=True) as tx:
            user=add_user(tx,"demo@example.test","Demo","admin","demo-test-password")
            seed_catalog(tx)
            total=seed_orders(tx,user)
            self.assertGreater(total,90)
            self.assertEqual(sum(p["reserved"]>p["on_hand"] for p in tx.find("inventory")),0)
            self.assertEqual(seed_orders(tx,user),0)


if __name__=="__main__":
    unittest.main()
