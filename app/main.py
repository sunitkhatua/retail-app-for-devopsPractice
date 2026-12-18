"""HTTP interface for RetailFlow; business operations live in domain.py."""
import hmac
import json
import logging
import re
import threading
import time
import uuid
from datetime import datetime
from collections import Counter

from fastapi import Cookie, Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from integration.core import queue_snapshot
from integration.portal import router as integration_router
from pydantic import BaseModel, Field

from app.config import Settings
from app.domain import (
    DomainError, NewOrder, Status, StockAdjustment, Transition, adjust_stock,
    create_order, dashboard, move_order, order_detail, inventory_rows,
)
from app.security import hash_password, new_session, timestamp, token_hash, verify_password

LOG = logging.getLogger("retailflow")
logging.basicConfig(level=logging.INFO, format="%(message)s")
COOKIE = "retailflow_session"


class Login(BaseModel):
    email: str = Field(min_length=3, max_length=254)
    password: str = Field(min_length=1, max_length=256)


def create_app(settings=None, db=None):
    settings = settings or Settings.from_env()
    db = db or settings.database()
    app = FastAPI(title="RetailFlow Core API", version="2.0.0", docs_url="/docs", redoc_url=None)
    app.state.db = db
    requests = Counter()
    metrics_lock = threading.Lock()
    login_lock = threading.Lock()
    attempts = {}
    dummy_hash = hash_password(uuid.uuid4().hex)

    @app.middleware("http")
    async def observe(request: Request, call_next):
        incoming = request.headers.get("x-request-id", "")
        request_id = incoming if re.fullmatch(r"[A-Za-z0-9_-]{1,64}", incoming) else uuid.uuid4().hex
        start = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            LOG.exception("Unhandled request error (request_id=%s)", request_id)
            response = JSONResponse({"detail": "Internal server error", "request_id": request_id}, status_code=500)
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        status = response.status_code
        with metrics_lock:
            requests[(request.method, path, status)] += 1
        LOG.info(json.dumps({"event": "http_request", "request_id": request_id,
                             "method": request.method, "route": path, "status": status,
                             "duration_ms": round((time.perf_counter()-start)*1000, 2)}))
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "same-origin"
        response.headers["X-Frame-Options"] = "DENY"
        if request.url.path not in ("/docs", "/openapi.json"):
            response.headers["Content-Security-Policy"] = (
                "default-src 'self'; script-src 'self'; style-src 'self'; "
                "img-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'none'")
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(DomainError)
    async def domain_error(_request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=exc.status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request, exc):
        return JSONResponse({"detail": "Invalid request", "errors": [
            {"field": ".".join(map(str, err["loc"])), "message": err["msg"]}
            for err in exc.errors()]}, status_code=422)

    def identity(session: str | None = Cookie(default=None, alias=COOKIE)):
        if not session or len(session) > 128:
            raise HTTPException(401, "Sign in required")
        with db.transaction() as tx:
            record = tx.one("sessions", {"token_hash":token_hash(session),"expires_at":{"$gt":timestamp()}})
            user = tx.one("users", {"id":record["user_id"]}, ["id","email","name","role"]) if record else None
            result = dict(user,csrf=record["csrf"]) if user else None
        if not result:
            raise HTTPException(401, "Session expired")
        return result

    def mutation(user=Depends(identity), csrf: str = Header(default="", alias="X-CSRF-Token")):
        if not hmac.compare_digest(csrf.encode(), user["csrf"].encode()):
            raise HTTPException(403, "Invalid CSRF token")
        if user["role"] not in ("admin", "operator"):
            raise HTTPException(403, "Operator access required")
        return user

    @app.get("/", include_in_schema=False)
    def home():
        return {"service": "retailflow-core", "frontend": "Run the separate React application", "api": "/docs"}

    @app.get("/health/live", tags=["health"])
    def live():
        return {"status": "ok"}

    @app.get("/health/ready", tags=["health"])
    def ready():
        try:
            db.ready("warehouses","inbox","orders","inventory","message_queue")
            return {"status": "ready", "database": "connected"}
        except Exception:
            return JSONResponse({"status": "not_ready", "database": "unavailable"}, status_code=503)

    @app.get("/metrics", include_in_schema=False)
    def metrics():
        with metrics_lock:
            rows = list(requests.items())
        lines = ["# HELP retailflow_http_requests_total HTTP requests served by this process.",
                 "# TYPE retailflow_http_requests_total counter"]
        for (method, route, status), count in sorted(rows):
            # Only framework route templates, never user-supplied IDs.
            lines.append(f'retailflow_http_requests_total{{method="{method}",route="{route}",status="{status}"}} {count}')
        try:
            with db.transaction() as tx:
                queue_stats=tx.groups("message_queue","kind","status")
                inbox_stats=tx.groups("inbox","status")
                lines.append("# TYPE retailflow_queue_messages gauge")
                for row in queue_stats:
                    lines.append(f'retailflow_queue_messages{{kind="{row["kind"]}",status="{row["status"]}"}} {row["count"]}')
                lines.append("# TYPE retailflow_inbox_messages gauge")
                for row in inbox_stats:
                    lines.append(f'retailflow_inbox_messages{{status="{row["status"]}"}} {row["count"]}')
                lines.extend(["# TYPE retailflow_database_up gauge","retailflow_database_up 1"])
        except Exception:
            lines.extend(["# TYPE retailflow_database_up gauge","retailflow_database_up 0"])
        return PlainTextResponse("\n".join(lines)+"\n", media_type="text/plain; version=0.0.4")

    @app.post("/api/auth/login", tags=["auth"])
    def login(data: Login, request: Request, response: Response):
        email = data.email.strip().lower()
        key = request.client.host if request.client else "unknown"
        now = time.monotonic()
        with login_lock:
            for old in [k for k, v in attempts.items() if now-v[0] >= 60]:
                attempts.pop(old, None)
            if len(attempts) >= 10000 and key not in attempts:
                raise HTTPException(429, "Try again later")
            first, count = attempts.get(key, (now, 0))
            if count >= 15:
                raise HTTPException(429, "Too many login attempts; retry in one minute")
            attempts[key] = (first, count+1)
        with db.transaction() as tx:
            user = tx.one("users", {"email":email})
        if not verify_password(data.password, user["password_hash"] if user else dummy_hash) or not user:
            raise HTTPException(401, "Invalid email or password")
        session = new_session(settings.session_hours)
        db.run(lambda tx: tx.insert("sessions",dict(token_hash=token_hash(session["token"]),
            user_id=user["id"],csrf=session["csrf"],expires_at=session["expires_at"],
            expires_at_dt=datetime.fromisoformat(session["expires_at"]))))
        response.set_cookie(COOKIE, session["token"], httponly=True, secure=settings.secure_cookies,
                            samesite="strict", max_age=settings.session_hours*3600, path="/")
        return {"id": user["id"], "name": user["name"], "email": user["email"],
                "role": user["role"], "csrf": session["csrf"]}

    @app.get("/api/auth/me", tags=["auth"])
    def me(user=Depends(identity)):
        return user

    @app.post("/api/auth/logout", tags=["auth"])
    def logout(response: Response, user=Depends(identity),
               csrf: str = Header(default="", alias="X-CSRF-Token"),
               session: str = Cookie(default="", alias=COOKIE)):
        if not hmac.compare_digest(csrf.encode(), user["csrf"].encode()):
            raise HTTPException(403, "Invalid CSRF token")
        db.run(lambda tx: tx.delete("sessions", {"token_hash":token_hash(session)}))
        response.delete_cookie(COOKIE, path="/")
        return {"status": "signed_out"}

    @app.get("/api/dashboard", tags=["operations"])
    def overview(_user=Depends(identity)):
        with db.transaction() as tx:
            return dashboard(tx)

    @app.get("/api/warehouses", tags=["catalog"])
    def warehouses(_user=Depends(identity)):
        with db.transaction() as tx:
            return tx.find("warehouses",sort=[("name",1)])

    @app.get("/api/products", tags=["catalog"])
    def products(_user=Depends(identity)):
        with db.transaction() as tx:
            return tx.find("products",sort=[("name",1)])

    @app.get("/api/orders", tags=["orders"])
    def orders(status: Status | None = None, q: str = Query(default="", max_length=100),
               warehouse: str = Query(default="", max_length=64),
               page: int = Query(default=1, ge=1, le=10000),
               size: int = Query(default=20, ge=1, le=100), _user=Depends(identity)):
        query={}
        if status:
            query["status"]=status.value
        if q.strip():
            pattern={"$regex":re.escape(q.strip()),"$options":"i"}
            query["$or"]=[{"order_no":pattern},{"customer":pattern}]
        if warehouse:
            query["warehouse_id"]=warehouse
        with db.transaction() as tx:
            total=tx.count("orders",query)
            items=tx.find("orders",query,["id","order_no","customer","channel","status","total_minor",
                "created_at","version","warehouse_id"],[("created_at",-1),("id",-1)],skip=(page-1)*size,limit=size)
            warehouses={w["id"]:w["name"] for w in tx.find("warehouses")}
            for item in items:
                item["warehouse"]=warehouses[item.pop("warehouse_id")]
        return {"items": items, "total": total, "page": page, "size": size}

    @app.post("/api/orders", status_code=201, tags=["orders"])
    def add_order(data: NewOrder, user=Depends(mutation)):
        def mutate(tx):
            order_id = create_order(tx, data, user["id"])
            queue_snapshot(tx, order_id)
            return order_detail(tx, order_id)
        return db.run(mutate)

    @app.get("/api/orders/{order_id}", tags=["orders"])
    def get_order(order_id: str, _user=Depends(identity)):
        with db.transaction() as tx:
            return order_detail(tx, order_id)

    @app.patch("/api/orders/{order_id}/status", tags=["orders"])
    def update_order(order_id: str, data: Transition, user=Depends(mutation)):
        def mutate(tx):
            move_order(tx, order_id, data, user["id"])
            queue_snapshot(tx, order_id)
            return order_detail(tx, order_id)
        return db.run(mutate)

    @app.get("/api/inventory", tags=["inventory"])
    def inventory(warehouse: str = Query(default="", max_length=64), low: bool = False,
                  q: str = Query(default="", max_length=100), _user=Depends(identity)):
        with db.transaction() as tx:
            return inventory_rows(tx,warehouse,low,q)

    @app.post("/api/inventory/{warehouse}/{product}/adjust", tags=["inventory"])
    def adjustment(warehouse: str, product: str, data: StockAdjustment, user=Depends(mutation)):
        def mutate(tx):
            adjust_stock(tx, warehouse, product, data, user["id"])
            return tx.one("inventory",{"warehouse_id":warehouse,"product_id":product})
        return db.run(mutate)

    @app.get("/api/activity", tags=["operations"])
    def activity(limit: int = Query(default=25, ge=1, le=100), _user=Depends(identity)):
        with db.transaction() as tx:
            rows=tx.find("events",fields=["id","order_id","event_type","detail","created_at","actor_id"],
                         sort=[("created_at",-1),("id",-1)],limit=limit)
            users={u["id"]:u["name"] for u in tx.find("users",fields=["id","name"])}
            for row in rows:
                row["actor"]=users.get(row.pop("actor_id"),"System")
            return rows

    app.include_router(integration_router(db, identity, mutation))
    return app


app = create_app()
