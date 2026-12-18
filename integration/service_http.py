"""Small shared HTTP helpers for service-to-service authentication and observability."""
import hmac
import json
import logging
import time
import uuid
from collections import Counter
from threading import Lock
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from app.domain import DomainError

LOG=logging.getLogger("retailflow.services")


def auth_dependency(token):
    def authenticate(x_service_token: str = Header(default="")):
        if not token:
            raise HTTPException(503,"Service authentication is not configured")
        if not hmac.compare_digest(x_service_token.encode(),token.encode()):
            raise HTTPException(401,"Invalid service credentials")
    return authenticate


def service_app(name, db, probe_collection):
    app=FastAPI(title=name,version="2.0.0")
    counter=Counter()
    lock=Lock()

    @app.exception_handler(DomainError)
    async def domain_error(request,exc):
        return JSONResponse({"detail":str(exc)},status_code=exc.status)

    @app.middleware("http")
    async def observe(request: Request, call_next):
        start=time.perf_counter()
        response=await call_next(request)
        route=getattr(request.scope.get("route"),"path","unmatched")
        with lock:
            counter[(request.method,route,response.status_code)]+=1
        request_id=uuid.uuid4().hex
        response.headers["X-Request-ID"]=request_id
        response.headers["Cache-Control"]="no-store"
        LOG.info(json.dumps({"service":name,"method":request.method,"route":route,
            "status":response.status_code,"duration_ms":round((time.perf_counter()-start)*1000,2),"request_id":request_id}))
        return response

    @app.get("/health/live")
    def live():
        return {"status":"ok","service":name}

    @app.get("/health/ready")
    def ready():
        try:
            db.ready(probe_collection)
            return {"status":"ready","database":"connected"}
        except Exception:
            return JSONResponse({"status":"not_ready"},status_code=503)

    @app.get("/metrics")
    def metrics():
        with lock:
            rows=list(counter.items())
        lines=["# TYPE retailflow_service_http_requests_total counter"]
        for (method,route,status),count in rows:
            lines.append(f'retailflow_service_http_requests_total{{method="{method}",route="{route}",status="{status}"}} {count}')
        try:
            with db.transaction() as tx:
                if probe_collection=="purchase_orders":
                    lines.append("# TYPE retailflow_upstream_queue_messages gauge")
                    for row in tx.groups("message_queue","status"):
                        lines.append(f'retailflow_upstream_queue_messages{{status="{row["status"]}"}} {row["count"]}')
                elif probe_collection=="received_orders":
                    lines.append("# TYPE retailflow_downstream_receipts gauge")
                    for row in tx.groups("delivery_receipts","outcome"):
                        lines.append(f'retailflow_downstream_receipts{{outcome="{row["outcome"]}"}} {row["count"]}')
            lines.extend(["# TYPE retailflow_service_database_up gauge","retailflow_service_database_up 1"])
        except Exception:
            lines.extend(["# TYPE retailflow_service_database_up gauge","retailflow_service_database_up 0"])
        return PlainTextResponse("\n".join(lines)+"\n")

    return app
