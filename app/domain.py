"""Business logic. All stock changes and order transitions are transactional."""
import uuid
from datetime import datetime, timedelta, timezone
from enum import Enum
from pydantic import BaseModel, Field
from app.security import timestamp


class DomainError(Exception):
    def __init__(self, message, status=409):
        super().__init__(message)
        self.status = status


class Status(str, Enum):
    CONFIRMED = "CONFIRMED"
    PICKING = "PICKING"
    SHIPPED = "SHIPPED"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


TRANSITIONS = {
    "CONFIRMED": {"PICKING", "CANCELLED"},
    "PICKING": {"SHIPPED", "CANCELLED"},
    "SHIPPED": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


class Line(BaseModel):
    product_id: str = Field(min_length=1, max_length=64)
    quantity: int = Field(gt=0, le=1000)


class NewOrder(BaseModel):
    customer: str = Field(min_length=2, max_length=120)
    warehouse_id: str = Field(min_length=1, max_length=64)
    channel: str = Field(pattern="^(Online|Store|Wholesale)$")
    items: list[Line] = Field(min_length=1, max_length=30)


class Transition(BaseModel):
    status: Status
    version: int = Field(ge=1)


class StockAdjustment(BaseModel):
    quantity: int = Field(ge=-100000, le=100000)
    reason: str = Field(min_length=3, max_length=200)


def event(tx, actor, event_type, detail, order_id=None, at=None):
    tx.insert("events", dict(id=uuid.uuid4().hex, order_id=order_id, actor_id=actor,
                            event_type=event_type, detail=detail, created_at=at or timestamp()))


def reserve(tx, warehouse, product, quantity):
    key = dict(warehouse_id=warehouse, product_id=product)
    stock = tx.one("inventory", key)
    if not stock or stock["on_hand"]-stock["reserved"] < quantity:
        raise DomainError(f"Insufficient available stock for product {product}")
    tx.update("inventory", key, {"$inc": {"reserved": quantity}})


def create_order(tx, payload, actor, at=None):
    when = at or timestamp()
    if not tx.one("warehouses", {"id": payload.warehouse_id}):
        raise DomainError("Warehouse not found", 404)
    if not payload.customer.strip():
        raise DomainError("Customer cannot be blank", 422)
    counts = {}
    for item in payload.items:
        counts[item.product_id] = counts.get(item.product_id, 0) + item.quantity
    total, lines = 0, []
    for product_id, quantity in sorted(counts.items()):
        product = tx.one("products", {"id": product_id})
        if not product:
            raise DomainError("Product not found", 404)
        reserve(tx, payload.warehouse_id, product_id, quantity)
        price = product["price_minor"]
        total += price * quantity
        lines.append(dict(product_id=product_id, quantity=quantity, unit_price_minor=price))
    order_id = uuid.uuid4().hex
    order_no = f"RF-{order_id[:12].upper()}"
    tx.insert("orders", dict(id=order_id, order_no=order_no, customer=payload.customer.strip(),
        warehouse_id=payload.warehouse_id, channel=payload.channel, status="CONFIRMED",
        total_minor=total, created_at=when, updated_at=when, version=1, items=lines))
    event(tx, actor, "ORDER_CREATED", f"{order_no} confirmed; stock reserved", order_id, when)
    return order_id


def move_order(tx, order_id, data, actor, at=None):
    order = tx.one("orders", {"id": order_id})
    if not order:
        raise DomainError("Order not found", 404)
    if order["version"] != data.version:
        raise DomainError("Order has changed. Refresh and retry.")
    target = data.status.value
    if target not in TRANSITIONS[order["status"]]:
        raise DomainError(f"Cannot move {order['status']} to {target}")
    if target in ("CANCELLED", "SHIPPED"):
        for line in order["items"]:
            quantity = line["quantity"]
            shipped = quantity if target == "SHIPPED" else 0
            key = dict(warehouse_id=order["warehouse_id"], product_id=line["product_id"])
            stock = tx.one("inventory", key)
            if not stock or stock["reserved"] < quantity or stock["on_hand"] < shipped:
                raise DomainError("Inventory reservation inconsistent; contact operations")
            tx.update("inventory", key, {"$inc": {"reserved": -quantity, "on_hand": -shipped}})
    when = at or timestamp()
    if not tx.update("orders", {"id": order_id, "version": data.version},
                     {"$set": {"status": target, "updated_at": when}, "$inc": {"version": 1}}):
        raise DomainError("Order has changed. Refresh and retry.")
    event(tx, actor, "ORDER_STATUS", f"{order['order_no']}: {order['status']} → {target}", order_id, when)


def adjust_stock(tx, warehouse, product, adjustment, actor):
    key = dict(warehouse_id=warehouse, product_id=product)
    stock = tx.one("inventory", key)
    if not stock or stock["on_hand"]+adjustment.quantity < stock["reserved"]:
        raise DomainError("Stock location not found or adjustment would consume reserved units")
    tx.update("inventory", key, {"$inc": {"on_hand": adjustment.quantity}})
    event(tx, actor, "STOCK_ADJUSTED", f"{warehouse}/{product}: {adjustment.quantity:+d} units; {adjustment.reason.strip()}")


def order_detail(tx, order_id):
    order = tx.one("orders", {"id": order_id})
    if not order:
        raise DomainError("Order not found", 404)
    order["warehouse"] = tx.one("warehouses", {"id": order["warehouse_id"]})["name"]
    for line in order["items"]:
        product = tx.one("products", {"id": line["product_id"]})
        line.update(name=product["name"], sku=product["sku"])
    order["events"] = tx.find("events", {"order_id": order_id},
                             ["event_type", "detail", "created_at"], [("created_at", -1)])
    order["allowed_transitions"] = sorted(TRANSITIONS[order["status"]])
    return order


def inventory_rows(tx, warehouse="", low=False, q=""):
    products = {p["id"]: p for p in tx.find("products")}
    warehouses = {w["id"]: w["name"] for w in tx.find("warehouses")}
    rows = []
    for row in tx.find("inventory", {"warehouse_id": warehouse} if warehouse else {}):
        p = products[row["product_id"]]
        row.update(sku=p["sku"], name=p["name"], category=p["category"],
                   warehouse=warehouses[row["warehouse_id"]], available=row["on_hand"]-row["reserved"])
        if low and row["available"] > row["reorder_point"]:
            continue
        if q.strip() and q.strip().lower() not in (row["name"]+" "+row["sku"]).lower():
            continue
        rows.append(row)
    return sorted(rows, key=lambda r: (r["warehouse"], r["name"]))


def dashboard(tx):
    from collections import Counter
    today = datetime.now(timezone.utc).date()
    start = timestamp(datetime.combine(today-timedelta(days=6), datetime.min.time(), timezone.utc))
    rows = tx.find("orders", {"created_at": {"$gte": start}}, ["status", "total_minor", "created_at"])
    statuses = Counter(row["status"] for row in rows)
    trend = Counter(row["created_at"][:10] for row in rows)
    return {"total": len(rows), "open_orders": statuses["CONFIRMED"]+statuses["PICKING"],
            "in_transit": statuses["SHIPPED"], "delivered": statuses["DELIVERED"],
            "order_value": sum(row["total_minor"] for row in rows if row["status"] != "CANCELLED"),
            "low_stock": len(inventory_rows(tx, low=True)),
            "trend": [{"day": (today-timedelta(days=i)).isoformat(),
                       "count": trend[(today-timedelta(days=i)).isoformat()]} for i in range(6,-1,-1)],
            "status": [{"status": k, "count": v} for k,v in sorted(statuses.items())]}
