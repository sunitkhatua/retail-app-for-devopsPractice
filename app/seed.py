"""CLI for initial schema, fictional sample data and local account creation."""
import argparse
import getpass
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

from app.config import Settings
from app.db import SCHEMA
from integration.schema import CORE_SCHEMA
from app.domain import NewOrder, Status, Transition, create_order, move_order
from app.security import hash_password, timestamp

WAREHOUSES = [("wh-east","East Fulfilment Centre","Kolkata"),("wh-north","Northern Distribution","Delhi"),
              ("wh-south","Southern Logistics Hub","Bengaluru")]
PRODUCTS = [
    ("p01","GR-1001","Basmati Rice 5 kg","Grocery",58000),
    ("p02","GR-1002","Darjeeling Black Tea 250 g","Grocery",34000),
    ("p03","FR-1003","Mixed Citrus Box","Fresh",25000),
    ("p04","GR-1004","Organic Lentils 1 kg","Grocery",18500),
    ("p05","HH-1005","Laundry Liquid 2 L","Household",49500),
    ("p06","DR-1006","Oat Beverage 1 L","Drinks",16000),
    ("p07","HH-1007","Kitchen Cleaning Kit","Household",64900),
    ("p08","FR-1008","Seasonal Vegetable Basket","Fresh",42000),
    ("p09","PC-1009","Gentle Hand Wash","Personal care",21000),
    ("p10","DR-1010","Sparkling Water 6 Pack","Drinks",27000),
    ("p11","GR-1011","Whole Wheat Pasta 500 g","Grocery",13500),
    ("p12","PC-1012","Cotton Towel Set","Personal care",89900),
]
CUSTOMERS = ["Aarav Mehta","Mira Roy","Nila Sen","Esha Patel","Rohan Das","Kabir Saha",
             "Westbridge Market","Blue River Stores","Maple Corner Grocery","Harbour Retail",
             "Northlight Foods","Aditi Rao","Riya Bose","Ishan Kapoor","Ivy & Co."]


def add_user(tx, email, name, role, password):
    normalized = email.strip().lower()
    if "@" not in normalized or len(normalized) > 254:
        raise ValueError("Provide a valid email")
    if tx.one("users", {"email": normalized}):
        raise ValueError("Account already exists")
    if len(password) < 12 or len(password) > 256:
        raise ValueError("Password must have 12–256 characters")
    user = uuid.uuid4().hex
    tx.insert("users", dict(id=user, email=normalized, name=name.strip(),
                            password_hash=hash_password(password), role=role, created_at=timestamp()))
    return user


def seed_catalog(tx):
    for wid, name, city in WAREHOUSES:
        tx.update("warehouses", {"id": wid}, {"$setOnInsert": dict(id=wid, name=name, city=city)}, upsert=True)
    for pid, sku, name, category, price in PRODUCTS:
        tx.update("products", {"id": pid}, {"$setOnInsert": dict(id=pid, sku=sku, name=name,
                  category=category, price_minor=price)}, upsert=True)
    rng = random.Random(12)
    for w in WAREHOUSES:
        for p in PRODUCTS:
            key = dict(warehouse_id=w[0], product_id=p[0])
            tx.update("inventory", key, {"$setOnInsert": dict(**key, on_hand=rng.randint(30,500),
                      reserved=0, reorder_point=40)}, upsert=True)


def seed_orders(tx, user):
    if tx.count("orders"):
        return 0
    rng = random.Random(42)
    now = datetime.now(timezone.utc)
    count = 100
    for i in range(count):
        warehouse = rng.choice(WAREHOUSES)[0]
        available = [dict(product_id=p["product_id"], available=p["on_hand"]-p["reserved"])
                     for p in tx.find("inventory", {"warehouse_id":warehouse},sort=[("product_id",1)])
                     if p["on_hand"]-p["reserved"]>=2]
        if not available:
            continue
        items = rng.sample(available, min(len(available), rng.randint(1,4)))
        body = NewOrder(customer=rng.choice(CUSTOMERS),warehouse_id=warehouse,
                        channel=rng.choice(["Online","Store","Wholesale"]),
                        items=[{"product_id":p["product_id"],"quantity":rng.randint(1,min(5,p["available"]))} for p in items])
        created = now-timedelta(minutes=rng.randint(20, 6*24*60))
        order_id = create_order(tx, body, user, timestamp(created))
        target = rng.choices(["CONFIRMED","PICKING","SHIPPED","DELIVERED","CANCELLED"],[20,20,20,35,5])[0]
        route = ["PICKING","SHIPPED","DELIVERED"]
        targets = ["CANCELLED"] if target=="CANCELLED" else route[:route.index(target)+1] if target in route else []
        for version, status in enumerate(targets, start=1):
            move_order(tx, order_id, Transition(status=Status(status),version=version), user,
                       timestamp(created+timedelta(minutes=version*5)))
    return tx.count("orders")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--email")
    parser.add_argument("--name", default="Operations Admin")
    parser.add_argument("--role", default="admin", choices=["admin","operator","viewer"])
    parser.add_argument("--demo", action="store_true", help="Create fictional sample orders and stock")
    args = parser.parse_args()
    db = Settings.from_env().database()
    db.initialize({**SCHEMA, **CORE_SCHEMA})
    if args.demo and not args.email:
        parser.error("--demo requires --email")
    if not args.email:
        print("Database schema initialized.")
        return
    password = os.getenv("RETAILFLOW_INITIAL_PASSWORD") or getpass.getpass("New account password (12+ characters): ")
    user = db.run(lambda tx: add_user(tx,args.email,args.name,args.role,password))
    if args.demo:
        db.run(seed_catalog)
        count = db.run(lambda tx: seed_orders(tx,user))
        print(f"Demo orders created: {count}")
    print(f"Created {args.role} account {args.email}; database ready.")


if __name__ == "__main__":
    main()
