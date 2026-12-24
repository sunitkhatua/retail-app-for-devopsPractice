"""Test-only document repository double; never imported by application code.

Set MONGODB_TEST_URI to execute the same tests against a real replica set.
Only randomly generated retailflow_test_* databases are then created/dropped.
"""
from collections import Counter
from contextlib import contextmanager
from copy import deepcopy
import os
import re
from threading import RLock
import uuid
from app.db import Database, SCHEMA


def matches(row, query):
    for key, value in (query or {}).items():
        if key == "$or":
            if not any(matches(row, q) for q in value):
                return False
            continue
        actual = row.get(key)
        if isinstance(value, dict):
            for op, expected in value.items():
                if op == "$in" and actual not in expected: return False
                if op == "$gte" and (actual is None or actual < expected): return False
                if op == "$gt" and (actual is None or actual <= expected): return False
                if op == "$lte" and (actual is None or actual > expected): return False
                if op == "$regex" and not re.search(expected, str(actual), re.I if value.get("$options")=="i" else 0): return False
                if op == "$type" and expected=="string" and not isinstance(actual,str): return False
                if op not in ("$in","$gte","$gt","$lte","$regex","$options","$type"):
                    raise AssertionError(f"Unsupported test predicate: {op}")
        elif actual != value:
            return False
    return True


class MemoryDatabase:
    def __init__(self):
        self.rows={}
        self.indexes={}
        self.lock=RLock()

    def initialize(self, collections=None):
        for collection, indexes in (collections if collections is not None else SCHEMA).items():
            self.rows.setdefault(collection,[])
            self.indexes[collection]=indexes

    def ready(self,*collections):
        if not set(collections).issubset(self.rows):
            raise RuntimeError("Collections not initialized")

    @contextmanager
    def transaction(self,write=False):
        with self.lock:
            backup=deepcopy(self.rows) if write else None
            try:
                yield MemorySession(self)
            except BaseException:
                if write: self.rows=backup
                raise

    def run(self,callback):
        with self.transaction(write=True) as tx:
            return callback(tx)

    def close(self):
        pass

    def claim_queue_message(self, query, changes):
        def claim_message(tx):
            row = tx.one(
                "message_queue",
                query,
                sort=[("created_at", 1), ("id", 1)]
            )

            if row is None:
                return None

            tx.update(
                "message_queue",
                {"id": row["id"]},
                changes
            )

            return tx.one(
                "message_queue",
                {"id": row["id"]}
            )

        return self.run(claim_message)

    def claim_queue_messages(self, query, changes, limit):

        def claim_batch(tx):
            candidates = tx.find(
                "message_queue",
                query,
                fields=["id"],
                sort=[("created_at", 1), ("id", 1)],
                limit=limit
            )

            claimed = []

            for candidate in candidates:
                event_id = candidate["id"]

                update = {
                    **changes,
                    "$set": {
                        **changes["$set"],
                        "lease_token": str(uuid.uuid4())
                    }
                }

                if tx.update(
                    "message_queue",
                    {**query, "id": event_id},
                    update
                ):
                    claimed.append(
                        tx.one(
                            "message_queue",
                            {"id": event_id}
                        )
                    )

            return claimed

        return self.run(claim_batch)

    def finish_queue_message(self, query, changes):
        return self.run(
            lambda tx: tx.update(
                "message_queue",
                query,
                changes
            )
        )

    def finish_queue_messages(self, updates):
        return self.run(
            lambda tx: sum(
                tx.update("message_queue", query, changes)
                for query, changes in updates
            )
        )


class MemorySession:
    def __init__(self, db):
        self.db=db

    def find(self,collection,query=None,fields=None,sort=None,skip=0,limit=0):
        rows=[deepcopy(x) for x in self.db.rows[collection] if matches(x,query)]
        for key,direction in reversed(sort or []):
            rows.sort(key=lambda r:r.get(key),reverse=direction==-1)
        rows=rows[skip:skip+limit] if limit else rows[skip:]
        if fields is not None:
            rows=[{k:r[k] for k in fields if k in r} for r in rows]
        return rows

    def one(self,collection,query=None,fields=None,sort=None):
        rows=self.find(collection,query,fields,sort,limit=1)
        return rows[0] if rows else None

    def count(self,collection,query=None):
        return len(self.find(collection,query))

    def validate(self,collection,document,ignore=None):
        for keys,options in self.db.indexes[collection]:
            if not options.get("unique"): continue
            partial=options.get("partialFilterExpression")
            if partial and not matches(document,partial): continue
            for row in self.db.rows[collection]:
                if row is ignore or (partial and not matches(row,partial)): continue
                if all(row.get(key)==document.get(key) for key,_ in keys):
                    raise AssertionError(f"Duplicate unique key {collection}: {keys}")

    def insert(self,collection,document):
        self.validate(collection,document)
        self.db.rows[collection].append(deepcopy(document))

    def updated(self,row,changes,insert=False):
        row=deepcopy(row)
        if insert: row.update(deepcopy(changes.get("$setOnInsert",{})))
        row.update(deepcopy(changes.get("$set",{})))
        for key,delta in changes.get("$inc",{}).items():
            row[key]=row.get(key,0)+delta
        return row

    def update(self,collection,query,changes,upsert=False):
        for i,row in enumerate(self.db.rows[collection]):
            if matches(row,query):
                updated=self.updated(row,changes)
                self.validate(collection,updated,row)
                self.db.rows[collection][i]=updated
                return True
        if upsert:
            self.insert(collection,self.updated({k:v for k,v in query.items() if not isinstance(v,dict)},changes,True))
            return True
        return False

    def update_many(self,collection,query,changes):
        count=0
        for i,row in enumerate(self.db.rows[collection]):
            if matches(row,query):
                updated=self.updated(row,changes)
                self.validate(collection,updated,row)
                self.db.rows[collection][i]=updated
                count+=1
        return count

    def delete(self,collection,query):
        before=len(self.db.rows[collection])
        self.db.rows[collection]=[r for r in self.db.rows[collection] if not matches(r,query)]
        return before-len(self.db.rows[collection])

    def groups(self,collection,*fields,query=None):
        counts=Counter(tuple(row[k] for k in fields) for row in self.find(collection,query))
        return [dict(zip(fields,key),count=value) for key,value in sorted(counts.items())]


def make_test_db():
    uri=os.getenv("MONGODB_TEST_URI")
    return Database(uri,"retailflow_test_"+uuid.uuid4().hex) if uri else MemoryDatabase()


def cleanup(db):
    if isinstance(db,Database):
        assert db.name.startswith("retailflow_test_")
        try:
            db.client.drop_database(db.name)
        finally:
            db.close()
    else:
        db.close()
