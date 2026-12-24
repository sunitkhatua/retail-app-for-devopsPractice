"""Native MongoDB document access. Each service owns its database."""
from contextlib import contextmanager
from collections import Counter
from threading import Lock


def index(*fields, unique=False, **options):
    return ([(field, 1) if isinstance(field, str) else field for field in fields],
            {"unique": unique, **options})


SCHEMA = {
    "users": [index("id", unique=True), index("email", unique=True)],
    "sessions": [index("token_hash", unique=True), index("expires_at_dt", expireAfterSeconds=0)],
    "warehouses": [index("id", unique=True), index("name")],
    "products": [index("id", unique=True), index("sku", unique=True), index("name")],
    "inventory": [index("warehouse_id", "product_id", unique=True)],
    "orders": [index("id", unique=True), index("order_no", unique=True),
               index("status", ("created_at", -1)), index(("created_at", -1), ("id", -1)),
               index("warehouse_id", ("created_at", -1)), index(("updated_at", -1))],
    "events": [index("id", unique=True), index("order_id", ("created_at", -1)),
               index(("created_at", -1), ("id", -1))],
}


class Database:
    def __init__(self, uri, name):
        if not uri.startswith(("mongodb://", "mongodb+srv://")):
            raise ValueError("A MongoDB connection URI is required")
        self.uri, self.name = uri, name
        self._client = None
        self._lock = Lock()

    @property
    def client(self):
        with self._lock:
            if self._client is None:
                from pymongo import MongoClient
                self._client = MongoClient(self.uri, serverSelectionTimeoutMS=5000,
                                           connectTimeoutMS=5000, appname=self.name)
            return self._client

    @property
    def database(self):
        return self.client[self.name]

    def initialize(self, collections=None):
        hello = self.client.admin.command("hello")
        if not (hello.get("setName") or hello.get("msg") == "isdbgrid"):
            raise RuntimeError("MongoDB transactions require a replica set or sharded cluster")
        from pymongo.errors import CollectionInvalid
        for name, indexes in (collections if collections is not None else SCHEMA).items():
            try:
                self.database.create_collection(name)
            except CollectionInvalid:
                pass
            for keys, options in indexes:
                self.database[name].create_index(keys, **options)

    def ready(self, *collections):
        self.client.admin.command("ping")
        existing = set(self.database.list_collection_names())
        if not set(collections).issubset(existing):
            raise RuntimeError("Database collections not initialized")

    @contextmanager
    def transaction(self, write=False):
        # Read-only calls use a session; production writes use run for retries.
        from pymongo.read_concern import ReadConcern
        from pymongo.write_concern import WriteConcern
        with self.client.start_session() as session:
            if write:
                with session.start_transaction(read_concern=ReadConcern("snapshot"),
                                               write_concern=WriteConcern("majority")):
                    yield Session(self.database, session)
            else:
                yield Session(self.database, session)

    def run(self, callback):
        """Retry transient transactions and concurrent unique-key insert races.

        Callbacks must contain only database effects (no network sends).
        """
        from pymongo.errors import DuplicateKeyError
        from pymongo.read_concern import ReadConcern
        from pymongo.write_concern import WriteConcern
        from pymongo.read_preferences import ReadPreference
        for attempt in range(4):
            try:
                with self.client.start_session() as session:
                    return session.with_transaction(
                        lambda s: callback(Session(self.database, s)),
                        read_concern=ReadConcern("snapshot"),
                        write_concern=WriteConcern("majority"),
                        read_preference=ReadPreference.PRIMARY)
            except DuplicateKeyError:
                if attempt == 3:
                    raise



    def claim_queue_message(self, query, changes):
        from pymongo import ReturnDocument
        from pymongo.write_concern import WriteConcern

        collection = self.database["message_queue"].with_options(
            write_concern=WriteConcern("majority")
        )

        return collection.find_one_and_update(
            query,
            changes,
            sort=[("created_at", 1), ("id", 1)],
            projection={"_id": 0},
            return_document=ReturnDocument.AFTER
        )

    def claim_queue_messages(self, query, changes, limit):
        import logging
        from uuid import uuid4
        from pymongo import UpdateOne
        from pymongo.read_concern import ReadConcern
        from pymongo.read_preferences import ReadPreference
        from pymongo.write_concern import WriteConcern

        collection = self.database["message_queue"].with_options(
            write_concern=WriteConcern("majority"),
            read_concern=ReadConcern("majority"),
            read_preference=ReadPreference.PRIMARY
        )

        sort_order = [("created_at", 1), ("id", 1)]

        candidates = list(
            collection.find(
                query,
                {"_id": 0, "id": 1}
            ).sort(sort_order).limit(limit)
        )

        if not candidates:
            return []

        tokens = {}
        operations = []

        for candidate in candidates:
            event_id = candidate["id"]
            token = str(uuid4())

            tokens[event_id] = token

            conditional_query = {
                **query,
                "id": event_id
            }

            update = {
                **changes,
                "$set": {
                    **changes["$set"],
                    "lease_token": token
                }
            }

            operations.append(
                UpdateOne(conditional_query, update)
            )

        bulk_error = None

        try:
            result = collection.bulk_write(
                operations,
                ordered=False
            )

            if result.matched_count == 0:
                return []

        except Exception as exc:
            bulk_error = exc

        # Read only messages owned by this claim attempt.
        claimed = list(
            collection.find(
                {
                    "id": {"$in": list(tokens)},
                    "status": "SENDING",
                    "lease_token": {
                        "$in": list(tokens.values())
                    }
                },
                {"_id": 0}
            ).sort(sort_order)
        )

        claimed = [
            row for row in claimed
            if row["lease_token"] == tokens[row["id"]]
        ]

        if bulk_error is not None:
            logging.getLogger(__name__).warning(
                "Bulk claim error_type=%s confirmed=%s",
                type(bulk_error).__name__,
                len(claimed)
            )

            if not claimed:
                raise bulk_error

        return claimed

    def finish_queue_message(self, query, changes):
        from pymongo.write_concern import WriteConcern

        collection = self.database["message_queue"].with_options(
            write_concern=WriteConcern("majority")
        )

        result = collection.update_one(query, changes)

        return result.matched_count == 1

    def finish_queue_messages(self, updates):
        from pymongo import UpdateOne
        from pymongo.write_concern import WriteConcern

        if not updates:
            return 0

        collection = self.database["message_queue"].with_options(
            write_concern=WriteConcern("majority")
        )

        operations = [
            UpdateOne(query, changes)
            for query, changes in updates
        ]

        result = collection.bulk_write(
            operations,
            ordered=False
        )

        return result.matched_count

    def close(self):
        if self._client is not None:
            self._client.close()


class Session:
    def __init__(self, database, session):
        self.database, self.session = database, session

    def one(self, collection, query=None, fields=None, sort=None):
        rows = self.find(collection, query, fields, sort, limit=1)
        return rows[0] if rows else None

    def find(self, collection, query=None, fields=None, sort=None, skip=0, limit=0):
        projection = {"_id": 0}
        if fields is not None:
            projection.update({key: 1 for key in fields})
        cursor = self.database[collection].find(query or {}, projection, session=self.session)
        if sort:
            cursor = cursor.sort(sort)
        if skip:
            cursor = cursor.skip(skip)
        if limit:
            cursor = cursor.limit(limit)
        return list(cursor)

    def count(self, collection, query=None):
        return self.database[collection].count_documents(query or {}, session=self.session)

    def insert(self, collection, document):
        self.database[collection].insert_one(dict(document), session=self.session)

    def update(self, collection, query, changes, upsert=False):
        result = self.database[collection].update_one(query, changes, upsert=upsert, session=self.session)
        return bool(result.matched_count or result.upserted_id is not None)

    def update_many(self, collection, query, changes):
        return self.database[collection].update_many(query, changes, session=self.session).modified_count

    def delete(self, collection, query):
        return self.database[collection].delete_many(query, session=self.session).deleted_count

    def groups(self, collection, *fields, query=None):
        pipeline = [{"$match": query or {}},
                    {"$group": {"_id": {field: "$"+field for field in fields}, "count": {"$sum": 1}}}]
        rows = self.database[collection].aggregate(pipeline, session=self.session)
        return sorted([dict(row["_id"], count=row["count"]) for row in rows],
                      key=lambda row: tuple(str(row[field]) for field in fields))
