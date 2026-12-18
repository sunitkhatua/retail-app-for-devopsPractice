# RetailFlow Enterprise — MongoDB edition

Application source only. Original fictional supply-chain application designed for a DevOps engineer to own all build, release, infrastructure, networking, monitoring and security integration.

## Architecture

    React operations console
            |
            | REST, same-origin session
            v
    CORE API  <----- upstream/downstream proxy calls -----> separate service APIs
       |                                                       |
       |                                                    User controls
       v
    CORE MongoDB <--- core consumer ------ Kafka orders topic <--- upstream publisher
       |                                  ^                        |
       |                                  |                   UPSTREAM MongoDB
       |                                  |                        ^
       |                              Kafdrop                 UPSTREAM API
       |
       +-- transactional HTTP outbox --> delivery worker --> DOWNSTREAM API
       |                                                        |
       |                                                        v
       |                                                   DOWNSTREAM MongoDB
       |
       +-- rejected inbox --> durable DLQ outbox --> DLQ publisher --> Kafka DLQ topic

The portal calls the core API; it does not receive the upstream/downstream service API tokens. Each backend owns its own MongoDB database and collections. The React UI and public API/event contracts remain unchanged. Use PyMongo with a transaction-capable MongoDB deployment (replica set or sharded cluster). No relational database or SQL driver is needed.

### Independently runnable application processes

| Component | Application entry point |
|---|---|
| React UI | frontend (Vite React source) |
| Upstream order API | upstream.main:app |
| Upstream Kafka publisher | python -m upstream.worker |
| Core order operations API | app.main:app |
| Core Kafka consumer | python -m integration.consumer |
| Core downstream delivery worker | python -m integration.delivery |
| Core dead-letter publisher | python -m integration.dlq_worker |
| Downstream receiving API | downstream.main:app |

Kafka brokers, Kafdrop, databases, frontend hosting and related infrastructure are **not included**. Kafdrop is used for Kafka message and consumer-group inspection; the upstream publisher sends events to Kafka.

## Data lifecycle and reliability

1. Upstream API accepts a fictional customer order with an external order ID. It writes the order and its Kafka outbox record in one transaction. HTTP 202 means accepted for asynchronous publishing, not published.
2. The upstream publisher leases due outbox records and sends versioned JSON events to Kafka with the external order ID as the partition key. It marks a record SENT only after broker acknowledgement.
3. The core consumer uses a consumer group, disables automatic commits, validates message contracts, and writes a durable inbox record. It deduplicates both Kafka positions and event IDs.
4. Business processing reserves available stock, inserts the order and upstream-to-core mapping, and creates a downstream snapshot outbox record in the same database transaction. Rejected payloads or invalid business orders create an inbox rejection and a durable Kafka DLQ record. The consumer commits offsets after the database transaction.
5. A separate worker fetches committed snapshot records from the database and POSTs them to the downstream API, with service credentials, correlation ID and event ID as idempotency key. It checks the acknowledgement before marking delivery SENT.
6. The downstream API persists its own receipt ledger and latest order projection. Duplicate deliveries return the prior outcome; stale versions do not overwrite newer state. A changed payload using an existing event ID is rejected.
7. When an operator changes a core order status (picking, shipping, delivery or cancellation), a new versioned snapshot is committed in the core outbox.
8. Reconciliation compares core and downstream status/version for up to 200 recent external orders. NOT_IN_SAMPLE is not proof of absence: the downstream API results are bounded.

These are **at-least-once** delivery semantics, not exactly-once transport. A crash after broker/receiver acceptance but before queue status update can redeliver an event; idempotency protects business state. A crashed worker lease becomes recoverable. If Kafka processing or offset commit fails unexpectedly, the core consumer exits instead of skipping later offsets; orchestrate restarts. Duplicate events are logged, while the durable inbox stores the first applied/rejected receipt. Business rejections go to DLQ; the same rejected event ID cannot be reprocessed as new business data. Correct the payload/business condition and submit a new upstream order/event under a deliberate correction procedure.

## Source layout

    retailflow_mongodb/
      frontend/
        src/
          App.jsx
          api.js
          components.jsx
          pages/Operations.jsx
          pages/Integration.jsx
          styles.css
        package.json
        vite.config.js
        index.html
      upstream/           independent order API, publisher and event simulator
      app/                core API, domain, database, authentication, seed
      integration/        contracts, inbox, consumer, queues, delivery, DLQ and portal
      downstream/         independent receiving API and receipt ledger
      contracts/          versioned JSON Schemas and example Kafka event
      tests/              application-owned automated tests
      requirements*.txt
      README.md
      LAB_SCENARIOS.md

## Application dependencies

Python 3.12+, FastAPI, Uvicorn, Pydantic, HTTPX, confluent-kafka and PyMongo 4.x. React 19, Vite, Node.js compatible with Vite 7 (e.g. Node.js 22.12+). Python core versions are recorded in requirements; Kafka, PyMongo and npm packages require dependency resolution. No lockfile has been generated in this environment. Review and lock dependencies as part of your build work.

## MongoDB persistence design

| Database (default) | Collections | Ownership |
|---|---|---|
| `retailflow_upstream` | purchase_orders, message_queue | Order capture and Kafka publishing |
| `retailflow_core` | users, sessions, warehouses, products, inventory, orders, events, inbox, external_orders, message_queue | Business processing and delivery |
| `retailflow_downstream` | received_orders, delivery_receipts | Receiving API and projection |

Orders embed line items in an array; source events, outbox payloads and downstream projections store native BSON documents rather than serialized JSON strings. Wire messages remain JSON. Unique indexes enforce order IDs, external order IDs, event IDs and Kafka topic/partition/offset deduplication. Compound indexes support queue state, time and trace lookups. Session expiration uses a BSON datetime TTL index, with application-side expiry enforcement.

A transaction reserves inventory, creates the order and records the outbox before the worker sends anything. The driver retries transient transactions; callbacks contain no external network calls. When business validation fails, all changes are aborted, then a new transaction records the rejected inbox receipt and DLQ outbox. Downstream delivery receipts and latest order projections are committed together. Inventory updates and queue leasing participate in transactions so concurrent writes to the same document conflict and retry rather than oversell or double-claim.

Choose separate credentials/least-privilege database access per service. For local development all three logical databases can share a MongoDB replica set. A standalone mongod will not support these multi-document transactions. Configure a local replica set named rs0 (a single member is sufficient for an isolated learning lab, not high availability), or supply a transaction-capable cluster URI. Use a recent supported MongoDB version (for example MongoDB 8.0). Provision storage, authentication, replica topology, failover, backups, TLS and monitoring yourself. See [MongoDB transaction deployment considerations](https://www.mongodb.com/docs/manual/core/transactions-production-consideration/).

The database initializer creates collections and indexes, not the MongoDB infrastructure. It can be run again safely. It does not migrate existing data from an earlier edition; this archive starts with new databases. Application validation enforces business invariants; consider adding governed collection validation and migration controls for production. The dashboard and bounded portal views are designed for lab-sized datasets, not unbounded production analytics.

### Developer setup (WSL Ubuntu / Linux)

From the extracted project root, after you have installed Python, Node.js, and provisioned MongoDB:

    python3 -m venv .venv
    source .venv/bin/activate
    python -m pip install -r requirements-dev.txt

Set your connection URI (use your configured credentials and replica set name when applicable):

    export MONGODB_URI='mongodb://127.0.0.1:27017/?replicaSet=rs0'

This example is for an isolated local server only. Do not commit credentials or expose unauthenticated MongoDB.

Initialize databases and create a demo user:

    python -m integration.init_db all
    python -m app.seed --email admin@example.test --name "Operations Admin" --demo

The seed command prompts for a password (12+ characters). It creates a fictional catalog of 3 warehouses and 12 products, along with demo core orders. Seeded demo orders intentionally do not generate upstream or downstream traffic. The seeded catalog uses wh-east, wh-north and wh-south, and products p01 to p12. These IDs are used by the upstream simulator.

Environment variables must be set in each process's environment or inherited from a common configured shell. These are the application configuration contract; choose your own values and use a proper secret-management solution for real deployments.

| Variable | Used by | Default / meaning |
|---|---|---|
| MONGODB_URI | Shared fallback connection URI for all services | mongodb://127.0.0.1:27017/?replicaSet=rs0 |
| CORE_MONGODB_URI | Core API and core workers | Optional override of MONGODB_URI |
| UPSTREAM_MONGODB_URI | Upstream API & publisher | Optional override of MONGODB_URI |
| DOWNSTREAM_MONGODB_URI | Downstream API | Optional override of MONGODB_URI |
| CORE_MONGODB_DATABASE | Core | retailflow_core |
| UPSTREAM_MONGODB_DATABASE | Upstream | retailflow_upstream |
| DOWNSTREAM_MONGODB_DATABASE | Downstream | retailflow_downstream |
| KAFKA_BOOTSTRAP_SERVERS | All Kafka-connected workers | Required; comma-separated broker addresses |
| KAFKA_SOURCE_TOPIC | Upstream publisher and core consumer | retail.orders.v1 |
| KAFKA_DLQ_TOPIC | Core DLQ publisher | retail.orders.dlq.v1 |
| KAFKA_CONSUMER_GROUP | Core consumer | retailflow-core-v1 |
| KAFKA_SECURITY_PROTOCOL | Kafka workers | PLAINTEXT (local only); supports configured SASL/TLS |
| KAFKA_SASL_MECHANISM | Kafka workers | Optional |
| KAFKA_SASL_USERNAME | Kafka workers | Secret when SASL used |
| KAFKA_SASL_PASSWORD | Kafka workers | Secret when SASL used |
| KAFKA_SSL_CA_LOCATION | Kafka workers | Optional CA path |
| UPSTREAM_API_TOKEN | Upstream API, core portal, generator | Required service credential |
| DOWNSTREAM_API_TOKEN | Downstream API, core portal and HTTP worker | Required service credential |
| UPSTREAM_BASE_URL | Core portal and upstream generator | Required upstream API URL, e.g. http://127.0.0.1:8001 |
| DOWNSTREAM_BASE_URL | Core portal and HTTP delivery worker | Required downstream API URL, e.g. http://127.0.0.1:8002 |
| UPSTREAM_SOURCE_NAME | Upstream API | upstream-store |
| DOWNSTREAM_FAILURE_MODE | Downstream API | none / unavailable (503) / reject (422), lab-only |
| SECURE_COOKIES | Core API | false for HTTP local dev; true for HTTPS |
| SESSION_HOURS | Core API | 8 |
| RETAILFLOW_INITIAL_PASSWORD | Core seed CLI only | Optional injected initial password |
| CORE_DEV_URL | Local Vite development proxy | http://127.0.0.1:8000 |

For a local WSL session using your own already-running Kafka:

    export UPSTREAM_BASE_URL='http://127.0.0.1:8001'
    export DOWNSTREAM_BASE_URL='http://127.0.0.1:8002'
    export KAFKA_BOOTSTRAP_SERVERS='127.0.0.1:9092'
    read -rs -p "Upstream local token: " UPSTREAM_API_TOKEN; echo
    export UPSTREAM_API_TOKEN
    read -rs -p "Downstream local token: " DOWNSTREAM_API_TOKEN; echo
    export DOWNSTREAM_API_TOKEN

Use distinct strong random token values. Ensure services and their callers receive matching values. Configure Kafka advertised listeners and create both Kafka topics yourself. No broker startup commands or manifests are supplied.

Launch the following processes independently in configured terminals (or from your own deployment system). These are direct **application launch** commands, not deployment automation.

    python -m uvicorn app.main:app --port 8000
    python -m uvicorn upstream.main:app --port 8001
    python -m uvicorn downstream.main:app --port 8002
    python -m upstream.worker
    python -m integration.consumer
    python -m integration.delivery
    python -m integration.dlq_worker

From frontend/:

    npm install
    npm run dev

Visit the URL printed by Vite (normally http://127.0.0.1:5173). Sign in with the seeded account. Use Upstream Orders → Submit order. Refresh the Integration Hub to observe the event, core order and downstream snapshot. If using an external web host, use HTTPS and arrange same-origin /api, /health, /docs and /openapi.json routing to the core API. How to host and route the React build is your responsibility. The Vite proxy is only for local development.

### Kafka source simulator

When the upstream API is reachable, you can generate fictional traffic:

    python -m upstream.generator --count 50 --interval 0.2 --duplicates-every 5

This calls the upstream API (not Kafka directly), and uses fixed seedable catalog IDs. A repeated prefix/seed reuses external order IDs and exercises API idempotency. Large volumes eventually exhaust stock, demonstrating legitimate business rejection.

## Public API summary

All service APIs expose /docs, /openapi.json, /health/live, /health/ready and /metrics. Upstream and downstream application APIs require X-Service-Token. Core operational APIs require a database-backed user session; authenticated writes also require X-CSRF-Token. No service token is embedded in React.

| Service | Route | Purpose |
|---|---|---|
| Upstream | POST /api/orders | Capture order & enqueue Kafka publishing |
| Upstream | GET /api/orders | Publication status |
| Upstream | GET /api/orders/{external_id} | Source event and queue state |
| Upstream | GET /api/outbox | Queue summary |
| Upstream | POST /api/outbox/{event_id}/replay | Retry dead publishing records |
| Core | POST /api/auth/login | Session cookie |
| Core | GET /api/dashboard | Operational KPIs |
| Core | GET /api/orders | Core order search/pagination |
| Core | POST /api/orders | Manual core order, reserves stock & queues snapshot |
| Core | PATCH /api/orders/{id}/status | Version checked transition |
| Core | GET /api/inventory | Inventory |
| Core | POST /api/inventory/{wh}/{product}/adjust | Atomic stock adjustment |
| Core | GET /api/integration/summary | Durable DB queue/inbox counts |
| Core | GET /api/integration/inbox | Kafka receipt filter |
| Core | GET /api/integration/inbox/{receipt_id} | Inspect original payload |
| Core | GET /api/integration/outbox | Delivery queue filter |
| Core | POST /api/integration/outbox/{event_id}/replay | Retry dead queue record |
| Core | GET /api/integration/trace/{correlation_id} | End-to-end trace metadata |
| Core | GET /api/integration/reconciliation | Bounded comparison |
| Core | GET/POST /api/integration/upstream/orders | Server-side upstream proxy |
| Core | GET /api/integration/downstream/orders | Downstream projection proxy |
| Core | GET /api/integration/downstream/receipts | Downstream receipt proxy |
| Downstream | POST /api/shipments/events | Receive idempotent versioned snapshot |
| Downstream | GET /api/orders | Latest projections |
| Downstream | GET /api/receipts | Delivery receipt history |

## Observability contract

- Liveness is process-level. API readiness checks the owning MongoDB connection and required collections, not end-to-end Kafka delivery.
- Kafka workers are foreground processes with graceful stop handling. The consumer exits on unexpected processing failure to preserve offsets. Configure process supervision and decide worker health checks yourself.
- Structured API logs include request ID, duration, route and status. Worker logs include event/correlation IDs; consumer logs include topic, partition and offset.
- Prometheus-format metrics report request counters, database availability, DB queue states, inbox states and downstream receipt outcomes. Request counters are process-local; aggregate them correctly when scaling. DB gauges are shared state: avoid multiplying them by API replica count.
- No trace collector, Prometheus configuration, dashboards, alerts, exporters or operational policies are supplied.
- Delivery retry uses exponential backoff (2 to 300 seconds) up to seven attempts. Permanent HTTP client errors move directly to DEAD, while 408/425/429/5xx and transport errors are retried. Retry after repairing the cause. The downstream response must contain the matching event ID and a recognized outcome.
- Kafka lag and broker status must be measured from Kafka itself; inbox offsets alone are not broker consumer lag.

## Developer validation

    python -m unittest discover -v

    pytest -q --cov=app --cov=integration --cov=upstream --cov=downstream --cov-report=xml

All 33 migrated regression tests passed. The default regression suite uses an explicitly test-only in-memory document repository double and fake Kafka publisher, not a real MongoDB server. For meaningful persistence and concurrency validation, run the exact same suite with a disposable transaction-capable MongoDB test instance:

    export MONGODB_TEST_URI='mongodb://127.0.0.1:27017/?replicaSet=rs0'
    python -m unittest discover -v

The test factory creates randomly named `retailflow_test_*` databases and drops only those databases at teardown. Use a dedicated lab MongoDB deployment and test account with permissions to create, index and drop those temporary databases; never point tests at a production cluster. Passing default tests does not verify MongoDB behavior. PyMongo, a live MongoDB server and Kafka were unavailable in the authoring environment, so live database and broker interoperability remain unverified; React build/visual testing also remains unverified. Run real database tests, frontend build, broker integration, failover and recovery exercises before deploying. The application itself has no in-memory fallback.


## Production boundaries

This is a production-style learning system, not an already hardened retail deployment. It has no real payment processing or customer PII integration. Use only synthetic data. Build real migrations and data retention, robust SSO/MFA, distributed rate limiting, Kafka ACLs and schema compatibility policy, access control for raw inbox payloads and management endpoints, secrets rotation, TLS, backup/restore and disaster recovery. Add DLQ retention and governed business correction/reprocessing policies. The queue lease recovery can redeliver events; duplicates must remain safe. Test reconciliation on complete paginated datasets before treating it as an exhaustive business control. Failure simulation must never be enabled in a real release. Application scope is a modular monorepo; service packaging boundaries can be improved as part of your engineering work.

**Your assignment:** no Dockerfiles, container-compose configs, Kubernetes manifests, Helm, Terraform, registry configs, pipeline definitions, SonarQube config, cloud resources, ingress, monitoring configuration or deployment automation are included.
