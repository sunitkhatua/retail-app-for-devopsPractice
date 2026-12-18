# RetailFlow Enterprise — DevOps practical challenges

You are the DevOps/SRE engineer. The source code is the developer team's handoff.
Implement the infrastructure, pipeline and operating model yourself. The following
are desired outcomes, not prewritten solutions.

## Foundation: CI, packaging, artifacts

- Create a branching and pull-request strategy for the monorepo. Decide when to build each component and how to share Python modules safely.
- Run Python regression tests and React build in CI. Import Python coverage and configure SonarQube quality gates. Establish a strategy for JavaScript coverage and linting.
- Produce separately versioned images for frontend, APIs and workers. Consider multi-stage builds, minimal base images, non-root execution, reproducibility and image scanning.
- Push immutable artifacts to a private registry. Promote the same tested image digests across dev, staging and production.
- Configure self-hosted runners for private-network resources. Separate build identity from production deploy identity.

## Runtime and network

- Design private VNet/VPC subnets, routes, security groups, DNS, private registry and database access.
- Deploy three service-owned MongoDB databases on transaction-capable replica sets with persistent storage, least-privilege users, backups and restore drills.
- Deploy Kafka with multiple partitions; set replication and retention appropriate to your lab.
- Deploy Kafdrop with restricted access. Inspect source topic, dead-letter topic, actual consumer group and partition offsets.
- Deploy React and the three APIs as separate workloads. Deploy four workers independently. Configure secrets, service discovery, ingress, TLS and service-to-service authorization.
- Implement readiness/liveness, resource limits, scaling, rolling updates, controlled worker shutdown and graceful termination. Consider partition count and consumer group scaling limits.
- Build monitoring for queue age, retries, dead letters, DB connectivity, HTTP 5xx/latency, Kafka lag, CPU/memory, pod restart, disk and DB capacity. Route alerts with actionable runbooks.

## Incident exercises

| Incident you introduce | Observable expected behavior / evidence to collect |
|---|---|
| Stop upstream publisher | Upstream accepts requests; queue PENDING grows; no broker traffic for those events. |
| Kafka broker unavailable | Publish failures logged; upstream transitions RETRY and potentially DEAD. |
| Stop core consumer | Kafka consumer lag grows; upstream continues publishing. |
| Start multiple consumers | Partitions redistribute; database receipts remain unique. |
| Redeliver identical event | Consumer deduplicates event ID; no second stock reservation/order. |
| Submit new event reusing external ID | Core business duplicate rejected; durable DLQ item. |
| Inject invalid JSON/schema version into Kafka using a producer | Core stores rejection; DLQ publisher publishes a rejection event. |
| Request more stock than available | Kafka input valid but business order rejected; no partial stock changes. |
| Stop core MongoDB | Consumer cannot commit database transaction and exits; offsets should not advance for unprocessed events. |
| Kill publisher between broker acknowledgement and queue completion | Lease expires; duplicate publishing possible; core protects order state. |
| Stop HTTP delivery worker | Core still processes Kafka; downstream outbox grows. |
| Set downstream failure mode unavailable | Delivery attempts retry; after limit DEAD items remain for intervention. |
| Set downstream failure mode reject | Contract failure is terminal; no endless retry loop. |
| Repair downstream, replay DEAD delivery | Existing event ID retried; receiver returns idempotent acknowledgement. |
| Change core order status while downstream offline | Reconciliation shows lagging versions; after delivery it matches. |
| Send an older snapshot after a newer version | Downstream receipt STALE; latest projection remains newer. |
| Simulate bad service token | Downstream returns 401; delivery becomes DEAD. Rotate token correctly. |
| Misconfigure Kafka listener / DNS / TLS | Diagnose through producer/consumer logs and broker access. |
| CPU/memory saturation | Observe latency, restarts, consumption rate and backlog. |
| Failed health check during rollout | New revision should not receive traffic; demonstrate rollout recovery. |
| Registry authentication or image pull failure | Diagnose workload event and restore image access. |
| Attempt direct database modification | Reconcile mismatched state; demonstrate why governed API/data repair is necessary. |
| MongoDB primary failover | Observe transaction retry, worker recovery, replication health and absence of duplicate orders. |
| Break MongoDB replica-set discovery or credentials | Diagnose readiness, DNS, TLS, authentication and driver connectivity without exposing passwords. |
| Restore MongoDB backup | Validate orders, inbox/outbox consistency and consumer offset replay strategy. |

Do not perform disruption against real customer infrastructure. All exercises belong in an isolated non-production lab.

## Evidence portfolio

For each exercise, retain a short incident timeline, hypothesis, troubleshooting commands, relevant logs/metrics, root cause, fix, rollback strategy and prevention. Include before/after evidence for queue depths and consumer lag. Build a dashboard and demonstrate a release from commit through scanning, immutable image promotion, staging validation, production approval, deployment and rollback.

## Scope decisions to make independently

- Single repo vs multiple repos; per-component build triggers and artifact versioning.
- VM-hosted vs Kubernetes-hosted Kafka; managed vs self-managed MongoDB.
- Database migrations and release ordering.
- Network policies, mTLS or API token rotation, secrets management.
- Autoscaling strategy and ownership of persistent vs stateless workloads.
- Backup recovery targets, alert thresholds, retention and SLOs.
- Safe replay authorization and business data correction procedures.

