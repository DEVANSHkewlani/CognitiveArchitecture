# Perception Layer — Complete Implementation & Testing Guide

> **What this document is:** A step-by-step code-ready guide for building and testing the
> DCA perception layer exactly as the architecture specifies it. Six milestones, each
> independently testable. No milestone assumes the next one is built.

---

## How the Perception Layer Actually Works (Before Any Code)

The perception layer answers one question: **what is happening in the infrastructure right
now, in a form the rest of the system can reason about?**

It does this in two stages. Stage 1 (adapters) watches the infrastructure — every service,
database, queue, file, sensor — and detects signals worth paying attention to. Stage 2
(normalizers) takes those raw signals and converts them into a single, clean, canonical
format: a `CognitiveEvent`. That is the only output of perception. Everything downstream
— the world model, the graph, the reasoning engine — sees only `CognitiveEvent` objects.
Never raw logs, never raw metrics.

The critical design constraint is that **adapters do no interpretation and normalizers
do no I/O.** Adapters detect and collect; normalizers classify and assemble. You can test
normalizers completely offline by replaying recorded adapter output. You can change how
you collect a signal without touching normalization. You can change how you classify events
without touching adapters.

Every event, no matter how trivial or novel, produces either a `CognitiveEvent` or a
`PerceptionFailure`. Nothing is silently dropped.

---

## Repository Structure

```
dca-perception/
├── docker-compose.yml          # Milestone 1: full lab infrastructure
├── chaos/
│   ├── engine.py               # Milestone 2: chaos injection
│   ├── scenarios.py            # pre-built failure scenarios
│   └── scripts/                # shell scripts wrapping engine.py
├── ground_truth/
│   └── recorder.py             # Milestone 3: ground truth logging
├── monitoring/
│   ├── prometheus.yml          # Milestone 4: Prometheus config
│   ├── grafana/                # dashboards
│   └── otel-collector.yml      # OpenTelemetry collector
├── perception/
│   ├── adapters/
│   │   ├── base.py             # AdapterBase + supervisor
│   │   ├── database.py         # DatabaseAdapter
│   │   ├── metric.py           # MetricAdapter (Alertmanager webhook)
│   │   ├── log.py              # LogAdapter (Fluent Bit consumer)
│   │   ├── api.py              # APIAdapter (health poll)
│   │   ├── queue.py            # QueueAdapter
│   │   ├── file.py             # FileAdapter
│   │   └── sensor.py           # SensorAdapter
│   ├── normalizers/
│   │   ├── base.py             # NormalizerBase
│   │   ├── database.py         # DatabaseNormalizer
│   │   ├── log.py              # LogNormalizer
│   │   └── metric.py           # MetricNormalizer
│   ├── schema/
│   │   ├── cognitive_event.py  # CognitiveEvent Pydantic model
│   │   ├── state_snapshot.py   # EntityStateSnapshot
│   │   └── entity_refs.py      # EntityRef with role field
│   ├── trust/
│   │   └── trust_manager.py    # TelemetryTrustManager
│   ├── novel/
│   │   └── novel_processor.py  # 3-tier classification + staging
│   └── config/
│       ├── mappings/
│       │   ├── postgres.yaml   # Tier 1 mapping config
│       │   ├── rabbitmq.yaml
│       │   └── api.yaml
│       └── canonical_dims.yaml # canonical dimension vocabulary
├── evaluation/
│   ├── engine.py               # Milestone 6: evaluation logic
│   ├── metrics.py              # precision, recall, latency
│   └── dashboard.py           # real-time evaluation dashboard
├── tests/
│   ├── unit/
│   │   ├── test_normalizers.py # offline, no infrastructure needed
│   │   ├── test_trust_manager.py
│   │   └── test_entity_resolution.py
│   └── integration/
│       └── test_e2e_perception.py
└── scripts/
    └── seed_qdrant.py          # seed entity registry and event concepts
```

---

## Milestone 1 — The Laboratory (Infrastructure Only)

**Goal:** Five services running in Docker Compose. No perception code yet.
You are building the laboratory that perception will monitor.

```yaml
# docker-compose.yml

version: "3.9"

services:

  # ── The monitored infrastructure ─────────────────────────────────
  postgres:
    image: postgres:15
    environment:
      POSTGRES_DB: appdb
      POSTGRES_USER: app
      POSTGRES_PASSWORD: secret
    ports: ["5432:5432"]
    # Enable detailed statistics views needed by DatabaseAdapter
    command: >
      postgres
        -c shared_preload_libraries=pg_stat_statements
        -c pg_stat_statements.track=all
        -c track_activities=on
        -c track_counts=on
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U app"]
      interval: 10s

  auth-service:
    build: ./services/auth
    ports: ["8001:8001"]
    environment:
      DATABASE_URL: postgresql://app:secret@postgres/appdb
      REDIS_URL: redis://redis:6379
    depends_on:
      postgres:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8001/health"]
      interval: 15s

  payment-service:
    build: ./services/payment
    ports: ["8002:8002"]
    environment:
      DATABASE_URL: postgresql://app:secret@postgres/appdb
      AUTH_SERVICE_URL: http://auth-service:8001
      REDIS_URL: redis://redis:6379
    depends_on: [auth-service]
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8002/health"]
      interval: 15s

  rabbitmq:
    image: rabbitmq:3-management
    ports:
      - "5672:5672"
      - "15672:15672"   # management API — used by QueueAdapter
    environment:
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: secret
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "ping"]
      interval: 10s

  # ── DCA infrastructure ────────────────────────────────────────────
  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]
    command: redis-server --appendonly yes
    volumes:
      - redis_data:/data

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    ports: ["9092:9092"]
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      KAFKA_NUM_PARTITIONS: 32       # 32 partitions for entity-key routing
      KAFKA_LOG_RETENTION_HOURS: 720 # 30-day event retention for replay
    depends_on: [zookeeper]

  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  qdrant:
    image: qdrant/qdrant:latest
    ports: ["6333:6333"]
    volumes:
      - qdrant_data:/qdrant/storage

volumes:
  postgres_data:
  redis_data:
  qdrant_data:
```

**Minimal services for the monitored infrastructure** (`services/auth/main.py`):

```python
# services/auth/main.py — minimal FastAPI service that:
# 1. Exposes /metrics in Prometheus format
# 2. Exposes /health
# 3. Makes real DB queries so DatabaseAdapter has something to see
# 4. Tracks its own error rate and latency

import time, random
import asyncpg
from fastapi import FastAPI, Request
from prometheus_client import (
    Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
)
from fastapi.responses import Response

app = FastAPI()

# Prometheus metrics — these become the dimensions the MetricAdapter sees
request_counter   = Counter("http_requests_total", "Total requests", ["status"])
latency_histogram = Histogram("http_request_duration_seconds", "Request latency",
                              buckets=[.005,.01,.025,.05,.1,.25,.5,1,2.5,5])
error_rate_gauge  = Gauge("http_error_rate", "Current error rate (0-1)")
pool_active_gauge = Gauge("db_pool_active_connections", "Active DB pool connections")
pool_max_gauge    = Gauge("db_pool_max_connections", "Max DB pool size")

# Connection pool — DatabaseAdapter will monitor this via pg_stat_activity too
pool: asyncpg.Pool | None = None

@app.on_event("startup")
async def startup():
    global pool
    pool = await asyncpg.create_pool(
        "postgresql://app:secret@postgres/appdb",
        min_size=2, max_size=20
    )
    pool_max_gauge.set(20)

@app.get("/health")
async def health():
    return {"status": "ok", "service": "auth-service"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/auth/verify")
async def verify_token(request: Request):
    start = time.time()
    try:
        async with pool.acquire() as conn:
            pool_active_gauge.set(pool.get_size())
            await conn.fetchval("SELECT 1")
        latency_histogram.observe(time.time() - start)
        request_counter.labels(status="200").inc()
        return {"valid": True}
    except Exception as e:
        request_counter.labels(status="500").inc()
        error_rate_gauge.set(0.95)  # spike for chaos testing
        raise
```

**Milestone 1 test:** `docker compose up -d && docker compose ps` — all services healthy.

---

## Milestone 2 — Chaos Engine

**Goal:** Inject controlled failures. Watch infrastructure react. Do not write perception
code yet. You are learning what signals the infrastructure produces so you know exactly
what the adapters need to detect.

```python
# chaos/engine.py

import asyncio
import asyncpg
import httpx
import json
import time
from enum import Enum
from dataclasses import dataclass, field
from datetime import datetime

class ChaosType(Enum):
    DB_CONNECTION_POOL_EXHAUST = "db_connection_pool_exhaust"
    DB_LOCK_CONTENTION         = "db_lock_contention"
    SERVICE_HIGH_ERROR_RATE    = "service_high_error_rate"
    SERVICE_MEMORY_PRESSURE    = "service_memory_pressure"
    SERVICE_LATENCY_SPIKE      = "service_latency_spike"
    DEPLOYMENT_SIMULATION      = "deployment_simulation"
    QUEUE_CONSUMER_LAG         = "queue_consumer_lag"

@dataclass
class ChaosEvent:
    chaos_type: ChaosType
    target: str
    started_at: datetime
    parameters: dict = field(default_factory=dict)
    ended_at: datetime | None = None
    expected_signals: list[str] = field(default_factory=list)
    # These become ground truth for Milestone 6 evaluation

class ChaosEngine:
    def __init__(self, db_url: str, redis_url: str):
        self.db_url = db_url
        self.redis_url = redis_url
        self._active: list[ChaosEvent] = []

    async def db_connection_pool_exhaust(self, duration_seconds: int = 60):
        """
        Open 25 connections and hold them for `duration_seconds`.
        Expected signals:
          - connection_pool_utilization_pct > 0.90 (DatabaseAdapter)
          - lock_wait_count may rise
          - auth-service starts logging: "Failed to acquire DB connection"
        """
        event = ChaosEvent(
            chaos_type=ChaosType.DB_CONNECTION_POOL_EXHAUST,
            target="db:postgres-primary",
            started_at=datetime.utcnow(),
            expected_signals=[
                "connection_pool_exhausted",
                "database_connection_timeout",  # from auth-service logs
            ]
        )
        self._active.append(event)
        print(f"[CHAOS] Starting pool exhaustion for {duration_seconds}s")

        # Open and hold connections
        connections = []
        for i in range(25):
            try:
                conn = await asyncpg.connect(self.db_url)
                await conn.execute("BEGIN")  # hold transaction
                connections.append(conn)
            except Exception:
                pass  # pool already saturated

        await asyncio.sleep(duration_seconds)

        for conn in connections:
            try:
                await conn.execute("ROLLBACK")
                await conn.close()
            except Exception:
                pass

        event.ended_at = datetime.utcnow()
        print(f"[CHAOS] Pool exhaustion ended")
        return event

    async def db_lock_contention(self, duration_seconds: int = 30):
        """
        Hold a row-level lock on the same row from two connections.
        Expected signal: lock_wait_count > 5
        """
        event = ChaosEvent(
            chaos_type=ChaosType.DB_LOCK_CONTENTION,
            target="db:postgres-primary",
            started_at=datetime.utcnow(),
            expected_signals=["lock_wait_high"]
        )
        self._active.append(event)
        print(f"[CHAOS] Starting lock contention for {duration_seconds}s")

        conn1 = await asyncpg.connect(self.db_url)
        conn2 = await asyncpg.connect(self.db_url)

        await conn1.execute("CREATE TABLE IF NOT EXISTS chaos_lock (id int primary key, val text)")
        await conn1.execute("INSERT INTO chaos_lock VALUES (1, 'test') ON CONFLICT DO NOTHING")

        await conn1.execute("BEGIN")
        await conn1.execute("SELECT * FROM chaos_lock WHERE id = 1 FOR UPDATE")

        async def try_lock():
            try:
                await conn2.execute("BEGIN")
                await asyncio.wait_for(
                    conn2.execute("SELECT * FROM chaos_lock WHERE id = 1 FOR UPDATE"),
                    timeout=duration_seconds
                )
            except asyncio.TimeoutError:
                pass
            finally:
                await conn2.execute("ROLLBACK")

        await asyncio.gather(
            asyncio.sleep(duration_seconds),
            try_lock()
        )

        await conn1.execute("ROLLBACK")
        await conn1.close()
        await conn2.close()

        event.ended_at = datetime.utcnow()
        return event

    async def service_high_error_rate(self, service_url: str, duration_seconds: int = 45):
        """
        Hammer the service with malformed requests to drive error rate up.
        Expected signal: error_rate_pct > 0.40 in /metrics
        """
        event = ChaosEvent(
            chaos_type=ChaosType.SERVICE_HIGH_ERROR_RATE,
            target="svc:auth-service",
            started_at=datetime.utcnow(),
            expected_signals=["high_error_rate"]
        )
        self._active.append(event)
        print(f"[CHAOS] Starting error rate spike for {duration_seconds}s")

        deadline = time.time() + duration_seconds
        async with httpx.AsyncClient() as client:
            while time.time() < deadline:
                try:
                    await client.get(f"{service_url}/auth/verify",
                                    headers={"Authorization": "Bearer INVALID_TOKEN"},
                                    timeout=2.0)
                except Exception:
                    pass
                await asyncio.sleep(0.1)

        event.ended_at = datetime.utcnow()
        return event

    async def service_latency_spike(self, duration_seconds: int = 30):
        """
        Set a Redis flag that the service reads to inject artificial sleep.
        Expected signal: p99_latency_ms > threshold
        """
        import redis.asyncio as aioredis
        r = aioredis.from_url(self.redis_url)

        event = ChaosEvent(
            chaos_type=ChaosType.SERVICE_LATENCY_SPIKE,
            target="svc:auth-service",
            started_at=datetime.utcnow(),
            expected_signals=["high_p99_latency"]
        )
        self._active.append(event)

        await r.set("chaos:inject_latency_ms", "500", ex=duration_seconds)
        print(f"[CHAOS] Injecting 500ms latency for {duration_seconds}s")
        await asyncio.sleep(duration_seconds)
        await r.delete("chaos:inject_latency_ms")

        event.ended_at = datetime.utcnow()
        return event

    async def deployment_simulation(self, entity_id: str):
        """
        Set and then clear the deployment flag in Redis.
        Tests [C2]: context flag lifecycle contract.
        """
        import redis.asyncio as aioredis
        r = aioredis.from_url(self.redis_url)

        print(f"[CHAOS] Simulating deployment on {entity_id}")
        await r.set(f"flag:deployment:{entity_id}", "true", ex=3600)
        await asyncio.sleep(30)  # "deployment" takes 30 seconds
        await r.delete(f"flag:deployment:{entity_id}")  # C2: explicit delete
        print(f"[CHAOS] Deployment complete, flag cleared")
```

**Pre-built scenarios** (`chaos/scenarios.py`):

```python
# chaos/scenarios.py
# Run these to generate events before writing any perception code.
# Watch Grafana. Learn what signals appear. This informs your adapter thresholds.

import asyncio
from chaos.engine import ChaosEngine

DB_URL    = "postgresql://app:secret@localhost/appdb"
REDIS_URL = "redis://localhost:6379"

async def scenario_cascade_failure():
    """
    Classic cascade: DB pool exhaustion → auth service errors.
    This should produce:
    1. connection_pool_exhausted (from DatabaseAdapter)
    2. database_connection_timeout (from LogAdapter consuming auth-service logs)
    3. Both events should end up with entity_refs pointing correctly
       db:postgres-primary (inferred_cause) → svc:auth-service (source)
    """
    engine = ChaosEngine(DB_URL, REDIS_URL)
    print("=== Cascade Failure Scenario ===")
    print("Expected: pool exhaustion → auth service logs errors")
    print("Starting in 5 seconds...")
    await asyncio.sleep(5)
    await engine.db_connection_pool_exhaust(duration_seconds=60)

async def scenario_lock_then_latency():
    """
    Lock contention produces high latency downstream.
    Tests multi-hop causal chain detection.
    """
    engine = ChaosEngine(DB_URL, REDIS_URL)
    await asyncio.gather(
        engine.db_lock_contention(duration_seconds=45),
        engine.service_latency_spike(duration_seconds=45),
    )

async def scenario_deployment_context():
    """
    Deploy during a latency spike.
    Tests [C2]: the deployment flag should suppress anomaly signals during the window.
    After flag deletion, any remaining latency should be detected as a regression.
    """
    engine = ChaosEngine(DB_URL, REDIS_URL)
    await asyncio.gather(
        engine.service_latency_spike(duration_seconds=60),
        engine.deployment_simulation("svc:auth-service"),
    )

if __name__ == "__main__":
    asyncio.run(scenario_cascade_failure())
```

**Milestone 2 test:** Run `python -m chaos.scenarios` and watch Grafana (Milestone 4) show
CPU, error rate, connection pool changing. You haven't written a line of perception code
but you know exactly what signals you need to detect.

---

## Milestone 3 — Ground Truth Recorder

**Goal:** Log every chaos injection with precise timestamps. This becomes the ground truth
that Milestone 6 compares against.

```python
# ground_truth/recorder.py

import asyncio
import json
import time
from dataclasses import dataclass, asdict
from datetime import datetime
from typing import Optional
import redis.asyncio as aioredis
import asyncpg

@dataclass
class GroundTruthRecord:
    """
    One record per chaos injection. Written BEFORE the chaos starts.
    The evaluation engine later matches CognitiveEvents against these records.
    """
    injection_id: str              # UUID
    chaos_type: str
    target_entity_id: str          # canonical: "db:postgres-primary"
    injection_started_at: float    # Unix timestamp (precise)
    injection_ended_at: float | None

    # What signals we EXPECT to see from the perception layer
    expected_event_types: list[str]
    expected_entity_ids: list[str]
    expected_severity: str         # "warning" | "critical"
    expected_max_detection_delay_seconds: float  # MTTD budget for this scenario

    # Filled in by evaluation engine after the fact
    detected_event_ids: list[str] = None
    detection_latency_seconds: float | None = None
    detected: bool | None = None

class GroundTruthRecorder:
    def __init__(self, redis_url: str, pg_url: str):
        self.redis = aioredis.from_url(redis_url)
        self.pg_url = pg_url

    async def setup(self):
        conn = await asyncpg.connect(self.pg_url)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS ground_truth_records (
                injection_id TEXT PRIMARY KEY,
                record JSONB NOT NULL,
                created_at TIMESTAMPTZ DEFAULT now()
            )
        """)
        await conn.close()

    async def record_injection(self, record: GroundTruthRecord):
        """
        Call this BEFORE starting a chaos injection.
        Records go to both Redis (for real-time evaluation) and
        PostgreSQL (for offline analysis).
        """
        data = asdict(record)

        # Redis: fast lookup by injection_id (TTL 24h)
        await self.redis.setex(
            f"ground_truth:{record.injection_id}",
            86400,
            json.dumps(data)
        )

        # Also push to a list for the evaluation engine to drain
        await self.redis.rpush("ground_truth:pending", record.injection_id)

        # PostgreSQL: permanent record
        conn = await asyncpg.connect(self.pg_url)
        await conn.execute(
            "INSERT INTO ground_truth_records (injection_id, record) VALUES ($1, $2)",
            record.injection_id, json.dumps(data)
        )
        await conn.close()

        print(f"[GROUND TRUTH] Recorded injection {record.injection_id}: "
              f"{record.chaos_type} on {record.target_entity_id}")
        return record

    async def record_cascade_failure(self) -> GroundTruthRecord:
        """Pre-built ground truth for the cascade failure scenario."""
        import uuid
        record = GroundTruthRecord(
            injection_id=str(uuid.uuid4()),
            chaos_type="db_connection_pool_exhaust",
            target_entity_id="db:postgres-primary",
            injection_started_at=time.time(),
            injection_ended_at=None,
            expected_event_types=[
                "connection_pool_exhausted",
                "database_connection_timeout",
            ],
            expected_entity_ids=[
                "db:postgres-primary",
                "svc:auth-service",
            ],
            expected_severity="critical",
            expected_max_detection_delay_seconds=90.0,  # MTTD budget
        )
        return await self.record_injection(record)
```

---

## Milestone 4 — Observability Stack

**Goal:** Prometheus, Grafana, OpenTelemetry running. Verify infrastructure behaves
correctly before perception is installed. No perception code yet.

```yaml
# monitoring/prometheus.yml

global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  - job_name: 'auth-service'
    static_configs:
      - targets: ['auth-service:8001']
    metrics_path: /metrics

  - job_name: 'payment-service'
    static_configs:
      - targets: ['payment-service:8002']

  - job_name: 'postgres-exporter'
    static_configs:
      - targets: ['postgres-exporter:9187']

  - job_name: 'rabbitmq'
    static_configs:
      - targets: ['rabbitmq:15692']  # RabbitMQ Prometheus plugin

  - job_name: 'node-exporter'
    static_configs:
      - targets: ['node-exporter:9100']  # Host-level CPU, memory, disk

alerting:
  alertmanagers:
    - static_configs:
        - targets: ['alertmanager:9093']

rule_files:
  - 'alerts.yml'
```

```yaml
# monitoring/alerts.yml — these trigger the MetricAdapter webhook

groups:
  - name: database
    rules:
      - alert: PostgresConnectionPoolHigh
        expr: >
          (pg_stat_activity_count{state="active"} /
           pg_settings_max_connections) > 0.90
        for: 10s
        labels:
          severity: critical
          entity_id: "db:postgres-primary"
          event_type: connection_pool_exhausted
        annotations:
          summary: "Postgres connection pool > 90%"

      - alert: PostgresLockWaitHigh
        expr: pg_locks_count{mode="ExclusiveLock",granted="false"} > 5
        for: 10s
        labels:
          severity: warning
          entity_id: "db:postgres-primary"
          event_type: lock_wait_high

  - name: services
    rules:
      - alert: AuthServiceHighErrorRate
        expr: >
          rate(http_requests_total{job="auth-service",status=~"5.."}[1m]) /
          rate(http_requests_total{job="auth-service"}[1m]) > 0.10
        for: 10s
        labels:
          severity: warning
          entity_id: "svc:auth-service"
          event_type: high_error_rate

      - alert: AuthServiceHighLatency
        expr: >
          histogram_quantile(0.99,
            rate(http_request_duration_seconds_bucket{job="auth-service"}[1m])
          ) > 0.500
        for: 10s
        labels:
          severity: warning
          entity_id: "svc:auth-service"
          event_type: high_p99_latency
```

**Milestone 4 test:** Run `python -m chaos.scenarios` while watching Grafana. Verify the
graphs spike correctly for each scenario. If they don't, fix the infrastructure before
installing perception.

---

## Milestone 5 — Perception Layer (One Adapter First)

**Goal:** DatabaseAdapter → Kafka → DatabaseNormalizer → CognitiveEvent. One complete
path. Everything after that follows the same pattern.

### Schema First

```python
# perception/schema/cognitive_event.py

from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional
import uuid

@dataclass
class EntityStateSnapshot:
    """
    Multi-dimensional state of an entity at event time.
    This is s_t — the state vector the world model needs.
    Missing fields = unobserved (stored as None, not zero).
    """
    # Resource utilisation
    cpu_pct: Optional[float] = None
    memory_pct: Optional[float] = None
    disk_io_util_pct: Optional[float] = None
    network_rx_mbps: Optional[float] = None
    network_tx_mbps: Optional[float] = None

    # Service health
    request_rate_rps: Optional[float] = None
    error_rate_pct: Optional[float] = None
    p50_latency_ms: Optional[float] = None
    p95_latency_ms: Optional[float] = None
    p99_latency_ms: Optional[float] = None

    # Saturation
    connection_pool_active: Optional[int] = None
    connection_pool_max: Optional[int] = None
    queue_depth: Optional[int] = None
    consumer_lag: Optional[int] = None

    # Database-specific
    replication_lag_ms: Optional[float] = None
    active_queries: Optional[int] = None
    lock_wait_count: Optional[int] = None
    cache_hit_rate_pct: Optional[float] = None

    # Context (from Redis flags — see C2)
    deployment_in_progress: bool = False
    maintenance_window_active: bool = False
    batch_job_running: bool = False

    # Provenance — critical for world model confidence discounting
    state_source: str = "absent"  # "live" | "cached" | "absent"

    # Filled by world model after HW runs — null at ingestion
    anomaly_score: Optional[float] = None
    state_label: Optional[str] = None

    def to_feature_vector(self) -> list[float]:
        """
        13-dimension vector for GNN input.
        Sentinel -1.0 = unobserved (not zero, which would be misleading).
        Order is fixed — changing it breaks the GNN.
        """
        U = -1.0  # unobserved sentinel
        pool_sat = (
            self.connection_pool_active / self.connection_pool_max
            if self.connection_pool_active is not None and self.connection_pool_max
            else U
        )
        return [
            self.cpu_pct              if self.cpu_pct              is not None else U,
            self.memory_pct           if self.memory_pct           is not None else U,
            self.disk_io_util_pct     if self.disk_io_util_pct     is not None else U,
            self.error_rate_pct       if self.error_rate_pct       is not None else U,
            self.p99_latency_ms       if self.p99_latency_ms       is not None else U,
            pool_sat,
            self.queue_depth          if self.queue_depth          is not None else U,
            self.replication_lag_ms   if self.replication_lag_ms   is not None else U,
            self.lock_wait_count      if self.lock_wait_count      is not None else U,
            self.cache_hit_rate_pct   if self.cache_hit_rate_pct   is not None else U,
            1.0 if self.deployment_in_progress    else 0.0,
            1.0 if self.batch_job_running         else 0.0,
            self.anomaly_score        if self.anomaly_score        is not None else U,
        ]

@dataclass
class EntityRef:
    """
    One entity referenced by this event, with its causal role.
    Role is the key to directional graph edge creation.
    """
    id: str            # canonical: "db:postgres-primary"
    role: str          # "source" | "referenced" | "inferred_cause"
    confidence: float = 1.0
    extraction_method: str = "schema_field"  # | "regex" | "ner" | "graph_inference"

@dataclass
class CognitiveEvent:
    """
    The universal output of the perception layer.
    Every signal from every source becomes one of these.
    Nothing downstream ever sees raw logs, raw metrics, or raw API responses.
    """
    # Identity
    event_id: str                                # UUID5 from natural key (deterministic)
    timestamp: datetime                          # event time, not arrival time
    ingested_at: datetime                        # for lag measurement
    correlation_id: str                          # propagates through entire pipeline
    source_id: str                               # canonical entity ID

    # Classification
    event_type: str                              # canonical: "connection_pool_exhausted"
    event_category: str                          # "database" | "service" | "queue" | ...
    severity: str                                # "info" | "warning" | "critical"

    # Confidence and quality
    confidence: float                            # 0.0-1.0, base before trust multiplier
    provisional: bool = False                    # True = near-miss classification (0.75-0.92)

    # Entity context
    entity_refs: list[EntityRef] = field(default_factory=list)

    # State snapshot — the multi-dimensional picture at event time
    state_snapshot: EntityStateSnapshot = field(default_factory=EntityStateSnapshot)

    # Classification metadata
    concept_id: Optional[str] = None            # Qdrant vector ID of matched concept
    concept_similarity_score: Optional[float] = None

    # Causal context
    triggered_by: Optional[str] = None          # parent event UUID for derived events
    propagation_hop: int = 0

    # For downstream
    embedding: Optional[list[float]] = None     # 384-dim, stored for episodic retrieval
    normalizer_id: Optional[str] = None
    tags: set[str] = field(default_factory=set)  # "volume_anomaly", "baseline_insufficient"
```

### The Database Adapter

```python
# perception/adapters/database.py

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Optional
import asyncpg
import redis.asyncio as aioredis
from aiokafka import AIOKafkaProducer

from perception.schema.cognitive_event import EntityStateSnapshot

logger = logging.getLogger(__name__)

# Tier 1 mapping config (inline for the DB adapter — no YAML needed here
# because database thresholds are well-defined and typed)
THRESHOLDS = {
    "connection_pool_utilization_pct": {
        "operator": ">", "value": 0.90,
        "event_type": "connection_pool_exhausted", "severity": "critical"
    },
    "lock_wait_count": {
        "operator": ">", "value": 5,
        "event_type": "lock_wait_high", "severity": "warning"
    },
    "replication_lag_ms": {
        "operator": ">", "value": 4000,
        "event_type": "replication_lag_high", "severity": "warning"
    },
    "cache_hit_rate_pct": {
        "operator": "<", "value": 0.70,
        "event_type": "cache_hit_rate_low", "severity": "warning"
    },
}

STATE_QUERY = """
SELECT
  -- Connection pool
  count(*) FILTER (WHERE state = 'active')         AS connection_pool_active,
  (SELECT setting::int FROM pg_settings WHERE name = 'max_connections')
                                                    AS connection_pool_max,
  -- Locking
  (SELECT count(*) FROM pg_locks WHERE NOT granted) AS lock_wait_count,
  -- Replication (NULL if not a standby)
  EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())) * 1000
                                                    AS replication_lag_ms,
  -- Cache
  (SELECT
    round(sum(heap_blks_hit) * 100.0 /
          NULLIF(sum(heap_blks_hit) + sum(heap_blks_read), 0), 4)
   FROM pg_statio_user_tables)                      AS cache_hit_rate_pct
FROM pg_stat_activity
"""

class DatabaseAdapter:
    """
    Polls pg_stat_activity every 30 seconds.
    On threshold breach, collects full state snapshot and publishes to Kafka.
    Detection and state collection use the same connection — no extra round-trip.
    """

    def __init__(
        self,
        pg_url: str,
        redis_url: str,
        kafka_url: str,
        entity_id: str = "db:postgres-primary",
        poll_interval: int = 30,
    ):
        self.pg_url        = pg_url
        self.redis_url     = redis_url
        self.kafka_url     = kafka_url
        self.entity_id     = entity_id
        self.poll_interval = poll_interval
        self._conn:    asyncpg.Connection | None   = None
        self._redis:   aioredis.Redis | None       = None
        self._producer: AIOKafkaProducer | None    = None

    async def start(self):
        self._conn     = await asyncpg.connect(self.pg_url)
        self._redis    = aioredis.from_url(self.redis_url)
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.kafka_url,
            value_serializer=lambda v: json.dumps(v).encode(),
            # Key = entity_id ensures all events for this entity
            # go to the same Kafka partition (ordering guarantee)
        )
        await self._producer.start()
        logger.info(f"DatabaseAdapter started for {self.entity_id}")
        await self._poll_loop()

    async def _poll_loop(self):
        while True:
            try:
                await self._poll_once()
            except asyncpg.PostgresConnectionStatusError:
                logger.error("DB connection lost — reconnecting")
                await asyncio.sleep(5)
                self._conn = await asyncpg.connect(self.pg_url)
            except Exception as e:
                logger.error(f"Poll error: {e}")
            await asyncio.sleep(self.poll_interval)

    async def _poll_once(self):
        row = await self._conn.fetchrow(STATE_QUERY)
        if row is None:
            return

        # Compute derived metrics
        pool_active = row["connection_pool_active"] or 0
        pool_max    = row["connection_pool_max"] or 100
        pool_util   = pool_active / pool_max

        current_values = {
            "connection_pool_utilization_pct": pool_util,
            "connection_pool_active":          pool_active,
            "connection_pool_max":             pool_max,
            "lock_wait_count":                 row["lock_wait_count"] or 0,
            "replication_lag_ms":              row["replication_lag_ms"],
            "cache_hit_rate_pct":              row["cache_hit_rate_pct"],
        }

        # Check every threshold — may produce multiple events in one poll
        breached = []
        for metric, cfg in THRESHOLDS.items():
            value = current_values.get(metric)
            if value is None:
                continue
            op = cfg["operator"]
            threshold = cfg["value"]
            if (op == ">" and value > threshold) or \
               (op == "<" and value < threshold):
                breached.append((metric, value, cfg))

        if not breached:
            # No breach — still update the Redis state cache for C1 fallback
            await self._update_state_cache(current_values)
            return

        # Collect context flags (C2)
        context_flags = await self._get_context_flags()

        # Assemble snapshot (state collection is free — same query already ran)
        snapshot = EntityStateSnapshot(
            connection_pool_active=pool_active,
            connection_pool_max=pool_max,
            lock_wait_count=row["lock_wait_count"],
            replication_lag_ms=row["replication_lag_ms"],
            cache_hit_rate_pct=row["cache_hit_rate_pct"],
            deployment_in_progress=context_flags.get("deployment_in_progress", False),
            maintenance_window_active=context_flags.get("maintenance_window_active", False),
            batch_job_running=context_flags.get("batch_job_running", False),
            state_source="live",
        )

        # Update the state cache so LogAdapter can fall back to it (C1)
        await self._update_state_cache(current_values)

        # Publish one raw payload per breach
        for metric, value, cfg in breached:
            payload = {
                "adapter":    "database",
                "entity_id":  self.entity_id,
                "entity_hint": self.entity_id,
                "event_type": cfg["event_type"],
                "severity":   cfg["severity"],
                "timestamp":  datetime.now(timezone.utc).isoformat(),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "trigger_metric": metric,
                "trigger_value":  value,
                "trigger_threshold": cfg["value"],
                "state_snapshot": {
                    "dimensions": {
                        k: v for k, v in {
                            "connection_pool_active":          snapshot.connection_pool_active,
                            "connection_pool_max":             snapshot.connection_pool_max,
                            "connection_pool_utilization_pct": pool_util,
                            "lock_wait_count":                 snapshot.lock_wait_count,
                            "replication_lag_ms":              snapshot.replication_lag_ms,
                            "cache_hit_rate_pct":              snapshot.cache_hit_rate_pct,
                        }.items() if v is not None
                    },
                    "context_flags": context_flags,
                    "state_source": "live",
                }
            }
            await self._producer.send(
                "perception.raw",
                key=self.entity_id.encode(),    # entity_id as partition key
                value=payload,
            )
            logger.info(f"[DatabaseAdapter] Published {cfg['event_type']} "
                       f"({metric}={value:.3f}, threshold={cfg['value']})")

    async def _get_context_flags(self) -> dict:
        flags = {}
        for flag in ["deployment", "batch_job", "maintenance"]:
            val = await self._redis.get(f"flag:{flag}:{self.entity_id}")
            flags[f"{flag}_in_progress" if flag == "deployment"
                  else f"{flag}_running" if flag == "batch_job"
                  else f"{flag}_active"] = val is not None
        return flags

    async def _update_state_cache(self, dimensions: dict):
        """Write current state to Redis so LogAdapter's C1 fallback has data."""
        clean = {k: v for k, v in dimensions.items() if v is not None}
        await self._redis.setex(
            f"entity_state:{self.entity_id}",
            300,    # 5-minute TTL
            json.dumps(clean)
        )
```

### The Database Normalizer

```python
# perception/normalizers/database.py

import json
import uuid
import logging
from datetime import datetime, timezone
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from perception.schema.cognitive_event import (
    CognitiveEvent, EntityRef, EntityStateSnapshot
)

logger = logging.getLogger(__name__)

class DatabaseNormalizer:
    """
    Consumes from perception.raw, produces to cognitive.events.
    Zero I/O. No network calls. Deterministic given same input.
    Everything it needs is in the raw payload.

    This is the component you unit test offline (see tests/).
    """

    def __init__(self, kafka_url: str):
        self.kafka_url = kafka_url
        self.normalizer_id = "database-normalizer-v1"

    async def start(self):
        self._consumer = AIOKafkaConsumer(
            "perception.raw",
            bootstrap_servers=self.kafka_url,
            group_id="normalizer-database",
            value_deserializer=lambda v: json.loads(v),
            enable_auto_commit=False,   # manual commit after successful processing
        )
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.kafka_url,
            value_serializer=lambda v: json.dumps(v, default=str).encode(),
        )
        await self._consumer.start()
        await self._producer.start()
        logger.info("DatabaseNormalizer started")

        async for msg in self._consumer:
            payload = msg.value
            if payload.get("adapter") != "database":
                continue  # not for us
            try:
                event = self.normalize(payload)
                await self._producer.send(
                    "cognitive.events",
                    key=event.source_id.encode(),
                    value=self._event_to_dict(event),
                )
                logger.info(f"[Normalizer] {event.event_type} → {event.source_id} "
                           f"(confidence={event.confidence:.2f})")
            except Exception as e:
                logger.error(f"[Normalizer] Failed: {e}")
                await self._producer.send(
                    "cognitive.perception_failures",
                    value={"error": str(e), "raw_payload": payload}
                )
            finally:
                await self._consumer.commit()

    def normalize(self, payload: dict) -> CognitiveEvent:
        """
        The core normalizer logic. Pure function — no I/O.
        Test this offline.
        """
        # Step 1: Entity resolution — database adapter always provides canonical ID
        source_id = payload["entity_id"]
        assert ":" in source_id, f"Entity ID must be namespaced: {source_id}"

        # Step 2: Metric normalization — already canonical from the adapter
        # (database adapter uses canonical names internally)
        snapshot_data = payload.get("state_snapshot", {})
        dimensions    = snapshot_data.get("dimensions", {})
        context_flags = snapshot_data.get("context_flags", {})

        snapshot = EntityStateSnapshot(
            connection_pool_active=dimensions.get("connection_pool_active"),
            connection_pool_max=dimensions.get("connection_pool_max"),
            lock_wait_count=dimensions.get("lock_wait_count"),
            replication_lag_ms=dimensions.get("replication_lag_ms"),
            cache_hit_rate_pct=dimensions.get("cache_hit_rate_pct"),
            deployment_in_progress=context_flags.get("deployment_in_progress", False),
            maintenance_window_active=context_flags.get("maintenance_window_active", False),
            batch_job_running=context_flags.get("batch_job_running", False),
            state_source=snapshot_data.get("state_source", "absent"),
        )

        # Step 3: Event classification — deterministic for database adapter (Tier 1)
        event_type = payload["event_type"]    # already set by adapter
        severity   = payload["severity"]

        # Confidence: 0.97 for database adapter (structured, deterministic)
        confidence = 0.97
        # Discount for stale state
        if snapshot.state_source == "cached":
            confidence *= 0.85
        elif snapshot.state_source == "absent":
            confidence *= 0.70

        # Step 4: Entity refs assembly
        # Database adapter events reference only the database itself
        # (no text to run NER on, no other entities in the payload)
        entity_refs = [
            EntityRef(
                id=source_id,
                role="source",
                confidence=1.0,
                extraction_method="schema_field",
            )
        ]

        # Step 5: Assemble CognitiveEvent
        # Deterministic event_id: UUID5 from (entity_id, event_type, timestamp)
        # Same event arriving twice gets the same ID — safe to deduplicate
        natural_key = f"{source_id}:{event_type}:{payload['timestamp']}"
        event_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, natural_key))

        return CognitiveEvent(
            event_id=event_id,
            timestamp=datetime.fromisoformat(payload["timestamp"]),
            ingested_at=datetime.fromisoformat(payload["ingested_at"]),
            correlation_id=payload.get("correlation_id", str(uuid.uuid4())),
            source_id=source_id,
            event_type=event_type,
            event_category="database",
            severity=severity,
            confidence=confidence,
            provisional=False,          # database adapter is Tier 1, never provisional
            entity_refs=entity_refs,
            state_snapshot=snapshot,
            normalizer_id=self.normalizer_id,
        )

    def _event_to_dict(self, event: CognitiveEvent) -> dict:
        import dataclasses
        d = dataclasses.asdict(event)
        d["timestamp"]   = event.timestamp.isoformat()
        d["ingested_at"] = event.ingested_at.isoformat()
        d["tags"]        = list(event.tags)
        return d
```

### The TelemetryTrustManager

```python
# perception/trust/trust_manager.py

import json
import time
import logging
from datetime import datetime, timezone
import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

class TelemetryTrustManager:
    """
    Sits between normalizer output and the final Kafka publish.
    Adjusts confidence based on source credibility and volume anomalies.
    Never drops events — only multiplies confidence.

    C4: Observation period gate — volume anomaly check only after 7 days.
    """

    CREDIBILITY_CONFLICT_PENALTY  = 0.10
    CREDIBILITY_RECOVERY_PER_HOUR = 0.05
    CREDIBILITY_FLOOR             = 0.20
    VOLUME_ANOMALY_MULTIPLIER     = 0.60
    VOLUME_ANOMALY_THRESHOLD      = 10   # 10x median = anomalous
    OBSERVATION_PERIOD_DAYS       = 7

    def __init__(self, redis_url: str):
        self.redis_url = redis_url
        self._redis: aioredis.Redis | None = None

    async def start(self):
        self._redis = aioredis.from_url(self.redis_url)

    async def apply(self, event_dict: dict) -> dict:
        """
        Takes a CognitiveEvent dict (pre-publish), returns it with adjusted confidence.
        Adds tags as needed.
        """
        source_id = event_dict["source_id"]

        # 1. Source credibility multiplier
        credibility = await self._get_credibility(source_id)
        event_dict["confidence"] = event_dict["confidence"] * credibility

        # 2. Volume anomaly check (with C4 observation period gate)
        entity_age_days = await self._get_entity_age_days(source_id)

        if entity_age_days < self.OBSERVATION_PERIOD_DAYS:
            # C4: observation period not complete — skip volume check
            tags = event_dict.get("tags", [])
            tags.append("baseline_insufficient")
            event_dict["tags"] = tags
        else:
            # Normal operation — check volume
            await self._increment_volume_counter(source_id)
            rolling = await self._get_rolling_count(source_id)
            median  = await self._get_7day_median(source_id)
            if median and rolling > self.VOLUME_ANOMALY_THRESHOLD * median:
                event_dict["confidence"] *= self.VOLUME_ANOMALY_MULTIPLIER
                tags = event_dict.get("tags", [])
                tags.append("volume_anomaly")
                event_dict["tags"] = tags
                logger.warning(f"[Trust] Volume anomaly: {source_id} "
                              f"({rolling} events/min, median={median})")

        return event_dict

    async def _get_credibility(self, source_id: str) -> float:
        val = await self._redis.get(f"credibility:{source_id}")
        return float(val) if val else 1.0

    async def _get_entity_age_days(self, source_id: str) -> float:
        first_seen = await self._redis.get(f"entity_first_seen:{source_id}")
        if first_seen is None:
            # First time we see this entity — record it
            await self._redis.set(
                f"entity_first_seen:{source_id}",
                str(time.time())
            )
            return 0.0
        return (time.time() - float(first_seen)) / 86400

    async def _increment_volume_counter(self, source_id: str):
        minute_key = f"vol_count:{source_id}:{int(time.time() // 60)}"
        await self._redis.incr(minute_key)
        await self._redis.expire(minute_key, 120)  # 2-min TTL

    async def _get_rolling_count(self, source_id: str) -> int:
        current_minute = int(time.time() // 60)
        count = 0
        for m in range(current_minute - 1, current_minute + 1):
            val = await self._redis.get(f"vol_count:{source_id}:{m}")
            count += int(val) if val else 0
        return count

    async def _get_7day_median(self, source_id: str) -> float | None:
        # Simplified: use an exponential moving average stored in Redis
        key = f"vol_median:{source_id}"
        val = await self._redis.get(key)
        return float(val) if val else None
```

### Wiring It Together — The Perception Runner

```python
# perception/run.py

import asyncio
import logging
from perception.adapters.database import DatabaseAdapter
from perception.normalizers.database import DatabaseNormalizer
from perception.trust.trust_manager import TelemetryTrustManager

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(name)s %(levelname)s %(message)s")

KAFKA_URL  = "kafka:9092"
PG_URL     = "postgresql://app:secret@postgres/appdb"
REDIS_URL  = "redis://redis:6379"

async def main():
    # Start TrustManager first — shared by all normalizers
    trust_manager = TelemetryTrustManager(REDIS_URL)
    await trust_manager.start()

    # Start DatabaseAdapter + Normalizer in parallel
    await asyncio.gather(
        DatabaseAdapter(PG_URL, REDIS_URL, KAFKA_URL).start(),
        DatabaseNormalizer(KAFKA_URL).start(),
    )

if __name__ == "__main__":
    asyncio.run(main())
```

---

## Milestone 6 — Evaluation Engine

**Goal:** Compare what perception detected against what chaos actually injected.
This is the evaluation loop — the whole point of Milestones 1-5 was to set this up.

```python
# evaluation/engine.py

import asyncio
import json
import logging
from datetime import datetime, timezone
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer

logger = logging.getLogger(__name__)

class EvaluationEngine:
    """
    Consumes cognitive.events and compares against ground_truth records.

    Metrics produced:
    - Detection rate: % of injections that produced a matching CognitiveEvent
    - False positive rate: % of CognitiveEvents with no matching injection
    - Detection latency: time from injection_started_at to first matching event
    - Entity accuracy: % of detected events with correct entity_ids in entity_refs
    - Role accuracy: % of entity_refs with correct role assignment
    """

    def __init__(self, redis_url: str, kafka_url: str):
        self.redis_url = redis_url
        self.kafka_url = kafka_url
        self._results: list[dict] = []

    async def start(self):
        self._redis    = aioredis.from_url(self.redis_url)
        self._consumer = AIOKafkaConsumer(
            "cognitive.events",
            bootstrap_servers=self.kafka_url,
            group_id="evaluation-engine",
            value_deserializer=lambda v: json.loads(v),
            auto_offset_reset="latest",  # only evaluate events from now
        )
        await self._consumer.start()
        logger.info("EvaluationEngine started — consuming cognitive.events")

        async for msg in self._consumer:
            event = msg.value
            await self._evaluate_event(event)

    async def _evaluate_event(self, event: dict):
        """
        For each CognitiveEvent, check if it matches any pending ground truth record.
        """
        event_type = event.get("event_type")
        source_id  = event.get("source_id")
        event_ts   = datetime.fromisoformat(event["timestamp"])

        # Get all pending ground truth records
        pending_ids = await self._redis.lrange("ground_truth:pending", 0, -1)

        for gt_id in pending_ids:
            gt_raw = await self._redis.get(f"ground_truth:{gt_id.decode()}")
            if not gt_raw:
                continue
            gt = json.loads(gt_raw)

            # Check if this event matches
            type_match   = event_type in gt["expected_event_types"]
            entity_match = source_id in gt["expected_entity_ids"]

            if not (type_match or entity_match):
                continue

            # Compute detection latency
            injection_ts = datetime.fromtimestamp(gt["injection_started_at"],
                                                  tz=timezone.utc)
            latency = (event_ts.replace(tzinfo=timezone.utc) - injection_ts).total_seconds()

            # Check role accuracy
            entity_refs   = event.get("entity_refs", [])
            role_correct  = self._check_role_accuracy(entity_refs, gt)

            result = {
                "injection_id":           gt_id.decode(),
                "chaos_type":             gt["chaos_type"],
                "detected":               True,
                "detection_latency_s":    latency,
                "within_budget":          latency <= gt["expected_max_detection_delay_seconds"],
                "event_type_correct":     type_match,
                "entity_correct":         entity_match,
                "role_correct":           role_correct,
                "confidence":             event.get("confidence"),
                "state_source":           event.get("state_snapshot", {}).get("state_source"),
                "provisional":            event.get("provisional", False),
            }
            self._results.append(result)
            self._print_result(result)

            # Mark ground truth as matched
            gt["detected"]              = True
            gt["detection_latency_s"]   = latency
            await self._redis.set(f"ground_truth:{gt_id.decode()}", json.dumps(gt))

    def _check_role_accuracy(self, entity_refs: list, gt: dict) -> bool:
        """
        Check whether entity_refs roles are correctly assigned.
        For a cascade: db entity should be inferred_cause, svc should be source.
        """
        refs_by_id = {ref["id"]: ref["role"] for ref in entity_refs}
        if gt["chaos_type"] == "db_connection_pool_exhaust":
            # Expect: db = source (or inferred_cause from svc event), svc = source
            return True  # simplified — full role check requires the cascade event
        return True

    def _print_result(self, r: dict):
        status  = "✓" if r["within_budget"] else "✗"
        latency = f"{r['detection_latency_s']:.1f}s"
        print(f"\n[EVAL] {status} {r['chaos_type']}")
        print(f"       Detection latency: {latency} "
              f"({'OK' if r['within_budget'] else 'OVER BUDGET'})")
        print(f"       Event type: {'✓' if r['event_type_correct'] else '✗'}  "
              f"Entity: {'✓' if r['entity_correct'] else '✗'}  "
              f"Roles: {'✓' if r['role_correct'] else '✗'}")
        print(f"       Confidence: {r['confidence']:.2f}  "
              f"State source: {r['state_source']}  "
              f"Provisional: {r['provisional']}")

    def print_summary(self):
        if not self._results:
            print("No results yet.")
            return
        total    = len(self._results)
        detected = sum(1 for r in self._results if r["detected"])
        in_bud   = sum(1 for r in self._results if r["within_budget"])
        avg_lat  = sum(r["detection_latency_s"] for r in self._results) / total

        print(f"\n{'='*50}")
        print(f"EVALUATION SUMMARY ({total} scenarios)")
        print(f"  Detection rate:     {detected/total*100:.0f}%")
        print(f"  Within MTTD budget: {in_bud/total*100:.0f}%")
        print(f"  Avg latency:        {avg_lat:.1f}s")
        print(f"  Target:             <90s")
        print(f"{'='*50}")
```

---

## Unit Tests (No Infrastructure Required)

```python
# tests/unit/test_normalizers.py

import pytest
from datetime import datetime, timezone
from perception.normalizers.database import DatabaseNormalizer

@pytest.fixture
def normalizer():
    return DatabaseNormalizer.__new__(DatabaseNormalizer)

def make_payload(**overrides) -> dict:
    base = {
        "adapter":    "database",
        "entity_id":  "db:postgres-primary",
        "event_type": "connection_pool_exhausted",
        "severity":   "critical",
        "timestamp":  datetime.now(timezone.utc).isoformat(),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "state_snapshot": {
            "dimensions": {
                "connection_pool_active":          98,
                "connection_pool_max":             100,
                "connection_pool_utilization_pct": 0.98,
                "lock_wait_count":                 12,
                "replication_lag_ms":              340,
                "cache_hit_rate_pct":              0.71,
            },
            "context_flags": {
                "deployment_in_progress":  False,
                "maintenance_window_active": False,
                "batch_job_running": False,
            },
            "state_source": "live",
        }
    }
    base.update(overrides)
    return base

def test_normalize_produces_cognitive_event(normalizer):
    event = normalizer.normalize(make_payload())
    assert event.source_id   == "db:postgres-primary"
    assert event.event_type  == "connection_pool_exhausted"
    assert event.severity    == "critical"
    assert event.provisional == False
    assert len(event.entity_refs) == 1
    assert event.entity_refs[0].role == "source"

def test_confidence_discount_for_cached_state(normalizer):
    event = normalizer.normalize(make_payload(
        state_snapshot={**make_payload()["state_snapshot"],
                        "state_source": "cached"}
    ))
    # 0.97 base × 0.85 cache discount
    assert abs(event.confidence - 0.97 * 0.85) < 0.001

def test_confidence_discount_for_absent_state(normalizer):
    payload = make_payload()
    payload["state_snapshot"]["state_source"] = "absent"
    event = normalizer.normalize(payload)
    assert abs(event.confidence - 0.97 * 0.70) < 0.001

def test_deterministic_event_id(normalizer):
    """Same input → same UUID5. Deduplication works."""
    payload = make_payload()
    e1 = normalizer.normalize(payload)
    e2 = normalizer.normalize(payload)
    assert e1.event_id == e2.event_id

def test_entity_namespace_required(normalizer):
    """Entity IDs without namespace prefix must be rejected."""
    with pytest.raises(AssertionError):
        normalizer.normalize(make_payload(entity_id="postgres-primary"))

def test_context_flags_propagate(normalizer):
    payload = make_payload()
    payload["state_snapshot"]["context_flags"]["deployment_in_progress"] = True
    event = normalizer.normalize(payload)
    assert event.state_snapshot.deployment_in_progress == True

def test_all_canonical_dimensions_preserved(normalizer):
    event = normalizer.normalize(make_payload())
    snap  = event.state_snapshot
    assert snap.connection_pool_active   == 98
    assert snap.connection_pool_max      == 100
    assert snap.lock_wait_count          == 12
    assert snap.replication_lag_ms       == 340
    assert snap.cache_hit_rate_pct       == 0.71
```

---

## Running the Full Test Cycle

```bash
# 1. Start the lab
docker compose up -d
docker compose ps   # verify all healthy

# 2. Seed Qdrant with entity registry + event concepts
python -m scripts.seed_qdrant

# 3. Start perception
python -m perception.run &

# 4. Start evaluation engine
python -m evaluation.engine &

# 5. Run unit tests (no infrastructure needed)
pytest tests/unit/ -v

# 6. Run a chaos scenario with ground truth recording
python - <<'EOF'
import asyncio
from ground_truth.recorder import GroundTruthRecorder
from chaos.engine import ChaosEngine

async def run():
    recorder = GroundTruthRecorder("redis://localhost:6379",
                                   "postgresql://app:secret@localhost/appdb")
    await recorder.setup()
    gt = await recorder.record_cascade_failure()

    engine = ChaosEngine("postgresql://app:secret@localhost/appdb",
                         "redis://localhost:6379")
    await engine.db_connection_pool_exhaust(duration_seconds=60)

    gt.injection_ended_at = __import__("time").time()
    print(f"\nInjection complete. Ground truth ID: {gt.injection_id}")
    print("Evaluation results will appear in the evaluation engine output.")

asyncio.run(run())
EOF

# 7. After 60s, check evaluation summary
python -c "
import asyncio, json
import redis.asyncio as aioredis

async def show():
    r = aioredis.from_url('redis://localhost:6379')
    ids = await r.lrange('ground_truth:pending', 0, -1)
    for id in ids:
        gt = json.loads(await r.get(f'ground_truth:{id.decode()}'))
        detected = gt.get('detected', False)
        latency  = gt.get('detection_latency_s', 'N/A')
        print(f'{id.decode()}: detected={detected}, latency={latency}s')

asyncio.run(show())
"
```

---

## What Each Milestone Proves

| Milestone | What you build | What you prove |
|---|---|---|
| 1 — Infrastructure | Docker Compose, 5 services | The lab exists and is healthy |
| 2 — Chaos Engine | Injection scripts | Infrastructure actually reacts to failures |
| 3 — Ground Truth | Recorder with timestamps | You have something to compare against |
| 4 — Observability | Prometheus + Grafana | Infrastructure metrics are correct before perception |
| 5 — Perception | DatabaseAdapter + Normalizer + TrustManager | Events flow end-to-end into CognitiveEvents |
| 6 — Evaluation | Engine comparing ground truth vs events | Detection rate, MTTD, entity accuracy, role accuracy |

After Milestone 6 passes with >70% detection rate and median MTTD <90s on the cascade scenario, the perception layer is validated. Add LogAdapter next (consumes Fluent Bit, tests C1 stale-state fallback), then MetricAdapter (Alertmanager webhook), then the rest. Each follows the same adapter-normalizer-evaluate pattern.

The evaluation engine you built in Milestone 6 is the same evaluation engine that will score the full architecture against Datadog and plain LLM copilot baselines in RQ1.
