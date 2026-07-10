import asyncio
import asyncpg
import httpx
import json
import time
from enum import Enum
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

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
    ended_at: Optional[datetime] = None
    expected_signals: list[str] = field(default_factory=list)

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
                # Wait max 2 seconds to connect to prevent blocking the scenario entirely
                conn = await asyncio.wait_for(asyncpg.connect(self.db_url), timeout=2.0)
                await conn.execute("BEGIN")  # hold transaction
                connections.append(conn)
            except Exception as e:
                # pool already saturated or timeout
                pass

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
                try:
                    await conn2.execute("ROLLBACK")
                except Exception:
                    pass

        await asyncio.gather(
            asyncio.sleep(duration_seconds),
            try_lock()
        )

        try:
            await conn1.execute("ROLLBACK")
            await conn1.close()
        except Exception:
            pass
            
        try:
            await conn2.close()
        except Exception:
            pass

        event.ended_at = datetime.utcnow()
        print("[CHAOS] Lock contention ended")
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
                    # Drive 500 errors by hit endpoint with header/invalid requests
                    await client.get(f"{service_url}/auth/verify",
                                    headers={"Authorization": "Bearer INVALID_TOKEN"},
                                    timeout=2.0)
                except Exception:
                    pass
                await asyncio.sleep(0.1)

        event.ended_at = datetime.utcnow()
        print("[CHAOS] Error rate spike ended")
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
        print("[CHAOS] Latency spike ended")
        return event

    async def deployment_simulation(self, entity_id: str):
        """
        Set and then clear the deployment flag in Redis.
        Tests [C2]: context flag lifecycle contract.
        """
        import redis.asyncio as aioredis
        r = aioredis.from_url(self.redis_url)

        event = ChaosEvent(
            chaos_type=ChaosType.DEPLOYMENT_SIMULATION,
            target=entity_id,
            started_at=datetime.utcnow(),
            expected_signals=[]
        )
        self._active.append(event)

        print(f"[CHAOS] Simulating deployment on {entity_id}")
        await r.set(f"flag:deployment:{entity_id}", "true", ex=3600)
        await asyncio.sleep(30)  # "deployment" takes 30 seconds
        await r.delete(f"flag:deployment:{entity_id}")  # C2: explicit delete
        print(f"[CHAOS] Deployment complete, flag cleared")
        event.ended_at = datetime.utcnow()
        return event
