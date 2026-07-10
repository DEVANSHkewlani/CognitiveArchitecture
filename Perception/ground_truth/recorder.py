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
    injection_ended_at: Optional[float]

    # What signals we EXPECT to see from the perception layer
    expected_event_types: list[str]
    expected_entity_ids: list[str]
    expected_severity: str         # "warning" | "critical"
    expected_max_detection_delay_seconds: float  # MTTD budget for this scenario

    # Filled in by evaluation engine after the fact
    detected_event_ids: Optional[list[str]] = None
    detection_latency_seconds: Optional[float] = None
    detected: Optional[bool] = None

class GroundTruthRecorder:
    def __init__(self, redis_url: str, pg_url: str):
        self.redis_url = redis_url
        self.pg_url = pg_url
        self.redis: Optional[aioredis.Redis] = None

    async def setup(self):
        self.redis = aioredis.from_url(self.redis_url)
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
        PostgreSQL (for permanent record).
        """
        if not self.redis:
            self.redis = aioredis.from_url(self.redis_url)
            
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
