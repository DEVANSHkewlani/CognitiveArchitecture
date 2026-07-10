import asyncio
import time
import random
import asyncpg
from fastapi import FastAPI, Request
from prometheus_client import (
    Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
)
from fastapi.responses import Response
import redis.asyncio as aioredis
import os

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
redis_client: aioredis.Redis | None = None

@app.on_event("startup")
async def startup():
    global pool, redis_client
    database_url = os.environ.get("DATABASE_URL", "postgresql://app:secret@postgres/appdb")
    redis_url = os.environ.get("REDIS_URL", "redis://redis:6379")
    
    pool = await asyncpg.create_pool(
        database_url,
        min_size=2, max_size=20
    )
    pool_max_gauge.set(20)
    redis_client = aioredis.from_url(redis_url)

@app.get("/health")
async def health():
    return {"status": "ok", "service": "auth-service"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/auth/verify")
async def verify_token(request: Request):
    start = time.time()
    
    # Check if chaos engine injected latency
    latency_ms = 0
    if redis_client:
        try:
            val = await redis_client.get("chaos:inject_latency_ms")
            if val:
                latency_ms = int(val)
        except Exception:
            pass
            
    if latency_ms > 0:
        await asyncio.sleep(latency_ms / 1000.0)
        
    try:
        async with pool.acquire() as conn:
            pool_active_gauge.set(pool.get_size())
            # Simple query to simulate database load
            await conn.fetchval("SELECT 1")
        
        duration = time.time() - start
        latency_histogram.observe(duration)
        request_counter.labels(status="200").inc()
        return {"valid": True}
    except Exception as e:
        request_counter.labels(status="500").inc()
        error_rate_gauge.set(0.95)  # spike error rate when DB fails
        raise
