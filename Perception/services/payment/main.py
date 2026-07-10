import asyncio
import time
import httpx
from fastapi import FastAPI, Request
from prometheus_client import (
    Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
)
from fastapi.responses import Response
import redis.asyncio as aioredis
import os

app = FastAPI()

request_counter   = Counter("payment_requests_total", "Total requests", ["status"])
latency_histogram = Histogram("payment_request_duration_seconds", "Request latency")
redis_client: aioredis.Redis | None = None
auth_service_url = os.environ.get("AUTH_SERVICE_URL", "http://auth-service:8001")

@app.on_event("startup")
async def startup():
    global redis_client
    redis_url = os.environ.get("REDIS_URL", "redis://redis:6379")
    redis_client = aioredis.from_url(redis_url)

@app.get("/health")
async def health():
    return {"status": "ok", "service": "payment-service"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.post("/payment/charge")
async def charge(request: Request):
    start = time.time()
    try:
        # Verify token with auth-service
        async with httpx.AsyncClient() as client:
            resp = await client.get(f"{auth_service_url}/auth/verify", timeout=5.0)
            if resp.status_code != 200:
                raise Exception("Auth verification failed")
                
        duration = time.time() - start
        latency_histogram.observe(duration)
        request_counter.labels(status="200").inc()
        return {"status": "success", "transaction_id": "tx_123456"}
    except Exception as e:
        request_counter.labels(status="500").inc()
        raise
