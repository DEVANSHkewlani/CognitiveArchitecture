import asyncio
import argparse
import sys
from chaos.engine import ChaosEngine

DB_URL    = "postgresql://app:secret@localhost/appdb"
REDIS_URL = "redis://localhost:6379"

async def scenario_cascade_failure(duration: int = 60):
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
    await engine.db_connection_pool_exhaust(duration_seconds=duration)

async def scenario_lock_then_latency(duration: int = 45):
    """
    Lock contention produces high latency downstream.
    Tests multi-hop causal chain detection.
    """
    engine = ChaosEngine(DB_URL, REDIS_URL)
    print("=== Lock then Latency Scenario ===")
    print("Expected: lock contention + latency spike")
    await asyncio.gather(
        engine.db_lock_contention(duration_seconds=duration),
        engine.service_latency_spike(duration_seconds=duration),
    )

async def scenario_deployment_context(duration: int = 60):
    """
    Deploy during a latency spike.
    Tests [C2]: the deployment flag should suppress anomaly signals during the window.
    After flag deletion, any remaining latency should be detected as a regression.
    """
    engine = ChaosEngine(DB_URL, REDIS_URL)
    print("=== Deployment Context Scenario ===")
    print("Expected: deployment flag in Redis, then latency spike")
    await asyncio.gather(
        engine.service_latency_spike(duration_seconds=duration),
        engine.deployment_simulation("svc:auth-service"),
    )

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run chaos scenarios for the DCA lab")
    parser.add_argument("--scenario", type=str, default="cascade",
                        choices=["cascade", "lock_latency", "deployment"],
                        help="Which chaos scenario to run")
    parser.add_argument("--duration", type=int, default=60,
                        help="Duration of the chaos event in seconds")
    args = parser.parse_args()

    if args.scenario == "cascade":
        asyncio.run(scenario_cascade_failure(args.duration))
    elif args.scenario == "lock_latency":
        asyncio.run(scenario_lock_then_latency(args.duration))
    elif args.scenario == "deployment":
        asyncio.run(scenario_deployment_context(args.duration))
