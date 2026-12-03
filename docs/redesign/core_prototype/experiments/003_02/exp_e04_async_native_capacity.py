"""E04 Experiment: Async Native inline sync vs async vs thread-pool + 2-level capacity + deadlock counterexample.

Verifies ADR-005 Section 2:
1. Short-task overhead: inline sync vs async def vs asyncio.to_thread.
2. Two concurrent Invocations sharing global_capacity=4 and Map local max_parallelism=3:
   peak active attempts <= min(global, local); backoff releases both slots.
3. Bounded-timeout counterexample demonstrating capacity deadlock when an async Operator
   awaits another Unit while holding a global capacity slot.
"""

from __future__ import annotations

import asyncio
import gc
import json
import statistics
import time
from typing import Any


async def _bench_dispatch_modes(n: int = 2_000, repeats: int = 5) -> dict[str, Any]:
    def sync_op(x: int) -> int:
        return x + 1

    async def async_op(x: int) -> int:
        return x + 1

    async def run_inline_sync() -> None:
        acc = 0
        for i in range(n):
            acc += sync_op(i)
        assert acc > 0

    async def run_async_await() -> None:
        acc = 0
        for i in range(n):
            acc += await async_op(i)
        assert acc > 0

    async def run_thread_pool() -> None:
        acc = 0
        for i in range(n):
            acc += await asyncio.to_thread(sync_op, i)
        assert acc > 0

    results = {}
    for name, fn in (
        ("inline_sync", run_inline_sync),
        ("async_await", run_async_await),
        ("to_thread_pool", run_thread_pool),
    ):
        await fn()  # warmup
        gc.collect()
        samples = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            await fn()
            samples.append(round((time.perf_counter() - t0) * 1000.0, 3))
        med = statistics.median(samples)
        results[name] = {
            "n_calls": n,
            "median_ms": round(med, 3),
            "us_per_call": round((med * 1000.0) / n, 2),
            "samples_ms": samples,
        }
    return results


async def _test_two_level_capacity_and_backoff() -> dict[str, Any]:
    global_sem = asyncio.Semaphore(4)
    global_active = 0
    global_peak = 0
    per_inv_peak: dict[str, int] = {"inv1": 0, "inv2": 0}
    per_inv_active: dict[str, int] = {"inv1": 0, "inv2": 0}
    retried = set()

    async def run_map(inv_id: str, items: list[int], local_limit: int) -> list[int]:
        local_sem = asyncio.Semaphore(local_limit)

        async def run_unit(item: int) -> int:
            nonlocal global_active, global_peak
            for attempt in range(2):
                # Acquire local then global ONLY during active attempt (backoff happens outside BOTH)
                async with local_sem:
                    async with global_sem:
                        global_active += 1
                        global_peak = max(global_peak, global_active)
                        per_inv_active[inv_id] += 1
                        per_inv_peak[inv_id] = max(per_inv_peak[inv_id], per_inv_active[inv_id])
                        try:
                            await asyncio.sleep(0.008)
                            key = (inv_id, item)
                            if item == 0 and key not in retried:
                                retried.add(key)
                                failed = True
                            else:
                                failed = False
                        finally:
                            per_inv_active[inv_id] -= 1
                            global_active -= 1
                if not failed:
                    return item * 2
                # Backoff outside both semaphores
                await asyncio.sleep(0.015)
            raise RuntimeError("unreachable")

        return list(await asyncio.gather(*(run_unit(i) for i in items)))

    out1, out2 = await asyncio.gather(
        run_map("inv1", list(range(8)), local_limit=3),
        run_map("inv2", list(range(8)), local_limit=3),
    )
    return {
        "global_limit": 4,
        "local_limit": 3,
        "observed_global_peak": global_peak,
        "observed_per_inv_peak": per_inv_peak,
        "inv1_len": len(out1),
        "inv2_len": len(out2),
        "bounds_respected": global_peak <= 4 and all(v <= 3 for v in per_inv_peak.values()),
    }


async def _test_nested_wait_capacity_deadlock_counterexample() -> dict[str, Any]:
    """Bounded counterexample: parent holds the sole global slot while awaiting a child unit."""
    global_sem = asyncio.Semaphore(1)

    async def child_unit() -> str:
        async with global_sem:
            return "child-done"

    async def parent_operator() -> str:
        async with global_sem:
            # Deadlocks because parent holds global_sem while awaiting child_unit which needs global_sem
            return await child_unit()

    deadlocked = False
    try:
        await asyncio.wait_for(parent_operator(), timeout=0.05)
    except asyncio.TimeoutError:
        deadlocked = True
    return {"capacity_deadlock_reproduced_under_timeout": deadlocked}


async def run_e04_suite() -> dict[str, Any]:
    return {
        "dispatch_modes": await _bench_dispatch_modes(),
        "two_level_capacity": await _test_two_level_capacity_and_backoff(),
        "deadlock_counterexample": await _test_nested_wait_capacity_deadlock_counterexample(),
    }


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run_e04_suite()), indent=2))
