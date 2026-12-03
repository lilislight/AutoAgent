"""Executable Benchmark Suite for AutoAgent Core Prototype 01.

Runs all 8 required workloads from 001-可执行原型任务.md and writes raw results to
benchmarks/results.json.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
import gc
import json
import math
import os
from pathlib import Path
import platform
import resource
import statistics
import sys
import time
import tracemalloc
from typing import Any, Callable, Coroutine

from core import (
    Context,
    Edge,
    InMemoryCommitStore,
    InvocationInput,
    Map,
    Node,
    Operator,
    Result,
    RetryPolicy,
    Runtime,
    Stream,
    StreamMeta,
    Workflow,
    get_resource,
)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


def _rss_mb() -> float:
    # Linux ru_maxrss is in KiB
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


async def _measure(
    name: str,
    coro_fn: Callable[[], Coroutine[Any, Any, int]],
    *,
    warmup: int = 1,
    repeats: int = 5,
    units_per_run: int = 1,
) -> dict[str, Any]:
    for _ in range(warmup):
        await coro_fn()
    gc.collect()

    wall_ms: list[float] = []
    cpu_ms: list[float] = []
    peak_alloc_mb: list[float] = []
    commits_per_run = 0

    for _ in range(repeats):
        tracemalloc.start()
        t_wall0 = time.perf_counter()
        t_cpu0 = time.process_time()
        commits_per_run = await coro_fn()
        t_cpu1 = time.process_time()
        t_wall1 = time.perf_counter()
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        wall_ms.append((t_wall1 - t_wall0) * 1000.0)
        cpu_ms.append((t_cpu1 - t_cpu0) * 1000.0)
        peak_alloc_mb.append(peak_bytes / (1024.0 * 1024.0))

    wall_sorted = sorted(wall_ms)
    med_ms = statistics.median(wall_sorted)
    p95_ms = _percentile(wall_sorted, 95)
    p99_ms = _percentile(wall_sorted, 99)
    med_cpu_ms = statistics.median(cpu_ms)
    throughput = (units_per_run / (med_ms / 1000.0)) if med_ms > 0 else 0.0

    return {
        "name": name,
        "warmup": warmup,
        "repeats": repeats,
        "units_per_run": units_per_run,
        "commits_per_run": commits_per_run,
        "median_wall_ms": round(med_ms, 3),
        "p95_wall_ms": round(p95_ms, 3),
        "p99_wall_ms": round(p99_ms, 3),
        "median_cpu_ms": round(med_cpu_ms, 3),
        "throughput_units_per_sec": round(throughput, 1),
        "peak_tracemalloc_mb": round(max(peak_alloc_mb), 3),
        "process_max_rss_mb": round(_rss_mb(), 2),
    }


def _build_chain_workflow(n: int, *, merge_p2_p6: bool = False) -> Workflow:
    def inc(x: int) -> int:
        return x + 1

    op = Operator(inc, id="inc")
    nodes = [
        Node(
            id=f"n{i}",
            executable=op,
            input_mapping=InvocationInput if i == 0 else None,
            replay_safe=True,
            merge_p2_p6=merge_p2_p6,
        )
        for i in range(n)
    ]
    edges = [Edge(f"n{i}", f"n{i + 1}") for i in range(n - 1)]
    return Workflow(id=f"chain-{n}", nodes=nodes, edges=edges, max_steps=n + 10)


async def bench_1_simple_10k() -> dict[str, Any]:
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
    ir = rt.compile(_build_chain_workflow(10_000, merge_p2_p6=False))

    async def _run() -> int:
        res = await rt.run(ir, 0, store=InMemoryCommitStore(record_commits=False))
        assert res.output == 10_000
        return res.commit_count

    return await _measure("1_simple_10k_nodes_default_p2", _run, warmup=1, repeats=3, units_per_run=10_000)


async def bench_2_map(size: int) -> dict[str, Any]:
    def double(x: int) -> int:
        return x * 2

    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
    wf = Workflow(
        id=f"map-{size}",
        nodes=[Node("m", Operator(double, id="dbl"), input_mapping=InvocationInput, map=Map(max_parallelism=32))],
        edges=[],
    )
    ir = rt.compile(wf)
    data = list(range(size))

    async def _run() -> int:
        res = await rt.run(ir, data, store=InMemoryCommitStore(record_commits=False))
        assert len(res.output) == size
        return res.commit_count

    repeats = 3 if size >= 10_000 else 5
    return await _measure(f"2_map_{size}_p32", _run, warmup=1, repeats=repeats, units_per_run=size)


async def bench_3_large_context(mb: int) -> dict[str, Any]:
    blob = "x" * (mb * 1024 * 1024)
    steps = 50

    def bump(n: int) -> int:
        return n + 1

    op = Operator(bump, id="bump")
    nodes = [
        Node(
            id=f"s{i}",
            executable=op,
            input_mapping=Context.counter,
            output_binding={"counter": Result},
            replay_safe=True,
        )
        for i in range(steps)
    ]
    edges = [Edge(f"s{i}", f"s{i + 1}") for i in range(steps - 1)]
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
    ir = rt.compile(Workflow(id=f"large-ctx-{mb}mb", nodes=nodes, edges=edges, max_steps=steps + 10))
    init_ctx = {"blob": blob, "counter": 0}

    async def _run() -> int:
        res = await rt.run(ir, initial_context=init_ctx, store=InMemoryCommitStore(record_commits=False))
        assert res.output == steps
        assert len(res.context["blob"]) == len(blob)
        return res.commit_count

    return await _measure(f"3_large_context_{mb}mb_50steps", _run, warmup=1, repeats=5, units_per_run=steps)


async def bench_4_loop_1k(*, growing_history: bool) -> dict[str, Any]:
    rounds = 1_000

    def tick(n: int) -> int:
        return n + 1

    if growing_history:
        def bind(v: Any) -> dict[str, Any]:
            hist = list(v.context["history"])
            hist.append(v.result)
            return {"count": v.result, "history": hist}

        init_ctx: dict[str, Any] = {"count": 0, "history": []}
        name = "4b_loop_1k_growing_history"
    else:
        bind = {"count": Result}
        init_ctx = {"count": 0}
        name = "4a_loop_1k_fixed_state"

    wf = Workflow(
        id=name,
        entry="step",
        output_node="done",
        max_steps=rounds + 10,
        max_loop_iterations=rounds + 10,
        initial_context=init_ctx,
        nodes=[
            Node("step", Operator(tick, id="tick"), input_mapping=Context.count, output_binding=bind),
            Node("done", Operator(lambda x: x, id="done")),
        ],
        edges=[
            Edge("step", "step", condition=lambda v: v.result < rounds),
            Edge("step", "done", condition=lambda v: v.result >= rounds),
        ],
    )
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
    ir = rt.compile(wf)

    async def _run() -> int:
        res = await rt.run(ir, store=InMemoryCommitStore(record_commits=False))
        assert res.output == rounds
        assert len(res.state.active_occurrences) == 0
        return res.commit_count

    return await _measure(name, _run, warmup=1, repeats=3, units_per_run=rounds)


async def bench_5_map_single_item_retry() -> dict[str, Any]:
    async def _run() -> int:
        failed_once = False
        calls = 0

        def work(i: int) -> int:
            nonlocal failed_once, calls
            calls += 1
            if i == 50 and not failed_once:
                failed_once = True
                raise RuntimeError("transient")
            return i * 2

        wf = Workflow(
            id="map-retry",
            nodes=[
                Node(
                    "m",
                    Operator(work, id="work"),
                    input_mapping=InvocationInput,
                    map=Map(max_parallelism=16),
                    retry=RetryPolicy(max_attempts=2, backoff_seconds=0.0),
                    replay_safe=True,
                )
            ],
            edges=[],
        )
        rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
        res = await rt.run(wf, list(range(100)))
        assert len(res.output) == 100 and calls == 101
        return res.commit_count

    return await _measure("5_map_100_single_item_retry", _run, warmup=1, repeats=5, units_per_run=100)


async def bench_6_stream_retry_isolation() -> dict[str, Any]:
    class ConcatReducer:
        def initial(self) -> list[str]:
            return []

        def add(self, state: list[str], chunk: str) -> list[str]:
            return [*state, chunk]

        def finish(self, state: list[str], meta: StreamMeta) -> str:
            return "".join(state)

    async def _run() -> int:
        closed = 0
        total_commits = 0
        rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")

        for idx in range(50):
            failed = False

            async def gen(x: int) -> AsyncIterator[str]:
                nonlocal failed, closed
                try:
                    yield f"a{x}-"
                    if not failed:
                        failed = True
                        raise RuntimeError("drop")
                    yield "ok"
                finally:
                    closed += 1

            wf = Workflow(
                id="stream-retry",
                nodes=[
                    Node(
                        "s",
                        Operator(gen, id="gen"),
                        input_mapping=InvocationInput,
                        stream=Stream(reducer=ConcatReducer(), retry_after_emit=True),
                        retry=RetryPolicy(max_attempts=2, backoff_seconds=0.0),
                        replay_safe=True,
                    )
                ],
                edges=[],
            )
            res = await rt.run(wf, idx, store=InMemoryCommitStore(record_commits=False))
            assert res.output == f"a{idx}-ok"
            total_commits += res.commit_count

        assert closed == 100
        return total_commits

    return await _measure("6_stream_50x_retry_isolation", _run, warmup=1, repeats=5, units_per_run=50)


async def bench_7_concurrent_multi_invocation() -> dict[str, Any]:
    async def read_res(x: int) -> str:
        tag = get_resource("tenant")
        await asyncio.sleep(0)
        return f"{tag}:{x}"

    wf = Workflow(
        id="multi-inv",
        nodes=[Node("n", Operator(read_res, id="read_res"), input_mapping=InvocationInput, map=Map(max_parallelism=4))],
        edges=[],
    )
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
    ir = rt.compile(wf)

    async def _run() -> int:
        tasks = [
            rt.run(
                ir,
                list(range(10)),
                invocation_id=f"inv-{i}",
                resources={"tenant": f"t{i}"},
                store=InMemoryCommitStore(record_commits=False),
            )
            for i in range(20)
        ]
        results = await asyncio.gather(*tasks)
        for i, r in enumerate(results):
            assert all(item.startswith(f"t{i}:") for item in r.output)
        return sum(r.commit_count for r in results)

    return await _measure("7_concurrent_20_invocations_x10", _run, warmup=1, repeats=5, units_per_run=200)


async def bench_8_p2_vs_merged_p2_p6() -> tuple[dict[str, Any], dict[str, Any]]:
    n = 1_000
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
    ir_def = rt.compile(_build_chain_workflow(n, merge_p2_p6=False))
    ir_mrg = rt.compile(_build_chain_workflow(n, merge_p2_p6=True))

    async def _run_def() -> int:
        res = await rt.run(ir_def, 0, store=InMemoryCommitStore(record_commits=False))
        assert res.output == n
        return res.commit_count

    async def _run_mrg() -> int:
        res = await rt.run(ir_mrg, 0, store=InMemoryCommitStore(record_commits=False))
        assert res.output == n
        return res.commit_count

    r_def = await _measure("8a_chain_1k_independent_p2", _run_def, warmup=1, repeats=5, units_per_run=n)
    r_mrg = await _measure("8b_chain_1k_merged_p2_p6", _run_mrg, warmup=1, repeats=5, units_per_run=n)
    return r_def, r_mrg


async def main() -> None:
    results: list[dict[str, Any]] = []
    results.append(await bench_1_simple_10k())
    for sz in (100, 1_000, 10_000):
        results.append(await bench_2_map(sz))
    for mb in (1, 10, 50):
        results.append(await bench_3_large_context(mb))
    results.append(await bench_4_loop_1k(growing_history=False))
    results.append(await bench_4_loop_1k(growing_history=True))
    results.append(await bench_5_map_single_item_retry())
    results.append(await bench_6_stream_retry_isolation())
    results.append(await bench_7_concurrent_multi_invocation())
    r_def, r_mrg = await bench_8_p2_vs_merged_p2_p6()
    results.extend([r_def, r_mrg])

    payload = {
        "environment": {
            "python_version": sys.version.split()[0],
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "trace_mode": "off",
            "record_commits": False,
        },
        "benchmarks": results,
    }

    out_path = Path(__file__).resolve().parent / "results.json"
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    print(f"Benchmark complete. Saved raw results to {out_path}")
    print(f"{'Benchmark':<34} {'Med(ms)':>9} {'P95(ms)':>9} {'Units/s':>10} {'Commits':>9} {'PeakMB':>8}")
    for b in results:
        print(
            f"{b['name']:<34} {b['median_wall_ms']:>9.2f} {b['p95_wall_ms']:>9.2f} "
            f"{b['throughput_units_per_sec']:>10.1f} {b['commits_per_run']:>9d} {b['peak_tracemalloc_mb']:>8.3f}"
        )


if __name__ == "__main__":
    asyncio.run(main())
