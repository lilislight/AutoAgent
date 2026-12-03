"""Prototype 01.1 Benchmark Suite (Section D of 002-原型分层审查与修复任务.md).

Preserves 01 baseline (benchmarks/results.json) and writes 01.1 raw per-iteration
samples + summary stats to benchmarks/results-01.1.json.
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

from pydantic import BaseModel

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
    freeze,
)


class RecordModel(BaseModel):
    id: int
    name: str
    tags: list[str]
    meta: dict[str, Any]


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
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


async def _measure_with_samples(
    name: str,
    coro_fn: Callable[[], Coroutine[Any, Any, int]],
    *,
    warmup: int = 1,
    repeats: int = 7,
    units_per_run: int = 1,
    notes: str = "",
) -> dict[str, Any]:
    for _ in range(warmup):
        await coro_fn()
    gc.collect()

    wall_samples: list[float] = []
    cpu_samples: list[float] = []
    peak_alloc_samples: list[float] = []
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

        wall_samples.append(round((t_wall1 - t_wall0) * 1000.0, 3))
        cpu_samples.append(round((t_cpu1 - t_cpu0) * 1000.0, 3))
        peak_alloc_samples.append(round(peak_bytes / (1024.0 * 1024.0), 4))

    wall_sorted = sorted(wall_samples)
    med_ms = statistics.median(wall_sorted)
    p95_ms = _percentile(wall_sorted, 95)
    med_cpu = statistics.median(cpu_samples)
    throughput = (units_per_run / (med_ms / 1000.0)) if med_ms > 0 else 0.0

    return {
        "name": name,
        "notes": notes,
        "warmup": warmup,
        "repeats": repeats,
        "units_per_run": units_per_run,
        "commits_per_run": commits_per_run,
        "median_wall_ms": round(med_ms, 3),
        "p95_wall_ms": round(p95_ms, 3),
        "median_cpu_ms": round(med_cpu, 3),
        "throughput_units_per_sec": round(throughput, 1),
        "max_peak_tracemalloc_mb": round(max(peak_alloc_samples), 4),
        "process_max_rss_mb_cumulative": round(_rss_mb(), 2),
        "samples": {
            "wall_ms": wall_samples,
            "cpu_ms": cpu_samples,
            "peak_tracemalloc_mb": peak_alloc_samples,
        },
    }


async def bench_rich_context_separated() -> list[dict[str, Any]]:
    """Measure nested dict/list + Pydantic collection + 50 top-level keys with init vs step update separated."""
    nested_dict = {f"bucket_{i}": [{"k": j, "vals": [j, j + 1, j + 2]} for j in range(20)] for i in range(50)}
    pydantic_models = [RecordModel(id=i, name=f"rec-{i}", tags=["a", "b", "c"], meta={"score": i}) for i in range(500)]
    raw_init_ctx: dict[str, Any] = {
        "nested_dict": nested_dict,
        "models": pydantic_models,
        "counter": 0,
    }
    for k in range(47):
        raw_init_ctx[f"extra_key_{k}"] = {"idx": k, "payload": list(range(20))}

    # 1. Measure one-time initial context freeze cost
    async def _only_freeze() -> int:
        _ = freeze(raw_init_ctx)
        return 0

    b_init = await _measure_with_samples(
        "d1a_rich_ctx_initial_freeze_only",
        _only_freeze,
        warmup=1,
        repeats=5,
        units_per_run=1,
        notes="One-time freeze of nested dict (1000 items) + 500 Pydantic models + 50 top-level keys.",
    )

    # 2. Measure 50-step small-field read & update over pre-frozen rich Context (excludes compilation)
    frozen_ctx = freeze(raw_init_ctx)
    steps = 50

    def bump(n: int) -> int:
        return n + 1

    op = Operator(bump, id="bump")
    nodes = [
        Node(f"s{i}", op, input_mapping=Context.counter, output_binding={"counter": Result}, replay_safe=True)
        for i in range(steps)
    ]
    edges = [Edge(f"s{i}", f"s{i + 1}") for i in range(steps - 1)]
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")
    ir = rt.compile(Workflow("rich-ctx-50steps", nodes=nodes, edges=edges, max_steps=steps + 10))

    async def _run_steps() -> int:
        res = await rt.run(ir, initial_context=frozen_ctx, store=InMemoryCommitStore(record_commits=False))
        assert res.output == steps
        assert len(res.context["models"]) == 500
        return res.commit_count

    b_steps = await _measure_with_samples(
        "d1b_rich_ctx_50steps_small_update",
        _run_steps,
        warmup=1,
        repeats=7,
        units_per_run=steps,
        notes="50 steps reading/updating 'counter' with pre-frozen rich Context (nested dict + 500 Pydantic models + 50 keys); excludes compile.",
    )

    # 3. Measure 50 steps reading a small Pydantic model field via FrozenModel attribute access
    def read_model_count(n: int) -> int:
        return n + 1

    wf_read = Workflow(
        "rich-ctx-model-read",
        nodes=[
            Node(
                f"s{i}",
                Operator(read_model_count, id="rmc"),
                input_mapping=lambda v: v.context["counter"] + len(v.context["models"][0].tags),
                output_binding={"counter": Result},
                replay_safe=True,
            )
            for i in range(steps)
        ],
        edges=[Edge(f"s{i}", f"s{i + 1}") for i in range(steps - 1)],
        max_steps=steps + 10,
    )
    ir_read = rt.compile(wf_read)

    async def _run_model_read() -> int:
        res = await rt.run(ir_read, initial_context=frozen_ctx, store=InMemoryCommitStore(record_commits=False))
        assert res.output == steps * 4
        return res.commit_count

    b_read = await _measure_with_samples(
        "d1c_rich_ctx_50steps_frozen_model_read",
        _run_model_read,
        warmup=1,
        repeats=7,
        units_per_run=steps,
        notes="50 steps reading FrozenModel nested field from rich Context without thawing whole Context.",
    )

    return [b_init, b_steps, b_read]


async def bench_chain_1k_p2_vs_merged() -> list[dict[str, Any]]:
    n = 1_000

    def inc(x: int) -> int:
        return x + 1

    op = Operator(inc, id="inc")
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")

    ir_def = rt.compile(
        Workflow(
            "chain-1k-p2",
            nodes=[Node(f"n{i}", op, input_mapping=InvocationInput if i == 0 else None, replay_safe=True) for i in range(n)],
            edges=[Edge(f"n{i}", f"n{i + 1}") for i in range(n - 1)],
            max_steps=n + 10,
        )
    )
    ir_mrg = rt.compile(
        Workflow(
            "chain-1k-mrg",
            nodes=[
                Node(f"n{i}", op, input_mapping=InvocationInput if i == 0 else None, replay_safe=True, merge_p2_p6=True)
                for i in range(n)
            ],
            edges=[Edge(f"n{i}", f"n{i + 1}") for i in range(n - 1)],
            max_steps=n + 10,
        )
    )

    async def _run_def() -> int:
        res = await rt.run(ir_def, 0, store=InMemoryCommitStore(record_commits=False))
        assert res.output == n
        return res.commit_count

    async def _run_mrg() -> int:
        res = await rt.run(ir_mrg, 0, store=InMemoryCommitStore(record_commits=False))
        assert res.output == n
        return res.commit_count

    return [
        await _measure_with_samples("d2a_chain_1k_independent_p2", _run_def, warmup=1, repeats=7, units_per_run=n, notes="Excludes compile; trace_mode=off."),
        await _measure_with_samples("d2b_chain_1k_merged_p2_p6", _run_mrg, warmup=1, repeats=7, units_per_run=n, notes="Excludes compile; trace_mode=off."),
    ]


async def bench_map_1k_and_loop_1k() -> list[dict[str, Any]]:
    rt = Runtime(store=InMemoryCommitStore(record_commits=False), trace_mode="off")

    # Map 1000 dicts (tests A01 per-attempt isolated materialization cost)
    def proc(d: dict[str, int]) -> int:
        return d["v"] * 2

    ir_map = rt.compile(
        Workflow("map-1k-dict", [Node("m", Operator(proc, id="proc"), input_mapping=InvocationInput, map=Map(max_parallelism=32))], [])
    )
    payload = [{"v": i} for i in range(1_000)]

    async def _run_map() -> int:
        res = await rt.run(ir_map, payload, store=InMemoryCommitStore(record_commits=False))
        assert len(res.output) == 1_000
        return res.commit_count

    # 1000-round fixed loop
    rounds = 1_000
    ir_loop = rt.compile(
        Workflow(
            "loop-1k-fixed",
            entry="step",
            output_node="done",
            max_steps=rounds + 10,
            max_loop_iterations=rounds + 10,
            initial_context={"count": 0},
            nodes=[
                Node("step", Operator(lambda n: n + 1, id="tick"), input_mapping=Context.count, output_binding={"count": Result}),
                Node("done", Operator(lambda x: x, id="done")),
            ],
            edges=[
                Edge("step", "step", condition=lambda v: v.result < rounds),
                Edge("step", "done", condition=lambda v: v.result >= rounds),
            ],
        )
    )

    async def _run_loop() -> int:
        res = await rt.run(ir_loop, store=InMemoryCommitStore(record_commits=False))
        assert res.output == rounds
        return res.commit_count

    return [
        await _measure_with_samples("d3_map_1000_dict_isolated_p32", _run_map, warmup=1, repeats=5, units_per_run=1000, notes="1000 dict items with A01 canonical freeze + per-attempt isolated materialization."),
        await _measure_with_samples("d4_loop_1k_fixed_state", _run_loop, warmup=1, repeats=5, units_per_run=rounds, notes="1000-round fixed-state loop; excludes compile."),
    ]


async def main() -> None:
    results: list[dict[str, Any]] = []
    results.extend(await bench_rich_context_separated())
    results.extend(await bench_chain_1k_p2_vs_merged())
    results.extend(await bench_map_1k_and_loop_1k())

    payload = {
        "prototype_version": "01.1",
        "environment": {
            "python_version": sys.version.split()[0],
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "trace_mode": "off",
            "record_commits": False,
        },
        "methodology_notes": [
            "Workflow compilation and fixture construction are excluded from run timings unless explicitly named (d1a).",
            "Each benchmark records all raw per-iteration wall_ms, cpu_ms, and peak_tracemalloc_mb samples (repeats=5..7); p95 is linear interpolation over small sample size and should be read alongside raw samples.",
            "process_max_rss_mb_cumulative is Linux ru_maxrss (cumulative process high-water mark), not per-case delta; peak_tracemalloc_mb reflects per-run Python heap allocation peak.",
            "No V2 comparison is included in 01.1 because V2 uses different persistence/state abstractions; fair cross-version comparison is deferred until B-class RuntimeState/CommitStore design settles.",
        ],
        "benchmarks": results,
    }

    out_path = Path(__file__).resolve().parent / "results-01.1.json"
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    print(f"Prototype 01.1 Benchmark complete. Saved to {out_path}")
    print(f"{'Benchmark':<38} {'Med(ms)':>9} {'P95(ms)':>9} {'Units/s':>10} {'Commits':>8} {'PeakMB':>8}")
    for b in results:
        print(
            f"{b['name']:<38} {b['median_wall_ms']:>9.2f} {b['p95_wall_ms']:>9.2f} "
            f"{b['throughput_units_per_sec']:>10.1f} {b['commits_per_run']:>8d} {b['max_peak_tracemalloc_mb']:>8.4f}"
        )


if __name__ == "__main__":
    asyncio.run(main())
