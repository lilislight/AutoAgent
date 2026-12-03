"""E02 Experiment: Data Conversion & Isolation Path Microbenchmark (V2 vs Prototype 01.1 vs Candidate).

Uses IDENTICAL contracts and payloads across:
1. V2 actual ValueContract + autoagent.core.runtime.values.freeze/thaw path
2. Prototype 01.1 actual core.contracts.ValueContract + core.values.freeze/thaw path
3. Candidate: owned immutable canonical + direct typed materialization (no JSON text roundtrip)

Covers 3 contract shapes (TypedDict, Pydantic BaseModel with nested list/dict,
Pydantic BaseModel with custom @field_validator + @field_serializer),
both 1-attempt and 2-attempt retry isolation, plus large rich Context small-field updates
and read-only start-snapshot sharing.
"""

from __future__ import annotations

from collections.abc import Mapping
import copy
import gc
import json
import math
import statistics
import time
import tracemalloc
from typing import Any
from typing_extensions import TypedDict

from pydantic import BaseModel, ConfigDict, field_serializer, field_validator

# Real V2 imports (fixed SHA 63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f)
from autoagent.core.operators.contract import ValueContract as V2ValueContract
from autoagent.core.runtime.values import freeze as v2_freeze, thaw as v2_thaw

# Real Prototype 01.1 imports (fixed SHA 6e5f388c2a1e9b6fd29ab933e106be9c64b2a711)
from core.contracts import ValueContract as P011ValueContract
from core.values import FrozenMap, FrozenModel, FrozenTuple, freeze as p011_freeze, thaw as p011_thaw


# ---------------------------------------------------------------------------
# Shared Module-Scope Contracts (required by V2 nominal contract rules)
# ---------------------------------------------------------------------------


class ItemTD(TypedDict):
    id: int
    tags: list[str]
    meta: dict[str, int]


class ItemModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: int
    tags: list[str]
    meta: dict[str, int]


class CustomValidatedModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    code: str
    tags: list[str]
    score: int

    @field_validator("code")
    @classmethod
    def normalize_code(cls, v: str) -> str:
        return v.strip().upper()

    @field_serializer("code")
    def serialize_code(self, v: str) -> str:
        return v.lower()


# ---------------------------------------------------------------------------
# Candidate: Owned Immutable + Direct Typed Materialization (no JSON text roundtrip)
# ---------------------------------------------------------------------------


def _cand_materialize(contract: P011ValueContract, canonical: Any) -> Any:
    """Materialize a fresh isolated mutable object directly from already-validated canonical form.

    Unlike V2 restore(), avoids json.dumps -> validate_json -> dump_python text roundtrip.
    Unlike Prototype 01.1 validate(frozen), skips re-running TypeAdapter validation on retry
    when the canonical value already passed validation at the node boundary!
    """
    t = type(canonical)
    if t is FrozenModel:
        cls = object.__getattribute__(canonical, "_model_cls")
        fields = object.__getattribute__(canonical, "_fields")
        # Direct model_construct over thawed field values (already validated at boundary)
        return cls.model_construct(**{k: p011_thaw(v) for k, v in fields._raw.items()})
    if t is FrozenMap:
        return p011_thaw(canonical)
    if t is FrozenTuple:
        return p011_thaw(canonical)
    return copy.deepcopy(canonical)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f, c = math.floor(k), math.ceil(k)
    return sorted_vals[int(k)] if f == c else sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


def _bench(name: str, fn: Any, *, iterations: int, warmup: int = 1, repeats: int = 7, op_counts: dict[str, int]) -> dict[str, Any]:
    for _ in range(warmup):
        fn(iterations)
    gc.collect()

    wall_samples: list[float] = []
    cpu_samples: list[float] = []
    peak_kb_samples: list[float] = []

    for _ in range(repeats):
        tracemalloc.start()
        tw0 = time.perf_counter()
        tc0 = time.process_time()
        fn(iterations)
        tc1 = time.process_time()
        tw1 = time.perf_counter()
        _, peak_b = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        wall_samples.append(round((tw1 - tw0) * 1000.0, 3))
        cpu_samples.append(round((tc1 - tc0) * 1000.0, 3))
        peak_kb_samples.append(round(peak_b / 1024.0, 2))

    s = sorted(wall_samples)
    med_ms = statistics.median(s)
    return {
        "name": name,
        "iterations_per_repeat": iterations,
        "warmup": warmup,
        "repeats": repeats,
        "op_counts_per_item": op_counts,
        "median_wall_ms": round(med_ms, 3),
        "p95_wall_ms": round(_percentile(s, 95), 3),
        "us_per_item": round((med_ms * 1000.0) / iterations, 2),
        "median_cpu_ms": round(statistics.median(cpu_samples), 3),
        "max_peak_tracemalloc_kb": round(max(peak_kb_samples), 2),
        "samples": {
            "wall_ms": wall_samples,
            "cpu_ms": cpu_samples,
            "peak_tracemalloc_kb": peak_kb_samples,
        },
    }


def run_semantic_isolation_checks() -> dict[str, bool]:
    """Verify all 3 paths preserve attempt-1 -> retry isolation and custom validator/serializer semantics."""
    # 1. V2 path retry isolation
    v2c = V2ValueContract.create(ItemModel, location="e02")
    raw_m = ItemModel(id=1, tags=["a"], meta={"k": 1})
    rec = v2_freeze(v2c.to_record(raw_m))
    a1 = v2c.restore(v2_thaw(rec))
    a1.tags.append("dirty")
    a1.meta["k"] = 999
    a2 = v2c.restore(v2_thaw(rec))
    v2_retry_isolated = (a2.tags == ["a"] and a2.meta == {"k": 1})

    # 2. Prototype 01.1 path retry isolation
    p011c = P011ValueContract.from_annotation(ItemModel)
    canon = p011_freeze(p011c.validate(raw_m))
    pa1 = p011c.validate(canon)
    pa1.tags.append("dirty")
    pa1.meta["k"] = 999
    pa2 = p011c.validate(canon)
    p011_retry_isolated = (pa2.tags == ["a"] and pa2.meta == {"k": 1})

    # 3. Candidate path retry isolation & hook immutability
    ca1 = _cand_materialize(p011c, canon)
    ca1.tags.append("dirty")
    ca1.meta["k"] = 999
    ca2 = _cand_materialize(p011c, canon)
    cand_retry_isolated = (ca2.tags == ["a"] and ca2.meta == {"k": 1})
    hook_blocked = False
    try:
        canon.tags.append("hacked")  # type: ignore[attr-defined]
    except (AttributeError, TypeError):
        hook_blocked = True

    # 4. Custom validator/serializer semantic check
    c_custom_v2 = V2ValueContract.create(CustomValidatedModel, location="e02_custom")
    c_custom_p = P011ValueContract.from_annotation(CustomValidatedModel)
    m_in = CustomValidatedModel(code="  AbC  ", tags=["t"], score=10)
    # Note: V2 restore() checks canonical == dump_python(validate_json(dumps(record)))!
    # With normalize_code (.upper()) + serialize_code (.lower()), V2's dump_python produces "abc",
    # validate_json normalizes to "ABC", dump_python produces "abc" -> round-trips cleanly!
    v2_custom_rec = c_custom_v2.to_record(m_in)
    v2_custom_restored = c_custom_v2.restore(v2_custom_rec)
    p_custom_val = c_custom_p.validate(m_in)
    cand_custom_val = _cand_materialize(c_custom_p, p011_freeze(p_custom_val))
    custom_semantics_ok = (
        v2_custom_rec["code"] == "abc"
        and v2_custom_restored.code == "ABC"
        and p_custom_val.code == "ABC"
        and cand_custom_val.code == "ABC"
    )

    return {
        "v2_retry_isolated": v2_retry_isolated,
        "p011_retry_isolated": p011_retry_isolated,
        "cand_retry_isolated": cand_retry_isolated,
        "canonical_hook_mutation_blocked": hook_blocked,
        "custom_validator_serializer_preserved": custom_semantics_ok,
    }


def run_e02_suite() -> dict[str, Any]:
    checks = run_semantic_isolation_checks()
    assert all(checks.values()), f"Semantic check failed: {checks}"

    n = 500
    benchmarks: list[dict[str, Any]] = []

    cases = [
        ("typeddict", ItemTD, {"id": 1, "tags": ["a", "b", "c"], "meta": {"x": 1, "y": 2}}),
        ("pydantic_nested", ItemModel, ItemModel(id=1, tags=["a", "b", "c"], meta={"x": 1, "y": 2})),
        ("pydantic_custom", CustomValidatedModel, CustomValidatedModel(code=" abC ", tags=["a", "b"], score=7)),
    ]

    for label, ann, sample in cases:
        v2c = V2ValueContract.create(ann, location=f"v2_{label}")
        pc = P011ValueContract.from_annotation(ann)

        # --- V2 real path (1 attempt + 1 retry = 2 attempts) ---
        def _v2_2att(iters: int) -> None:
            for _ in range(iters):
                # NodeStarted -> thaw -> map_input validate -> InputMapped to_record+freeze
                mapped = v2c.validate(sample)
                _ = v2_freeze(v2c.to_record(mapped))
                # _call: to_record -> attempt 1 restore+validate+_to_record_validated -> attempt 2 same -> output validate+_to_record_validated+freeze
                in_rec = v2_freeze(v2c.to_record(mapped))
                for _att in range(2):
                    att_in = v2c.restore(v2_thaw(in_rec))
                    att_val = v2c.validate(att_in)
                    _ = v2_freeze(v2c._to_record_validated(att_val))
                out_val = v2c.validate(att_val)
                _ = v2_freeze(v2c._to_record_validated(out_val))

        # --- Prototype 01.1 real path (2 attempts) ---
        def _p011_2att(iters: int) -> None:
            for _ in range(iters):
                canon = p011_freeze(pc.validate(sample))
                for _att in range(2):
                    att_in = pc.validate(canon)
                _ = p011_freeze(pc.validate(att_in))

        # --- Candidate owned immutable + direct typed materialization (2 attempts) ---
        def _cand_2att(iters: int) -> None:
            for _ in range(iters):
                canon = p011_freeze(pc.validate(sample))
                for _att in range(2):
                    att_in = _cand_materialize(pc, canon)
                _ = p011_freeze(pc.validate(att_in))

        benchmarks.append(
            _bench(
                f"e02_{label}_v2_2attempts",
                _v2_2att,
                iterations=n,
                op_counts={"validate": 6, "to_record_or_dump": 5, "json_restore": 2, "freeze": 5, "thaw": 2},
            )
        )
        benchmarks.append(
            _bench(
                f"e02_{label}_proto011_2attempts",
                _p011_2att,
                iterations=n,
                op_counts={"validate": 4, "to_record_or_dump": 0, "json_restore": 0, "freeze": 2, "thaw": 2},
            )
        )
        benchmarks.append(
            _bench(
                f"e02_{label}_candidate_2attempts",
                _cand_2att,
                iterations=n,
                op_counts={"validate": 2, "to_record_or_dump": 0, "json_restore": 0, "freeze": 2, "thaw": 2},
            )
        )

    # --- Large Rich Context: small-field update + read-only snapshot sharing (no deepcopy) ---
    rich_raw: dict[str, Any] = {
        "counter": 0,
        "models": [ItemModel(id=i, tags=["t1", "t2"], meta={"v": i}) for i in range(500)],
        "nested": {f"k{i}": [{"a": j, "b": [j, j + 1]} for j in range(10)] for i in range(50)},
    }
    for i in range(47):
        rich_raw[f"top_{i}"] = {"idx": i, "arr": list(range(10))}

    frozen_rich = p011_freeze(rich_raw)

    def _ctx_small_updates(iters: int) -> None:
        ctx = frozen_rich
        snap = ctx  # Read-only snapshot shared across Mapping/Reducer/Aggregation (O(1) reference)
        for i in range(iters):
            _ = snap["models"][0].tags  # Read from snapshot
            ctx = ctx.with_updates({"counter": ctx["counter"] + 1})
        assert ctx["counter"] == iters and snap["counter"] == 0

    benchmarks.append(
        _bench(
            "e02_rich_context_small_update_and_snapshot_share",
            _ctx_small_updates,
            iterations=1_000,
            op_counts={"shallow_top_copy": 1, "deepcopy_context": 0},
        )
    )

    return {
        "semantic_checks": checks,
        "benchmarks": benchmarks,
    }


if __name__ == "__main__":
    print(json.dumps(run_e02_suite(), indent=2))
