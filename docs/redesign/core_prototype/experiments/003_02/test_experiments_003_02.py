"""Runner & pytest suite for 003-02 targeted experiments (E01, E02, E04, E05)."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import platform
import sys

from exp_e01_binding_semantics import run_e01_suite
from exp_e02_data_conversion import run_e02_suite
from exp_e04_async_native_capacity import run_e04_suite
from exp_e05_save_granularity import run_e05_suite


def test_e01_independent_binding_and_condition_semantics() -> None:
    res = asyncio.run(run_e01_suite())
    # Baseline Prototype 01.1 counterexamples confirmed
    base = res["baseline_prototype_01_1"]
    assert base["proto_cond_fail_ctx_preserved"] is False
    assert base["proto_parallel_same_key_conflict_raised"] is True

    # ADR-005 candidate behavior verified
    c1 = res["candidate_case1_cond_fail"]
    assert c1["status"] == "condition_failed_binding_preserved"
    assert c1["op_calls"] == 1
    assert c1["commits"] == 1  # Single atomic commit, no separate Binding persistence required
    assert c1["final_count"] == 1 and c1["final_history"] == [42]
    assert c1["activated_edges"] == []  # No partial normal downstream activation
    assert c1["error_handler_output"]["seen_count"] == 1

    c2 = res["candidate_case2_binding_fail"]
    assert c2["status"] == "binding_failed"
    assert c2["op_calls"] == 1
    assert c2["final_count"] == 0  # Atomic rollback of failed Binding

    c3 = res["candidate_case3_parallel_same_key_delayed_ack"]
    assert c3["final_count"] == 2
    assert c3["final_log"] == ["A", "B"]

    c4 = res["candidate_case4_ack_fail"]
    assert c4["ack_failed"] is True
    assert c4["op_calls"] == 1
    assert c4["published_count"] == 0 and c4["store_count"] == 0


def test_e02_data_conversion_isolation_and_custom_validator() -> None:
    res = run_e02_suite()
    assert all(res["semantic_checks"].values())
    assert len(res["benchmarks"]) == 10


def test_e04_async_native_capacity_and_deadlock() -> None:
    res = asyncio.run(run_e04_suite())
    assert res["two_level_capacity"]["bounds_respected"] is True
    assert res["deadlock_counterexample"]["capacity_deadlock_reproduced_under_timeout"] is True


def test_e05_save_granularity_crash_reuse() -> None:
    res = run_e05_suite()
    crash = {item["mode"]: item for item in res["crash_at_150_of_200"]}
    assert crash["node_only"]["reusable_units_after_crash"] == 0
    assert crash["node_only"]["lost_units_after_crash"] == 150
    assert crash["opt_in_unit"]["reusable_units_after_crash"] == 150
    assert crash["opt_in_unit"]["lost_units_after_crash"] == 0


def main() -> None:
    e01 = asyncio.run(run_e01_suite())
    e02 = run_e02_suite()
    e04 = asyncio.run(run_e04_suite())
    e05 = run_e05_suite()

    out = {
        "metadata": {
            "v2_baseline_sha": "63a22a0bb1fbd63c7c5ce59cc05e3af4384bd81f",
            "prototype_01_1_sha": "6e5f388c2a1e9b6fd29ab933e106be9c64b2a711",
            "adr_005_sha": "f0c4bf76868a89e363465fbba494ac2d8f5d0293",
            "python_version": sys.version.split()[0],
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "trace_mode": "off",
        },
        "E01": e01,
        "E02": e02,
        "E04": e04,
        "E05": e05,
    }
    out_path = Path(__file__).resolve().parent / "results.json"
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"Saved all 003-02 raw experiment results to {out_path}")

    print("\n=== E02 Summary (2 attempts per item, us/item) ===")
    for b in e02["benchmarks"]:
        print(f"  {b['name']:<48} med={b['median_wall_ms']:>7.2f}ms  us/item={b['us_per_item']:>7.2f}  peak={b['max_peak_tracemalloc_kb']:>7.1f}KB")

    print("\n=== E04 Dispatch Modes (2000 calls) ===")
    for k, v in e04["dispatch_modes"].items():
        print(f"  {k:<18} med={v['median_ms']:>7.2f}ms  us/call={v['us_per_call']:>6.2f}")

    print("\n=== E05 Save Granularity (200 items x ~1KB) ===")
    for item in e05["normal_completion"]:
        print(f"  {item['mode']:<12} {item['backend']:<18} commits={item['commits']:>3d}  wall={item['wall_ms']:>7.2f}ms  bytes={item['bytes_written']:>7d}")


if __name__ == "__main__":
    main()
