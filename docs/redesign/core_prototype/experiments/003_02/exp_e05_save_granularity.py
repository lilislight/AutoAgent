"""E05 Experiment: Node-only Default Save vs Opt-in Unit-Result Save (Memory vs Real SQLite COMMIT).

Compares a 200-item Map (each item returning ~1KB JSON) under:
1. Node-only default save (1 commit at Node completion)
2. Opt-in Unit-result save (200 unit commits + 1 Node completion commit + cleanup)
Measured on BOTH in-memory store AND real SQLite file transaction COMMIT (stdlib sqlite3),
plus simulated crash at item 150/200 quantifying lost vs reusable work.
"""

from __future__ import annotations

import json
import sqlite3
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any


def _run_map_persistence(mode: str, *, use_sqlite: bool, n_items: int = 200, crash_at: int | None = None) -> dict[str, Any]:
    payloads = [{"idx": i, "body": "x" * 950} for i in range(n_items)]
    commits = 0
    bytes_written = 0
    reusable_on_crash = 0

    with tempfile.TemporaryDirectory() as tmpdir:
        conn: sqlite3.Connection | None = None
        if use_sqlite:
            db_path = Path(tmpdir) / "e05.db"
            conn = sqlite3.connect(db_path)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("CREATE TABLE state_rows (k TEXT PRIMARY KEY, v TEXT NOT NULL);")
            conn.commit()
        mem_store: dict[str, str] = {}

        def _commit_row(key: str, val_obj: Any, *, delete_prefix: str | None = None) -> None:
            nonlocal commits, bytes_written
            text = json.dumps(val_obj, separators=(",", ":"))
            bytes_written += len(text.encode("utf-8"))
            if conn is not None:
                with conn:
                    if delete_prefix is not None:
                        conn.execute("DELETE FROM state_rows WHERE k LIKE ?", (delete_prefix + "%",))
                    conn.execute("INSERT OR REPLACE INTO state_rows(k, v) VALUES (?, ?)", (key, text))
            else:
                if delete_prefix is not None:
                    for k in [k for k in mem_store if k.startswith(delete_prefix)]:
                        del mem_store[k]
                mem_store[key] = text
            commits += 1

        tracemalloc.start()
        t0 = time.perf_counter()
        results: list[dict[str, Any]] = []
        crashed = False
        for i, item in enumerate(payloads):
            if crash_at is not None and i == crash_at:
                crashed = True
                break
            out = {"idx": item["idx"], "ok": True, "body": item["body"]}
            results.append(out)
            if mode == "opt_in_unit":
                _commit_row(f"unit:{i}", out)

        if not crashed:
            _commit_row("node:map_done", results, delete_prefix="unit:" if mode == "opt_in_unit" else None)
        else:
            if conn is not None:
                reusable_on_crash = conn.execute("SELECT COUNT(*) FROM state_rows WHERE k LIKE 'unit:%'").fetchone()[0]
            else:
                reusable_on_crash = sum(1 for k in mem_store if k.startswith("unit:"))

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        _, peak_b = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        if conn is not None:
            conn.close()

    return {
        "mode": mode,
        "backend": "sqlite_wal_commit" if use_sqlite else "memory_dict",
        "n_items": n_items,
        "crash_at": crash_at,
        "commits": commits,
        "bytes_written": bytes_written,
        "wall_ms": round(elapsed_ms, 3),
        "peak_tracemalloc_kb": round(peak_b / 1024.0, 2),
        "reusable_units_after_crash": reusable_on_crash if crashed else None,
        "lost_units_after_crash": (crash_at - reusable_on_crash) if crashed and crash_at is not None else None,
    }


def run_e05_suite() -> dict[str, Any]:
    return {
        "normal_completion": [
            _run_map_persistence("node_only", use_sqlite=False),
            _run_map_persistence("opt_in_unit", use_sqlite=False),
            _run_map_persistence("node_only", use_sqlite=True),
            _run_map_persistence("opt_in_unit", use_sqlite=True),
        ],
        "crash_at_150_of_200": [
            _run_map_persistence("node_only", use_sqlite=True, crash_at=150),
            _run_map_persistence("opt_in_unit", use_sqlite=True, crash_at=150),
        ],
    }


if __name__ == "__main__":
    print(json.dumps(run_e05_suite(), indent=2))
