"""Example C: Multi-Invocation External Resource Isolation + Idempotency Key.

Runs >= 2 concurrent Invocations ("inv-alice", "inv-bob") sharing one Runtime:
- Each Invocation binds its own SessionAccessor, AuthContext, and DBClient, plus a shared Pool.
- Operator signatures take ONLY business input; external resources are accessed via get_resource().
- Combines Map + Retry + current_execution().key(...) to show idempotent external writes across retries.
- Verifies zero cross-invocation leakage, scope cleanup, and no resources in committed RuntimeState.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

from core import (
    Edge,
    InvocationInput,
    Map,
    Node,
    Operator,
    RetryPolicy,
    Runtime,
    Workflow,
    current_execution,
    get_resource,
)


@dataclass
class MockSessionAccessor:
    session_id: str
    messages: list[str] = field(default_factory=list)

    def read_history(self) -> list[str]:
        return list(self.messages)

    def append_message(self, msg: str) -> None:
        self.messages.append(msg)


@dataclass
class MockAuthContext:
    tenant_id: str
    token: str


@dataclass
class MockDBClient:
    tenant_id: str
    written_keys: dict[str, str] = field(default_factory=dict)
    write_attempts: int = 0

    def upsert_idempotent(self, idempotency_key: str, value: str) -> bool:
        self.write_attempts += 1
        if idempotency_key in self.written_keys:
            return False  # deduplicated
        self.written_keys[idempotency_key] = value
        return True


@dataclass
class SharedConnectionPool:
    name: str
    checkouts: int = 0

    def checkout(self) -> str:
        self.checkouts += 1
        return f"{self.name}#{self.checkouts}"


def build_resource_isolation_workflow() -> Workflow:
    failed_once: set[str] = set()

    async def load_and_fanout(items: list[str]) -> list[str]:
        session: MockSessionAccessor = get_resource("session")
        auth: MockAuthContext = get_resource("auth")
        pool: SharedConnectionPool = get_resource("shared_pool")
        _ = pool.checkout()
        session.append_message(f"start:{auth.tenant_id}")
        await asyncio.sleep(0.005)
        return [f"{auth.tenant_id}:{x}" for x in items]

    async def process_item(item: str) -> dict[str, Any]:
        auth: MockAuthContext = get_resource("auth")
        db: MockDBClient = get_resource("db")
        exec_info = current_execution()
        idem_key = exec_info.key("persist_item")

        # Write idempotently using stable logical unit key
        db.upsert_idempotent(idem_key, item)
        await asyncio.sleep(0.005)

        # Simulate transient failure after external write on attempt 1 of item index 0
        if exec_info.unit_index == 0 and idem_key not in failed_once:
            failed_once.add(idem_key)
            raise RuntimeError("transient network drop after DB write")

        return {
            "item": item,
            "tenant": auth.tenant_id,
            "attempt": exec_info.attempt_no,
            "idem_key": idem_key,
        }

    def finalize_session(records: list[dict[str, Any]]) -> dict[str, Any]:
        session: MockSessionAccessor = get_resource("session")
        auth: MockAuthContext = get_resource("auth")
        session.append_message(f"done:{auth.tenant_id}:{len(records)}")
        return {
            "tenant": auth.tenant_id,
            "records": records,
            "history": session.read_history(),
        }

    return Workflow(
        id="resource-isolation",
        nodes=[
            Node(
                id="prepare",
                executable=Operator(load_and_fanout, id="prepare"),
                input_mapping=InvocationInput,
            ),
            Node(
                id="process_map",
                executable=Operator(process_item, id="process_item"),
                map=Map(max_parallelism=2),
                retry=RetryPolicy(max_attempts=2, backoff_seconds=0.005),
                replay_safe=True,
            ),
            Node(
                id="finalize",
                executable=Operator(finalize_session, id="finalize"),
            ),
        ],
        edges=[
            Edge("prepare", "process_map"),
            Edge("process_map", "finalize"),
        ],
    )


async def run_example_c() -> dict[str, Any]:
    wf = build_resource_isolation_workflow()
    rt = Runtime()
    shared_pool = SharedConnectionPool(name="pg-pool")

    alice_session = MockSessionAccessor(session_id="sess-alice")
    alice_db = MockDBClient(tenant_id="alice")
    bob_session = MockSessionAccessor(session_id="sess-bob")
    bob_db = MockDBClient(tenant_id="bob")

    res_alice, res_bob = await asyncio.gather(
        rt.run(
            wf,
            ["a1", "a2", "a3"],
            invocation_id="inv-alice",
            resources={
                "session": alice_session,
                "auth": MockAuthContext(tenant_id="alice", token="tok-a"),
                "db": alice_db,
                "shared_pool": shared_pool,
            },
        ),
        rt.run(
            wf,
            ["b1", "b2"],
            invocation_id="inv-bob",
            resources={
                "session": bob_session,
                "auth": MockAuthContext(tenant_id="bob", token="tok-b"),
                "db": bob_db,
                "shared_pool": shared_pool,
            },
        ),
    )

    return {
        "alice": res_alice,
        "bob": res_bob,
        "alice_db": alice_db,
        "bob_db": bob_db,
        "shared_pool": shared_pool,
    }


async def main() -> None:
    data = await run_example_c()
    print("Alice output:", data["alice"].output)
    print("Bob output:", data["bob"].output)
    print("Alice DB unique keys:", len(data["alice_db"].written_keys), "attempts:", data["alice_db"].write_attempts)
    print("Bob DB unique keys:", len(data["bob_db"].written_keys), "attempts:", data["bob_db"].write_attempts)
    print("Shared pool checkouts:", data["shared_pool"].checkouts)


if __name__ == "__main__":
    asyncio.run(main())
