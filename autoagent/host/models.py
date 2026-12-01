"""Project configuration and values used by CLI and Server adapters."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
import math

from sqlalchemy.engine import make_url

from .persistence import PersistenceConfig
from .memory_history import MAX_HISTORY_SAMPLES, MAX_HISTORY_SECONDS


class HostError(RuntimeError):
    """A high-level operation cannot be completed by this Host."""


class HostCapacityError(HostError):
    """Configured admission or memory capacity is exhausted."""


class HostNotFoundError(HostError):
    """A requested historical or registered object does not exist."""


class HostRunConflict(HostError):
    """A registered Revision or Session cannot accept a new Root execution."""

    def __init__(self, code, message):
        self.code = code
        super().__init__(message)


class ProjectError(HostError):
    """Project discovery, imports or configuration are invalid."""


@dataclass(frozen=True, slots=True)
class HostSettings:
    database_url: str = "sqlite+aiosqlite:///.autoagent/runtime.db"
    persistence: PersistenceConfig = field(default_factory=PersistenceConfig)
    local_projections: bool = True
    local_projection_interval_seconds: float = 0.02
    max_operator_concurrency: int = 32
    operation_concurrency: int = 32
    operation_receipts: int = 256
    operation_ttl_seconds: float = 300

    memory_budget_bytes: int = 0
    memory_target_ratio: float = 0.65
    memory_high_ratio: float = 0.80
    memory_critical_ratio: float = 0.90
    memory_monitor_enabled: bool = False
    memory_monitor_interval_seconds: float = 1
    memory_monitor_history_samples: int = 86_400
    memory_monitor_history_seconds: float = 86_400
    memory_monitor_top_sessions: int = 10
    cold_after_seconds: float = 300
    max_idle_seconds: float = 1800
    min_residency_seconds: float = 5
    short_timer_seconds: float = 60
    residency_interval_seconds: float = 1
    checkpoint_tail_events: int = 2048
    checkpoint_tail_bytes: int = 16777216
    checkpoint_interval_seconds: float = 300
    checkpoint_keep_latest: int = 1
    max_resident_graphs: int = 128
    max_requests: int = 128
    control_request_reserve: int = 8
    max_request_bytes: int = 16777216
    unload_concurrency: int = 2
    background_batch_size: int = 32
    background_retry_seconds: float = 5

    def __post_init__(self):
        if type(self.local_projections) is not bool:
            raise ValueError('local_projections must be a boolean.')
        interval = self.local_projection_interval_seconds
        if isinstance(interval, bool) or not isinstance(interval, (int, float)) or not math.isfinite(interval) or interval <= 0:
            raise ValueError('local_projection_interval_seconds must be positive and finite.')
        if type(self.memory_monitor_enabled) is not bool:
            raise ValueError('memory_monitor_enabled must be a boolean.')
        for name, upper in (('memory_monitor_history_samples', MAX_HISTORY_SAMPLES), ('memory_monitor_top_sessions', 100)):
            value = getattr(self, name)
            if type(value) is not int or not 1 <= value <= upper:
                raise ValueError(f'{name} must be an integer between 1 and {upper}.')
        interval = self.memory_monitor_interval_seconds
        if isinstance(interval, bool) or not isinstance(interval, (int, float)) or not math.isfinite(interval) or interval < 0.05:
            raise ValueError('memory_monitor_interval_seconds must be finite and at least 0.05.')
        retention = self.memory_monitor_history_seconds
        if isinstance(retention, bool) or not isinstance(retention, (int, float)) or not math.isfinite(retention) or not 0 < retention <= MAX_HISTORY_SECONDS:
            raise ValueError(f'memory_monitor_history_seconds must be positive and at most {MAX_HISTORY_SECONDS}.')
        for name in ('operation_concurrency','operation_receipts'):
            if type(getattr(self,name)) is not int or getattr(self,name)<1:
                raise ValueError(f'{name} must be a positive integer.')
        if self.operation_receipts<self.operation_concurrency:
            raise ValueError('operation_receipts cannot be smaller than operation_concurrency.')
        if isinstance(self.operation_ttl_seconds,bool) or not isinstance(self.operation_ttl_seconds, (int, float)) or not math.isfinite(self.operation_ttl_seconds) or self.operation_ttl_seconds<=0:
            raise ValueError('operation_ttl_seconds must be positive and finite.')
        url = make_url(self.database_url)
        if url.drivername not in ("sqlite+aiosqlite", "postgresql+asyncpg"):
            raise ValueError("Host requires async SQLite or PostgreSQL.")
        for name in (
            "max_operator_concurrency",
            "max_resident_graphs", "max_requests", "control_request_reserve", "max_request_bytes",
            "unload_concurrency", "background_batch_size", "checkpoint_tail_events",
            "checkpoint_tail_bytes",
        ):
            if type(getattr(self, name)) is not int or getattr(self, name) < 1:
                raise ValueError(f"{name} must be a positive integer.")

        if type(self.memory_budget_bytes) is not int or self.memory_budget_bytes < 0:
            raise ValueError("memory_budget_bytes must be nonnegative (0 means automatic).")
        if type(self.checkpoint_keep_latest) is not int or self.checkpoint_keep_latest < 1:
            raise ValueError("checkpoint_keep_latest must be a positive integer.")
        for name in (
            "cold_after_seconds", "max_idle_seconds", "min_residency_seconds",
            "short_timer_seconds", "residency_interval_seconds",
            "checkpoint_interval_seconds", "background_retry_seconds",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be finite and nonnegative.")
        if self.residency_interval_seconds == 0 or self.background_retry_seconds == 0:
            raise ValueError("Background intervals must be positive.")
        ratios = (self.memory_target_ratio, self.memory_high_ratio, self.memory_critical_ratio)
        if any(isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x) for x in ratios) or not 0 < ratios[0] < ratios[1] < ratios[2] < 1:
            raise ValueError("Memory ratios must satisfy 0 < target < high < critical < 1.")
        if self.background_batch_size > 1000:
            raise ValueError("background_batch_size cannot exceed 1000.")
        if self.max_idle_seconds < self.cold_after_seconds:
            raise ValueError("max_idle_seconds cannot be shorter than cold_after_seconds.")

    @classmethod
    def from_environment(cls, env: Mapping[str, str]) -> HostSettings:
        def integer(key, default):
            return int(env.get(key, str(default)))

        def number(key, default):
            return float(env.get(key, str(default)))

        def boolean(key, default):
            value = env.get(key, str(default)).lower()
            if value not in ('true', 'false', '1', '0'):
                raise ValueError(f'{key} must be true, false, 1 or 0.')
            return value in ('true', '1')

        return cls(
            operation_concurrency=integer("AUTOAGENT_HOST_OPERATION_CONCURRENCY", 32),
            operation_receipts=integer("AUTOAGENT_HOST_OPERATION_RECEIPTS", 256),
            operation_ttl_seconds=number("AUTOAGENT_HOST_OPERATION_TTL_SECONDS", 300),
            memory_budget_bytes=integer("AUTOAGENT_HOST_MEMORY_BUDGET_BYTES", 0),
            memory_target_ratio=number("AUTOAGENT_HOST_MEMORY_TARGET_RATIO", 0.65),
            memory_high_ratio=number("AUTOAGENT_HOST_MEMORY_HIGH_RATIO", 0.8),
            memory_critical_ratio=number("AUTOAGENT_HOST_MEMORY_CRITICAL_RATIO", 0.9),
            memory_monitor_enabled=boolean("AUTOAGENT_MEMORY_MONITOR_ENABLED", False),
            memory_monitor_interval_seconds=number("AUTOAGENT_MEMORY_MONITOR_INTERVAL_SECONDS", 1),
            memory_monitor_history_samples=integer("AUTOAGENT_MEMORY_MONITOR_HISTORY_SAMPLES", 86_400),
            memory_monitor_history_seconds=number("AUTOAGENT_MEMORY_MONITOR_HISTORY_SECONDS", 86_400),
            memory_monitor_top_sessions=integer("AUTOAGENT_MEMORY_MONITOR_TOP_SESSIONS", 10),
            cold_after_seconds=number("AUTOAGENT_HOST_COLD_AFTER_SECONDS", 300),
            max_idle_seconds=number("AUTOAGENT_HOST_MAX_IDLE_SECONDS", 1800),
            min_residency_seconds=number("AUTOAGENT_HOST_MIN_RESIDENCY_SECONDS", 5),
            short_timer_seconds=number("AUTOAGENT_HOST_SHORT_TIMER_SECONDS", 60),
            residency_interval_seconds=number("AUTOAGENT_HOST_RESIDENCY_INTERVAL_SECONDS", 1),
            checkpoint_tail_events=integer("AUTOAGENT_HOST_CHECKPOINT_TAIL_EVENTS", 2048),
            checkpoint_tail_bytes=integer("AUTOAGENT_HOST_CHECKPOINT_TAIL_BYTES", 16777216),
            checkpoint_interval_seconds=number("AUTOAGENT_HOST_CHECKPOINT_INTERVAL_SECONDS", 300),
            checkpoint_keep_latest=integer("AUTOAGENT_HOST_CHECKPOINT_KEEP_LATEST", 1),
            max_resident_graphs=integer("AUTOAGENT_HOST_MAX_RESIDENT_GRAPHS", 128),
            max_requests=integer("AUTOAGENT_HOST_MAX_REQUESTS", 128),
            control_request_reserve=integer("AUTOAGENT_HOST_CONTROL_REQUEST_RESERVE", 8),
            max_request_bytes=integer("AUTOAGENT_HOST_MAX_REQUEST_BYTES", 16777216),
            unload_concurrency=integer("AUTOAGENT_HOST_UNLOAD_CONCURRENCY", 2),
            background_batch_size=integer("AUTOAGENT_HOST_BACKGROUND_BATCH_SIZE", 32),
            background_retry_seconds=number("AUTOAGENT_HOST_BACKGROUND_RETRY_SECONDS", 5),
            local_projections=boolean("AUTOAGENT_LOCAL_PROJECTIONS", True),
            local_projection_interval_seconds=number("AUTOAGENT_LOCAL_PROJECTION_INTERVAL_SECONDS", 0.02),
            database_url=env.get("AUTOAGENT_DATABASE_URL", cls().database_url),
            max_operator_concurrency=integer("AUTOAGENT_MAX_OPERATOR_CONCURRENCY", 32),
            persistence=PersistenceConfig(
                mode=env.get("AUTOAGENT_PERSISTENCE_MODE", "durable"),
                recording_mode=env.get('AUTOAGENT_RECORDING_MODE', 'standard'),
                projection_mode=env.get('AUTOAGENT_PROJECTION_MODE', 'transactional'),
                projection_worker_enabled=boolean('AUTOAGENT_PROJECTION_WORKER_ENABLED', True),
                projection_cache_enabled=boolean('AUTOAGENT_PROJECTION_CACHE_ENABLED', True),
                projection_batch_count=integer('AUTOAGENT_PROJECTION_BATCH_COUNT', 256),
                projection_idle_seconds=number('AUTOAGENT_PROJECTION_IDLE_SECONDS', 5),
                projection_busy_seconds=number('AUTOAGENT_PROJECTION_BUSY_SECONDS', 10),
                projection_work_seconds=number('AUTOAGENT_PROJECTION_WORK_SECONDS', 0.1),
                projection_quiet_seconds=number('AUTOAGENT_PROJECTION_QUIET_SECONDS', 0.5),
                projection_cpu_ratio=number('AUTOAGENT_PROJECTION_CPU_RATIO', 0.75),
                artifact_threshold_bytes=integer(
                    "AUTOAGENT_ARTIFACT_THRESHOLD_BYTES", 8192
                ),
                batch_count=integer("AUTOAGENT_BATCH_COUNT", 256),
                batch_bytes=integer("AUTOAGENT_BATCH_BYTES", 4194304),
                batch_delay_ms=number("AUTOAGENT_BATCH_DELAY_MS", 100),
                durable_batch_delay_ms=number("AUTOAGENT_DURABLE_BATCH_DELAY_MS", 0),
                batch_queue_ratio=number("AUTOAGENT_BATCH_QUEUE_RATIO", 0.8),
                queue_count=integer("AUTOAGENT_QUEUE_COUNT", 10000),
                queue_bytes=integer("AUTOAGENT_QUEUE_BYTES", 134217728),
                encoding_cache_bytes=integer(
                    "AUTOAGENT_ENCODING_CACHE_BYTES", 16777216
                ),
                workflow_graph_cache_bytes=integer("AUTOAGENT_WORKFLOW_GRAPH_CACHE_BYTES", 4194304),
                writer_metadata_cache_bytes=integer("AUTOAGENT_WRITER_METADATA_CACHE_BYTES", 4194304),
                projection_cache_bytes=integer("AUTOAGENT_PROJECTION_CACHE_BYTES", 16777216),
                projection_cache_entry_bytes=integer("AUTOAGENT_PROJECTION_CACHE_ENTRY_BYTES", 4194304),
                projection_cache_ttl_seconds=number("AUTOAGENT_PROJECTION_CACHE_TTL_SECONDS", 60),
                projection_build_bytes=integer("AUTOAGENT_PROJECTION_BUILD_BYTES", 134217728),
                trace_snapshot_bytes=integer("AUTOAGENT_TRACE_SNAPSHOT_BYTES", 134217728),
                trace_snapshot_ttl_seconds=number("AUTOAGENT_TRACE_SNAPSHOT_TTL_SECONDS", 300),
                inspection_scan_events=integer("AUTOAGENT_INSPECTION_SCAN_EVENTS", 100000),
                inspection_read_bytes=integer("AUTOAGENT_INSPECTION_READ_BYTES", 67108864),
                inspection_result_bytes=integer("AUTOAGENT_INSPECTION_RESULT_BYTES", 1048576),
                retry_attempts=integer("AUTOAGENT_RETRY_ATTEMPTS", 3),
                retry_delay_ms=float(env.get("AUTOAGENT_RETRY_DELAY_MS", "50")),
            ),
        )

    def resolved_database_url(self, root: Path) -> str:
        for name in ('operation_concurrency','operation_receipts'):
            if type(getattr(self,name)) is not int or getattr(self,name)<1:
                raise ValueError(f'{name} must be a positive integer.')
        if self.operation_receipts<self.operation_concurrency:
            raise ValueError('operation_receipts cannot be smaller than operation_concurrency.')
        if isinstance(self.operation_ttl_seconds,bool) or not math.isfinite(self.operation_ttl_seconds) or self.operation_ttl_seconds<=0:
            raise ValueError('operation_ttl_seconds must be positive and finite.')
        url = make_url(self.database_url)
        if url.drivername == "sqlite+aiosqlite" and url.database not in (
            None,
            "",
            ":memory:",
        ):
            path = Path(url.database).expanduser()
            if not path.is_absolute():
                path = root / path
            url = url.set(database=str(path.resolve()))
        return url.render_as_string(hide_password=False)


@dataclass(frozen=True, slots=True)
class ProjectCheck:
    """Compile results without opening persistence or runtime resources."""

    name: str
    workflows: tuple

    @property
    def ok(self) -> bool:
        return bool(self.workflows) and all(result.ok for result in self.workflows)

    def to_record(self):
        return {
            "name": self.name,
            "ok": self.ok,
            "workflows": [result.to_diagnostic_document() for result in self.workflows],
        }
