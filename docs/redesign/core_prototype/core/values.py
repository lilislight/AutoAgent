"""Immutable value wrappers for O(1) internal sharing without deep copies."""

from __future__ import annotations

from collections.abc import Mapping
import math
from typing import Any

from pydantic import BaseModel


class FrozenMap(Mapping[str, Any]):
    """Read-only mapping owning a private dict backing (no extra proxy layer)."""

    __slots__ = ("_data",)

    def __init__(self, data: Mapping[str, Any]) -> None:
        if hasattr(self, "_data"):
            raise AttributeError("FrozenMap is immutable.")
        owned = {k: freeze(v) for k, v in data.items()}
        object.__setattr__(self, "_data", owned)

    @classmethod
    def _wrap_owned(cls, data: dict[str, Any]) -> "FrozenMap":
        obj = object.__new__(cls)
        object.__setattr__(obj, "_data", data)
        return obj

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("FrozenMap is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("FrozenMap is immutable.")

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self):
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __repr__(self) -> str:
        return f"FrozenMap({self._data!r})"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, FrozenMap):
            return self._data == other._data
        if isinstance(other, Mapping):
            return self._data == dict(other)
        return NotImplemented

    def __copy__(self) -> "FrozenMap":
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> "FrozenMap":
        return self

    def with_updates(
        self,
        updates: Mapping[str, Any],
        deletes: set[str] | frozenset[str] = frozenset(),
        *,
        freeze_values: bool = True,
    ) -> "FrozenMap":
        """Shallow-copy only the top-level dict; unchanged values are shared O(1)."""
        if not updates and not deletes:
            return self
        new_data = dict(self._data)
        for key in deletes:
            new_data.pop(key, None)
        if freeze_values:
            for key, value in updates.items():
                new_data[key] = freeze(value)
        else:
            new_data.update(updates)
        return FrozenMap._wrap_owned(new_data)


class FrozenTuple(tuple):
    """Immutable sequence owning frozen elements."""

    __slots__ = ()

    def __new__(cls, items=()):
        return tuple.__new__(cls, (freeze(item) for item in items))

    @classmethod
    def _wrap_owned(cls, items) -> "FrozenTuple":
        return tuple.__new__(cls, items)

    def __copy__(self) -> "FrozenTuple":
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> "FrozenTuple":
        return self


EMPTY_MAP = FrozenMap._wrap_owned({})
EMPTY_TUPLE = FrozenTuple._wrap_owned(())


def freeze(value: Any) -> Any:
    """Freeze external mutable containers once; already-owned values pass O(1)."""
    t = type(value)
    if t is FrozenMap or t is FrozenTuple or value is None or t in (bool, int, str, bytes):
        return value
    if t is float:
        if not math.isfinite(value):
            raise TypeError("Non-finite float is not durable.")
        return value
    if isinstance(value, BaseModel):
        if getattr(value, "model_config", {}).get("frozen"):
            return value
        return value.model_copy(deep=True)
    if isinstance(value, Mapping):
        data: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(f"Durable mapping keys must be str, got {type(k).__name__}.")
            data[k] = freeze(v)
        return FrozenMap._wrap_owned(data)
    if isinstance(value, (list, tuple)):
        return FrozenTuple._wrap_owned(tuple(freeze(item) for item in value))
    if isinstance(value, (bool, int, float, str)):
        return value
    raise TypeError(f"Unsupported durable value type: {type(value).__name__}.")


def thaw(value: Any) -> Any:
    """Convert frozen containers back to mutable Python dicts/lists at boundaries."""
    t = type(value)
    if t is FrozenMap:
        return {k: thaw(v) for k, v in value._data.items()}
    if t is FrozenTuple:
        return [thaw(item) for item in value]
    if isinstance(value, BaseModel):
        return value.model_copy(deep=True)
    if isinstance(value, Mapping):
        return {k: thaw(v) for k, v in value.items()}
    if isinstance(value, list):
        return [thaw(item) for item in value]
    return value
