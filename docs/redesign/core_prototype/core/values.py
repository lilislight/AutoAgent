"""Immutable canonical value wrappers for O(1) internal sharing without deep copies."""

from __future__ import annotations

from collections.abc import Mapping
import math
from types import MappingProxyType
from typing import Any

from pydantic import BaseModel


class FrozenMap(Mapping[str, Any]):
    """Read-only mapping backed by MappingProxyType over owned canonical values."""

    __slots__ = ("_raw", "_data")

    def __init__(self, data: Mapping[str, Any]) -> None:
        if hasattr(self, "_raw"):
            raise AttributeError("FrozenMap is immutable.")
        owned = {k: freeze(v) for k, v in data.items()}
        object.__setattr__(self, "_raw", owned)
        object.__setattr__(self, "_data", MappingProxyType(owned))

    @classmethod
    def _wrap_owned(cls, data: dict[str, Any]) -> "FrozenMap":
        obj = object.__new__(cls)
        object.__setattr__(obj, "_raw", data)
        object.__setattr__(obj, "_data", MappingProxyType(data))
        return obj

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("FrozenMap is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("FrozenMap is immutable.")

    def __getitem__(self, key: str) -> Any:
        return self._raw[key]

    def __iter__(self):
        return iter(self._raw)

    def __len__(self) -> int:
        return len(self._raw)

    def __repr__(self) -> str:
        return f"FrozenMap({self._raw!r})"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, FrozenMap):
            return self._raw == other._raw
        if isinstance(other, Mapping):
            return self._raw == dict(other)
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
        new_data = dict(self._raw)
        for key in deletes:
            new_data.pop(key, None)
        if freeze_values:
            for key, value in updates.items():
                new_data[key] = freeze(value)
        else:
            new_data.update(updates)
        return FrozenMap._wrap_owned(new_data)


class FrozenTuple(tuple):
    """Immutable sequence owning deeply frozen canonical elements."""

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


class FrozenModel:
    """Deeply read-only canonical snapshot of a Pydantic BaseModel.

    Supports attribute access and model_dump() for pure hooks while preventing
    mutation of both top-level fields and nested list/dict/model values.
    """

    __slots__ = ("_model_cls", "_fields")

    def __init__(self, model_cls: type[BaseModel], fields: FrozenMap) -> None:
        object.__setattr__(self, "_model_cls", model_cls)
        object.__setattr__(self, "_fields", fields)

    def __getattr__(self, name: str) -> Any:
        fields: FrozenMap = object.__getattribute__(self, "_fields")
        if name in fields:
            return fields[name]
        raise AttributeError(f"{object.__getattribute__(self, '_model_cls').__name__!r} has no field {name!r}.")

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("FrozenModel is deeply immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("FrozenModel is deeply immutable.")

    def model_dump(self) -> dict[str, Any]:
        return thaw(object.__getattribute__(self, "_fields"))

    def __eq__(self, other: object) -> bool:
        cls = object.__getattribute__(self, "_model_cls")
        fields = object.__getattribute__(self, "_fields")
        if isinstance(other, FrozenModel):
            return cls is object.__getattribute__(other, "_model_cls") and fields == object.__getattribute__(other, "_fields")
        if isinstance(other, cls):
            return self.model_dump() == other.model_dump()
        return NotImplemented

    def __repr__(self) -> str:
        cls = object.__getattribute__(self, "_model_cls")
        fields = object.__getattribute__(self, "_fields")
        return f"FrozenModel({cls.__name__}, {fields._raw!r})"

    def __copy__(self) -> "FrozenModel":
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> "FrozenModel":
        return self


EMPTY_MAP = FrozenMap._wrap_owned({})
EMPTY_TUPLE = FrozenTuple._wrap_owned(())


def freeze(value: Any) -> Any:
    """Deeply freeze external values into canonical read-only containers; already-frozen values pass O(1)."""
    t = type(value)
    if t is FrozenMap or t is FrozenTuple or t is FrozenModel or value is None or t in (bool, int, str, bytes):
        return value
    if t is float:
        if not math.isfinite(value):
            raise TypeError("Non-finite float is not durable.")
        return value
    if isinstance(value, BaseModel):
        data = {name: freeze(getattr(value, name)) for name in type(value).model_fields}
        return FrozenModel(type(value), FrozenMap._wrap_owned(data))
    if isinstance(value, Mapping):
        data = {}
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
    """Materialize canonical read-only containers into fresh mutable Python/Pydantic objects."""
    t = type(value)
    if t is FrozenMap:
        return {k: thaw(v) for k, v in value._raw.items()}
    if t is FrozenTuple:
        return [thaw(item) for item in value]
    if t is FrozenModel:
        cls = object.__getattribute__(value, "_model_cls")
        fields = object.__getattribute__(value, "_fields")
        return cls.model_validate({k: thaw(v) for k, v in fields._raw.items()})
    if isinstance(value, BaseModel):
        return value.model_copy(deep=True)
    if isinstance(value, Mapping):
        return {k: thaw(v) for k, v in value.items()}
    if isinstance(value, list):
        return [thaw(item) for item in value]
    if isinstance(value, tuple):
        return tuple(thaw(item) for item in value)
    return value
