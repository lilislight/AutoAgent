"""Context mutation primitives shared by Workflow hooks and Runtime."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, TypeAlias

from .errors import RuntimeTransitionError


DurableValue: TypeAlias = object


@dataclass(frozen=True, slots=True)
class ContextOperation:
    operation: Literal["set", "delete", "extend", "replace_at"]
    path: tuple[str, ...]
    value: object | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.operation, str) or self.operation not in {
            "set",
            "delete",
            "extend",
            "replace_at",
        }:
            raise ValueError(f"Unknown Context operation {self.operation!r}.")
        if not isinstance(self.path, tuple) or not self.path or any(
            not isinstance(part, str) or not part.strip() for part in self.path
        ):
            raise ValueError("Context path cannot be empty.")
        if self.operation == "delete" and self.value is not None:
            raise ValueError("Delete Context operation cannot carry a value.")
        if self.operation == "extend" and not isinstance(self.value, (tuple, list)):
            raise TypeError("Extend Context operation requires an array of values.")
        if self.operation == "replace_at" and (
            not isinstance(self.value, (tuple, list)) or len(self.value) != 2
            or type(self.value[0]) is not int or self.value[0] < 0
        ):
            raise TypeError("Replace-at Context operation requires a non-negative array index and a value.")

    @classmethod
    def set(
        cls, path: str | tuple[str, ...], value: object
    ) -> "ContextOperation":
        return cls("set", _path(path), value)

    @classmethod
    def delete(cls, path: str | tuple[str, ...]) -> "ContextOperation":
        return cls("delete", _path(path))

    @classmethod
    def extend(cls, path: str | tuple[str, ...], values: tuple | list) -> "ContextOperation":
        return cls("extend", _path(path), values)

    @classmethod
    def replace_at(cls, path: str | tuple[str, ...], index: int, value: object) -> "ContextOperation":
        return cls("replace_at", _path(path), (index, value))


@dataclass(frozen=True, slots=True)
class ContextPatch:
    invocation: tuple[ContextOperation, ...] = ()
    session: tuple[ContextOperation, ...] = ()

    def __post_init__(self) -> None:
        for name, operations in (
            ("invocation", self.invocation),
            ("session", self.session),
        ):
            if not isinstance(operations, tuple) or not all(
                isinstance(item, ContextOperation) for item in operations
            ):
                raise TypeError(f"ContextPatch {name} must contain ContextOperation values.")


def apply_context_operation(
    context: DurableValue, operation: ContextOperation
) -> DurableValue:
    """Apply one operation with immutable path-copy semantics."""

    if not isinstance(context, Mapping):
        raise RuntimeTransitionError(
            "CONTEXT_NOT_MAPPING", "Runtime Context must be a mapping."
        )
    edit = _ContextEdit(context)
    edit.apply(operation)
    return edit.finish()


def _path(value: str | tuple[str, ...]) -> tuple[str, ...]:
    if isinstance(value, str):
        result = tuple(value.split("."))
    elif isinstance(value, tuple):
        result = value
    else:
        raise TypeError("Context path must be a dotted string or tuple of strings.")
    if not result or any(
        not isinstance(part, str) or not part.strip() for part in result
    ):
        raise ValueError("Context path cannot be empty.")
    return result


__all__ = ["ContextOperation", "ContextPatch", "apply_context_operation"]


class _ContextEdit:
    """Private batch workspace; each modified ancestor is materialized once."""
    def __init__(self, context):
        from .runtime._chunked import MapEdit
        if not isinstance(context, Mapping):
            raise RuntimeTransitionError('CONTEXT_NOT_MAPPING', 'Runtime Context must be a mapping.')
        self.values = MapEdit(context)
        self.children = {}

    def apply(self, operation):
        from .runtime.values import freeze
        current = self
        for key in operation.path[:-1]:
            child = current.children.get(key)
            if child is None:
                value = current.values.get(key)
                if value is None:
                    value = {}
                if not isinstance(value, Mapping):
                    raise RuntimeTransitionError('CONTEXT_PATH_NOT_MAPPING', f'Context path component {key!r} is not a mapping.')
                child = _ContextEdit(value)
                current.children[key] = child
            current = child
        key = operation.path[-1]
        current.children.pop(key, None)
        if operation.operation == 'set':
            current.values[key] = freeze(operation.value)
        elif operation.operation == 'extend':
            existing = current.values.get(key, ())
            if not isinstance(existing, tuple):
                raise RuntimeTransitionError('CONTEXT_PATH_NOT_ARRAY', 'Context extend requires an array.')
            current.values[key] = (*existing, *freeze(operation.value))
        elif operation.operation == 'replace_at':
            existing = current.values.get(key)
            index, value = operation.value
            if not isinstance(existing, tuple) or index >= len(existing):
                raise RuntimeTransitionError('CONTEXT_PATH_NOT_ARRAY', 'Context replacement requires an existing array index.')
            current.values[key] = (*existing[:index], freeze(value), *existing[index + 1:])
        else:
            current.values.pop(key, None)

    def finish(self):
        for key, child in self.children.items():
            self.values[key] = child.finish()
        return self.values.finish()
