"""Minimal value & operator contracts backed by Pydantic v2 TypeAdapter."""

from __future__ import annotations

from dataclasses import dataclass
import types
from typing import Any, Union, get_args, get_origin

from pydantic import BaseModel, TypeAdapter, ValidationError

from .values import FrozenMap, FrozenModel, FrozenTuple, freeze, thaw


class ContractError(TypeError):
    """Raised when a value or operator violates a declared contract."""


class DynamicDurable:
    """Explicit marker for dynamic JSON-compatible durable values."""


@dataclass(frozen=True, slots=True)
class ValueContract:
    """Compiled validator for one durable payload boundary."""

    annotation: Any
    name: str
    _adapter: TypeAdapter[Any] | None = None
    _is_dynamic: bool = False

    @classmethod
    def from_annotation(cls, annotation: Any) -> "ValueContract":
        if annotation is Any or annotation is object or annotation is DynamicDurable:
            return cls(annotation=DynamicDurable, name="DynamicDurable", _adapter=None, _is_dynamic=True)
        if annotation is None or annotation is type(None):
            return cls(annotation=type(None), name="None", _adapter=TypeAdapter(type(None)), _is_dynamic=False)
        name = getattr(annotation, "__qualname__", None) or repr(annotation)
        try:
            adapter = TypeAdapter(annotation)
        except Exception as exc:
            raise ContractError(f"Unsupported contract annotation {annotation!r}: {exc}") from exc
        return cls(annotation=annotation, name=name, _adapter=adapter, _is_dynamic=False)

    @classmethod
    def list_of(cls, item: "ValueContract") -> "ValueContract":
        if item._is_dynamic:
            return cls.from_annotation(list[Any])
        return cls.from_annotation(list[item.annotation])

    def validate(self, value: Any) -> Any:
        """Validate and materialize a fresh isolated external object at a boundary."""
        if self._is_dynamic:
            # Round-trip through freeze/thaw to guarantee durable types and zero shared nested references
            return thaw(freeze(value))
        if self.annotation is type(None):
            if value is not None:
                raise ContractError(f"Expected None, got {type(value).__name__}.")
            return None
        if isinstance(self.annotation, type) and issubclass(self.annotation, BaseModel):
            if type(value) is self.annotation:
                return value.model_copy(deep=True)
            if type(value) is FrozenModel and object.__getattribute__(value, "_model_cls") is self.annotation:
                return thaw(value)
        raw = thaw(value) if type(value) in (FrozenMap, FrozenTuple, FrozenModel) or isinstance(value, (dict, list, BaseModel)) else value
        assert self._adapter is not None
        try:
            validated = self._adapter.validate_python(raw)
        except ValidationError as exc:
            raise ContractError(f"Contract {self.name} validation failed: {exc}") from exc
        # Ensure nested mutable containers inside dict[str, Any] etc. are deeply isolated
        if isinstance(validated, (dict, list)):
            return thaw(freeze(validated))
        if isinstance(validated, BaseModel):
            return validated.model_copy(deep=True)
        return validated

    def is_compatible_with(self, expected: "ValueContract") -> bool:
        """Check whether a producer of `self` satisfies a consumer expecting `expected`."""
        if expected._is_dynamic or self._is_dynamic:
            return True
        if self.annotation == expected.annotation:
            return True
        if get_origin(self.annotation) is list and get_origin(expected.annotation) is list:
            s_args, e_args = get_args(self.annotation), get_args(expected.annotation)
            if len(s_args) == 1 and len(e_args) == 1:
                return ValueContract.from_annotation(s_args[0]).is_compatible_with(
                    ValueContract.from_annotation(e_args[0])
                )
        if get_origin(expected.annotation) in (Union, types.UnionType):
            e_args = get_args(expected.annotation)
            if self.annotation in e_args or (self.annotation is type(None) and type(None) in e_args):
                return True
        if isinstance(self.annotation, type) and isinstance(expected.annotation, type):
            try:
                return issubclass(self.annotation, expected.annotation)
            except TypeError:
                return False
        return False


@dataclass(frozen=True, slots=True)
class OperatorContract:
    """Stable contract of an Operator or dynamic ExecutableRef."""

    input: ValueContract | None  # None means 0 business input arguments
    output: ValueContract
    stream_chunk: ValueContract | None = None
    contract_id: str | None = None

    def is_compatible_with(self, expected: "OperatorContract") -> bool:
        if (self.input is None) != (expected.input is None):
            return False
        if self.input is not None and expected.input is not None:
            if not expected.input.is_compatible_with(self.input):
                return False
        if not self.output.is_compatible_with(expected.output):
            return False
        if (self.stream_chunk is None) != (expected.stream_chunk is None):
            return False
        if self.stream_chunk is not None and expected.stream_chunk is not None:
            if not self.stream_chunk.is_compatible_with(expected.stream_chunk):
                return False
        return True
