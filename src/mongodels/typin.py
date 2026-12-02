"""Internal generic types and type-narrowing helpers used by Mongodels."""

from typing import TypeVar, TypeGuard

from pymongo.asynchronous.cursor import AsyncCursor
from pymongo.asynchronous.command_cursor import AsyncCommandCursor

from .core import Structure


StructureT = TypeVar("StructureT", bound=Structure)
ModelT = TypeVar("ModelT", bound=Structure)
AggreStructureT = TypeVar("AggreStructureT", bound=Structure)
CursorDataT = TypeVar("CursorDataT")
CursorT = TypeVar("CursorT", AsyncCursor, AsyncCommandCursor)

class UnsetSentinel:
    """Marker type for an option that has not been configured.
    
    It is intentionally distinct from ``None``: ``None`` can be an explicit value passed to PyMongo, while this sentinel means that the option should not be applied at all."""

    ...

_UNSET = UnsetSentinel()
T = TypeVar("T")


def isset(obj: T | UnsetSentinel) -> TypeGuard[T]:
    """Return whether a value is not the unset sentinel and narrow its type.
    
    Unlike a truthiness check, this treats values such as ``None``, ``0`` and ``False`` as set values. The ``TypeGuard`` tells static type checkers that the sentinel has been excluded in the true branch."""
    return not isinstance(obj, UnsetSentinel)
