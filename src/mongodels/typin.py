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
    ...

_UNSET = UnsetSentinel()
T = TypeVar("T")


def isset(obj: T | UnsetSentinel) -> TypeGuard[T]:
    return not isinstance(obj, UnsetSentinel)
