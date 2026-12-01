from typing import TypeVar, TypeGuard
from .core import Structure


StructureT = TypeVar("StructureT", bound=Structure)
AggreStructureT = TypeVar("AggreStructureT", bound=Structure)
CursorDataT = TypeVar("CursorDataT")

class UnsetSentinel:
    ...

_UNSET = UnsetSentinel()
T = TypeVar("T")


def isset(obj: T | UnsetSentinel) -> TypeGuard[T]:
    return not isinstance(obj, UnsetSentinel)
