from typing import TypeVar, Any
from .core import Structure


__all__ = ["StructureT", "AggreStructureT", "CursorDataT"]


StructureT = TypeVar("StructureT", bound=Structure)
AggreStructureT = TypeVar("AggreStructureT", bound=Structure)
CursorDataT = TypeVar("CursorDataT")
