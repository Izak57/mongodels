from typing import TypeVar, Any
from .core import Structure


StructureT = TypeVar("StructureT", bound=Structure)
AggreStructureT = TypeVar("AggreStructureT", bound=Structure)
CursorDataT = TypeVar("CursorDataT")
