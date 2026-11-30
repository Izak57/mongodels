import asyncio

from typing import Generic, Any, Type, Self, cast

from pymongo.collation import Collation
from pymongo.errors import InvalidOperation

from pymongo import AsyncMongoClient
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.cursor import AsyncCursor
from pymongo.asynchronous.command_cursor import AsyncCommandCursor
from pymongo.results import (
    InsertOneResult, InsertManyResult,
    UpdateResult, DeleteResult
)
from pydantic import BaseModel
from bson import Code as BsonCode

from .core import Structure
from .typin import StructureT, AggreStructureT, CursorDataT


__all__ = [
    "RawData", "deserialize", "serialize",
    "StructuredDatabase", "StructuredCollection",
    "BaseCursor", "FindCursor", "AggregationCursor",
    "NoResultFound", "MultipleResultsFound"
]


type RawData = dict[str, Any]
type SortKey = str | tuple[str, int | str]
type SortSpec = str | list[SortKey]
type IndexHint = str | list[tuple[str, int | str]]
type CollationSpec = Collation | dict[str, Any] | None

_UNSET = object()


class NoResultFound(LookupError):
    """Raised when FindCursor.one() does not find a document."""


class MultipleResultsFound(LookupError):
    """Raised when a single-result query returns multiple documents."""



def deserialize(obj: Any,
                model: Type[StructureT],
                typestrict: bool = True) -> StructureT:
    return model.model_validate(
        obj, strict=typestrict
    )


def serialize(obj: Structure | dict[str, Any]) -> dict[str, Any]:
    if isinstance(obj, BaseModel):
        return obj.model_dump(mode="python")
    return obj


class StructuredDatabase:

    def __init__(self,
                 mongoclient: AsyncMongoClient | None = None,
                 uri: str | None = None,
                 *,
                 database: AsyncDatabase | str):
        if not (mongoclient or uri):
            raise ValueError("Either mongoclient or uri should"
                             "be defined using StructuredDatabase.")

        if uri:
            self.mongoclient = AsyncMongoClient(uri)
        else:
            self.mongoclient = cast(AsyncMongoClient, mongoclient)

        if isinstance(database, str):
            self.database = self.mongoclient.get_database(database)
        else:
            self.database = database


    def create_collection(self,
                          model: Type[StructureT],
                          name: str) -> StructuredCollection[StructureT]:
        return StructuredCollection(
            model,
            collection=self.database.get_collection(name)
        )



class StructuredCollection(Generic[StructureT]):

    def __init__(self,
                 model: Type[StructureT],
                 collection: AsyncCollection,
                 *,
                 primary_key: str | None = None) -> None:
        self.model = model
        self.col = collection
        self.typestrict: bool = True
        self.primary_key = primary_key

        self.bulk_write = self.col.bulk_write
        self.drop = self.col.drop
        self.options = self.col.options
        self.distinct = self.col.distinct
        self.update_search_index = self.col.update_search_index

        self.count = self.count_documents


    def _deseri(self, obj: Any) -> StructureT | None:
        if obj is None:
            return None
        return deserialize(obj, self.model, self.typestrict)


    def find(self,
             filter: dict[str, Any],
             projection: dict[str, Any] | list[str] | None = None,
             *,
             limit: int = 0,
             skip: int = 0,
             **kwargs) -> FindCursor[StructureT]:
        return FindCursor(
            self,
            filter,
            projection=projection,
            limit=limit,
            skip=skip,
            typestrict=self.typestrict,
            params=kwargs
        )


    async def find_one(self,
                       filter: dict[str, Any],
                       **kwargs) -> StructureT | None:
        doc = await self.col.find_one(filter, **kwargs)
        return self._deseri(doc)


    async def get(self,
                  id: Any,
                  **kwargs) -> StructureT | None:
        key = self.primary_key or "_id"
        obj = await self.find_one({key: id}, **kwargs)
        return obj


    async def count_documents(self,
                              filter: dict[str, Any],
                              **kwargs) -> int:
        n = await self.col.count_documents(filter, **kwargs)
        return n


    async def insert_many(self,
                          objs: list[StructureT | dict[str, Any]],
                          **kwargs) -> InsertManyResult:
        serialized = [serialize(obj) for obj in objs]
        result = await self.col.insert_many(serialized, **kwargs)
        return result


    async def insert_one(self,
                         obj: StructureT,
                         **kwargs) -> InsertOneResult:
        serialized = serialize(obj)
        result = await self.col.insert_one(serialized, **kwargs)
        return result


    async def update_one(self,
                         filters: dict[str, Any],
                         update: dict[str, Any],
                         *,
                         upsert: bool = False,
                         **kwargs) -> UpdateResult:
        result = await self.col.update_one(
            filters,
            update,
            upsert=upsert,
            **kwargs
        )
        return result


    async def update_many(self,
                          filters: dict[str, Any],
                          update: dict[str, Any],
                          *,
                          upsert: bool = False,
                          **kwargs) -> UpdateResult:
        result = await self.col.update_many(
            filters,
            update,
            upsert=upsert,
            **kwargs
        )
        return result


    async def replace_one(self,
                          filters: dict[str, Any],
                          replacement: dict[str, Any],
                          *,
                          upsert: bool = False,
                          **kwargs) -> UpdateResult:
        result = await self.col.replace_one(
            filters,
            replacement,
            upsert=upsert,
            **kwargs
        )
        return result


    async def find_one_and_update(self,
                                  filter: dict[str, Any],
                                  update: dict[str, Any],
                                  **kwargs):
        doc = await self.col.find_one_and_update(
            filter, update, **kwargs
        )
        return self._deseri(doc)


    async def find_one_and_delete(self,
                                  filter: dict[str, Any],
                                  **kwargs):
        doc = await self.col.find_one_and_delete(
            filter, **kwargs
        )
        return self._deseri(doc)


    async def find_one_and_replace(self,
                                   filter: dict[str, Any],
                                   replacement: dict[str, Any],
                                   **kwargs):
        doc = await self.col.find_one_and_replace(
            filter, replacement, **kwargs
        )
        return self._deseri(doc)


    async def delete_one(self,
                         filters: dict[str, Any],
                         **kwargs) -> DeleteResult:
        result = await self.col.delete_one(
            filters,
            **kwargs
        )
        return result


    async def delete_many(self,
                          filters: dict[str, Any],
                          **kwargs) -> DeleteResult:
        result = await self.col.delete_many(
            filters,
            **kwargs
        )
        return result


    def aggregate(self,
                  pipeline: list[dict[str, Any]],
                  resultmodel: Type[AggreStructureT] | None = None,
                  **kwargs) -> AggregationCursor[AggreStructureT]:
        return AggregationCursor(
            self,
            pipeline,
            resultmodel,
            typestrict=self.typestrict,
            params=kwargs
        )



class BaseCursor(Generic[CursorDataT]):

    def __init__(self,
                 collection: StructuredCollection,
                 model: Type[Structure] | None,
                 typestrict: bool = True,
                 params: dict[str, Any] | None = None) -> None:
        self.collection = collection
        self.cursor: AsyncCursor | AsyncCommandCursor | None = None
        self.model = model
        self.typestrict = typestrict
        self.params = dict(params or {})
        self._cursor_lock = asyncio.Lock()


    def __aiter__(self) -> Self:
        return self


    async def __anext__(self) -> CursorDataT:
        cursor = await self._ensure_cursor()
        doc = await cursor.__anext__()

        if self.model:
            return cast(
                CursorDataT,
                deserialize(doc, self.model, self.typestrict)
            )
        return doc


    async def __aenter__(self) -> Self:
        return self


    async def __aexit__(self,
                        exc_type: Any,
                        exc_value: Any,
                        traceback: Any) -> None:
        await self.close()


    async def _build_cursor(self) -> None:
        raise NotImplementedError(
            "This Cursor class needs a _build_cursor method"
        )


    async def _ensure_cursor(self) -> AsyncCursor | AsyncCommandCursor:
        async with self._cursor_lock:
            if self.cursor is None:
                await self._build_cursor()

        if self.cursor is None:
            raise RuntimeError(
                f"{type(self).__name__} failed to build its PyMongo cursor"
            )

        return self.cursor


    async def to_list(
        self,
        length: int | None = None
    ) -> list[CursorDataT]:
        cursor = await self._ensure_cursor()
        docs = await cursor.to_list(length=length)

        if self.model:
            return [
                cast(
                    CursorDataT,
                    deserialize(doc, self.model, self.typestrict)
                ) for doc in docs
            ]
        return docs


    async def all(self) -> list[CursorDataT]:
        return await self.to_list()


    async def first(self) -> CursorDataT | None:
        cursor = await self._ensure_cursor()
        try:
            doc = await cursor.next()
        except StopAsyncIteration:
            return None

        if doc is None:
            return None

        if self.model:
            return cast(
                CursorDataT,
                deserialize(doc, self.model, self.typestrict)
            )
        return doc


    async def close(self) -> None:
        if self.cursor is not None:
            await self.cursor.close()



class FindCursor(BaseCursor[StructureT], Generic[StructureT]):

    def __init__(self,
                 collection: StructuredCollection,
                 filter: dict[str, Any],
                 *,
                 projection: dict[str, Any] | list[str] | None = None,
                 limit: int = 0,
                 skip: int = 0,
                 typestrict: bool = True,
                 params: dict[str, Any] | None = None) -> None:
        super().__init__(
            collection=collection,
            model=collection.model,
            typestrict=typestrict,
            params=params
        )

        self.filter = filter
        self.doc_limit = limit
        self.skip_offset = skip
        self.projection = projection

        self.sort_data: tuple[SortSpec, int | str | None] | None = None
        self.where_code: str | BsonCode | None = None
        self.batch_s: int | None = None

        self.hint_data: Any = _UNSET
        self.collation_data: Any = _UNSET
        self.max_time_ms_value: Any = _UNSET
        self.comment_value: Any = _UNSET


    async def _build_cursor(self) -> None:
        cursor = self.collection.col.find(
            filter=self.filter,
            projection=self.projection,
            limit=self.doc_limit,
            skip=self.skip_offset,
            **self.params
        )

        if self.where_code is not None:
            cursor = cursor.where(self.where_code)

        if self.sort_data is not None:
            key, direction = self.sort_data
            if direction is None:
                cursor = cursor.sort(key)
            else:
                cursor = cursor.sort(key, direction)

        if self.batch_s is not None:
            cursor = cursor.batch_size(self.batch_s)

        if self.hint_data is not _UNSET:
            cursor = cursor.hint(self.hint_data)

        if self.collation_data is not _UNSET:
            cursor = cursor.collation(self.collation_data)

        if self.max_time_ms_value is not _UNSET:
            cursor = cursor.max_time_ms(self.max_time_ms_value)

        if self.comment_value is not _UNSET:
            cursor = cursor.comment(self.comment_value)

        self.cursor = cursor


    def where(self, code: str | BsonCode) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).where(code)
        self.where_code = code
        return self


    def limit(self, n: int) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).limit(n)
        self.doc_limit = n
        return self


    def skip(self, n: int) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).skip(n)
        self.skip_offset = n
        return self


    def project(self,
                projection: dict[str, Any] | list[str]) -> Self:
        if self.cursor is not None:
            raise InvalidOperation(
                "Cannot change projection after the cursor has been created."
            )
        self.projection = projection
        return self


    def sort(self,
             key: SortSpec,
             direction: int | str | None = None) -> Self:
        if self.cursor is not None:
            cursor = cast(AsyncCursor, self.cursor)
            if direction is None:
                cursor.sort(key)
            else:
                cursor.sort(key, direction)
        self.sort_data = (key, direction)
        return self


    def batch_size(self, size: int) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).batch_size(size)
        self.batch_s = size
        return self


    def hint(self, index: IndexHint | None) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).hint(index)
        self.hint_data = index
        return self


    def collation(self, collation: CollationSpec) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).collation(collation)
        self.collation_data = collation
        return self


    def max_time_ms(self, max_time_ms: int | None) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).max_time_ms(max_time_ms)
        self.max_time_ms_value = max_time_ms
        return self


    def comment(self, comment: Any) -> Self:
        if self.cursor is not None:
            cast(AsyncCursor, self.cursor).comment(comment)
        self.comment_value = comment
        return self


    async def rewind(self) -> Self:
        if self.cursor is not None:
            await cast(AsyncCursor, self.cursor).rewind()
        return self


    async def one(self) -> StructureT:
        docs = await self.to_list(length=2)

        if not docs:
            raise NoResultFound(
                "Expected exactly one document, but the query returned none."
            )

        if len(docs) > 1:
            raise MultipleResultsFound(
                "Expected exactly one document, but the query returned more than one."
            )

        return docs[0]


    async def one_or_none(self) -> StructureT | None:
        docs = await self.to_list(length=2)

        if not docs:
            return None

        if len(docs) > 1:
            raise MultipleResultsFound(
                "Expected at most one document, but the query returned more than one."
            )

        return docs[0]


    async def exists(self) -> bool:
        cursor = await self._ensure_cursor()
        try:
            document = await cursor.next()
        except StopAsyncIteration:
            return False
        return document is not None



class AggregationCursor(BaseCursor[AggreStructureT | RawData]):

    def __init__(self,
                 collection: StructuredCollection,
                 pipeline: list[dict[str, Any]],
                 model: Type[AggreStructureT] | None,
                 typestrict: bool = True,
                 params: dict[str, Any] | None = None) -> None:
        super().__init__(
            collection=collection,
            model=model,
            typestrict=typestrict,
            params=params
        )

        self.pipeline = pipeline


    async def _build_cursor(self) -> None:
        self.cursor = await self.collection.col.aggregate(
            self.pipeline,
            **self.params
        )
