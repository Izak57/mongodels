import asyncio

from typing import (
    Any, Self, Generic, Type,
    AsyncGenerator, cast, overload
)

from pymongo import AsyncMongoClient
from pymongo.collation import Collation
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.cursor import AsyncCursor
from pymongo.asynchronous.command_cursor import AsyncCommandCursor
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from pymongo.results import (
    InsertOneResult, InsertManyResult,
    UpdateResult, DeleteResult
)
from pydantic import BaseModel
from bson import Code as BsonCode
from contextlib import asynccontextmanager
from math import ceil

from .core import Structure
from .typin import (
    StructureT, ModelT, AggreStructureT, CursorDataT, CursorT,
    UnsetSentinel, _UNSET, isset
)


__all__ = [
    "RawData", "deserialize", "serialize",
    "StructuredDatabase", "StructuredCollection",
    "BaseCursor", "FindCursor", "AggregationCursor"
]


type RawData = dict[str, Any]
type IndexHint = str | list[tuple[str, int | str]]
type CollationSpec = Collation | dict[str, Any] | None


def deserialize(obj: Any,
                model: Type[StructureT],
                typestrict: bool = True) -> StructureT:
    """
    Deserialize a dictionary into a Pydantic model instance.
    Proxy of model_validate with strict option.
    """
    return model.model_validate(
        obj,
        strict=typestrict,
        by_alias=True
    )


def serialize(obj: Structure | dict[str, Any]) -> dict[str, Any]:
    """
    Ensure that the object is serialized into a dictionary.
    """
    if isinstance(obj, BaseModel):
        return obj.model_dump(mode="python")
    return obj



class CursorPage(Generic[StructureT]):
    """
    Represents a page of results from a MongoDB query,
    along with pagination information.
    """

    def __init__(self,
                 cursor: FindCursor[StructureT],
                 items: list[StructureT],
                 page: int = 1,
                 page_size: int = 10,
                 total: int | None = None) -> None:
        self.cursor = cursor
        self.items = items
        self.page_size = page_size
        self.page = page
        self.total = total


    @property
    def has_previous(self) -> bool:
        return self.page > 1


    @property
    def total_pages(self) -> int | None:
        if self.total is None:
            return None

        return ceil(self.total / self.page_size)
    

    async def next_page(self) -> CursorPage[StructureT] | None:
        """
        Go to the next page of results, if available.
        """
        cursor = self.cursor.skip(self.page * self.page_size)
        next_items = await cursor.to_list(length=self.page_size)

        if not next_items:
            return None

        next_page = CursorPage(
            cursor=cursor,
            items=next_items,
            page=self.page + 1,
            page_size=self.page_size,
            total=self.total
        )
        return next_page


    async def previous_page(self) -> CursorPage[StructureT] | None:
        """
        Get backwards one page of results, if available.
        """
        if not self.has_previous:
            return None

        prev_page_num = self.page - 1
        cursor = self.cursor.skip((prev_page_num - 1) * self.page_size)
        prev_items = await cursor.to_list(length=self.page_size)

        prev_page = CursorPage(
            cursor=cursor,
            items=prev_items,
            page=prev_page_num,
            page_size=self.page_size,
            total=self.total
        )
        return prev_page


class StructuredDatabase:
    """
    Represents a structured database,
    linked with a Pydantic model and a Pymongo client.
    """

    def __init__(self,
                 mongoclient: AsyncMongoClient | None = None,
                 uri: str | None = None,
                 *,
                 database: AsyncDatabase | str):
        """
        Defines the database, either by passing
        an existing AsyncMongoClient or a URI string.
        """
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
        """
        Creates a structured collection based on the provided
        Pydantic model and collection name.
        """
        return StructuredCollection(
            model,
            collection=self.database.get_collection(name)
        )
    

    @asynccontextmanager
    async def transaction(
        self,
        *,
        read_concern: ReadConcern | None = None,
        write_concern: WriteConcern | None = None,
        read_preference: Any = None,
        max_commit_time_ms: int | None = None,
    ) -> AsyncGenerator[AsyncClientSession]:
        """
        Creates an asynchronous context manager for a MongoDB transaction.
        """
        async with self.mongoclient.start_session() as session:
            async with await session.start_transaction(
                read_concern=read_concern,
                write_concern=write_concern,
                read_preference=read_preference,
                max_commit_time_ms=max_commit_time_ms,
            ):
                yield session



class StructuredCollection(Generic[StructureT]):
    """
    Represents a MongoDB collection linked
    with a Pydantic model, providing methods for
    CRUD operations and queries with type safety.
    """

    def __init__(self,
                 model: Type[StructureT],
                 collection: AsyncCollection,
                 *,
                 primary_key: str | None = None) -> None:
        """
        Initializes a structured collection with the given Pydantic model,
        MongoDB collection, and optional primary key field.
        """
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


    @overload
    def find(self,
             filter: dict[str, Any],
             projection: dict[str, Any] | list[str] | None = None,
             *,
             limit: int = 0,
             skip: int = 0,
             result_model: None,
             **kwargs) -> FindCursor[StructureT]:
        ...

    @overload
    def find(self,
             filter: dict[str, Any],
             projection: dict[str, Any] | list[str] | None = None,
             *,
             limit: int = 0,
             skip: int = 0,
             result_model: Type[ModelT],
             **kwargs) -> FindCursor[ModelT]:
        ...


    def find(self,
             filter,
             projection,
             *,
             limit,
             skip,
             result_model = None,
             **kwargs) -> FindCursor[StructureT]:
            return FindCursor(
                self,
                result_model or self.model,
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
    

    async def pagniate(self,
                       filter: dict[str, Any],
                       page_size: int,
                       *,
                       page: int = 0,
                       **kwargs) -> CursorPage[StructureT]:
        cursor = self.find(
            filter,
            limit=page_size,
            skip=page * page_size,
            **kwargs
        )
    
        items = await cursor.to_list(length=page_size)
        total_count = await self.count_documents(filter, **kwargs)

        return CursorPage(
            cursor=cursor,
            items=items,
            page=page + 1,
            page_size=page_size,
            total=total_count
        )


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



class BaseCursor(Generic[CursorDataT, CursorT]):

    def __init__(self,
                 collection: StructuredCollection,
                 model: Type[Structure] | None,
                 typestrict: bool = True,
                 params: dict[str, Any] | None = None) -> None:
        self.collection = collection
        self.cursor: CursorT | None = None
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



class FindCursor(BaseCursor[StructureT, AsyncCursor], Generic[StructureT]):

    def __init__(self,
                 collection: StructuredCollection,
                 model: Type[StructureT],
                 filter: dict[str, Any],
                 *,
                 projection: dict[str, Any] | list[str] | None = None,
                 limit: int = 0,
                 skip: int = 0,
                 typestrict: bool = True,
                 params: dict[str, Any] | None = None) -> None:
        super().__init__(
            collection=collection,
            model=model,
            typestrict=typestrict,
            params=params
        )

        self.filter = filter
        self.doc_limit = limit
        self.skip_offset = skip
        self.projection = projection

        self.sort_data: tuple[Any, int | str | None] | UnsetSentinel = _UNSET
        self.where_code: str | BsonCode | UnsetSentinel = _UNSET
        self.batch_s: int | UnsetSentinel = _UNSET
        self.comment_value: Any | UnsetSentinel = _UNSET
        self.max_time_ms_value: int | None | UnsetSentinel = _UNSET
        self.collation_data: CollationSpec | UnsetSentinel = _UNSET
        self.hint_data: IndexHint | None | UnsetSentinel = _UNSET

        self.cursor: AsyncCursor | None


    async def _build_cursor(self) -> None:
        cursor = self.collection.col.find(
            filter=self.filter,
            projection=self.projection,
            limit=self.doc_limit,
            skip=self.skip_offset,
            **self.params
        )

        if isset(self.where_code):
            cursor = cursor.where(self.where_code)

        if isset(self.sort_data):
            key, direction = self.sort_data
            if direction is None:
                cursor = cursor.sort(key)
            else:
                cursor = cursor.sort(key, direction)

        if isset(self.batch_s):
            cursor = cursor.batch_size(self.batch_s)

        if isset(self.hint_data):
            cursor = cursor.hint(self.hint_data)

        if isset(self.collation_data):
            cursor = cursor.collation(self.collation_data)

        if isset(self.max_time_ms_value):
            cursor = cursor.max_time_ms(self.max_time_ms_value)

        if isset(self.comment_value):
            cursor = cursor.comment(self.comment_value)

        self.cursor = cursor


    def where(self, code: str | BsonCode) -> Self:
        if self.cursor is not None:
            self.cursor.where(code)

        self.where_code = code
        return self


    def limit(self, n: int) -> Self:
        if self.cursor is not None:
            self.cursor.limit(n)

        self.doc_limit = n
        return self


    def skip(self, n: int) -> Self:
        if self.cursor is not None:
            self.cursor.skip(n)

        self.skip_offset = n
        return self


    def project(self,
                projection: dict[str, Any] | list[str]) -> Self:
        self.projection = projection
        self.cursor = None # Reset cursor to rebuild with new projection
        return self


    def sort(self,
             key: Any,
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
            self.cursor.batch_size(size)

        self.batch_s = size
        return self


    def hint(self, index: IndexHint | None) -> Self:
        if self.cursor is not None:
            self.cursor.hint(index)

        self.hint_data = index
        return self


    def collation(self, collation: CollationSpec) -> Self:
        if self.cursor is not None:
            self.cursor.collation(collation)

        self.collation_data = collation
        return self


    def max_time_ms(self, max_time_ms: int | None) -> Self:
        if self.cursor is not None:
            self.cursor.max_time_ms(max_time_ms)

        self.max_time_ms_value = max_time_ms
        return self



class AggregationCursor(BaseCursor[AggreStructureT | RawData, AsyncCommandCursor]):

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
