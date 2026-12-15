"""Asynchronous MongoDB collection and cursor wrappers backed by PyMongo.

The module keeps MongoDB filters, updates and aggregation stages native while
validating documents through Pydantic."""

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
                typestrict: bool = False) -> StructureT:
    """Validate a MongoDB document as an instance of ``model``.
    
    Args:
        obj: Raw document returned by PyMongo.
        model: Pydantic ``Structure`` subclass used for validation.
        typestrict: Whether Pydantic should validate in strict mode.
    
    Returns:
        A validated instance of ``model``.
    
    Raises:
        pydantic.ValidationError: If the document does not satisfy the model."""
    return model.model_validate(
        obj,
        strict=typestrict,
        by_alias=True
    )


def serialize(obj: Structure | dict[str, Any]) -> dict[str, Any]:
    """Convert a model or mapping into a document suitable for PyMongo.
    
    Pydantic models are dumped in Python mode so values such as datetimes and other BSON-compatible Python objects are not JSON-encoded. Mappings are returned unchanged."""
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
    """A lightweight wrapper around an asynchronous PyMongo database.
    
    Create it from an existing ``AsyncMongoClient`` or from a MongoDB URI. Use ``create_collection`` to obtain a model-aware collection wrapper and ``transaction`` to run operations inside a transaction."""


    def __init__(self,
                 mongoclient: AsyncMongoClient | None = None,
                 uri: str | None = None,
                 *,
                 database: AsyncDatabase | str):
        """Initialize the wrapper and select the database to use.
        
        Args:
            mongoclient: Existing asynchronous client to reuse.
            uri: MongoDB connection URI. When provided, a new client is created.
            database: Database name or an existing ``AsyncDatabase`` instance.
        
        Raises:
            ValueError: If neither ``mongoclient`` nor ``uri`` is provided.
        
        When both ``uri`` and ``mongoclient`` are provided, ``uri`` takes precedence."""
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
        """Create a typed wrapper for a MongoDB collection.
        
        Args:
            model: ``Structure`` subclass used to validate returned documents.
            name: Name of the MongoDB collection.
        
        Returns:
            A ``StructuredCollection`` bound to this database and model."""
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
        """Start a session and transaction, yielding the session to the caller.
        
        Pass the yielded session explicitly as ``session=`` to every collection operation that should participate in the transaction. Operations are not automatically bound to the session. PyMongo commits on normal context exit and aborts when an exception escapes the context.
        
        Args:
            read_concern: Optional transaction read concern.
            write_concern: Optional transaction write concern.
            read_preference: Optional transaction read preference.
            max_commit_time_ms: Optional commit time limit in milliseconds.
        
        Yields:
            The ``AsyncClientSession`` associated with the transaction."""

        async with self.mongoclient.start_session() as session:
            async with await session.start_transaction(
                read_concern=read_concern,
                write_concern=write_concern,
                read_preference=read_preference,
                max_commit_time_ms=max_commit_time_ms,
            ):
                yield session



class StructuredCollection(Generic[StructureT]):
    """A model-aware wrapper around a PyMongo ``AsyncCollection``.
    
    Documents read by this wrapper are validated against ``model`` and model instances passed to insert operations are serialized before being sent to MongoDB. The native collection is available through ``col``. A few native collection methods, including ``bulk_write``, ``distinct`` and ``drop``, are exposed directly and retain their PyMongo behavior."""


    def __init__(self,
                 model: Type[StructureT],
                 collection: AsyncCollection,
                 *,
                 primary_key: str | None = None) -> None:
        """Bind a Pydantic model to an asynchronous MongoDB collection.
        
        Args:
            model: ``Structure`` subclass representing documents in the collection.
            collection: Native PyMongo asynchronous collection.
            primary_key: Field used by ``get``; defaults to MongoDB's ``_id``."""
        self.model = model
        self.col = collection
        self.typestrict: bool = False
        self.primary_key = primary_key

        self.bulk_write = self.col.bulk_write
        self.drop = self.col.drop
        self.options = self.col.options
        self.distinct = self.col.distinct
        self.update_search_index = self.col.update_search_index

        self.count = self.count_documents


    @property
    def collection(self) -> AsyncCollection:
        """Same as .col attribute (pymongo collection instance)"""
        return self.col


    def _deseri(self, obj: Any) -> StructureT | None:
        """Validate a raw document with the collection's model.
        
        ``None`` is returned unchanged, which lets find-and-modify methods preserve the driver's not-found result."""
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
             result_model: None = None,
             **kwargs: Any) -> FindCursor[StructureT]:
        ...


    @overload
    def find(self,
             filter: dict[str, Any],
             projection: dict[str, Any] | list[str] | None = None,
             *,
             limit: int = 0,
             skip: int = 0,
             result_model: Type[ModelT],
             **kwargs: Any) -> FindCursor[ModelT]:
        ...


    def find(self,
             filter: dict[str, Any],
             projection: dict[str, Any] | list[str] | None = None,
             *,
             limit: int = 0,
             skip: int = 0,
             result_model: Type[ModelT] | None = None,
             **kwargs: Any) -> FindCursor[Any]:
        """Build a lazy query cursor for documents matching ``filter``.
        
        The native PyMongo cursor is created when the returned cursor is first consumed. Query options are forwarded to ``AsyncCollection.find``.
        
        Args:
            filter: MongoDB filter document.
            projection: Optional inclusion or exclusion projection.
            limit: Maximum number of documents to return; ``0`` means no limit.
            skip: Number of matching documents to skip.
            result_model: Optional model used to validate the results. Defaults to the collection model.
            **kwargs: Additional options accepted by PyMongo's ``find``.
        
        Returns:
            A lazy ``FindCursor`` that deserializes results using the selected model."""
        model: Type[Any] = self.model if result_model is None else result_model
        return FindCursor(
            self,
            model,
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
        """Find and validate the first document matching ``filter``.
        
        Args:
            filter: MongoDB filter document.
            **kwargs: Additional options accepted by PyMongo's ``find_one``.
        
        Returns:
            A model instance, or ``None`` when no document matches."""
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
        """Find a document by the configured primary key.
        
        Uses ``primary_key`` when one was configured, otherwise ``_id``.
        
        Args:
            id: Value to match against the primary-key field.
            **kwargs: Additional options forwarded to ``find_one``.
        
        Returns:
            A model instance, or ``None`` when no document matches."""
        key = self.primary_key or "_id"
        obj = await self.find_one({key: id}, **kwargs)
        return obj


    async def count_documents(self,
                              filter: dict[str, Any],
                              **kwargs) -> int:
        """Return the number of documents matching ``filter``.
        
        Args:
            filter: MongoDB filter document.
            **kwargs: Additional options accepted by PyMongo's ``count_documents``.
        
        Returns:
            The exact count reported by MongoDB."""
        n = await self.col.count_documents(filter, **kwargs)
        return n


    async def insert_many(self,
                          objs: list[StructureT | dict[str, Any]],
                          **kwargs) -> InsertManyResult:
        """Serialize and insert multiple model instances or document mappings.
        
        Args:
            objs: Documents to insert.
            **kwargs: Additional options accepted by PyMongo's ``insert_many``.
        
        Returns:
            PyMongo's ``InsertManyResult``."""
        serialized = [serialize(obj) for obj in objs]
        result = await self.col.insert_many(serialized, **kwargs)
        return result


    async def insert_one(self,
                         obj: StructureT,
                         **kwargs) -> InsertOneResult:
        """Serialize and insert one model instance.
        
        Args:
            obj: Model instance to insert.
            **kwargs: Additional options accepted by PyMongo's ``insert_one``.
        
        Returns:
            PyMongo's ``InsertOneResult``."""
        serialized = serialize(obj)
        result = await self.col.insert_one(serialized, **kwargs)
        return result


    async def insert(self, *objs: StructureT | dict[str, Any]) -> InsertManyResult:
        return await self.insert_many(list(objs))


    async def update_one(self,
                         filters: dict[str, Any],
                         update: dict[str, Any],
                         *,
                         upsert: bool = False,
                         **kwargs) -> UpdateResult:
        """Update the first document matching ``filters``.
        
        The filter and update document use MongoDB's native query and update syntax.
        
        Args:
            filters: MongoDB filter document.
            update: MongoDB update document or update pipeline.
            upsert: Insert a new document when no document matches.
            **kwargs: Additional options accepted by PyMongo's ``update_one``.
        
        Returns:
            PyMongo's ``UpdateResult``."""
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
        """Update all documents matching ``filters``.
        
        The filter and update document use MongoDB's native query and update syntax.
        
        Args:
            filters: MongoDB filter document.
            update: MongoDB update document or update pipeline.
            upsert: Insert a new document when no document matches.
            **kwargs: Additional options accepted by PyMongo's ``update_many``.
        
        Returns:
            PyMongo's ``UpdateResult``."""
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
        """Replace the first document matching ``filters`` with ``replacement``.
        
        Unlike update operations, ``replacement`` describes the complete new document rather than update operators.
        
        Args:
            filters: MongoDB filter document.
            replacement: Replacement document.
            upsert: Insert the replacement when no document matches.
            **kwargs: Additional options accepted by PyMongo's ``replace_one``.
        
        Returns:
            PyMongo's ``UpdateResult``."""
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
        """Atomically update the first matching document and return the selected version.
        
        The returned raw document is validated against the collection model. Use PyMongo's ``return_document`` option in ``kwargs`` to choose whether the before or after image is returned.
        
        Args:
            filter: MongoDB filter document.
            update: MongoDB update document or update pipeline.
            **kwargs: Options accepted by PyMongo's ``find_one_and_update``.
        
        Returns:
            The returned model instance, or ``None`` if no document matched."""
        doc = await self.col.find_one_and_update(
            filter, update, **kwargs
        )
        return self._deseri(doc)


    async def find_one_and_delete(self,
                                  filter: dict[str, Any],
                                  **kwargs):
        """Atomically delete and return the first document matching ``filter``.
        
        Args:
            filter: MongoDB filter document.
            **kwargs: Options accepted by PyMongo's ``find_one_and_delete``.
        
        Returns:
            The deleted model instance, or ``None`` if no document matched."""
        doc = await self.col.find_one_and_delete(
            filter, **kwargs
        )
        return self._deseri(doc)


    async def find_one_and_replace(self,
                                   filter: dict[str, Any],
                                   replacement: dict[str, Any],
                                   **kwargs):
        """Atomically replace the first matching document and return the selected version.
        
        The returned raw document is validated against the collection model. Use PyMongo's ``return_document`` option in ``kwargs`` to choose the before or after image.
        
        Args:
            filter: MongoDB filter document.
            replacement: Complete replacement document.
            **kwargs: Options accepted by PyMongo's ``find_one_and_replace``.
        
        Returns:
            The returned model instance, or ``None`` if no document matched."""
        doc = await self.col.find_one_and_replace(
            filter, replacement, **kwargs
        )
        return self._deseri(doc)


    async def delete_one(self,
                         filters: dict[str, Any],
                         **kwargs) -> DeleteResult:
        """Delete the first document matching ``filters``.
        
        Args:
            filters: MongoDB filter document.
            **kwargs: Additional options accepted by PyMongo's ``delete_one``.
        
        Returns:
            PyMongo's ``DeleteResult``."""
        result = await self.col.delete_one(
            filters,
            **kwargs
        )
        return result


    async def delete_many(self,
                          filters: dict[str, Any],
                          **kwargs) -> DeleteResult:
        """Delete all documents matching ``filters``.
        
        Args:
            filters: MongoDB filter document.
            **kwargs: Additional options accepted by PyMongo's ``delete_many``.
        
        Returns:
            PyMongo's ``DeleteResult``."""
        result = await self.col.delete_many(
            filters,
            **kwargs
        )
        return result


    def aggregate(self,
                  pipeline: list[dict[str, Any]],
                  resultmodel: Type[AggreStructureT] | None = None,
                  **kwargs) -> AggregationCursor[AggreStructureT]:
        """Build a lazy aggregation cursor for the supplied pipeline.
        
        The pipeline stages are passed through to MongoDB unchanged. When ``resultmodel`` is provided, each result is validated against that model; otherwise aggregation results are returned as raw dictionaries.
        
        Args:
            pipeline: MongoDB aggregation pipeline.
            resultmodel: Optional model describing the aggregation result shape.
            **kwargs: Additional options accepted by PyMongo's ``aggregate``.
        
        Returns:
            A lazy ``AggregationCursor``."""
        return AggregationCursor(
            self,
            pipeline,
            resultmodel,
            typestrict=self.typestrict,
            params=kwargs
        )



class BaseCursor(Generic[CursorDataT, CursorT]):
    """Shared asynchronous cursor wrapper used by find and aggregation queries.
    
    It creates the underlying PyMongo cursor lazily, supports asynchronous iteration and list retrieval, and optionally validates each returned document against a Pydantic model."""


    def __init__(self,
                 collection: StructuredCollection,
                 model: Type[Structure] | None,
                 typestrict: bool = False,
                 params: dict[str, Any] | None = None) -> None:
        """Initialize cursor state without creating the underlying PyMongo cursor.
        
        Args:
            collection: Structured collection that owns the query.
            model: Model used to validate results, or ``None`` for raw documents.
            typestrict: Whether model validation should use strict mode.
            params: Options to forward when the native cursor is constructed."""
        self.collection = collection
        self.cursor: CursorT | None = None
        self.model = model
        self.typestrict = typestrict
        self.params = dict(params or {})
        self._cursor_lock = asyncio.Lock()


    def __aiter__(self) -> Self:
        """Return this cursor as its own asynchronous iterator."""
        return self


    async def __anext__(self) -> CursorDataT:
        """Fetch the next document and deserialize it when a model is configured.
        
        Raises:
            StopAsyncIteration: When the underlying cursor is exhausted."""
        cursor = await self._ensure_cursor()
        doc = await cursor.__anext__()

        if self.model:
            return cast(
                CursorDataT,
                deserialize(doc, self.model, self.typestrict)
            )
        return doc


    async def __aenter__(self) -> Self:
        """Enter an asynchronous context manager and return this cursor."""
        return self


    async def __aexit__(self,
                        exc_type: Any,
                        exc_value: Any,
                        traceback: Any) -> None:
        """Close the cursor when leaving an asynchronous context manager."""
        await self.close()


    async def _build_cursor(self) -> None:
        """Construct the native PyMongo cursor. Subclasses must implement this method."""
        raise NotImplementedError(
            "This Cursor class needs a _build_cursor method"
        )


    async def _ensure_cursor(self) -> AsyncCursor | AsyncCommandCursor:
        """Create the native cursor on first use and return the cached cursor.
        
        A lock prevents concurrent callers from constructing multiple native cursors for the same wrapper."""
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
        """Return up to ``length`` remaining documents as a list.
        
        If ``length`` is ``None``, consume all remaining documents. The cursor's position advances as documents are read.
        
        Args:
            length: Maximum number of documents to retrieve, or ``None`` for all.
        
        Returns:
            Documents deserialized when a result model is configured."""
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
        """Consume and return all documents remaining in this cursor."""
        return await self.to_list()


    async def first(self) -> CursorDataT | None:
        """Return the next document, or ``None`` if the cursor is exhausted.
        
        This consumes one document and advances the cursor."""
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
        """Close the underlying PyMongo cursor if it has been created.
        
        Calling this before the first query operation is safe and does nothing."""
        if self.cursor is not None:
            await self.cursor.close()



class FindCursor(BaseCursor[StructureT, AsyncCursor], Generic[StructureT]):
    """Lazy cursor returned by ``StructuredCollection.find``.
    
    Query modifiers configure the pending find operation and are applied when the native cursor is built. Results are validated using the collection's model."""


    def __init__(self,
                 collection: StructuredCollection,
                 model: Type[StructureT],
                 filter: dict[str, Any],
                 *,
                 projection: dict[str, Any] | list[str] | None = None,
                 limit: int = 0,
                 skip: int = 0,
                 typestrict: bool = False,
                 params: dict[str, Any] | None = None) -> None:
        """Store the find query and its options without contacting MongoDB.
        
        Args:
            collection: Structured collection to query.
            filter: MongoDB filter document.
            projection: Optional inclusion or exclusion projection.
            limit: Maximum number of matching documents; ``0`` means unlimited.
            skip: Number of matching documents to skip.
            typestrict: Whether returned documents are strictly validated.
            params: Additional options forwarded to the native ``find`` call."""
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
        """Create the native find cursor and apply the configured query modifiers."""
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
        """Add a JavaScript ``$where`` predicate to the query.
        
        Args:
            code: JavaScript source or BSON Code object used by MongoDB.
        
        Returns:
            This cursor, allowing the query to be chained."""
        if self.cursor is not None:
            self.cursor.where(code)

        self.where_code = code
        return self


    def limit(self, n: int) -> Self:
        """Set the maximum number of documents returned by this query.
        
        A value of ``0`` removes the limit, following PyMongo semantics.
        
        Args:
            n: Maximum number of documents to return.
        
        Returns:
            This cursor."""
        if self.cursor is not None:
            self.cursor.limit(n)

        self.doc_limit = n
        return self


    def skip(self, n: int) -> Self:
        """Set the number of matching documents to skip before returning results.
        
        Args:
            n: Number of documents to skip.
        
        Returns:
            This cursor."""
        if self.cursor is not None:
            self.cursor.skip(n)

        self.skip_offset = n
        return self


    def project(self,
                projection: dict[str, Any] | list[str]) -> Self:
        """Set the fields included in or excluded from the query results.
        
        Configure the projection before the native cursor is created; changing it after the query has started cannot alter the server-side projection.
        
        Args:
            projection: MongoDB projection document or list of included field names.
        
        Returns:
            This cursor."""
        self.projection = projection
        self.cursor = None # Reset cursor to rebuild with new projection
        return self


    def sort(self,
             key: Any,
             direction: int | str | None = None) -> Self:
        """Sort query results by one field or by an ordered list of fields.
        
        Args:
            key: Field name or PyMongo sort specification.
            direction: Optional direction for a single field, such as ``1`` or ``-1``.
        
        Returns:
            This cursor."""
        if self.cursor is not None:
            cursor = cast(AsyncCursor, self.cursor)
            if direction is None:
                cursor.sort(key)
            else:
                cursor.sort(key, direction)

        self.sort_data = (key, direction)
        return self


    def batch_size(self, size: int) -> Self:
        """Set the number of documents requested in each cursor batch.
        
        This controls network fetching batches, not the total number of results.
        
        Args:
            size: Requested batch size.
        
        Returns:
            This cursor."""
        if self.cursor is not None:
            self.cursor.batch_size(size)

        self.batch_s = size
        return self


    def hint(self, index: IndexHint | None) -> Self:
        """Tell MongoDB which index to use for this query.
        
        Args:
            index: Index name or key specification; ``None`` clears the hint.
        
        Returns:
            This cursor."""
        if self.cursor is not None:
            self.cursor.hint(index)

        self.hint_data = index
        return self


    def collation(self, collation: CollationSpec) -> Self:
        """Set the collation used for string comparisons in this query.
        
        Args:
            collation: A PyMongo ``Collation``, collation document, or ``None``.
        
        Returns:
            This cursor."""
        if self.cursor is not None:
            self.cursor.collation(collation)

        self.collation_data = collation
        return self


    def max_time_ms(self, max_time_ms: int | None) -> Self:
        """Set the maximum server-side execution time for this query in milliseconds.
        
        Args:
            max_time_ms: Time limit in milliseconds, or ``None`` to clear it.
        
        Returns:
            This cursor."""
        if self.cursor is not None:
            self.cursor.max_time_ms(max_time_ms)

        self.max_time_ms_value = max_time_ms
        return self



class AggregationCursor(BaseCursor[AggreStructureT | RawData, AsyncCommandCursor]):
    """Lazy cursor for aggregation pipeline results.
    
    The aggregation command is issued on first consumption. When a result model is supplied, each pipeline result is validated against that model; otherwise raw BSON-decoded dictionaries are returned."""


    def __init__(self,
                 collection: StructuredCollection,
                 pipeline: list[dict[str, Any]],
                 model: Type[AggreStructureT] | None,
                 typestrict: bool = False,
                 params: dict[str, Any] | None = None) -> None:
        """Store the aggregation pipeline and optional result model.
        
        Args:
            collection: Structured collection on which to run the aggregation.
            pipeline: MongoDB aggregation pipeline.
            model: Model used to validate each aggregation result, or ``None``.
            typestrict: Whether model validation should use strict mode.
            params: Additional options forwarded to PyMongo's ``aggregate``."""
        super().__init__(
            collection=collection,
            model=model,
            typestrict=typestrict,
            params=params
        )

        self.pipeline = pipeline


    async def _build_cursor(self) -> None:
        """Execute the aggregation command and cache its native command cursor."""
        self.cursor = await self.collection.col.aggregate(
            self.pipeline,
            **self.params
        )
