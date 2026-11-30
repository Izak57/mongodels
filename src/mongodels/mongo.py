from typing import Generic, Any, Type, Self, cast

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


type RawData = dict[str, Any]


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
             **kwargs) -> DBCursor[StructureT]:
        cursor = self.col.find(
            filter=filter,
            **kwargs
        )

        return DBCursor(cursor,
                        model=self.model,
                        typestrict=self.typestrict)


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
            kwargs
        )
        return result


    async def aggregate(self,
                        pipeline: list[dict[str, Any]],
                        resultmodel: Type[AggreStructureT] | None = None,
                        **kwargs) -> AggregationCursor[AggreStructureT]:
        cursor = await self.col.aggregate(pipeline, **kwargs)
        return AggregationCursor[AggreStructureT](cursor, resultmodel, True)



class BaseCursor(Generic[CursorDataT]):

    def __init__(self,
                 cursor: AsyncCursor | AsyncCommandCursor,
                 model: Type[Structure] | None,
                 typestrict: bool = True) -> None:
        self.cursor = cursor
        self.model = model
        self.typestrict = typestrict


    def __aiter__(self) -> Self:
        return self


    async def __anext__(self) -> CursorDataT:
        doc = await self.cursor.__anext__()
        if self.model:
            return cast(
                CursorDataT,
                deserialize(doc, self.model, self.typestrict)
            )
        return doc


    async def __aenter___(self) -> Self:
        return self


    async def __aexit__(self) -> None:
        await self.close()


    async def to_list(
        self,
        length: int | None = None
    ) -> list[CursorDataT]:
        docs = await self.cursor.to_list(length=length)

        if self.model:
            return [
                cast(
                    CursorDataT,
                    deserialize(doc, self.model, self.typestrict)
                ) for doc in docs
            ]
        else:
            return docs


    async def all(self) -> list[CursorDataT]:
        return await self.to_list()


    async def first(self) -> CursorDataT | None:
        doc = await self.cursor.next()
        if doc is None:
            return

        if self.model:
            return cast(
                CursorDataT,
                deserialize(doc, self.model, self.typestrict)
            )
        return doc


    async def close(self) -> None:
        await self.cursor.close()



class DBCursor(BaseCursor[StructureT], Generic[StructureT]):

    def __init__(self,
                 cursor: AsyncCursor,
                 model: Type[StructureT],
                 typestrict: bool = True) -> None:
        super().__init__(
            cursor=cursor,
            model=model,
            typestrict=typestrict
        )


    def where(self, code: str | BsonCode) -> Self:
        self.cursor = self.cursor.where(code)
        return self


    def limit(self, n: int) -> Self:
        self.cursor = self.cursor.limit(n)
        return self


    def skip(self, n: int) -> Self:
        self.cursor = self.cursor.skip(n)
        return self


    def project(self, projection: dict[str, Any]) -> Self:
        self.cursor._projection = projection
        return self


    def sort(self, key, direction = None) -> Self:
        self.cursor = self.cursor.sort(key, direction)
        return self


    def batch_size(self, size: int) -> Self:
        self.cursor = self.cursor.batch_size(size)
        return self



class AggregationCursor(BaseCursor[AggreStructureT | RawData]):

    def __init__(self,
                 cursor: AsyncCommandCursor,
                 model: Type[AggreStructureT] | None,
                 typestrict: bool = True) -> None:
        super().__init__(
            cursor=cursor,
            model=model,
            typestrict=typestrict
        )
