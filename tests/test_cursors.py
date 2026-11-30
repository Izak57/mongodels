from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock

from mongodels.core import Structure
from mongodels.mongo import StructuredCollection


class Document(Structure):
    value: int


class CursorBuilderTests(IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.collection = MagicMock()
        self.collection.find.return_value = self._make_cursor()
        self.collection.aggregate = AsyncMock(return_value=self._make_cursor())
        self.structured = StructuredCollection(Document, self.collection)


    @staticmethod
    def _make_cursor() -> MagicMock:
        cursor = MagicMock()
        cursor.to_list = AsyncMock(return_value=[])
        cursor.next = AsyncMock(return_value=None)
        cursor.close = AsyncMock()
        cursor.where.return_value = cursor
        cursor.sort.return_value = cursor
        cursor.batch_size.return_value = cursor
        return cursor


    async def test_find_builds_cursor_only_on_first_terminal_operation(self):
        request = (
            self.structured.find(
                {"value": {"$gt": 1}},
                projection={"value": 1},
                limit=5,
                skip=2,
                comment="find-test",
            )
            .where("this.value > 1")
            .sort("value", -1)
            .batch_size(20)
        )

        self.assertIsNone(request.cursor)
        result = await request.all()

        self.assertEqual(result, [])
        self.collection.find.assert_called_once_with(
            filter={"value": {"$gt": 1}},
            projection={"value": 1},
            limit=5,
            skip=2,
            comment="find-test",
        )
        built_cursor = self.collection.find.return_value
        built_cursor.where.assert_called_once_with("this.value > 1")
        built_cursor.sort.assert_called_once_with("value", -1)
        built_cursor.batch_size.assert_called_once_with(20)


    async def test_aggregate_is_awaited_lazily_and_receives_options(self):
        pipeline = [{"$match": {"value": {"$gt": 1}}}]
        request = self.structured.aggregate(
            pipeline,
            allowDiskUse=True,
            comment="aggregate-test",
        )

        self.assertIsNone(request.cursor)
        result = await request.all()

        self.assertEqual(result, [])
        self.collection.aggregate.assert_awaited_once_with(
            pipeline,
            allowDiskUse=True,
            comment="aggregate-test",
        )


    async def test_aggregate_cursor_is_built_only_once(self):
        request = self.structured.aggregate([{"$match": {}}])

        await request.all()
        await request.all()

        self.collection.aggregate.assert_awaited_once()


    async def test_delete_many_forwards_keyword_options(self):
        self.collection.delete_many = AsyncMock(return_value=MagicMock())

        await self.structured.delete_many(
            {"value": 1},
            comment="delete-test",
        )

        self.collection.delete_many.assert_awaited_once_with(
            {"value": 1},
            comment="delete-test",
        )
