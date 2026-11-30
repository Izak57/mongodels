from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock

from pymongo.errors import InvalidOperation

from mongodels.core import Structure
from mongodels.mongo import (
    MultipleResultsFound,
    NoResultFound,
    StructuredCollection,
)


class User(Structure):
    name: str


class FindCursorTests(IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.native_cursor = MagicMock()
        self.native_cursor.to_list = AsyncMock(return_value=[])
        self.native_cursor.next = AsyncMock(side_effect=StopAsyncIteration)
        self.native_cursor.rewind = AsyncMock(return_value=self.native_cursor)

        for method in (
            "where",
            "sort",
            "batch_size",
            "hint",
            "collation",
            "max_time_ms",
            "comment",
            "limit",
            "skip",
        ):
            getattr(self.native_cursor, method).return_value = self.native_cursor

        self.native_collection = MagicMock()
        self.native_collection.find.return_value = self.native_cursor
        self.collection = StructuredCollection(User, self.native_collection)


    async def test_query_options_are_applied_lazily(self):
        sort = [("created_at", -1), ("name", 1)]
        collation = {"locale": "en", "strength": 2}

        query = (
            self.collection.find(
                {"active": True},
                projection={"name": 1},
                limit=20,
                skip=5,
            )
            .sort(sort)
            .hint("active_1")
            .collation(collation)
            .max_time_ms(1500)
            .comment("user-search")
        )

        self.assertIsNone(query.cursor)
        result = await query.all()

        self.assertEqual(result, [])
        self.native_collection.find.assert_called_once_with(
            filter={"active": True},
            projection={"name": 1},
            limit=20,
            skip=5,
        )
        self.native_cursor.sort.assert_called_once_with(sort)
        self.native_cursor.hint.assert_called_once_with("active_1")
        self.native_cursor.collation.assert_called_once_with(collation)
        self.native_cursor.max_time_ms.assert_called_once_with(1500)
        self.native_cursor.comment.assert_called_once_with("user-search")


    async def test_sort_accepts_multiple_fields(self):
        sort = [("created_at", -1), ("name", 1)]
        query = self.collection.find({}).sort(sort)

        await query.all()

        self.native_cursor.sort.assert_called_once_with(sort)


    async def test_rewind_is_a_noop_before_cursor_is_built(self):
        query = self.collection.find({})

        returned = await query.rewind()

        self.assertIs(returned, query)
        self.assertIsNone(query.cursor)
        self.native_collection.find.assert_not_called()


    async def test_rewind_rewinds_a_built_cursor(self):
        query = self.collection.find({})
        await query.all()

        returned = await query.rewind()

        self.assertIs(returned, query)
        self.native_cursor.rewind.assert_awaited_once()


    async def test_one_returns_the_single_document(self):
        self.native_cursor.to_list = AsyncMock(
            return_value=[{"name": "Ada"}]
        )

        result = await self.collection.find({}).one()

        self.assertEqual(result, User(name="Ada"))
        self.native_cursor.to_list.assert_awaited_once_with(length=2)


    async def test_one_raises_when_no_document_is_found(self):
        self.native_cursor.to_list = AsyncMock(return_value=[])

        with self.assertRaises(NoResultFound):
            await self.collection.find({}).one()


    async def test_one_raises_when_multiple_documents_are_found(self):
        self.native_cursor.to_list = AsyncMock(
            return_value=[{"name": "Ada"}, {"name": "Grace"}]
        )

        with self.assertRaises(MultipleResultsFound):
            await self.collection.find({}).one()


    async def test_one_or_none_returns_none_when_empty(self):
        self.native_cursor.to_list = AsyncMock(return_value=[])

        result = await self.collection.find({}).one_or_none()

        self.assertIsNone(result)


    async def test_one_or_none_raises_when_multiple_documents_are_found(self):
        self.native_cursor.to_list = AsyncMock(
            return_value=[{"name": "Ada"}, {"name": "Grace"}]
        )

        with self.assertRaises(MultipleResultsFound):
            await self.collection.find({}).one_or_none()


    async def test_exists_returns_true_when_a_document_is_found(self):
        self.native_cursor.next = AsyncMock(return_value={"name": "Ada"})

        result = await self.collection.find({}).exists()

        self.assertTrue(result)


    async def test_exists_returns_false_when_cursor_is_exhausted(self):
        self.native_cursor.next = AsyncMock(side_effect=StopAsyncIteration)

        result = await self.collection.find({}).exists()

        self.assertFalse(result)


    async def test_projection_cannot_change_after_cursor_creation(self):
        query = self.collection.find({})
        await query.all()

        with self.assertRaises(InvalidOperation):
            query.project({"name": 1})


    async def test_hint_none_can_clear_an_initial_hint(self):
        query = self.collection.find({}, hint="initial_hint").hint(None)

        await query.all()

        self.native_cursor.hint.assert_called_once_with(None)


    async def test_native_options_can_be_changed_after_cursor_creation(self):
        query = self.collection.find({})
        await query._ensure_cursor()

        query.hint("name_1")
        query.max_time_ms(500)
        query.comment("updated")

        self.native_cursor.hint.assert_called_once_with("name_1")
        self.native_cursor.max_time_ms.assert_called_once_with(500)
        self.native_cursor.comment.assert_called_once_with("updated")
