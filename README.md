![Mongodels banner](banner.png)

<h1 align="center">Mongodels</h1>

<p align="center">Make your MongoDB structured.</p>

<p align="center">
  An asynchronous, typed MongoDB layer built on PyMongo Async and Pydantic.
</p>

---

Mongodels keeps the flexibility of MongoDB while giving your application a consistent Python model for its documents.

It is a lightweight wrapper around **PyMongo's asynchronous API**. Define document models with Pydantic, bind them to collections, and let Mongodels validate documents returned by MongoDB. Filters, update operators, and aggregation stages remain native MongoDB syntax, so you can keep using the database features you already know.

## Features

- **Pydantic models** — describe documents with regular Python type annotations and validation.
- **Asynchronous by design** — built on PyMongo's `AsyncMongoClient`.
- **Typed collections** — bind one `Structure` model to a collection.
- **Validated reads** — documents returned by queries are converted into model instances.
- **Native MongoDB queries** — use ordinary filters, projections, update documents, and aggregation pipelines.
- **Async cursors** — iterate over results, retrieve lists, sort, skip, and limit.
- **Transactions** — use PyMongo sessions through an async context manager.
- **Driver escape hatch** — access the underlying PyMongo collection whenever you need functionality not wrapped by Mongodels.

## Requirements

| Dependency | Supported version |
| --- | --- |
| Python | `>=3.14` |
| PyMongo | `>=4.20.2,<5.0.0` |
| Pydantic | `>=2.14.4,<3.0.0` |

A MongoDB deployment must be available to connect to. Transaction support also depends on the capabilities of that deployment.

## Installation

Install the current repository version directly:

```bash
python -m pip install "git+https://github.com/Izak57/mongodels.git"
```

Or clone the project and install it locally:

```bash
git clone https://github.com/Izak57/mongodels.git
cd mongodels
python -m pip install .
```

## Quick start

### 1. Define a model

Create a class that inherits from `Structure`. It is a Pydantic `BaseModel`, so normal Pydantic field types, defaults, constraints, validators, and model methods are available.

```python
from mongodels import Structure


class User(Structure):
    username: str
    email: str
    age: int | None = None
```

### 2. Connect to MongoDB and bind a collection

`StructuredDatabase` accepts either a MongoDB URI or an existing asynchronous PyMongo client. The database can be selected by name or passed as an existing PyMongo database object.

```python
from mongodels import StructuredDatabase

db = StructuredDatabase(
    uri="mongodb://localhost:27017",
    database="my_application",
)

users = db.create_collection(User, "users")
```

### 3. Insert and retrieve documents

```python
user = User(
    username="ada",
    email="ada@example.com",
    age=36,
)

insert_result = await users.insert_one(user)

# get() looks up MongoDB's _id field by default.
saved_user = await users.get(insert_result.inserted_id)

print(saved_user)
```

Mongodels serializes Pydantic models before insertion. When a document is read, it validates the returned data against the collection's model.

Here is a complete runnable example:

```python
import asyncio

from mongodels import Structure, StructuredDatabase


class User(Structure):
    username: str
    email: str
    age: int | None = None


async def main() -> None:
    db = StructuredDatabase(
        uri="mongodb://localhost:27017",
        database="my_application",
    )

    try:
        users = db.create_collection(User, "users")

        result = await users.insert_one(
            User(
                username="ada",
                email="ada@example.com",
                age=36,
            )
        )

        user = await users.get(result.inserted_id)
        print(user)
    finally:
        await db.mongoclient.close()


if __name__ == "__main__":
    asyncio.run(main())
```

## Working with collections

A `StructuredCollection[Model]` is the main interface you use in your application. It wraps a PyMongo asynchronous collection and associates it with a Pydantic model.

### Finding documents

`find_one()` returns one validated model instance, or `None` if no document matches.

```python
user = await users.find_one({"username": "ada"})

if user is not None:
    print(user.email)
```

`get()` is a convenience method for looking up a document by its primary key. By default, it queries MongoDB's `_id` field.

```python
user = await users.get(document_id)
```

For multiple documents, `find()` returns a lazy asynchronous cursor:

```python
cursor = users.find(
    {"age": {"$gte": 18}},
    limit=20,
).sort("age", -1)

async for user in cursor:
    print(user.username, user.age)
```

The filter and projection use the same syntax as PyMongo. Additional keyword arguments are forwarded to the underlying `find()` call.

### Inserting documents

```python
# Insert one Pydantic model.
result = await users.insert_one(
    User(username="grace", email="grace@example.com", age=40)
)

# Insert several models or raw document dictionaries.
result = await users.insert_many([
    User(username="linus", email="linus@example.com"),
    {"username": "margaret", "email": "margaret@example.com"},
])

# insert() is a convenient variadic alias for insert_many().
result = await users.insert(
    User(username="katherine", email="katherine@example.com"),
    User(username="alan", email="alan@example.com"),
)
```

Raw dictionaries passed to insertion methods are sent to PyMongo as documents; they are not validated against the collection model before insertion.

### Updating and deleting

Update documents use native MongoDB operators:

```python
await users.update_one(
    {"username": "ada"},
    {"$set": {"age": 37}},
)

await users.update_many(
    {"age": {"$lt": 18}},
    {"$set": {"category": "minor"}},
)

await users.delete_one({"username": "grace"})
await users.delete_many({"age": None})
```

Mongodels also exposes `replace_one()`, `find_one_and_update()`, `find_one_and_delete()`, and `find_one_and_replace()`. The find-and-modify methods deserialize a returned document into the collection model, or return `None` when no document is returned.

The write methods return the corresponding PyMongo result objects, such as `InsertOneResult`, `UpdateResult`, and `DeleteResult`.

### Counting documents

```python
total_users = await users.count_documents({})
adults = await users.count({"age": {"$gte": 18}})
```

`count` is an alias for `count_documents`.

## Cursors

Both find and aggregation queries return Mongodels cursor wrappers. Cursors are lazy: the underlying PyMongo cursor is created when results are first consumed.

The common cursor methods are:

| Method | Description |
| --- | --- |
| `to_list(length=None)` | Retrieve up to `length` remaining results. With `None`, retrieve all remaining results. |
| `all()` | Retrieve all remaining results as a list. |
| `first()` | Retrieve the next result, or `None` if exhausted. |
| `close()` | Close the underlying cursor if it has been created. |

Cursors support asynchronous iteration and can be used as asynchronous context managers:

```python
async with users.find({"age": {"$gte": 18}}) as cursor:
    async for user in cursor:
        print(user.username)
```

### Find cursor modifiers

The cursor returned by `find()` supports chainable modifiers:

| Method | Description |
| --- | --- |
| `sort(key, direction=None)` | Sort by a field or a PyMongo sort specification. |
| `limit(n)` | Set the maximum number of returned documents. |
| `skip(n)` | Skip the specified number of matching documents. |
| `project(projection)` | Set the result projection. |
| `batch_size(size)` | Set the requested network batch size. |
| `hint(index)` | Specify the index to use. |
| `collation(collation)` | Set the query collation. |
| `max_time_ms(ms)` | Set the server-side query time limit. |
| `where(code)` | Add a MongoDB JavaScript `$where` predicate. |

Configure projections before consuming the cursor, because the server-side query has already started once the underlying cursor is created.

## Aggregation

Mongodels accepts regular MongoDB aggregation pipelines. Without a result model, aggregation results are returned as raw dictionaries. Pass `resultmodel` to validate each result as a Pydantic model.

```python
from pydantic import Field
from mongodels import Structure


class AgeGroup(Structure):
    age: int | None = Field(alias="_id")
    users: int


pipeline = [
    {
        "$group": {
            "_id": "$age",
            "users": {"$sum": 1},
        }
    },
    {"$sort": {"_id": 1}},
]

groups = await users.aggregate(
    pipeline,
    resultmodel=AgeGroup,
).to_list()

for group in groups:
    print(group.age, group.users)
```

The pipeline is passed to MongoDB unchanged. Extra keyword arguments are forwarded to PyMongo's `aggregate()` method.

## Transactions

Use `StructuredDatabase.transaction()` to start a session and transaction. Pass the yielded session explicitly to every operation that should take part in the transaction.

```python
async with db.transaction() as session:
    await users.insert_one(
        User(
            username="transactional-user",
            email="user@example.com",
        ),
        session=session,
    )

    await users.update_one(
        {"username": "ada"},
        {"$set": {"age": 38}},
        session=session,
    )
```

The transaction is committed when the context exits normally. If an exception escapes the context, PyMongo aborts the transaction. Mongodels does not automatically attach the session to collection operations.

Optional transaction settings such as read concern, write concern, read preference, and maximum commit time can be passed to `transaction()`.

## FastAPI API serialization (optional)

Mongodels can apply a dedicated API representation to Structure instances,
including when they are nested inside dictionaries or lists. This is separate
from the model's normal Pydantic serialization used by MongoDB.

Override apiserialize() on a structure to control the public representation:

```python
from fastapi import FastAPI
from mongodels import Structure, useapp


class User(Structure):
    id: str
    name: str
    token: str

    def apiserialize(self, privacy: str | None = None):
        return {
            "userId": self.id,
            "username": self.name,
        }


app = useapp(FastAPI())


@app.get("/users")
async def get_users():
    users = [
        User(id="1", name="Alice", token="private"),
        User(id="2", name="Bob", token="private"),
    ]
    return {"users": users}
```

The response contains only userId and username; the token field is not
exposed. The same hook is applied to a structure returned directly or nested
at any depth inside dictionaries and lists.

useapp(app) configures a compatible default JSON response and patches FastAPI's
encoder references, matching Aasu's integration pattern. FastAPI is optional;
install it separately in applications that use this feature.
When a route declares a response_model, FastAPI validates and serializes that
response model first. In that case, put the custom output shape in the response
model's Pydantic serializers instead.

## Validation and serialization

Mongodels uses Pydantic for document validation:

- `Structure` is the base model for documents.
- Reads through a structured collection validate returned documents against its model.
- Validation is strict by default. Set `collection.typestrict = False` to use Pydantic's non-strict validation for that collection.
- A Pydantic `ValidationError` is raised when a returned document does not satisfy its model.
- Model instances are serialized with Pydantic's `model_dump(mode="python")`, preserving Python values for BSON encoding.

The lower-level helpers are also available:

```python
from mongodels import deserialize, serialize

document = serialize(user)
validated_user = deserialize(document, User)
```

`deserialize(document, model, typestrict=True)` validates a raw document against a model. `serialize(value)` dumps a Pydantic model to a Python dictionary; dictionary inputs are returned unchanged.

## Access to native PyMongo

Mongodels is designed to stay close to PyMongo rather than hide it. Every structured collection exposes its native asynchronous collection through both `.col` and `.collection`.

```python
native_collection = users.col

# Use a PyMongo feature directly when needed.
await native_collection.create_index("username", unique=True)
```

The wrapper also exposes selected native collection methods directly, including `bulk_write`, `distinct`, `drop`, `options`, and `update_search_index`. Keyword arguments on wrapped operations are forwarded to their corresponding PyMongo methods, allowing you to use driver options such as `session`.

## API overview

### Main types

| Type | Purpose |
| --- | --- |
| `Structure` | Pydantic base class for document models. |
| `StructuredDatabase` | Selects a database and creates structured collections. |
| `StructuredCollection[Model]` | Wraps an asynchronous collection and validates read documents. |
| `FindCursor[Model]` | Lazy cursor for typed find results. |
| `AggregationCursor[Model]` | Lazy cursor for aggregation results, optionally typed with a result model. |
| `BaseCursor` | Shared cursor implementation. |

### StructuredDatabase

- `StructuredDatabase(uri=..., database=...)` — create a client from a MongoDB URI.
- `StructuredDatabase(mongoclient=..., database=...)` — reuse an existing `AsyncMongoClient`.
- `create_collection(model, name)` — bind a model to a named collection.
- `transaction(...)` — start an async session and transaction.

### StructuredCollection

- Queries: `find()`, `find_one()`, `get()`, `count_documents()` / `count()`.
- Inserts: `insert_one()`, `insert_many()`, `insert()`.
- Updates: `update_one()`, `update_many()`, `replace_one()`.
- Atomic find-and-modify: `find_one_and_update()`, `find_one_and_delete()`, `find_one_and_replace()`.
- Deletes: `delete_one()`, `delete_many()`.
- Aggregation: `aggregate()`.

Most collection methods accept additional keyword arguments and forward them to PyMongo. Refer to the [PyMongo documentation](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/) for the underlying MongoDB options and behavior.

## Design philosophy

Mongodels is intentionally a small layer:

1. **Your models describe your data.** Use Pydantic to define and validate the shape of your documents.
2. **MongoDB stays MongoDB.** Filters, operators, projections, and pipelines are not replaced with a custom query language.
3. **PyMongo remains accessible.** Use the structured API for typed reads and convenient writes, and drop down to the native collection whenever you need the full driver API.

The goal is straightforward: keep MongoDB flexible, without giving up the clarity and type safety of structured Python models.

---

<p align="center">
  Built by <a href="https://github.com/Izak57">Izak</a>
</p>
