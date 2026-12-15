"""FastAPI response serialization helpers.

FastAPI integration is optional: importing Mongodels does not require FastAPI.
"""

from typing import Any

from pydantic import BaseModel

from .core import Structure


__all__ = ["apiserialize", "FastAPICompatibleJSONResponse", "useapp"]


_original_jsonable_encoder: Any = None
_encoder_patched = False


def _get_jsonable_encoder():
    if _original_jsonable_encoder is not None:
        return _original_jsonable_encoder

    try:
        from fastapi.encoders import jsonable_encoder
    except ImportError as exc:
        raise ImportError(
            "FastAPI is required for API serialization. "
            "Install it with: pip install fastapi"
        ) from exc

    return jsonable_encoder


def apiserialize(obj: Any, privacy: str | None = None) -> Any:
    """Convert models and nested containers into JSON-compatible API data.

    A Structure uses its apiserialize() method. Other Pydantic models use
    model_dump(mode="json"). FastAPI's encoder recursively handles dictionaries,
    lists, datetimes and other JSON-compatible values.
    """
    encoder = _get_jsonable_encoder()

    if isinstance(obj, Structure):
        serialized = obj.apiserialize(privacy=privacy)
    elif isinstance(obj, BaseModel):
        serialized = obj.model_dump(mode="json")
    else:
        serialized = obj

    return encoder(
        serialized,
        custom_encoder={
            Structure: lambda value: apiserialize(value, privacy=privacy)
        },
    )


def _make_response_class(json_response: type):
    class _FastAPICompatibleJSONResponse(json_response):
        def render(self, content: Any) -> bytes:
            return super().render(apiserialize(content))

    _FastAPICompatibleJSONResponse.__name__ = "FastAPICompatibleJSONResponse"
    _FastAPICompatibleJSONResponse.__qualname__ = "FastAPICompatibleJSONResponse"
    _FastAPICompatibleJSONResponse.__module__ = __name__
    return _FastAPICompatibleJSONResponse


try:
    from fastapi.responses import JSONResponse as _JSONResponse
except ImportError:
    class FastAPICompatibleJSONResponse:
        """Placeholder used when the optional FastAPI dependency is absent."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            raise ImportError(
                "FastAPI is required for FastAPICompatibleJSONResponse. "
                "Install it with: pip install fastapi"
            )
else:
    FastAPICompatibleJSONResponse = _make_response_class(_JSONResponse)


def _patch_encoder() -> None:
    global _original_jsonable_encoder, _encoder_patched

    if _encoder_patched:
        return

    import fastapi.encoders as encoders
    import fastapi.routing as routing
    import fastapi.dependencies.utils as dependency_utils

    _original_jsonable_encoder = encoders.jsonable_encoder
    original = _original_jsonable_encoder

    def patched(obj: Any, **kwargs: Any) -> Any:
        if isinstance(obj, Structure):
            return apiserialize(obj)

        custom_encoder = dict(kwargs.pop("custom_encoder", None) or {})
        custom_encoder[Structure] = lambda value: apiserialize(value)
        return original(obj, custom_encoder=custom_encoder, **kwargs)

    # FastAPI imports jsonable_encoder directly in these modules, so patch
    # their references as well as the canonical encoder.
    encoders.jsonable_encoder = patched
    routing.jsonable_encoder = patched
    dependency_utils.jsonable_encoder = patched

    _encoder_patched = True


def _patch_response_class(response_class: type) -> None:
    if getattr(response_class, "__mongodels_api_serialization__", False):
        return

    original_render = response_class.render

    def render(self: Any, content: Any) -> bytes:
        return original_render(self, apiserialize(content))

    response_class.render = render
    response_class.__mongodels_api_serialization__ = True


def useapp(app: Any) -> Any:
    """Enable Aasu-style API serialization on a FastAPI application.

    Structure.apiserialize() is applied to structures returned directly or
    nested inside dictionaries and lists. The function returns app so it can
    be used as app = useapp(FastAPI()).
    """
    from fastapi.datastructures import DefaultPlaceholder
    from fastapi.responses import JSONResponse

    _patch_encoder()

    response_class = app.router.default_response_class

    if isinstance(response_class, DefaultPlaceholder):
        global FastAPICompatibleJSONResponse
        if not (
            isinstance(FastAPICompatibleJSONResponse, type)
            and issubclass(FastAPICompatibleJSONResponse, JSONResponse)
        ):
            FastAPICompatibleJSONResponse = _make_response_class(JSONResponse)

        app.router.default_response_class = FastAPICompatibleJSONResponse

    elif isinstance(response_class, type) and issubclass(
        response_class, JSONResponse
    ):
        _patch_response_class(response_class)

    return app
