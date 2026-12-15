"""Core Pydantic model types used by Mongodels."""

from typing import Any

from pydantic import BaseModel


__all__ = ["Structure"]


class Structure(BaseModel):
    """Base Pydantic model for documents handled by Mongodels.

    Define application documents by subclassing Structure and declaring
    their fields with normal Pydantic annotations. Documents returned by a
    StructuredCollection are validated against the associated subclass.

    Structure also provides an API-specific serialization hook. Override
    apiserialize() in a subclass to control the data exposed by your API
    without changing how the model is stored in MongoDB.
    """

    def apiserialize(self, privacy: str | None = None) -> Any:
        """Return the default JSON representation used by API responses.

        Subclasses can override this method to hide fields, rename properties,
        or apply privacy-dependent output rules.
        """
        return self.model_dump(mode="json")
