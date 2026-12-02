"""Core Pydantic model types used by Mongodels."""

from pydantic import BaseModel


__all__ = ["Structure"]



class Structure(BaseModel):
    """Base Pydantic model for documents handled by Mongodels.
    
    Define application documents by subclassing ``Structure`` and declaring their fields with normal Pydantic annotations. Documents returned by a ``StructuredCollection`` are validated against the associated subclass; model instances can be passed to collection insert methods for serialization.
    
    Because this class inherits from ``pydantic.BaseModel``, Pydantic validation, field definitions, model configuration and serialization APIs remain available. Collection names, database connections and MongoDB operations are managed separately by ``StructuredDatabase`` and ``StructuredCollection``."""

    pass
