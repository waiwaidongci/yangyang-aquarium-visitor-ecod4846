"""Compatibility facade for the shift monitoring engine (see streaming)."""
from src.domain.streaming import *  # noqa: F401,F403
from src.domain.streaming import __all__ as _streaming_all

__all__ = _streaming_all
