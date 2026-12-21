"""Decision-making components for cognitive memory."""

from .gemini_adapter import GeminiJEVAdapter
from .jev import JEV, JEVAction, JEVDecision

__all__ = [
    "GeminiJEVAdapter",
    "JEV",
    "JEVAction",
    "JEVDecision",
    "TypeSafeJEVAdapter",
]


def __getattr__(name: str):
    if name == "TypeSafeJEVAdapter":
        from .typesafe_adapter import TypeSafeJEVAdapter

        return TypeSafeJEVAdapter
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
