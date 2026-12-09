"""Alert source freshness / status / episode validator.

The package implements a single decision engine that is shared by the
in-process simulator and the real multi-process worker so that acceptance
tests exercise the exact code path used in production.
"""

from .config import EngineConfig
from .engine import ValidationEngine
from .model import Sample, Status

__all__ = ["EngineConfig", "ValidationEngine", "Sample", "Status"]
