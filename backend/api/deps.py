from __future__ import annotations

from functools import lru_cache

from data_engine.registry import Registry


@lru_cache(maxsize=1)
def get_registry() -> Registry:
    return Registry()


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str, details=None):
        self.status, self.code, self.message, self.details = status, code, message, details
