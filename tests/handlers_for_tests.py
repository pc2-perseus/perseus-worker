"""
Handlers used by the tests.

They are defined in an importable module (not inside the test functions),
so that they can be passed to child processes started with "spawn".
"""

import asyncio
import datetime
import os
import time
from typing import Any

from handlers.BaseHandler import BaseHandler

BIG_RESULT_SIZE = 10 * 1024 * 1024  # far above the 64 KiB pipe buffer (MR !3)


class OkHandler(BaseHandler):
    path = "test/ok"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        return {"result": "ok", "echo": payload}


class BigResultHandler(BaseHandler):
    path = "test/big"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        await asyncio.sleep(payload.get("sleep", 0))
        return {"data": "x" * payload.get("size", BIG_RESULT_SIZE)}


class RaisingHandler(BaseHandler):
    path = "test/raise"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        raise RuntimeError("remote API said no")


class HangingHandler(BaseHandler):
    path = "test/hang"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        await asyncio.sleep(3600)


class CleanupHandler(BaseHandler):
    """Blocks (like a synchronous SOAP call) and cleans up in `finally`."""

    path = "test/cleanup"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        try:
            if payload.get("blocking"):
                time.sleep(3600)
            else:
                await asyncio.sleep(3600)
        finally:
            with open(payload["marker"], "w") as f:
                f.write("cleaned up")


class DyingHandler(BaseHandler):
    path = "test/die"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        os._exit(3)


class NonDictHandler(BaseHandler):
    path = "test/non-dict"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        return ["not", "a", "dict"]


class NoneHandler(BaseHandler):
    path = "test/none"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        return None  # e.g. a forgotten return statement


class NotSerializableHandler(BaseHandler):
    path = "test/not-serializable"

    @classmethod
    async def handle_request(cls, payload: dict[str, Any], dev_mode: bool = False):
        return {"when": datetime.datetime(2026, 11, 1)}
