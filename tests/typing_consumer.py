"""Static checks for a downstream caller using only the public package API."""

import asyncio
from concurrent.futures import Future

from typing_extensions import assert_type

from bounded_execution import (
    AsyncExecutionEngine,
    AsyncProcessExecutionEngine,
    ExecutionEngine,
)


def double(value: int) -> int:
    return value * 2


async def label(value: int) -> str:
    return f"item-{value}"


def check_sync(engine: ExecutionEngine) -> None:
    future = engine.submit(double, 2, backend="thread")
    assert_type(future, Future[int])
    assert_type(future.result(), int)


async def check_async_process(engine: AsyncProcessExecutionEngine) -> None:
    future = await engine.submit(label, 2)
    assert_type(future, asyncio.Future[str])
    assert_type(await future, str)


async def check_async(engine: AsyncExecutionEngine) -> None:
    # This engine takes its result type from the caller's annotation.
    future: asyncio.Future[str] = await engine.submit(label, 2, backend="async")
    assert_type(await future, str)
