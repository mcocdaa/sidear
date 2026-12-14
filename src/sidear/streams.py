"""Shared task lifetime for ASGI streams and their stop conditions."""

import asyncio
from typing import Any


async def wait_for_stream(*tasks: asyncio.Future[Any]) -> set[asyncio.Future[Any]]:
    """Stop on the first completion and join every participant before returning."""
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        # Await directly. An intermediate gather future can lose the AnyIO
        # cancellation scope on disconnect, escaping into the ASGI caller.
        failure = None
        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                failure = failure or exc
    if failure:
        raise failure
    return done
