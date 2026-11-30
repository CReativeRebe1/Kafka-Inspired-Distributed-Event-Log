"""Clock, logging and small asyncio helpers."""
from __future__ import annotations

import asyncio
import logging
import sys
import time


class Clock:
    """Injectable time source (tests can substitute a fake)."""

    def monotonic(self) -> float:
        return time.monotonic()

    def now_ms(self) -> int:
        return int(time.time() * 1000)


SYSTEM_CLOCK = Clock()


def setup_logging(name: str, level: str = "INFO") -> logging.Logger:
    """One-line structured-ish logs: ``time level [component] message``."""
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(
            "%(asctime)s.%(msecs)03d %(levelname)-5s [" + name + "] %(name)s: %(message)s",
            datefmt="%H:%M:%S"))
        root.addHandler(handler)
    root.setLevel(level)
    for noisy in ("asyncio", "grpc"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return logging.getLogger(name)


def spawn(coro, name: str, log: logging.Logger) -> asyncio.Task:
    """Create a background task whose crash is logged instead of silently swallowed."""
    task = asyncio.get_running_loop().create_task(coro, name=name)

    def _done(t: asyncio.Task) -> None:
        if not t.cancelled() and t.exception() is not None:
            log.error("background task %s crashed", name, exc_info=t.exception())

    task.add_done_callback(_done)
    return task


async def cancel_and_wait(*tasks: asyncio.Task | None) -> None:
    live = [t for t in tasks if t is not None and not t.done()]
    for t in live:
        t.cancel()
    for t in live:
        try:
            await t
        except (asyncio.CancelledError, Exception):
            pass
