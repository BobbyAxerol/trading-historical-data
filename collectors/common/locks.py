from __future__ import annotations

import fcntl
import os
import math
import time
from collections.abc import Callable
from pathlib import Path

from .env import state_root


class FileLock:
    def __init__(self, name: str, *, on_wait: Callable[[float], None] | None = None,
                 poll_seconds: float = 30, timeout_seconds: float | None = None):
        safe_name = name.replace("/", "__").replace(" ", "_")
        self.path = state_root() / "locks" / f"{safe_name}.lock"
        self.fd: int | None = None
        self.on_wait = on_wait
        self.poll_seconds = float(poll_seconds)
        self.timeout_seconds = timeout_seconds
        if not math.isfinite(self.poll_seconds) or self.poll_seconds <= 0:
            raise ValueError("positive finite lock poll interval required")
        if timeout_seconds is not None and (not math.isfinite(timeout_seconds) or timeout_seconds <= 0):
            raise ValueError("positive finite lock timeout required")

    def __enter__(self) -> "FileLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            if self.on_wait is None and self.timeout_seconds is None:
                fcntl.flock(self.fd, fcntl.LOCK_EX)
            else:
                started = time.monotonic()
                while True:
                    try:
                        fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        elapsed = time.monotonic() - started
                        if self.timeout_seconds is not None and elapsed >= self.timeout_seconds:
                            raise TimeoutError(f"lock wait exceeded {self.timeout_seconds}s: {self.path.name}")
                        if self.on_wait is not None:
                            self.on_wait(elapsed)
                        delay = self.poll_seconds
                        if self.timeout_seconds is not None:
                            delay = min(delay, self.timeout_seconds - elapsed)
                        time.sleep(delay)
        except BaseException:
            os.close(self.fd)
            self.fd = None
            raise
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.fd is not None:
            fcntl.flock(self.fd, fcntl.LOCK_UN)
            os.close(self.fd)
            self.fd = None
