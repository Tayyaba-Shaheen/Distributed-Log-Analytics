"""Graceful-shutdown helper shared by long-running programs."""

from __future__ import annotations

import logging
import signal
import threading

log = logging.getLogger(__name__)


def install_signal_handlers(stop: threading.Event) -> None:
    """Handle shutdown signals gracefully."""

    def handler(signum, frame) -> None:
        log.info(
            "Stop requested (signal %s); finishing current batch...",
            signum
        )
        stop.set()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is not None:
            signal.signal(sig, handler)