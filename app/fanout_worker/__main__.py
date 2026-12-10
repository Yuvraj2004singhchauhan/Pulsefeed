"""Entry point: ``python -m app.fanout_worker`` / ``make run-worker``."""

from __future__ import annotations

import asyncio

from app.fanout_worker.worker import main

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
