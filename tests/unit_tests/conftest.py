# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Shared fixtures for unit tests."""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest


@pytest.fixture
def clean_connector_logging() -> Iterator[None]:
    """Isolate the parent and connector loggers used by the hosted logging tests."""
    loggers = (logging.getLogger("airbyte"), logging.getLogger("airbyte.source-faker"))
    states = [
        (logger.propagate, logger.handlers[:], logger.level) for logger in loggers
    ]
    for logger in loggers:
        logger.propagate = True
        logger.handlers.clear()
        logger.setLevel(logging.NOTSET)

    try:
        yield
    finally:
        for logger, (propagate, handlers, level) in zip(loggers, states, strict=True):
            created_handlers = [
                handler for handler in logger.handlers if handler not in handlers
            ]
            logger.propagate = propagate
            logger.handlers[:] = handlers
            logger.setLevel(level)
            for handler in created_handlers:
                handler.close()
