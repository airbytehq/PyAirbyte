# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Shared fixtures for unit tests."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path

import pytest

from airbyte import logs


@pytest.fixture
def hosted_log_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Path]:
    """Provide a temporary log root and isolate the loggers in hosted mode."""
    log_root = tmp_path / "logs"
    monkeypatch.setattr(logs, "AIRBYTE_LOGGING_ROOT", log_root)
    monkeypatch.setattr(logs, "is_hosted_mcp_mode", lambda: True)
    monkeypatch.setattr(
        logs,
        "get_global_file_logger",
        lambda: pytest.fail("Hosted mode must not initialize the global file logger"),
    )

    loggers = (logging.getLogger("airbyte"), logging.getLogger("airbyte.source-faker"))
    with ExitStack() as restore_levels:
        for logger in loggers:
            monkeypatch.setattr(logger, "propagate", True)
            monkeypatch.setattr(logger, "handlers", [])
            restore_levels.callback(logger.setLevel, logger.level)
            logger.setLevel(logging.NOTSET)

        try:
            yield log_root
        finally:
            for logger in loggers:
                for handler in logger.handlers:
                    handler.close()
