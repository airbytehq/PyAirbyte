# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for `airbyte.logs`."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pytest

from airbyte import exceptions as exc
from airbyte import logs


if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize(
    "bad_name",
    [
        pytest.param("", id="empty"),
        pytest.param(".", id="dot"),
        pytest.param("..", id="dotdot"),
        pytest.param("/tmp/escape", id="absolute-path"),
        pytest.param("source-../../../../tmp/escape", id="relative-traversal"),
        pytest.param("source-a/b", id="forward-slash"),
        pytest.param(r"source-a\b", id="backslash"),
        pytest.param("source-a\x00b", id="null-byte"),
    ],
)
def test_new_passthrough_file_logger_rejects_unsafe_connector_names(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    bad_name: str,
) -> None:
    """Path traversal, absolute paths, and separators must be rejected before creating files."""
    log_root = tmp_path / "logs"
    log_root.mkdir()
    monkeypatch.setattr(logs, "AIRBYTE_LOGGING_ROOT", log_root)

    with pytest.raises(exc.AirbyteLibInputError):
        logs.new_passthrough_file_logger(bad_name)

    assert list(log_root.iterdir()) == []


def test_new_passthrough_file_logger_rejects_symlink_escape(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A symlink inside `AIRBYTE_LOGGING_ROOT` pointing outside must be rejected."""
    log_root = tmp_path / "logs"
    log_root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (log_root / "source-symlink").symlink_to(outside)
    monkeypatch.setattr(logs, "AIRBYTE_LOGGING_ROOT", log_root)

    with pytest.raises(exc.AirbyteLibInputError, match="escapes the logging root"):
        logs.new_passthrough_file_logger("source-symlink")

    assert list(outside.iterdir()) == []


@pytest.mark.parametrize(
    "connector_name",
    [
        pytest.param("source-faker", id="canonical"),
        pytest.param("My_Custom.Source-1", id="local-custom"),
        pytest.param("my local source", id="spaces"),
        pytest.param("données_source", id="unicode"),
    ],
)
def test_new_passthrough_file_logger_creates_log_within_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    connector_name: str,
) -> None:
    """A valid connector name creates a log file contained inside `AIRBYTE_LOGGING_ROOT`."""
    log_root = tmp_path / "logs"
    log_root.mkdir()
    monkeypatch.setattr(logs, "AIRBYTE_LOGGING_ROOT", log_root)
    monkeypatch.setattr(logs, "get_global_file_logger", lambda: None)

    logger = logs.new_passthrough_file_logger(connector_name)
    try:
        connector_dir = log_root / connector_name
        assert connector_dir.is_dir()
        log_files = list(connector_dir.glob(f"{connector_name}-log-*.log"))
        assert len(log_files) == 1
        assert log_files[0].resolve().is_relative_to(log_root.resolve())
    finally:
        for handler in list(logger.handlers):
            handler.close()
            logger.removeHandler(handler)


@pytest.mark.usefixtures("clean_connector_logging")
def test_new_passthrough_file_logger_skips_file_setup_in_hosted_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log_root = tmp_path / "logs"
    monkeypatch.setattr(logs, "AIRBYTE_LOGGING_ROOT", log_root)
    monkeypatch.setattr(logs, "is_hosted_mcp_mode", lambda: True)
    monkeypatch.setattr(
        logs,
        "get_global_file_logger",
        lambda: pytest.fail("Hosted mode must not initialize the global file logger"),
    )

    connector_logger = logs.new_passthrough_file_logger("source-faker")

    assert connector_logger is logging.getLogger("airbyte.source-faker")
    for logger in (logging.getLogger("airbyte"), connector_logger):
        assert logger.propagate is True
        assert logger.handlers == []
        assert logger.level == logging.NOTSET

    assert exc.AirbyteConnectorError(connector_name="source-faker").log_file is None
    with pytest.raises(exc.AirbyteLibInputError, match="Invalid connector name"):
        logs.new_passthrough_file_logger("invalid/name")
    assert not log_root.exists()
