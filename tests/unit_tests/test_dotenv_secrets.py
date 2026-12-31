# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
"""Unit tests for reading secrets from `.env` files."""

from __future__ import annotations

from pathlib import Path

import pytest

from airbyte.secrets import DotenvSecretManager, SecretSourceEnum, get_secret


@pytest.mark.parametrize("subdir", [".", "nested/dir"])
def test_dotenv_is_found_from_the_working_directory(
    subdir: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / ".env").write_text("PYAIRBYTE_DOTENV_TEST=from-dotenv\n")
    working_dir = tmp_path / subdir
    working_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.chdir(working_dir)

    secret = get_secret(
        "PYAIRBYTE_DOTENV_TEST",
        sources=[SecretSourceEnum.DOTENV],
        allow_prompt=False,
    )

    assert str(secret) == "from-dotenv"
    assert DotenvSecretManager().list_secrets_names() == ["PYAIRBYTE_DOTENV_TEST"]


def test_explicit_dotenv_path_wins_over_the_working_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / ".env").write_text("PYAIRBYTE_DOTENV_TEST=from-working-dir\n")
    explicit = tmp_path / "explicit.env"
    explicit.write_text("PYAIRBYTE_DOTENV_TEST=from-explicit-path\n")
    monkeypatch.chdir(tmp_path)

    secret = DotenvSecretManager(explicit).get_secret("PYAIRBYTE_DOTENV_TEST")

    assert str(secret) == "from-explicit-path"
