# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
"""Tests for Google Secret Manager authentication."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from airbyte.secrets import GoogleGSMSecretManager, google_gsm


if TYPE_CHECKING:
    from pathlib import Path

    from pytest_mock import MockerFixture


@pytest.mark.parametrize("adc_path", [None, "/path/to/wif-credentials.json"])
def test_gsm_uses_adc(
    adc_path: str | None,
    monkeypatch: pytest.MonkeyPatch,
    mocker: MockerFixture,
) -> None:
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("GCP_GSM_CREDENTIALS", "")
    if adc_path:
        monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", adc_path)
        monkeypatch.setenv("GCP_GSM_CREDENTIALS", '{"type": "service_account"}')

    client = mocker.patch.object(google_gsm.secretmanager, "SecretManagerServiceClient")

    manager = GoogleGSMSecretManager(project="test-project")

    client.assert_called_once_with()
    client.from_service_account_info.assert_not_called()
    assert manager.secret_client is client.return_value


@pytest.mark.parametrize("credential_source", ["argument", "file", "environment"])
def test_gsm_uses_json_key(
    credential_source: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mocker: MockerFixture,
) -> None:
    credentials_json = '{"type": "service_account"}'
    monkeypatch.delenv("GCP_GSM_CREDENTIALS", raising=False)
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    client = mocker.patch.object(google_gsm.secretmanager, "SecretManagerServiceClient")

    if credential_source == "argument":
        monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "/path/to/adc.json")
        manager = GoogleGSMSecretManager(
            project="test-project", credentials_json=credentials_json
        )
    elif credential_source == "file":
        key_path = tmp_path / "key.json"
        key_path.write_text(credentials_json, encoding="utf-8")
        manager = GoogleGSMSecretManager(
            project="test-project", credentials_path=str(key_path)
        )
    else:
        monkeypatch.setenv("GCP_GSM_CREDENTIALS", credentials_json)
        manager = GoogleGSMSecretManager(project="test-project")

    client.assert_not_called()
    client.from_service_account_info.assert_called_once_with({
        "type": "service_account"
    })
    assert manager.secret_client is client.from_service_account_info.return_value
