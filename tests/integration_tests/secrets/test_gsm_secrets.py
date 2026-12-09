# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
"""Tests for the GSM secrets manager."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from airbyte.secrets.base import SecretHandle, SecretString
from airbyte.secrets.google_gsm import GoogleGSMSecretManager
from tests.integration_tests import conftest


if TYPE_CHECKING:
    from pytest_mock import MockerFixture


@pytest.mark.parametrize("adc_path", [None, "/path/to/wif-credentials.json"])
def test_get_ci_secret_manager_credential_precedence(
    adc_path: str | None,
    monkeypatch: pytest.MonkeyPatch,
    mocker: MockerFixture,
) -> None:
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("GCP_PROJECT_ID", "test-project")
    if adc_path:
        monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", adc_path)

    key = SecretString('{"type": "service_account"}')
    lookup_secret = mocker.patch.object(conftest, "try_get_secret", return_value=key)
    manager = mocker.patch.object(conftest, "GoogleGSMSecretManager")

    assert conftest._get_ci_secret_manager() is manager.return_value
    if adc_path:
        lookup_secret.assert_not_called()
        manager.assert_called_once_with(project="test-project", credentials_json=None)
    else:
        lookup_secret.assert_called_once_with("GCP_GSM_CREDENTIALS")
        manager.assert_called_once_with(project="test-project", credentials_json=key)


@pytest.mark.requires_ungranted_wif_secrets
def test_get_gsm_secret(ci_secret_manager: GoogleGSMSecretManager) -> dict:
    assert ci_secret_manager.get_secret(
        "SECRET_DESTINATION_DUCKDB__MOTHERDUCK__CREDS",
    ).parse_json()


@pytest.mark.requires_ungranted_wif_secrets
def test_get_gsm_secrets_with_filter(ci_secret_manager: GoogleGSMSecretManager) -> None:
    """Test fetching connector secrets."""
    secrets = ci_secret_manager.fetch_secrets(
        filter_string="labels.connector=source-bigquery",
    )
    assert secrets is not None
    secrets_list = list(secrets)
    assert len(secrets_list) > 0
    assert secrets_list[0].get_value().is_json()


@pytest.mark.requires_ungranted_wif_secrets
def test_get_gsm_secrets_by_label(ci_secret_manager: GoogleGSMSecretManager) -> None:
    """Test fetching connector secrets."""
    secrets = ci_secret_manager.fetch_secrets_by_label(
        label_key="connector",
        label_value="source-salesforce",
    )
    assert secrets is not None
    secrets_list = list(secrets)
    assert len(secrets_list) > 0
    assert secrets_list[0].get_value().is_json()


@pytest.mark.requires_ungranted_wif_secrets
def test_get_connector_secrets(ci_secret_manager: GoogleGSMSecretManager) -> None:
    """Test fetching connector secrets."""
    secrets = ci_secret_manager.fetch_connector_secrets("source-salesforce")
    assert secrets is not None
    secrets_list = list(secrets)
    assert len(secrets_list) > 0
    assert secrets_list[0].get_value().is_json()


@pytest.mark.requires_ungranted_wif_secrets
def test_first_connector_secret(ci_secret_manager: GoogleGSMSecretManager) -> None:
    """Test fetching connector secrets."""
    secret = ci_secret_manager.fetch_connector_secret("source-salesforce")
    assert secret is not None
    assert isinstance(secret, SecretHandle)
    assert secret.get_value().is_json()
