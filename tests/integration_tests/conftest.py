# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
"""Fixtures for integration tests."""

from __future__ import annotations

import os
from contextlib import suppress
from typing import Any, Generator

import airbyte as ab
import pytest
from google.auth.exceptions import DefaultCredentialsError
from sqlalchemy import create_engine, text

from airbyte._util import meta, text_util
from airbyte._util.temp_files import as_temp_files
from airbyte.caches.base import CacheBase
from airbyte.caches.bigquery import BigQueryCache
from airbyte.caches.motherduck import MotherDuckCache
from airbyte.caches.snowflake import SnowflakeCache
from airbyte.destinations.base import Destination
from airbyte.secrets import GoogleGSMSecretManager, SecretHandle
from airbyte.secrets.util import try_get_secret


AIRBYTE_INTERNAL_GCP_PROJECT = "dataline-integration-testing"


def _get_ci_secret_manager() -> GoogleGSMSecretManager:
    credentials_json = None
    if not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        credentials_json = try_get_secret("GCP_GSM_CREDENTIALS")

    return GoogleGSMSecretManager(
        project=os.environ.get("GCP_PROJECT_ID") or AIRBYTE_INTERNAL_GCP_PROJECT,
        credentials_json=credentials_json,
    )


@pytest.fixture(scope="session")
def ci_secret_manager() -> GoogleGSMSecretManager:
    try:
        return _get_ci_secret_manager()
    except DefaultCredentialsError:
        if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or os.environ.get(
            "GCP_PROJECT_ID"
        ):
            raise
        pytest.skip("No Google Cloud credentials found for Secret Manager.")


def get_connector_config(self, connector_name: str, index: int = 0) -> dict | None:
    """Retrieve the connector configuration from GSM."""
    gsm_secrets_manager = _get_ci_secret_manager()
    first_secret: SecretHandle = next(
        gsm_secrets_manager.fetch_connector_secrets(
            connector_name=connector_name,
        ),
        None,
    )

    print(f"Found '{connector_name}' credential secret '${first_secret.secret_name}'.")
    return first_secret.get_value().parse_json()


@pytest.fixture(scope="session")
def motherduck_secrets(ci_secret_manager: GoogleGSMSecretManager) -> dict:
    return ci_secret_manager.get_secret(
        "SECRET_DESTINATION_DUCKDB__MOTHERDUCK__CREDS",
    ).parse_json()


@pytest.fixture
def new_motherduck_cache(
    motherduck_secrets,
) -> MotherDuckCache:
    return MotherDuckCache(
        database="my_db",  # TODO: Use a dedicated DB for testing
        schema_name=f"test_deleteme_{text_util.generate_random_suffix()}",
        api_key=motherduck_secrets["motherduck_api_key"],
    )


@pytest.fixture
def new_motherduck_destination(
    motherduck_secrets,
) -> Destination:
    return ab.get_destination(
        "destination-motherduck",
        config=motherduck_secrets,
        install_if_missing=False,
    )


@pytest.fixture(scope="session")
def new_snowflake_destination_config(ci_secret_manager: GoogleGSMSecretManager) -> dict:
    config = ci_secret_manager.get_secret(
        "AIRBYTE_LIB_SNOWFLAKE_CREDS",
    ).parse_json()
    config["schema"] = f"test_deleteme_{text_util.generate_random_suffix()}"
    return config


@pytest.fixture
def new_snowflake_cache(
    new_snowflake_destination_config: dict[str, Any],
) -> Generator[SnowflakeCache, Any, None]:
    cache = SnowflakeCache(
        account=new_snowflake_destination_config["account"],
        username=new_snowflake_destination_config["username"],
        password=new_snowflake_destination_config["password"],
        database=new_snowflake_destination_config["database"],
        warehouse=new_snowflake_destination_config["warehouse"],
        role=new_snowflake_destination_config["role"],
        schema_name=new_snowflake_destination_config["schema"],
    )
    sqlalchemy_url = cache.get_sql_alchemy_url()

    yield cache

    engine = create_engine(
        sqlalchemy_url,
        future=True,
    )
    with engine.connect() as connection:
        connection.execute(
            text(f"DROP SCHEMA IF EXISTS {cache.schema_name}"),
        )


@pytest.fixture
def new_snowflake_destination(
    new_snowflake_destination_config: dict[str, Any],
) -> Destination:
    dest_config = new_snowflake_destination_config.copy()
    _ = dest_config.pop("destinationType", None)
    return ab.get_destination(
        "destination-snowflake",
        config=dest_config,
        install_if_missing=False,
    )


@pytest.fixture
def new_bigquery_destination_config(
    ci_secret_manager: GoogleGSMSecretManager,
) -> dict[str, Any]:
    dest_bigquery_config = ci_secret_manager.get_secret(
        "SECRET_DESTINATION-BIGQUERY_CREDENTIALS__CREDS"
    ).parse_json()
    dest_bigquery_config["dataset_id"] = (
        f"test_deleteme_{text_util.generate_random_suffix()}"
    )
    return dest_bigquery_config


@pytest.fixture
def new_bigquery_destination(
    new_bigquery_destination_config: dict[str, Any],
) -> Destination:
    dest_config = new_bigquery_destination_config.copy()
    _ = dest_config.pop("destinationType", None)
    return ab.get_destination(
        "destination-bigquery",
        config=dest_config,
        install_if_missing=False,
    )


@pytest.fixture
def new_bigquery_cache(
    new_bigquery_destination_config: dict[str, Any],
) -> Generator[BigQueryCache, Any, None]:
    credentials_json = new_bigquery_destination_config["credentials_json"]
    with as_temp_files([credentials_json]) as (credentials_path,):
        cache = BigQueryCache(
            credentials_path=credentials_path,
            project_name=new_bigquery_destination_config["project_id"],
            dataset_name=new_bigquery_destination_config["dataset_id"],
        )
        yield cache

        url = cache.get_sql_alchemy_url()
        engine = create_engine(
            url,
            future=True,
        )
        with suppress(Exception):
            with engine.begin() as connection:
                connection.execute(text(f"DROP SCHEMA IF EXISTS {cache.schema_name}"))


@pytest.fixture(scope="function")
def new_generic_cache(request) -> CacheBase:
    """This is a placeholder fixture that will be overridden by pytest_generate_tests()."""
    return request.getfixturevalue(request.param)


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    """Override default pytest behavior, parameterizing our tests based on the available cache types.

    This is useful for running the same tests with different cache types, to ensure that the tests
    can pass across all cache types.
    """
    all_cache_type_fixtures: dict[str, str] = {
        # Ordered by priority (fastest first)
        "DuckDB": "new_duckdb_cache",
        "Postgres": "new_postgres_cache",
        "BigQuery": "new_bigquery_cache",
        "Snowflake": "new_snowflake_cache",
    }
    if meta.is_windows():
        # Postgres tests require Linux containers
        all_cache_type_fixtures.pop("Postgres")

    if "new_generic_cache" in metafunc.fixturenames:
        requires_creds = metafunc.definition.get_closest_marker("requires_creds")
        metafunc.parametrize(
            "new_generic_cache",
            [
                pytest.param(
                    fixture,
                    id=cache_type,
                    marks=(
                        pytest.mark.requires_ungranted_wif_secrets
                        if requires_creds and cache_type in {"BigQuery", "Snowflake"}
                        else ()
                    ),
                )
                for cache_type, fixture in all_cache_type_fixtures.items()
            ],
            indirect=True,
            scope="function",
        )
