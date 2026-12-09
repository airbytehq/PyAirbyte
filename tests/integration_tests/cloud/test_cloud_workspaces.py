# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
"""Cloud Workspace integration tests.

These tests are designed to be run against a running instance of the Airbyte API.
"""

from __future__ import annotations

import pytest

import airbyte as ab
from airbyte.cloud import CloudWorkspace
from airbyte.cloud.connections import CloudConnection
from airbyte.cloud.connectors import CloudSource


@pytest.mark.requires_ungranted_wif_secrets
def test_deploy_destination(
    cloud_workspace: CloudWorkspace,
    deployable_dummy_destination: ab.Destination,
) -> None:
    """Test deploying a source to a workspace."""
    cloud_destination = cloud_workspace.deploy_destination(
        name="test-destination-deleteme",
        destination=deployable_dummy_destination,
        random_name_suffix=True,
    )
    cloud_workspace.permanently_delete_destination(cloud_destination)


def test_deploy_source(
    cloud_workspace: CloudWorkspace,
    *,
    use_docker: bool,
) -> None:
    """Test deploying a source to a workspace."""
    source = ab.get_source(
        "source-faker",
        config={"count": 100},
        docker_image=use_docker,
    )
    source.check()
    cloud_source: CloudSource = cloud_workspace.deploy_source(
        name="test-faker-source-deleteme",
        source=source,
        unique=False,
    )
    cloud_workspace.permanently_delete_source(cloud_source)


def test_deploy_dummy_source(
    deployable_dummy_source: ab.Source,
    cloud_workspace: CloudWorkspace,
) -> None:
    """Test deploying a source to a workspace."""
    deployable_dummy_source.check()

    cloud_source: CloudSource = cloud_workspace.deploy_source(
        name="test-source-deleteme",
        source=deployable_dummy_source,
        unique=False,
    )
    cloud_workspace.permanently_delete_source(cloud_source)


@pytest.mark.skip(
    "Test is being flaky. TODO: Fix upstream Cloud API issue with missing secrets. "
    "See: https://github.com/airbytehq/airbyte-internal-issues/issues/15502"
)
def test_deploy_connection(
    cloud_workspace: CloudWorkspace,
    deployable_dummy_source: ab.Source,
    deployable_dummy_destination: ab.Destination,
) -> None:
    """Test deploying a source and cache to a workspace as a new connection."""
    stream_names = deployable_dummy_source.get_selected_streams()
    cloud_source = cloud_workspace.deploy_source(
        name="test-source-deleteme",
        source=deployable_dummy_source,
        random_name_suffix=True,
    )
    cloud_destination = cloud_workspace.deploy_destination(
        name="test-destination-deleteme",
        destination=deployable_dummy_destination,
        random_name_suffix=True,
    )

    connection: CloudConnection = cloud_workspace.deploy_connection(
        connection_name="test-connection-deleteme",
        source=cloud_source,
        destination=cloud_destination,
        selected_streams=stream_names,
        table_prefix="zzz_deleteme_",
    )
    assert set(connection.stream_names) == set(stream_names)
    assert connection.table_prefix == "zzz_deleteme_"
    cloud_workspace.permanently_delete_connection(
        connection=connection,
        cascade_delete_source=True,
        cascade_delete_destination=True,
    )
