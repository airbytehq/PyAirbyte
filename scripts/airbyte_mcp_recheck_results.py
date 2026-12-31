# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Result and history format shared by the weekly recheck and reporter."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


if TYPE_CHECKING:
    from datetime import datetime
    from pathlib import Path


class HistoryOrigin(BaseModel):
    """Identify the scheduled workflow run that recorded the snapshot."""

    model_config = ConfigDict(extra="forbid", strict=True)

    run_id: int = Field(gt=0)
    run_attempt: int = Field(gt=0)
    dry_run: Literal[False]


class RecheckResult(BaseModel):
    """Hold the result and carried failure timestamp for one request issue."""

    model_config = ConfigDict(extra="forbid", strict=True)

    issue: int = Field(gt=0)
    status: Literal["pass", "fail", "error"]
    action: Literal["none", "warn", "recover", "propose-removal"]
    errors: list[str] = Field(max_length=20)
    previous_errors: list[str] = Field(max_length=20)
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    first_failure_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def _consistent(self) -> RecheckResult:
        expected = {
            "pass": {"none", "recover"},
            "fail": {"none", "warn", "propose-removal"},
            "error": {"none"},
        }
        if self.action not in expected[self.status] or bool(self.errors) == (self.status == "pass"):
            raise ValueError("Inconsistent recheck result.")
        carries_failure = self.status == "error" and self.first_failure_at is not None
        if bool(self.previous_errors) != (self.action == "propose-removal" or carries_failure):
            raise ValueError("Inconsistent previous recheck failures.")
        return self


class RecheckResults(BaseModel):
    """Hold the results against one version of the trusted list."""

    model_config = ConfigDict(extra="forbid", strict=True)

    list_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    results: list[RecheckResult]
    history: HistoryOrigin | None = None


def read_history(
    path: Path,
    now: datetime,
    *,
    run_created_at: datetime,
    origin: HistoryOrigin | None = None,
) -> RecheckResults:
    """Read a scheduled history snapshot; missing or invalid data cannot confirm a failure."""
    if not timedelta(0) <= now - run_created_at <= timedelta(days=10):
        raise ValueError("Recheck history must come from a run started within the past 10 days.")
    snapshot = RecheckResults.model_validate_json(path.read_bytes())
    if snapshot.history is None:
        raise ValueError("Recheck history has no scheduled run marker.")
    if origin is not None and snapshot.history != origin:
        raise ValueError("Recheck history marker does not match the selected workflow run.")
    if len({row.issue for row in snapshot.results}) != len(snapshot.results):
        raise ValueError("Recheck history contains duplicate issues.")
    for row in snapshot.results:
        if (row.status == "fail" and row.first_failure_at is None) or (
            row.first_failure_at is not None
            and (row.status == "pass" or row.first_failure_at > now)
        ):
            raise ValueError("Recheck history has an invalid first-failure timestamp.")
    return snapshot
