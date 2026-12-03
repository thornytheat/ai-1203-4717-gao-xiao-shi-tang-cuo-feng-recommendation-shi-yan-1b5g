from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# Routing-time attribution decisions written onto each BucketAssignment and
# persisted in the exposure ledger so every late exposure's ownership is
# auditable instead of being silently forced onto one side.
ON_TIME_DIRECT = "ON_TIME_DIRECT"
LATE_SAME_VERSION = "LATE_SAME_VERSION"
LATE_ORIGINAL_VERSION = "LATE_ORIGINAL_VERSION"
LATE_CURRENT_BASELINE = "LATE_CURRENT_BASELINE"

# Reason codes explaining why a late record could not be kept on its
# scan-time version and had to fall back to the current baseline arm.
REASON_ON_TIME = "event_on_time"
REASON_LATE_SAME_VERSION = "late_within_window_same_version"
REASON_LATE_VERIFIABLE_ORIGINAL = "scan_time_revision_verifiable"
REASON_NO_REVISION_BEFORE_SCAN = "no_experiment_revision_before_scan_ts"
REASON_VERSION_SUPERSEDED_UNRECONSTRUCTABLE = "superseded_version_not_reconstructable"
REASON_SCAN_TIME_STATUS_NOT_ACTIVE = "scan_time_experiment_status_not_active"


@dataclass(frozen=True)
class ExperimentEra:
    """One effective version interval reconstructed from experiment_revisions."""

    experiment_id: str
    version: int
    effective_from_ts: int
    created_at: str
    status: str
    bucket_slices: tuple[dict[str, Any], ...]
    control_arm: str
    layer_id: str
    canteen_id: str
    meal_periods: tuple[str, ...]
    target_stalls: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "version": self.version,
            "effective_from_ts": self.effective_from_ts,
            "created_at": self.created_at,
            "status": self.status,
            "bucket_slices": list(self.bucket_slices),
            "control_arm": self.control_arm,
            "layer_id": self.layer_id,
            "canteen_id": self.canteen_id,
            "meal_periods": list(self.meal_periods),
            "target_stalls": list(self.target_stalls),
        }


@dataclass(frozen=True)
class LateAttributionDecision:
    """Deterministic arbitration outcome for one late scan on one experiment."""

    experiment_id: str
    decision: str
    reason_code: str
    requested_experiment_version: int
    attributed_experiment_version: int
    scan_time_effective_version: int | None
    scan_time_status: str | None
    assigned_arm: str
    is_fallback: bool
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "decision": self.decision,
            "reason_code": self.reason_code,
            "requested_experiment_version": self.requested_experiment_version,
            "attributed_experiment_version": self.attributed_experiment_version,
            "scan_time_effective_version": self.scan_time_effective_version,
            "scan_time_status": self.scan_time_status,
            "assigned_arm": self.assigned_arm,
            "is_fallback": self.is_fallback,
            "evidence": dict(self.evidence),
        }
