from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from campus_canteen_ab.canteen_exp_catalog.contracts import (
    CanteenExperiment,
    ExperimentStatus,
)

from .contracts import (
    LATE_CURRENT_BASELINE,
    LATE_ORIGINAL_VERSION,
    LATE_SAME_VERSION,
    LateAttributionDecision,
    ExperimentEra,
    ON_TIME_DIRECT,
    REASON_LATE_SAME_VERSION,
    REASON_LATE_VERIFIABLE_ORIGINAL,
    REASON_NO_REVISION_BEFORE_SCAN,
    REASON_ON_TIME,
    REASON_SCAN_TIME_STATUS_NOT_ACTIVE,
    REASON_VERSION_SUPERSEDED_UNRECONSTRUCTABLE,
)


def _iso_to_epoch(iso_ts: str) -> int:
    """Parse the catalog's UTC ISO-8601 timestamps into integer epoch seconds."""
    cleaned = str(iso_ts).strip().replace("Z", "+00:00")
    parsed = datetime.fromisoformat(cleaned)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp())


class LateAttributionArbiter:
    """Arbitrate ownership of late scans that race a version bump or kill-switch.

    A late record is only kept on its scan-time (superseded) version when every
    piece of evidence is reconstructable from the durable revision history;
    otherwise it is booked on the current baseline control arm with an explicit
    reason, so unverifiable ownership never contaminates experiment results.
    """

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._era_cache: dict[str, tuple[ExperimentEra, ...]] = {}
        self._max_version_cache: dict[str, int] = {}

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _current_max_versions(self, conn: sqlite3.Connection) -> dict[str, int]:
        rows = conn.execute(
            "SELECT experiment_id, MAX(new_version) AS max_version "
            "FROM experiment_revisions GROUP BY experiment_id"
        ).fetchall()
        return {row["experiment_id"]: int(row["max_version"]) for row in rows}

    def _load_eras(self, experiment_id: str) -> tuple[ExperimentEra, ...]:
        with self._connect() as conn:
            current_max = self._current_max_versions(conn)
            cached_max = self._max_version_cache.get(experiment_id)
            if cached_max is not None and cached_max == current_max.get(experiment_id):
                return self._era_cache[experiment_id]

            rows = conn.execute(
                """
                SELECT revision_id, previous_version, new_version, status,
                       payload_json, created_at
                FROM experiment_revisions
                WHERE experiment_id = ?
                ORDER BY revision_id ASC
                """,
                (experiment_id,),
            ).fetchall()

        eras: list[ExperimentEra] = []
        for row in rows:
            payload = json.loads(row["payload_json"])
            slices = payload.get("slices")
            if slices is None:
                slices = payload.get("bucket_slices")
            if not slices:
                continue
            eras.append(
                ExperimentEra(
                    experiment_id=experiment_id,
                    version=int(row["new_version"]),
                    effective_from_ts=_iso_to_epoch(row["created_at"]),
                    created_at=row["created_at"],
                    status=str(row["status"]),
                    bucket_slices=tuple(dict(item) for item in slices),
                    control_arm=str(payload.get("control_arm", "control")),
                    layer_id=str(payload.get("layer_id", "")),
                    canteen_id=str(payload.get("canteen_id", "")),
                    meal_periods=tuple(str(item) for item in payload.get("meal_periods", [])),
                    target_stalls=tuple(
                        str(item) for item in payload.get("target_stalls", [])
                    ),
                )
            )

        ordered = tuple(sorted(eras, key=lambda item: (item.effective_from_ts, item.version)))
        self._era_cache[experiment_id] = ordered
        self._max_version_cache[experiment_id] = current_max.get(experiment_id, 0)
        return ordered

    def _era_at_scan_time(
        self,
        experiment_id: str,
        scan_event_ts: int,
        reference_now: int | None = None,
    ) -> ExperimentEra | None:
        eras = self._load_eras(experiment_id)
        if reference_now is None:
            reference_now = int(
                datetime.now(timezone.utc).replace(microsecond=0).timestamp()
            )
        effective: ExperimentEra | None = None
        for era in eras:
            # Revisions that only become effective after the arrival clock are
            # not yet visible to the adjudication decision.
            if era.effective_from_ts > reference_now:
                break
            if era.effective_from_ts <= scan_event_ts:
                effective = era
        return effective

    @staticmethod
    def _arm_from_era(bucket_id: int, era: ExperimentEra) -> str | None:
        for bucket_slice in era.bucket_slices:
            start = int(bucket_slice["start_bucket"])
            end = int(bucket_slice["end_bucket"])
            if start <= bucket_id < end:
                return str(bucket_slice["arm_name"])
        return None

    def adjudicate(
        self,
        request_id: str,
        experiment: CanteenExperiment,
        bucket_id: int,
        scan_event_ts: int,
        is_late: bool,
        lateness_sec: int,
        watermark_ts: int,
        arrival_clock_ts: int | None = None,
    ) -> LateAttributionDecision:
        current_version = experiment.version
        # When the caller supplies an arrival clock (the router passes the
        # current watermark), revision effective times are evaluated relative
        # to that clock instead of the host wall clock, so fixed-timestamp
        # replay scenarios are judged against the era that was live on arrival.
        if arrival_clock_ts is not None:
            reference_now = int(arrival_clock_ts)
        else:
            reference_now = int(
                datetime.now(timezone.utc).replace(microsecond=0).timestamp()
            )
        base_evidence = {
            "request_id": request_id,
            "scan_event_ts": scan_event_ts,
            "arrival_watermark_ts": watermark_ts,
            "arrival_clock_ts": reference_now,
            "lateness_sec": lateness_sec,
            "current_version": current_version,
            "bucket_id": bucket_id,
        }

        if not is_late:
            return LateAttributionDecision(
                experiment_id=experiment.experiment_id,
                decision=ON_TIME_DIRECT,
                reason_code=REASON_ON_TIME,
                requested_experiment_version=current_version,
                attributed_experiment_version=current_version,
                scan_time_effective_version=current_version,
                scan_time_status=experiment.status.value,
                assigned_arm=self._arm_from_current(experiment, bucket_id),
                is_fallback=experiment.status == ExperimentStatus.KILLED_FALLBACK_CONTROL,
                evidence=dict(base_evidence),
            )

        era = self._era_at_scan_time(
            experiment.experiment_id,
            scan_event_ts,
            reference_now=reference_now,
        )
        if era is None:
            return self._baseline_decision(
                experiment=experiment,
                bucket_id=bucket_id,
                base_evidence=base_evidence,
                reason_code=REASON_NO_REVISION_BEFORE_SCAN,
                scan_time_version=None,
                scan_time_status=None,
            )

        base_evidence["scan_time_effective_version"] = era.version
        base_evidence["scan_time_effective_from_ts"] = era.effective_from_ts
        base_evidence["scan_time_status"] = era.status

        if era.version == current_version:
            # Even on the same version, a late scan arriving while the
            # experiment is currently on control fallback takes the baseline
            # arm: the live kill-switch guardrail is never bypassed.
            if experiment.status != ExperimentStatus.ACTIVE:
                return self._baseline_decision(
                    experiment=experiment,
                    bucket_id=bucket_id,
                    base_evidence=base_evidence,
                    reason_code=REASON_SCAN_TIME_STATUS_NOT_ACTIVE,
                    scan_time_version=era.version,
                    scan_time_status=era.status,
                )
            return LateAttributionDecision(
                experiment_id=experiment.experiment_id,
                decision=LATE_SAME_VERSION,
                reason_code=REASON_LATE_SAME_VERSION,
                requested_experiment_version=current_version,
                attributed_experiment_version=current_version,
                scan_time_effective_version=era.version,
                scan_time_status=era.status,
                assigned_arm=self._arm_from_current(experiment, bucket_id),
                is_fallback=experiment.status == ExperimentStatus.KILLED_FALLBACK_CONTROL,
                evidence=dict(base_evidence),
            )

        # The scan was made under a superseded version: keep it on the original
        # version only when the revision history fully proves what that version
        # looked like and that it was genuinely active at scan time.
        if era.status != ExperimentStatus.ACTIVE.value:
            return self._baseline_decision(
                experiment=experiment,
                bucket_id=bucket_id,
                base_evidence=base_evidence,
                reason_code=REASON_SCAN_TIME_STATUS_NOT_ACTIVE,
                scan_time_version=era.version,
                scan_time_status=era.status,
            )

        original_arm = self._arm_from_era(bucket_id, era)
        if original_arm is None:
            return self._baseline_decision(
                experiment=experiment,
                bucket_id=bucket_id,
                base_evidence=base_evidence,
                reason_code=REASON_VERSION_SUPERSEDED_UNRECONSTRUCTABLE,
                scan_time_version=era.version,
                scan_time_status=era.status,
            )

        evidence = dict(base_evidence)
        evidence["attribution_basis"] = (
            "revision_history_reconstruction:bucket_slice_verified_active_era"
        )
        evidence["attributed_arm_evidence"] = {
            "arm_name": original_arm,
            "version": era.version,
            "effective_from_ts": era.effective_from_ts,
            "status": era.status,
        }
        return LateAttributionDecision(
            experiment_id=experiment.experiment_id,
            decision=LATE_ORIGINAL_VERSION,
            reason_code=REASON_LATE_VERIFIABLE_ORIGINAL,
            requested_experiment_version=current_version,
            attributed_experiment_version=era.version,
            scan_time_effective_version=era.version,
            scan_time_status=era.status,
            assigned_arm=original_arm,
            is_fallback=False,
            evidence=evidence,
        )

    def _baseline_decision(
        self,
        experiment: CanteenExperiment,
        bucket_id: int,
        base_evidence: dict[str, Any],
        reason_code: str,
        scan_time_version: int | None,
        scan_time_status: str | None,
    ) -> LateAttributionDecision:
        evidence = dict(base_evidence)
        evidence["attribution_basis"] = "current_baseline_control_arm"
        evidence["baseline_reason"] = reason_code
        return LateAttributionDecision(
            experiment_id=experiment.experiment_id,
            decision=LATE_CURRENT_BASELINE,
            reason_code=reason_code,
            requested_experiment_version=experiment.version,
            attributed_experiment_version=experiment.version,
            scan_time_effective_version=scan_time_version,
            scan_time_status=scan_time_status,
            assigned_arm=experiment.control_arm,
            is_fallback=True,
            evidence=evidence,
        )

    @staticmethod
    def _arm_from_current(experiment: CanteenExperiment, bucket_id: int) -> str:
        if experiment.status == ExperimentStatus.KILLED_FALLBACK_CONTROL:
            return experiment.control_arm
        for bucket_slice in experiment.bucket_slices:
            if bucket_slice.contains(bucket_id):
                return bucket_slice.arm_name
        return experiment.control_arm
