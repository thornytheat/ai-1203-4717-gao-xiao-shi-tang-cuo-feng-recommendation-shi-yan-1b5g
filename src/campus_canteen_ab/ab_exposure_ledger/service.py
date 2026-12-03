from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from campus_canteen_ab.canteen_exp_catalog.contracts import (
    CanteenExperiment,
    ExperimentStatus,
)
from campus_canteen_ab.salt_bucket_router.contracts import BucketAssignment

from .contracts import (
    AtomicExportReceipt,
    ExposureLedgerEntry,
    LedgerConsistencyReport,
    LedgerIntegrityError,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _build_exposure_id(assignment: BucketAssignment) -> str:
    raw = (
        f"{assignment.request_id}::{assignment.layer_id}::"
        f"{assignment.experiment_id}::v{assignment.experiment_version}"
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _build_layer_dedup_key(assignment: BucketAssignment) -> str:
    """Stable per (request, layer) key so cross-version retries book one exposure."""
    raw = f"{assignment.request_id}::{assignment.layer_id}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


# Routing-time attribution decisions persisted on each exposure row.
_DECISION_ON_TIME_DIRECT = "ON_TIME_DIRECT"
_DECISION_LATE_SAME_VERSION = "LATE_SAME_VERSION"
_DECISION_LATE_ORIGINAL_VERSION = "LATE_ORIGINAL_VERSION"
_DECISION_LATE_CURRENT_BASELINE = "LATE_CURRENT_BASELINE"
_VALID_ATTRIBUTION_DECISIONS = frozenset(
    {
        _DECISION_ON_TIME_DIRECT,
        _DECISION_LATE_SAME_VERSION,
        _DECISION_LATE_ORIGINAL_VERSION,
        _DECISION_LATE_CURRENT_BASELINE,
    }
)


class AbExposureLedger:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _initialize_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ab_exposure_ledger (
                    exposure_id TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL,
                    student_id TEXT NOT NULL,
                    canteen_id TEXT NOT NULL,
                    meal_period TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    experiment_version INTEGER NOT NULL,
                    bucket_id INTEGER NOT NULL,
                    assigned_arm TEXT NOT NULL,
                    is_fallback INTEGER NOT NULL,
                    is_late INTEGER NOT NULL,
                    lateness_sec INTEGER NOT NULL,
                    watermark_ts INTEGER NOT NULL,
                    routing_status TEXT NOT NULL,
                    conflict_matrix_hash TEXT NOT NULL,
                    kill_switch_state TEXT NOT NULL,
                    recorded_at TEXT NOT NULL,
                    attribution_decision TEXT NOT NULL DEFAULT 'ON_TIME_DIRECT',
                    scan_time_experiment_version INTEGER,
                    scan_time_status TEXT,
                    attribution_evidence_json TEXT NOT NULL DEFAULT '{}'
                );

                CREATE INDEX IF NOT EXISTS idx_ledger_experiment
                    ON ab_exposure_ledger(experiment_id, experiment_version);
                CREATE INDEX IF NOT EXISTS idx_ledger_canteen_period
                    ON ab_exposure_ledger(canteen_id, meal_period);

                CREATE TABLE IF NOT EXISTS ab_exposure_layer_dedup (
                    layer_dedup_key TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    experiment_version INTEGER NOT NULL,
                    exposure_id TEXT NOT NULL,
                    recorded_at TEXT NOT NULL
                );
                """
            )
            self._migrate_legacy_schema(conn)

    def _migrate_legacy_schema(self, conn: sqlite3.Connection) -> None:
        existing_columns = {
            row["name"] for row in conn.execute("PRAGMA table_info(ab_exposure_ledger)").fetchall()
        }
        added_columns = [
            ("attribution_decision", "TEXT NOT NULL DEFAULT 'ON_TIME_DIRECT'"),
            ("scan_time_experiment_version", "INTEGER"),
            ("scan_time_status", "TEXT"),
            ("attribution_evidence_json", "TEXT NOT NULL DEFAULT '{}'"),
        ]
        for column_name, column_ddl in added_columns:
            if column_name not in existing_columns:
                conn.execute(
                    f"ALTER TABLE ab_exposure_ledger ADD COLUMN {column_name} {column_ddl}"
                )
        self._backfill_layer_dedup(conn)

    def _backfill_layer_dedup(self, conn: sqlite3.Connection) -> None:
        """Seed the layer-level dedup table from pre-existing ledger rows.

        Rows are backfilled in recorded/exposure order so the first booking of
        every (request_id, layer_id) pair wins, matching the INSERT OR IGNORE
        semantics applied to new cross-version retries.
        """
        rows = conn.execute(
            """
            SELECT exposure_id, request_id, layer_id, experiment_id,
                   experiment_version, recorded_at
            FROM ab_exposure_ledger
            ORDER BY recorded_at ASC, exposure_id ASC
            """
        ).fetchall()
        for row in rows:
            dedup_key = hashlib.sha256(
                f"{row['request_id']}::{row['layer_id']}".encode("utf-8")
            ).hexdigest()[:24]
            conn.execute(
                """
                INSERT OR IGNORE INTO ab_exposure_layer_dedup (
                    layer_dedup_key, request_id, layer_id, experiment_id,
                    experiment_version, exposure_id, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dedup_key,
                    row["request_id"],
                    row["layer_id"],
                    row["experiment_id"],
                    int(row["experiment_version"]),
                    row["exposure_id"],
                    row["recorded_at"],
                ),
            )

    def record_assignments(
        self,
        assignments: Sequence[BucketAssignment],
        conflict_matrix_hash: str,
        kill_switch_states: dict[str, str] | None = None,
    ) -> dict[str, int]:
        clean_hash = str(conflict_matrix_hash).strip()
        if not clean_hash:
            raise LedgerIntegrityError("conflict_matrix_hash must be non-empty when recording exposures")
        state_map = dict(kill_switch_states or {})
        timestamp = _utc_now_iso()
        inserted = 0
        skipped_duplicates = 0
        skipped_layer_duplicates = 0

        with self._connect() as conn:
            for item in assignments:
                if item.experiment_version <= 0:
                    raise LedgerIntegrityError(
                        f"Invalid experiment_version {item.experiment_version} for {item.experiment_id}"
                    )
                decision = str(getattr(item, "attribution_decision", "") or "")
                if item.is_late and decision not in _VALID_ATTRIBUTION_DECISIONS:
                    raise LedgerIntegrityError(
                        f"Late exposure for {item.experiment_id}/{item.request_id} "
                        f"requires an attribution decision, got {decision!r}"
                    )
                if (
                    item.is_late
                    and decision == _DECISION_LATE_ORIGINAL_VERSION
                    and not getattr(item, "attribution_evidence", None)
                ):
                    raise LedgerIntegrityError(
                        f"Original-version late exposure {item.request_id} must carry "
                        "reconstructable attribution evidence"
                    )
                layer_dedup_key = _build_layer_dedup_key(item)
                existing_dedup = conn.execute(
                    "SELECT exposure_id FROM ab_exposure_layer_dedup WHERE layer_dedup_key = ?",
                    (layer_dedup_key,),
                ).fetchone()
                if existing_dedup is not None:
                    skipped_layer_duplicates += 1
                    continue

                exposure_id = _build_exposure_id(item)
                ks_state = state_map.get(
                    item.experiment_id,
                    ExperimentStatus.KILLED_FALLBACK_CONTROL.value
                    if item.reason_code == "KILL_SWITCH_CONTROL_FALLBACK"
                    else ExperimentStatus.ACTIVE.value,
                )
                scan_time_status = getattr(item, "scan_time_status", None)
                if (
                    decision == _DECISION_LATE_ORIGINAL_VERSION
                    and scan_time_status is not None
                ):
                    # The governing kill-switch state is the one in effect when
                    # the scan physically happened, not the post-arrival state.
                    ks_state = str(scan_time_status)
                evidence = dict(getattr(item, "attribution_evidence", None) or {})
                cursor = conn.execute(
                    """
                    INSERT OR IGNORE INTO ab_exposure_ledger (
                        exposure_id, request_id, student_id, canteen_id, meal_period,
                        layer_id, experiment_id, experiment_version, bucket_id, assigned_arm,
                        is_fallback, is_late, lateness_sec, watermark_ts, routing_status,
                        conflict_matrix_hash, kill_switch_state, recorded_at,
                        attribution_decision, scan_time_experiment_version,
                        scan_time_status, attribution_evidence_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        exposure_id,
                        item.request_id,
                        item.student_id,
                        item.canteen_id,
                        item.meal_period,
                        item.layer_id,
                        item.experiment_id,
                        item.experiment_version,
                        item.bucket_id,
                        item.assigned_arm,
                        1 if item.is_fallback else 0,
                        1 if item.is_late else 0,
                        item.lateness_sec,
                        item.watermark_ts,
                        item.routing_status,
                        clean_hash,
                        ks_state,
                        timestamp,
                        decision or _DECISION_ON_TIME_DIRECT,
                        getattr(item, "scan_time_experiment_version", None),
                        scan_time_status,
                        json.dumps(evidence, sort_keys=True, ensure_ascii=False),
                    ),
                )
                if cursor.rowcount == 1:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO ab_exposure_layer_dedup (
                            layer_dedup_key, request_id, layer_id, experiment_id,
                            experiment_version, exposure_id, recorded_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            layer_dedup_key,
                            item.request_id,
                            item.layer_id,
                            item.experiment_id,
                            item.experiment_version,
                            exposure_id,
                            timestamp,
                        ),
                    )
                    inserted += 1
                else:
                    skipped_duplicates += 1

        return {
            "inserted": inserted,
            "skipped_duplicates": skipped_duplicates,
            "skipped_layer_duplicates": skipped_layer_duplicates,
        }

    def _row_to_entry(self, row: sqlite3.Row) -> ExposureLedgerEntry:
        raw_evidence = row["attribution_evidence_json"]
        try:
            evidence_payload = json.loads(raw_evidence) if raw_evidence else {}
        except (TypeError, json.JSONDecodeError):
            evidence_payload = {}
        return ExposureLedgerEntry(
            exposure_id=row["exposure_id"],
            request_id=row["request_id"],
            student_id=row["student_id"],
            canteen_id=row["canteen_id"],
            meal_period=row["meal_period"],
            layer_id=row["layer_id"],
            experiment_id=row["experiment_id"],
            experiment_version=int(row["experiment_version"]),
            bucket_id=int(row["bucket_id"]),
            assigned_arm=row["assigned_arm"],
            is_fallback=bool(row["is_fallback"]),
            is_late=bool(row["is_late"]),
            lateness_sec=int(row["lateness_sec"]),
            watermark_ts=int(row["watermark_ts"]),
            routing_status=row["routing_status"],
            conflict_matrix_hash=row["conflict_matrix_hash"],
            kill_switch_state=row["kill_switch_state"],
            recorded_at=row["recorded_at"],
            attribution_decision=row["attribution_decision"],
            scan_time_experiment_version=(
                int(row["scan_time_experiment_version"])
                if row["scan_time_experiment_version"] is not None
                else None
            ),
            scan_time_status=row["scan_time_status"],
            attribution_evidence=dict(evidence_payload),
        )

    def list_entries(
        self,
        experiment_id: str | None = None,
        limit: int | None = None,
    ) -> list[ExposureLedgerEntry]:
        params: list[object] = []
        where_sql = ""
        if experiment_id:
            where_sql = "WHERE experiment_id = ?"
            params.append(experiment_id)
        limit_sql = ""
        if limit is not None and limit > 0:
            limit_sql = "LIMIT ?"
            params.append(int(limit))
        query = (
            f"SELECT * FROM ab_exposure_ledger {where_sql} "
            f"ORDER BY recorded_at ASC, exposure_id ASC {limit_sql}"
        )
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._row_to_entry(row) for row in rows]

    def count_arms(self, experiment_id: str, experiment_version: int | None = None) -> dict[str, int]:
        with self._connect() as conn:
            if experiment_version is not None:
                rows = conn.execute(
                    """
                    SELECT assigned_arm, COUNT(*) AS cnt
                    FROM ab_exposure_ledger
                    WHERE experiment_id = ? AND experiment_version = ?
                    GROUP BY assigned_arm
                    ORDER BY assigned_arm ASC
                    """,
                    (experiment_id, int(experiment_version)),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT assigned_arm, COUNT(*) AS cnt
                    FROM ab_exposure_ledger
                    WHERE experiment_id = ?
                    GROUP BY assigned_arm
                    ORDER BY assigned_arm ASC
                    """,
                    (experiment_id,),
                ).fetchall()
        return {row["assigned_arm"]: int(row["cnt"]) for row in rows}

    def verify_consistency(self, experiment: CanteenExperiment) -> LedgerConsistencyReport:
        entries = self.list_entries(experiment_id=experiment.experiment_id)
        arm_counts: dict[str, int] = defaultdict(int)
        versions: set[int] = set()
        hashes: set[str] = set()
        on_time = 0
        late_accepted = 0
        killed_entries = 0
        killed_violations = 0
        missing_hash_violations = 0
        late_original_version = 0
        late_current_baseline = 0
        late_same_version = 0
        unattributed_late_violations = 0
        original_evidence_violations = 0
        violations: list[str] = []
        seen_layer_keys: set[tuple[str, str]] = set()
        layer_duplicate_violations = 0

        for entry in entries:
            arm_counts[entry.assigned_arm] += 1
            versions.add(entry.experiment_version)
            if entry.conflict_matrix_hash.strip():
                hashes.add(entry.conflict_matrix_hash)
            else:
                missing_hash_violations += 1

            if entry.is_late:
                late_accepted += 1
            else:
                on_time += 1

            if entry.kill_switch_state == ExperimentStatus.KILLED_FALLBACK_CONTROL.value:
                killed_entries += 1
                if entry.assigned_arm != experiment.control_arm:
                    killed_violations += 1

            layer_key = (entry.request_id, entry.layer_id)
            if layer_key in seen_layer_keys:
                layer_duplicate_violations += 1
            seen_layer_keys.add(layer_key)

            if entry.is_late:
                decision = entry.attribution_decision
                if decision not in _VALID_ATTRIBUTION_DECISIONS:
                    unattributed_late_violations += 1
                elif decision == _DECISION_LATE_ORIGINAL_VERSION:
                    late_original_version += 1
                    if not entry.attribution_evidence:
                        original_evidence_violations += 1
                    if entry.scan_time_experiment_version != entry.experiment_version:
                        original_evidence_violations += 1
                elif decision == _DECISION_LATE_CURRENT_BASELINE:
                    late_current_baseline += 1
                elif decision == _DECISION_LATE_SAME_VERSION:
                    late_same_version += 1

        total = len(entries)
        if on_time + late_accepted != total:
            violations.append(f"time_partition_mismatch:{on_time}+{late_accepted}!={total}")
        if killed_violations > 0:
            violations.append(f"killed_state_non_control_leakage:{killed_violations}")
        if missing_hash_violations > 0:
            violations.append(f"missing_conflict_matrix_hash:{missing_hash_violations}")
        if layer_duplicate_violations > 0:
            violations.append(f"layer_level_duplicate_exposure:{layer_duplicate_violations}")
        if unattributed_late_violations > 0:
            violations.append(f"unattributed_late_exposure:{unattributed_late_violations}")
        if original_evidence_violations > 0:
            violations.append(
                f"original_version_missing_verifiable_evidence:{original_evidence_violations}"
            )
        if late_accepted != (
            late_original_version + late_current_baseline + late_same_version
        ):
            violations.append(
                "late_attribution_partition_mismatch:"
                f"{late_original_version}+{late_current_baseline}+{late_same_version}"
                f"!={late_accepted}"
            )

        return LedgerConsistencyReport(
            experiment_id=experiment.experiment_id,
            total_entries=total,
            on_time_entries=on_time,
            late_accepted_entries=late_accepted,
            killed_state_entries=killed_entries,
            killed_non_control_violations=killed_violations,
            missing_hash_violations=missing_hash_violations,
            arm_counts=dict(sorted(arm_counts.items())),
            distinct_versions=tuple(sorted(versions)),
            distinct_matrix_hashes=tuple(sorted(hashes)),
            is_consistent=not violations,
            violation_messages=tuple(violations),
            late_original_version_entries=late_original_version,
            late_current_baseline_entries=late_current_baseline,
            late_same_version_entries=late_same_version,
            layer_duplicate_violations=layer_duplicate_violations,
            unattributed_late_violations=unattributed_late_violations,
            original_version_evidence_violations=original_evidence_violations,
        )

    def export_atomic_json(
        self,
        output_path: str | Path,
        experiment_id: str | None = None,
    ) -> AtomicExportReceipt:
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        entries = self.list_entries(experiment_id=experiment_id)
        exported_at = _utc_now_iso()
        records_payload = [entry.to_dict() for entry in entries]
        canonical_records = json.dumps(
            records_payload, sort_keys=True, ensure_ascii=False
        ).encode("utf-8")
        checksum = hashlib.sha256(canonical_records).hexdigest()

        envelope = {
            "schema_version": "1.1",
            "exported_at": exported_at,
            "filter_experiment_id": experiment_id,
            "record_count": len(records_payload),
            "sha256_checksum": checksum,
            "records": records_payload,
        }
        serialized = json.dumps(envelope, indent=2, ensure_ascii=False) + "\n"
        tmp_path = target.parent / f".{target.name}.{os.getpid()}.tmp"
        try:
            with tmp_path.open("w", encoding="utf-8") as handle:
                handle.write(serialized)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, target)
        finally:
            if tmp_path.exists():
                tmp_path.unlink()

        return AtomicExportReceipt(
            output_path=str(target),
            record_count=len(records_payload),
            sha256_checksum=checksum,
            exported_at=exported_at,
            filter_experiment_id=experiment_id,
        )
