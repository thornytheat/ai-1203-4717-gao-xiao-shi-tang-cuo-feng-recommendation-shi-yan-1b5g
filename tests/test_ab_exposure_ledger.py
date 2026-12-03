from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from campus_canteen_ab.ab_exposure_ledger import (
    AbExposureLedger,
    LedgerIntegrityError,
)
from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    ExperimentStatus,
)
from campus_canteen_ab.salt_bucket_router import BucketAssignment


def _make_assignment(
    request_id: str,
    arm_name: str,
    version: int = 1,
    is_late: bool = False,
    lateness_sec: int = 0,
    reason_code: str = "BUCKET_MATCH",
    attribution_decision: str | None = None,
    attribution_evidence: dict | None = None,
    scan_time_experiment_version: int | None = None,
    scan_time_status: str | None = None,
) -> BucketAssignment:
    decision = (
        attribution_decision
        if attribution_decision is not None
        else ("LATE_SAME_VERSION" if is_late else "ON_TIME_DIRECT")
    )
    return BucketAssignment(
        request_id=request_id,
        student_id=f"stu-{request_id}",
        canteen_id="north_hall_1",
        meal_period="lunch",
        layer_id="layer_stagger_rank",
        experiment_id="exp_north_lunch_stagger_v1",
        experiment_version=version,
        bucket_id=1234,
        assigned_arm=arm_name,
        is_fallback=(reason_code == "KILL_SWITCH_CONTROL_FALLBACK"),
        is_late=is_late,
        lateness_sec=lateness_sec,
        watermark_ts=1764735600,
        routing_status="LATE_ACCEPTED" if is_late else "ON_TIME",
        reason_code=reason_code,
        attribution_decision=decision,
        scan_time_experiment_version=scan_time_experiment_version,
        scan_time_status=scan_time_status,
        attribution_evidence=dict(attribution_evidence or {}),
    )


class TestAbExposureLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "ledger.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        cfg = Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
        self.catalog.bootstrap_from_config(cfg)
        self.ledger = AbExposureLedger(self.db_path)
        self.exp = self.catalog.get_experiment("exp_north_lunch_stagger_v1")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_record_assignments_is_idempotent_on_replay(self) -> None:
        batch = [
            _make_assignment("req-001", "control"),
            _make_assignment("req-002", "stagger_eta_penalized"),
        ]
        first = self.ledger.record_assignments(batch, conflict_matrix_hash="abc123hash")
        second = self.ledger.record_assignments(batch, conflict_matrix_hash="abc123hash")
        self.assertEqual(
            first,
            {"inserted": 2, "skipped_duplicates": 0, "skipped_layer_duplicates": 0},
        )
        self.assertEqual(
            second,
            {"inserted": 0, "skipped_duplicates": 0, "skipped_layer_duplicates": 2},
        )
        self.assertEqual(len(self.ledger.list_entries("exp_north_lunch_stagger_v1")), 2)

    def test_binds_version_matrix_hash_and_late_markers(self) -> None:
        batch = [
            _make_assignment("req-on-time", "control", version=1, is_late=False, lateness_sec=0),
            _make_assignment("req-late", "stagger_ips_balanced", version=1, is_late=True, lateness_sec=420),
        ]
        self.ledger.record_assignments(batch, conflict_matrix_hash="matrix-hash-v1")
        report = self.ledger.verify_consistency(self.exp)
        self.assertTrue(report.is_consistent)
        self.assertEqual(report.total_entries, 2)
        self.assertEqual(report.on_time_entries, 1)
        self.assertEqual(report.late_accepted_entries, 1)
        self.assertEqual(report.distinct_matrix_hashes, ("matrix-hash-v1",))
        self.assertEqual(report.distinct_versions, (1,))

    def test_consistency_detects_killed_state_non_control_leakage(self) -> None:
        leaked = _make_assignment(
            "req-leak",
            "stagger_eta_penalized",
            version=2,
            reason_code="BUCKET_MATCH",
        )
        self.ledger.record_assignments(
            [leaked],
            conflict_matrix_hash="matrix-hash-v2",
            kill_switch_states={
                "exp_north_lunch_stagger_v1": ExperimentStatus.KILLED_FALLBACK_CONTROL.value
            },
        )
        report = self.ledger.verify_consistency(self.exp)
        self.assertFalse(report.is_consistent)
        self.assertEqual(report.killed_non_control_violations, 1)

    def test_consistency_passes_when_killed_state_routes_only_control(self) -> None:
        safe_fallback = _make_assignment(
            "req-safe-ctrl",
            "control",
            version=2,
            reason_code="KILL_SWITCH_CONTROL_FALLBACK",
        )
        self.ledger.record_assignments(
            [safe_fallback],
            conflict_matrix_hash="matrix-hash-v2",
            kill_switch_states={
                "exp_north_lunch_stagger_v1": ExperimentStatus.KILLED_FALLBACK_CONTROL.value
            },
        )
        report = self.ledger.verify_consistency(self.exp)
        self.assertTrue(report.is_consistent)
        self.assertEqual(report.killed_state_entries, 1)
        self.assertEqual(report.killed_non_control_violations, 0)

    def test_atomic_json_export_produces_valid_checksum_and_no_tmp_files(self) -> None:
        batch = [
            _make_assignment("req-e1", "control"),
            _make_assignment("req-e2", "stagger_eta_penalized"),
        ]
        self.ledger.record_assignments(batch, conflict_matrix_hash="hash-export-01")
        export_path = Path(self._tmp.name) / "exports" / "ledger_snapshot.json"
        receipt = self.ledger.export_atomic_json(export_path, experiment_id="exp_north_lunch_stagger_v1")
        self.assertEqual(receipt.record_count, 2)
        self.assertTrue(export_path.is_file())
        leftover_tmp = list(export_path.parent.glob("*.tmp"))
        self.assertEqual(leftover_tmp, [])

        loaded = json.loads(export_path.read_text(encoding="utf-8"))
        recomputed = hashlib.sha256(
            json.dumps(loaded["records"], sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        self.assertEqual(loaded["sha256_checksum"], receipt.sha256_checksum)
        self.assertEqual(recomputed, receipt.sha256_checksum)

    def test_count_arms_filters_by_experiment_version(self) -> None:
        self.ledger.record_assignments(
            [
                _make_assignment("req-v1-a", "control", version=1),
                _make_assignment("req-v1-b", "stagger_eta_penalized", version=1),
                _make_assignment("req-v2-a", "control", version=2),
            ],
            conflict_matrix_hash="hash-ver",
        )
        v1_counts = self.ledger.count_arms("exp_north_lunch_stagger_v1", experiment_version=1)
        v2_counts = self.ledger.count_arms("exp_north_lunch_stagger_v1", experiment_version=2)
        self.assertEqual(v1_counts, {"control": 1, "stagger_eta_penalized": 1})
        self.assertEqual(v2_counts, {"control": 1})

    def test_blank_matrix_hash_or_invalid_version_raises_integrity_error(self) -> None:
        with self.assertRaises(LedgerIntegrityError):
            self.ledger.record_assignments(
                [_make_assignment("req-bad-hash", "control")],
                conflict_matrix_hash="   ",
            )
        with self.assertRaises(LedgerIntegrityError):
            self.ledger.record_assignments(
                [_make_assignment("req-bad-ver", "control", version=0)],
                conflict_matrix_hash="valid-hash",
            )

    def test_late_exposure_requires_attribution_decision_and_evidence(self) -> None:
        bare_late = _make_assignment(
            "req-bare-late", "control", is_late=True, attribution_decision=""
        )
        with self.assertRaises(LedgerIntegrityError):
            self.ledger.record_assignments(
                [bare_late], conflict_matrix_hash="hash-attrib"
            )

        unsupported_evidence = _make_assignment(
            "req-original-no-evidence",
            "stagger_eta_penalized",
            version=1,
            is_late=True,
            attribution_decision="LATE_ORIGINAL_VERSION",
            attribution_evidence={},
        )
        with self.assertRaises(LedgerIntegrityError):
            self.ledger.record_assignments(
                [unsupported_evidence], conflict_matrix_hash="hash-attrib"
            )

    def test_cross_version_retry_on_same_layer_is_booked_once(self) -> None:
        first = _make_assignment(
            "req-cross-ver",
            "stagger_ips_balanced",
            version=1,
            is_late=True,
            attribution_decision="LATE_ORIGINAL_VERSION",
            attribution_evidence={"attribution_basis": "revision_history_reconstruction"},
            scan_time_experiment_version=1,
            scan_time_status="ACTIVE",
        )
        # The weak-network retry arrives after the experiment bumped to v2, so
        # the version-suffixed exposure_id changes but the layer key does not.
        retry = _make_assignment(
            "req-cross-ver",
            "control",
            version=2,
            is_late=True,
            attribution_decision="LATE_CURRENT_BASELINE",
            attribution_evidence={"baseline_reason": "superseded"},
            scan_time_experiment_version=1,
            scan_time_status="ACTIVE",
        )
        first_write = self.ledger.record_assignments(
            [first], conflict_matrix_hash="hash-v1"
        )
        retry_write = self.ledger.record_assignments(
            [retry], conflict_matrix_hash="hash-v2"
        )
        self.assertEqual(first_write["inserted"], 1)
        self.assertEqual(retry_write["inserted"], 0)
        self.assertEqual(retry_write["skipped_layer_duplicates"], 1)

        entries = self.ledger.list_entries("exp_north_lunch_stagger_v1")
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].experiment_version, 1)
        report = self.ledger.verify_consistency(self.exp)
        self.assertTrue(report.is_consistent)
        self.assertEqual(report.layer_duplicate_violations, 0)
        self.assertEqual(report.late_original_version_entries, 1)

    def test_legacy_schema_migrates_and_backfills_layer_dedup(self) -> None:
        import sqlite3

        legacy_db = Path(self._tmp.name) / "legacy.sqlite3"
        conn = sqlite3.connect(str(legacy_db))
        conn.executescript(
            """
            CREATE TABLE ab_exposure_ledger (
                exposure_id TEXT PRIMARY KEY, request_id TEXT NOT NULL,
                student_id TEXT NOT NULL, canteen_id TEXT NOT NULL,
                meal_period TEXT NOT NULL, layer_id TEXT NOT NULL,
                experiment_id TEXT NOT NULL, experiment_version INTEGER NOT NULL,
                bucket_id INTEGER NOT NULL, assigned_arm TEXT NOT NULL,
                is_fallback INTEGER NOT NULL, is_late INTEGER NOT NULL,
                lateness_sec INTEGER NOT NULL, watermark_ts INTEGER NOT NULL,
                routing_status TEXT NOT NULL, conflict_matrix_hash TEXT NOT NULL,
                kill_switch_state TEXT NOT NULL, recorded_at TEXT NOT NULL
            );
            INSERT INTO ab_exposure_ledger VALUES (
                'exp-legacy-1', 'req-legacy', 'stu-1', 'north_hall_1', 'lunch',
                'layer_stagger_rank', 'exp_north_lunch_stagger_v1', 1, 10,
                'control', 0, 0, 0, 100, 'ON_TIME', 'hash-old', 'ACTIVE', '2026-01-01T00:00:00+00:00'
            );
            """
        )
        conn.commit()
        conn.close()

        migrated = AbExposureLedger(legacy_db)
        entries = migrated.list_entries("exp_north_lunch_stagger_v1")
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].attribution_decision, "ON_TIME_DIRECT")
        # The backfilled layer key blocks a duplicate replay of the legacy row.
        write = migrated.record_assignments(
            [_make_assignment("req-legacy", "control")],
            conflict_matrix_hash="hash-new",
        )
        self.assertEqual(write["skipped_layer_duplicates"], 1)
        self.assertEqual(len(migrated.list_entries("exp_north_lunch_stagger_v1")), 1)


if __name__ == "__main__":
    unittest.main()
