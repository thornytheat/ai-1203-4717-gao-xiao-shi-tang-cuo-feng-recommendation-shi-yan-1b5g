from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from campus_canteen_ab.ab_exposure_ledger import AbExposureLedger
from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    ExperimentStatus,
)
from campus_canteen_ab.late_attribution_arbiter import (
    LATE_CURRENT_BASELINE,
    LATE_ORIGINAL_VERSION,
    LateAttributionArbiter,
)
from campus_canteen_ab.salt_bucket_router import (
    DiningRequest,
    SaltBucketRouter,
    WatermarkStore,
)

CONFIG_PATH = (
    Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
)
EXP_ID = "exp_north_lunch_stagger_v1"
CANTEEN = "north_hall_1"
FIXED_TS = 1764735000


def _iso_at(offset: int) -> str:
    return datetime.fromtimestamp(FIXED_TS + offset, tz=timezone.utc).isoformat()


def _req(request_id: str, event_ts: int, student_id: str | None = None) -> DiningRequest:
    return DiningRequest(
        request_id=request_id,
        student_id=student_id or f"stu-{request_id}",
        canteen_id=CANTEEN,
        meal_period="lunch",
        event_ts=event_ts,
        stall_candidates=("N1-01", "N1-03"),
    )


class TestWatermarkPersistence(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "wm.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: _iso_at(0),
        ):
            self.snapshot = self.catalog.bootstrap_from_config(CONFIG_PATH)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_watermark_survives_router_recreation_and_never_regresses(self) -> None:
        store = WatermarkStore(self.db_path)
        router_a = SaltBucketRouter(self.snapshot, allowed_lateness_sec=600, watermark_store=store)
        # Lead event pushes the durable watermark to FIXED_TS+1000.
        router_a.route_request(_req("lead", FIXED_TS + 1000))
        # A late event within the window is accepted and must not lower the mark.
        assignments, dropped = router_a.route_request(_req("late-300s", FIXED_TS + 700))
        self.assertIsNone(dropped)
        self.assertTrue(assignments[0].is_late)

        # Simulate a service restart: brand new router/store over the same DB.
        store_b = WatermarkStore(self.db_path)
        router_b = SaltBucketRouter(self.snapshot, allowed_lateness_sec=600, watermark_store=store_b)
        status = router_b.get_watermark_status(CANTEEN)
        self.assertEqual(status.watermark_ts, FIXED_TS + 1000)
        self.assertEqual(status.on_time_count, 1)
        self.assertEqual(status.late_accepted_count, 1)

        # The same scan that was accepted before restart is now judged against
        # the restored boundary: it must not silently become on-time again.
        assignments_b, dropped_b = router_b.route_request(_req("late-300s-retry", FIXED_TS + 700))
        self.assertIsNone(dropped_b)
        self.assertTrue(assignments_b[0].is_late)
        self.assertEqual(assignments_b[0].lateness_sec, 300)

        # An older timestamp beyond the tolerance window is dropped post-restart.
        _, dropped_old = router_b.route_request(_req("too-late", FIXED_TS - 10))
        self.assertIsNotNone(dropped_old)
        self.assertEqual(dropped_old["routing_status"], "LATE_DROPPED")

        # The persisted high-water mark never moves backwards even if asked to.
        self.assertEqual(store_b.get_watermark_ts(CANTEEN), FIXED_TS + 1000)

    def test_in_memory_router_without_store_keeps_legacy_behavior(self) -> None:
        router = SaltBucketRouter(self.snapshot, allowed_lateness_sec=600)
        assignments, dropped = router.route_request(_req("legacy", FIXED_TS))
        self.assertIsNone(dropped)
        self.assertFalse(assignments[0].is_late)
        self.assertEqual(router.get_watermark_status(CANTEEN).watermark_ts, FIXED_TS)


class TestRouterLateAttributionIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "router_attr.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: _iso_at(0),
        ):
            self.catalog.bootstrap_from_config(CONFIG_PATH)
        self.store = WatermarkStore(self.db_path)
        self.arbiter = LateAttributionArbiter(self.db_path)
        self.ledger = AbExposureLedger(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _router(self) -> SaltBucketRouter:
        return SaltBucketRouter(
            self.catalog.export_snapshot(),
            allowed_lateness_sec=600,
            watermark_store=self.store,
            arbiter=self.arbiter,
        )

    def test_late_scan_after_version_bump_is_adjudicated_and_booked_once(self) -> None:
        router = self._router()
        # Lead scan establishes the watermark on v1.
        router.route_request(_req("lead", FIXED_TS + 300, "stu-lead"))

        # Experiment is re-versioned at FIXED_TS+200... use a later bump time.
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: _iso_at(400),
        ):
            self.catalog.update_experiment_weights(
                experiment_id=EXP_ID,
                arm_weights={
                    "control": 0.5,
                    "stagger_eta_penalized": 0.25,
                    "stagger_ips_balanced": 0.25,
                },
                expected_version=1,
                actor="operator",
                reason="rebalance",
            )

        # A weak-network retry of a scan physically made at FIXED_TS+100 (v1 era)
        # arrives after the v2 bump, within the 600s tolerance window.
        router = self._router()
        late_assignments, dropped = router.route_request(
            _req("scan-late-v1", FIXED_TS + 100, "stu-late")
        )
        self.assertIsNone(dropped)
        stagger_rows = [a for a in late_assignments if a.experiment_id == EXP_ID]
        self.assertEqual(len(stagger_rows), 1)
        row = stagger_rows[0]
        self.assertTrue(row.is_late)
        self.assertEqual(row.attribution_decision, LATE_ORIGINAL_VERSION)
        self.assertEqual(row.experiment_version, 1)
        self.assertEqual(row.scan_time_experiment_version, 1)
        self.assertTrue(row.attribution_evidence)

        # The same scan is retried again after another version bump; the layer
        # ledger must refuse to book the same (request, layer) a second time.
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: _iso_at(500),
        ):
            self.catalog.update_experiment_weights(
                experiment_id=EXP_ID,
                arm_weights={
                    "control": 0.6,
                    "stagger_eta_penalized": 0.2,
                    "stagger_ips_balanced": 0.2,
                },
                expected_version=2,
                actor="operator",
                reason="rebalance-again",
            )
        router = self._router()
        retry_assignments, _ = router.route_request(
            _req("scan-late-v1", FIXED_TS + 100, "stu-late")
        )

        # First booking of the (request, layer) pair is written once and the
        # consistency report stays clean.
        first_write = self.ledger.record_assignments(
            assignments=late_assignments,
            conflict_matrix_hash="matrix-hash-1",
        )
        self.assertEqual(first_write["inserted"], len(late_assignments))

        # The same scan retried after another version bump must not be booked a
        # second time on the same experiment layer.
        write = self.ledger.record_assignments(
            assignments=retry_assignments,
            conflict_matrix_hash="matrix-hash-x",
        )
        self.assertEqual(write["inserted"], 0)
        self.assertEqual(write["skipped_layer_duplicates"], len(retry_assignments))

        report = self.ledger.verify_consistency(self.catalog.get_experiment(EXP_ID))
        self.assertTrue(report.is_consistent, report.violation_messages)
        self.assertEqual(report.layer_duplicate_violations, 0)
        self.assertEqual(report.late_original_version_entries, 1)
        entries = self.ledger.list_entries(EXP_ID)
        layer_rows = [e for e in entries if e.layer_id == "layer_stagger_rank"]
        self.assertEqual(len(layer_rows), 1)

    def test_unverifiable_late_scan_is_baseline_with_evidence(self) -> None:
        router = self._router()
        router.route_request(_req("lead", FIXED_TS + 300, "stu-lead"))
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: _iso_at(400),
        ):
            self.catalog.update_experiment_weights(
                experiment_id=EXP_ID,
                arm_weights={
                    "control": 0.5,
                    "stagger_eta_penalized": 0.25,
                    "stagger_ips_balanced": 0.25,
                },
                expected_version=1,
                actor="operator",
                reason="rebalance",
            )
        router = self._router()
        # Scan timestamp predates every durable revision -> not reconstructable.
        assignments, dropped = router.route_request(
            _req("ancient-late", FIXED_TS - 50, "stu-ancient")
        )
        self.assertIsNone(dropped)
        row = next(a for a in assignments if a.experiment_id == EXP_ID)
        self.assertEqual(row.attribution_decision, LATE_CURRENT_BASELINE)
        self.assertTrue(row.is_fallback)
        self.assertEqual(row.assigned_arm, "control")
        self.assertEqual(row.experiment_version, 2)
        self.assertIn("baseline_reason", row.attribution_evidence)

    def test_killed_experiment_late_scan_still_routes_to_baseline_control(self) -> None:
        router = self._router()
        router.route_request(_req("lead", FIXED_TS + 300, "stu-lead"))
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: _iso_at(400),
        ):
            self.catalog.transition_experiment_status(
                experiment_id=EXP_ID,
                new_status=ExperimentStatus.KILLED_FALLBACK_CONTROL,
                expected_version=1,
                actor="guardrail",
                reason="sla_breach",
                force_control_only=True,
            )
        router = self._router()
        # A new scan (late relative to the watermark) after the kill must still
        # take the control arm; the kill-switch guardrail is not bypassed.
        assignments, dropped = router.route_request(
            _req("post-kill-late", FIXED_TS + 100, "stu-post-kill")
        )
        self.assertIsNone(dropped)
        row = next(a for a in assignments if a.experiment_id == EXP_ID)
        self.assertEqual(row.assigned_arm, "control")
        self.assertTrue(row.is_fallback)
        self.assertEqual(row.reason_code, "KILL_SWITCH_CONTROL_FALLBACK")
        self.assertEqual(row.experiment_version, 2)
        self.assertEqual(row.attribution_decision, LATE_CURRENT_BASELINE)

        write = self.ledger.record_assignments(
            assignments=assignments,
            conflict_matrix_hash="matrix-hash-killed",
            kill_switch_states={EXP_ID: ExperimentStatus.KILLED_FALLBACK_CONTROL.value},
        )
        self.assertEqual(write["inserted"], len(assignments))
        report = self.ledger.verify_consistency(self.catalog.get_experiment(EXP_ID))
        self.assertTrue(report.is_consistent, report.violation_messages)
        self.assertEqual(report.killed_non_control_violations, 0)


if __name__ == "__main__":
    unittest.main()
