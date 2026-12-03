from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    ExperimentStatus,
)
from campus_canteen_ab.late_attribution_arbiter import (
    LATE_CURRENT_BASELINE,
    LATE_ORIGINAL_VERSION,
    LATE_SAME_VERSION,
    LateAttributionArbiter,
    ON_TIME_DIRECT,
)

CONFIG_PATH = (
    Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
)
EXP_ID = "exp_north_lunch_stagger_v1"
# Fixed clock anchored before the fixed scenario scan timestamps.
FIXED_TS = 1764735000
FIXED_ISO = datetime.fromtimestamp(FIXED_TS, tz=timezone.utc).isoformat()


def _fixed_now_iso() -> str:
    return FIXED_ISO


class TestLateAttributionArbiter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "arbiter.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            _fixed_now_iso,
        ):
            self.catalog.bootstrap_from_config(CONFIG_PATH)
        self.arbiter = LateAttributionArbiter(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_on_time_event_uses_direct_decision(self) -> None:
        exp = self.catalog.get_experiment(EXP_ID)
        decision = self.arbiter.adjudicate(
            request_id="req-ot",
            experiment=exp,
            bucket_id=10,
            scan_event_ts=FIXED_TS + 5,
            is_late=False,
            lateness_sec=0,
            watermark_ts=FIXED_TS + 5,
        )
        self.assertEqual(decision.decision, ON_TIME_DIRECT)
        self.assertEqual(decision.attributed_experiment_version, 1)
        self.assertFalse(decision.is_fallback)

    def test_late_same_version_keeps_current_assignment(self) -> None:
        exp = self.catalog.get_experiment(EXP_ID)
        decision = self.arbiter.adjudicate(
            request_id="req-late-same",
            experiment=exp,
            bucket_id=10,
            scan_event_ts=FIXED_TS + 30,
            is_late=True,
            lateness_sec=30,
            watermark_ts=FIXED_TS + 60,
            arrival_clock_ts=FIXED_TS + 60,
        )
        self.assertEqual(decision.decision, LATE_SAME_VERSION)
        self.assertEqual(decision.attributed_experiment_version, 1)

    def _bump_to_version_two(self) -> None:
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: datetime.fromtimestamp(FIXED_TS + 200, tz=timezone.utc).isoformat(),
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

    def test_verifiable_late_scan_kept_on_superseded_original_version(self) -> None:
        self._bump_to_version_two()
        exp_v2 = self.catalog.get_experiment(EXP_ID)
        self.assertEqual(exp_v2.version, 2)
        # Scan physically happened at FIXED_TS+100, when v1 was still active
        # (v2 only became effective at FIXED_TS+200); it arrives late after v2.
        decision = self.arbiter.adjudicate(
            request_id="req-late-original",
            experiment=exp_v2,
            bucket_id=9900,
            scan_event_ts=FIXED_TS + 100,
            is_late=True,
            lateness_sec=120,
            watermark_ts=FIXED_TS + 220,
            arrival_clock_ts=FIXED_TS + 220,
        )
        self.assertEqual(decision.decision, LATE_ORIGINAL_VERSION)
        self.assertEqual(decision.attributed_experiment_version, 1)
        self.assertEqual(decision.scan_time_effective_version, 1)
        self.assertEqual(decision.scan_time_status, ExperimentStatus.ACTIVE.value)
        self.assertFalse(decision.is_fallback)
        # The v1 slice (thirds) is reconstructed from the revision history.
        self.assertIn(decision.assigned_arm, {
            "control", "stagger_eta_penalized", "stagger_ips_balanced"
        })
        self.assertTrue(decision.evidence["attribution_basis"])
        self.assertEqual(
            decision.evidence["attributed_arm_evidence"]["version"], 1
        )

    def test_late_scan_before_any_revision_falls_to_baseline(self) -> None:
        self._bump_to_version_two()
        exp_v2 = self.catalog.get_experiment(EXP_ID)
        # No revision can be effective before the v1 creation timestamp FIXED_TS.
        decision = self.arbiter.adjudicate(
            request_id="req-ancient",
            experiment=exp_v2,
            bucket_id=42,
            scan_event_ts=FIXED_TS - 50,
            is_late=True,
            lateness_sec=300,
            watermark_ts=FIXED_TS + 250,
            arrival_clock_ts=FIXED_TS + 250,
        )
        self.assertEqual(decision.decision, LATE_CURRENT_BASELINE)
        self.assertEqual(decision.assigned_arm, exp_v2.control_arm)
        self.assertTrue(decision.is_fallback)
        self.assertEqual(decision.attributed_experiment_version, 2)
        self.assertEqual(
            decision.reason_code, "no_experiment_revision_before_scan_ts"
        )

    def test_late_scan_under_killed_era_is_not_revived_to_old_version(self) -> None:
        self._bump_to_version_two()
        with mock.patch(
            "campus_canteen_ab.canteen_exp_catalog.service._utc_now_iso",
            lambda: datetime.fromtimestamp(FIXED_TS + 400, tz=timezone.utc).isoformat(),
        ):
            self.catalog.transition_experiment_status(
                experiment_id=EXP_ID,
                new_status=ExperimentStatus.KILLED_FALLBACK_CONTROL,
                expected_version=2,
                actor="guardrail",
                reason="sla_breach",
                force_control_only=True,
            )
        exp_killed = self.catalog.get_experiment(EXP_ID)
        self.assertEqual(exp_killed.version, 3)
        # A late scan arriving while the current version is on control
        # fallback must not be revived onto an experimental arm.
        decision = self.arbiter.adjudicate(
            request_id="req-late-killed-era",
            experiment=exp_killed,
            bucket_id=77,
            scan_event_ts=FIXED_TS + 420,
            is_late=True,
            lateness_sec=60,
            watermark_ts=FIXED_TS + 480,
            arrival_clock_ts=FIXED_TS + 480,
        )
        self.assertEqual(decision.decision, LATE_CURRENT_BASELINE)
        self.assertEqual(decision.assigned_arm, exp_killed.control_arm)
        self.assertEqual(decision.reason_code, "scan_time_experiment_status_not_active")
        self.assertEqual(decision.scan_time_status, "KILLED_FALLBACK_CONTROL")


if __name__ == "__main__":
    unittest.main()
