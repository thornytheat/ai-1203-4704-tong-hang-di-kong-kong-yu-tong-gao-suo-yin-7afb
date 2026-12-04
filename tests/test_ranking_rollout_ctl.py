"""Tests for M8 ranking_rollout_ctl.

Covers the task invariants:
- formal dispatch receipts record the exact ranking version used and frozen replay material;
- one release application retried on timeout issues exactly one credential;
- a concurrent NOTAM epoch advance blocks switching routes on stale adjudication;
- the mandatory-coverage gate keeps newly arrived PROHIBITED notams inside the v2 checklist;
- withdrawing v2 stops new v2 dispatch but signed v2 receipts still recompute their order;
- HTTP and CLI surfaces expose adjudication, release, withdrawal, and replay.
"""

from __future__ import annotations

import json
import shutil
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from airline_notam_index.console_entry import entrypoint as cli_entrypoint
from airline_notam_index.dispatch_server import NotamHttpServer
from airline_notam_index.index_orchestrator import NotamIndexOrchestrator
from airline_notam_index.ranking_rollout_ctl import (
    RankingCredentialError,
    RankingRolloutStaleError,
    RankingVersionWithdrawnError,
    normalize_version_id,
)
from airline_notam_index.runtime_cfg import resolve_runtime_config

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_PLANS = json.loads((REPO_ROOT / "sample_data" / "dispatch_flight_plans.json").read_text(encoding="utf-8"))
DELTA_BATCH = json.loads((REPO_ROOT / "sample_data" / "notam_delta_batch.json").read_text(encoding="utf-8"))

TIGHT_V2_CONFIG = {
    "schema": "ranking-versions-v1",
    "default_version": "v1",
    "safety_gate": {"protected_restriction_types": ["PROHIBITED"]},
    "versions": {
        "v1": {
            "label": "stable",
            "checklist_top_n": 10,
            "protected_restriction_types": ["PROHIBITED"],
        },
        "v2": {
            "label": "tight trial checklist",
            "checklist_top_n": 1,
            "protected_restriction_types": ["PROHIBITED"],
            "ranking_weights": {
                "fusion_rrf_k": 24.0,
                "channel_mix": {"grid_proximity": 0.55, "term_relevance": 0.30, "altitude_overlap": 0.15},
                "softmax_scale": 4.0,
                "exposure_decay": 0.72,
                "default_top_n": 1,
            },
        },
    },
}

DROP_BATCH = {
    "batch_code": "BATCH-DROP-001",
    "issuer": "new_notam_feed",
    "records": [
        {
            "notam_id": "A2026-WORK01",
            "action": "UPSERT",
            "grid_cells": ["G31N-121E-L01", "G31N-121E-L02"],
            "lower_m": 0,
            "upper_m": 1000,
            "effective_at": "2026-12-03T02:00:00Z",
            "expiry_at": "2026-12-03T06:00:00Z",
            "restriction_type": "RESTRICTED",
            "summary": "黄浦江沿线无人机测绘与电力巡检编队作业管制 测绘巡检报备",
            "slot_rank": 1,
        },
        {
            "notam_id": "A2026-WORK02",
            "action": "UPSERT",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 0,
            "upper_m": 1000,
            "effective_at": "2026-12-03T02:00:00Z",
            "expiry_at": "2026-12-03T06:00:00Z",
            "restriction_type": "DRONE_SWARM",
            "summary": "钱塘江跨江电力巡检无人机编队 巡检作业",
            "slot_rank": 2,
        },
        {
            "notam_id": "A2026-NEWNOFLY",
            "action": "UPSERT",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 0,
            "upper_m": 1000,
            "effective_at": "2026-12-03T02:00:00Z",
            "expiry_at": "2026-12-03T06:00:00Z",
            "restriction_type": "PROHIBITED",
            "summary": "新到临时空中安保禁飞通告 严禁低空飞行器进入",
            "slot_rank": 1,
        },
    ],
}

DROP_PLAN = {
    "flight_plan_id": "FP-DROP-01",
    "dispatcher": "DSP-DUTY",
    "corridor_grids": ["G31N-121E-L01", "G31N-121E-L02"],
    "cruise_min_m": 100,
    "cruise_max_m": 900,
    "window_start": "2026-12-03T02:00:00Z",
    "window_end": "2026-12-03T06:00:00Z",
    "keywords": "测绘 巡检",
}


def _http_request(url: str, payload: dict | None = None, method: str | None = None):
    data = None
    headers = {"Content-Type": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        method = method or "POST"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class TestRankingRolloutCtl(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self._tmp.name) / "state"
        self.db_file = self.state_dir / "ledger.db"
        self.cfg = resolve_runtime_config(state_dir=self.state_dir, ledger_db=self.db_file)
        self.orch = NotamIndexOrchestrator(self.cfg)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_01_default_receipt_records_v1_with_frozen_profile_and_query(self) -> None:
        """Acceptance reads the ranking version off the formal receipt; v1 is the default."""
        rcp = self.orch.query_corridor_plan(dict(SAMPLE_PLANS[0]))
        self.assertEqual(rcp.ranking_version, "v1")
        self.assertEqual(rcp.ranking_version_id, "v1")
        self.assertTrue(rcp.ranking_profile_fingerprint)
        self.assertEqual(rcp.ranking_profile["version_id"], "v1")
        self.assertEqual(rcp.ranking_profile["ranking_weights"]["default_top_n"], 10)
        self.assertEqual(rcp.query_snapshot["flight_plan_id"], "FP-GA-901")
        self.assertEqual(rcp.query_snapshot["top_n"], 10)
        self.assertEqual(rcp.rollout_basis["decision"], "BASELINE_V1")
        self.assertTrue([h["notam_id"] for h in rcp.hits])

        loaded = self.orch.receipt_log.load_receipt(rcp.receipt_id)
        assert loaded is not None
        self.assertEqual(loaded.ranking_version, "v1")
        self.assertEqual(loaded.ranking_profile_fingerprint, rcp.ranking_profile_fingerprint)
        self.assertEqual(loaded.query_snapshot["corridor_grids"], ["G31N-121E-L01", "G31N-121E-L02"])

    def test_02_adjudication_returns_usable_scope_and_written_basis(self) -> None:
        """The system adjudicates the v2-usable route scope with per-route coverage evidence."""
        adjudication = self.orch.adjudicate_ranking_scope(
            [dict(SAMPLE_PLANS[0]), dict(SAMPLE_PLANS[1])], "v2"
        )
        self.assertEqual(adjudication.requested_version, "v2")
        self.assertEqual(adjudication.base_epoch, 1)
        self.assertEqual(set(adjudication.eligible_plan_ids), {"FP-GA-901", "FP-GA-902"})
        self.assertEqual(adjudication.ineligible_plan_ids, ())
        self.assertIn("G31N-121E-L01", adjudication.eligible_grid_cells)
        for decision in adjudication.route_decisions:
            self.assertTrue(decision.eligible)
            self.assertIn("MANDATORY_COVERAGE_COMPLETE", decision.reason_codes)
            self.assertTrue(decision.profile_fingerprint)
            self.assertEqual(decision.selected_version, "v2")
            self.assertEqual(
                [h for h in decision.v2_checklist_ids],
                list(dict.fromkeys(decision.v2_checklist_ids)),
            )
        # The whole verdict is JSON-serializable for receipts/archives/HTTP.
        doc = adjudication.as_dict()
        encoded = json.dumps(doc, ensure_ascii=False)
        self.assertIn("usable_route_scope", json.loads(encoded))
        self.assertIn("routes", doc)

    def test_03_same_application_retry_never_duplicates_credential(self) -> None:
        """Timeout retry of one release application returns the identical credential and one row."""
        plans = [dict(SAMPLE_PLANS[0])]
        first = self.orch.submit_ranking_release("APP-RETRY-001", plans, issuer="duty_desk", version_id="v2")
        retry = self.orch.submit_ranking_release("APP-RETRY-001", plans, issuer="duty_desk", version_id="v2")

        self.assertFalse(first.idempotent_replay)
        self.assertTrue(retry.idempotent_replay)
        self.assertEqual(first.credential.credential_id, retry.credential.credential_id)
        self.assertEqual(first.credential.credential_token, retry.credential.credential_token)
        self.assertEqual(first.credential.base_epoch, retry.credential.base_epoch)
        self.assertEqual(first.credential.base_snapshot_digest, retry.credential.base_snapshot_digest)
        self.assertEqual(retry.retry_count, 1)

        rows = [a for a in self.orch.ranking_rollout.list_applications(limit=50)
                if a.application_id == "APP-RETRY-001"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].credential.credential_id, first.credential.credential_id)
        self.assertEqual(rows[0].retry_count, 1)

        other = self.orch.submit_ranking_release("APP-RETRY-002", plans, issuer="duty_desk", version_id="v2")
        self.assertNotEqual(other.credential.credential_id, first.credential.credential_id)

        fetched = self.orch.ranking_rollout.get_application("APP-RETRY-001")
        assert fetched is not None
        self.assertEqual(fetched.credential.credential_token, first.credential.credential_token)

    def test_04_concurrent_new_notam_blocks_switch_on_stale_check(self) -> None:
        """A NOTAM publish advancing the epoch invalidates the old adjudication credential."""
        plan = dict(SAMPLE_PLANS[0])
        application = self.orch.submit_ranking_release("APP-CONC-001", [plan], "duty_desk", "v2")
        self.assertEqual(application.credential.base_epoch, 1)

        published = self.orch.publish_delta_batch(DELTA_BATCH, expected_epoch=1)
        self.assertTrue(published["committed"])
        self.assertEqual(published["epoch"]["epoch_id"], 2)

        with self.assertRaises(RankingRolloutStaleError) as ctx:
            self.orch.query_corridor_plan(
                plan, ranking_version="v2",
                rollout_credential=application.credential.credential_id,
            )
        self.assertEqual(ctx.exception.expected_epoch, 1)
        self.assertEqual(ctx.exception.head_epoch, 2)
        self.assertEqual(ctx.exception.application_id, "APP-CONC-001")

        # Token reference is guarded the same way.
        with self.assertRaises(RankingRolloutStaleError):
            self.orch.ranking_rollout.authorize_plan(
                application.credential.credential_token, plan["flight_plan_id"]
            )

        # Re-adjudication against the new epoch yields a fresh credential that serves v2.
        recheck = self.orch.adjudicate_ranking_scope([plan], "v2")
        self.assertEqual(recheck.base_epoch, 2)
        reissued = self.orch.submit_ranking_release("APP-CONC-002", [plan], "duty_desk", "v2")
        self.assertEqual(reissued.credential.base_epoch, 2)
        receipt = self.orch.query_corridor_plan(
            plan, ranking_version="v2", rollout_credential=reissued.credential.credential_id
        )
        self.assertEqual(receipt.ranking_version, "v2")
        self.assertTrue(receipt.rollout_basis["epoch_binding_verified"])
        self.assertEqual(receipt.rollout_basis["application_id"], "APP-CONC-002")
        self.assertEqual(receipt.rollout_basis["current_epoch"], 2)

    def test_05_withdraw_v2_stops_new_use_but_signed_receipt_replays_order(self) -> None:
        """After v2 withdrawal, new dispatches use v1 while old v2 receipts recompute identically."""
        plan = dict(SAMPLE_PLANS[0])
        v2_receipt = self.orch.query_corridor_plan(plan, ranking_version="v2")
        self.assertEqual(v2_receipt.ranking_version, "v2")
        original_order = [h["notam_id"] for h in v2_receipt.hits]
        self.assertTrue(original_order)

        report = self.orch.replay_receipt(v2_receipt.receipt_id)
        assert report is not None
        self.assertTrue(report.order_match)
        self.assertEqual(report.reproduced_order, tuple(original_order))
        self.assertEqual(report.ranking_version, "v2")

        withdrawn = self.orch.withdraw_ranking_version("v2", issuer="ops_chief", reason="trial closed")
        self.assertEqual(withdrawn["status"], "WITHDRAWN")
        self.assertEqual(withdrawn["withdraw_issuer"], "ops_chief")

        with self.assertRaises(RankingVersionWithdrawnError):
            self.orch.query_corridor_plan(plan, ranking_version="v2")

        baseline = self.orch.query_corridor_plan(plan)
        self.assertEqual(baseline.ranking_version, "v1")

        # Replay is independent of the current registry status thanks to the frozen profile.
        replay_after = self.orch.replay_receipt(v2_receipt.receipt_id)
        assert replay_after is not None
        self.assertTrue(replay_after.order_match)

        # Durability across a fresh orchestrator on the same SQLite ledger.
        restarted = NotamIndexOrchestrator(self.cfg)
        statuses = {v["version_id"]: v["status"] for v in restarted.ranking_rollout.list_versions()}
        self.assertEqual(statuses["v2"], "WITHDRAWN")
        replay_restart = restarted.replay_receipt(v2_receipt.receipt_id)
        assert replay_restart is not None
        self.assertTrue(replay_restart.order_match)
        loaded = restarted.receipt_log.load_receipt(v2_receipt.receipt_id)
        assert loaded is not None
        self.assertEqual(loaded.ranking_version, "v2")
        self.assertEqual(loaded.rollout_basis["decision"], "ELIGIBLE_V2_SELECTED")

    def test_06_gate_blocks_route_when_new_prohibited_falls_out_of_compact_checklist(self) -> None:
        """A newly arrived PROHIBITED cut by the tight v2 list makes the route ineligible -> v1 receipt."""
        custom_tmp = tempfile.TemporaryDirectory()
        try:
            root = Path(custom_tmp.name)
            cfg_root = root / "cfg"
            cfg_root.mkdir()
            shutil.copy(REPO_ROOT / "configs" / "airspace_grid.json", cfg_root / "airspace_grid.json")
            shutil.copy(REPO_ROOT / "configs" / "ranking_weights.json", cfg_root / "ranking_weights.json")
            (cfg_root / "ranking_versions.json").write_text(
                json.dumps(TIGHT_V2_CONFIG, ensure_ascii=False), encoding="utf-8"
            )
            state_dir = root / "state"
            cfg = resolve_runtime_config(cfg_root=cfg_root, state_dir=state_dir, ledger_db=state_dir / "db.db")
            orch = NotamIndexOrchestrator(cfg)

            published = orch.publish_delta_batch(DROP_BATCH, expected_epoch=1)
            self.assertTrue(published["committed"])

            adjudication = orch.adjudicate_ranking_scope([dict(DROP_PLAN)], "v2")
            decision = adjudication.route_decisions[0]
            self.assertFalse(decision.eligible)
            self.assertIn("MANDATORY_NOTAM_DROPPED_FROM_CHECKLIST", decision.reason_codes)
            self.assertIn("A2026-NEWNOFLY", decision.dropped_mandatory_ids)
            self.assertIn("A2026-NEWNOFLY", decision.required_cover_ids)
            self.assertNotIn("A2026-NEWNOFLY", decision.v2_checklist_ids)
            self.assertIn("A2026-NEWNOFLY", decision.v2_full_ranking_ids)

            # The formal receipt must truthfully use v1 and still carry the new no-fly.
            receipt = orch.query_corridor_plan(dict(DROP_PLAN), ranking_version="v2")
            self.assertEqual(receipt.ranking_version, "v1")
            receipt_ids = [h["notam_id"] for h in receipt.hits]
            self.assertIn("A2026-NEWNOFLY", receipt_ids)
            self.assertEqual(receipt.rollout_basis["decision"], "INELIGIBLE_FALLBACK_V1")
            self.assertIn("A2026-NEWNOFLY", receipt.rollout_basis["dropped_mandatory_ids"])

            # The issued credential scope is the adjudicated eligible scope (empty here).
            application = orch.submit_ranking_release("APP-DROP-001", [dict(DROP_PLAN)], "duty", "v2")
            self.assertEqual(application.credential.scope_plan_ids, ())
            with self.assertRaises(RankingCredentialError):
                orch.query_corridor_plan(
                    dict(DROP_PLAN), ranking_version="v2",
                    rollout_credential=application.credential.credential_id,
                )

            # A route with no protected intersection stays eligible and returns an explicit safe state.
            empty_plan = {
                "flight_plan_id": "FP-DROP-EMPTY",
                "dispatcher": "DSP-DUTY",
                "corridor_grids": ["G45N-088E-L09"],
                "cruise_min_m": 2500,
                "cruise_max_m": 2900,
                "window_start": "2026-12-04T00:00:00Z",
                "window_end": "2026-12-04T02:00:00Z",
                "keywords": "荒漠无人区高空测试",
            }
            safe = orch.adjudicate_ranking_scope([empty_plan], "v2")
            self.assertEqual(safe.eligible_plan_ids, ("FP-DROP-EMPTY",))
            safe_rcp = orch.query_corridor_plan(empty_plan, ranking_version="v2")
            self.assertEqual(safe_rcp.ranking_version, "v2")
            self.assertEqual(safe_rcp.status_code, "EMPTY_RESULT")
        finally:
            custom_tmp.cleanup()

    def test_07_concurrent_same_application_submissions_issue_one_credential(self) -> None:
        """Parallel retries of one application id converge on a single credential."""
        plan = [dict(SAMPLE_PLANS[0])]
        credential_ids: list[str] = []
        lock = threading.Lock()

        def worker() -> None:
            record = self.orch.submit_ranking_release("APP-THREAD-1", plan, "duty", "v2")
            with lock:
                credential_ids.append(record.credential.credential_id)

        threads = [threading.Thread(target=worker) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(len(credential_ids), 6)
        self.assertEqual(len(set(credential_ids)), 1)
        applications = [a for a in self.orch.ranking_rollout.list_applications(limit=50)
                        if a.application_id == "APP-THREAD-1"]
        self.assertEqual(len(applications), 1)

    def test_08_version_aliases_normalize(self) -> None:
        self.assertEqual(normalize_version_id("new"), "v2")
        self.assertEqual(normalize_version_id("新版"), "v2")
        self.assertEqual(normalize_version_id("STABLE"), "v1")
        self.assertEqual(normalize_version_id(None), "v1")
        with self.assertRaises(Exception):
            normalize_version_id("v9-unknown")

    def test_09_http_ranking_api_release_retry_stale_409_withdraw_and_replay(self) -> None:
        """HTTP surface: versions, adjudicate, idempotent release, stale 409, withdraw, replay."""
        server = NotamHttpServer(("127.0.0.1", 0), self.orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            status, body = _http_request(f"{base}/api/v1/ranking/versions", method="GET")
            self.assertEqual(status, 200)
            ids = {v["version_id"]: v["status"] for v in body["ranking_versions"]}
            self.assertEqual(ids.get("v1"), "ACTIVE")
            self.assertEqual(ids.get("v2"), "ACTIVE")

            status, body = _http_request(
                f"{base}/api/v1/ranking/adjudicate",
                {"plans": [dict(SAMPLE_PLANS[0]), dict(SAMPLE_PLANS[1])], "ranking_version": "v2"},
            )
            self.assertEqual(status, 200)
            self.assertEqual(body["eligible_count"], 2)

            release_payload = {"application_id": "APP-HTTP-1", "plans": [dict(SAMPLE_PLANS[0])], "issuer": "duty"}
            status, first = _http_request(f"{base}/api/v1/ranking/release-applications", release_payload)
            self.assertEqual(status, 201, first)
            credential_id = first["credential"]["credential_id"]
            self.assertTrue(credential_id.startswith("RLC-"))

            status, retry = _http_request(f"{base}/api/v1/ranking/release-applications", release_payload)
            self.assertEqual(status, 200, retry)
            self.assertTrue(retry["idempotent_replay"])
            self.assertEqual(retry["credential"]["credential_id"], credential_id)

            status, app_doc = _http_request(
                f"{base}/api/v1/ranking/applications/APP-HTTP-1", method="GET"
            )
            self.assertEqual(status, 200)
            self.assertEqual(app_doc["credential"]["credential_id"], credential_id)

            status, search_body = _http_request(
                f"{base}/api/v1/corridors/search",
                {**dict(SAMPLE_PLANS[0]), "application_id": "APP-HTTP-1"},
            )
            self.assertEqual(status, 200, search_body)
            self.assertEqual(search_body["ranking_version"], "v2")
            receipt_id = search_body["receipt_id"]

            # Concurrent NOTAM publish advances the epoch -> the old credential switch is 409.
            published = self.orch.publish_delta_batch(DELTA_BATCH, expected_epoch=1)
            self.assertTrue(published["committed"])
            status, conflict = _http_request(
                f"{base}/api/v1/corridors/search",
                {**dict(SAMPLE_PLANS[0]), "credential_id": credential_id},
            )
            self.assertEqual(status, 409, conflict)
            self.assertEqual(conflict["error"], "ranking_rollout_stale_epoch")
            self.assertEqual(conflict["expected_epoch"], 1)
            self.assertEqual(conflict["head_epoch"], 2)

            status, withdrawn = _http_request(
                f"{base}/api/v1/ranking/versions/withdraw",
                {"version": "v2", "issuer": "ops_chief", "reason": "http drill"},
            )
            self.assertEqual(status, 200, withdrawn)
            self.assertEqual(withdrawn["withdrawn"]["status"], "WITHDRAWN")

            status, replay = _http_request(f"{base}/api/v1/receipts/{receipt_id}/replay", {})
            self.assertEqual(status, 200, replay)
            self.assertTrue(replay["order_match"], replay)
            self.assertEqual(replay["ranking_version"], "v2")

            status, missing = _http_request(f"{base}/api/v1/receipts/RCP-DOESNOTEXIST/replay", {})
            self.assertEqual(status, 404, missing)

            status, unknown_app = _http_request(
                f"{base}/api/v1/ranking/applications/APP-MISSING", method="GET"
            )
            self.assertEqual(status, 404, unknown_app)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_10_cli_release_retry_versions_and_replay(self) -> None:
        """CLI exposes the release idempotency and replay commands end to end."""
        plans_file = self.cfg.fixtures_dir / "dispatch_flight_plans.json"
        base_args = ["--state-dir", str(self.state_dir), "--ledger-db", str(self.db_file)]

        code = cli_entrypoint(base_args + [
            "ranking-release", "--application-id", "APP-CLI-1",
            "--plan-file", str(plans_file), "--version", "v2", "--issuer", "duty_cli",
        ])
        self.assertEqual(code, 0)
        code_retry = cli_entrypoint(base_args + [
            "ranking-release", "--application-id", "APP-CLI-1",
            "--plan-file", str(plans_file),
        ])
        self.assertEqual(code_retry, 0)

        application = self.orch.ranking_rollout.get_application("APP-CLI-1")
        assert application is not None
        self.assertEqual(application.retry_count, 1)

        receipt = self.orch.query_corridor_plan(dict(SAMPLE_PLANS[0]), ranking_version="v2")
        code_replay = cli_entrypoint(base_args + [
            "replay-receipt", "--receipt-id", receipt.receipt_id,
        ])
        self.assertEqual(code_replay, 0)

        code_versions = cli_entrypoint(base_args + ["ranking-versions"])
        self.assertEqual(code_versions, 0)

        code_adjudicate = cli_entrypoint(base_args + [
            "ranking-adjudicate", "--plan-file", str(plans_file), "--version", "v2",
        ])
        self.assertEqual(code_adjudicate, 0)


if __name__ == "__main__":
    unittest.main()
