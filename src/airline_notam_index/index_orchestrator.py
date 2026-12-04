"""Top-level NOTAM indexing, rollback, and corridor search orchestrator."""

from __future__ import annotations

import json
from typing import Any, Iterable

from .airspace_grid_store import AirspaceGridStore, EpochCommitMeta
from .corridor_searcher import CorridorSearcher
from .delta_segment_builder import DeltaSegmentBuilder
from .dispatch_receipt_log import DispatchReceiptLogger, DispatchReceiptRecord
from .epoch_rollback_ctl import EpochRollbackController, RollbackExecutionReport
from .notam_parser import parse_notam_batch
from .ranking_rollout_ctl import (
    ReceiptReplayReport,
    RankingRolloutController,
    ReleaseApplicationRecord,
    RolloutAdjudication,
)
from .runtime_cfg import NotamRuntimeConfig, resolve_runtime_config
from .window_validity_eval import WindowValidityEvaluator
from .window_validity_eval.service import build_flight_query


class NotamIndexOrchestrator:
    """Coordinates NOTAM parsing, epoch publishing, rollback, corridor retrieval, and receipts."""

    def __init__(self, cfg: NotamRuntimeConfig | None = None) -> None:
        self.cfg = cfg or resolve_runtime_config()
        self.grid_store = AirspaceGridStore(self.cfg.ledger_db)
        self.segment_builder = DeltaSegmentBuilder(altitude_band_step_m=300)
        self.rollback_ctl = EpochRollbackController(self.grid_store, self.segment_builder)
        self.window_eval = WindowValidityEvaluator(
            bucket_minutes=int(self.cfg.airspace_grid.get("bucket_minutes", 15))
        )
        self.searcher = CorridorSearcher(
            airspace_cfg=self.cfg.airspace_grid,
            ranking_cfg=self.cfg.ranking_weights,
        )
        self.receipt_log = DispatchReceiptLogger(
            db_file=self.cfg.ledger_db,
            export_dir=self.cfg.state_dir / "exports",
        )
        self.ranking_rollout = RankingRolloutController(
            db_file=self.cfg.ledger_db,
            cfg_root=self.cfg.cfg_root,
            airspace_grid_cfg=self.cfg.airspace_grid,
            default_ranking_cfg=self.cfg.ranking_weights,
            grid_store=self.grid_store,
            window_eval=self.window_eval,
            segment_provider=lambda epoch_id=None: self.rollback_ctl.active_segment(
                config_fingerprint=self.cfg.fingerprint(),
                epoch_id=epoch_id,
            ),
            receipt_log=self.receipt_log,
        )
        # Attribute aliases for alternative module naming conventions.
        self.ranking_gate = self.ranking_rollout
        self.rollout_ctl = self.ranking_rollout
        self.ranking_service = self.ranking_rollout
        self._seed_initial_epoch_if_empty()

    def _seed_initial_epoch_if_empty(self) -> None:
        if self.grid_store.head_epoch() > 0:
            return
        baseline_file = self.cfg.fixtures_dir / "notam_baseline_batch.json"
        if baseline_file.is_file():
            payload = json.loads(baseline_file.read_text(encoding="utf-8"))
            self.publish_delta_batch(payload, expected_epoch=0)

    def publish_delta_batch(
        self,
        batch_payload: dict[str, Any],
        expected_epoch: int,
    ) -> dict[str, Any]:
        """Parse batch, isolate dirty records, commit new epoch, and refresh segment cache."""
        parsed = parse_notam_batch(
            batch_payload,
            bucket_minutes=int(self.cfg.airspace_grid.get("bucket_minutes", 15)),
            altitude_ceiling_m=int(self.cfg.airspace_grid.get("altitude_ceiling_m", 3000)),
        )
        if not parsed.valid_records:
            return {
                "committed": False,
                "reason": "ALL_RECORDS_QUARANTINED",
                "head_epoch": self.grid_store.head_epoch(),
                "quarantined": [q.as_dict() for q in parsed.quarantined],
            }

        meta = self.grid_store.apply_delta_publish(
            expected_epoch=expected_epoch,
            batch_code=parsed.batch_code,
            issuer=parsed.issuer,
            parsed_records=parsed.valid_records,
        )
        segment = self.rollback_ctl.active_segment(
            config_fingerprint=self.cfg.fingerprint(),
            epoch_id=meta.epoch_id,
        )
        return {
            "committed": True,
            "epoch": meta.as_dict(),
            "segment": segment.summary_dict(),
            "quarantined": [q.as_dict() for q in parsed.quarantined],
        }

    def execute_rollback(
        self,
        expected_head_epoch: int,
        issuer: str,
        target_epoch_id: int | None = None,
        faulty_batch_code: str | None = None,
    ) -> RollbackExecutionReport:
        """Roll back to target epoch or cancel faulty batch, creating a monotonic new epoch."""
        if faulty_batch_code:
            report = self.rollback_ctl.rollback_batch(
                faulty_batch_code=faulty_batch_code,
                expected_head_epoch=expected_head_epoch,
                issuer=issuer,
            )
        elif target_epoch_id is not None:
            report = self.rollback_ctl.rollback_to_epoch(
                target_epoch_id=target_epoch_id,
                expected_head_epoch=expected_head_epoch,
                issuer=issuer,
            )
        else:
            raise ValueError("Must provide either target_epoch_id or faulty_batch_code")

        # Refresh compiled inverted segment so stale epoch cache is immediately invalidated
        self.rollback_ctl.active_segment(
            config_fingerprint=self.cfg.fingerprint(),
            epoch_id=report.new_epoch_id,
        )
        return report

    def _baseline_v1_provenance(self, flight_query: Any, epoch_meta: EpochCommitMeta) -> dict[str, Any]:
        """Build the v1 receipt provenance block used by the batch fast path."""
        profile = self.ranking_rollout.get_profile("v1")
        query_snapshot = dict(flight_query._asdict())
        query_snapshot["corridor_grids"] = list(flight_query.corridor_grids)
        query_snapshot["keywords"] = list(flight_query.keywords)
        return {
            "ranking_version": "v1",
            "ranking_profile_fingerprint": profile.fingerprint,
            "ranking_profile": profile.as_dict(),
            "query_snapshot": query_snapshot,
            "rollout_basis": {
                "decision": "BASELINE_V1",
                "requested_version": "v1",
                "selected_version": "v1",
                "reason_codes": ["STABLE_BASELINE_VERSION"],
                "profile_fingerprint": profile.fingerprint,
                "base_epoch": epoch_meta.epoch_id,
                "snapshot_digest": epoch_meta.snapshot_digest,
                "gate": "baseline_current_production",
            },
        }

    def query_corridor_plan(
        self,
        plan_payload: dict[str, Any],
        epoch_id: int | None = None,
        ranking_version: str | None = None,
        rollout_credential: Any = None,
        version_id: str | None = None,
    ) -> DispatchReceiptRecord:
        """Evaluate one flight plan against active (or specified) epoch and persist a version-anchored receipt."""
        if ranking_version is None and version_id is not None:
            ranking_version = version_id
        bundle = self.grid_store.load_epoch_bundle(epoch_id=epoch_id)
        if bundle is None:
            raise RuntimeError("No active NOTAM epoch available")
        segment = self.rollback_ctl.active_segment(
            config_fingerprint=self.cfg.fingerprint(),
            epoch_id=bundle.meta.epoch_id,
        )
        context = self.ranking_rollout.prepare_search(
            plan_payload,
            ranking_version=ranking_version,
            credential_ref=rollout_credential,
            bundle=bundle,
            segment=segment,
        )
        window_hits = self.window_eval.evaluate_single(segment, context.query)
        # The v1 path keeps the exact production searcher instance/behavior; other profiles
        # get a searcher wired to their frozen ranking parameters.
        if context.selected_version == "v1":
            searcher = self.searcher
        else:
            searcher = CorridorSearcher(
                airspace_cfg=self.cfg.airspace_grid,
                ranking_cfg=context.profile.ranking_weights,
            )
        search_res = searcher.search_corridor(segment, context.query, window_hits)
        return self.receipt_log.issue_receipt(
            context.query,
            bundle.meta,
            search_res,
            ranking_provenance=context.provenance(),
        )

    def query_corridor_batch(
        self,
        plan_payloads: Iterable[dict[str, Any]],
        epoch_id: int | None = None,
        ranking_version: str | None = None,
        rollout_credential: Any = None,
    ) -> list[DispatchReceiptRecord]:
        """Run batch-invariant corridor NOTAM retrieval for multiple flight plans."""
        plans = list(plan_payloads)
        rollout_requested = (
            ranking_version is not None
            or rollout_credential is not None
            or any(
                isinstance(plan, dict)
                and (
                    plan.get("ranking_version")
                    or plan.get("rollout_credential")
                    or plan.get("credential")
                    or plan.get("application_id")
                )
                for plan in plans
            )
        )
        if rollout_requested:
            receipts: list[DispatchReceiptRecord] = []
            for plan in plans:
                plan_version = ranking_version or (
                    str(plan.get("ranking_version")) if isinstance(plan, dict) and plan.get("ranking_version") else None
                )
                plan_credential = rollout_credential or (
                    plan.get("rollout_credential") or plan.get("credential") or plan.get("application_id")
                    if isinstance(plan, dict)
                    else None
                )
                receipts.append(
                    self.query_corridor_plan(
                        plan,
                        epoch_id=epoch_id,
                        ranking_version=plan_version,
                        rollout_credential=plan_credential,
                    )
                )
            return receipts

        bundle = self.grid_store.load_epoch_bundle(epoch_id=epoch_id)
        if bundle is None:
            raise RuntimeError("No active NOTAM epoch available")
        segment = self.rollback_ctl.active_segment(
            config_fingerprint=self.cfg.fingerprint(),
            epoch_id=bundle.meta.epoch_id,
        )
        default_top_n = int(self.cfg.ranking_weights.get("default_top_n", 10))
        queries = [build_flight_query(p, default_top_n=default_top_n) for p in plans]
        batch_eval = self.window_eval.evaluate_batch(segment, queries)

        receipts = []
        for query in queries:
            win_hits = batch_eval.matches_by_plan_id[query.flight_plan_id]
            res = self.searcher.search_corridor(segment, query, win_hits)
            receipts.append(
                self.receipt_log.issue_receipt(
                    query,
                    bundle.meta,
                    res,
                    ranking_provenance=self._baseline_v1_provenance(query, bundle.meta),
                )
            )
        return receipts

    # ----------------------------------------------------- M8 ranking rollout

    def adjudicate_ranking_scope(
        self,
        plans: Iterable[dict[str, Any]],
        ranking_version: str = "v2",
        epoch_id: int | None = None,
        version_id: str | None = None,
    ) -> RolloutAdjudication:
        """Adjudicate the usable route scope for the new ranking version with written basis."""
        version = ranking_version if version_id is None else version_id
        return self.ranking_rollout.adjudicate_routes(
            list(plans), version, epoch_id=epoch_id
        )

    def submit_ranking_release(
        self,
        application_id: str,
        plans: Iterable[dict[str, Any]],
        issuer: str = "ops_chief",
        ranking_version: str = "v2",
        version_id: str | None = None,
    ) -> ReleaseApplicationRecord:
        """Submit an idempotent ranking release application and receive its single credential."""
        version = ranking_version if version_id is None else version_id
        return self.ranking_rollout.submit_application(
            application_id,
            list(plans),
            issuer=issuer,
            version_id=version,
        )

    def withdraw_ranking_version(
        self,
        version_id: str = "v2",
        issuer: str = "ops_chief",
        reason: str = "",
    ) -> dict[str, Any]:
        """Withdraw a ranking generation; old signed receipts remain replayable via frozen profiles."""
        return self.ranking_rollout.withdraw_version(version_id, issuer=issuer, reason=reason)

    def replay_receipt(self, receipt_id: str) -> ReceiptReplayReport | None:
        """Recompute the hit ordering of a signed receipt using its frozen ranking profile and query."""
        return self.ranking_rollout.replay_receipt_id(receipt_id)

    def health_summary(self) -> dict[str, Any]:
        integrity = self.rollback_ctl.verify_history_integrity()
        return {
            "service": "airline_notam_index",
            "sqlite_journal_mode": self.grid_store.wal_mode(),
            "head_epoch": self.grid_store.head_epoch(),
            "config_fingerprint": self.cfg.fingerprint(),
            "integrity": integrity.as_dict(),
            "segment_cache": self.segment_builder.telemetry().as_dict(),
            "ranking_versions": self.ranking_rollout.list_versions(),
        }


# Method aliases for alternative naming conventions used by callers and scenario harnesses.
NotamIndexOrchestrator.adjudicate_ranking = NotamIndexOrchestrator.adjudicate_ranking_scope  # type: ignore[attr-defined]
NotamIndexOrchestrator.adjudicate_route_scope = NotamIndexOrchestrator.adjudicate_ranking_scope  # type: ignore[attr-defined]
NotamIndexOrchestrator.issue_ranking_credential = NotamIndexOrchestrator.submit_ranking_release  # type: ignore[attr-defined]
NotamIndexOrchestrator.submit_ranking_application = NotamIndexOrchestrator.submit_ranking_release  # type: ignore[attr-defined]
NotamIndexOrchestrator.withdraw_ranking = NotamIndexOrchestrator.withdraw_ranking_version  # type: ignore[attr-defined]
NotamIndexOrchestrator.replay_receipt_order = NotamIndexOrchestrator.replay_receipt  # type: ignore[attr-defined]
