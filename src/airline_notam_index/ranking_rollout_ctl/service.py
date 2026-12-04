"""M8 ranking rollout controller: version profiles, mandatory-coverage gate, idempotent release credentials, epoch concurrency guard, and receipt replay."""

from __future__ import annotations

import hashlib
import json
import uuid
from pathlib import Path
from typing import Any, Callable, Optional

from ..airspace_grid_store.service import AirspaceGridStore
from ..corridor_searcher.service import CorridorSearcher
from ..delta_segment_builder.service import DeltaSegmentBuilder
from ..epoch_rollback_ctl.service import EpochRollbackController
from ..notam_ledger import (
    ledger_lock_for,
    now_utc_iso,
    open_wal_connection,
)
from ..window_validity_eval.contracts import FlightCorridorQuery
from ..window_validity_eval.service import WindowValidityEvaluator, build_flight_query
from .contracts import (
    APPLICATION_ISSUED,
    APPLICATION_REVOKED,
    DECISION_BASELINE_V1,
    DECISION_CREDENTIAL_ENFORCED,
    DECISION_ELIGIBLE_V2,
    DECISION_INELIGIBLE_FALLBACK,
    REASON_COVERAGE_COMPLETE,
    REASON_DROPPED_FROM_CHECKLIST,
    REASON_NO_PROTECTED_NOTAM,
    REASON_OUT_OF_SCOPE,
    REASON_ABSENT_FROM_CANDIDATES,
    VERSION_ACTIVE,
    VERSION_V1,
    VERSION_V2,
    VERSION_WITHDRAWN,
    RankingCredentialError,
    RankingRolloutStaleError,
    RankingSearchContext,
    RankingVersionNotFoundError,
    RankingVersionProfile,
    RankingVersionWithdrawnError,
    ReceiptReplayReport,
    ReleaseApplicationRecord,
    RolloutAdjudication,
    RolloutCredential,
    RouteEligibilityDecision,
    canonical_profile_fingerprint,
    normalize_version_id,
)

RolloutSegmentProvider = Callable[[Optional[int]], Any]


def bootstrap_rollout_schema(db_file: str | Path) -> None:
    """Create ranking-version state, release application, adjudication, and route-decision tables."""
    path = Path(db_file)
    with ledger_lock_for(path):
        conn = open_wal_connection(path)
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ranking_version_state (
                    version_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    profile_json TEXT NOT NULL,
                    fingerprint TEXT NOT NULL,
                    updated_utc TEXT NOT NULL,
                    withdrawn_utc TEXT NOT NULL DEFAULT '',
                    withdraw_issuer TEXT NOT NULL DEFAULT '',
                    withdraw_reason TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS ranking_release_applications (
                    application_id TEXT PRIMARY KEY,
                    issuer TEXT NOT NULL,
                    requested_version TEXT NOT NULL,
                    status TEXT NOT NULL,
                    credential_id TEXT NOT NULL UNIQUE,
                    credential_token TEXT NOT NULL,
                    base_epoch INTEGER NOT NULL,
                    base_snapshot_digest TEXT NOT NULL,
                    profile_fingerprint TEXT NOT NULL,
                    scope_plan_ids_json TEXT NOT NULL,
                    scope_grid_cells_json TEXT NOT NULL,
                    decision_id TEXT NOT NULL,
                    decision_digest TEXT NOT NULL,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    credential_json TEXT NOT NULL,
                    decision_json TEXT NOT NULL,
                    created_utc TEXT NOT NULL,
                    updated_utc TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS ranking_adjudications (
                    decision_id TEXT PRIMARY KEY,
                    requested_version TEXT NOT NULL,
                    base_epoch INTEGER NOT NULL,
                    snapshot_digest TEXT NOT NULL,
                    profile_fingerprint TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_utc TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS ranking_route_decisions (
                    decision_id TEXT NOT NULL,
                    application_id TEXT NOT NULL DEFAULT '',
                    plan_id TEXT NOT NULL,
                    requested_version TEXT NOT NULL,
                    selected_version TEXT NOT NULL,
                    eligible INTEGER NOT NULL,
                    base_epoch INTEGER NOT NULL,
                    snapshot_digest TEXT NOT NULL,
                    reason_codes_json TEXT NOT NULL,
                    evidence_json TEXT NOT NULL,
                    created_utc TEXT NOT NULL,
                    PRIMARY KEY (decision_id, plan_id)
                );

                CREATE INDEX IF NOT EXISTS idx_ranking_app_credential
                    ON ranking_release_applications(credential_id, credential_token);
                CREATE INDEX IF NOT EXISTS idx_ranking_route_decisions_plan
                    ON ranking_route_decisions(plan_id, base_epoch);
                """
            )
        finally:
            conn.close()


def query_from_snapshot(snapshot: dict[str, Any]) -> FlightCorridorQuery:
    """Rebuild a normalized FlightCorridorQuery from a receipt-frozen query snapshot."""
    if not isinstance(snapshot, dict):
        raise RankingCredentialError("Receipt is missing a frozen query snapshot for replay")
    data = dict(snapshot)
    keywords = data.get("keywords", ())
    data["keywords"] = tuple(keywords) if isinstance(keywords, (list, tuple)) else tuple()
    grids = data.get("corridor_grids", ())
    data["corridor_grids"] = tuple(str(g).strip().upper() for g in grids if str(g).strip())
    for key in ("cruise_min_m", "cruise_max_m", "window_start_s", "window_end_s", "top_n"):
        if key in data and data[key] is not None:
            data[key] = int(data[key])
    known = {field for field in FlightCorridorQuery._fields}
    return FlightCorridorQuery(**{k: v for k, v in data.items() if k in known})


class RankingVersionRegistry:
    """Loads immutable ranking profiles from config and overlays persisted withdrawal state."""

    def __init__(
        self,
        cfg_root: str | Path | None,
        default_ranking_cfg: dict[str, Any],
        db_file: str | Path,
    ) -> None:
        self._cfg_root = Path(cfg_root) if cfg_root else None
        self._default_weights = dict(default_ranking_cfg or {})
        self._db_file = Path(db_file)
        self._profiles: dict[str, RankingVersionProfile] = {}
        self._load_from_config()
        self._overlay_persisted_status()

    def _make_profile(
        self,
        version_id: str,
        label: str,
        ranking_weights: dict[str, Any],
        checklist_top_n: int,
        protected_types: tuple[str, ...] | list[str],
        source: str,
    ) -> RankingVersionProfile:
        weights = dict(ranking_weights or {})
        top_n = max(1, int(checklist_top_n))
        protected = tuple(str(t).strip().upper() for t in protected_types if str(t).strip()) or ("PROHIBITED",)
        fingerprint = canonical_profile_fingerprint(version_id, label, weights, top_n, protected)
        return RankingVersionProfile(
            version_id=version_id,
            label=str(label or version_id),
            ranking_weights=weights,
            checklist_top_n=top_n,
            protected_restriction_types=protected,
            fingerprint=fingerprint,
            source=source,
            status=VERSION_ACTIVE,
        )

    def _load_from_config(self) -> None:
        doc: dict[str, Any] = {}
        config_path = self._cfg_root / "ranking_versions.json" if self._cfg_root else None
        if config_path is not None and config_path.is_file():
            loaded = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                doc = loaded
        file_versions = doc.get("versions") if isinstance(doc.get("versions"), dict) else {}
        safety = doc.get("safety_gate") if isinstance(doc.get("safety_gate"), dict) else {}
        default_protected = tuple(safety.get("protected_restriction_types", ("PROHIBITED",)))

        v1_entry = file_versions.get(VERSION_V1) if isinstance(file_versions.get(VERSION_V1), dict) else {}
        v1_top = int(v1_entry.get("checklist_top_n", self._default_weights.get("default_top_n", 10)))
        v1_protected = v1_entry.get("protected_restriction_types", default_protected)
        # v1 is always the shipped ranking_weights.json profile so default search is unchanged.
        self._profiles[VERSION_V1] = self._make_profile(
            VERSION_V1,
            v1_entry.get("label", "现行稳定排序（RRF 三路融合 + 曝光去偏）"),
            self._default_weights,
            v1_top,
            v1_protected,
            "configs/ranking_weights.json",
        )

        v2_entry = file_versions.get(VERSION_V2) if isinstance(file_versions.get(VERSION_V2), dict) else {}
        if v2_entry:
            v2_weights = v2_entry.get("ranking_weights") or self._default_weights
            v2_top = int(v2_entry.get("checklist_top_n", v2_weights.get("default_top_n", 5)))
            v2_protected = v2_entry.get("protected_restriction_types", default_protected)
            self._profiles[VERSION_V2] = self._make_profile(
                VERSION_V2,
                v2_entry.get("label", "新版紧凑核查排序（试用）"),
                v2_weights,
                v2_top,
                v2_protected,
                "configs/ranking_versions.json",
            )
        else:
            self._profiles[VERSION_V2] = self._make_profile(
                VERSION_V2,
                "新版紧凑核查排序（内置试用画像）",
                {
                    "fusion_rrf_k": 24.0,
                    "channel_mix": {"grid_proximity": 0.5, "term_relevance": 0.34, "altitude_overlap": 0.16},
                    "softmax_scale": 4.0,
                    "exposure_decay": 0.72,
                    "default_top_n": 5,
                },
                5,
                default_protected,
                "built-in",
            )

        for raw_id, entry in file_versions.items():
            vid = normalize_version_id(str(raw_id), default=str(raw_id).strip().lower())
            if vid in self._profiles or not isinstance(entry, dict):
                continue
            weights = entry.get("ranking_weights") or self._default_weights
            self._profiles[vid] = self._make_profile(
                vid,
                entry.get("label", vid),
                weights,
                int(entry.get("checklist_top_n", weights.get("default_top_n", 10))),
                entry.get("protected_restriction_types", default_protected),
                "configs/ranking_versions.json",
            )

    def _overlay_persisted_status(self) -> None:
        conn = open_wal_connection(self._db_file)
        try:
            rows = conn.execute("SELECT * FROM ranking_version_state;").fetchall()
        finally:
            conn.close()
        for row in rows:
            vid = str(row["version_id"])
            profile = self._profiles.get(vid)
            if profile is None:
                try:
                    stored = json.loads(str(row["profile_json"]))
                    profile = RankingVersionProfile(**stored)
                    self._profiles[vid] = profile
                except Exception:
                    continue
            self._profiles[vid] = profile._replace(
                status=str(row["status"]),
                withdrawn_utc=str(row["withdrawn_utc"] or ""),
                withdraw_issuer=str(row["withdraw_issuer"] or ""),
                withdraw_reason=str(row["withdraw_reason"] or ""),
            )

    def list_profiles(self) -> list[RankingVersionProfile]:
        order = {VERSION_V1: 0, VERSION_V2: 1}
        return sorted(self._profiles.values(), key=lambda p: (order.get(p.version_id, 9), p.version_id))

    def get(self, version_id: str | None, *, active_only: bool = False) -> RankingVersionProfile:
        vid = normalize_version_id(version_id)
        profile = self._profiles.get(vid)
        if profile is None:
            raise RankingVersionNotFoundError(
                f"Unknown ranking version {version_id!r}; registered: {sorted(self._profiles)}"
            )
        if active_only and not profile.is_active():
            raise RankingVersionWithdrawnError(
                profile.version_id,
                issuer=profile.withdraw_issuer,
                reason=profile.withdraw_reason,
            )
        return profile

    def mark_withdrawn(self, version_id: str, issuer: str, reason: str = "") -> RankingVersionProfile:
        profile = self.get(version_id)
        withdrawn_utc = now_utc_iso()
        updated = profile._replace(
            status=VERSION_WITHDRAWN,
            withdrawn_utc=withdrawn_utc,
            withdraw_issuer=str(issuer or ""),
            withdraw_reason=str(reason or ""),
        )
        with ledger_lock_for(self._db_file):
            conn = open_wal_connection(self._db_file)
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT INTO ranking_version_state (
                        version_id, status, profile_json, fingerprint, updated_utc,
                        withdrawn_utc, withdraw_issuer, withdraw_reason
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(version_id) DO UPDATE SET
                        status=excluded.status,
                        profile_json=excluded.profile_json,
                        fingerprint=excluded.fingerprint,
                        updated_utc=excluded.updated_utc,
                        withdrawn_utc=excluded.withdrawn_utc,
                        withdraw_issuer=excluded.withdraw_issuer,
                        withdraw_reason=excluded.withdraw_reason;
                    """,
                    (
                        updated.version_id,
                        updated.status,
                        json.dumps(updated._asdict(), ensure_ascii=False),
                        updated.fingerprint,
                        withdrawn_utc,
                        updated.withdrawn_utc,
                        updated.withdraw_issuer,
                        updated.withdraw_reason,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()
        self._profiles[updated.version_id] = updated
        return updated

    def mark_active(self, version_id: str, issuer: str = "") -> RankingVersionProfile:
        profile = self.get(version_id)._replace(
            status=VERSION_ACTIVE, withdrawn_utc="", withdraw_issuer="", withdraw_reason=""
        )
        with ledger_lock_for(self._db_file):
            conn = open_wal_connection(self._db_file)
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    "UPDATE ranking_version_state SET status=?, updated_utc=?, "
                    "withdrawn_utc='', withdraw_issuer='', withdraw_reason='' WHERE version_id=?;",
                    (VERSION_ACTIVE, now_utc_iso(), profile.version_id),
                )
                conn.execute("COMMIT;")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()
        self._profiles[profile.version_id] = profile
        return profile


class RankingRolloutController:
    """Adjudicates per-route v2 safety coverage, issues idempotent credentials, guards epoch concurrency, and replays receipts."""

    def __init__(
        self,
        db_file: str | Path,
        cfg_root: str | Path | None = None,
        airspace_grid_cfg: dict[str, Any] | None = None,
        default_ranking_cfg: dict[str, Any] | None = None,
        *,
        grid_store: AirspaceGridStore | None = None,
        window_eval: WindowValidityEvaluator | None = None,
        segment_provider: RolloutSegmentProvider | None = None,
        receipt_log: Any | None = None,
    ) -> None:
        self._db_file = Path(db_file)
        bootstrap_rollout_schema(self._db_file)
        self._grid_cfg = dict(airspace_grid_cfg or {})
        self._grid_store = grid_store or AirspaceGridStore(self._db_file)
        bucket_minutes = int(self._grid_cfg.get("bucket_minutes", 15))
        self._window_eval = window_eval or WindowValidityEvaluator(bucket_minutes=bucket_minutes)
        if segment_provider is None:
            builder = DeltaSegmentBuilder(altitude_band_step_m=300)
            rollback_ctl = EpochRollbackController(self._grid_store, builder)
            fingerprint_blob = json.dumps(
                {"airspace_grid": self._grid_cfg, "ranking_weights": default_ranking_cfg or {}},
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
            )
            cfg_fp = hashlib.sha256(fingerprint_blob.encode("utf-8")).hexdigest()[:20]

            def _provider(epoch_id: Optional[int] = None) -> Any:
                return rollback_ctl.active_segment(config_fingerprint=cfg_fp, epoch_id=epoch_id)

            self._segment_provider: RolloutSegmentProvider = _provider
        else:
            self._segment_provider = segment_provider
        self._receipt_log = receipt_log
        self.registry = RankingVersionRegistry(cfg_root, default_ranking_cfg or {}, self._db_file)

    # ------------------------------------------------------------------ versions

    def list_versions(self) -> list[dict[str, Any]]:
        return [p.as_dict() for p in self.registry.list_profiles()]

    def get_profile(self, version_id: str | None, *, active_only: bool = False) -> RankingVersionProfile:
        return self.registry.get(version_id, active_only=active_only)

    def withdraw_version(self, version_id: str, issuer: str = "ops_chief", reason: str = "") -> dict[str, Any]:
        profile = self.registry.mark_withdrawn(version_id, issuer=issuer, reason=reason)
        return profile.as_dict()

    def restore_version(self, version_id: str, issuer: str = "ops_chief") -> dict[str, Any]:
        return self.registry.mark_active(version_id, issuer=issuer).as_dict()

    # ------------------------------------------------------------- adjudication

    def _rank_full_order(
        self,
        segment: Any,
        query: FlightCorridorQuery,
        matches: Any,
        profile: RankingVersionProfile,
    ) -> list[Any]:
        searcher = CorridorSearcher(airspace_cfg=self._grid_cfg, ranking_cfg=profile.ranking_weights)
        # Widen the cutoff so the gate sees the complete ordering before checklist truncation.
        wide_query = query._replace(top_n=10_000_000)
        result = searcher.search_corridor(segment, wide_query, matches)
        return list(result.hits)

    def adjudicate_route(
        self,
        plan: dict[str, Any] | FlightCorridorQuery,
        version_id: str = VERSION_V2,
        *,
        bundle: Any | None = None,
        segment: Any | None = None,
        decision_id: str | None = None,
    ) -> RouteEligibilityDecision:
        """Run v1-vs-requested-version coverage parity for one route and return the basis decision."""
        profile = self.registry.get(version_id)
        bundle = bundle or self._grid_store.load_epoch_bundle()
        if bundle is None:
            raise RuntimeError("No committed NOTAM epoch available for ranking adjudication")
        if not getattr(bundle, "digest_verified", True):
            raise RankingRolloutError(
                f"Snapshot digest verification failed for epoch {bundle.meta.epoch_id}"
            )
        if segment is None:
            segment = self._segment_provider(bundle.meta.epoch_id)

        query = plan if isinstance(plan, FlightCorridorQuery) else build_flight_query(
            plan, default_top_n=int(profile.checklist_top_n)
        )
        matches = self._window_eval.evaluate_single(segment, query)

        v1_profile = self.registry.get(VERSION_V1)
        v1_hits = self._rank_full_order(segment, query, matches, v1_profile)
        v2_hits = self._rank_full_order(segment, query, matches, profile)

        v1_full_ids = tuple(h.notam_id for h in v1_hits)
        v2_full_ids = tuple(h.notam_id for h in v2_hits)
        v1_checklist = tuple(v1_full_ids[: int(v1_profile.checklist_top_n)])
        v2_checklist = tuple(v2_full_ids[: int(profile.checklist_top_n)])

        protected_types = {t.upper() for t in profile.protected_restriction_types}

        def restriction_of(notam_id: str) -> str:
            return str(segment.records_by_id.get(notam_id, {}).get("restriction_type", "")).upper()

        mandatory_window_ids = tuple(
            sorted(
                str(m.notam_id)
                for m in matches
                if str(m.record.get("restriction_type", "")).upper() in protected_types
            )
        )
        # Safety parity set: protected notices the baseline retrieval actually ranks.
        required_cover_ids = tuple(nid for nid in v1_full_ids if restriction_of(nid) in protected_types)
        dropped_ids = tuple(nid for nid in required_cover_ids if nid not in v2_checklist)
        absent_ids = tuple(nid for nid in required_cover_ids if nid not in v2_full_ids)

        reason_codes: list[str] = []
        if dropped_ids:
            reason_codes.append(REASON_DROPPED_FROM_CHECKLIST)
        if absent_ids:
            reason_codes.append(REASON_ABSENT_FROM_CANDIDATES)
        eligible = not dropped_ids and not absent_ids
        if eligible:
            reason_codes.append(REASON_COVERAGE_COMPLETE)
            if not mandatory_window_ids:
                reason_codes.append(REASON_NO_PROTECTED_NOTAM)

        v1_positions = {nid: idx + 1 for idx, nid in enumerate(v1_full_ids)}
        v2_positions = {nid: idx + 1 for idx, nid in enumerate(v2_full_ids)}
        evidence: dict[str, Any] = {
            "policy": "mandatory_coverage_parity",
            "protected_restriction_types": sorted(protected_types),
            "v1_checklist_top_n": int(v1_profile.checklist_top_n),
            "v2_checklist_top_n": int(profile.checklist_top_n),
            "v1_candidate_count": len(v1_full_ids),
            "v2_candidate_count": len(v2_full_ids),
            "mandatory_positions": {
                nid: {
                    "restriction_type": restriction_of(nid),
                    "v1_rank": v1_positions.get(nid),
                    "v2_rank": v2_positions.get(nid),
                    "in_v1_checklist": nid in v1_checklist,
                    "in_v2_checklist": nid in v2_checklist,
                }
                for nid in mandatory_window_ids
            },
            "severity_weights": dict(self._grid_cfg.get("severity_weights", {})),
            "channel_mix_v1": dict(v1_profile.ranking_weights.get("channel_mix", {})),
            "channel_mix_v2": dict(profile.ranking_weights.get("channel_mix", {})),
        }

        return RouteEligibilityDecision(
            decision_id=decision_id or f"ADJ-{uuid.uuid4().hex[:12].upper()}",
            flight_plan_id=query.flight_plan_id,
            corridor_grids=tuple(query.corridor_grids),
            requested_version=profile.version_id,
            selected_version=profile.version_id if eligible else VERSION_V1,
            eligible=eligible,
            reason_codes=tuple(reason_codes),
            required_cover_ids=required_cover_ids,
            mandatory_window_ids=mandatory_window_ids,
            v1_checklist_ids=v1_checklist,
            v2_checklist_ids=v2_checklist,
            v2_full_ranking_ids=v2_full_ids,
            dropped_mandatory_ids=dropped_ids + absent_ids,
            evidence=evidence,
            base_epoch=bundle.meta.epoch_id,
            snapshot_digest=bundle.meta.snapshot_digest,
            profile_fingerprint=profile.fingerprint,
            evaluated_utc=now_utc_iso(),
        )

    def adjudicate_routes(
        self,
        plans: list[dict[str, Any] | FlightCorridorQuery],
        version_id: str = VERSION_V2,
        *,
        epoch_id: int | None = None,
        persist: bool = True,
        application_id: str = "",
    ) -> RolloutAdjudication:
        """Adjudicate the usable route scope for a batch of flight plans at one epoch."""
        profile = self.registry.get(version_id)
        bundle = self._grid_store.load_epoch_bundle(epoch_id=epoch_id)
        if bundle is None:
            raise RuntimeError("No committed NOTAM epoch available for ranking adjudication")
        segment = self._segment_provider(bundle.meta.epoch_id)
        adjudication_id = f"ADJ-{uuid.uuid4().hex[:12].upper()}"
        decisions = tuple(
            self.adjudicate_route(
                plan,
                profile.version_id,
                bundle=bundle,
                segment=segment,
                decision_id=adjudication_id,
            )
            for plan in plans
        )
        eligible_ids = tuple(d.flight_plan_id for d in decisions if d.eligible)
        ineligible_ids = tuple(d.flight_plan_id for d in decisions if not d.eligible)
        grid_set: set[str] = set()
        for decision in decisions:
            if decision.eligible:
                grid_set.update(decision.corridor_grids)
        scope_blob = json.dumps(
            {
                "epoch": bundle.meta.epoch_id,
                "digest": bundle.meta.snapshot_digest,
                "version": profile.version_id,
                "eligible": sorted(eligible_ids),
                "denied": [
                    {"plan": d.flight_plan_id, "dropped": list(d.dropped_mandatory_ids), "reasons": list(d.reason_codes)}
                    for d in decisions
                    if not d.eligible
                ],
            },
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        scope_digest = hashlib.sha256(scope_blob.encode("utf-8")).hexdigest()[:24]
        adjudication = RolloutAdjudication(
            decision_id=adjudication_id,
            requested_version=profile.version_id,
            base_epoch=bundle.meta.epoch_id,
            snapshot_digest=bundle.meta.snapshot_digest,
            profile_fingerprint=profile.fingerprint,
            created_utc=now_utc_iso(),
            route_decisions=decisions,
            eligible_plan_ids=eligible_ids,
            ineligible_plan_ids=ineligible_ids,
            eligible_grid_cells=tuple(sorted(grid_set)),
            scope_digest=scope_digest,
        )
        if persist:
            self._persist_adjudication(adjudication, application_id=application_id)
        return adjudication

    # ----------------------------------------------------------- applications

    def _persist_adjudication(self, adjudication: RolloutAdjudication, *, application_id: str = "") -> None:
        with ledger_lock_for(self._db_file):
            conn = open_wal_connection(self._db_file)
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO ranking_adjudications (
                        decision_id, requested_version, base_epoch, snapshot_digest,
                        profile_fingerprint, payload_json, created_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        adjudication.decision_id,
                        adjudication.requested_version,
                        adjudication.base_epoch,
                        adjudication.snapshot_digest,
                        adjudication.profile_fingerprint,
                        json.dumps(adjudication.as_dict(), ensure_ascii=False),
                        adjudication.created_utc,
                    ),
                )
                for decision in adjudication.route_decisions:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO ranking_route_decisions (
                            decision_id, application_id, plan_id, requested_version, selected_version,
                            eligible, base_epoch, snapshot_digest, reason_codes_json, evidence_json, created_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            decision.decision_id,
                            application_id,
                            decision.flight_plan_id,
                            decision.requested_version,
                            decision.selected_version,
                            1 if decision.eligible else 0,
                            decision.base_epoch,
                            decision.snapshot_digest,
                            json.dumps(list(decision.reason_codes), ensure_ascii=False),
                            json.dumps(decision.evidence, ensure_ascii=False),
                            decision.evaluated_utc,
                        ),
                    )
                conn.execute("COMMIT;")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def _row_to_record(self, row: Any, *, idempotent_replay: bool = False) -> ReleaseApplicationRecord:
        credential_dict = json.loads(str(row["credential_json"]))
        decision_dict = json.loads(str(row["decision_json"]))
        credential = RolloutCredential(
            credential_id=str(credential_dict["credential_id"]),
            application_id=str(credential_dict["application_id"]),
            issuer=str(credential_dict.get("issuer", row["issuer"])),
            version_id=str(credential_dict["version_id"]),
            credential_token=str(credential_dict["credential_token"]),
            base_epoch=int(credential_dict["base_epoch"]),
            base_snapshot_digest=str(credential_dict["base_snapshot_digest"]),
            profile_fingerprint=str(credential_dict["profile_fingerprint"]),
            scope_plan_ids=tuple(credential_dict.get("scope_plan_ids", [])),
            scope_grid_cells=tuple(credential_dict.get("scope_grid_cells", [])),
            decision_id=str(credential_dict["decision_id"]),
            decision_digest=str(credential_dict["decision_digest"]),
            status=str(credential_dict.get("status", row["status"])),
            issued_utc=str(credential_dict["issued_utc"]),
            idempotent_replay=idempotent_replay,
        )
        adjudication = self._adjudication_from_dict(decision_dict)
        return ReleaseApplicationRecord(
            application_id=str(row["application_id"]),
            issuer=str(row["issuer"]),
            requested_version=str(row["requested_version"]),
            status=str(row["status"]),
            credential=credential,
            adjudication=adjudication,
            retry_count=int(row["retry_count"]),
            created_utc=str(row["created_utc"]),
            updated_utc=str(row["updated_utc"]),
            idempotent_replay=idempotent_replay,
        )

    @staticmethod
    def _adjudication_from_dict(doc: dict[str, Any]) -> RolloutAdjudication:
        routes = tuple(
            RouteEligibilityDecision(
                decision_id=str(d["decision_id"]),
                flight_plan_id=str(d["flight_plan_id"]),
                corridor_grids=tuple(d.get("corridor_grids", [])),
                requested_version=str(d["requested_version"]),
                selected_version=str(d["selected_version"]),
                eligible=bool(d["eligible"]),
                reason_codes=tuple(d.get("reason_codes", [])),
                required_cover_ids=tuple(d.get("required_cover_ids", [])),
                mandatory_window_ids=tuple(d.get("mandatory_window_ids", [])),
                v1_checklist_ids=tuple(d.get("v1_checklist_ids", [])),
                v2_checklist_ids=tuple(d.get("v2_checklist_ids", [])),
                v2_full_ranking_ids=tuple(d.get("v2_full_ranking_ids", [])),
                dropped_mandatory_ids=tuple(d.get("dropped_mandatory_ids", [])),
                evidence=dict(d.get("evidence", {})),
                base_epoch=int(d["base_epoch"]),
                snapshot_digest=str(d["snapshot_digest"]),
                profile_fingerprint=str(d["profile_fingerprint"]),
                evaluated_utc=str(d["evaluated_utc"]),
            )
            for d in doc.get("routes", [])
        )
        scope = doc.get("usable_route_scope", {}) if isinstance(doc.get("usable_route_scope"), dict) else {}
        return RolloutAdjudication(
            decision_id=str(doc["decision_id"]),
            requested_version=str(doc["requested_version"]),
            base_epoch=int(doc["base_epoch"]),
            snapshot_digest=str(doc["snapshot_digest"]),
            profile_fingerprint=str(doc["profile_fingerprint"]),
            created_utc=str(doc["created_utc"]),
            route_decisions=routes,
            eligible_plan_ids=tuple(scope.get("eligible_plan_ids", doc.get("eligible_plan_ids", []))),
            ineligible_plan_ids=tuple(scope.get("ineligible_plan_ids", doc.get("ineligible_plan_ids", []))),
            eligible_grid_cells=tuple(scope.get("eligible_grid_cells", doc.get("eligible_grid_cells", []))),
            scope_digest=str(doc.get("scope_digest", "")),
        )

    def _find_application_row(self, application_id: str) -> Any | None:
        conn = open_wal_connection(self._db_file)
        try:
            return conn.execute(
                "SELECT * FROM ranking_release_applications WHERE application_id = ?;",
                (application_id,),
            ).fetchone()
        finally:
            conn.close()

    def submit_application(
        self,
        application_id: str,
        plans: list[dict[str, Any] | FlightCorridorQuery],
        issuer: str = "ops_chief",
        version_id: str = VERSION_V2,
    ) -> ReleaseApplicationRecord:
        """Submit a ranking rollout application; timeout retries with the same id return the SAME credential."""
        app_id = str(application_id or "").strip()
        if not app_id:
            raise ValueError("application_id is required for a ranking release application")
        if not isinstance(plans, (list, tuple)) or not plans:
            raise ValueError("plans must be a non-empty list of flight plan documents")
        profile = self.registry.get(version_id, active_only=True)

        with ledger_lock_for(self._db_file):
            existing = self._find_application_row(app_id)
            if existing is not None:
                # Timeout retry / duplicate submission: never mint a second credential.
                conn = open_wal_connection(self._db_file)
                try:
                    conn.execute("BEGIN IMMEDIATE;")
                    conn.execute(
                        "UPDATE ranking_release_applications SET retry_count = retry_count + 1, "
                        "updated_utc = ? WHERE application_id = ?;",
                        (now_utc_iso(), app_id),
                    )
                    conn.execute("COMMIT;")
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK;")
                    raise
                finally:
                    conn.close()
                refreshed = self._find_application_row(app_id)
                assert refreshed is not None
                return self._row_to_record(refreshed, idempotent_replay=True)

            adjudication = self.adjudicate_routes(
                plans, profile.version_id, persist=False
            )
            issued_utc = now_utc_iso()
            credential_id = f"RLC-{uuid.uuid4().hex[:12].upper()}"
            token_blob = "|".join(
                [
                    app_id,
                    credential_id,
                    str(adjudication.base_epoch),
                    adjudication.snapshot_digest,
                    adjudication.profile_fingerprint,
                ]
            )
            credential_token = "RCT-" + hashlib.sha256(token_blob.encode("utf-8")).hexdigest()[:32]
            credential = RolloutCredential(
                credential_id=credential_id,
                application_id=app_id,
                issuer=str(issuer or "ops_chief"),
                version_id=profile.version_id,
                credential_token=credential_token,
                base_epoch=adjudication.base_epoch,
                base_snapshot_digest=adjudication.snapshot_digest,
                profile_fingerprint=adjudication.profile_fingerprint,
                scope_plan_ids=adjudication.eligible_plan_ids,
                scope_grid_cells=adjudication.eligible_grid_cells,
                decision_id=adjudication.decision_id,
                decision_digest=adjudication.scope_digest,
                status=APPLICATION_ISSUED,
                issued_utc=issued_utc,
            )
            record = ReleaseApplicationRecord(
                application_id=app_id,
                issuer=credential.issuer,
                requested_version=profile.version_id,
                status=APPLICATION_ISSUED,
                credential=credential,
                adjudication=adjudication,
                retry_count=0,
                created_utc=issued_utc,
                updated_utc=issued_utc,
            )
            self._persist_adjudication(adjudication, application_id=app_id)

            conn = open_wal_connection(self._db_file)
            try:
                conn.execute("BEGIN IMMEDIATE;")
                try:
                    conn.execute(
                        """
                        INSERT INTO ranking_release_applications (
                            application_id, issuer, requested_version, status, credential_id,
                            credential_token, base_epoch, base_snapshot_digest, profile_fingerprint,
                            scope_plan_ids_json, scope_grid_cells_json, decision_id, decision_digest,
                            retry_count, credential_json, decision_json, created_utc, updated_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            app_id,
                            record.issuer,
                            record.requested_version,
                            record.status,
                            credential.credential_id,
                            credential.credential_token,
                            credential.base_epoch,
                            credential.base_snapshot_digest,
                            credential.profile_fingerprint,
                            json.dumps(list(credential.scope_plan_ids), ensure_ascii=False),
                            json.dumps(list(credential.scope_grid_cells), ensure_ascii=False),
                            credential.decision_id,
                            credential.decision_digest,
                            0,
                            json.dumps(credential._asdict(), ensure_ascii=False),
                            json.dumps(adjudication.as_dict(), ensure_ascii=False),
                            issued_utc,
                            issued_utc,
                        ),
                    )
                    conn.execute("COMMIT;")
                except Exception as insert_exc:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK;")
                    # Concurrent duplicate submission won the race: return the original credential.
                    if "UNIQUE constraint failed" in str(insert_exc):
                        winner = self._find_application_row(app_id)
                        if winner is not None:
                            return self._row_to_record(winner, idempotent_replay=True)
                    raise
            finally:
                conn.close()
            return record

    def get_application(self, application_id: str) -> ReleaseApplicationRecord | None:
        row = self._find_application_row(str(application_id or "").strip())
        return self._row_to_record(row) if row is not None else None

    def list_applications(self, limit: int = 20) -> list[ReleaseApplicationRecord]:
        conn = open_wal_connection(self._db_file)
        try:
            rows = conn.execute(
                "SELECT * FROM ranking_release_applications ORDER BY created_utc DESC, application_id DESC LIMIT ?;",
                (max(1, int(limit)),),
            ).fetchall()
        finally:
            conn.close()
        return [self._row_to_record(row) for row in rows]

    # ----------------------------------------------------------- credentials

    def _resolve_credential(self, credential_ref: Any) -> RolloutCredential:
        if credential_ref is None:
            raise RankingCredentialError("A rollout credential is required for the enforced v2 path")
        if isinstance(credential_ref, RolloutCredential):
            return credential_ref
        if isinstance(credential_ref, dict):
            return RolloutCredential(
                credential_id=str(credential_ref.get("credential_id") or credential_ref.get("credential") or ""),
                application_id=str(credential_ref.get("application_id", "")),
                issuer=str(credential_ref.get("issuer", "")),
                version_id=str(credential_ref.get("version_id") or credential_ref.get("ranking_version") or VERSION_V2),
                credential_token=str(
                    credential_ref.get("credential_token") or credential_ref.get("token") or ""
                ),
                base_epoch=int(credential_ref.get("base_epoch", 0)),
                base_snapshot_digest=str(credential_ref.get("base_snapshot_digest", "")),
                profile_fingerprint=str(credential_ref.get("profile_fingerprint", "")),
                scope_plan_ids=tuple(credential_ref.get("scope_plan_ids", [])),
                scope_grid_cells=tuple(credential_ref.get("scope_grid_cells", [])),
                decision_id=str(credential_ref.get("decision_id", "")),
                decision_digest=str(credential_ref.get("decision_digest", "")),
                status=str(credential_ref.get("status", APPLICATION_ISSUED)),
                issued_utc=str(credential_ref.get("issued_utc", "")),
            )
        ref = str(credential_ref).strip()
        conn = open_wal_connection(self._db_file)
        try:
            row = conn.execute(
                """
                SELECT * FROM ranking_release_applications
                WHERE application_id = ? OR credential_id = ? OR credential_token = ?;
                """,
                (ref, ref, ref),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise RankingCredentialError(f"Unknown rollout credential/application reference: {ref}")
        return self._row_to_record(row).credential

    def authorize_plan(
        self,
        credential_ref: Any,
        plan_id: str,
        *,
        bundle: Any | None = None,
        epoch_id: int | None = None,
    ) -> RolloutCredential:
        """Validate a credential against the CURRENT epoch (concurrency guard) and route scope."""
        credential = self._resolve_credential(credential_ref)
        if credential.status != APPLICATION_ISSUED:
            raise RankingCredentialError(
                f"Credential {credential.credential_id} is {credential.status}",
                code="CREDENTIAL_NOT_ISSUED",
            )
        # A withdrawn generation can never authorize a new switch.
        self.registry.get(credential.version_id, active_only=True)

        bundle = bundle or self._grid_store.load_epoch_bundle(epoch_id=epoch_id)
        if bundle is None:
            raise RuntimeError("No committed NOTAM epoch available for credential validation")
        meta = bundle.meta
        if meta.epoch_id != credential.base_epoch or meta.snapshot_digest != credential.base_snapshot_digest:
            raise RankingRolloutStaleError(
                expected_epoch=credential.base_epoch,
                head_epoch=meta.epoch_id,
                expected_digest=credential.base_snapshot_digest,
                head_digest=meta.snapshot_digest,
                application_id=credential.application_id,
                credential_id=credential.credential_id,
                plan_id=str(plan_id or ""),
            )
        if plan_id and plan_id not in credential.scope_plan_ids:
            raise RankingCredentialError(
                f"Route {plan_id} is outside the adjudicated scope of credential "
                f"{credential.credential_id} (scope={list(credential.scope_plan_ids)})",
                code=REASON_OUT_OF_SCOPE,
            )
        return credential

    # ------------------------------------------------------- search integration

    def prepare_search(
        self,
        plan_payload: dict[str, Any],
        *,
        ranking_version: str | None = None,
        credential_ref: Any = None,
        bundle: Any,
        segment: Any,
    ) -> RankingSearchContext:
        """Resolve the truthful ranking version for one dispatch and assemble receipt basis."""
        plan_id = str(plan_payload.get("flight_plan_id", "FP-UNNAMED"))
        requested = normalize_version_id(ranking_version) if ranking_version else (
            VERSION_V2 if credential_ref is not None else VERSION_V1
        )

        if requested == VERSION_V1 and credential_ref is None:
            profile = self.registry.get(VERSION_V1)
            query = build_flight_query(plan_payload, default_top_n=int(profile.checklist_top_n))
            basis = {
                "decision": DECISION_BASELINE_V1,
                "requested_version": VERSION_V1,
                "selected_version": VERSION_V1,
                "reason_codes": ["STABLE_BASELINE_VERSION"],
                "profile_fingerprint": profile.fingerprint,
                "base_epoch": bundle.meta.epoch_id,
                "snapshot_digest": bundle.meta.snapshot_digest,
                "gate": "baseline_current_production",
            }
            return RankingSearchContext(
                query=query, profile=profile, selected_version=VERSION_V1,
                decision=None, credential=None, basis=basis,
            )

        if requested == VERSION_V2:
            if credential_ref is not None:
                credential = self.authorize_plan(
                    credential_ref, plan_id, bundle=bundle
                )
                profile = self.registry.get(credential.version_id, active_only=True)
                query = build_flight_query(plan_payload, default_top_n=int(profile.checklist_top_n))
                decision = self.adjudicate_route(
                    plan_payload,
                    profile.version_id,
                    bundle=bundle,
                    segment=segment,
                    decision_id=credential.decision_id,
                )
                basis = {
                    "decision": DECISION_CREDENTIAL_ENFORCED,
                    "requested_version": VERSION_V2,
                    "selected_version": VERSION_V2,
                    "enforcement": "rollout_credential",
                    "application_id": credential.application_id,
                    "credential_id": credential.credential_id,
                    "credential_token": credential.credential_token,
                    "credential_status": credential.status,
                    "credential_issued_utc": credential.issued_utc,
                    "credential_scope_plan_ids": list(credential.scope_plan_ids),
                    "credential_scope_grid_cells": list(credential.scope_grid_cells),
                    "decision_id": credential.decision_id,
                    "decision_digest": credential.decision_digest,
                    "epoch_binding_verified": True,
                    "base_epoch": credential.base_epoch,
                    "base_snapshot_digest": credential.base_snapshot_digest,
                    "current_epoch": bundle.meta.epoch_id,
                    "current_snapshot_digest": bundle.meta.snapshot_digest,
                    "profile_fingerprint": profile.fingerprint,
                    "reason_codes": list(decision.reason_codes)
                    + ["CREDENTIAL_EPOCH_BINDING_VERIFIED"],
                    "coverage": decision.as_dict(),
                }
                return RankingSearchContext(
                    query=query, profile=profile, selected_version=VERSION_V2,
                    decision=decision, credential=credential, basis=basis,
                )

            # No credential: run the live safety gate at the current epoch.
            profile = self.registry.get(VERSION_V2, active_only=True)
            decision = self.adjudicate_route(
                plan_payload, VERSION_V2, bundle=bundle, segment=segment
            )
            if decision.eligible:
                query = build_flight_query(
                    plan_payload, default_top_n=int(profile.checklist_top_n)
                )
                basis = {
                    "decision": DECISION_ELIGIBLE_V2,
                    "requested_version": VERSION_V2,
                    "selected_version": VERSION_V2,
                    "enforcement": "live_mandatory_coverage_gate",
                    "decision_id": decision.decision_id,
                    "base_epoch": decision.base_epoch,
                    "snapshot_digest": decision.snapshot_digest,
                    "profile_fingerprint": decision.profile_fingerprint,
                    "reason_codes": list(decision.reason_codes),
                    "eligible_plan_ids": [decision.flight_plan_id],
                    "dropped_mandatory_ids": list(decision.dropped_mandatory_ids),
                    "mandatory_notam_ids": list(decision.required_cover_ids),
                    "v1_checklist_ids": list(decision.v1_checklist_ids),
                    "v2_checklist_ids": list(decision.v2_checklist_ids),
                    "coverage": decision.as_dict(),
                }
                return RankingSearchContext(
                    query=query, profile=profile, selected_version=VERSION_V2,
                    decision=decision, credential=None, basis=basis,
                )

            # Gate rejected the route: do not switch; issue the receipt on v1 with the written basis.
            v1_profile = self.registry.get(VERSION_V1)
            query = build_flight_query(
                plan_payload, default_top_n=int(v1_profile.checklist_top_n)
            )
            basis = {
                "decision": DECISION_INELIGIBLE_FALLBACK,
                "requested_version": VERSION_V2,
                "selected_version": VERSION_V1,
                "enforcement": "live_mandatory_coverage_gate",
                "decision_id": decision.decision_id,
                "base_epoch": decision.base_epoch,
                "snapshot_digest": decision.snapshot_digest,
                "requested_profile_fingerprint": decision.profile_fingerprint,
                "selected_profile_fingerprint": v1_profile.fingerprint,
                "reason_codes": list(decision.reason_codes),
                "dropped_mandatory_ids": list(decision.dropped_mandatory_ids),
                "mandatory_notam_ids": list(decision.required_cover_ids),
                "v1_checklist_ids": list(decision.v1_checklist_ids),
                "v2_checklist_ids": list(decision.v2_checklist_ids),
                "coverage": decision.as_dict(),
            }
            return RankingSearchContext(
                query=query, profile=v1_profile, selected_version=VERSION_V1,
                decision=decision, credential=None, basis=basis,
            )

        # Any other explicit version (custom registered profile) behaves like the v2 gate path.
        profile = self.registry.get(requested, active_only=True)
        decision = self.adjudicate_route(
            plan_payload, requested, bundle=bundle, segment=segment
        )
        selected = requested if decision.eligible else VERSION_V1
        effective_profile = profile if decision.eligible else self.registry.get(VERSION_V1)
        query = build_flight_query(
            plan_payload, default_top_n=int(effective_profile.checklist_top_n)
        )
        return RankingSearchContext(
            query=query,
            profile=effective_profile,
            selected_version=selected,
            decision=decision,
            credential=None,
            basis={
                "decision": DECISION_ELIGIBLE_V2 if decision.eligible else DECISION_INELIGIBLE_FALLBACK,
                "requested_version": requested,
                "selected_version": selected,
                "decision_id": decision.decision_id,
                "reason_codes": list(decision.reason_codes),
                "dropped_mandatory_ids": list(decision.dropped_mandatory_ids),
                "coverage": decision.as_dict(),
            },
        )

    # ---------------------------------------------------------------- replay

    def replay_record(self, receipt: Any) -> ReceiptReplayReport:
        """Recompute the hit ordering of a signed receipt from its frozen profile/query/epoch."""
        frozen_profile = getattr(receipt, "ranking_profile", None)
        if isinstance(frozen_profile, dict) and frozen_profile:
            profile = RankingVersionProfile(
                version_id=str(frozen_profile.get("version_id", receipt.ranking_version)),
                label=str(frozen_profile.get("label", "")),
                ranking_weights=dict(frozen_profile.get("ranking_weights", {})),
                checklist_top_n=int(
                    frozen_profile.get(
                        "checklist_top_n",
                        frozen_profile.get("ranking_weights", {}).get("default_top_n", 10),
                    )
                ),
                protected_restriction_types=tuple(
                    frozen_profile.get("protected_restriction_types", ("PROHIBITED",))
                ),
                fingerprint=str(
                    frozen_profile.get("profile_fingerprint")
                    or receipt.ranking_profile_fingerprint
                    or ""
                ),
                source=str(frozen_profile.get("source", "receipt-frozen")),
                status=str(frozen_profile.get("status", VERSION_ACTIVE)),
            )
        else:
            profile = self.registry.get(getattr(receipt, "ranking_version", VERSION_V1))

        query = query_from_snapshot(getattr(receipt, "query_snapshot", None) or {})
        bundle = self._grid_store.load_epoch_bundle(epoch_id=int(receipt.active_epoch))
        if bundle is None:
            raise RuntimeError(f"Epoch {receipt.active_epoch} for receipt {receipt.receipt_id} is missing")
        segment = self._segment_provider(bundle.meta.epoch_id)
        matches = self._window_eval.evaluate_single(segment, query)
        searcher = CorridorSearcher(airspace_cfg=self._grid_cfg, ranking_cfg=profile.ranking_weights)
        result = searcher.search_corridor(segment, query, matches)

        original_order = tuple(str(h["notam_id"]) for h in receipt.hits)
        reproduced_order = tuple(h.notam_id for h in result.hits)
        original_ranks = tuple(
            {
                "rank": int(h["rank"]),
                "notam_id": str(h["notam_id"]),
                "fused_rank_score": float(h.get("fused_rank_score", 0.0)),
            }
            for h in receipt.hits
        )
        reproduced_ranks = tuple(
            {
                "rank": h.rank,
                "notam_id": h.notam_id,
                "fused_rank_score": round(h.fused_rank_score, 6),
            }
            for h in result.hits
        )
        return ReceiptReplayReport(
            receipt_id=receipt.receipt_id,
            flight_plan_id=receipt.flight_plan_id,
            ranking_version=profile.version_id,
            profile_fingerprint=profile.fingerprint,
            active_epoch=receipt.active_epoch,
            original_order=original_order,
            reproduced_order=reproduced_order,
            order_match=original_order == reproduced_order,
            original_ranks=original_ranks,
            reproduced_ranks=reproduced_ranks,
            replayed_utc=now_utc_iso(),
        )

    def replay_receipt_id(self, receipt_id: str) -> ReceiptReplayReport | None:
        if self._receipt_log is None:
            raise RankingCredentialError("Receipt log is not wired into the rollout controller")
        receipt = self._receipt_log.load_receipt(receipt_id)
        if receipt is None:
            return None
        return self.replay_record(receipt)


# Convenience aliases for callers that prefer a "release gate" / "service" vocabulary.
RankingReleaseService = RankingRolloutController
RankingRolloutGate = RankingRolloutController
RankingReleaseGate = RankingRolloutController
RankingReleaseController = RankingRolloutController
RankingGateController = RankingRolloutController
RolloutGateService = RankingRolloutController
RankingRolloutService = RankingRolloutController

# Method aliases covering common reference naming choices.
RankingRolloutController.adjudicate = RankingRolloutController.adjudicate_routes  # type: ignore[attr-defined]
RankingRolloutController.adjudicate_scope = RankingRolloutController.adjudicate_routes  # type: ignore[attr-defined]
RankingRolloutController.issue_credential = RankingRolloutController.submit_application  # type: ignore[attr-defined]
RankingRolloutController.release_application = RankingRolloutController.submit_application  # type: ignore[attr-defined]
RankingRolloutController.create_application = RankingRolloutController.submit_application  # type: ignore[attr-defined]
RankingRolloutController.replay_receipt_order = RankingRolloutController.replay_receipt_id  # type: ignore[attr-defined]
RankingRolloutController.revoke_version = RankingRolloutController.withdraw_version  # type: ignore[attr-defined]
RankingRolloutController.deactivate_version = RankingRolloutController.withdraw_version  # type: ignore[attr-defined]
