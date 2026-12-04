"""Contracts for M8 ranking-version rollout: version profiles, scope adjudication, idempotent credentials, and receipt replay."""

from __future__ import annotations

import hashlib
import json
from typing import Any, NamedTuple, Optional, Sequence

# Canonical ranking version ids recorded on formal dispatch receipts.
VERSION_V1 = "v1"
VERSION_V2 = "v2"
CANONICAL_VERSIONS: tuple[str, ...] = (VERSION_V1, VERSION_V2)
DEFAULT_VERSION = VERSION_V1

# Accepted caller aliases for the two registered ranking generations.
VERSION_ALIASES: dict[str, str] = {
    "v1": VERSION_V1,
    "v1-stable": VERSION_V1,
    "1": VERSION_V1,
    "1.0": VERSION_V1,
    "stable": VERSION_V1,
    "legacy": VERSION_V1,
    "current": VERSION_V1,
    "baseline": VERSION_V1,
    "ranking_weights": VERSION_V1,
    "old": VERSION_V1,
    "旧版": VERSION_V1,
    "现行版": VERSION_V1,
    "稳定版": VERSION_V1,
    "v2": VERSION_V2,
    "v2-trial": VERSION_V2,
    "2": VERSION_V2,
    "2.0": VERSION_V2,
    "new": VERSION_V2,
    "new-version": VERSION_V2,
    "candidate": VERSION_V2,
    "trial": VERSION_V2,
    "compact": VERSION_V2,
    "rollout": VERSION_V2,
    "新版": VERSION_V2,
    "新版排序": VERSION_V2,
    "试用版": VERSION_V2,
    "紧凑版": VERSION_V2,
}

VERSION_ACTIVE = "ACTIVE"
VERSION_WITHDRAWN = "WITHDRAWN"

APPLICATION_ISSUED = "ISSUED"
APPLICATION_REVOKED = "REVOKED"

DECISION_ELIGIBLE_V2 = "ELIGIBLE_V2_SELECTED"
DECISION_INELIGIBLE_FALLBACK = "INELIGIBLE_FALLBACK_V1"
DECISION_BASELINE_V1 = "BASELINE_V1"
DECISION_CREDENTIAL_ENFORCED = "CREDENTIAL_V2_ENFORCED"

# Adjudication reason codes (written verbatim onto receipts and decision records).
REASON_COVERAGE_COMPLETE = "MANDATORY_COVERAGE_COMPLETE"
REASON_NO_PROTECTED_NOTAM = "NO_PROTECTED_NOTAM_IN_WINDOW"
REASON_DROPPED_FROM_CHECKLIST = "MANDATORY_NOTAM_DROPPED_FROM_CHECKLIST"
REASON_ABSENT_FROM_CANDIDATES = "MANDATORY_NOTAM_ABSENT_FROM_RANKED_CANDIDATES"
REASON_STALE_EPOCH = "ROLLOUT_CHECK_STALE_EPOCH"
REASON_VERSION_WITHDRAWN = "RANKING_VERSION_WITHDRAWN"
REASON_OUT_OF_SCOPE = "ROUTE_OUTSIDE_ROLLOUT_SCOPE"
REASON_CREDENTIAL_REPLAY = "IDEMPOTENT_CREDENTIAL_REPLAY"


def normalize_version_id(raw: str | None, default: str = DEFAULT_VERSION) -> str:
    """Map caller-supplied version labels/aliases to the canonical v1/v2 id."""
    if raw is None or str(raw).strip() == "":
        return default
    key = str(raw).strip().lower()
    if key in VERSION_ALIASES:
        return VERSION_ALIASES[key]
    # Also accept Chinese alias keys that were lower-cased (CJK unaffected).
    if str(raw).strip() in VERSION_ALIASES:
        return VERSION_ALIASES[str(raw).strip()]
    raise RankingVersionNotFoundError(f"Unknown ranking version: {raw!r}")


def canonical_profile_fingerprint(
    version_id: str,
    label: str,
    ranking_weights: dict[str, Any],
    checklist_top_n: int,
    protected_types: Sequence[str],
) -> str:
    """Deterministic SHA-256 fingerprint binding a frozen ranking profile."""
    blob = json.dumps(
        {
            "version_id": version_id,
            "label": label,
            "ranking_weights": ranking_weights,
            "checklist_top_n": int(checklist_top_n),
            "protected_restriction_types": tuple(str(t).upper() for t in protected_types),
        },
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:20]


class RankingRolloutError(RuntimeError):
    """Base class for ranking-version rollout, gate, and credential failures."""


class RankingVersionNotFoundError(RankingRolloutError):
    """Requested ranking version is not registered."""


class RankingVersionWithdrawnError(RankingRolloutError):
    """Requested ranking version has been withdrawn and cannot serve new dispatches."""

    def __init__(self, version_id: str, *, issuer: str = "", reason: str = "") -> None:
        self.version_id = version_id
        self.issuer = issuer
        self.reason = reason
        detail = f"Ranking version {version_id} has been withdrawn"
        if reason:
            detail += f": {reason}"
        super().__init__(detail)


class RankingRolloutStaleError(RankingRolloutError):
    """A rollout decision/credential was computed on an epoch superseded by new NOTAMs (concurrency guard)."""

    def __init__(
        self,
        *,
        expected_epoch: int,
        head_epoch: int,
        expected_digest: str = "",
        head_digest: str = "",
        application_id: str = "",
        credential_id: str = "",
        plan_id: str = "",
    ) -> None:
        self.expected_epoch = int(expected_epoch)
        self.head_epoch = int(head_epoch)
        self.expected_digest = expected_digest
        self.head_digest = head_digest
        self.application_id = application_id
        self.credential_id = credential_id
        self.plan_id = plan_id
        super().__init__(
            "Stale ranking rollout check: credential anchored at epoch "
            f"{self.expected_epoch} ({expected_digest[:12]}) but current head is epoch "
            f"{self.head_epoch} ({head_digest[:12]}); re-adjudicate against the new NOTAM epoch "
            "before switching affected routes."
        )


class RankingCredentialError(RankingRolloutError):
    """Credential is unknown, revoked, malformed, or does not cover the requested route."""

    def __init__(self, detail: str, *, code: str = "INVALID_ROLLOUT_CREDENTIAL") -> None:
        self.code = code
        super().__init__(detail)


class RouteNotEligibleForRankingError(RankingRolloutError):
    """Strict credential-enforced dispatch asked to use v2 on a route the gate rejected."""

    def __init__(self, decision: "RouteEligibilityDecision") -> None:
        self.decision = decision
        super().__init__(
            f"Route {decision.flight_plan_id} is not eligible for {decision.requested_version}: "
            + ",".join(decision.reason_codes)
        )


class RankingVersionProfile(NamedTuple):
    """Immutable, fingerprinted ranking generation (fusion parameters + checklist policy)."""

    version_id: str
    label: str
    ranking_weights: dict[str, Any]
    checklist_top_n: int
    protected_restriction_types: tuple[str, ...]
    fingerprint: str
    source: str = "configs/ranking_versions.json"
    status: str = VERSION_ACTIVE
    withdrawn_utc: str = ""
    withdraw_issuer: str = ""
    withdraw_reason: str = ""

    def is_active(self) -> bool:
        return self.status != VERSION_WITHDRAWN

    def as_dict(self) -> dict[str, Any]:
        return {
            "version_id": self.version_id,
            "label": self.label,
            "status": self.status,
            "ranking_weights": dict(self.ranking_weights),
            "checklist_top_n": int(self.checklist_top_n),
            "protected_restriction_types": list(self.protected_restriction_types),
            "profile_fingerprint": self.fingerprint,
            "source": self.source,
            "withdrawn_utc": self.withdrawn_utc,
            "withdraw_issuer": self.withdraw_issuer,
            "withdraw_reason": self.withdraw_reason,
        }


class RouteEligibilityDecision(NamedTuple):
    """Per-route safety adjudication: whether the new ranking may serve this corridor."""

    decision_id: str
    flight_plan_id: str
    corridor_grids: tuple[str, ...]
    requested_version: str
    selected_version: str
    eligible: bool
    reason_codes: tuple[str, ...]
    # Protected (no-fly etc.) NOTAMs the baseline retrieval actually surfaces.
    required_cover_ids: tuple[str, ...]
    # Every protected NOTAM overlapping the route window/altitude (spatial-agnostic audit view).
    mandatory_window_ids: tuple[str, ...]
    v1_checklist_ids: tuple[str, ...]
    v2_checklist_ids: tuple[str, ...]
    v2_full_ranking_ids: tuple[str, ...]
    dropped_mandatory_ids: tuple[str, ...]
    evidence: dict[str, Any]
    base_epoch: int
    snapshot_digest: str
    profile_fingerprint: str
    evaluated_utc: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "flight_plan_id": self.flight_plan_id,
            "corridor_grids": list(self.corridor_grids),
            "requested_version": self.requested_version,
            "selected_version": self.selected_version,
            "eligible": self.eligible,
            "reason_codes": list(self.reason_codes),
            "required_cover_ids": list(self.required_cover_ids),
            "mandatory_window_ids": list(self.mandatory_window_ids),
            "v1_checklist_ids": list(self.v1_checklist_ids),
            "v2_checklist_ids": list(self.v2_checklist_ids),
            "v2_full_ranking_ids": list(self.v2_full_ranking_ids),
            "dropped_mandatory_ids": list(self.dropped_mandatory_ids),
            "evidence": self.evidence,
            "base_epoch": self.base_epoch,
            "snapshot_digest": self.snapshot_digest,
            "profile_fingerprint": self.profile_fingerprint,
            "evaluated_utc": self.evaluated_utc,
        }


class RolloutAdjudication(NamedTuple):
    """System verdict on the usable route scope for a ranking version at one immutable epoch."""

    decision_id: str
    requested_version: str
    base_epoch: int
    snapshot_digest: str
    profile_fingerprint: str
    created_utc: str
    route_decisions: tuple[RouteEligibilityDecision, ...]
    eligible_plan_ids: tuple[str, ...]
    ineligible_plan_ids: tuple[str, ...]
    eligible_grid_cells: tuple[str, ...]
    scope_digest: str

    def decision_for(self, flight_plan_id: str) -> Optional[RouteEligibilityDecision]:
        for decision in self.route_decisions:
            if decision.flight_plan_id == flight_plan_id:
                return decision
        return None

    def as_dict(self) -> dict[str, Any]:
        scope = {
            "eligible_plan_ids": list(self.eligible_plan_ids),
            "ineligible_plan_ids": list(self.ineligible_plan_ids),
            "eligible_grid_cells": list(self.eligible_grid_cells),
        }
        return {
            "decision_id": self.decision_id,
            "requested_version": self.requested_version,
            "base_epoch": self.base_epoch,
            "snapshot_digest": self.snapshot_digest,
            "profile_fingerprint": self.profile_fingerprint,
            "created_utc": self.created_utc,
            "usable_route_scope": scope,
            # Flattened scope aliases for CLI/HTTP consumers.
            "eligible_plan_ids": list(self.eligible_plan_ids),
            "ineligible_plan_ids": list(self.ineligible_plan_ids),
            "eligible_grid_cells": list(self.eligible_grid_cells),
            "eligible_count": len(self.eligible_plan_ids),
            "ineligible_count": len(self.ineligible_plan_ids),
            "scope_digest": self.scope_digest,
            "routes": [d.as_dict() for d in self.route_decisions],
        }


class RolloutCredential(NamedTuple):
    """One idempotently issued rollout credential binding a release application to an epoch-scoped route scope."""

    credential_id: str
    application_id: str
    issuer: str
    version_id: str
    credential_token: str
    base_epoch: int
    base_snapshot_digest: str
    profile_fingerprint: str
    scope_plan_ids: tuple[str, ...]
    scope_grid_cells: tuple[str, ...]
    decision_id: str
    decision_digest: str
    status: str
    issued_utc: str
    idempotent_replay: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "credential_id": self.credential_id,
            # Friendly aliases accepted by dispatch clients.
            "credential": self.credential_id,
            "voucher_id": self.credential_id,
            "credential_token": self.credential_token,
            "token": self.credential_token,
            "application_id": self.application_id,
            "issuer": self.issuer,
            "ranking_version": self.version_id,
            "version_id": self.version_id,
            "base_epoch": self.base_epoch,
            "base_snapshot_digest": self.base_snapshot_digest,
            "profile_fingerprint": self.profile_fingerprint,
            "scope_plan_ids": list(self.scope_plan_ids),
            "scope_grid_cells": list(self.scope_grid_cells),
            "decision_id": self.decision_id,
            "decision_digest": self.decision_digest,
            "status": self.status,
            "issued_utc": self.issued_utc,
            "idempotent_replay": self.idempotent_replay,
        }


class ReleaseApplicationRecord(NamedTuple):
    """Persistent release application with its single non-duplicated credential and adjudication."""

    application_id: str
    issuer: str
    requested_version: str
    status: str
    credential: RolloutCredential
    adjudication: RolloutAdjudication
    retry_count: int
    created_utc: str
    updated_utc: str
    idempotent_replay: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "application_id": self.application_id,
            "issuer": self.issuer,
            "requested_version": self.requested_version,
            "status": self.status,
            "retry_count": self.retry_count,
            "created_utc": self.created_utc,
            "updated_utc": self.updated_utc,
            "idempotent_replay": self.idempotent_replay,
            "credential": self.credential.as_dict(),
            "adjudication": self.adjudication.as_dict(),
        }


class RankingSearchContext(NamedTuple):
    """Resolved version/gate decision for one dispatch search, ready for receipt provenance."""

    query: Any
    profile: RankingVersionProfile
    selected_version: str
    decision: Optional[RouteEligibilityDecision]
    credential: Optional[RolloutCredential]
    basis: dict[str, Any]

    def provenance(self) -> dict[str, Any]:
        query_snapshot = dict(self.query._asdict())
        query_snapshot["corridor_grids"] = list(self.query.corridor_grids)
        query_snapshot["keywords"] = list(self.query.keywords)
        return {
            "ranking_version": self.selected_version,
            "ranking_profile_fingerprint": self.profile.fingerprint,
            "ranking_profile": self.profile.as_dict(),
            "query_snapshot": query_snapshot,
            "rollout_basis": self.basis,
        }


class ReceiptReplayReport(NamedTuple):
    """Deterministic recomputation of the hit order stored on a signed receipt."""

    receipt_id: str
    flight_plan_id: str
    ranking_version: str
    profile_fingerprint: str
    active_epoch: int
    original_order: tuple[str, ...]
    reproduced_order: tuple[str, ...]
    order_match: bool
    original_ranks: tuple[dict[str, Any], ...]
    reproduced_ranks: tuple[dict[str, Any], ...]
    replayed_utc: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "flight_plan_id": self.flight_plan_id,
            "ranking_version": self.ranking_version,
            "profile_fingerprint": self.profile_fingerprint,
            "active_epoch": self.active_epoch,
            "original_order": list(self.original_order),
            "reproduced_order": list(self.reproduced_order),
            "order_match": self.order_match,
            "original_ranks": list(self.original_ranks),
            "reproduced_ranks": list(self.reproduced_ranks),
            "replayed_utc": self.replayed_utc,
        }
