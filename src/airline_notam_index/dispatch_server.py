"""Table-dispatched ThreadingHTTPServer API for airline_notam_index."""

from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

from .airspace_grid_store import StaleEpochWriteError
from .delta_segment_builder import SegmentChainCycleError
from .epoch_rollback_ctl import RollbackTargetError
from .index_orchestrator import NotamIndexOrchestrator
from .ranking_rollout_ctl import (
    RankingCredentialError,
    RankingRolloutError,
    RankingRolloutStaleError,
    RankingVersionWithdrawnError,
    RouteNotEligibleForRankingError,
)

RouteCallable = Callable[[NotamIndexOrchestrator, dict[str, Any], dict[str, list[str]]], tuple[int, dict[str, Any]]]

ROUTE_CATALOG = (
    ("GET", "/healthz", "Service liveness, WAL status, and epoch integrity check"),
    ("GET", "/routes", "Enumerate supported NOTAM HTTP endpoints"),
    ("GET", "/api/v1/epochs", "List committed NOTAM index epochs and rollback history"),
    ("POST", "/api/v1/notams/publish", "Ingest incremental NOTAM batch with optimistic epoch lock"),
    ("POST", "/api/v1/epochs/rollback", "Revert faulty batch or restore prior epoch into new epoch"),
    ("POST", "/api/v1/corridors/search", "Search active NOTAMs for one low-altitude flight plan"),
    ("POST", "/api/v1/corridors/batch", "Batch-invariant corridor search across multiple plans"),
    ("GET", "/api/v1/receipts", "List recent flight dispatch receipts"),
    ("GET", "/api/v1/receipts/<receipt_id>", "Fetch persisted receipt detail by receipt_id"),
    ("POST", "/api/v1/receipts/archive", "Atomically dump receipt archive JSON with SHA-256"),
    ("POST", "/api/v1/receipts/<receipt_id>/replay", "Recompute the signed receipt's hit order from its frozen ranking profile"),
    ("GET", "/api/v1/ranking/versions", "List registered ranking generations and withdrawal status"),
    ("POST", "/api/v1/ranking/adjudicate", "Adjudicate the per-route usable scope of a ranking version with coverage basis"),
    ("POST", "/api/v1/ranking/release-applications", "Submit idempotent ranking release application and issue credential"),
    ("GET", "/api/v1/ranking/applications/<application_id>", "Fetch a release application and its single credential"),
    ("POST", "/api/v1/ranking/versions/withdraw", "Withdraw a ranking generation for new dispatches"),
)


def _handle_healthz(orch: NotamIndexOrchestrator, _body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    return int(HTTPStatus.OK), {"status": "ok", **orch.health_summary()}


def _handle_routes(_orch: NotamIndexOrchestrator, _body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    return int(HTTPStatus.OK), {
        "routes": [{"method": m, "path": p, "description": d} for m, p, d in ROUTE_CATALOG]
    }


def _handle_list_epochs(orch: NotamIndexOrchestrator, _body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    epochs = [e.as_dict() for e in orch.grid_store.list_epochs()]
    return int(HTTPStatus.OK), {"head_epoch": orch.grid_store.head_epoch(), "epochs": epochs}


def _handle_publish_notams(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    expected = int(body["expected_epoch"])
    outcome = orch.publish_delta_batch(body, expected_epoch=expected)
    code = int(HTTPStatus.CREATED) if outcome.get("committed") else int(HTTPStatus.UNPROCESSABLE_ENTITY)
    return code, outcome


def _handle_rollback(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    report = orch.execute_rollback(
        expected_head_epoch=int(body["expected_head_epoch"]),
        issuer=str(body.get("issuer", "dispatch_api")),
        target_epoch_id=int(body["target_epoch_id"]) if body.get("target_epoch_id") is not None else None,
        faulty_batch_code=str(body["faulty_batch_code"]) if body.get("faulty_batch_code") else None,
    )
    return int(HTTPStatus.CREATED), report.as_dict()


def _handle_corridor_search(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    epoch_override = int(body["epoch_id"]) if body.get("epoch_id") is not None else None
    ranking_version = body.get("ranking_version") or body.get("ranking_version_id")
    credential = (
        body.get("rollout_credential")
        or body.get("credential")
        or body.get("credential_id")
        or body.get("application_id")
    )
    receipt = orch.query_corridor_plan(
        body,
        epoch_id=epoch_override,
        ranking_version=str(ranking_version) if ranking_version else None,
        rollout_credential=credential,
    )
    return int(HTTPStatus.OK), receipt.as_dict()


def _handle_corridor_batch(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    plans = body.get("plans")
    if not isinstance(plans, list):
        raise ValueError("'plans' must be a JSON array")
    epoch_override = int(body["epoch_id"]) if body.get("epoch_id") is not None else None
    ranking_version = body.get("ranking_version") or body.get("ranking_version_id")
    credential = (
        body.get("rollout_credential")
        or body.get("credential")
        or body.get("credential_id")
        or body.get("application_id")
    )
    receipts = orch.query_corridor_batch(
        plans,
        epoch_id=epoch_override,
        ranking_version=str(ranking_version) if ranking_version else None,
        rollout_credential=credential,
    )
    return int(HTTPStatus.OK), {
        "count": len(receipts),
        "receipts": [r.as_dict() for r in receipts],
    }


def _handle_list_receipts(orch: NotamIndexOrchestrator, _body: dict[str, Any], qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    limit = int(qs.get("limit", ["20"])[0])
    items = orch.receipt_log.recent_summaries(limit=limit)
    return int(HTTPStatus.OK), {"count": len(items), "receipts": items}


def _handle_archive_receipts(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    name = str(body.get("archive_name", "dispatch_receipts_archive.json"))
    summary = orch.receipt_log.dump_atomic_archive(archive_name=name)
    return int(HTTPStatus.OK), summary.as_dict()


def _handle_ranking_versions(orch: NotamIndexOrchestrator, _body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    return int(HTTPStatus.OK), {"ranking_versions": orch.ranking_rollout.list_versions()}


def _plans_from_body(body: dict[str, Any]) -> list[dict[str, Any]]:
    plans = body.get("plans")
    if isinstance(plans, list):
        return [p for p in plans if isinstance(p, dict)]
    if isinstance(body.get("plan"), dict):
        return [body["plan"]]
    if isinstance(body, dict) and body.get("corridor_grids"):
        return [body]
    raise ValueError("Request must contain 'plans' array or a single 'plan' object")


def _handle_ranking_adjudicate(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    plans = _plans_from_body(body)
    version = str(body.get("ranking_version") or body.get("version") or "v2")
    epoch_override = int(body["epoch_id"]) if body.get("epoch_id") is not None else None
    adjudication = orch.adjudicate_ranking_scope(plans, ranking_version=version, epoch_id=epoch_override)
    return int(HTTPStatus.OK), adjudication.as_dict()


def _handle_ranking_release(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    application_id = str(body.get("application_id") or "").strip()
    if not application_id:
        raise ValueError("'application_id' is required for a ranking release application")
    plans = _plans_from_body(body)
    version = str(body.get("ranking_version") or body.get("version") or "v2")
    issuer = str(body.get("issuer", "duty_desk"))
    record = orch.submit_ranking_release(application_id, plans, issuer=issuer, ranking_version=version)
    # Retry of the same application returns 200 with the stored credential; first issue is 201.
    code = int(HTTPStatus.OK) if record.idempotent_replay else int(HTTPStatus.CREATED)
    return code, record.as_dict()


def _handle_ranking_withdraw(orch: NotamIndexOrchestrator, body: dict[str, Any], _qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    version = str(body.get("version") or body.get("ranking_version") or "v2")
    result = orch.withdraw_ranking_version(
        version,
        issuer=str(body.get("issuer", "ops_chief")),
        reason=str(body.get("reason", "")),
    )
    return int(HTTPStatus.OK), {"withdrawn": result}


def _handle_replay_receipt(orch: NotamIndexOrchestrator, body: dict[str, Any], qs: dict[str, list[str]], receipt_id: str) -> tuple[int, dict[str, Any]]:
    report = orch.replay_receipt(receipt_id)
    if report is None:
        return int(HTTPStatus.NOT_FOUND), {"error": "receipt_not_found", "receipt_id": receipt_id}
    return int(HTTPStatus.OK), report.as_dict()


DISPATCH_TABLE: dict[tuple[str, str], RouteCallable] = {
    ("GET", "/healthz"): _handle_healthz,
    ("GET", "/routes"): _handle_routes,
    ("GET", "/api/v1/epochs"): _handle_list_epochs,
    ("GET", "/api/v1/receipts"): _handle_list_receipts,
    ("POST", "/api/v1/notams/publish"): _handle_publish_notams,
    ("POST", "/api/v1/epochs/rollback"): _handle_rollback,
    ("POST", "/api/v1/corridors/search"): _handle_corridor_search,
    ("POST", "/api/v1/corridors/batch"): _handle_corridor_batch,
    ("POST", "/api/v1/receipts/archive"): _handle_archive_receipts,
    ("GET", "/api/v1/ranking/versions"): _handle_ranking_versions,
    ("GET", "/api/v1/ranking"): _handle_ranking_versions,
    ("POST", "/api/v1/ranking/adjudicate"): _handle_ranking_adjudicate,
    ("POST", "/api/v1/ranking/rollout/adjudicate"): _handle_ranking_adjudicate,
    ("POST", "/api/v1/ranking/gate"): _handle_ranking_adjudicate,
    ("POST", "/api/v1/ranking/release-applications"): _handle_ranking_release,
    ("POST", "/api/v1/ranking/release"): _handle_ranking_release,
    ("POST", "/api/v1/ranking/applications"): _handle_ranking_release,
    ("POST", "/api/v1/ranking/rollout/applications"): _handle_ranking_release,
    ("POST", "/api/v1/ranking/rollout/release"): _handle_ranking_release,
    ("POST", "/api/v1/ranking/versions/withdraw"): _handle_ranking_withdraw,
    ("POST", "/api/v1/ranking/withdraw"): _handle_ranking_withdraw,
    ("POST", "/api/v1/ranking/rollout/withdraw"): _handle_ranking_withdraw,
}


class NotamHttpServer(ThreadingHTTPServer):
    """Multi-threaded HTTP server bound to a NotamIndexOrchestrator."""

    allow_reuse_address = True

    def __init__(self, bind_tuple: tuple[str, int], orchestrator: NotamIndexOrchestrator) -> None:
        self.orchestrator = orchestrator
        super().__init__(bind_tuple, NotamDispatchHandler)


class NotamDispatchHandler(BaseHTTPRequestHandler):
    """JSON dispatcher translating HTTP routes and domain errors to clean status codes."""

    server: NotamHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _emit(self, code: int, payload: dict[str, Any]) -> None:
        blob = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(blob)))
        self.end_headers()
        self.wfile.write(blob)

    def _decode_request_body(self) -> dict[str, Any]:
        raw_len = int(self.headers.get("Content-Length", "0") or "0")
        if raw_len <= 0:
            return {}
        decoded = json.loads(self.rfile.read(raw_len).decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("JSON request body must be an object")
        return decoded

    def _dispatch(self, method: str) -> None:
        parsed = urlparse(self.path)
        clean_path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)

        # Receipt replay is a sub-resource of a signed receipt (GET or POST).
        path_parts = clean_path.split("/")
        if (
            method in ("GET", "POST")
            and len(path_parts) == 6
            and clean_path.startswith("/api/v1/receipts/")
            and clean_path.endswith("/replay")
        ):
            rcp_id = path_parts[4]
            try:
                _code, response = _handle_replay_receipt(self.server.orchestrator, {}, qs, rcp_id)
                self._emit(_code, response)
            except RankingRolloutError as exc:
                self._emit_rollout_error(exc) if isinstance(exc, RankingRolloutStaleError) else self._emit(
                    int(HTTPStatus.UNPROCESSABLE_ENTITY),
                    {"error": "receipt_replay_failed", "detail": str(exc)},
                )
            except RuntimeError as exc:
                self._emit(int(HTTPStatus.INTERNAL_SERVER_ERROR), {"error": "receipt_replay_state_error", "detail": str(exc)})
            return

        if method == "GET" and clean_path.startswith("/api/v1/receipts/"):
            rcp_id = clean_path.split("/", 4)[-1]
            rec = self.server.orchestrator.receipt_log.load_receipt(rcp_id)
            if rec is None:
                self._emit(int(HTTPStatus.NOT_FOUND), {"error": "receipt_not_found", "receipt_id": rcp_id})
                return
            self._emit(int(HTTPStatus.OK), rec.as_dict())
            return

        if method == "GET" and clean_path.startswith("/api/v1/ranking/applications/"):
            app_id = clean_path.split("/", 5)[-1]
            record = self.server.orchestrator.ranking_rollout.get_application(app_id)
            if record is None:
                self._emit(int(HTTPStatus.NOT_FOUND), {"error": "application_not_found", "application_id": app_id})
                return
            self._emit(int(HTTPStatus.OK), record.as_dict())
            return

        handler = DISPATCH_TABLE.get((method, clean_path))
        if handler is None:
            self._emit(int(HTTPStatus.NOT_FOUND), {"error": "unknown_route", "method": method, "path": clean_path})
            return

        try:
            body = self._decode_request_body() if method == "POST" else {}
            status_code, response = handler(self.server.orchestrator, body, qs)
            self._emit(status_code, response)
        except StaleEpochWriteError as exc:
            self._emit(
                int(HTTPStatus.CONFLICT),
                {
                    "error": "stale_epoch_conflict",
                    "expected_epoch": exc.expected_epoch,
                    "head_epoch": exc.head_epoch,
                    "detail": str(exc),
                },
            )
        except RankingRolloutStaleError as exc:
            self._emit_rollout_error(exc)
        except RankingVersionWithdrawnError as exc:
            self._emit(
                int(HTTPStatus.CONFLICT),
                {
                    "error": "ranking_version_withdrawn",
                    "version_id": exc.version_id,
                    "issuer": exc.issuer,
                    "reason": exc.reason,
                    "detail": str(exc),
                },
            )
        except RankingCredentialError as exc:
            self._emit(
                int(HTTPStatus.FORBIDDEN),
                {"error": "ranking_credential_rejected", "code": exc.code, "detail": str(exc)},
            )
        except RouteNotEligibleForRankingError as exc:
            self._emit(
                int(HTTPStatus.UNPROCESSABLE_ENTITY),
                {
                    "error": "route_not_eligible_for_ranking",
                    "flight_plan_id": exc.decision.flight_plan_id,
                    "reason_codes": list(exc.decision.reason_codes),
                    "dropped_mandatory_ids": list(exc.decision.dropped_mandatory_ids),
                    "detail": str(exc),
                },
            )
        except RankingRolloutError as exc:
            self._emit(int(HTTPStatus.BAD_REQUEST), {"error": "ranking_rollout_error", "detail": str(exc)})
        except (RollbackTargetError, SegmentChainCycleError) as exc:
            self._emit(int(HTTPStatus.UNPROCESSABLE_ENTITY), {"error": "epoch_state_error", "detail": str(exc)})
        except (KeyError, ValueError, TypeError, json.JSONDecodeError) as exc:
            self._emit(int(HTTPStatus.BAD_REQUEST), {"error": "invalid_request", "detail": str(exc)})

    def _emit_rollout_error(self, exc: RankingRolloutStaleError) -> None:
        self._emit(
            int(HTTPStatus.CONFLICT),
            {
                "error": "ranking_rollout_stale_epoch",
                "code": "ROLLOUT_CHECK_STALE_EPOCH",
                "expected_epoch": exc.expected_epoch,
                "head_epoch": exc.head_epoch,
                "expected_snapshot_digest": exc.expected_digest,
                "head_snapshot_digest": exc.head_digest,
                "application_id": exc.application_id,
                "credential_id": exc.credential_id,
                "flight_plan_id": exc.plan_id,
                "detail": str(exc),
            },
        )

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_POST(self) -> None:
        self._dispatch("POST")


def run_http_server(host: str, port: int, orchestrator: NotamIndexOrchestrator) -> None:
    srv = NotamHttpServer((host, port), orchestrator)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
