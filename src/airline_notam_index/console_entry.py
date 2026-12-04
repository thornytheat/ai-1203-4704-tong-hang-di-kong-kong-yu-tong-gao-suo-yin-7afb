"""CLI entrypoint for low-altitude NOTAM indexing, rollback, and dispatch verification."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Callable, Sequence

from .airspace_grid_store import StaleEpochWriteError
from .dispatch_server import run_http_server
from .index_orchestrator import NotamIndexOrchestrator
from .ranking_rollout_ctl import RankingRolloutError
from .runtime_cfg import resolve_runtime_config


def _emit_stdout(data: object) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2))


def _cmd_listen(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    run_http_server(
        host=args.host or orch.cfg.bind_addr,
        port=args.port or orch.cfg.listen_port,
        orchestrator=orch,
    )
    return 0


def _cmd_publish(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    payload = json.loads(Path(args.batch_file).read_text(encoding="utf-8"))
    expected = args.expected_epoch if args.expected_epoch is not None else orch.grid_store.head_epoch()
    result = orch.publish_delta_batch(payload, expected_epoch=expected)
    _emit_stdout(result)
    return 0 if result.get("committed") else 2


def _cmd_rollback(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    expected = args.expected_epoch if args.expected_epoch is not None else orch.grid_store.head_epoch()
    report = orch.execute_rollback(
        expected_head_epoch=expected,
        issuer=args.issuer,
        target_epoch_id=args.target_epoch,
        faulty_batch_code=args.faulty_batch,
    )
    _emit_stdout(report.as_dict())
    return 0


def _cmd_search(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    ranking_version = getattr(args, "ranking_version", None)
    rollout_credential = getattr(args, "rollout_credential", None)
    try:
        if args.plan_file:
            plans = json.loads(Path(args.plan_file).read_text(encoding="utf-8"))
            if isinstance(plans, list):
                receipts = orch.query_corridor_batch(
                    plans,
                    epoch_id=args.epoch,
                    ranking_version=ranking_version,
                    rollout_credential=rollout_credential,
                )
                _emit_stdout({"count": len(receipts), "receipts": [r.as_dict() for r in receipts]})
                return 0
            receipt = orch.query_corridor_plan(
                plans,
                epoch_id=args.epoch,
                ranking_version=ranking_version,
                rollout_credential=rollout_credential,
            )
            _emit_stdout(receipt.as_dict())
            return 0

        plan_doc = {
            "flight_plan_id": args.plan_id,
            "dispatcher": args.dispatcher,
            "corridor_grids": [g.strip() for g in args.grids.split(",") if g.strip()],
            "cruise_min_m": args.min_alt,
            "cruise_max_m": args.max_alt,
            "window_start": args.start,
            "window_end": args.end,
            "keywords": args.keywords,
        }
        receipt = orch.query_corridor_plan(
            plan_doc,
            epoch_id=args.epoch,
            ranking_version=ranking_version,
            rollout_credential=rollout_credential,
        )
        _emit_stdout(receipt.as_dict())
        return 0
    except RankingRolloutError as exc:
        _emit_stdout({"error": "ranking_rollout_rejected", "detail": str(exc), **_rollout_error_attrs(exc)})
        return 2


def _rollout_error_attrs(exc: Exception) -> dict[str, object]:
    attrs: dict[str, object] = {}
    for key in ("expected_epoch", "head_epoch", "expected_digest", "head_digest",
                "application_id", "credential_id", "plan_id", "version_id", "code"):
        value = getattr(exc, key, None)
        if value is not None and value != "":
            attrs[key] = value
    return attrs


def _load_plans_arg(path: str) -> list[dict]:
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict) and isinstance(payload.get("plans"), list):
        return payload["plans"]
    return [payload]


def _cmd_ranking_versions(_args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    _emit_stdout({"ranking_versions": orch.ranking_rollout.list_versions()})
    return 0


def _cmd_ranking_adjudicate(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    plans = _load_plans_arg(args.plan_file)
    adjudication = orch.adjudicate_ranking_scope(
        plans,
        ranking_version=args.version,
        epoch_id=args.epoch,
    )
    _emit_stdout(adjudication.as_dict())
    return 0


def _cmd_ranking_release(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    plans = _load_plans_arg(args.plan_file)
    record = orch.submit_ranking_release(
        args.application_id,
        plans,
        issuer=args.issuer,
        ranking_version=args.version,
    )
    _emit_stdout(record.as_dict())
    return 0


def _cmd_ranking_withdraw(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    result = orch.withdraw_ranking_version(
        args.version,
        issuer=args.issuer,
        reason=args.reason or "",
    )
    _emit_stdout({"withdrawn": result})
    return 0


def _cmd_replay_receipt(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    report = orch.replay_receipt(args.receipt_id)
    if report is None:
        _emit_stdout({"error": "receipt_not_found", "receipt_id": args.receipt_id})
        return 1
    _emit_stdout(report.as_dict())
    return 0


def _cmd_dirty_drill(_args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    fixture_file = orch.cfg.fixtures_dir / "dirty_notam_cases.json"
    fixture = json.loads(fixture_file.read_text(encoding="utf-8"))

    mixed_batch = {
        "batch_code": "BATCH-DIRTY-DRILL",
        "issuer": "drill_cli",
        "records": fixture.get("mixed_and_corrupted_records", []),
    }
    head_before = orch.grid_store.head_epoch()
    ingest_res = orch.publish_delta_batch(mixed_batch, expected_epoch=head_before)

    stale_guard: dict[str, object] = {"blocked": False}
    try:
        orch.publish_delta_batch(mixed_batch, expected_epoch=0)
    except StaleEpochWriteError as exc:
        stale_guard = {
            "blocked": True,
            "expected_epoch": exc.expected_epoch,
            "head_epoch": exc.head_epoch,
        }

    empty_receipt = orch.query_corridor_plan(fixture["empty_corridor_query"])
    rollback_rep = None
    if ingest_res.get("committed"):
        rollback_rep = orch.execute_rollback(
            expected_head_epoch=orch.grid_store.head_epoch(),
            issuer="drill_cli",
            faulty_batch_code="BATCH-DIRTY-DRILL",
        ).as_dict()

    _emit_stdout(
        {
            "health": orch.health_summary(),
            "dirty_ingest_result": ingest_res,
            "optimistic_lock_check": stale_guard,
            "empty_corridor_receipt": empty_receipt.as_dict(),
            "rollback_verification": rollback_rep,
        }
    )
    return 0


def _cmd_receipts(args: argparse.Namespace, orch: NotamIndexOrchestrator) -> int:
    if args.receipt_id:
        rec = orch.receipt_log.load_receipt(args.receipt_id)
        if rec is None:
            _emit_stdout({"error": "receipt_not_found", "receipt_id": args.receipt_id})
            return 1
        _emit_stdout(rec.as_dict())
        return 0

    out: dict[str, object] = {
        "health": orch.health_summary(),
        "epochs": [e.as_dict() for e in orch.grid_store.list_epochs()],
        "recent_receipts": orch.receipt_log.recent_summaries(limit=args.limit),
    }
    if args.archive:
        out["archive"] = orch.receipt_log.dump_atomic_archive().as_dict()
    _emit_stdout(out)
    return 0


COMMAND_HANDLERS: dict[str, Callable[[argparse.Namespace, NotamIndexOrchestrator], int]] = {
    "listen": _cmd_listen,
    "publish": _cmd_publish,
    "rollback": _cmd_rollback,
    "search": _cmd_search,
    "dirty-drill": _cmd_dirty_drill,
    "receipts": _cmd_receipts,
    "ranking-versions": _cmd_ranking_versions,
    "ranking-adjudicate": _cmd_ranking_adjudicate,
    "ranking-release": _cmd_ranking_release,
    "ranking-withdraw": _cmd_ranking_withdraw,
    "replay-receipt": _cmd_replay_receipt,
}


def build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="airline-notam-index",
        description="Low-altitude general aviation NOTAM incremental index and rollback CLI",
    )
    parser.add_argument("--cfg-root", default=None, help="Override config directory")
    parser.add_argument("--state-dir", default=None, help="Override state/export directory")
    parser.add_argument("--ledger-db", default=None, help="Override SQLite WAL ledger file")

    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_listen = sub.add_parser("listen", help="Start HTTP API server")
    p_listen.add_argument("--host", default=None)
    p_listen.add_argument("--port", type=int, default=None)

    p_pub = sub.add_parser("publish", help="Publish an incremental NOTAM batch JSON file")
    p_pub.add_argument("--batch-file", required=True)
    p_pub.add_argument("--expected-epoch", type=int, default=None)

    p_rb = sub.add_parser("rollback", help="Roll back a faulty batch or restore prior epoch")
    p_rb.add_argument("--target-epoch", type=int, default=None)
    p_rb.add_argument("--faulty-batch", default=None)
    p_rb.add_argument("--expected-epoch", type=int, default=None)
    p_rb.add_argument("--issuer", default="cli_dispatcher")

    p_search = sub.add_parser("search", help="Query NOTAMs for a corridor flight plan")
    p_search.add_argument("--plan-file", default=None)
    p_search.add_argument("--plan-id", default="FP-CLI-001")
    p_search.add_argument("--dispatcher", default="DSP-CLI")
    p_search.add_argument("--grids", default="G31N-121E-L01,G31N-121E-L02")
    p_search.add_argument("--min-alt", type=int, default=150)
    p_search.add_argument("--max-alt", type=int, default=700)
    p_search.add_argument("--start", default="2026-12-03T02:30:00Z")
    p_search.add_argument("--end", default="2026-12-03T05:00:00Z")
    p_search.add_argument("--keywords", default="无人机 限飞")
    p_search.add_argument("--epoch", type=int, default=None)
    p_search.add_argument(
        "--ranking-version",
        default=None,
        help="Ranking generation to use (v1 stable / v2 trial; aliases: new, compact, 新版)",
    )
    p_search.add_argument(
        "--rollout-credential",
        default=None,
        help="Rollout credential id/token/application id binding the adjudicated epoch scope",
    )

    sub.add_parser("dirty-drill", help="Run dirty timezone/truncation/empty-corridor/rollback drill")

    p_rcp = sub.add_parser("receipts", help="Inspect epochs and dispatch receipts")
    p_rcp.add_argument("--receipt-id", default=None)
    p_rcp.add_argument("--limit", type=int, default=15)
    p_rcp.add_argument("--archive", action="store_true")

    sub.add_parser("ranking-versions", aliases=["ranking-status"],
                   help="List registered ranking versions and withdrawal status")

    p_adj = sub.add_parser(
        "ranking-adjudicate",
        aliases=["adjudicate-ranking", "ranking-gate", "ranking-scope"],
        help="Adjudicate the usable route scope for a ranking version with coverage basis",
    )
    p_adj.add_argument("--plan-file", required=True)
    p_adj.add_argument("--version", default="v2", help="Ranking version to adjudicate (default v2)")
    p_adj.add_argument("--epoch", type=int, default=None)

    p_rel = sub.add_parser(
        "ranking-release",
        aliases=["release-ranking", "ranking-apply", "ranking-rollout"],
        help="Submit an idempotent ranking release application and issue its rollout credential",
    )
    p_rel.add_argument("--application-id", required=True, help="Stable application id; retries return the same credential")
    p_rel.add_argument("--plan-file", required=True)
    p_rel.add_argument("--version", default="v2")
    p_rel.add_argument("--issuer", default="duty_desk")

    p_wd = sub.add_parser(
        "ranking-withdraw",
        aliases=["withdraw-ranking", "ranking-revoke"],
        help="Withdraw a ranking version for new dispatches (old receipts stay replayable)",
    )
    p_wd.add_argument("--version", default="v2")
    p_wd.add_argument("--issuer", default="ops_chief")
    p_wd.add_argument("--reason", default="")

    p_rep = sub.add_parser(
        "replay-receipt",
        aliases=["receipt-replay", "replay"],
        help="Recompute the hit ordering stored on a signed receipt using its frozen ranking profile",
    )
    p_rep.add_argument("--receipt-id", required=True)

    return parser


CLI_COMMAND_CANONICAL: dict[str, str] = {
    "listen": "listen",
    "publish": "publish",
    "rollback": "rollback",
    "search": "search",
    "dirty-drill": "dirty-drill",
    "receipts": "receipts",
    "ranking-versions": "ranking-versions",
    "ranking-status": "ranking-versions",
    "ranking-adjudicate": "ranking-adjudicate",
    "adjudicate-ranking": "ranking-adjudicate",
    "ranking-gate": "ranking-adjudicate",
    "ranking-scope": "ranking-adjudicate",
    "ranking-release": "ranking-release",
    "release-ranking": "ranking-release",
    "ranking-apply": "ranking-release",
    "ranking-rollout": "ranking-release",
    "ranking-withdraw": "ranking-withdraw",
    "withdraw-ranking": "ranking-withdraw",
    "ranking-revoke": "ranking-withdraw",
    "replay-receipt": "replay-receipt",
    "receipt-replay": "replay-receipt",
    "replay": "replay-receipt",
}


def entrypoint(argv: Sequence[str] | None = None) -> int:
    parser = build_cli_parser()
    parsed = parser.parse_args(argv)
    cfg = resolve_runtime_config(
        cfg_root=parsed.cfg_root,
        state_dir=parsed.state_dir,
        ledger_db=parsed.ledger_db,
    )
    orch = NotamIndexOrchestrator(cfg)
    canonical = CLI_COMMAND_CANONICAL.get(parsed.subcommand, parsed.subcommand)
    handler = COMMAND_HANDLERS[canonical]
    return handler(parsed, orch)


if __name__ == "__main__":
    sys.exit(entrypoint())
