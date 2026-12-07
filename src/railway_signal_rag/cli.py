"""Structured CLI entrypoint for railway_signal_rag."""

from __future__ import annotations

import argparse
import sys
from typing import Sequence

from .core.signal_db import read_json_file
from .interlock_turn_parser import TurnUtterance
from .pipeline import SignalRagEngine, serialize_json
from .rail_rule_versioner import RuleMutationRequest


def build_parser() -> argparse.ArgumentParser:
    """Build argument parser with subcommands for demo, degraded, query, revoke, audit, and serve."""
    parser = argparse.ArgumentParser(
        prog="railway-signal-rag",
        description="Railway signal maintenance regulation conversational RAG CLI",
    )
    parser.add_argument("--project-root", default=None, help="Optional project root directory")
    parser.add_argument("--state-dir", default=None, help="Optional writable SQLite WAL state directory")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")

    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run normal multi-turn railway signal troubleshooting demo")
    sub.add_parser("degraded", help="Run degraded suite (OOD, stale WAL version, abolition propagation)")

    q_cmd = sub.add_parser("query", help="Run a single troubleshooting query")
    q_cmd.add_argument("--session-id", default="CLI-SESSION-1")
    q_cmd.add_argument("--credential-id", default="OP-BJN-101")
    q_cmd.add_argument("--as-of", default="2026-06-15T09:30:00Z")
    q_cmd.add_argument("--turn", action="append", required=True, help="Turn text (repeatable)")

    r_cmd = sub.add_parser("revoke", help="Abolish a regulation rule with optimistic version check")
    r_cmd.add_argument("--rule-id", required=True)
    r_cmd.add_argument("--expected-version", type=int, required=True)
    r_cmd.add_argument("--effective-to", default=None)
    r_cmd.add_argument("--reason", default="CLI rule revocation")

    sub.add_parser("audit", help="Reconcile journal vouchers against current abolished rules and export manifest")

    bdemo_cmd = sub.add_parser("batch-demo", help="Run the staggered cross-reference batch switch narrative")
    bdemo_cmd.add_argument("--scenario", default=None, help="Optional scenario JSON path")

    bp_cmd = sub.add_parser("batch-publish", help="Publish an idempotent batch version switch from a JSON file")
    bp_cmd.add_argument("--batch-file", required=True, help="JSON file containing the batch payload (or {\"batch\": ...})")
    bp_cmd.add_argument("--as-of", default=None, help="Override adjudication instant (ISO-8601 UTC)")

    br_cmd = sub.add_parser("batch-readback", help="Read back actually effective batch clauses via the basis sheet chain")
    br_cmd.add_argument("--batch-id", required=True)
    br_cmd.add_argument("--as-of", default=None)
    br_cmd.add_argument("--query", default=None)
    br_cmd.add_argument("--credential-id", default=None)

    brel_cmd = sub.add_parser("batch-release", help="Release held coherence groups whose companions are due")
    brel_cmd.add_argument("--batch-id", default=None)
    brel_cmd.add_argument("--as-of", default=None)

    s_cmd = sub.add_parser("serve", help="Launch stdlib HTTP JSON API server")
    s_cmd.add_argument("--host", default="0.0.0.0")
    s_cmd.add_argument("--port", type=int, default=8000)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Execute CLI subcommand and return process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        from .server import run_server

        run_server(host=args.host, port=args.port, project_root=args.project_root, state_dir=args.state_dir)
        return 0

    engine = SignalRagEngine(project_root=args.project_root, state_dir=args.state_dir)

    if args.command == "demo":
        result = engine.run_demo_suite()
        if args.json:
            print(serialize_json(result))
        else:
            for item in result["dialogue_results"]:
                print(
                    f"[{item['session_id']}] status={item['troubleshooting_sheet']['status']} "
                    f"pruned_acl={item['acl_pruning']['pruned_count']} "
                    f"abolished_filtered={item['ttl_filtering']['abolished_filtered_count']} "
                    f"cited={item['troubleshooting_sheet']['cited_rule_ids']}"
                )
            print(f"Reconciliation consistent={result['reconciliation']['consistent']}")
        return 0

    if args.command == "degraded":
        result = engine.run_degraded_suite()
        if args.json:
            print(serialize_json(result))
        else:
            print(
                f"OOD abstained={result['ood_rejection']['ranking']['ood_abstained']} "
                f"reason={result['ood_rejection']['ranking']['rejection_reason']}"
            )
            print(
                f"Revocation accepted={result['revocation_propagation']['accepted']} "
                f"stale_rejected={not result['stale_version_rejected']['accepted']} "
                f"stale_code={result['stale_version_rejected']['reason_code']}"
            )
        return 0

    if args.command == "query":
        turns = [
            TurnUtterance(turn_index=idx, speaker=args.credential_id, text=text)
            for idx, text in enumerate(args.turn, start=1)
        ]
        result = engine.query_troubleshooting(
            session_id=args.session_id,
            turns=turns,
            credential=args.credential_id,
            as_of_utc=args.as_of,
        )
        print(serialize_json(result))
        return 0

    if args.command == "revoke":
        result = engine.mutate_and_propagate(
            RuleMutationRequest(
                target_kind="TECH_RULE",
                rule_id=args.rule_id,
                expected_version=args.expected_version,
                new_status="ABOLISHED",
                new_effective_to=args.effective_to,
                reason=args.reason,
            )
        )
        print(serialize_json(result))
        return 0 if result["accepted"] else 2

    if args.command == "audit":
        rules, _, snapshot = engine.versioner.get_snapshot()
        abolished_ids = {r.rule_id for r in rules if r.status in {"ABOLISHED", "REVOKED", "SUPERSEDED"}}
        rec = engine.journal.reconcile(abolished_ids, snapshot.revision_epoch_hash)
        manifest = engine.journal.export_json_manifest()
        payload = {
            "consistent": rec.consistent,
            "total_vouchers": rec.total_vouchers,
            "total_invalidations": rec.total_invalidations,
            "violations": list(rec.violations),
            "export_path": manifest.export_path,
            "manifest_sha256": manifest.manifest_sha256,
        }
        print(serialize_json(payload))
        return 0 if rec.consistent else 2

    if args.command == "batch-demo":
        result = engine.run_batch_switch_demo(args.scenario)
        print(serialize_json(result))
        t0 = result["readback_t0"]
        t1 = result["readback_t1"]
        print(
            f"[batch-demo {result['scenario_id']}] publish={result['publish']['reason_code']} "
            f"replay={result['retry_replay']['reason_code']} "
            f"t0_effective={t0['effective_rule_ids']} "
            f"t0_consistent={t0['consistency']['consistent']} "
            f"t1_effective={t1['effective_rule_ids']} "
            f"release={result['release_after_companion_due']['changed']}"
        )
        return 0

    if args.command == "batch-publish":
        payload = read_json_file(args.batch_file)
        result = engine.publish_batch_switch(payload, as_of_utc=args.as_of)
        print(serialize_json(result))
        return 0 if result.get("accepted") else 2

    if args.command == "batch-readback":
        result = engine.readback_batch_basis_sheet(
            batch_id=args.batch_id,
            as_of_utc=args.as_of,
            query_text=args.query,
            credential=args.credential_id,
        )
        print(serialize_json(result))
        return 0 if result["consistency"]["consistent"] else 2

    if args.command == "batch-release":
        result = engine.release_batch_groups(as_of_utc=args.as_of, batch_id=args.batch_id)
        print(serialize_json(result))
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
