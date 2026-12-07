"""SQLite WAL schema, optimistic version CAS updates, and policy epoch hashing."""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from ..core.signal_db import open_wal_sqlite, stable_sha256
from .contracts import (
    MutationOutcome,
    PolicyEpochSnapshot,
    PropagationEvent,
    RuleMutationRequest,
    VersionedAclState,
    VersionedRuleState,
)


def init_versioner_schema(conn: sqlite3.Connection) -> None:
    """Initialize SQLite WAL tables for rules, ACL policies, and epoch sequence."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS tech_rules (
            rule_id TEXT PRIMARY KEY,
            clause_family_id TEXT NOT NULL,
            revision_number INTEGER NOT NULL,
            status TEXT NOT NULL,
            effective_from TEXT NOT NULL,
            effective_to TEXT,
            bureau TEXT NOT NULL,
            depot TEXT NOT NULL,
            line_code TEXT NOT NULL,
            clearance_level TEXT NOT NULL,
            title TEXT NOT NULL,
            subsystem TEXT NOT NULL,
            raw_text TEXT NOT NULL,
            logged_rank INTEGER NOT NULL DEFAULT 1,
            logged_clicks INTEGER NOT NULL DEFAULT 0,
            logged_impressions INTEGER NOT NULL DEFAULT 1,
            row_version INTEGER NOT NULL DEFAULT 1
        );

        CREATE TABLE IF NOT EXISTS acl_policies (
            rule_id TEXT PRIMARY KEY,
            effect TEXT NOT NULL,
            priority INTEGER NOT NULL,
            bureau TEXT NOT NULL,
            depot TEXT NOT NULL,
            line_code TEXT NOT NULL,
            max_clearance TEXT NOT NULL,
            roles_json TEXT NOT NULL,
            row_version INTEGER NOT NULL DEFAULT 1
        );

        CREATE TABLE IF NOT EXISTS epoch_meta (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            epoch_seq INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS rule_switch_batches (
            batch_id TEXT PRIMARY KEY,
            request_hash TEXT NOT NULL,
            status TEXT NOT NULL,
            as_of_utc TEXT NOT NULL,
            actor_id TEXT NOT NULL,
            reason TEXT NOT NULL,
            request_json TEXT NOT NULL,
            adjudication_json TEXT NOT NULL,
            outcome_json TEXT NOT NULL,
            activated_rule_ids_json TEXT NOT NULL,
            held_rule_ids_json TEXT NOT NULL,
            epoch_seq_before INTEGER NOT NULL,
            epoch_seq_after INTEGER NOT NULL,
            published_at_utc TEXT NOT NULL,
            replay_count INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS rule_switch_batch_items (
            batch_id TEXT NOT NULL,
            item_id TEXT NOT NULL,
            rule_id TEXT NOT NULL,
            clause_family_id TEXT NOT NULL,
            revision_number INTEGER NOT NULL,
            group_id TEXT NOT NULL,
            decision TEXT NOT NULL,
            time_state TEXT NOT NULL,
            reason_code TEXT NOT NULL,
            effective_from TEXT NOT NULL,
            effective_to TEXT,
            cross_refs_json TEXT NOT NULL,
            supersedes_rule_id TEXT,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (batch_id, item_id)
        );
        CREATE INDEX IF NOT EXISTS idx_batch_items_rule
            ON rule_switch_batch_items(rule_id);

        CREATE TABLE IF NOT EXISTS tech_rule_revisions (
            revision_uid TEXT PRIMARY KEY,
            rule_id TEXT NOT NULL,
            clause_family_id TEXT NOT NULL,
            revision_number INTEGER NOT NULL,
            status TEXT NOT NULL,
            effective_from TEXT NOT NULL,
            effective_to TEXT,
            bureau TEXT NOT NULL,
            depot TEXT NOT NULL,
            line_code TEXT NOT NULL,
            clearance_level TEXT NOT NULL,
            title TEXT NOT NULL,
            subsystem TEXT NOT NULL,
            raw_text TEXT NOT NULL,
            logged_rank INTEGER NOT NULL DEFAULT 1,
            logged_clicks INTEGER NOT NULL DEFAULT 0,
            logged_impressions INTEGER NOT NULL DEFAULT 1,
            row_version INTEGER NOT NULL DEFAULT 1,
            batch_id TEXT,
            cross_refs_json TEXT NOT NULL DEFAULT '[]',
            recorded_at_utc TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_revisions_rule_window
            ON tech_rule_revisions(rule_id, effective_from);
        CREATE INDEX IF NOT EXISTS idx_revisions_batch
            ON tech_rule_revisions(batch_id);
        """
    )

    # Forward migration: batch lineage / cross-reference columns on the
    # materialized current-state catalog (older WAL files created by earlier
    # snapshots lack them).
    rule_cols = {row["name"] for row in conn.execute("PRAGMA table_info(tech_rules)").fetchall()}
    if "batch_id" not in rule_cols:
        conn.execute("ALTER TABLE tech_rules ADD COLUMN batch_id TEXT")
    if "cross_refs_json" not in rule_cols:
        conn.execute("ALTER TABLE tech_rules ADD COLUMN cross_refs_json TEXT")

    row = conn.execute("SELECT epoch_seq FROM epoch_meta WHERE id = 1").fetchone()
    if row is None:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        conn.execute("INSERT INTO epoch_meta (id, epoch_seq, updated_at) VALUES (1, 1, ?)", (now,))


def backfill_revision_history(conn: sqlite3.Connection) -> int:
    """Copy materialized tech_rules rows into the append-only revision ledger.

    The ledger preserves every clause's original text and half-open window so
    point-in-time readback can still return the old regulation when the new
    revision has since taken over. Idempotent via deterministic ``revision_uid``
    and ``INSERT OR IGNORE`` (safe under concurrent publishers). Rows owned by a
    batch publication already have their own ledger entry and are skipped here.
    """
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = conn.execute("SELECT * FROM tech_rules").fetchall()
    inserted = 0
    for r in rows:
        row_batch_id = r["batch_id"] if "batch_id" in r.keys() else None
        if row_batch_id:
            # Batch publisher writes the authoritative revision ledger row.
            continue
        uid = f"{r['rule_id']}#r{int(r['revision_number'])}#seed"
        cross_json = r["cross_refs_json"] if "cross_refs_json" in r.keys() and r["cross_refs_json"] else "[]"
        cur = conn.execute(
            "SELECT 1 FROM tech_rule_revisions WHERE revision_uid = ?", (uid,)
        ).fetchone()
        if cur is not None:
            continue
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO tech_rule_revisions (
                revision_uid, rule_id, clause_family_id, revision_number, status,
                effective_from, effective_to, bureau, depot, line_code, clearance_level,
                title, subsystem, raw_text, logged_rank, logged_clicks, logged_impressions,
                row_version, batch_id, cross_refs_json, recorded_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                uid, r["rule_id"], r["clause_family_id"], int(r["revision_number"]), r["status"],
                r["effective_from"], r["effective_to"], r["bureau"], r["depot"], r["line_code"],
                r["clearance_level"], r["title"], r["subsystem"], r["raw_text"],
                int(r["logged_rank"]), int(r["logged_clicks"]), int(r["logged_impressions"]),
                int(r["row_version"]),
                row_batch_id,
                cross_json, now,
            ),
        )
        if cur.rowcount and cur.rowcount > 0:
            inserted += 1
    return inserted


def seed_catalog_if_empty(
    conn: sqlite3.Connection,
    rules: Sequence[VersionedRuleState],
    acls: Sequence[VersionedAclState],
) -> None:
    """Populate initial rule and ACL rows when the WAL store starts fresh."""
    rule_cnt = conn.execute("SELECT COUNT(*) FROM tech_rules").fetchone()[0]
    acl_cnt = conn.execute("SELECT COUNT(*) FROM acl_policies").fetchone()[0]
    if rule_cnt == 0 and rules:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            for r in rules:
                conn.execute(
                    """
                    INSERT INTO tech_rules (
                        rule_id, clause_family_id, revision_number, status, effective_from,
                        effective_to, bureau, depot, line_code, clearance_level, title,
                        subsystem, raw_text, logged_rank, logged_clicks, logged_impressions, row_version
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        r.rule_id, r.clause_family_id, r.revision_number, r.status,
                        r.effective_from, r.effective_to, r.bureau, r.depot, r.line_code,
                        r.clearance_level, r.title, r.subsystem, r.raw_text,
                        r.logged_rank, r.logged_clicks, r.logged_impressions, r.row_version,
                    ),
                )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise

    if acl_cnt == 0 and acls:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            for a in acls:
                conn.execute(
                    """
                    INSERT INTO acl_policies (
                        rule_id, effect, priority, bureau, depot, line_code,
                        max_clearance, roles_json, row_version
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        a.rule_id, a.effect, a.priority, a.bureau, a.depot, a.line_code,
                        a.max_clearance, json.dumps(list(a.roles), ensure_ascii=False), a.row_version,
                    ),
                )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise


def load_rules_and_acls(
    conn: sqlite3.Connection,
) -> tuple[list[VersionedRuleState], list[VersionedAclState], int]:
    """Read current rules, ACLs, and epoch sequence from SQLite WAL."""
    rule_rows = conn.execute("SELECT * FROM tech_rules ORDER BY rule_id ASC").fetchall()
    acl_rows = conn.execute("SELECT * FROM acl_policies ORDER BY rule_id ASC").fetchall()
    meta = conn.execute("SELECT epoch_seq FROM epoch_meta WHERE id = 1").fetchone()
    epoch_seq = int(meta["epoch_seq"]) if meta is not None else 1

    rules = [
        VersionedRuleState(
            rule_id=r["rule_id"],
            clause_family_id=r["clause_family_id"],
            revision_number=int(r["revision_number"]),
            status=r["status"],
            effective_from=r["effective_from"],
            effective_to=r["effective_to"],
            bureau=r["bureau"],
            depot=r["depot"],
            line_code=r["line_code"],
            clearance_level=r["clearance_level"],
            title=r["title"],
            subsystem=r["subsystem"],
            raw_text=r["raw_text"],
            logged_rank=int(r["logged_rank"]),
            logged_clicks=int(r["logged_clicks"]),
            logged_impressions=int(r["logged_impressions"]),
            row_version=int(r["row_version"]),
            batch_id=r["batch_id"] if "batch_id" in r.keys() else None,
            cross_refs=tuple(json.loads(r["cross_refs_json"]))
            if "cross_refs_json" in r.keys() and r["cross_refs_json"]
            else (),
        )
        for r in rule_rows
    ]
    acls = [
        VersionedAclState(
            rule_id=a["rule_id"],
            effect=a["effect"],
            priority=int(a["priority"]),
            bureau=a["bureau"],
            depot=a["depot"],
            line_code=a["line_code"],
            max_clearance=a["max_clearance"],
            roles=tuple(json.loads(a["roles_json"])),
            row_version=int(a["row_version"]),
        )
        for a in acl_rows
    ]
    return rules, acls, epoch_seq


def build_epoch_snapshot(
    rules: Sequence[VersionedRuleState],
    acls: Sequence[VersionedAclState],
    epoch_seq: int,
) -> PolicyEpochSnapshot:
    """Compute canonical hashes over rules and ACL policies."""
    rev_hash = stable_sha256(
        [
            {
                "rule_id": r.rule_id,
                "status": r.status,
                "effective_from": r.effective_from,
                "effective_to": r.effective_to,
                "row_version": r.row_version,
                "batch_id": r.batch_id,
            }
            for r in sorted(rules, key=lambda x: x.rule_id)
        ]
    )
    pol_hash = stable_sha256(
        [
            {
                "rule_id": a.rule_id,
                "effect": a.effect,
                "priority": a.priority,
                "max_clearance": a.max_clearance,
                "roles": sorted(a.roles),
                "row_version": a.row_version,
            }
            for a in sorted(acls, key=lambda x: x.rule_id)
        ]
    )
    combined = stable_sha256({"seq": epoch_seq, "rev": rev_hash, "pol": pol_hash})[:24]
    return PolicyEpochSnapshot(
        epoch_seq=epoch_seq,
        policy_epoch_hash=pol_hash,
        revision_epoch_hash=rev_hash,
        combined_epoch_hash=combined,
    )


def execute_optimistic_mutation(
    db_path: Path,
    req: RuleMutationRequest,
) -> MutationOutcome:
    """Execute CAS version-checked update in SQLite WAL and reject stale submissions."""
    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        conn.execute("BEGIN IMMEDIATE;")
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        if req.target_kind == "TECH_RULE":
            existing = conn.execute(
                "SELECT row_version, status, effective_from, effective_to FROM tech_rules WHERE rule_id = ?",
                (req.rule_id,),
            ).fetchone()
            if existing is None:
                conn.execute("ROLLBACK;")
                rules, acls, seq = load_rules_and_acls(conn)
                return MutationOutcome(
                    accepted=False,
                    reason_code="ERR_RULE_NOT_FOUND",
                    rule_id=req.rule_id,
                    current_version=0,
                    snapshot=build_epoch_snapshot(rules, acls, seq),
                    detail=f"Tech rule {req.rule_id} does not exist.",
                )

            cur_ver = int(existing["row_version"])
            new_status = req.new_status or existing["status"]
            new_eff_to = req.new_effective_to if req.new_effective_to is not None else existing["effective_to"]

            # Pre-commit half-open interval sanity check
            if new_eff_to is not None and new_eff_to <= existing["effective_from"]:
                conn.execute("ROLLBACK;")
                rules, acls, seq = load_rules_and_acls(conn)
                return MutationOutcome(
                    accepted=False,
                    reason_code="ERR_INVALID_HALF_OPEN_WINDOW",
                    rule_id=req.rule_id,
                    current_version=cur_ver,
                    snapshot=build_epoch_snapshot(rules, acls, seq),
                    detail=f"effective_to ({new_eff_to}) must be strictly greater than effective_from.",
                )

            cur = conn.execute(
                """
                UPDATE tech_rules
                SET status = ?, effective_to = ?, row_version = row_version + 1
                WHERE rule_id = ? AND row_version = ?
                """,
                (new_status, new_eff_to, req.rule_id, req.expected_version),
            )
            if cur.rowcount == 0:
                conn.execute("ROLLBACK;")
                rules, acls, seq = load_rules_and_acls(conn)
                return MutationOutcome(
                    accepted=False,
                    reason_code="ERR_STALE_VERSION",
                    rule_id=req.rule_id,
                    current_version=cur_ver,
                    snapshot=build_epoch_snapshot(rules, acls, seq),
                    detail=f"Expected version {req.expected_version}, but current WAL version is {cur_ver}.",
                )
            targets = ("techrule_ttl_filter", "signal_hybrid_ranker")

        elif req.target_kind == "ACL_RULE":
            existing = conn.execute(
                "SELECT row_version, effect, priority, max_clearance FROM acl_policies WHERE rule_id = ?",
                (req.rule_id,),
            ).fetchone()
            if existing is None:
                conn.execute("ROLLBACK;")
                rules, acls, seq = load_rules_and_acls(conn)
                return MutationOutcome(
                    accepted=False,
                    reason_code="ERR_ACL_NOT_FOUND",
                    rule_id=req.rule_id,
                    current_version=0,
                    snapshot=build_epoch_snapshot(rules, acls, seq),
                    detail=f"ACL rule {req.rule_id} does not exist.",
                )
            cur_ver = int(existing["row_version"])
            new_effect = req.new_effect or existing["effect"]
            new_prio = req.new_priority if req.new_priority is not None else int(existing["priority"])
            new_clr = req.new_max_clearance or existing["max_clearance"]

            cur = conn.execute(
                """
                UPDATE acl_policies
                SET effect = ?, priority = ?, max_clearance = ?, row_version = row_version + 1
                WHERE rule_id = ? AND row_version = ?
                """,
                (new_effect, new_prio, new_clr, req.rule_id, req.expected_version),
            )
            if cur.rowcount == 0:
                conn.execute("ROLLBACK;")
                rules, acls, seq = load_rules_and_acls(conn)
                return MutationOutcome(
                    accepted=False,
                    reason_code="ERR_STALE_VERSION",
                    rule_id=req.rule_id,
                    current_version=cur_ver,
                    snapshot=build_epoch_snapshot(rules, acls, seq),
                    detail=f"Expected version {req.expected_version}, but current WAL version is {cur_ver}.",
                )
            targets = ("depot_acl_pruner", "signal_hybrid_ranker")
        else:
            conn.execute("ROLLBACK;")
            rules, acls, seq = load_rules_and_acls(conn)
            return MutationOutcome(
                accepted=False,
                reason_code="ERR_UNKNOWN_TARGET_KIND",
                rule_id=req.rule_id,
                current_version=0,
                snapshot=build_epoch_snapshot(rules, acls, seq),
                detail=f"Unsupported target_kind={req.target_kind}",
            )

        conn.execute("UPDATE epoch_meta SET epoch_seq = epoch_seq + 1, updated_at = ? WHERE id = 1", (now,))
        conn.execute("COMMIT;")

        rules, acls, seq = load_rules_and_acls(conn)
        snapshot = build_epoch_snapshot(rules, acls, seq)
        new_ver = req.expected_version + 1
        prop = PropagationEvent(
            event_id=f"PROP-{uuid.uuid4().hex[:12]}",
            target_kind=req.target_kind,
            rule_id=req.rule_id,
            old_version=req.expected_version,
            new_version=new_ver,
            new_policy_epoch_hash=snapshot.policy_epoch_hash,
            new_revision_epoch_hash=snapshot.revision_epoch_hash,
            invalidate_targets=targets,
            reason=req.reason or f"{req.target_kind} updated",
        )
        return MutationOutcome(
            accepted=True,
            reason_code="OK_MUTATION_COMMITTED",
            rule_id=req.rule_id,
            current_version=new_ver,
            snapshot=snapshot,
            propagation=prop,
            detail="Committed in SQLite WAL with optimistic CAS increment.",
            invalidated_modules=targets,
        )
    finally:
        conn.close()
