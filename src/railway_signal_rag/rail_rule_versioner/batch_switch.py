"""Batch version switching: coherence adjudication, idempotent WAL publication,
pinned-snapshot basis readback, and point-in-time revision history.

The business rule implemented here is the heart of the batch换版 requirement:

* A batch introduces approved new revisions whose windows may overlap the old
  ones and whose companion clauses may not yet be due.
* Clauses linked by same-batch cross-references form an atomic switch group.
  The system adjudicates the batch at an explicit UTC instant and activates a
  cross-reference group only when **every** member's half-open window is open;
  a due member whose companion is still future is held together with the whole
  group, so a troubleshooting basis sheet can never splice the new procedure of
  one clause with the old procedure of its companion.
* Independent (singleton) clauses are adjudicated on their own windows.
* Publication is keyed by ``batch_id``: a timeout retry with the same batch
  returns the stored outcome and applies the catalog effect exactly once, even
  under concurrent submissions.
* Every proposed revision is appended to ``tech_rule_revisions`` so old
  regulation text remains retrievable for historical intervals.
* Readback resolves the effective set from one pinned SQLite snapshot and the
  same half-open / overlap semantics as ``techrule_ttl_filter``, layered with
  the batch coherence verdict.
"""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from ..core.signal_db import open_wal_sqlite, stable_sha256
from .contracts import (
    BATCH_DECISION_ACTIVATE,
    BATCH_DECISION_HOLD,
    BATCH_DECISION_REJECT,
    BATCH_STATUS_PUBLISHED,
    BATCH_STATUS_REPLAYED,
    BATCH_STATUS_REJECTED,
    GROUP_STATUS_HELD,
    GROUP_STATUS_INVALID,
    GROUP_STATUS_PENDING_TIME,
    GROUP_STATUS_READY,
    REASON_BATCH_COMPANION_PENDING,
    REASON_BATCH_COHERENT_ACTIVE,
    REASON_BATCH_ID_CONFLICT,
    REASON_BATCH_INDEPENDENT_ACTIVE,
    REASON_BATCH_INVALID,
    REASON_BATCH_ITEM_EXPIRED,
    REASON_BATCH_ITEM_NOT_YET,
    REASON_BATCH_MALFORMED,
    REASON_BATCH_PUBLISHED,
    REASON_BATCH_IDEMPOTENT_REPLAY,
    REASON_BATCH_GROUP_RELEASED,
    REASON_BATCH_NO_DUE_GROUPS,
    TIME_STATE_EXPIRED,
    TIME_STATE_MALFORMED,
    TIME_STATE_NOT_YET,
    TIME_STATE_READY,
    BatchAdjudication,
    BatchClauseItem,
    BatchCoherenceGroup,
    BatchEffectiveClause,
    BatchGroupRelease,
    BatchItemDecision,
    BatchPublishOutcome,
    BatchReadbackResult,
    BatchReleaseResult,
    PolicyEpochSnapshot,
    PropagationEvent,
    RuleRevisionHistoryEntry,
    VersionSwitchBatch,
    VersionedRuleState,
)
from .rule_wal import (
    backfill_revision_history,
    build_epoch_snapshot,
    init_versioner_schema,
    load_rules_and_acls,
)

# ---------------------------------------------------------------------------
# Time helpers (local copy keeps rail_rule_versioner depending only on core)
# ---------------------------------------------------------------------------


def parse_utc_timestamp(ts_str: str) -> datetime:
    """Parse an ISO-8601 timestamp (Z or explicit offset) into aware UTC."""
    normalized = str(ts_str).strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_utc_timestamp(dt: datetime) -> str:
    """Format an aware datetime as the canonical UTC Z string."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_now_iso() -> str:
    return format_utc_timestamp(datetime.now(timezone.utc))


def canonical_as_of(as_of_utc: str | None) -> str:
    return format_utc_timestamp(parse_utc_timestamp(as_of_utc)) if as_of_utc else utc_now_iso()


# ---------------------------------------------------------------------------
# Payload normalization / serialization
# ---------------------------------------------------------------------------


def coerce_batch(batch: VersionSwitchBatch | Mapping[str, Any] | None) -> VersionSwitchBatch:
    """Accept a dataclass batch or a JSON-ish mapping and normalize it."""
    if batch is None:
        raise ValueError("A version-switch batch is required.")
    if isinstance(batch, VersionSwitchBatch):
        return batch
    return VersionSwitchBatch.from_payload(batch)


def item_to_dict(item: BatchClauseItem) -> dict[str, Any]:
    return asdict(item)


def batch_to_dict(batch: VersionSwitchBatch) -> dict[str, Any]:
    return {
        "batch_id": batch.batch_id,
        "as_of_utc": batch.as_of_utc,
        "actor_id": batch.actor_id,
        "reason": batch.reason,
        "items": [item_to_dict(item) for item in batch.items],
    }


def batch_from_dict(payload: Mapping[str, Any]) -> VersionSwitchBatch:
    return VersionSwitchBatch.from_payload(dict(payload))


def _snapshot_from_dict(data: Mapping[str, Any]) -> PolicyEpochSnapshot:
    return PolicyEpochSnapshot(
        epoch_seq=int(data["epoch_seq"]),
        policy_epoch_hash=str(data["policy_epoch_hash"]),
        revision_epoch_hash=str(data["revision_epoch_hash"]),
        combined_epoch_hash=str(data["combined_epoch_hash"]),
    )


def _propagation_from_dict(data: Mapping[str, Any] | None) -> PropagationEvent | None:
    if not data:
        return None
    return PropagationEvent(
        event_id=str(data["event_id"]),
        target_kind=str(data["target_kind"]),
        rule_id=str(data["rule_id"]),
        old_version=int(data["old_version"]),
        new_version=int(data["new_version"]),
        new_policy_epoch_hash=str(data["new_policy_epoch_hash"]),
        new_revision_epoch_hash=str(data["new_revision_epoch_hash"]),
        invalidate_targets=tuple(data.get("invalidate_targets", ())),
        reason=str(data.get("reason", "")),
    )


def _decision_from_dict(data: Mapping[str, Any]) -> BatchItemDecision:
    return BatchItemDecision(
        item_id=str(data["item_id"]),
        rule_id=str(data["rule_id"]),
        group_id=str(data["group_id"]),
        decision=str(data["decision"]),
        time_state=str(data["time_state"]),
        reason_code=str(data["reason_code"]),
        effective_from=str(data["effective_from"]),
        effective_to=data.get("effective_to"),
        companion_rule_ids=tuple(data.get("companion_rule_ids", ())),
        detail=str(data.get("detail", "")),
    )


def _group_from_dict(data: Mapping[str, Any]) -> BatchCoherenceGroup:
    return BatchCoherenceGroup(
        group_id=str(data["group_id"]),
        member_item_ids=tuple(data["member_item_ids"]),
        member_rule_ids=tuple(data["member_rule_ids"]),
        cross_ref_edges=tuple((a, b) for a, b in data.get("cross_ref_edges", ())),
        status=str(data["status"]),
        ready_rule_ids=tuple(data.get("ready_rule_ids", ())),
        pending_rule_ids=tuple(data.get("pending_rule_ids", ())),
        reason_code=str(data.get("reason_code", "")),
    )


def adjudication_from_dict(data: Mapping[str, Any]) -> BatchAdjudication:
    return BatchAdjudication(
        batch_id=str(data["batch_id"]),
        as_of_utc=str(data["as_of_utc"]),
        adjudication_hash=str(data["adjudication_hash"]),
        groups=tuple(_group_from_dict(g) for g in data.get("groups", ())),
        decisions=tuple(_decision_from_dict(d) for d in data.get("decisions", ())),
        activated_item_ids=tuple(data.get("activated_item_ids", ())),
        activated_rule_ids=tuple(data.get("activated_rule_ids", ())),
        held_item_ids=tuple(data.get("held_item_ids", ())),
        held_rule_ids=tuple(data.get("held_rule_ids", ())),
        rejected_item_ids=tuple(data.get("rejected_item_ids", ())),
        all_activated=bool(data.get("all_activated", False)),
    )


def outcome_from_dict(data: Mapping[str, Any]) -> BatchPublishOutcome:
    adj_data = data.get("adjudication")
    return BatchPublishOutcome(
        accepted=bool(data["accepted"]),
        reason_code=str(data["reason_code"]),
        batch_id=str(data["batch_id"]),
        status=str(data["status"]),
        as_of_utc=str(data["as_of_utc"]),
        snapshot=_snapshot_from_dict(data["snapshot"]),
        adjudication=adjudication_from_dict(adj_data) if adj_data else None,
        propagation=_propagation_from_dict(data.get("propagation")),
        idempotent_replay=bool(data.get("idempotent_replay", False)),
        applied_item_count=int(data.get("applied_item_count", 0)),
        activated_rule_ids=tuple(data.get("activated_rule_ids", ())),
        held_rule_ids=tuple(data.get("held_rule_ids", ())),
        invalidated_modules=tuple(data.get("invalidated_modules", ())),
        detail=str(data.get("detail", "")),
    )


def outcome_to_dict(outcome: BatchPublishOutcome) -> dict[str, Any]:
    return json.loads(json.dumps(asdict(outcome), ensure_ascii=False))


# ---------------------------------------------------------------------------
# Coherence graph and adjudication (pure, deterministic)
# ---------------------------------------------------------------------------

_ID_BOUNDARY = r"(?<![A-Za-z0-9_-])"
_ID_BOUNDARY_END = r"(?![A-Za-z0-9_-])"


def _mentions_identifier(text: str, identifier: str) -> bool:
    if not identifier:
        return False
    pattern = _ID_BOUNDARY + re.escape(identifier) + _ID_BOUNDARY_END
    return re.search(pattern, text or "") is not None


def build_coherence_groups(
    items: Sequence[BatchClauseItem],
) -> tuple[list[list[int]], list[tuple[int, int]]]:
    """Build undirected connected components over same-batch cross references.

    Edges come from explicit ``cross_refs`` (resolved against sibling
    ``rule_id``/``item_id``) plus identifier mentions inside the authoritative
    ``raw_text``. References to clauses outside the batch are external
    dependencies satisfied by the ordinary catalog and do not create a group.
    """
    by_rule_id: dict[str, int] = {}
    by_item_id: dict[str, int] = {}
    for idx, item in enumerate(items):
        if item.rule_id:
            by_rule_id.setdefault(item.rule_id, idx)
        if item.item_id:
            by_item_id.setdefault(item.item_id, idx)

    parent = list(range(len(items)))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)

    edges: set[tuple[int, int]] = set()

    def add_edge(a: int, b: int) -> None:
        if a == b:
            return
        lo, hi = sorted((a, b))
        edges.add((lo, hi))
        union(lo, hi)

    for idx, item in enumerate(items):
        ref_indices: set[int] = set()
        for ref in item.cross_refs:
            token = ref.strip()
            if not token:
                continue
            if token in by_rule_id:
                ref_indices.add(by_rule_id[token])
            elif token in by_item_id:
                ref_indices.add(by_item_id[token])
        # Text-embedded mutual references (e.g. "执行同批 TG-...-NEW-B 规定").
        for jdx, sibling in enumerate(items):
            if jdx == idx:
                continue
            if sibling.rule_id and _mentions_identifier(item.raw_text, sibling.rule_id):
                ref_indices.add(jdx)
            if sibling.item_id and _mentions_identifier(item.raw_text, sibling.item_id):
                ref_indices.add(jdx)
        for jdx in ref_indices:
            add_edge(idx, jdx)

    components_map: dict[int, list[int]] = {}
    for idx in range(len(items)):
        components_map.setdefault(find(idx), []).append(idx)
    components = [sorted(members) for members in components_map.values()]
    # Deterministic group ordering by the smallest rule id in the component.
    components.sort(key=lambda members: min(items[m].rule_id or items[m].item_id or f"#{m}" for m in members))
    return components, sorted(edges)


def time_state_of(item: BatchClauseItem, as_of_dt: datetime) -> str:
    """Classify an item's half-open window at the adjudication instant."""
    try:
        start_dt = parse_utc_timestamp(item.effective_from)
        end_dt = parse_utc_timestamp(item.effective_to) if item.effective_to else None
    except (ValueError, TypeError):
        return TIME_STATE_MALFORMED
    if end_dt is not None and end_dt <= start_dt:
        return TIME_STATE_MALFORMED
    if as_of_dt < start_dt:
        return TIME_STATE_NOT_YET
    if end_dt is not None and as_of_dt >= end_dt:
        return TIME_STATE_EXPIRED
    return TIME_STATE_READY


def validate_batch(batch: VersionSwitchBatch) -> list[str]:
    """Return human-readable validation errors (empty means publishable)."""
    errors: list[str] = []
    if not batch.batch_id.strip():
        errors.append("batch_id is required as the idempotency key.")
    if not batch.items:
        errors.append("batch must contain at least one clause item.")
    seen_rule_ids: set[str] = set()
    seen_item_ids: set[str] = set()
    for idx, item in enumerate(batch.items):
        label = item.rule_id or item.item_id or f"item#{idx + 1}"
        if not item.rule_id:
            errors.append(f"item {label}: rule_id is required.")
        elif item.rule_id in seen_rule_ids:
            errors.append(f"duplicate rule_id in batch: {item.rule_id}")
        seen_rule_ids.add(item.rule_id)
        iid = item.item_id or item.rule_id
        if iid in seen_item_ids:
            errors.append(f"duplicate item_id in batch: {iid}")
        seen_item_ids.add(iid)
        if not item.effective_from:
            errors.append(f"item {label}: effective_from is required.")
            continue
        try:
            start = parse_utc_timestamp(item.effective_from)
            if item.effective_to:
                end = parse_utc_timestamp(item.effective_to)
                if end <= start:
                    errors.append(f"item {label}: effective_to must be strictly after effective_from.")
        except (ValueError, TypeError) as exc:
            errors.append(f"item {label}: unparseable timestamp ({exc}).")
    return errors


def adjudicate_batch(
    batch: VersionSwitchBatch | Mapping[str, Any],
    as_of_utc: str | None = None,
) -> BatchAdjudication:
    """Deterministically decide which batch clauses may be effective at ``as_of``.

    Coherence groups switch atomically; independent items are gated only by
    their own half-open window. The verdict is pure and can be re-run at any
    historical/future instant.
    """
    batch = coerce_batch(batch)
    as_of_canon = canonical_as_of(as_of_utc or batch.as_of_utc)
    as_of_dt = parse_utc_timestamp(as_of_canon)

    components, edges = build_coherence_groups(batch.items)

    decisions: list[BatchItemDecision] = []
    groups: list[BatchCoherenceGroup] = []

    for group_index, members in enumerate(components, start=1):
        group_id = f"GRP-{group_index:02d}"
        member_items = [batch.items[m] for m in members]
        member_rule_ids = tuple(i.rule_id for i in member_items)
        member_item_ids = tuple(i.item_id or i.rule_id for i in member_items)

        group_edges: list[tuple[str, str]] = []
        for a, b in edges:
            if a in members and b in members:
                ra, rb = batch.items[a].rule_id, batch.items[b].rule_id
                pair = (ra, rb) if (ra, rb) <= (rb, ra) else (rb, ra)
                group_edges.append(pair)
        group_edges = tuple(sorted(set(group_edges)))

        states = {m: time_state_of(batch.items[m], as_of_dt) for m in members}
        ready_members = [m for m in members if states[m] == TIME_STATE_READY]
        pending_members = [m for m in members if states[m] != TIME_STATE_READY]
        ready_rule_ids = tuple(batch.items[m].rule_id for m in ready_members)
        pending_rule_ids = tuple(batch.items[m].rule_id for m in pending_members)

        is_multi = len(members) > 1
        if any(states[m] == TIME_STATE_MALFORMED for m in members):
            group_status = GROUP_STATUS_INVALID
            group_reason = REASON_BATCH_MALFORMED
        elif not pending_members:
            group_status = GROUP_STATUS_READY
            group_reason = REASON_BATCH_COHERENT_ACTIVE if is_multi else REASON_BATCH_INDEPENDENT_ACTIVE
        elif is_multi:
            group_status = GROUP_STATUS_HELD
            # Primary blocker reason: malformed > not-yet > expired.
            if any(states[m] == TIME_STATE_MALFORMED for m in pending_members):
                group_reason = REASON_BATCH_MALFORMED
            elif any(states[m] == TIME_STATE_NOT_YET for m in pending_members):
                group_reason = REASON_BATCH_COMPANION_PENDING
            else:
                group_reason = REASON_BATCH_ITEM_EXPIRED
        else:
            group_status = GROUP_STATUS_PENDING_TIME
            only = pending_members[0]
            group_reason = (
                REASON_BATCH_ITEM_NOT_YET
                if states[only] == TIME_STATE_NOT_YET
                else REASON_BATCH_ITEM_EXPIRED
            )

        groups.append(
            BatchCoherenceGroup(
                group_id=group_id,
                member_item_ids=member_item_ids,
                member_rule_ids=member_rule_ids,
                cross_ref_edges=group_edges,
                status=group_status,
                ready_rule_ids=ready_rule_ids,
                pending_rule_ids=pending_rule_ids,
                reason_code=group_reason,
            )
        )

        for m in members:
            item = batch.items[m]
            state = states[m]
            companions = tuple(
                batch.items[p].rule_id for p in pending_members if p != m
            )
            if group_status == GROUP_STATUS_READY:
                decision = BATCH_DECISION_ACTIVATE
                reason = group_reason
                detail = (
                    f"Coherence group {group_id} complete: all {len(members)} member(s) "
                    f"inside their half-open windows at {as_of_canon}."
                )
            elif group_status == GROUP_STATUS_INVALID:
                decision = BATCH_DECISION_REJECT if state == TIME_STATE_MALFORMED else BATCH_DECISION_HOLD
                reason = REASON_BATCH_MALFORMED
                detail = f"Item window is malformed at adjudication time {as_of_canon}."
            elif group_status == GROUP_STATUS_HELD:
                decision = BATCH_DECISION_HOLD
                if state != TIME_STATE_READY:
                    reason = (
                        REASON_BATCH_ITEM_NOT_YET
                        if state == TIME_STATE_NOT_YET
                        else REASON_BATCH_ITEM_EXPIRED
                        if state == TIME_STATE_EXPIRED
                        else REASON_BATCH_MALFORMED
                    )
                    detail = (
                        f"Companion group {group_id} cannot switch atomically; this member's "
                        f" own window state is {state} at {as_of_canon}."
                    )
                else:
                    reason = REASON_BATCH_COMPANION_PENDING
                    detail = (
                        f"This clause is due at {as_of_canon} but its same-batch cross-reference "
                        f"companion(s) {list(companions)} are not yet effective; activating alone "
                        f"would splice two regulation versions."
                    )
            else:  # independent singleton waiting on its own window
                decision = BATCH_DECISION_HOLD
                reason = group_reason
                detail = f"Independent clause window state {state} at {as_of_canon}."

            decisions.append(
                BatchItemDecision(
                    item_id=item.item_id or item.rule_id,
                    rule_id=item.rule_id,
                    group_id=group_id,
                    decision=decision,
                    time_state=state,
                    reason_code=reason,
                    effective_from=item.effective_from,
                    effective_to=item.effective_to,
                    companion_rule_ids=companions,
                    detail=detail,
                )
            )

    decisions.sort(key=lambda d: d.rule_id)
    groups.sort(key=lambda g: g.group_id)
    activated = tuple(d.rule_id for d in decisions if d.decision == BATCH_DECISION_ACTIVATE)
    held = tuple(d.rule_id for d in decisions if d.decision == BATCH_DECISION_HOLD)
    rejected = tuple(d.rule_id for d in decisions if d.decision == BATCH_DECISION_REJECT)

    adjudication_hash = stable_sha256(
        {
            "batch_id": batch.batch_id,
            "as_of_utc": as_of_canon,
            "decisions": [asdict(d) for d in decisions],
            "groups": [asdict(g) for g in groups],
        }
    )

    return BatchAdjudication(
        batch_id=batch.batch_id,
        as_of_utc=as_of_canon,
        adjudication_hash=adjudication_hash,
        groups=tuple(groups),
        decisions=tuple(decisions),
        activated_item_ids=tuple(
            d.item_id for d in decisions if d.decision == BATCH_DECISION_ACTIVATE
        ),
        activated_rule_ids=activated,
        held_item_ids=tuple(d.item_id for d in decisions if d.decision == BATCH_DECISION_HOLD),
        held_rule_ids=held,
        rejected_item_ids=tuple(
            d.item_id for d in decisions if d.decision == BATCH_DECISION_REJECT
        ),
        all_activated=not held and not rejected,
    )


# ---------------------------------------------------------------------------
# Persistent idempotent publication
# ---------------------------------------------------------------------------

_BATCH_INVALID_OUTCOME_MODULES = ("techrule_ttl_filter", "signal_hybrid_ranker")


def _rejected_outcome(
    db_path: Path,
    batch_id: str,
    as_of_canon: str,
    reason_code: str,
    detail: str,
) -> BatchPublishOutcome:
    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        rules, acls, seq = load_rules_and_acls(conn)
        snapshot = build_epoch_snapshot(rules, acls, seq)
    finally:
        conn.close()
    return BatchPublishOutcome(
        accepted=False,
        reason_code=reason_code,
        batch_id=batch_id,
        status=BATCH_STATUS_REJECTED,
        as_of_utc=as_of_canon,
        snapshot=snapshot,
        detail=detail,
    )


def publish_version_batch(
    db_path: str | Path,
    batch: VersionSwitchBatch | Mapping[str, Any],
) -> BatchPublishOutcome:
    """Validate, adjudicate, and atomically publish a batch with batch_id idempotency.

    The whole catalog effect (materialized upserts, append-only history, batch
    ledger rows, single epoch bump) commits in one ``BEGIN IMMEDIATE``
    transaction. A retry carrying the same ``batch_id`` returns the stored
    outcome (marked ``idempotent_replay``) without touching the catalog again.
    """
    batch = coerce_batch(batch)
    as_of_canon = canonical_as_of(batch.as_of_utc)
    errors = validate_batch(batch)
    if errors:
        return _rejected_outcome(
            db_path,
            batch.batch_id or "<missing-batch-id>",
            as_of_canon,
            REASON_BATCH_INVALID,
            "; ".join(errors),
        )

    request_hash = stable_sha256(batch_to_dict(batch))
    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        backfill_revision_history(conn)
        conn.execute("BEGIN IMMEDIATE;")

        existing = conn.execute(
            "SELECT request_hash, outcome_json, replay_count FROM rule_switch_batches "
            "WHERE batch_id = ?",
            (batch.batch_id,),
        ).fetchone()
        if existing is not None:
            if existing["request_hash"] != request_hash:
                conn.execute("ROLLBACK;")
                outcome = _rejected_outcome(
                    db_path,
                    batch.batch_id,
                    as_of_canon,
                    REASON_BATCH_ID_CONFLICT,
                    "batch_id already published with a different payload; reuse the original "
                    "batch_id for retries or submit a new batch_id.",
                )
                return replace(outcome, status=BATCH_STATUS_REJECTED)
            # Idempotent retry after timeout / client retry: apply nothing again.
            conn.execute(
                "UPDATE rule_switch_batches SET replay_count = replay_count + 1 WHERE batch_id = ?",
                (batch.batch_id,),
            )
            conn.execute("COMMIT;")
            stored = outcome_from_dict(json.loads(existing["outcome_json"]))
            return replace(
                stored,
                idempotent_replay=True,
                status=BATCH_STATUS_REPLAYED,
                reason_code=REASON_BATCH_IDEMPOTENT_REPLAY,
                detail=(
                    f"Batch {batch.batch_id} already committed (replay_count="
                    f"{int(existing['replay_count']) + 1}); catalog effect applied exactly once."
                ),
            )

        adjudication = adjudicate_batch(batch, as_of_canon)
        decision_by_rule = {d.rule_id: d for d in adjudication.decisions}
        now = utc_now_iso()

        meta = conn.execute("SELECT epoch_seq FROM epoch_meta WHERE id = 1").fetchone()
        seq_before = int(meta["epoch_seq"]) if meta is not None else 1

        for item in batch.items:
            decision = decision_by_rule[item.rule_id]
            materialized_status = (
                "ACTIVE" if decision.decision == BATCH_DECISION_ACTIVATE else "SCHEDULED"
            )
            refs_json = json.dumps(list(item.cross_refs), ensure_ascii=False)

            conn.execute(
                """
                INSERT INTO tech_rules (
                    rule_id, clause_family_id, revision_number, status, effective_from,
                    effective_to, bureau, depot, line_code, clearance_level, title,
                    subsystem, raw_text, logged_rank, logged_clicks, logged_impressions,
                    row_version, batch_id, cross_refs_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                ON CONFLICT(rule_id) DO UPDATE SET
                    clause_family_id = excluded.clause_family_id,
                    revision_number = excluded.revision_number,
                    status = excluded.status,
                    effective_from = excluded.effective_from,
                    effective_to = excluded.effective_to,
                    bureau = excluded.bureau,
                    depot = excluded.depot,
                    line_code = excluded.line_code,
                    clearance_level = excluded.clearance_level,
                    title = excluded.title,
                    subsystem = excluded.subsystem,
                    raw_text = excluded.raw_text,
                    logged_rank = excluded.logged_rank,
                    logged_clicks = excluded.logged_clicks,
                    logged_impressions = excluded.logged_impressions,
                    row_version = tech_rules.row_version + 1,
                    batch_id = excluded.batch_id,
                    cross_refs_json = excluded.cross_refs_json
                """,
                (
                    item.rule_id, item.clause_family_id, item.revision_number,
                    materialized_status, item.effective_from, item.effective_to,
                    item.bureau, item.depot, item.line_code, item.clearance_level,
                    item.title, item.subsystem, item.raw_text,
                    item.logged_rank, item.logged_clicks, item.logged_impressions,
                    batch.batch_id, refs_json,
                ),
            )

            revision_uid = f"{item.rule_id}#r{item.revision_number}#{batch.batch_id}"
            conn.execute(
                """
                INSERT INTO tech_rule_revisions (
                    revision_uid, rule_id, clause_family_id, revision_number, status,
                    effective_from, effective_to, bureau, depot, line_code, clearance_level,
                    title, subsystem, raw_text, logged_rank, logged_clicks, logged_impressions,
                    row_version, batch_id, cross_refs_json, recorded_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
                """,
                (
                    revision_uid, item.rule_id, item.clause_family_id, item.revision_number,
                    item.status or "ACTIVE", item.effective_from, item.effective_to,
                    item.bureau, item.depot, item.line_code, item.clearance_level,
                    item.title, item.subsystem, item.raw_text,
                    item.logged_rank, item.logged_clicks, item.logged_impressions,
                    batch.batch_id, refs_json, now,
                ),
            )

            conn.execute(
                """
                INSERT INTO rule_switch_batch_items (
                    batch_id, item_id, rule_id, clause_family_id, revision_number, group_id,
                    decision, time_state, reason_code, effective_from, effective_to,
                    cross_refs_json, supersedes_rule_id, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch.batch_id, item.item_id or item.rule_id, item.rule_id,
                    item.clause_family_id, item.revision_number, decision.group_id,
                    decision.decision, decision.time_state, decision.reason_code,
                    item.effective_from, item.effective_to, refs_json,
                    item.supersedes_rule_id,
                    json.dumps(item_to_dict(item), ensure_ascii=False),
                ),
            )

        conn.execute(
            "UPDATE epoch_meta SET epoch_seq = epoch_seq + 1, updated_at = ? WHERE id = 1",
            (now,),
        )
        seq_after = seq_before + 1

        rules, acls, seq = load_rules_and_acls(conn)
        snapshot = build_epoch_snapshot(rules, acls, seq)
        propagation = PropagationEvent(
            event_id=f"PROP-{uuid.uuid4().hex[:12]}",
            target_kind="RULE_BATCH_SWITCH",
            rule_id=batch.batch_id,
            old_version=seq_before,
            new_version=seq_after,
            new_policy_epoch_hash=snapshot.policy_epoch_hash,
            new_revision_epoch_hash=snapshot.revision_epoch_hash,
            invalidate_targets=_BATCH_INVALID_OUTCOME_MODULES,
            reason=batch.reason or "Batch version switch committed",
        )
        outcome = BatchPublishOutcome(
            accepted=True,
            reason_code=REASON_BATCH_PUBLISHED,
            batch_id=batch.batch_id,
            status=BATCH_STATUS_PUBLISHED,
            as_of_utc=adjudication.as_of_utc,
            snapshot=snapshot,
            adjudication=adjudication,
            propagation=propagation,
            idempotent_replay=False,
            applied_item_count=len(batch.items),
            activated_rule_ids=adjudication.activated_rule_ids,
            held_rule_ids=adjudication.held_rule_ids,
            invalidated_modules=_BATCH_INVALID_OUTCOME_MODULES,
            detail=(
                f"Batch {batch.batch_id} committed atomically: "
                f"{len(adjudication.activated_rule_ids)} clause(s) activated, "
                f"{len(adjudication.held_rule_ids)} held by coherence/Window adjudication."
            ),
        )

        conn.execute(
            """
            INSERT INTO rule_switch_batches (
                batch_id, request_hash, status, as_of_utc, actor_id, reason,
                request_json, adjudication_json, outcome_json,
                activated_rule_ids_json, held_rule_ids_json,
                epoch_seq_before, epoch_seq_after, published_at_utc, replay_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
            """,
            (
                batch.batch_id, request_hash, BATCH_STATUS_PUBLISHED, adjudication.as_of_utc,
                batch.actor_id, batch.reason,
                json.dumps(batch_to_dict(batch), ensure_ascii=False),
                json.dumps(asdict(adjudication), ensure_ascii=False),
                json.dumps(outcome_to_dict(outcome), ensure_ascii=False),
                json.dumps(list(adjudication.activated_rule_ids), ensure_ascii=False),
                json.dumps(list(adjudication.held_rule_ids), ensure_ascii=False),
                seq_before, seq_after, now,
            ),
        )
        conn.execute("COMMIT;")
        return outcome
    finally:
        conn.close()


def load_stored_batch(db_path: str | Path, batch_id: str) -> BatchPublishOutcome | None:
    """Return the stored publish outcome for a batch id, or None if unknown."""
    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        row = conn.execute(
            "SELECT outcome_json FROM rule_switch_batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if row is None:
            return None
        return outcome_from_dict(json.loads(row["outcome_json"]))
    finally:
        conn.close()


def list_batch_records(db_path: str | Path) -> tuple[dict[str, Any], ...]:
    """List persisted batch ledger headers in publication order."""
    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        rows = conn.execute(
            "SELECT batch_id, status, as_of_utc, actor_id, reason, "
            "activated_rule_ids_json, held_rule_ids_json, epoch_seq_before, "
            "epoch_seq_after, published_at_utc, replay_count "
            "FROM rule_switch_batches ORDER BY published_at_utc ASC, batch_id ASC"
        ).fetchall()
        return tuple(
            {
                "batch_id": r["batch_id"],
                "status": r["status"],
                "as_of_utc": r["as_of_utc"],
                "actor_id": r["actor_id"],
                "reason": r["reason"],
                "activated_rule_ids": tuple(json.loads(r["activated_rule_ids_json"])),
                "held_rule_ids": tuple(json.loads(r["held_rule_ids_json"])),
                "epoch_seq_before": int(r["epoch_seq_before"]),
                "epoch_seq_after": int(r["epoch_seq_after"]),
                "published_at_utc": r["published_at_utc"],
                "replay_count": int(r["replay_count"]),
            }
            for r in rows
        )
    finally:
        conn.close()


def register_rules(db_path: str | Path, rules: Sequence[VersionedRuleState]) -> int:
    """Insert additional materialized rules (e.g. narrative legacy clauses) if absent."""
    conn = open_wal_sqlite(db_path)
    inserted = 0
    try:
        init_versioner_schema(conn)
        conn.execute("BEGIN IMMEDIATE;")
        try:
            for r in rules:
                exists = conn.execute(
                    "SELECT 1 FROM tech_rules WHERE rule_id = ?", (r.rule_id,)
                ).fetchone()
                if exists is not None:
                    continue
                conn.execute(
                    """
                    INSERT INTO tech_rules (
                        rule_id, clause_family_id, revision_number, status, effective_from,
                        effective_to, bureau, depot, line_code, clearance_level, title,
                        subsystem, raw_text, logged_rank, logged_clicks, logged_impressions,
                        row_version, batch_id, cross_refs_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        r.rule_id, r.clause_family_id, r.revision_number, r.status,
                        r.effective_from, r.effective_to, r.bureau, r.depot, r.line_code,
                        r.clearance_level, r.title, r.subsystem, r.raw_text,
                        r.logged_rank, r.logged_clicks, r.logged_impressions, r.row_version,
                        r.batch_id, json.dumps(list(r.cross_refs), ensure_ascii=False),
                    ),
                )
                inserted += 1
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        backfill_revision_history(conn)
        return inserted
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Effective-clause readback from the pinned basis-sheet authority chain
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _WindowRecord:
    rule_id: str
    clause_family_id: str
    revision_number: int
    status: str
    effective_from: str
    effective_to: str | None


def _evaluate_windows(
    records: Sequence[_WindowRecord], as_of_dt: datetime
) -> tuple[dict[str, tuple[bool, str]], list[dict[str, str]]]:
    """Half-open evaluation + same-family overlap quarantine (mirrors TTL filter)."""
    verdicts: dict[str, tuple[bool, str]] = {}
    by_family: dict[str, list[_WindowRecord]] = {}
    for rec in records:
        try:
            start = parse_utc_timestamp(rec.effective_from)
            end = parse_utc_timestamp(rec.effective_to) if rec.effective_to else None
        except (ValueError, TypeError):
            verdicts[rec.rule_id] = (False, REASON_BATCH_MALFORMED)
            continue
        if end is not None and end <= start:
            verdicts[rec.rule_id] = (False, REASON_BATCH_MALFORMED)
            continue
        if rec.status != "ACTIVE":
            verdicts[rec.rule_id] = (False, f"TTL_INACTIVE_{rec.status}")
            continue
        if as_of_dt < start:
            verdicts[rec.rule_id] = (False, REASON_BATCH_ITEM_NOT_YET)
            continue
        if end is not None and as_of_dt >= end:
            verdicts[rec.rule_id] = (False, "TTL_EXPIRED_HALF_OPEN")
            continue
        by_family.setdefault(rec.clause_family_id, []).append(rec)
        verdicts[rec.rule_id] = (True, "TTL_ACTIVE_VALID")

    conflicts: list[dict[str, str]] = []
    losers: set[str] = set()
    for family, fam_records in by_family.items():
        fam_records.sort(
            key=lambda r: (parse_utc_timestamp(r.effective_from), -r.revision_number, r.rule_id)
        )
        for i in range(len(fam_records)):
            a = fam_records[i]
            sa = parse_utc_timestamp(a.effective_from)
            ea = parse_utc_timestamp(a.effective_to) if a.effective_to else None
            for j in range(i + 1, len(fam_records)):
                b = fam_records[j]
                sb = parse_utc_timestamp(b.effective_from)
                eb = parse_utc_timestamp(b.effective_to) if b.effective_to else None
                overlap_start = max(sa, sb)
                if ea is None and eb is None:
                    has_overlap, overlap_end = True, None
                elif ea is None:
                    has_overlap, overlap_end = overlap_start < eb, eb
                elif eb is None:
                    has_overlap, overlap_end = overlap_start < ea, ea
                else:
                    min_end = min(ea, eb)
                    has_overlap, overlap_end = overlap_start < min_end, min_end
                if not has_overlap:
                    continue
                ranked = sorted(
                    [a, b],
                    key=lambda r: (
                        -r.revision_number,
                        -parse_utc_timestamp(r.effective_from).timestamp(),
                        r.rule_id,
                    ),
                )
                winner, loser = ranked[0], ranked[1]
                losers.add(loser.rule_id)
                conflicts.append(
                    {
                        "clause_family_id": family,
                        "rule_id_a": a.rule_id,
                        "rule_id_b": b.rule_id,
                        "resolution_winner_id": winner.rule_id,
                        "overlap_start_utc": format_utc_timestamp(overlap_start),
                        "overlap_end_utc": format_utc_timestamp(overlap_end) if overlap_end else None,
                        "reason_code": "ERR_REVISION_OVERLAP",
                    }
                )
    for rid in losers:
        verdicts[rid] = (False, "TTL_QUARANTINED_OVERLAP_SUPERSEDED")
    return verdicts, conflicts


def _history_row_to_entry(r: Any) -> RuleRevisionHistoryEntry:
    return RuleRevisionHistoryEntry(
        revision_uid=r["revision_uid"],
        rule_id=r["rule_id"],
        clause_family_id=r["clause_family_id"],
        revision_number=int(r["revision_number"]),
        status=r["status"],
        effective_from=r["effective_from"],
        effective_to=r["effective_to"],
        title=r["title"],
        subsystem=r["subsystem"],
        raw_text=r["raw_text"],
        batch_id=r["batch_id"],
        cross_refs=tuple(json.loads(r["cross_refs_json"] or "[]")),
        row_version=int(r["row_version"]),
        recorded_at_utc=r["recorded_at_utc"],
    )


def readback_batch_effective(
    db_path: str | Path,
    batch_id: str | None = None,
    as_of_utc: str | None = None,
) -> BatchReadbackResult:
    """Read back the actually effective clauses at ``as_of`` from one pinned snapshot.

    The read resolves materialized catalog rows together with the batch
    coherence verdict, applies half-open + overlap semantics, and returns the
    authoritative original text of every clause the basis-sheet chain may use.
    """
    as_of_canon = canonical_as_of(as_of_utc)
    as_of_dt = parse_utc_timestamp(as_of_canon)

    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        backfill_revision_history(conn)
        # Pin a single consistent WAL read snapshot for the whole readback so a
        # concurrent batch commit can never splice two generations in one sheet.
        conn.execute("BEGIN;")
        try:
            rules, _acls, seq = load_rules_and_acls(conn)
            snapshot = build_epoch_snapshot(rules, _acls, seq)
            if batch_id is not None:
                header_rows = conn.execute(
                    "SELECT request_json FROM rule_switch_batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchall()
            else:
                header_rows = conn.execute(
                    "SELECT request_json FROM rule_switch_batches "
                    "ORDER BY published_at_utc, batch_id"
                ).fetchall()
            header_payloads = [json.loads(r["request_json"]) for r in header_rows]
        finally:
            conn.execute("COMMIT;")
    finally:
        conn.close()

    if batch_id is not None and not header_payloads:
        raise KeyError(f"Unknown batch_id: {batch_id}")

    batches = [batch_from_dict(p) for p in header_payloads]
    adjudications = [adjudicate_batch(b, as_of_canon) for b in batches]

    item_index: dict[str, tuple[VersionSwitchBatch, BatchClauseItem, BatchItemDecision]] = {}
    supersedes_map: dict[str, str] = {}
    batch_rule_ids: set[str] = set()
    for batch, adj in zip(batches, adjudications):
        decisions_by_rule = {d.rule_id: d for d in adj.decisions}
        for item in batch.items:
            batch_rule_ids.add(item.rule_id)
            item_index[item.rule_id] = (batch, item, decisions_by_rule[item.rule_id])
            if item.supersedes_rule_id:
                supersedes_map[item.supersedes_rule_id] = item.rule_id

    rules_by_id = {r.rule_id: r for r in rules}
    candidates: list[_WindowRecord] = []
    for rule in rules:
        if rule.rule_id in batch_rule_ids:
            # The batch view (coherence-adjudicated) replaces the materialized row.
            continue
        candidates.append(
            _WindowRecord(
                rule_id=rule.rule_id,
                clause_family_id=rule.clause_family_id,
                revision_number=rule.revision_number,
                status=rule.status,
                effective_from=rule.effective_from,
                effective_to=rule.effective_to,
            )
        )
    for rid, (_batch, item, decision) in item_index.items():
        virtual_status = "ACTIVE" if decision.decision == BATCH_DECISION_ACTIVATE else "SCHEDULED"
        candidates.append(
            _WindowRecord(
                rule_id=rid,
                clause_family_id=item.clause_family_id,
                revision_number=item.revision_number,
                status=virtual_status,
                effective_from=item.effective_from,
                effective_to=item.effective_to,
            )
        )

    verdicts, overlap_conflicts = _evaluate_windows(candidates, as_of_dt)
    effective_ids = tuple(sorted(rid for rid, (ok, _reason) in verdicts.items() if ok))
    effective_set = set(effective_ids)

    effective_clauses: list[BatchEffectiveClause] = []
    for rid in effective_ids:
        if rid in item_index:
            _batch, item, decision = item_index[rid]
            effective_clauses.append(
                BatchEffectiveClause(
                    rule_id=item.rule_id,
                    clause_family_id=item.clause_family_id,
                    revision_number=item.revision_number,
                    status="ACTIVE",
                    effective_from=item.effective_from,
                    effective_to=item.effective_to,
                    title=item.title,
                    subsystem=item.subsystem,
                    bureau=item.bureau,
                    depot=item.depot,
                    line_code=item.line_code,
                    clearance_level=item.clearance_level,
                    raw_text=item.raw_text,
                    generation="BATCH_NEW",
                    batch_id=_batch.batch_id,
                    group_id=decision.group_id,
                    coherence_decision=decision.decision,
                    reason_code=verdicts[rid][1],
                )
            )
        else:
            rule = rules_by_id[rid]
            generation = "LEGACY_COUNTERPART" if rid in supersedes_map else "CATALOG_RULE"
            effective_clauses.append(
                BatchEffectiveClause(
                    rule_id=rule.rule_id,
                    clause_family_id=rule.clause_family_id,
                    revision_number=rule.revision_number,
                    status=rule.status,
                    effective_from=rule.effective_from,
                    effective_to=rule.effective_to,
                    title=rule.title,
                    subsystem=rule.subsystem,
                    bureau=rule.bureau,
                    depot=rule.depot,
                    line_code=rule.line_code,
                    clearance_level=rule.clearance_level,
                    raw_text=rule.raw_text,
                    generation=generation,
                    batch_id=rule.batch_id,
                    group_id=None,
                    coherence_decision=None,
                    reason_code=verdicts[rid][1],
                )
            )

    # Coherence consistency audit: held groups must leak zero new members into
    # the effective set; ready groups must be fully present (atomic switch).
    group_audit: list[dict[str, Any]] = []
    leaks: list[str] = []
    atomic_violations: list[str] = []
    for adj in adjudications:
        for group in adj.groups:
            effective_members = [rid for rid in group.member_rule_ids if rid in effective_set]
            group_audit.append(
                {
                    "batch_id": adj.batch_id,
                    "group_id": group.group_id,
                    "status": group.status,
                    "reason_code": group.reason_code,
                    "member_rule_ids": list(group.member_rule_ids),
                    "ready_rule_ids": list(group.ready_rule_ids),
                    "pending_rule_ids": list(group.pending_rule_ids),
                    "effective_member_rule_ids": effective_members,
                    "cross_ref_edges": [list(pair) for pair in group.cross_ref_edges],
                }
            )
            if group.status in (GROUP_STATUS_HELD, GROUP_STATUS_PENDING_TIME, GROUP_STATUS_INVALID):
                for rid in effective_members:
                    if rid in batch_rule_ids:
                        leaks.append(f"{adj.batch_id}/{group.group_id}:{rid}")
            elif group.status == GROUP_STATUS_READY:
                missing = [rid for rid in group.member_rule_ids if rid not in effective_set]
                if missing:
                    atomic_violations.append(
                        f"{adj.batch_id}/{group.group_id} missing effective members {missing}"
                    )

    consistency = {
        "pinned_snapshot": True,
        "as_of_utc": as_of_canon,
        "batch_count": len(batches),
        "effective_count": len(effective_clauses),
        "coherence_groups": group_audit,
        "held_group_leaks": leaks,
        "atomic_group_violations": atomic_violations,
        "overlap_conflicts": overlap_conflicts,
        "mixed_generation": bool(leaks),
        "consistent": not leaks and not atomic_violations,
    }

    primary = adjudications[0] if batch_id is not None and adjudications else None
    all_groups = tuple(g for adj in adjudications for g in adj.groups)

    return BatchReadbackResult(
        batch_id=batch_id,
        as_of_utc=as_of_canon,
        revision_epoch_hash=snapshot.revision_epoch_hash,
        combined_epoch_hash=snapshot.combined_epoch_hash,
        policy_epoch_hash=snapshot.policy_epoch_hash,
        effective_clauses=tuple(effective_clauses),
        effective_rule_ids=effective_ids,
        adjudication=primary,
        adjudications=tuple(adjudications),
        groups=all_groups,
        consistency=consistency,
    )


def read_rule_revision_history(
    db_path: str | Path,
    rule_id: str | None = None,
    as_of_utc: str | None = None,
) -> tuple[RuleRevisionHistoryEntry, ...]:
    """Return append-only revision ledger entries, optionally point-in-time filtered."""
    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        backfill_revision_history(conn)
        if rule_id is not None:
            rows = conn.execute(
                "SELECT * FROM tech_rule_revisions WHERE rule_id = ? "
                "ORDER BY recorded_at_utc ASC, revision_number ASC, revision_uid ASC",
                (rule_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM tech_rule_revisions "
                "ORDER BY rule_id ASC, recorded_at_utc ASC, revision_number ASC"
            ).fetchall()
        entries = [_history_row_to_entry(r) for r in rows]
    finally:
        conn.close()

    if as_of_utc is None:
        return tuple(entries)
    t = parse_utc_timestamp(as_of_utc)
    point_in_time: list[RuleRevisionHistoryEntry] = []
    for entry in entries:
        start = parse_utc_timestamp(entry.effective_from)
        end = parse_utc_timestamp(entry.effective_to) if entry.effective_to else None
        if t >= start and (end is None or t < end):
            point_in_time.append(entry)
    return tuple(point_in_time)


# ---------------------------------------------------------------------------
# Deferred release of coherence groups whose companions have all come due
# ---------------------------------------------------------------------------


def release_due_batch_groups(
    db_path: str | Path,
    as_of_utc: str | None = None,
    batch_id: str | None = None,
) -> BatchReleaseResult:
    """Atomically flip whole held groups to ACTIVE once every member is due.

    This is the operational time progression for batches published before the
    companion effective date. The readback resolver already adjudicates at any
    instant; this sweep additionally materializes the release into the current
    catalog so the ordinary retrieval pipeline sees the coherent generation.
    """
    as_of_canon = canonical_as_of(as_of_utc)
    conn = open_wal_sqlite(db_path)
    try:
        init_versioner_schema(conn)
        backfill_revision_history(conn)
        conn.execute("BEGIN IMMEDIATE;")
        try:
            meta = conn.execute("SELECT epoch_seq FROM epoch_meta WHERE id = 1").fetchone()
            seq_before = int(meta["epoch_seq"]) if meta is not None else 1
            if batch_id is not None:
                header_rows = conn.execute(
                    "SELECT batch_id, request_json FROM rule_switch_batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchall()
            else:
                header_rows = conn.execute(
                    "SELECT batch_id, request_json FROM rule_switch_batches ORDER BY published_at_utc"
                ).fetchall()

            releases: list[BatchGroupRelease] = []
            released_rule_ids: list[str] = []
            now = utc_now_iso()
            epoch_bumps = 0

            for header in header_rows:
                b_id = header["batch_id"]
                batch = batch_from_dict(json.loads(header["request_json"]))
                adjudication = adjudicate_batch(batch, as_of_canon)
                for group in adjudication.groups:
                    if group.status != GROUP_STATUS_READY:
                        continue
                    # Only release groups still materialized as SCHEDULED.
                    placeholders = ",".join("?" for _ in group.member_rule_ids)
                    scheduled = conn.execute(
                        f"SELECT rule_id FROM tech_rules WHERE rule_id IN ({placeholders}) "
                        f"AND status = 'SCHEDULED'",
                        tuple(group.member_rule_ids),
                    ).fetchall()
                    if not scheduled:
                        continue
                    cur = conn.execute(
                        f"UPDATE tech_rules SET status = 'ACTIVE', row_version = row_version + 1 "
                        f"WHERE rule_id IN ({placeholders}) AND status = 'SCHEDULED'",
                        tuple(group.member_rule_ids),
                    )
                    if cur.rowcount == 0:
                        continue
                    conn.execute(
                        "UPDATE epoch_meta SET epoch_seq = epoch_seq + 1, updated_at = ? WHERE id = 1",
                        (now,),
                    )
                    epoch_bumps += 1
                    released_rule_ids.extend(group.member_rule_ids)
                    releases.append(
                        BatchGroupRelease(
                            batch_id=b_id,
                            group_id=group.group_id,
                            released_rule_ids=group.member_rule_ids,
                            propagation=None,  # attached after snapshot rebuild
                        )
                    )

            if not releases:
                conn.execute("COMMIT;")
                rules, acls, seq = load_rules_and_acls(conn)
                snapshot = build_epoch_snapshot(rules, acls, seq)
                return BatchReleaseResult(
                    changed=False,
                    as_of_utc=as_of_canon,
                    released_groups=(),
                    released_rule_ids=(),
                    snapshot=snapshot,
                    reason_code=REASON_BATCH_NO_DUE_GROUPS,
                )

            rules, acls, seq = load_rules_and_acls(conn)
            snapshot = build_epoch_snapshot(rules, acls, seq)
            events_by_batch: dict[str, PropagationEvent] = {}
            for rel in releases:
                if rel.batch_id in events_by_batch:
                    continue
                events_by_batch[rel.batch_id] = PropagationEvent(
                    event_id=f"PROP-{uuid.uuid4().hex[:12]}",
                    target_kind="RULE_BATCH_GROUP_RELEASE",
                    rule_id=rel.batch_id,
                    old_version=seq_before,
                    new_version=seq,
                    new_policy_epoch_hash=snapshot.policy_epoch_hash,
                    new_revision_epoch_hash=snapshot.revision_epoch_hash,
                    invalidate_targets=_BATCH_INVALID_OUTCOME_MODULES,
                    reason=f"Coherence group(s) of batch {rel.batch_id} all reached effective window",
                )
            finalized = tuple(
                replace(rel, propagation=events_by_batch.get(rel.batch_id)) for rel in releases
            )
            conn.execute("COMMIT;")
            return BatchReleaseResult(
                changed=True,
                as_of_utc=as_of_canon,
                released_groups=finalized,
                released_rule_ids=tuple(dict.fromkeys(released_rule_ids)),
                snapshot=snapshot,
                reason_code=REASON_BATCH_GROUP_RELEASED,
            )
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    finally:
        conn.close()
