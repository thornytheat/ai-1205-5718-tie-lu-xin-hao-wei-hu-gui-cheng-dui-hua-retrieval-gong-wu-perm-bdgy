"""Data contracts for SQLite WAL optimistic version locking and propagation events."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class VersionedRuleState:
    """Persisted state of a railway technical regulation clause in SQLite WAL."""

    rule_id: str
    clause_family_id: str
    revision_number: int
    status: str
    effective_from: str
    effective_to: str | None
    bureau: str
    depot: str
    line_code: str
    clearance_level: str
    title: str
    subsystem: str
    raw_text: str
    logged_rank: int
    logged_clicks: int
    logged_impressions: int
    row_version: int
    batch_id: str | None = None
    cross_refs: tuple[str, ...] = ()


@dataclass(frozen=True)
class VersionedAclState:
    """Persisted state of a depot/line/clearance ACL policy rule."""

    rule_id: str
    effect: str
    priority: int
    bureau: str
    depot: str
    line_code: str
    max_clearance: str
    roles: tuple[str, ...]
    row_version: int


@dataclass(frozen=True)
class RuleMutationRequest:
    """Optimistic-locked mutation request to abolish, supersede, or tighten a rule."""

    target_kind: str  # "TECH_RULE" or "ACL_RULE"
    rule_id: str
    expected_version: int
    new_status: str | None = None
    new_effective_to: str | None = None
    new_effect: str | None = None
    new_priority: int | None = None
    new_max_clearance: str | None = None
    reason: str = ""
    actor_id: str = "SYSTEM_ADMIN"


@dataclass(frozen=True)
class PolicyEpochSnapshot:
    """Unified deterministic policy + revision epoch fingerprint."""

    epoch_seq: int
    policy_epoch_hash: str
    revision_epoch_hash: str
    combined_epoch_hash: str


@dataclass(frozen=True)
class PropagationEvent:
    """Downstream cache invalidation directive emitted after a committed state mutation."""

    event_id: str
    target_kind: str
    rule_id: str
    old_version: int
    new_version: int
    new_policy_epoch_hash: str
    new_revision_epoch_hash: str
    invalidate_targets: tuple[str, ...]
    reason: str


@dataclass(frozen=True)
class MutationOutcome:
    """Result of applying an optimistic-locked rule or ACL mutation."""

    accepted: bool
    reason_code: str
    rule_id: str
    current_version: int
    snapshot: PolicyEpochSnapshot
    propagation: PropagationEvent | None = None
    detail: str = ""
    invalidated_modules: tuple[str, ...] = field(default_factory=tuple)


# ---------------------------------------------------------------------------
# Batch version switch (成批换版) contracts
# ---------------------------------------------------------------------------

BATCH_STATUS_PUBLISHED = "PUBLISHED"
BATCH_STATUS_REPLAYED = "REPLAYED"
BATCH_STATUS_REJECTED = "REJECTED"

BATCH_DECISION_ACTIVATE = "ACTIVATE"
BATCH_DECISION_HOLD = "HOLD"
BATCH_DECISION_REJECT = "REJECT"

GROUP_STATUS_READY = "COHERENT_READY"
GROUP_STATUS_HELD = "HELD_PENDING_COMPANION"
GROUP_STATUS_PENDING_TIME = "PENDING_EFFECTIVE"
GROUP_STATUS_INVALID = "COHERENT_INVALID"

TIME_STATE_READY = "TIME_READY"
TIME_STATE_NOT_YET = "NOT_YET_EFFECTIVE"
TIME_STATE_EXPIRED = "EXPIRED"
TIME_STATE_MALFORMED = "MALFORMED_INTERVAL"

REASON_BATCH_COHERENT_ACTIVE = "OK_BATCH_GROUP_COHERENT"
REASON_BATCH_INDEPENDENT_ACTIVE = "OK_BATCH_INDEPENDENT_ACTIVE"
REASON_BATCH_COMPANION_PENDING = "ERR_BATCH_COMPANION_NOT_EFFECTIVE"
REASON_BATCH_ITEM_NOT_YET = "TTL_NOT_YET_EFFECTIVE"
REASON_BATCH_ITEM_EXPIRED = "TTL_EXPIRED_HALF_OPEN"
REASON_BATCH_MALFORMED = "ERR_MALFORMED_INTERVAL"
REASON_BATCH_ID_CONFLICT = "ERR_BATCH_ID_CONFLICT"
REASON_BATCH_INVALID = "ERR_BATCH_INVALID_ITEM"
REASON_BATCH_PUBLISHED = "OK_BATCH_PUBLISHED"
REASON_BATCH_IDEMPOTENT_REPLAY = "OK_BATCH_IDEMPOTENT_REPLAY"
REASON_BATCH_REPLAY = REASON_BATCH_IDEMPOTENT_REPLAY
REASON_BATCH_GROUP_RELEASED = "OK_BATCH_GROUP_RELEASED"
REASON_BATCH_NO_DUE_GROUPS = "OK_BATCH_NO_DUE_GROUPS"


@dataclass(frozen=True)
class BatchClauseItem:
    """One approved new-revision clause inside a version-switch batch.

    ``cross_refs`` names sibling batch clauses (by ``rule_id`` or ``item_id``)
    whose new procedure text this clause must be published together with.
    The coherence adjudicator treats the resulting reference graph as atomic
    switch groups: a mutual cross-reference group activates only when every
    member's half-open window is open at the adjudication instant.
    """

    rule_id: str
    clause_family_id: str
    revision_number: int
    effective_from: str
    effective_to: str | None
    raw_text: str
    item_id: str = ""
    title: str = ""
    subsystem: str = ""
    bureau: str = "ALL"
    depot: str = "ALL"
    line_code: str = "ALL"
    clearance_level: str = "PUBLIC"
    status: str = "ACTIVE"
    cross_refs: tuple[str, ...] = ()
    supersedes_rule_id: str | None = None
    logged_rank: int = 1
    logged_clicks: int = 0
    logged_impressions: int = 1

    @classmethod
    def from_payload(cls, data: Mapping[str, Any], index: int = 0) -> "BatchClauseItem":
        """Build an item from a JSON-ish mapping, tolerating common key aliases."""

        def pick(keys: tuple[str, ...], default: Any = None) -> Any:
            for key in keys:
                if key in data and data[key] is not None:
                    return data[key]
            return default

        rule_id = str(pick(("rule_id", "clause_rule_id", "new_rule_id", "target_rule_id"), "")).strip()
        item_id = str(
            pick(("item_id", "id", "clause_id", "batch_item_id"), "") or f"ITEM-{index + 1:02d}"
        ).strip()
        refs_raw = pick(
            (
                "cross_refs",
                "cross_ref",
                "cross_references",
                "cross_reference",
                "mutual_refs",
                "references",
                "ref_rule_ids",
                "ref_clause_ids",
                "related_rule_ids",
                "related_clauses",
                "linked_rule_ids",
                "companion_rule_ids",
                "depends_on",
                "depends_on_rule_ids",
            ),
            (),
        )
        if isinstance(refs_raw, str):
            import re

            refs = tuple(p.strip() for p in re.split(r"[\s,，、;；]+", refs_raw) if p.strip())
        elif isinstance(refs_raw, (list, tuple)):
            refs = tuple(str(v).strip() for v in refs_raw if str(v).strip())
        else:
            refs = ()

        return cls(
            item_id=item_id or f"ITEM-{index + 1:02d}",
            rule_id=rule_id,
            clause_family_id=str(pick(("clause_family_id", "family_id", "family"), "")),
            revision_number=int(pick(("revision_number", "revision", "rev"), 1) or 1),
            effective_from=str(pick(("effective_from", "valid_from", "start_at"), "")),
            effective_to=(
                str(pick(("effective_to", "valid_to", "end_at"), ""))
                if pick(("effective_to", "valid_to", "end_at"), None)
                else None
            ),
            raw_text=str(pick(("raw_text", "text", "content", "clause_text"), "")),
            title=str(pick(("title", "clause_title"), "")),
            subsystem=str(pick(("subsystem", "device_subsystem"), "")),
            bureau=str(pick(("bureau",), "ALL") or "ALL"),
            depot=str(pick(("depot",), "ALL") or "ALL"),
            line_code=str(pick(("line_code", "line"), "ALL") or "ALL"),
            clearance_level=str(pick(("clearance_level", "clearance"), "PUBLIC") or "PUBLIC"),
            status=str(pick(("status",), "ACTIVE") or "ACTIVE"),
            cross_refs=refs,
            supersedes_rule_id=(
                str(pick(("supersedes_rule_id", "supersedes", "replaces_rule_id", "replaces"), ""))
                or None
            ),
            logged_rank=int(pick(("logged_rank", "rank"), 1) or 1),
            logged_clicks=int(pick(("logged_clicks", "clicks"), 0) or 0),
            logged_impressions=int(pick(("logged_impressions", "impressions"), 1) or 1),
        )


@dataclass(frozen=True)
class VersionSwitchBatch:
    """A batch of approved new-revision clauses submitted for atomic version switch."""

    batch_id: str
    items: tuple[BatchClauseItem, ...]
    as_of_utc: str | None = None
    actor_id: str = "SYSTEM_ADMIN"
    reason: str = "Approved batch version switch"
    idempotency_key: str | None = None
    publish_at_utc: str | None = None

    @classmethod
    def from_payload(cls, data: Mapping[str, Any]) -> "VersionSwitchBatch":
        """Build a batch from a JSON-ish request mapping.

        Accepts either a flat batch body or an envelope ``{"batch": {...}}`` and
        tolerates ``idempotency_key`` / ``publish_at_utc`` timestamp aliases.
        """
        payload = data.get("batch", data) if isinstance(data, Mapping) else data
        if not isinstance(payload, Mapping):
            raise ValueError("Batch payload must be a JSON object.")
        raw_items = payload.get("items") or payload.get("clauses") or payload.get("entries") or []
        if not isinstance(raw_items, (list, tuple)):
            raise ValueError("Batch items must be a list.")
        items = tuple(
            item if isinstance(item, BatchClauseItem) else BatchClauseItem.from_payload(item, index=i)
            for i, item in enumerate(raw_items)
        )
        batch_id = str(
            payload.get("batch_id")
            or payload.get("idempotency_key")
            or payload.get("batch_key")
            or ""
        ).strip()
        as_of = payload.get("as_of_utc") or payload.get("publish_at_utc") or payload.get("as_of")
        return cls(
            batch_id=batch_id,
            items=items,
            as_of_utc=str(as_of) if as_of else None,
            actor_id=str(payload.get("actor_id", "SYSTEM_ADMIN") or "SYSTEM_ADMIN"),
            reason=str(payload.get("reason", "Approved batch version switch") or ""),
            idempotency_key=payload.get("idempotency_key"),
            publish_at_utc=(
                str(payload["publish_at_utc"]) if payload.get("publish_at_utc") else None
            ),
        )


@dataclass(frozen=True)
class BatchItemDecision:
    """Adjudication verdict for one batch clause at a given evaluation instant."""

    item_id: str
    rule_id: str
    group_id: str
    decision: str
    time_state: str
    reason_code: str
    effective_from: str
    effective_to: str | None
    companion_rule_ids: tuple[str, ...] = ()
    detail: str = ""


@dataclass(frozen=True)
class BatchCoherenceGroup:
    """Atomic switch group: a connected component of the batch cross-reference graph."""

    group_id: str
    member_item_ids: tuple[str, ...]
    member_rule_ids: tuple[str, ...]
    cross_ref_edges: tuple[tuple[str, str], ...]
    status: str
    ready_rule_ids: tuple[str, ...]
    pending_rule_ids: tuple[str, ...]
    reason_code: str


@dataclass(frozen=True)
class BatchAdjudication:
    """Deterministic verdict of which batch clauses may be effective at ``as_of_utc``."""

    batch_id: str
    as_of_utc: str
    adjudication_hash: str
    groups: tuple[BatchCoherenceGroup, ...]
    decisions: tuple[BatchItemDecision, ...]
    activated_item_ids: tuple[str, ...]
    activated_rule_ids: tuple[str, ...]
    held_item_ids: tuple[str, ...]
    held_rule_ids: tuple[str, ...]
    rejected_item_ids: tuple[str, ...]
    all_activated: bool


@dataclass(frozen=True)
class BatchPublishOutcome:
    """Result of an idempotent batch switch publication (or its stored replay)."""

    accepted: bool
    reason_code: str
    batch_id: str
    status: str
    as_of_utc: str
    snapshot: PolicyEpochSnapshot
    adjudication: BatchAdjudication | None = None
    propagation: PropagationEvent | None = None
    idempotent_replay: bool = False
    applied_item_count: int = 0
    activated_rule_ids: tuple[str, ...] = ()
    held_rule_ids: tuple[str, ...] = ()
    invalidated_modules: tuple[str, ...] = ()
    detail: str = ""

    @property
    def decisions(self) -> tuple[BatchItemDecision, ...]:
        """Per-item adjudication verdicts (convenience shortcut)."""
        return self.adjudication.decisions if self.adjudication is not None else ()

    @property
    def groups(self) -> tuple[BatchCoherenceGroup, ...]:
        """Coherence groups with their atomic switch status (convenience shortcut)."""
        return self.adjudication.groups if self.adjudication is not None else ()


@dataclass(frozen=True)
class BatchEffectiveClause:
    """A clause actually effective at the readback instant, with authoritative original text."""

    rule_id: str
    clause_family_id: str
    revision_number: int
    status: str
    effective_from: str
    effective_to: str | None
    title: str
    subsystem: str
    bureau: str
    depot: str
    line_code: str
    clearance_level: str
    raw_text: str
    generation: str
    batch_id: str | None = None
    group_id: str | None = None
    coherence_decision: str | None = None
    reason_code: str = ""


@dataclass(frozen=True)
class RuleRevisionHistoryEntry:
    """Append-only revision ledger row preserving a clause's original text and window."""

    revision_uid: str
    rule_id: str
    clause_family_id: str
    revision_number: int
    status: str
    effective_from: str
    effective_to: str | None
    title: str
    subsystem: str
    raw_text: str
    batch_id: str | None
    cross_refs: tuple[str, ...]
    row_version: int
    recorded_at_utc: str


@dataclass(frozen=True)
class BatchReadbackResult:
    """Pinned-snapshot readback of the clauses the basis-sheet chain would actually cite."""

    batch_id: str | None
    as_of_utc: str
    revision_epoch_hash: str
    combined_epoch_hash: str
    effective_clauses: tuple[BatchEffectiveClause, ...]
    effective_rule_ids: tuple[str, ...]
    adjudication: BatchAdjudication | None
    adjudications: tuple[BatchAdjudication, ...]
    groups: tuple[BatchCoherenceGroup, ...]
    policy_epoch_hash: str = ""
    consistency: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class BatchGroupRelease:
    """A coherence group whose held new revisions were released as a unit."""

    batch_id: str
    group_id: str
    released_rule_ids: tuple[str, ...]
    propagation: PropagationEvent | None = None


@dataclass(frozen=True)
class BatchReleaseResult:
    """Result of advancing scheduled batch groups whose companions have all come due."""

    changed: bool
    as_of_utc: str
    released_groups: tuple[BatchGroupRelease, ...]
    released_rule_ids: tuple[str, ...]
    snapshot: PolicyEpochSnapshot | None = None
    reason_code: str = "OK_BATCH_NO_DUE_GROUPS"
