"""Public facade service for SQLite WAL rule/ACL version management."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping, Sequence

from ..core.signal_db import open_wal_sqlite, resolve_writable_state_dir
from . import batch_switch
from .contracts import (
    BatchAdjudication,
    BatchPublishOutcome,
    BatchReadbackResult,
    BatchReleaseResult,
    MutationOutcome,
    PolicyEpochSnapshot,
    RuleMutationRequest,
    VersionedAclState,
    VersionedRuleState,
    VersionSwitchBatch,
)
from .rule_wal import (
    backfill_revision_history,
    build_epoch_snapshot,
    execute_optimistic_mutation,
    init_versioner_schema,
    load_rules_and_acls,
    seed_catalog_if_empty,
)


class RailRuleVersionerService:
    """Manages versioned regulation revisions, depot ACL policies, and batch switch."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        initial_rules: Sequence[VersionedRuleState] = (),
        initial_acls: Sequence[VersionedAclState] = (),
    ) -> None:
        self.state_dir = resolve_writable_state_dir(state_dir)
        self.db_path = self.state_dir / "rail_rule_versioner.sqlite3"
        conn = open_wal_sqlite(self.db_path)
        try:
            init_versioner_schema(conn)
            seed_catalog_if_empty(conn, initial_rules, initial_acls)
            backfill_revision_history(conn)
        finally:
            conn.close()

    def get_snapshot(self) -> tuple[list[VersionedRuleState], list[VersionedAclState], PolicyEpochSnapshot]:
        """Return current rules, ACLs, and canonical epoch hashes."""
        conn = open_wal_sqlite(self.db_path)
        try:
            rules, acls, seq = load_rules_and_acls(conn)
            return rules, acls, build_epoch_snapshot(rules, acls, seq)
        finally:
            conn.close()

    def mutate(self, request: RuleMutationRequest) -> MutationOutcome:
        """Apply an optimistic-locked mutation to a tech rule or ACL policy."""
        return execute_optimistic_mutation(self.db_path, request)

    def abolish_rule(
        self,
        rule_id: str,
        expected_version: int,
        effective_to: str | None = None,
        reason: str = "Abolished by railway bureau technical notice",
    ) -> MutationOutcome:
        """Abolish an obsolete regulation revision under optimistic version control."""
        return self.mutate(
            RuleMutationRequest(
                target_kind="TECH_RULE",
                rule_id=rule_id,
                expected_version=expected_version,
                new_status="ABOLISHED",
                new_effective_to=effective_to,
                reason=reason,
            )
        )

    def tighten_acl_rule(
        self,
        rule_id: str,
        expected_version: int,
        new_effect: str = "DENY",
        new_priority: int | None = None,
        new_max_clearance: str | None = None,
        reason: str = "Tightened depot clearance boundary",
    ) -> MutationOutcome:
        """Tighten an ACL policy rule under optimistic version control."""
        return self.mutate(
            RuleMutationRequest(
                target_kind="ACL_RULE",
                rule_id=rule_id,
                expected_version=expected_version,
                new_effect=new_effect,
                new_priority=new_priority,
                new_max_clearance=new_max_clearance,
                reason=reason,
            )
        )

    # ------------------------------------------------------------------
    # Batch version switch (成批换版) entry point
    # ------------------------------------------------------------------

    def adjudicate_batch(
        self,
        batch: VersionSwitchBatch | Mapping[str, Any],
        as_of_utc: str | None = None,
        as_of: str | None = None,
    ) -> BatchAdjudication:
        """Pure deterministic adjudication of which batch clauses can be effective."""
        return batch_switch.adjudicate_batch(batch, as_of_utc or as_of)

    # Convenience alias matching the domain vocabulary of the revision entry.
    adjudicate_version_batch = adjudicate_batch
    judge_batch = adjudicate_batch

    def publish_batch(
        self,
        batch: VersionSwitchBatch | Mapping[str, Any],
        as_of_utc: str | None = None,
        as_of: str | None = None,
    ) -> BatchPublishOutcome:
        """Validate, adjudicate, and atomically publish a batch (idempotent by batch_id).

        If ``as_of_utc`` is supplied it overrides the batch payload's evaluation
        instant for this publication; retries with the same ``batch_id`` always
        replay the original committed outcome and never re-apply.
        """
        effective_as_of = as_of_utc or as_of
        if effective_as_of is not None:
            parsed = batch_switch.coerce_batch(batch)
            batch = VersionSwitchBatch(
                batch_id=parsed.batch_id,
                items=parsed.items,
                as_of_utc=effective_as_of,
                actor_id=parsed.actor_id,
                reason=parsed.reason,
                idempotency_key=parsed.idempotency_key,
                publish_at_utc=parsed.publish_at_utc,
            )
        return batch_switch.publish_version_batch(self.db_path, batch)

    # Entry-point aliases used across the CLI/HTTP and test vocabulary.
    submit_batch = publish_batch
    submit_version_batch = publish_batch
    switch_batch = publish_batch
    publish_version_switch = publish_batch
    publish_version_batch = publish_batch
    publish_batch_switch = publish_batch
    apply_batch_switch = publish_batch
    batch_switch_publish = publish_batch

    def replay_batch(self, batch_id: str) -> BatchPublishOutcome | None:
        """Return the stored outcome of a previously published batch (timeout retry read)."""
        return batch_switch.load_stored_batch(self.db_path, batch_id)

    get_batch_outcome = replay_batch

    def list_batches(self) -> tuple[dict[str, Any], ...]:
        """List persisted batch ledger headers."""
        return batch_switch.list_batch_records(self.db_path)

    def readback_batch(
        self,
        batch_id: str | None = None,
        as_of_utc: str | None = None,
        as_of: str | None = None,
    ) -> BatchReadbackResult:
        """Read back the actually effective clauses from the pinned authority chain."""
        return batch_switch.readback_batch_effective(
            self.db_path, batch_id, as_of_utc or as_of
        )

    # Readback aliases ("从排障依据单回读实际生效的条文").
    readback_effective_clauses = readback_batch
    read_effective_clauses = readback_batch
    readback_basis_clauses = readback_batch
    readback_basis_sheet = readback_batch
    batch_readback = readback_batch
    effective_clauses_at = readback_batch

    # Adjudication shorthand.
    adjudicate = adjudicate_batch

    def read_rule_history(
        self,
        rule_id: str | None = None,
        as_of_utc: str | None = None,
        as_of: str | None = None,
    ) -> tuple[Any, ...]:
        """Return append-only revision originals, optionally at a historical instant."""
        return batch_switch.read_rule_revision_history(
            self.db_path, rule_id, as_of_utc or as_of
        )

    read_rule_revisions = read_rule_history
    history_at = read_rule_history

    def release_due_batch_groups(
        self,
        as_of_utc: str | None = None,
        batch_id: str | None = None,
        as_of: str | None = None,
    ) -> BatchReleaseResult:
        """Release whole held coherence groups once every companion is due."""
        return batch_switch.release_due_batch_groups(
            self.db_path, as_of_utc or as_of, batch_id
        )

    activate_due_batches = release_due_batch_groups
    advance_batch_activation = release_due_batch_groups
    release_due_groups = release_due_batch_groups

    def register_rules(self, rules: Sequence[VersionedRuleState]) -> int:
        """Register additional materialized clauses (e.g. legacy scenario rules)."""
        return batch_switch.register_rules(self.db_path, rules)
