"""Batch version-switch entry surface.

The authoritative implementation lives in
:mod:`railway_signal_rag.rail_rule_versioner.batch_switch`; this package is the
explicit batch-switch boundary exposing the same contracts and a focused
``RuleBatchSwitchService`` facade for the revision-entry API.
"""

from ..rail_rule_versioner import (
    BatchAdjudication,
    BatchClauseItem,
    BatchCoherenceGroup,
    BatchEffectiveClause,
    BatchGroupRelease,
    BatchItemDecision,
    BatchPublishOutcome,
    BatchReadbackResult,
    BatchReleaseResult,
    RuleRevisionHistoryEntry,
    VersionSwitchBatch,
)
from ..rail_rule_versioner import RailRuleVersionerService
from ..rail_rule_versioner import batch_switch as _core

__all__ = [
    "BatchAdjudication",
    "BatchClauseItem",
    "BatchCoherenceGroup",
    "BatchEffectiveClause",
    "BatchGroupRelease",
    "BatchItemDecision",
    "BatchPublishOutcome",
    "BatchReadbackResult",
    "BatchReleaseResult",
    "BatchSwitchService",
    "RuleBatchSwitchService",
    "RuleRevisionHistoryEntry",
    "VersionSwitchBatch",
    "adjudicate_batch",
    "publish_version_batch",
    "readback_batch_effective",
    "release_due_batch_groups",
]

adjudicate_batch = _core.adjudicate_batch
publish_version_batch = _core.publish_version_batch
readback_batch_effective = _core.readback_batch_effective
release_due_batch_groups = _core.release_due_batch_groups
read_rule_revision_history = _core.read_rule_revision_history


class RuleBatchSwitchService:
    """Batch-switch facade over the SQLite WAL rule versioner.

    Methods use the batch-domain vocabulary (``publish`` / ``adjudicate`` /
    ``readback`` / ``history`` / ``release``) while sharing the same WAL store
    and epoch lineage as :class:`RailRuleVersionerService`.
    """

    def __init__(
        self,
        state_dir: str | None = None,
        initial_rules=(),
        initial_acls=(),
    ) -> None:
        self.versioner = RailRuleVersionerService(
            state_dir=state_dir,
            initial_rules=initial_rules,
            initial_acls=initial_acls,
        )
        self.db_path = self.versioner.db_path

    def adjudicate(self, batch, as_of_utc: str | None = None) -> BatchAdjudication:
        return self.versioner.adjudicate_batch(batch, as_of_utc)

    def publish(self, batch, as_of_utc: str | None = None) -> BatchPublishOutcome:
        return self.versioner.publish_batch(batch, as_of_utc=as_of_utc)

    def retry(self, batch_id: str) -> BatchPublishOutcome | None:
        return self.versioner.replay_batch(batch_id)

    def readback(self, batch_id: str | None = None, as_of_utc: str | None = None) -> BatchReadbackResult:
        return self.versioner.readback_batch(batch_id, as_of_utc)

    def history(self, rule_id: str | None = None, as_of_utc: str | None = None):
        return self.versioner.read_rule_history(rule_id, as_of_utc)

    def release_due(self, as_of_utc: str | None = None, batch_id: str | None = None) -> BatchReleaseResult:
        return self.versioner.release_due_batch_groups(as_of_utc, batch_id)

    def list_batches(self):
        return self.versioner.list_batches()


# Common reference-name alias.
BatchSwitchService = RuleBatchSwitchService
