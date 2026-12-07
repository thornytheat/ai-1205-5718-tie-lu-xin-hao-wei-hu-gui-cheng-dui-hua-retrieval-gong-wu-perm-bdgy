"""SQLite WAL optimistic-lock rule revision & ACL versioner with batch switch."""

from . import batch_switch
from .contracts import (
    BatchAdjudication,
    BatchClauseItem,
    BatchCoherenceGroup,
    BatchEffectiveClause,
    BatchGroupRelease,
    BatchItemDecision,
    BatchPublishOutcome,
    BatchReadbackResult,
    BatchReleaseResult,
    MutationOutcome,
    PolicyEpochSnapshot,
    PropagationEvent,
    RuleMutationRequest,
    RuleRevisionHistoryEntry,
    VersionedAclState,
    VersionedRuleState,
    VersionSwitchBatch,
)
from .service import RailRuleVersionerService

# Naming aliases for the batch-switch entry vocabulary.
BatchSwitchRequest = VersionSwitchBatch
BatchSwitchBatch = VersionSwitchBatch
BatchSwitchItem = BatchClauseItem
BatchSwitchOutcome = BatchPublishOutcome
BatchSwitchResult = BatchPublishOutcome
BatchSwitchAdjudication = BatchAdjudication
BatchSwitchDecision = BatchItemDecision
BatchSwitchReadback = BatchReadbackResult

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
    "BatchSwitchAdjudication",
    "BatchSwitchBatch",
    "BatchSwitchDecision",
    "BatchSwitchItem",
    "BatchSwitchOutcome",
    "BatchSwitchReadback",
    "BatchSwitchRequest",
    "BatchSwitchResult",
    "MutationOutcome",
    "PolicyEpochSnapshot",
    "PropagationEvent",
    "RailRuleVersionerService",
    "RuleMutationRequest",
    "RuleRevisionHistoryEntry",
    "VersionedAclState",
    "VersionedRuleState",
    "VersionSwitchBatch",
    "batch_switch",
]
