"""Compatibility shim: batch switch implementation lives in ``batch_switch``."""

from .batch_switch import (  # noqa: F401
    adjudicate_batch,
    batch_from_dict,
    batch_to_dict,
    build_coherence_groups,
    coerce_batch,
    load_stored_batch,
    list_batch_records,
    outcome_from_dict,
    outcome_to_dict,
    publish_version_batch,
    read_rule_revision_history,
    readback_batch_effective,
    release_due_batch_groups,
    register_rules,
    validate_batch,
)
from .contracts import (  # noqa: F401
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
from .service import RailRuleVersionerService

BatchSwitchService = RailRuleVersionerService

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
    "RailRuleVersionerService",
    "RuleRevisionHistoryEntry",
    "VersionSwitchBatch",
    "adjudicate_batch",
    "publish_version_batch",
    "readback_batch_effective",
    "release_due_batch_groups",
]
