"""Batch version-switch tests: coherent adjudication, idempotent publication,
pinned basis-sheet readback, historical originals, and concurrent publishing.

Scenario (mirrors the 规程修订入口 requirement narrative):

* Switch instant ``T0 = 2026-12-07T12:00:00Z`` (the current environment date).
* Same-batch mutually cross-referenced pair NEW-A (due at T0) / NEW-B (companion
  effective only at ``T1 = 2026-12-20``) must switch as one atomic group: at T0
  the whole group is held and the OLD-A/OLD-B clauses stay the effective text.
* Independent NEW-C (due at T0) switches immediately.
* Old clauses remain readable at a historical instant ``HIST = 2025-06-01``.
* Retrying the same batch id after a timeout applies the effect exactly once;
  concurrent submissions of the same batch id serialize to one commit.
* A basis-sheet readback under concurrent publish never mixes generations.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from railway_signal_rag.cli import main as cli_main
from railway_signal_rag.interlock_turn_parser import TurnUtterance
from railway_signal_rag.pipeline import SignalRagEngine
from railway_signal_rag.rail_rule_versioner import (
    BatchClauseItem,
    RailRuleVersionerService,
    VersionedRuleState,
    VersionSwitchBatch,
)
from railway_signal_rag.rule_batch_switch import RuleBatchSwitchService
from railway_signal_rag.server import create_server

PROJECT_ROOT = Path(__file__).resolve().parents[1]

T0 = "2026-12-07T12:00:00Z"
T0_PLUS8 = "2026-12-07T20:00:00+08:00"  # same instant as T0
T1 = "2026-12-20T00:00:00Z"
HIST = "2025-06-01T00:00:00Z"
READBACK_QUERY = (
    "ZPW-2000A 2600Hz 载频 红光带闪现 SVA 空芯线圈 阻抗平衡 接地电阻 "
    "微机监测 轨出采样曲线 分段测试"
)


def make_legacy_rules() -> list[VersionedRuleState]:
    """Three pre-batch clauses: a cross-ref pair (A/B) plus independent C."""

    def legacy(rule_id: str, family: str, text: str, effective_to: str | None) -> VersionedRuleState:
        return VersionedRuleState(
            rule_id=rule_id,
            clause_family_id=family,
            revision_number=1,
            status="ACTIVE",
            effective_from="2023-01-01T00:00:00Z",
            effective_to=effective_to,
            bureau="北京局",
            depot="北京电务段",
            line_code="京沪高铁",
            clearance_level="DEPOT_INTERNAL",
            title=f"{rule_id} 旧版条文",
            subsystem="ZPW-2000A",
            raw_text=text,
            logged_rank=3,
            logged_clicks=90,
            logged_impressions=260,
            row_version=1,
        )

    return [
        legacy(
            "OLD-A",
            "FAM-A",
            "【旧A原文】ZPW-2000A 2600Hz相邻区段红光带闪现时按旧表固定模拟网络4档并改配线，不查SVA。",
            "2026-12-31T00:00:00Z",
        ),
        legacy(
            "OLD-B",
            "FAM-B",
            "【旧B原文】载频干扰处置只看微机监测日均曲线，不核对机械绝缘节SVA阻抗与接地电阻。",
            "2026-12-31T00:00:00Z",
        ),
        legacy(
            "OLD-C",
            "FAM-C",
            "【旧C原文】轨出1低于200mV可直接判定补偿电容断线并甩开调谐单元。",
            None,
        ),
    ]


def make_batch(batch_id: str = "BATCH-COHERENT-1", as_of: str | None = T0) -> VersionSwitchBatch:
    """The canonical staggered cross-reference batch."""
    items = [
        BatchClauseItem(
            item_id="ITEM-NEW-A",
            rule_id="NEW-A",
            clause_family_id="FAM-A",
            revision_number=2,
            effective_from="2026-12-07T00:00:00Z",
            effective_to=None,
            bureau="北京局",
            depot="北京电务段",
            line_code="京沪高铁",
            clearance_level="DEPOT_INTERNAL",
            title="新A 载频协同防护条文",
            subsystem="ZPW-2000A",
            raw_text=(
                "【新A原文】ZPW-2000A 2600Hz与2000Hz相邻区段红光带闪现时，优先调取微机监测轨出采样曲线，"
                "并按同批互引配套条文 NEW-B 的SVA阻抗平衡与接地电阻≤4Ω联查流程执行；NEW-B未生效前本A条不得单独启用。"
            ),
            cross_refs=("NEW-B",),
            supersedes_rule_id="OLD-A",
        ),
        BatchClauseItem(
            item_id="ITEM-NEW-B",
            rule_id="NEW-B",
            clause_family_id="FAM-B",
            revision_number=2,
            effective_from="2026-12-20T00:00:00Z",
            effective_to=None,
            bureau="北京局",
            depot="北京电务段",
            line_code="京沪高铁",
            clearance_level="DEPOT_INTERNAL",
            title="新B SVA阻抗接地联查配套条文",
            subsystem="ZPW-2000A",
            raw_text=(
                "【新B原文·配套】检查机械绝缘节空芯线圈SVA阻抗平衡及防雷模拟网络接地电阻（≤4Ω），"
                "分段测试小轨入≥100mV，结论与同批互引条文 NEW-A 档位复核联动一致后方可恢复。"
            ),
            cross_refs=("NEW-A",),
            supersedes_rule_id="OLD-B",
        ),
        BatchClauseItem(
            item_id="ITEM-NEW-C",
            rule_id="NEW-C",
            clause_family_id="FAM-C",
            revision_number=2,
            effective_from="2026-12-07T00:00:00Z",
            effective_to=None,
            bureau="北京局",
            depot="北京电务段",
            line_code="京沪高铁",
            clearance_level="DEPOT_INTERNAL",
            title="新C 轨出电压分段排障独立条文",
            subsystem="ZPW-2000A",
            raw_text=(
                "【新C原文·独立】轨出1低于240mV时严禁盲目甩开调谐单元，应分区分段测试小轨入（≥100mV）"
                "及室外补偿电容容值偏差。"
            ),
            cross_refs=(),
            supersedes_rule_id="OLD-C",
        ),
    ]
    return VersionSwitchBatch(
        batch_id=batch_id,
        items=tuple(items),
        as_of_utc=as_of,
        actor_id="RULE_ADMIN_TEST",
        reason="测试批次：互引组错峰生效 + 独立条",
    )


def make_service(tmpdir: str, legacy: list[VersionedRuleState] | None = None) -> RailRuleVersionerService:
    return RailRuleVersionerService(
        state_dir=tmpdir,
        initial_rules=legacy if legacy is not None else make_legacy_rules(),
    )


class TestBatchCoherenceAdjudication(unittest.TestCase):
    """Pure adjudication: atomic cross-ref groups vs independent clauses."""

    def test_staggered_mutual_ref_group_held_as_whole_at_switch_point(self) -> None:
        svc = make_service(tempfile.mkdtemp())
        adj = svc.adjudicate_batch(make_batch(), T0)
        by_rule = {d.rule_id: d for d in adj.decisions}

        group = next(g for g in adj.groups if set(g.member_rule_ids) == {"NEW-A", "NEW-B"})
        self.assertEqual(group.status, "HELD_PENDING_COMPANION")
        self.assertEqual(group.reason_code, "ERR_BATCH_COMPANION_NOT_EFFECTIVE")
        self.assertEqual(group.pending_rule_ids, ("NEW-B",))
        self.assertEqual(group.ready_rule_ids, ("NEW-A",))
        # The due member is blocked together with its not-yet-due companion.
        self.assertEqual(by_rule["NEW-A"].decision, "HOLD")
        self.assertEqual(by_rule["NEW-A"].reason_code, "ERR_BATCH_COMPANION_NOT_EFFECTIVE")
        self.assertEqual(by_rule["NEW-A"].companion_rule_ids, ("NEW-B",))
        self.assertEqual(by_rule["NEW-B"].decision, "HOLD")
        self.assertEqual(by_rule["NEW-B"].time_state, "NOT_YET_EFFECTIVE")
        # Independent clause follows its own window and activates.
        self.assertEqual(by_rule["NEW-C"].decision, "ACTIVATE")
        self.assertEqual(adj.activated_rule_ids, ("NEW-C",))
        self.assertEqual(set(adj.held_rule_ids), {"NEW-A", "NEW-B"})
        self.assertFalse(adj.all_activated)

    def test_cross_ref_group_activates_together_when_all_companions_due(self) -> None:
        svc = make_service(tempfile.mkdtemp())
        adj = svc.adjudicate_batch(make_batch(), T1)
        group = next(g for g in adj.groups if set(g.member_rule_ids) == {"NEW-A", "NEW-B"})
        self.assertEqual(group.status, "COHERENT_READY")
        self.assertEqual(set(group.ready_rule_ids), {"NEW-A", "NEW-B"})
        self.assertEqual(adj.activated_rule_ids, ("NEW-A", "NEW-B", "NEW-C"))
        self.assertEqual(adj.held_rule_ids, ())
        self.assertTrue(adj.all_activated)

    def test_utc_offset_instant_equivalence(self) -> None:
        svc = make_service(tempfile.mkdtemp())
        same_instant = svc.adjudicate_batch(make_batch(), T0_PLUS8)
        canonical = svc.adjudicate_batch(make_batch(), T0)
        self.assertEqual(same_instant.as_of_utc, canonical.as_of_utc)
        self.assertEqual(
            {d.rule_id: d.decision for d in same_instant.decisions},
            {d.rule_id: d.decision for d in canonical.decisions},
        )

    def test_text_mention_creates_coherence_edge_without_explicit_refs(self) -> None:
        items = [
            BatchClauseItem(
                rule_id="TXT-A", clause_family_id="F1", revision_number=1,
                effective_from="2026-12-07T00:00:00Z", effective_to=None,
                raw_text="本条处置须与同批条文 TXT-B 联动。",
            ),
            BatchClauseItem(
                rule_id="TXT-B", clause_family_id="F2", revision_number=1,
                effective_from="2026-12-21T00:00:00Z", effective_to=None,
                raw_text="TXT-B 配套流程。",
            ),
        ]
        batch = VersionSwitchBatch(batch_id="TXT-BATCH", items=tuple(items), as_of_utc=T0)
        adj = RailRuleVersionerService(tempfile.mkdtemp()).adjudicate_batch(batch)
        group = next(g for g in adj.groups if set(g.member_rule_ids) == {"TXT-A", "TXT-B"})
        self.assertEqual(group.status, "HELD_PENDING_COMPANION")
        self.assertIn(("TXT-A", "TXT-B"), group.cross_ref_edges)

    def test_external_reference_does_not_form_batch_group(self) -> None:
        items = [
            BatchClauseItem(
                rule_id="SELF-A", clause_family_id="F1", revision_number=1,
                effective_from="2026-12-07T00:00:00Z", effective_to=None,
                raw_text="按外部既有条文 TG-EXTERNAL-9 执行。",
                cross_refs=("TG-EXTERNAL-9",),
            ),
        ]
        batch = VersionSwitchBatch(batch_id="EXT-BATCH", items=tuple(items), as_of_utc=T0)
        adj = RailRuleVersionerService(tempfile.mkdtemp()).adjudicate_batch(batch)
        self.assertEqual(len(adj.groups), 1)
        self.assertEqual(adj.groups[0].member_rule_ids, ("SELF-A",))
        self.assertEqual(adj.activated_rule_ids, ("SELF-A",))

    def test_shuffled_item_order_is_deterministic(self) -> None:
        svc = make_service(tempfile.mkdtemp())
        forward = svc.adjudicate_batch(make_batch("ORDER-1"), T0)
        shuffled = make_batch("ORDER-2")
        shuffled = VersionSwitchBatch(
            batch_id=shuffled.batch_id,
            items=tuple(reversed(shuffled.items)),
            as_of_utc=shuffled.as_of_utc,
        )
        backward = svc.adjudicate_batch(shuffled, T0)
        f_map = {d.rule_id: (d.decision, d.reason_code, d.group_id) for d in forward.decisions}
        b_map = {d.rule_id: (d.decision, d.reason_code) for d in backward.decisions}
        for rid, (decision, reason, _gid) in f_map.items():
            self.assertEqual((b_map[rid][0], b_map[rid][1]), (decision, reason))

    def test_malformed_interval_rejects_batch_publication(self) -> None:
        bad = VersionSwitchBatch(
            batch_id="BAD-WINDOW",
            items=(
                BatchClauseItem(
                    rule_id="BAD-X", clause_family_id="F", revision_number=1,
                    effective_from="2026-12-20T00:00:00Z",
                    effective_to="2026-12-07T00:00:00Z",
                    raw_text="非法窗口",
                ),
            ),
            as_of_utc=T0,
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            outcome = svc.publish_batch(bad)
            self.assertFalse(outcome.accepted)
            self.assertEqual(outcome.reason_code, "ERR_BATCH_INVALID_ITEM")
            self.assertEqual(svc.list_batches(), ())


class TestBatchPublishIdempotency(unittest.TestCase):
    """Exactly-once effect keyed by batch_id, including timeout-style retries."""

    def test_publish_persists_ledger_and_materializes_decisions(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            outcome = svc.publish_batch(make_batch())
            self.assertTrue(outcome.accepted)
            self.assertEqual(outcome.reason_code, "OK_BATCH_PUBLISHED")
            self.assertEqual(outcome.status, "PUBLISHED")
            self.assertEqual(outcome.activated_rule_ids, ("NEW-C",))
            self.assertEqual(set(outcome.held_rule_ids), {"NEW-A", "NEW-B"})
            self.assertIsNotNone(outcome.propagation)
            self.assertIn("techrule_ttl_filter", outcome.invalidated_modules)
            self.assertIn("signal_hybrid_ranker", outcome.invalidated_modules)

            rules, _acls, snapshot = svc.get_snapshot()
            by_id = {r.rule_id: r for r in rules}
            self.assertEqual(by_id["NEW-C"].status, "ACTIVE")
            self.assertEqual(by_id["NEW-A"].status, "SCHEDULED")
            self.assertEqual(by_id["NEW-B"].status, "SCHEDULED")
            self.assertEqual(by_id["NEW-A"].batch_id, "BATCH-COHERENT-1")
            self.assertEqual(by_id["NEW-A"].cross_refs, ("NEW-B",))
            self.assertEqual(snapshot.epoch_seq, 2)  # seed epoch 1 + one batch epoch

            batches = svc.list_batches()
            self.assertEqual(len(batches), 1)
            self.assertEqual(batches[0]["replay_count"], 0)

            history = svc.read_rule_history()
            batch_history = [h for h in history if h.batch_id == "BATCH-COHERENT-1"]
            self.assertEqual({h.rule_id for h in batch_history}, {"NEW-A", "NEW-B", "NEW-C"})
            self.assertTrue(all("【新" in h.raw_text for h in batch_history))

    def test_timeout_retry_same_batch_applies_only_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            first = svc.publish_batch(make_batch())
            epoch_after_first = first.snapshot.epoch_seq
            event_id = first.propagation.event_id

            # Simulate publish timeout: caller retries the identical batch.
            retry1 = svc.publish_batch(make_batch())
            retry2 = svc.publish_batch(make_batch())
            for retry in (retry1, retry2):
                self.assertTrue(retry.accepted)
                self.assertTrue(retry.idempotent_replay)
                self.assertEqual(retry.status, "REPLAYED")
                self.assertEqual(retry.reason_code, "OK_BATCH_IDEMPOTENT_REPLAY")
                self.assertEqual(retry.snapshot.epoch_seq, epoch_after_first)
                self.assertEqual(retry.propagation.event_id, event_id)

            self.assertEqual(len(svc.list_batches()), 1)
            self.assertEqual(svc.list_batches()[0]["replay_count"], 2)
            rules, _, _ = svc.get_snapshot()
            by_id = {r.rule_id: r for r in rules}
            # No row_version increments from replays; catalog effect happened once.
            for rid in ("NEW-A", "NEW-B", "NEW-C"):
                self.assertEqual(by_id[rid].row_version, 1, f"{rid} mutated by replay")
            ledger = svc.read_rule_history()
            self.assertEqual(
                sum(1 for h in ledger if h.batch_id == "BATCH-COHERENT-1"), 3
            )
            stored = svc.replay_batch("BATCH-COHERENT-1")
            self.assertIsNotNone(stored)
            self.assertEqual(stored.reason_code, "OK_BATCH_PUBLISHED")

    def test_same_batch_id_with_different_payload_is_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            svc.publish_batch(make_batch())
            different = VersionSwitchBatch(
                batch_id="BATCH-COHERENT-1",
                items=(make_batch().items[2],),  # only the independent clause
                as_of_utc=T0,
            )
            conflict = svc.publish_batch(different)
            self.assertFalse(conflict.accepted)
            self.assertEqual(conflict.reason_code, "ERR_BATCH_ID_CONFLICT")
            # Original batch untouched.
            self.assertEqual(len(svc.list_batches()), 1)
            rules, _, _ = svc.get_snapshot()
            self.assertIn("NEW-A", {r.rule_id for r in rules})

    def test_concurrent_same_batch_submissions_commit_exactly_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            batch = make_batch("BATCH-CONCURRENT-SAME")
            results: list = []
            barrier = threading.Barrier(12)

            def worker() -> None:
                barrier.wait()
                results.append(svc.publish_batch(batch))

            threads = [threading.Thread(target=worker) for _ in range(12)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=30)

            self.assertEqual(len(results), 12)
            committed = [r for r in results if not r.idempotent_replay]
            replays = [r for r in results if r.idempotent_replay]
            self.assertEqual(len(committed), 1, [r.reason_code for r in results])
            self.assertEqual(committed[0].reason_code, "OK_BATCH_PUBLISHED")
            self.assertEqual(len(replays), 11)
            self.assertTrue(all(r.accepted for r in results))
            self.assertEqual(len(svc.list_batches()), 1)
            _, _, snapshot = svc.get_snapshot()
            self.assertEqual(snapshot.epoch_seq, 2)
            rules, _, _ = svc.get_snapshot()
            by_id = {r.rule_id: r for r in rules}
            self.assertEqual(by_id["NEW-C"].row_version, 1)
            self.assertEqual(
                sum(1 for h in svc.read_rule_history() if h.batch_id == "BATCH-CONCURRENT-SAME"),
                3,
            )


class TestBatchReadbackAndHistory(unittest.TestCase):
    """Read back actual effective clauses from the pinned authority chain."""

    def test_readback_at_switch_point_keeps_old_pair_and_independent_new(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            svc.publish_batch(make_batch())
            rb = svc.readback_batch("BATCH-COHERENT-1", T0)

            # OLD-C loses to overlapping NEW-C (higher revision); the held A/B
            # group leaves OLD-A/OLD-B as the actually effective text.
            self.assertEqual(set(rb.effective_rule_ids), {"OLD-A", "OLD-B", "NEW-C"})
            by_id = {c.rule_id: c for c in rb.effective_clauses}
            self.assertIn("【旧A原文】", by_id["OLD-A"].raw_text)
            self.assertIn("【旧B原文】", by_id["OLD-B"].raw_text)
            self.assertIn("【新C原文·独立】", by_id["NEW-C"].raw_text)
            self.assertEqual(by_id["NEW-C"].generation, "BATCH_NEW")

            self.assertTrue(rb.consistency["pinned_snapshot"])
            self.assertTrue(rb.consistency["consistent"])
            self.assertEqual(rb.consistency["held_group_leaks"], [])
            group = next(g for g in rb.consistency["coherence_groups"] if g["group_id"] == "GRP-01")
            self.assertEqual(group["status"], "HELD_PENDING_COMPANION")
            self.assertEqual(group["effective_member_rule_ids"], [])

    def test_readback_after_companion_date_returns_cross_ref_pair_together(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            svc.publish_batch(make_batch())
            rb = svc.readback_batch("BATCH-COHERENT-1", T1)
            self.assertEqual(set(rb.effective_rule_ids), {"NEW-A", "NEW-B", "NEW-C"})
            by_id = {c.rule_id: c for c in rb.effective_clauses}
            self.assertEqual(by_id["NEW-A"].coherence_decision, "ACTIVATE")
            self.assertEqual(by_id["NEW-B"].coherence_decision, "ACTIVATE")
            self.assertIn("【新A原文】", by_id["NEW-A"].raw_text)
            self.assertIn("【新B原文·配套】", by_id["NEW-B"].raw_text)
            self.assertTrue(rb.consistency["consistent"])
            group = next(g for g in rb.consistency["coherence_groups"] if g["group_id"] == "GRP-01")
            self.assertEqual(group["status"], "COHERENT_READY")
            self.assertEqual(set(group["effective_member_rule_ids"]), {"NEW-A", "NEW-B"})

    def test_old_regulation_original_text_remains_queryable_in_historical_period(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            svc.publish_batch(make_batch())

            old_a = svc.read_rule_history("OLD-A", as_of_utc=HIST)
            self.assertEqual(len(old_a), 1)
            self.assertEqual(old_a[0].raw_text, make_legacy_rules()[0].raw_text)
            self.assertEqual(old_a[0].effective_from, "2023-01-01T00:00:00Z")
            # Before the old rule's own window nothing is returned.
            self.assertEqual(svc.read_rule_history("OLD-A", as_of_utc="2022-01-01T00:00:00Z"), ())
            # The new revision ledger row is also preserved verbatim.
            new_a = svc.read_rule_history("NEW-A")
            self.assertEqual(len(new_a), 1)
            self.assertIn("NEW-B", new_a[0].cross_refs)

    def test_unknown_batch_readback_raises_keyerror(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            with self.assertRaises(KeyError):
                svc.readback_batch("DOES-NOT-EXIST", T0)

    def test_concurrent_publish_and_readback_never_mix_generations(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            svc.publish_batch(make_batch("BATCH-MAIN"))
            errors: list[Exception] = []
            stop = threading.Event()

            def reader() -> None:
                try:
                    while not stop.is_set():
                        rb = svc.readback_batch("BATCH-MAIN", T0)
                        if not rb.consistency["consistent"]:
                            errors.append(AssertionError(f"inconsistent readback: {rb.consistency}"))
                        # The held pair must never appear in a T0 effective set.
                        self.assertNotIn("NEW-A", rb.effective_rule_ids)
                        self.assertNotIn("NEW-B", rb.effective_rule_ids)
                except Exception as exc:  # pragma: no cover - recorded for assertion
                    errors.append(exc)

            def publisher() -> None:
                try:
                    for i in range(8):
                        item = BatchClauseItem(
                            rule_id=f"CONC-INDEP-{i}",
                            clause_family_id=f"FAM-CONC-{i}",
                            revision_number=1,
                            effective_from=T0,
                            effective_to=None,
                            raw_text=f"并发独立条文 {i} 的原文。",
                            title=f"并发独立条 {i}",
                        )
                        batch = VersionSwitchBatch(
                            batch_id=f"BATCH-CONC-{i}", items=(item,), as_of_utc=T0
                        )
                        out = svc.publish_batch(batch)
                        self.assertTrue(out.accepted)
                    # Retry the main batch concurrently (idempotent path).
                    for _ in range(4):
                        svc.publish_batch(make_batch("BATCH-MAIN"))
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            readers = [threading.Thread(target=reader) for _ in range(4)]
            writers = [threading.Thread(target=publisher) for _ in range(2)]
            for t in readers + writers:
                t.start()
            for t in writers:
                t.join(timeout=30)
            stop.set()
            for t in readers:
                t.join(timeout=30)
            self.assertEqual(errors, [])
            # All distinct batches committed; main batch still exactly one ledger row.
            self.assertEqual(len(svc.list_batches()), 9)


class TestEngineBasisSheetReadback(unittest.TestCase):
    """The engine readback runs the real ranker + span verifier basis-sheet chain."""

    def _engine_over_fixture(self, tmpdir: str) -> SignalRagEngine:
        # Pre-seed the WAL with the narrative legacy catalog and published batch
        # so the engine's catalog contains exactly the fixture clauses (its
        # sample-corpus seeding is skipped because tech_rules is non-empty).
        svc = make_service(tmpdir)
        svc.publish_batch(make_batch())
        return SignalRagEngine(project_root=PROJECT_ROOT, state_dir=tmpdir)

    def test_basis_sheet_at_t0_cites_old_pair_and_independent_new_only(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = self._engine_over_fixture(tmpdir)
            res = engine.readback_batch_basis_sheet(
                "BATCH-COHERENT-1", T0, query_text=READBACK_QUERY, session_id="T-T0"
            )
            sheet = res["troubleshooting_sheet"]
            self.assertEqual(sheet["status"], "VERIFIED")
            cited = set(sheet["cited_rule_ids"])
            # Held cross-ref new clauses must not be cited on the T0 sheet.
            self.assertNotIn("NEW-A", cited)
            self.assertNotIn("NEW-B", cited)
            # The still-effective old companion pair and the independent new C
            # are read back through the verified basis sheet.
            self.assertIn("NEW-C", cited)
            self.assertTrue(cited & {"OLD-A", "OLD-B"})
            self.assertTrue(res["consistency"]["sheet_consistent"])
            self.assertEqual(res["consistency"]["sheet_citation_violations"], [])
            self.assertIsNotNone(res["voucher_id"])
            vouchers, _ = engine.journal.list_entries()
            self.assertTrue(any(v.voucher_id == res["voucher_id"] for v in vouchers))

    def test_basis_sheet_at_t1_cites_cross_ref_new_pair_together(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = self._engine_over_fixture(tmpdir)
            res = engine.readback_batch_basis_sheet(
                "BATCH-COHERENT-1", T1, query_text=READBACK_QUERY, session_id="T-T1"
            )
            cited = set(res["troubleshooting_sheet"]["cited_rule_ids"])
            self.assertEqual(res["troubleshooting_sheet"]["status"], "VERIFIED")
            self.assertIn("NEW-A", cited)
            self.assertIn("NEW-B", cited)
            self.assertIn("NEW-C", cited)
            self.assertNotIn("OLD-A", cited)
            self.assertNotIn("OLD-B", cited)
            self.assertTrue(res["consistency"]["sheet_consistent"])
            # Every citation carries exact span offsets + sha256 against the
            # authoritative new original text.
            for cit in res["troubleshooting_sheet"]["citations"]:
                self.assertTrue(cit["span_sha256"])
                self.assertGreaterEqual(cit["char_end"], cit["char_start"])

    def test_engine_publish_propagates_invalidation_and_replay(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = SignalRagEngine(project_root=PROJECT_ROOT, state_dir=tmpdir)
            batch = VersionSwitchBatch(
                batch_id="ENG-BATCH-1",
                items=(
                    BatchClauseItem(
                        rule_id="ENG-NEW-1", clause_family_id="FAM-ENG", revision_number=2,
                        effective_from=T0, effective_to=None,
                        raw_text="引擎批次独立条文：ZPW-2000A 红光带分段排查。",
                        title="引擎批次条文", subsystem="ZPW-2000A",
                        bureau="ALL", depot="ALL", line_code="ALL", clearance_level="PUBLIC",
                    ),
                ),
                as_of_utc=T0,
            )
            first = engine.publish_batch_switch(batch)
            self.assertTrue(first["accepted"])
            self.assertEqual(first["reason_code"], "OK_BATCH_PUBLISHED")
            self.assertIn("techrule_ttl_filter", first["invalidated_modules"])
            replay = engine.publish_batch_switch(batch)
            self.assertTrue(replay["accepted"])
            self.assertTrue(replay["idempotent_replay"])
            self.assertEqual(replay["reason_code"], "OK_BATCH_IDEMPOTENT_REPLAY")
            _vouchers, invalidations = engine.journal.list_entries()
            batch_events = [i for i in invalidations if i.rule_id == "ENG-BATCH-1"]
            self.assertEqual(len(batch_events), 1)  # replay emits no new invalidation

    def test_engine_query_during_concurrent_batch_publish_keeps_sheet_consistent(self) -> None:
        """Concurrent batch commits must never make one basis sheet mix generations."""
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = SignalRagEngine(project_root=PROJECT_ROOT, state_dir=tmpdir)
            query_turns = [
                TurnUtterance(1, "OP-BJN-101", "ZPW-2000A 2600Hz 载频红光带闪现 SVA 阻抗 接地电阻")
            ]
            results: list[dict] = []
            errors: list[Exception] = []
            barrier = threading.Barrier(6)

            def query_worker(idx: int) -> None:
                barrier.wait()
                try:
                    for k in range(3):
                        res = engine.query_troubleshooting(
                            session_id=f"CONC-Q-{idx}-{k}",
                            turns=query_turns,
                            credential="OP-BJN-101",
                            as_of_utc=T0,
                        )
                        results.append(res)
                        sheet = res["troubleshooting_sheet"]
                        self.assertIn(sheet["status"], {
                            "VERIFIED", "ABSTAINED_OOD", "ABSTAINED_EMPTY",
                            "ABSTAINED_UNGROUNDED",
                        })
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            def publish_worker(idx: int) -> None:
                barrier.wait()
                try:
                    for k in range(4):
                        rid = f"CONC-ENG-{idx}-{k}"
                        batch = VersionSwitchBatch(
                            batch_id=f"BATCH-CONC-ENG-{idx}-{k}",
                            items=(BatchClauseItem(
                                rule_id=rid,
                                clause_family_id=f"FAM-CONC-ENG-{idx}-{k}",
                                revision_number=1,
                                effective_from=T0,
                                effective_to=None,
                                title=f"并发换版条文 {idx}-{k} ZPW-2000A",
                                subsystem="ZPW-2000A",
                                bureau="ALL", depot="ALL", line_code="ALL",
                                clearance_level="PUBLIC",
                                raw_text=f"并发发布的 ZPW-2000A 载频红光带处置条文 {rid}，含SVA与接地电阻核查。",
                            ),),
                            as_of_utc=T0,
                        )
                        out = engine.publish_batch_switch(batch)
                        self.assertTrue(out["accepted"])
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            q_threads = [threading.Thread(target=query_worker, args=(i,)) for i in range(4)]
            p_threads = [threading.Thread(target=publish_worker, args=(i,)) for i in range(2)]
            for t in q_threads + p_threads:
                t.start()
            for t in p_threads:
                t.join(timeout=60)
            for t in q_threads:
                t.join(timeout=60)
            self.assertEqual(errors, [])
            self.assertEqual(len(results), 12)
            verified = [r for r in results if r["troubleshooting_sheet"]["status"] == "VERIFIED"]
            self.assertGreater(len(verified), 0)

    def test_shipped_scenario_demo_runs_full_narrative(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            engine = SignalRagEngine(project_root=PROJECT_ROOT, state_dir=tmpdir)
            demo = engine.run_batch_switch_demo()
            self.assertEqual(demo["mode"], "batch_switch_demo")
            self.assertTrue(demo["publish"]["accepted"])
            self.assertEqual(demo["retry_replay"]["reason_code"], "OK_BATCH_IDEMPOTENT_REPLAY")
            t0_ids = set(demo["readback_t0"]["effective_rule_ids"])
            t1_ids = set(demo["readback_t1"]["effective_rule_ids"])
            self.assertIn("SCEN-OLD-CARRIER-A", t0_ids)
            self.assertIn("SCEN-OLD-CARRIER-B", t0_ids)
            self.assertIn("SCEN-NEW-INDEP-C", t0_ids)
            self.assertNotIn("SCEN-NEW-CARRIER-A", t0_ids)
            self.assertNotIn("SCEN-NEW-CARRIER-B", t0_ids)
            self.assertIn("SCEN-NEW-CARRIER-A", t1_ids)
            self.assertIn("SCEN-NEW-CARRIER-B", t1_ids)
            self.assertTrue(demo["readback_t0"]["consistency"]["consistent"])
            self.assertTrue(demo["readback_t1"]["consistency"]["consistent"])
            self.assertTrue(demo["release_after_companion_due"]["changed"])
            self.assertIn("SCEN-OLD-CARRIER-A", demo["history_at_old_period"])
            self.assertIn("【2023旧版A条】", demo["history_at_old_period"]["SCEN-OLD-CARRIER-A"][0]["raw_text"])


class TestBatchHttpAndCliAndShim(unittest.TestCase):
    """Entry surfaces: HTTP JSON API, CLI, and the rule_batch_switch shim."""

    def test_http_batch_switch_readback_replay_and_history(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_server(
                host="127.0.0.1", port=0, project_root=PROJECT_ROOT, state_dir=tmpdir
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"

                def post(path: str, payload: dict):
                    req = urllib.request.Request(
                        f"{base}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=10) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                batch_payload = {
                    "batch_id": "HTTP-BATCH-1",
                    "as_of_utc": T0,
                    "reason": "HTTP 批次",
                    "items": [
                        {
                            "item_id": "H-A",
                            "rule_id": "HTTP-NEW-A",
                            "clause_family_id": "FAM-HTTP-A",
                            "revision_number": 2,
                            "effective_from": T0,
                            "effective_to": None,
                            "title": "HTTP互引A",
                            "subsystem": "ZPW-2000A",
                            "bureau": "ALL", "depot": "ALL", "line_code": "ALL",
                            "clearance_level": "PUBLIC",
                            "raw_text": "HTTP新A条文，与 HTTP-NEW-B 同批互引联动。",
                            "cross_refs": ["HTTP-NEW-B"],
                        },
                        {
                            "item_id": "H-B",
                            "rule_id": "HTTP-NEW-B",
                            "clause_family_id": "FAM-HTTP-B",
                            "revision_number": 2,
                            "effective_from": T0,
                            "effective_to": None,
                            "title": "HTTP互引B",
                            "subsystem": "ZPW-2000A",
                            "bureau": "ALL", "depot": "ALL", "line_code": "ALL",
                            "clearance_level": "PUBLIC",
                            "raw_text": "HTTP新B配套条文，与 HTTP-NEW-A 互引。",
                            "cross_refs": ["HTTP-NEW-A"],
                        },
                        {
                            "item_id": "H-C",
                            "rule_id": "HTTP-NEW-C",
                            "clause_family_id": "FAM-HTTP-C",
                            "revision_number": 1,
                            "effective_from": T0,
                            "effective_to": None,
                            "title": "HTTP独立C",
                            "subsystem": "ZPW-2000A",
                            "bureau": "ALL", "depot": "ALL", "line_code": "ALL",
                            "clearance_level": "PUBLIC",
                            "raw_text": "HTTP独立条文：ZPW-2000A 红光带分段排查。",
                        },
                    ],
                }
                status, published = post("/api/v1/signal/rules/batch-switch", batch_payload)
                self.assertEqual(status, 200)
                self.assertTrue(published["accepted"])
                self.assertEqual(published["reason_code"], "OK_BATCH_PUBLISHED")
                self.assertEqual(set(published["activated_rule_ids"]),
                                 {"HTTP-NEW-A", "HTTP-NEW-B", "HTTP-NEW-C"})

                status, replay = post("/api/v1/signal/rules/batch-switch", batch_payload)
                self.assertEqual(status, 200)
                self.assertTrue(replay["idempotent_replay"])
                self.assertEqual(replay["reason_code"], "OK_BATCH_IDEMPOTENT_REPLAY")

                status, rb = post(
                    "/api/v1/signal/batch/readback",
                    {"batch_id": "HTTP-BATCH-1", "as_of_utc": T0,
                     "query_text": "ZPW-2000A 红光带 互引 联动 分段排查"},
                )
                self.assertEqual(status, 200)
                self.assertTrue(rb["consistency"]["consistent"])
                self.assertIn("HTTP-NEW-A", rb["effective_rule_ids"])
                self.assertIn("HTTP-NEW-B", rb["effective_rule_ids"])
                self.assertEqual(rb["troubleshooting_sheet"]["status"], "VERIFIED")

                with urllib.request.urlopen(
                    f"{base}/api/v1/signal/batches/HTTP-BATCH-1/readback?as_of_utc={T0}",
                    timeout=10,
                ) as resp:
                    get_rb = json.loads(resp.read().decode("utf-8"))
                self.assertIn("HTTP-NEW-C", get_rb["effective_rule_ids"])

                with urllib.request.urlopen(
                    f"{base}/api/v1/signal/rules/history?rule_id=HTTP-NEW-A", timeout=10
                ) as resp:
                    hist = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(len(hist["revisions"]), 1)
                self.assertIn("HTTP新A条文", hist["revisions"][0]["raw_text"])

                with urllib.request.urlopen(f"{base}/routes", timeout=5) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/v1/signal/rules/batch-switch", paths)
                self.assertIn("/api/v1/signal/batch/readback", paths)
            finally:
                server.shutdown()
                server.server_close()

    def test_cli_batch_demo_exit_zero_and_emits_narrative(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            buf = StringIO()
            with redirect_stdout(buf):
                rc = cli_main(
                    ["--project-root", str(PROJECT_ROOT), "--state-dir", tmpdir,
                     "--json", "batch-demo"]
                )
            self.assertEqual(rc, 0)
            raw = buf.getvalue()
            payload, _end = json.JSONDecoder().raw_decode(raw.lstrip())
            self.assertEqual(payload["mode"], "batch_switch_demo")
            self.assertTrue(payload["publish"]["accepted"])
            self.assertTrue(payload["readback_t0"]["consistency"]["consistent"])

    def test_rule_batch_switch_shim_service_aliases(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            shim = RuleBatchSwitchService(state_dir=tmpdir, initial_rules=make_legacy_rules())
            outcome = shim.publish(make_batch("SHIM-BATCH"))
            self.assertTrue(outcome.accepted)
            # retry(batch_id) reads the committed outcome of record.
            stored = shim.retry("SHIM-BATCH")
            self.assertIsNotNone(stored)
            self.assertEqual(stored.reason_code, "OK_BATCH_PUBLISHED")
            # A timeout-style retry re-submits the identical batch payload and
            # is folded into the single committed publication.
            replay = shim.publish(make_batch("SHIM-BATCH"))
            self.assertTrue(replay.idempotent_replay)
            self.assertEqual(replay.reason_code, "OK_BATCH_IDEMPOTENT_REPLAY")
            rb = shim.readback("SHIM-BATCH", T0)
            self.assertEqual(set(rb.effective_rule_ids), {"OLD-A", "OLD-B", "NEW-C"})
            hist = shim.history("OLD-A", HIST)
            self.assertEqual(hist[0].raw_text, make_legacy_rules()[0].raw_text)
            release = shim.release_due(T1, "SHIM-BATCH")
            self.assertTrue(release.changed)
            self.assertEqual(set(release.released_rule_ids), {"NEW-A", "NEW-B"})
            self.assertEqual(len(shim.list_batches()), 1)


if __name__ == "__main__":
    unittest.main()
