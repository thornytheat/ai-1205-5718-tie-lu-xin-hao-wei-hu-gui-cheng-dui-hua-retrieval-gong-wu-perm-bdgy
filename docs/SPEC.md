# 技术规格与数据契约（`docs/SPEC.md`）

## 1. 模块边界与有向无环依赖（DAG）

`railway_signal_rag` 采用 7 个物理隔离的功能子包，各子包仅通过 `contracts.py` 与 `service.py`（由 `__init__.py` 导出）对外暴露显式数据契约与公开方法；兄弟模块之间不互穿私有实现文件，由顶层编排层 `pipeline.py` 串联完整链路：

- `interlock_turn_parser`（无上游业务依赖）：输入 `TurnUtterance` 序列，输出 `ResolvedFaultQuery`（含 `TextSpan` 原始字符区间 `[char_start, char_end)` 与 UTF-8 字节区间 `[byte_start, byte_end)`）。
- `depot_acl_pruner`（无上游业务依赖）：输入 `DepotCredential` 与 `RuleClauseAccess` 列表，输出 `PruneReport`（含 `policy_epoch_hash` 与 `AclConflictRecord`）。
- `techrule_ttl_filter`（无上游业务依赖）：输入 `RuleRevisionRecord` 列表与 UTC 评估时刻 `as_of_utc`，输出 `TtlFilterResult`（含 `revision_epoch_hash` 与 `RevisionOverlapConflict`）。
- `signal_hybrid_ranker`（无上游业务依赖）：输入已裁剪且有效期的 `SignalCorpusDoc` 列表与 `RankingConfig`，输出 `HybridRankResponse`（含 `CalibrationAudit` 与 `ood_abstained`）。
- `relay_span_verifier`（无上游业务依赖）：输入 `GroundableClause` 与查询词元组，输出 `TroubleshootingBasisSheet`（含逐句 `VerifiedCitation` 与 `SpanMismatchDiagnostic`）。
- `rail_rule_versioner`（仅依赖 `core/signal_db.py`）：在 SQLite WAL 中维护 `tech_rules` 与 `acl_policies` 的 `row_version` 乐观锁与纪元快照 `PolicyEpochSnapshot`；并提供成批换版 `VersionSwitchBatch`：批次台账 `rule_switch_batches`/`rule_switch_batch_items`、追加式修订账本 `tech_rule_revisions`、同批互引连通组原子裁定、`batch_id` 幂等发布与固定快照回读。
- `signal_rag_journal`（仅依赖 `core/signal_db.py`）：持久化 `BasisSheetAuditRecord` 与 `InvalidationAuditRecord`，提供一致性对账与原子 JSON 清单导出。

## 2. 核心数学公式与数值容限

1. **NFKC 精确字符与 UTF-8 字节偏移映射**：
   对原串每个 Unicode 码位 $c_i$ 记录前缀 UTF-8 字节累计偏移 $B[i] = \sum_{j < i} |\text{utf8}(c_j)|$。规范化切片 $[n_s, n_e)$ 通过映射表还原至 $[i_s, i_e)$ 及字节区间 $[B[i_s], B[i_e])$，满足：
   $$\text{raw}[i_s:i_e] \equiv \text{raw\_bytes}[B[i_s]:B[i_e]].\text{decode}(\text{"utf-8"})$$

2. **站段 ACL 确定性优先级裁决**：
   对同一条文匹配的所有规则按元组 $(-\text{priority}, -\text{specificity}, \text{rule\_id})$ 排序，并在有效优先级冲突（$\text{priority}_{\text{deny}} \ge \text{priority}_{\text{allow}}$）时执行 `DENY` 覆写 `ALLOW`，同时强制条款域边界隔离（非 `ALL` 域必须与凭证局/段/线别一致且 `clause_rank <= cred_rank`）。

3. **技规半开区间与重叠仲裁**：
   条文在评估时刻 $t$ 有效当且仅当 $\text{status} = \text{ACTIVE}$、$t \ge \text{effective\_from}$ 且（$\text{effective\_to} = \text{None}$ 或 $t < \text{effective\_to}$）。同族活跃条文若满足 $\max(s_a, s_b) < \min(e_a, e_b)$ 则记为 `ERR_REVISION_OVERLAP` 并保留高修订号版本。

4. **混合检索 RRF / Z-Score 融合与 IPS 位置纠偏**：
   - RRF 模式：$\text{score}_{\text{rrf}}(d) = w_{\text{bm25}}\frac{1}{k + r_{\text{bm25}}(d)} + w_{\text{dense}}\frac{1}{k + r_{\text{dense}}(d)}$，对任意正定缩放 $\alpha \cdot \text{BM25}(d)$（$\alpha > 0$）保持排序严格不变。
   - Z-Score 模式：$z(x) = \text{clip}\!\left(\frac{x - \mu}{\max(\sigma, 10^{-12})}, -c, c\right)$。
   - IPS 纠偏：$\text{propensity}(r) = \max(p_{\min}, r^{-\eta})$，$w_{\text{ips}} = 1 / \text{propensity}(r)$，并通过相关性门控因子缩放历史点击增益，避免高曝光无关文档反超主题命中条款。

5. **数值稳定 LogSumExp、温度缩放与 ECE**：
   $$\text{LogSumExp}(x) = m + \log \sum_i \exp(x_i - m), \quad m = \max_i x_i$$
   $$p_i(T) = \frac{\exp(x_i / T - \text{LogSumExp}(x / T))}{\sum_j \exp(x_j / T - \text{LogSumExp}(x / T))}$$
   在极端输入 $x \in [-800, +800]$ 下相对 `decimal.Decimal`（精度 80 位）参考基线绝对误差小于 $10^{-6}$。
   期望校准误差（ECE）：$\text{ECE} = \sum_{b=1}^{B} \frac{|B_b|}{N} |\text{acc}(B_b) - \text{conf}(B_b)|$。

6. **OOD 拒识门限**：
   仅统计信息量词（双字切分及技术编码）词法重叠度 $\text{max\_lex}$ 与 64 维特征哈希余弦 $\text{max\_cos}$；当 $\text{max\_lex} < \text{ood\_min\_lex\_overlap}$ 且（$\text{max\_cos} < \text{ood\_min\_cosine}$ 或 $\max \text{BM25} < 0.5$）时触发 `ERR_OOD_NON_SIGNAL_QUERY`，`ood_abstained=True` 并返回空候选集。

7. **成批换版的互引组原子裁定与幂等发布**：
   批次 $\mathcal B=\{i\}$ 中每条条文携带半开窗口 $[s_i,e_i)$ 与同批互引集合 $R_i$（显式 `cross_refs` 或原串中对同批 `rule_id`/`item_id` 的精确提及）。以批次内条文为顶点、互引关系为无向边求连通分量 $\mathcal G$（换版协调组）。评估时刻 $t$ 下条文窗口状态为：$t<s_i$ 为 `NOT_YET_EFFECTIVE`，$e_i\le t$ 为 `EXPIRED`，$e_i\le s_i$ 为 `MALFORMED_INTERVAL`，否则 `TIME_READY`。裁定规则：
   - 单条文独立组：窗口就绪即 `ACTIVATE`，否则 `HOLD`（各自时效原因码）。
   - 互引组：仅当组内**全部**成员 `TIME_READY` 时整组 `ACTIVATE`（`OK_BATCH_GROUP_COHERENT`）；任一支援配套条文未到生效日，则整组（含已到点的主条文）一律 `HOLD`，主条文原因码 `ERR_BATCH_COMPANION_NOT_EFFECTIVE` 并登记 `companion_rule_ids`，使排障依据单不可能出现“新 A 做法 + 旧 B 做法”的拼接。
   - 发布以 `batch_id` 为幂等键，在单个 `BEGIN IMMEDIATE` 事务内完成材料化 upsert、`tech_rule_revisions` 追加、批次台账与单次 `epoch_seq+1`；同 `batch_id` 重试（含发布超时后的重试或并发提交）返回首次存储的 `BatchPublishOutcome`（`idempotent_replay=True`，`OK_BATCH_IDEMPOTENT_REPLAY`），目录效果与 `row_version` 只生效一次；同 `batch_id` 不同载荷返回 `ERR_BATCH_ID_CONFLICT`。
   - 回读在单一 WAL 读事务内固定快照，将批次裁定视图（`ACTIVATE` 按 ACTIVE、`HOLD` 按 `SCHEDULED` 虚拟记录）与现行目录合并后再执行半开区间与同族重叠仲裁；`tech_rule_revisions` 为只追加账本，历史时刻 $t_h$ 按 $s\le t_h<e$ 过滤即可取回旧规原文，不受其后换版影响。

## 3. 退化样本与错误原因码表

| 原因码 | 触发模块 | 含义 |
|---|---|---|
| `ERR_EMPTY_TURN` | `interlock_turn_parser` | 空输入或空轮次列表 |
| `ERR_CONTROL_CHAR_ONLY` | `interlock_turn_parser` | 仅包含零宽/控制/空白字符 |
| `WARN_COREF_UNRESOLVED` | `interlock_turn_parser` | 出现指示代词但无合法前文设备实体 |
| `ACL_DENY_CONFLICT_OVERRIDE` | `depot_acl_pruner` | ALLOW 与 DENY 同优先级或更高优先级冲突时 DENY 胜出 |
| `ERR_REVISION_OVERLAP` | `techrule_ttl_filter` | 同族多个 ACTIVE 修订有效窗口存在交集 |
| `ERR_MALFORMED_INTERVAL` | `techrule_ttl_filter` | `effective_to <= effective_from` 非法时间窗 |
| `ERR_OOD_NON_SIGNAL_QUERY` | `signal_hybrid_ranker` | 分布外非信号规程查询，触发安全拒识 |
| `ERR_NO_AUTHORIZED_ACTIVE_CLAUSES` | `signal_hybrid_ranker` | ACL 与 TTL 裁剪后可用候选文档数为 0 |
| `ERR_UTF8_OFFSET_MISMATCH` | `relay_span_verifier` | 引文 UTF-8 字节区间与原串字符区间不一致 |
| `ERR_SPAN_HASH_MISMATCH` | `relay_span_verifier` | 引文内容或 SHA-256 摘要被篡改 |
| `ERR_ABOLISHED_CLAUSE_CITED` | `relay_span_verifier` | 试图引用非 ACTIVE 状态条文 |
| `ERR_STALE_VERSION` | `rail_rule_versioner` | SQLite WAL 乐观锁拒绝陈旧 `expected_version` 写入 |
| `ERR_BATCH_INVALID_ITEM` | `rail_rule_versioner.batch_switch` | 批次缺 `batch_id`/条文、`rule_id` 重复或时间窗非法，整批拒收 |
| `ERR_BATCH_ID_CONFLICT` | `rail_rule_versioner.batch_switch` | 同一 `batch_id` 以不同载荷重复提交 |
| `ERR_BATCH_COMPANION_NOT_EFFECTIVE` | `rail_rule_versioner.batch_switch` | 同批互引组内配套条文未到生效日，到点主条文随整组暂缓 |
| `OK_BATCH_PUBLISHED` / `OK_BATCH_IDEMPOTENT_REPLAY` | `rail_rule_versioner.batch_switch` | 批次首次原子提交 / 同批重试回放首次结果且不重复生效 |
| `OK_BATCH_GROUP_RELEASED` | `rail_rule_versioner.batch_switch` | 互引组全部到点后整组由 `SCHEDULED` 释放为 `ACTIVE` |
