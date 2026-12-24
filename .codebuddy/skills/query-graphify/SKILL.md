---
name: query-graphify
description: 代码图谱查询与影响分析 skill（读侧）：从 graphify 分层图谱（工作区根 graphify-out/merged-graph.json 与 semantics.json）查询代码结构与依赖关系，产出影响分析结论。供 requirement-analyst（S1 需求分析理解现状）、solution-architect（S3 技术方案影响分析与契约业务事实核查）、backend-code-reviewer 与 frontend-reviewer（S6 影响面审查）、doc-iterator（S8 变更影响面清单）使用。该 skill 应在需要理解现有代码模块/接口/表的现状、追踪跨模块/跨仓调用链、评估改动影响面、定位字段来源时使用。触发词：影响分析、代码图谱查询、依赖关系、调用链、跨仓调用、query-graphify、graphify 查询。
---

# query-graphify：代码图谱查询与影响分析（读侧）

## 1. 职责与定位

读侧 skill：从分层图谱查询代码结构与依赖，产出影响分析结论。**只读，不落独立产物**——结论以消息汇报，由调用方写入各自产物章节（S1 `clarification.md` / S3 `design/` / S6 `reviews/` / S8 `change-log.md`）。

图谱的独占价值是**跨模块影响面**：grep/lsp 只能答"谁引用了 X"（点状），图谱能答"改 X 牵连哪些功能域、跨仓调用链怎么走、高耦合风险点在哪"（面状）。凡不需要这两者的场景，退回 lsp/grep 读代码，不硬套图谱。

## 2. 触发时机

| 阶段 | 调用者 | 用途 |
|------|--------|------|
| S1 需求分析 | requirement-analyst | 理解需求触及的现有模块现状，让澄清提问更精准 |
| S3 技术方案 | solution-architect | 影响分析 + 契约业务事实核查定位「字段→类→表」 |
| S6 审查 | backend/frontend-code-reviewer | 影响面审查（代码写得对，但改了别家依赖的地基） |
| S8 归档 | doc-iterator | 产出变更影响面清单进 `change-log.md` |

## 3. 前置检查

- merged-graph.json 不存在或不可读时，报告图谱不可用，退回当前可读源码的搜索/LSP；只有用户明确要求刷新，或已批准阶段确实缺少关键证据时才运行同步。替代来源仍不足时请人工补充。
- graphify CLI 不可用时，报告工具不可用并退回源码搜索/LSP，不得编造命令输出。图谱没有可核实的版本锚点时，明确写「图谱新鲜度未知」，关键结论要回查当前源码；只引用实际查到的图节点、边和文件位置，不得虚构版本号或“最新变更”。

## 4. 查询工作流（四级，顺序固定）

1. **读报告定社区**：读 `graphify-out/GRAPH_REPORT.md` 定位功能域（社区）与 god nodes（高耦合节点）。
2. **按意图选手段**：按 §5 映射表选查询命令。
3. **产出影响分析结论**：格式见 `references/query-commands.md` §二。
4. **汇报调用方**：结论经 `send_message` 汇报 main，并由调用方写入各自产物章节。

## 5. 查询意图 → 手段映射

| 查询意图 | 手段 |
|---------|------|
| 「X 功能在哪实现」 | `graphify query "..." --graph {merged}` |
| 「改 A 影响哪些模块」 | `graphify path "A" "B" --graph {merged}` + `graphify explain "A" --graph {merged}` |
| 「X 节点是什么 / 连了谁」 | `graphify explain "X" --graph {merged}` |
| 「跨仓调用链」 | 读 `semantics.json` 跨仓边 + `graphify path` |
| 「高耦合风险点」 | 读 `GRAPH_REPORT.md` god nodes |
| 「字段/枚举在哪定义」 | `graphify query` 定位节点后 `read_file` 精读源码 |

> `{merged}` = `graphify-out/merged-graph.json`。**所有 `graphify` 命令必须带 `--graph` 指向总图谱**——默认读的是 `graphify-out/graph.json`，不是合并图。命令速查与参数见 `references/query-commands.md` §一。

## 6. 输出规范

影响分析结论的字段结构与各调用方产物章节样张，见 `references/query-commands.md` §二。

## 7. 红线

1. **只读**：禁止修改 `graphify-out/` 下任何文件。
2. **标注新鲜度**：有可核实的快照版本/本地 HEAD 时引用它；没有时明确标「图谱新鲜度未知」并回查当前源码，禁止编造版本号或把旧图谱当现状。
3. **结论带依据**：影响分析须引用图谱节点/边/社区，禁止凭训练知识编影响面。
4. **查不到就退回**：图谱查不到或失效时，退回 lsp/grep 读代码，不硬套图谱。
