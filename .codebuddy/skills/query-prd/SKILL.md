---
name: query-prd
description: PRD 查询与现状理解 skill（读侧）：从 prd/ 目录（README.md 总览 + pages/ 逐页文档 + appendix/ 附录资产）查询产品需求现状，产出「现状理解」结论。供 requirement-analyst（S1）、requirement-designer（S2）、ui-designer（S10 对齐存量页面）、solution-architect（S3）、backend/frontend-reviewer（S6）、product-acceptor 与 ui-designer（S11 验收对照存量）、doc-iterator（S8）使用。该 skill 应在需要理解现有页面/字段/交互/枚举/存量接口的产品视角现状、让澄清提问精准、对齐存量设计、核查业务语义时使用。触发词：PRD 查询、现状理解、存量功能、页面现状、query-prd。
---

# query-prd：PRD 查询与现状理解（读侧）

## 1. 职责与定位

读侧 skill：从 `prd/` 查产品需求现状，产出「现状理解」结论。**只读，不落独立产物**——结论以消息汇报，由调用方写入各自产物章节。

PRD 的独占价值是**产品视角的业务语言描述**（页面用途、字段业务含义、交互行为、业务规则），区别于图谱的「技术影响面」和契约的「接口字段」。凡只需要技术细节（字段类型、调用链、表结构），退回图谱/代码，不硬套 PRD。

`prd/` 是有来源支持的**当前实现现状参考**，不是已批准需求或产品目标；不得用它证明当前实现就是正确预期。与已确认需求或冻结契约冲突时，分别记录现状与目标并上报澄清。接口字段只在 `api-contract/`（本次 change）与 `appendix/api-inventory.md`（存量）各存一份，页面「依赖接口」章节只写锚点引用、绝不复制字段。

## 2. 触发时机

| 阶段 | 调用者 | 用途 | 结论落点 |
|------|--------|------|---------|
| S1 需求分析 | requirement-analyst | 现状理解 + 需求涉及模块/存量页面判断，让澄清精准 | clarification.md「现状理解」 |
| S2 需求设计 | requirement-designer | 对齐存量交互 + 复用业务规则 + ui-baseline 对照 | specs/、proposal.md、ui-baseline.md |
| S3 技术方案 | solution-architect | 业务语义核查 + 存量接口复用判断 | design/architecture.md |
| S6 审查 | backend/frontend-reviewer | 业务一致性审查（前端交互/后端业务规则） | reviews/ |
| S10 UI 页面设计 | ui-designer | 未提供 UI 时对齐存量页面交互，避免新页面和存量冲突 | ui-design.md |
| S11 验收 | product-acceptor、ui-designer | 对照存量同级功能，供 S11 验收尺度判断新操作是否更简陋，并区分偏差属于本次规格还是打到存量 | acceptance-product.md、acceptance-ui.md |
| S8 归档 | doc-iterator | 同步前读现状，确定增量范围 | change-log.md + sync-update-prd 前置输入 |

## 3. 前置检查

- prd/README.md 不存在或不可读时，报告 PRD 不可用，退回当前可读需求、源码和用户材料；不要自动触发全量同步。缺少必要产品语义时列为待澄清。
- PRD 可能滞后（同步在 S8 归档）：**涉及本次 change 的接口字段，一律以冻结契约 `api-contract/` 为准**，PRD 描述标注「滞后」。
- 发现 prd/ 结构损坏时，报告具体缺失文件/章节并暂停 PRD 查询；只有用户明确要求时才运行同步修复，不硬读残缺 PRD。

## 4. 查询工作流（顺序固定）

1. 读 `prd/README.md`，定位需求涉及的模块与页面。
2. 按 §5 映射表选落点，读对应文件。
3. 产出「现状理解」结论（格式见 `references/query-guide.md`）。
4. 汇报调用方：CodeBuddy 宿主提供 send_message 时才调用；Cursor 将结果直接返回当前对话。结论须附 PRD 文件/章节来源。

## 5. 查询意图 → 落点映射

| 查询意图 | 落点 |
|---------|------|
| 某功能/页面现在长什么样、怎么交互 | `prd/pages/<页>.md` |
| 某接口的存量定义 | `prd/appendix/api-inventory.md` |
| 某状态码/枚举的业务含义 | `prd/appendix/enum-dictionary.md` |
| 页面间怎么跳转 | `prd/appendix/page-relationships.md` |
| 系统模块划分 / 页面清单 | `prd/README.md` |

## 6. 输出规范

「现状理解」结论的字段结构与分调用方样张，见 `references/query-guide.md`。要点：现状描述带 PRD 依据（文件/章节锚点），不明确处列为「待澄清」，禁止凭空补现状。

## 7. 红线

1. **只读**：禁止修改 `prd/` 下任何文件。
2. **契约优先**：涉及本次 change 的接口字段以 `api-contract/` 为准，PRD 描述必须标注「滞后」。
3. **结论带依据**：现状描述须引用 `prd/` 具体文件/锚点，禁止凭训练知识编现状。
4. **查不到就退回**：PRD 缺失或滞后时，退回契约/图谱/代码（lsp/grep），不硬套 PRD。
5. **不越界进执行层**：本 skill 不服务于 S4 开发 / S5 测试 / S7 联调——那些环节契约与图谱已是真相源。
