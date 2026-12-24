---
name: requirement-pipeline
description: "多 agent 协同需求流水线运行入口 + 协作编排：仅在用户明确启动/继续流水线，或成员 agent 被分派到正在运行的流水线时，读取流水线协议与角色声明，执行 S0~S11、G1/G2、B0/B1 和项目扩展点。小需求改动、小 bug 修复、问答、按意图组队、多角色核验不加载本技能。"
---

# requirement-pipeline：流水线运行入口 + 协作编排

## 一、框架正文（必读）

本 skill 是流水线运行入口，加载后先读取以下文件；只使用当前宿主实际提供的文件读取能力：

| 文件 | 内容 |
|------|------|
| `.codebuddy/spec-engineering/pipeline/protocol.md` | 通用节点表（节点/类型/责任/产出/台账标记）、扩展点、流程规则 |
| `.codebuddy/agents/<role>.md` | 对应角色的 frontmatter（tools/skills 白名单）+ 红线；负责的节点见 protocol 节点表「责任角色」列 |

不要把角色说明中的 CodeBuddy `tools`、模型或 `allowedSkills` 字段当作 Cursor 的能力清单。只能调用当前宿主实际提供、且项目已配置的工具和技能。

若占位符已替换为 `（未配置）`，该能力不可调用。不得猜测工具名、模拟调用、编造查询结果或把未执行写成已完成。只能使用用户提供的材料和当前可用能力；缺少必需证据时暂停并请用户或人工补充。

## 二、agent 协作机制（通用规则）

成员状态、挂起队列和台账格式以 `protocol.md` §4 为唯一口径。跨宿主执行方式如下：

- **CodeBuddy**：pm 创建 `team-<change-id>` 团队，用 `task` 派工，成员通过 `send_message` 向 `main` 汇报。阶段末只关闭已启动且空闲的成员。
- **Cursor**：当前对话就是 pm，直接调用 `.cursor/agents/` 中同名子代理；不创建团队对象，不调用 CodeBuddy 的 `task`、`send_message` 或 `shutdown`。子代理返回结果视为汇报；pm 用当前宿主的文件能力核验落盘产物。
- **共同要求**：派工消息包含 change-id、输入文件、产物路径和完成标准。一个成员同一时刻最多有一个未完成任务；派工前检查台账，忙时排队。成员被终止时记录 `MEMBER: TERMINATED <role> <task-id>`，再按已落盘产物、可复用结论、未完成项派接续任务。具体状态和台账格式见 `protocol.md` §4。

阶段出口校验脚本：`.codebuddy/spec-engineering/pipeline/scripts/check-pipeline-artifacts.ps1`（用法见 `protocol.md`）。

## 三、按阶段协作流程

### S0 启动（pm）

1. 用户明确发起或继续流水线；已配置 `{{需求启动skill}}` 时可用它定位上下文，不要求用户必须经由该 skill。
2. 已配置 `{{需求单MCP}}` 时从需求系统读取父需求及适用的前后端子需求。未配置时只使用用户提供的需求编号或文件；不假称已读取。缺少材料时请用户补充。缺少某一端子需求时，先确认该端确实不在范围内，再在对应文件写明 `N/A` 和确认依据；没有确认不得自行判定不涉及。
3. 将来源原文转为纯文本，落盘 `requirement-parent.md` / `requirement-fe.md` / `requirement-be.md`。端侧内容只抄录有来源的口径；来源未区分端侧时不自行拆接口或验收标准，记录待澄清。某端只有经用户/指定审批人确认不在范围内，才标 `本端范围: N/A` 并附确认依据。
4. 仅当已确认有 UI 范围时整理截图并生成 requirement-assets/index.md。有完整素材记 AUTO；缺图由人工选择 SUPPLEMENT、FALLBACK 或 DESIGN。确认无 UI 范围时记 IMAGES: decision=NO_UI，并另写“依据: 用户确认无 UI 范围”。浏览器未配置时不得假称补采，只能用用户材料或请人工决定。
5. CodeBuddy 创建 `team-<change-id>` 团队；Cursor 不创建团队对象。台账写明宿主，例如 `TEAM: CodeBuddy team-<change-id> created` 或 `TEAM: Cursor; current conversation is pm; no team object`。
6. **基线按需使用**：S0 不自动重建图谱或 PRD。已有本地基线可读时，记录其来源和已知时效；缺失时先用可访问代码、需求和用户材料。只有用户明确要求刷新，或后续阶段确实缺少关键证据时，才在当前宿主具备能力的前提下运行同步；否则标明限制并请人工补充。
7. 需求系统已配置且有权限时才流转状态；未配置或无权限时记录未执行原因，不声称已流转。
8. 需求系统已配置且可写时才评论留痕；未配置或无写权限时记录“未执行”及原因，不声称已评论。
9. 写入 `pipeline-log.md`，包含 `TEAM:`、`ISSUE:` 和 `IMAGES:` 三行。`ISSUE:` 记录实际需求系统/来源，或记 `UNCONFIGURED` 并说明使用的用户材料及人工确认；不能伪造系统名、编号、流转或评论结果。

**完成条件**：三份 requirement 无 HTML 残留；适用范围有来源，`N/A` 有确认依据；IMAGES 决策已记录；宿主对应的组队处理已记入台账。
产物见 `protocol.md` 节点表 `S0`。

### S1 需求分析（requirement-analyst）

1. pm spawn analyst，**派工含：change-id、输入文件清单（requirement-parent/be/fe.md、requirement-assets/index.md）、产物路径（clarification.md）、完成标准（歧义清零）**。
2. 当前宿主确实提供 openspec-explore 时才调用；否则依据用户材料和可访问文件分析。歧义通过 pm 向用户/人工澄清，缺少来源事实时标为待确认。功能名称或页面文本客户无法理解时，按 `QUA-205`、`QUA-206` 列入澄清，不改写原文充作已理解。
3. 图谱 skill 已配置时查询需求涉及的模块/接口；未配置时只查可访问源码，并记录无法确认的边界。
4. PRD 查询 skill 已配置时查询存量页面/字段/交互；未配置时只查可访问的产品文档和代码。结论及来源落入 clarification.md「现状理解」章节，不得声称读取了不可访问的资料。
5. analyst 按 .codebuddy/skills/requirement-artifact/SKILL.md 的格式规范输出澄清报告 clarification.md；Cursor 直接读取该文件，CodeBuddy 只有在宿主实际支持时才调用 skill。
6. 仅当 UI 范围适用且素材不足时补采交互态。浏览器能力已配置且当前宿主可用时才调用；否则请用户补充素材或标记待确认。IMAGES 为 DESIGN 时不补采、不补画，页面视觉交给 S10。
7. 宿主提供并可调用 validate-artifacts 时才运行；否则使用当前可用的检查脚本或逐项核对格式。未实际检查不得声称校验通过。核验后汇报 pm。

**完成条件**：歧义已澄清；有 UI 范围时视觉素材覆盖矩阵无缺口（`DESIGN` 的缺口留到 S10）；`NO_UI` 时明确记录无 UI 范围。禁止为填满矩阵臆造页面或素材。
产物见 `protocol.md` 节点表 `S1`。

### S10 UI 页面设计（ui-designer）

1. pm spawn ui-designer，**派工含：change-id、输入文件清单（clarification.md、requirement-fe.md、requirement-assets/index.md）、产物路径（ui-design.md）、完成标准（已提供 UI 则跳过设计，未提供则覆盖澄清中的全部页面）**。
2. 读 `IMAGES:` 决策。`NO_UI`：按 `design-artifact` 落 `ui-design.md`，标记 `UI-DESIGN: SKIP` 并写明人工确认的无 UI 范围。`AUTO` / `SUPPLEMENT` / `FALLBACK`：确认素材覆盖澄清中的页面，标记 `UI-DESIGN: SKIP` 并写明素材锚点，不新设计页面。素材盖不住时不改决策、不补画页面，汇报 pm 转人工。
3. `DESIGN`：PRD 查询和 UI 规范 skill 已配置时才调用；否则基于现有素材与项目内可访问的规范设计。每个页面写布局、关键元素、空/加载/错误/正常状态和文案；文案按 `QUA-206` 写清含义。证据不足的设计决策标待确认，不要假称复用存量模式。
4. 汇报 pm。

**完成条件**：`NO_UI` 时有明确依据的 `SKIP`；其他 `SKIP` 有完整素材锚点；`DESIGNED` 时每个页面含布局、关键元素、状态、文案。
产物见 `protocol.md` 节点表 `S10`。

### S2 需求设计（requirement-designer）

1. pm spawn designer，**派工含：change-id、输入文件清单（clarification.md、视觉素材、ui-design.md）、产物路径（proposal.md、specs/、ui-baseline.md）、完成标准（specs 覆盖已确认的适用行为）**。
2. PRD 查询 skill 已配置时查询存量交互与业务规则；未配置时只依据可访问的产品文档和代码。已确认可复用的口径及来源落入 specs/「复用存量规则」章节；未知项标待确认，不得猜测。
3. 当前宿主提供 openspec-propose 时才调用；否则用批准的需求材料和可用文件工具编写 proposal.md 与 specs/，来源不足时标待澄清，不得补造事实。功能名称、说明和验收描述按 `QUA-205` 写清；页面文案按 `QUA-206` 写清。
4. 按 .codebuddy/skills/design-artifact/SKILL.md 的格式规范输出 ui-baseline.md；Cursor 直接读取该文件，CodeBuddy 只有在宿主实际支持时才调用 skill。用户/指定审批人确认无 UI 范围时写 UI: N/A 与确认依据，不生成页面矩阵。
5. 汇报 pm。

**完成条件**：specs 覆盖已确认的适用行为；ui-baseline 有适用页面矩阵，或有依据明确的 `UI: N/A`；视觉来源与 S10 标记一致。
产物见 `protocol.md` 节点表 `S2`。

### G1 需求基线冻结（人工门禁）

1. pm 转呈 proposal + specs + ui-baseline 给人工。
2. 人工判定需求准确性、行为规格覆盖、视觉规格对齐，以及功能名称、说明和页面文案客户能否看懂（`QUA-205`、`QUA-206`）。
3. 结论落 `pipeline-log.md`（`GATE-1: PASS` 或 `GATE-1: REJECT`），紧跟 `人工答复(原文): "..."`。只记录用户/指定审批人的原话；未收到答复时不得写 PASS。标记名以节点表「台账标记」列为准，不写 `G1:`。

**完成条件**：用户/指定审批人明确通过；`pipeline-log.md` 紧跟 `GATE-1: PASS` 记录 `人工答复(原文): "..."`。未收到明确答复时保持 BLOCKED。
产物见 `protocol.md` 节点表 `G1`。

### S3 技术方案设计（solution-architect）

1. pm spawn architect，**派工含：change-id、输入文件清单（proposal/specs、ui-baseline）、产物路径（design/、tasks.md、api-contract/、schema/）、完成标准（适用项与已批准规格一致，未适用项有明确理由）**。
2. architect 读取当前可访问的 tech-design 规约与项目画像；不可读取的工具或技能不得假称已调用。
3. 已配置 `{{图谱skill}}` 时用其辅助影响分析；未配置时只查可访问的源码和文档。结论必须附来源，证据不足列为待确认。
4. 已配置 `{{PRD查询skill}}` 时用其核对存量业务；未配置时只使用可读取的 PRD、需求和代码，不得假称查过。
5. 按可访问的 tech-design-format 与 design-artifact 规约产出 design/ 和 tasks.md。仅有数据库变更时在 schema/ 放 SQL；没有数据库变更时写 schema/README.md，含 SCHEMA: N/A 与依据。缺少必要规约或来源时暂停并请求补充。
6. 仅当 API/接口在本次范围内时产出接口契约，字段事实必须引用代码、现有契约或已确认需求来源；不能从命名猜字段、枚举、精度或错误码。没有 API 变更时写 api-contract/README.md，含 API-CONTRACT: N/A 与依据。需要核对契约字段但来源证据不可用时暂停并请人工补充；已有依据确认 N/A 时无需强行调图谱。

7. **可行性预评估 + 字段可得性核查（强制红线）**：architect 对高风险字段（涉 MQ 异步 / 事务边界 / 分页+复杂过滤 / 外部调用 / 框架特殊行为）逐字段核查「当前运行链路里是否可得」，产出 `design/feasibility.md`（高风险字段表 + 逐字段结论 + 待人工确认清单）；结论分「可得 / 待人工确认」，待人工确认的上报 pm 转人工，禁自行拍板。同时契约响应字段标「来源链路」（同步 / 事务内 / 异步 / MQ 后），异步字段附可得证据。

**完成条件**：适用的契约与 specs 一致且有来源锚点；不适用的 API/DDL 项有明确 N/A 依据；重点方法和 feasibility.md 结论齐备。
产物见 `protocol.md` 节点表 `S3`。

### G2 技术方案与契约冻结（人工门禁）

1. pm 转呈 design/ + api-contract/ + schema/ 给人工。
2. 人工判定：适用的契约字段完整、与 specs 一致、DDL 合规、AC 覆盖；不适用的 API/DDL 有依据明确的 N/A；语义口径、字段链路和 feasibility.md 结论齐备，无「待人工确认」悬空。人工确认结论只能来自用户/指定审批人，不得由 agent 代写或推断。
3. 结论落 `pipeline-log.md`（`GATE-2: PASS` 或 `GATE-2: REJECT`），紧跟 `人工答复(原文): "..."`。只记录用户/指定审批人的原话；未收到答复时不得写 PASS。标记名以节点表「台账标记」列为准，不写 `G2:`。

**完成条件**：用户/指定审批人明确通过；`pipeline-log.md` 紧跟 `GATE-2: PASS` 记录 `人工答复(原文): "..."`。未收到明确答复时保持 BLOCKED。
产物见 `protocol.md` 节点表 `G2`。

### B0 mocks 生成（solution-architect 回场）

1. G2（契约冻结）PASS 后，pm 回调 architect 回场。
2. 前端需要在真实接口可用前开发或需要固定样例时，architect 按 `design-artifact` skill 生成 `mocks/`，字段引用已冻结契约。否则写 `mocks/README.md`，含 `MOCKS: N/A` 与 `依据:`；不得为过门禁伪造接口样例。

**完成条件**：适用 mocks 逐接口齐备且字段与契约一致；无需 mocks 时有依据明确的 N/A。
产物见 `protocol.md` 节点表 `B0`。

### S4 并行开发（backend-developer + frontend-developer）

1. pm 并行 spawn 双 developer，**派工含：change-id、输入文件清单（design/、api-contract/、mocks/）、产物路径（后端代码 + be-implementation.md / 前端代码 + frontend-contract-check.md + ui-mapping.md）、完成标准（契约比对零误差 / 契约映射一致）**。
2. 仅后端在范围内时派 backend-developer 实现；openspec-apply-change 只有当前宿主确实提供时才调用，否则使用可用的代码编辑能力。没有后端变更时在 be-implementation.md 写 N/A 和依据。不得为了匹配示例生成无关 SQL/DDL。
3. 仅前端在范围内时派 frontend-developer 实现；openspec-apply-change 只有当前宿主确实提供时才调用，否则使用可用的代码编辑能力。已配置且当前可用的 UI/工程基线 skill 才调用；没有前端变更时在对应产物写 N/A 和依据。
4. **撞契约问题处理**：双 developer 实现中撞契约问题（字段不可得 / 语义空白 / 契约错）→ 停止**该接口**开发 → 落「契约变更请求」（变更点 + 归因 + 影响面 + 建议等级）→ 交 pm 分级路由（L0/L1/L2，见 protocol.md §3）→ **人工决策后** architect 改契约 → 增量返工（只重做影响面清单内的接口/字段，不全量回退）。
5. 按 .codebuddy/skills/delivery-artifact/SKILL.md 的格式规范输出 be-implementation.md、frontend-contract-check.md 和 ui-mapping.md；Cursor 直接读取文件，CodeBuddy 只有在宿主实际支持时才调用 skill。
6. 双 Ready 后汇报 pm。

**完成条件**：适用端 Ready；不适用端的产物写明 N/A 和依据。
产物见 `protocol.md` 节点表 `S4`。

### @post-dev 扩展点（画像注册，可多次声明）

项目特有节点挂载处。支持多次声明 + 优先级（数字越小越先、同挂载点串行）。扩展节点定义（责任角色/产物/门禁）见画像 `pipeline.md` §一 注册表，节点内流程见 §三。

### S5 测试（qa-tester）

1. pm spawn qa-tester（回场），派工含 change-id、输入文件、产物路径和完成标准：记录真实执行结果；环境或证据不可用时写 BLOCKED，不得为满足 Pass 目标编造结果。
2. 后端启动 skill 已配置时按画像启动；未配置时只用画像中明确可用的启动方式。没有可用方式时记录 BLOCKED 并请人工提供，不得假称已启动。
3. 阻塞待人工提供测试环境 + 请求头。
4. 接口测试 skill 已配置时才调用；否则使用当前可用的测试方式。契约或测试环境缺失时记录 BLOCKED，不得生成虚构响应或 Pass 结果。
5. 按 .codebuddy/skills/verification-artifact/SKILL.md 的格式规范输出 verification.md；Pass 后 pm 才能推进，BLOCKED 时停在本阶段。

**完成条件**：verification.md = Pass。
产物见 `protocol.md` 节点表 `S5`。

### S6 审查（backend-code-reviewer + frontend-reviewer）

1. 按代码改动范围并行派 reviewer：有后端改动才派 backend-code-reviewer，有前端改动才派 frontend-reviewer。派工含 change-id、输入文件、产物路径和完成标准（🔴 清零）。
2. 有后端改动时，backend-code-reviewer 按 review-acceptance-artifact 规范审查。技术规范、图谱和 PRD skill 已配置且当前可用时才查询；否则只依据可访问的规约、代码和文档，并标明证据范围。
3. 有前端改动时，frontend-reviewer 按 review-acceptance-artifact 规范审查。UI 规范、图谱和 PRD skill 已配置且当前可用时才查询；否则只依据可访问的规约、代码、需求素材和文档，并标明证据范围。
4. 缺陷直派对应 developer 修复，复审循环至 🔴 清零。

**完成条件**：所有有代码改动的端审查完成且 🔴 清零；没有改动的端跳过审查，不生成无依据的审查结论。
产物见 `protocol.md` 节点表 `S6`。

### B1 DML 回填（solution-architect 回场）

1. **S5 后端测试 + S6 代码审查双通过后**，pm 回调 architect 回场。
2. architect 读已通过代码，提炼各接口最终 DML，**每条带代码来源锚点**（如 `XxxMapper.xml#selectByCondition`）。
3. architect 回填 `design/<接口>.md` 的 DML 章节（只增不改，S3 冻结的其他内容不可动）。
4. 汇报 pm 后关停。

**完成条件**：无「待回填」+ 每条带来源锚点。
产物见 `protocol.md` 节点表 `B1`。

### @post-review 扩展点（画像注册，可多次声明）

项目特有节点挂载处。支持多次声明 + 优先级。扩展节点定义（责任角色/产物/门禁）见画像 `pipeline.md` §一 注册表，节点内流程见 §三。

### S7 联调（integration-tester）

1. pm spawn integration-tester，**派工含：change-id、输入文件清单（api-contract/、联调入口）、产物路径（verification-integration.md）、完成标准（适用接口逐项对接；不适用项有依据）**。
2. 联调 skill 已配置时才调用；未配置时按画像明确的步骤执行。没有可用入口或环境时记录 BLOCKED，不得假称联调成功。
3. 逐接口对接真实后端，核对请求/响应与契约一致。
4. 按 .codebuddy/skills/verification-artifact/SKILL.md 的格式规范输出 verification-integration.md。

**完成条件**：适用接口对接一致；没有跨端/跨服务接口时在 `verification-integration.md` 写明 N/A 和依据。
产物见 `protocol.md` 节点表 `S7`。

### @post-integration 扩展点（画像注册，可多次声明）

项目特有节点挂载处。支持多次声明 + 优先级。扩展节点定义（责任角色/产物/门禁）见画像 `pipeline.md` §一 注册表，节点内流程见 §三。本扩展点在 S11 验收之前。

### S11 产品与 UI 验收（product-acceptor + ui-designer）

1. S5 测试、S6 审查、S7 联调都通过，且扩展节点完成后，pm 并行派 product-acceptor 与 ui-designer（回场）。产品行为适用时需有证据支持 Pass；只有用户/指定审批人确认本次没有面向使用者的产品行为时才接受产品验收 N/A。UI 适用时需有页面证据支持 Pass，无 UI 范围时接受用户确认的 N/A。
2. product-acceptor 用当前可访问的只读证据核对交付行为，并按 review-acceptance-artifact §5 验收。浏览器能力已配置且当前宿主可用时才观察页面；证据不足记待澄清或 BLOCKED。
3. ui-designer 按 ui-baseline 核对适用页面；浏览器能力已配置且当前宿主可用时才观察。无 UI 范围时 acceptance-ui.md 写 UI验收：N/A 和“依据: 用户确认无 UI 范围”，不得编造页面观察。
4. 任一结论为 Reject：实现偏差直派对应 developer 修复后复验；需求口径问题走基线变更（直发 requirement-designer）；设计稿本身错误且标记为 `UI-DESIGN: DESIGNED` 时，ui-designer 先改 ui-design.md，requirement-designer 再增量改 ui-baseline，frontend-developer 按新基线改页面。尺度不通过不得改判 Pass。复验至双 Pass。
5. 汇报 pm。

**完成条件**：适用的产品行为验收有证据并通过；用户确认没有面向使用者的产品行为时写有依据的 N/A。UI 范围适用时 UI 验收通过且有页面证据，无 UI 范围时写用户确认的 N/A。只复述规格不算验收。
产物见 `protocol.md` 节点表 `S11`。

### S8 归档文档（doc-iterator）

1. pm spawn doc-iterator，**派工含：change-id、输入文件清单（api-contract/、change 目录）、产物路径（api-documentation/、change-log.md，以及已配置且适用的知识库）、完成标准（change 内文档齐备；已执行的知识库同步通过校验）**。
2. 按可访问的 api-documentation-standards 规约产出接口文档（按服务拆分）。
3. 图谱 skill 已配置时才产出变更影响面清单；未配置时基于可访问的源码、文档列出已核查范围和限制，不得声称查询过图谱。
4. 按 .codebuddy/skills/archive-artifact/SKILL.md 的格式规范产出 change-log.md 变更报告（含变更影响面）。
5. 图谱/PRD 查询和同步 skill 已配置且本次存在对应变更时才调用；未配置或不适用时记录未执行及原因，不得声称知识库已刷新或编造知识条目。

**完成条件**：change 目录内 `api-documentation/` 与 `change-log.md` 齐备；已配置且适用的知识库同步通过校验，其他情况记录未执行及原因。出口脚本只验 change 目录内产物。
产物见 `protocol.md` 节点表 `S8`。

### S9 归档解散（pm）

1. pm 校验归档门禁（tasks 两组 Completed + 有改动端审查清零 + verification/verification-integration 双 Pass + 产品验收 Pass + UI 适用时 Pass 或有依据的 N/A + 门禁齐备 + DML 已回填）。
2. 当前宿主提供 openspec-archive-change 且归档目标可用时才调用；否则记录未归档原因并暂停，不得假称已归档。
3. 需求系统配置且具备写权限时才流转“待测试”并附变更报告；否则在 pipeline-log.md 记录未执行原因，不得声称已流转。
4. 复盘（retrospective.md）。
5. CodeBuddy 按宿主能力结束已启动成员并销毁团队；Cursor 不创建团队对象，只记录实际启动和完成的子代理，不声称执行了团队销毁。

**完成条件**：归档门禁全过 + 团队销毁。
产物见 `protocol.md` 节点表 `S9`。
