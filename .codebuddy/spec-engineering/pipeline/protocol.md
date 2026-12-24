# 通用需求流水线协议（harness）

> 本协议是流水线**协作编排**的唯一真相源：通用节点（id/类型/责任/产出/台账标记）、扩展点、流程规则。角色静态定义见 `.codebuddy/agents/*.md`；项目取值见项目画像、项目规则见 `.codebuddy/rules/project/`（覆盖/扩展通用规则，总则与三级定义见 `.codebuddy/rules/core.md`）；各节点的步骤与完成条件见 `requirement-pipeline` SKILL。
> CodeBuddy 团队中的 `main` 即 pm。Cursor 中当前对话就是 pm，不创建团队对象；宿主操作见 `requirement-pipeline` SKILL §二。

## 1. 通用节点（唯一节点事实源）

<!-- NODES:BEGIN -->
| 节点 | 类型 | 责任角色 | 产出 | 台账标记 |
|------|------|---------|------|---------|
| S0 | S | pm | requirement-parent.md、requirement-be.md、requirement-fe.md、requirement-assets/、pipeline-log.md、members-status.md | TEAM/ISSUE/IMAGES |
| S1 | S | requirement-analyst | clarification.md | — |
| S10 | S | ui-designer | ui-design.md | — |
| S2 | S | requirement-designer | proposal.md、specs/、ui-baseline.md | — |
| G1 | G | 人工 | requirement-baseline-freeze.md | GATE-1 |
| S3 | S | solution-architect | design/、tasks.md、api-contract/、schema/ | — |
| G2 | G | 人工 | contract-tech-freeze.md | GATE-2 |
| B0 | B | solution-architect | mocks/ | — |
| S4 | S | backend-developer、frontend-developer | be-implementation.md、frontend-contract-check.md、ui-mapping.md | — |
| S5 | S | qa-tester | verification.md | — |
| S6 | S | backend-code-reviewer、frontend-reviewer | reviews/ | — |
| B1 | B | solution-architect | design/（DML 回填） | — |
| S7 | S | integration-tester | verification-integration.md | — |
| S11 | S | product-acceptor、ui-designer | acceptance-product.md、acceptance-ui.md | — |
| S8 | S | doc-iterator | api-documentation/、change-log.md、已配置且适用的图谱/PRD | — |
| S9 | S | pm | retrospective.md、归档 | ARCHIVE |
<!-- NODES:END -->

> 类型：`S`=阶段、`G`=人工门禁、`B`=回场。责任角色可多值（顿号分隔）。执行顺序以表中行序为准。`S10`、`S11` 是后增稳定键，不改已有编号。
> 「产出」列是 change 目录产物（`.md` 文件 + `*/` 目录），校验脚本据此派生产物白名单 + 出口校验；代码类产出不落 change，不在此列。
> 各节点的**步骤与完成条件**见 `requirement-pipeline` SKILL，不在此复制。
> 可选产物不适用时写明确的 `N/A` 标记和依据；没有来源或人工确认，不得臆造需求、接口、DDL、mock、页面或测试结果来填满产物。

## 2. 扩展点

通用节点序列上的**画像挂载插槽**，支持多次声明 + 优先级（画像 `pipeline.md` §一 注册表声明，数字越小越先、同挂载点串行）。扩展节点的流程见画像 `pipeline.md` §三。

| 扩展点 | 位置（锚定前驱节点） |
|--------|---------------------|
| `@post-dev` | S4 后、S5 前 |
| `@post-review` | B1（DML 回填）后、S7 前 |
| `@post-integration` | S7 后、S11 前 |

## 3. 流程规则（全角色适用）

### 门禁红线

门禁结论只能来自用户/指定审批人明确答复（经 pm 中转）；**未落 `pipeline-log.md` 即未通过**，禁止 agent 推断或自判通过、禁止事后补提。台账中 `GATE-x: PASS` 下一行必须保留 `人工答复(原文): "..."`。

### 核心铁律

1. **执行铁律**：每阶段产物只能由责任角色产出，pm 不得代行成员职责；以**落盘产物**为推进依据（未落盘 = 未完成）。
2. **增量落盘**：每完成一个最小可验证单元即写文件，禁止"全部做完再落盘"。
3. **接续派工**：成员中断后按三段式（已落盘产物 / 可复用结论 / 未完成项）派接续成员。
4. **数据库红线**：任何 agent 不得直连/操作数据库，DDL/DML 一律生成脚本交人工执行。
5. **契约唯一真相源**：冻结的 `api-contract/` 是接口字段唯一持有者，其他文件只引用不复制。
6. **一次只推进一个阶段**：禁止跨阶段抢跑（契约未冻结就开发等属流程事故）。

### 冻结后变更协议

**核心红线（全等级无豁免）**：契约变更一律人工决策，系统/agent 只做「检测、校验、预警、出变更建议」，禁止自动落盘修改冻结契约。契约本体任何增删改——含字段形状**与**语义口径——必须经人工决策后由 architect 执行，agent 不得先改后报，系统不得自动执行。

**归因五分（先归因再处置）**：契约错 / 语义空白 / 需求错 / 实现偏差 / 技术约束暴露。

**分级（L0/L1/L2，分级只区分人工决策的重量与形式，不区分「要不要人工」）**：

| 等级 | 变更动作 | 人工决策形式 | 决策后执行 |
|------|---------|-------------|-----------|
| L0 零影响 | 新增可选字段、错误码补录、说明修订 | 人工批量快速确认（一次确认多条，可合并勾选） | architect 落盘 + 留痕 |
| L1 低影响 | 语义澄清：totalCount 口径、状态并入规则、字段语义变更但类型不变 | 人工逐条轻量确认 | architect 落盘 + 留痕 |
| L2 高影响 | 破坏性变更：删字段/改必填/改类型/改枚举取值/改接口路径 | 人工审批 | architect 按批准范围改 + 版本 +1 + 高亮 |

**流程**：

1. 开发/qa/reviewer 撞契约问题 → 停止**该接口**开发 → 落「契约变更请求」（变更点 + 归因 + 影响面 + 建议等级）→ pm 按归因路由 → **人工决策** → architect 按批准范围改 → 版本 +1、变更点高亮 → 通知相关 developer / qa-tester / integration-tester → 同步适用的 mocks、接口测试工具和接口文档。
2. 归因"需求错" → 基线变更：直发 designer → 版本 +1 → 直发相关方 → 已进入验收须重走门禁。
3. 归因"实现偏差" → 返工开发，不碰契约。
4. **频次熔断**：同一 change 契约变更 ≥3 次 → 触发「冻结质量复盘」，判定 S3/G2 门槛缺陷（回炉 S3）或需求不稳定（升级人工）。

以下审批材料是虚构格式样例，不能复用为当前需求、接口或审批事实。实际内容只记录本次查到的证据和收到的原话。

**审批材料**落 `pipeline-log.md`：

```
CONTRACT-ISSUE: 退余额字段「余额流水 id」在 MQ 异步后事务内不可得（S4 撞墙）
CONTRACT-CHANGE: v1.0 → v1.1
变更点: refund 响应「余额流水 id」→「授信流水 id」（type=3/change_amount=0，出参 long 不变）
归因: 技术约束暴露
等级: L1
影响面: 后端/前端/测试/mock/接口文档
人工答复(原文): "同意，按此修订契约"
```

### 成员派工标记（pipeline-log 台账）

- `MEMBER: SPAWNED <role> <task-id>`：派工。
- `MEMBER: DISPATCH <role> <task-id>`：挂起任务复核成立后派工。
- `MEMBER: DONE <role> <task-id>`：任务完成并由 pm 核验落盘。
- `MEMBER: TERMINATED <role> <task-id>`：任务被运行时终止；随后应记录接续任务。

> 这四条标记是 `members-status.md` 对账的数据源（见 §4）。阶段出口脚本读取，不由 `-CheckDrift` 读取。

## 4. 成员状态表 + 消息挂起队列

`members-status.md` 是运行时派工台账（与 `pipeline-log.md` 同级），pm 独占维护，S0 创建。它记录逻辑上的未完成任务；`busy` 不表示某个宿主一定存在持久收件箱。格式真相源在本节；白名单由节点表 S0 产出列派生。阶段出口在 S0 之后要求文件存在并校验结构。

### 格式（两张表）

```markdown
# 成员状态 + 消息挂起队列（pm 独占维护）

## 状态
| 成员 | 状态 | 当前任务 | 更新时刻 |
|------|------|---------|---------|
| @backend-developer | busy | S4 API implementation | YYYY-MM-DD HH:mm |
| @qa-tester | idle | — | YYYY-MM-DD HH:mm |

## 挂起队列
| 任务标识 | 目标 | 待转发消息 | 前置条件 | 失效条件 | 挂起时刻 | 状态 |
|---------|------|-----------|---------|---------|---------|------|
| change-123:S5:qa-tester | @qa-tester | Run the agreed integration checks | Test headers supplied | Contract or header changes | HH:mm | 待复核 |
```

- 状态枚举：`idle / busy / terminated`。
- 挂起条目状态枚举：`待复核 / 已转发 / 已丢弃`。
- 任务标识粒度：`change-id:阶段:派工目标`（三级，同一任务合并覆盖、不同任务追加）。

### 流转规则（pm）

> **统一含义**：派工后到完成或终止前，成员有一个未完成任务，状态为 `busy`；这表示任务台账状态，不推断宿主的收件箱、后台运行或消息机制。CodeBuddy 与 Cursor 的具体派工方式见 `requirement-pipeline` SKILL §二。

**A. 派工**

```
1. 派工前检查成员状态。
2. X = busy → 不再派第二个任务；把待办写入挂起队列。
3. X = idle → 派工，并记录 `MEMBER: SPAWNED` 或 `MEMBER: DISPATCH`，将状态置为 busy。
```

**B. 完成（pm 收到 X 汇报）**

```
1. 核验产物已落盘后，置 X=idle、记 `MEMBER: DONE <role> <task-id>`。
2. 扫挂起队列 target=X，逐条复核前置条件：
   ├─ 成立 → 派发该条，记 `MEMBER: DISPATCH <role> <task-id>`，置 X=busy 并标「已转发」。
   └─ 不成立 → 丢弃（标「已丢弃」+ 原因）。
```

### 对账自检

阶段出口脚本在 `members-status.md` 存在时校验：台账中的每个未完成任务都对应一个 `busy` 成员；`idle` 或 `terminated` 成员没有未完成派工；每条「已转发」任务有同一成员、同一任务标识的 `MEMBER: DISPATCH`。结构或台账记录不完整时不得判为通过。`-CheckDrift` 只核对框架文件之间的漂移，不读某个 change 的运行时状态。
