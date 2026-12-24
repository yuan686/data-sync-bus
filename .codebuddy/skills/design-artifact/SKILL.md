---
name: design-artifact
description: 需求流水线 S2/S3/S10 设计类产物的格式唯一真相源：proposal.md、specs/、design/（architecture + <接口> + frontend/<页面>）、tasks.md、api-contract/（按接口拆 + README 通用约定）、schema/、mocks/、ui-baseline.md（差异清单式）、ui-design.md（未提供 UI 时的页面设计或跳过说明）。规定三层结构 + 每字段样张 + 四类不砍字段（契约/DDL/状态矩阵/枚举）。该 skill 应在 ui-designer（S10）、requirement-designer（S2）与 solution-architect（S3）落盘这些产物时使用。触发词：proposal、specs、design、tasks、api-contract、schema、mocks、ui-baseline、ui-design、设计产物格式。
---

# design-artifact：设计类产物格式规范

本 skill 是 S2/S3/S10 设计类产物的**格式唯一真相源**（协议 §9 指向本 skill）。ui-designer（S10）、requirement-designer（S2）与 solution-architect（S3）产出这些产物时按本 skill 格式落盘。样张均为虚构示例，不是项目事实；不得复用其中的需求、字段、数值、接口或结论。

## 0. 三条写作纪律（全产物适用）

1. 每条结论带出处（需求原文 / 契约条款 / 代码路径），禁止无信息量形容词。
2. 没有内容就写「无」，禁止为凑章节编内容。
3. **五类字段一个不砍**：契约字段表、DDL、状态矩阵、枚举字典、语义口径——砍字段即制造下游幻觉。
4. API、数据库或 UI 未涉及时，只能在用户/人工确认范围后写带依据的 `N/A`；不得为了满足格式创建虚构接口、表、页面或字段。

功能说明和页面可见文案是否让客户看懂，见 [功能与页面语义](../../rules/stacks/generic/product-ui-semantics.md)（`QUA-205`、`QUA-206`）。落盘 proposal、specs、ui-baseline、ui-design 前先读该文件。

### 功能与页面文案怎么写、怎么核

1. 每个功能点、规格结论用「谁、对什么对象、做什么、完成后得到什么」核对一遍。
2. 页面标题、按钮、字段、状态、空态、确认框和错误提示单独拿出来读：不看布局也能说出含义。说不出就改写，或标待确认。
3. 沿用素材里的原文案时，若客户看不懂，列入待确认，不自行改成另一种业务含义。
4. 抽查 proposal 结论、specs 行为句、ui-baseline 与 ui-design 的文案表。

## 1. proposal.md

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一段「改什么、动哪些页面/接口/表、不动什么」 |
| 数据层 | 现状→目标差异表、变更范围、决策记录 |

### 样张

```markdown
# 变更提案 · crm-订阅记录

## 结论
新增订阅模块交付进度：后端加 1 张进度表 + 推进/查询接口，前端改订阅列表/详情/跟进三处。不动商机与合同模块。

## 现状 → 目标
| 项 | 现状 | 目标 |
|---|---|---|
| 订阅进度 | 整单一个状态 | 按模块各自推进 |
```

## 2. specs/<cap>/spec.md

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一句「这个能力保证什么行为」 |
| 数据层 | SHALL/MUST 行为句、GIVEN/WHEN/THEN 场景 |

### 样张

```markdown
## 需求
系统 SHALL 为每条订阅维护按模块拆分的交付阶段。

## 场景
GIVEN 一条订阅有多个模块
WHEN 交付人员推进某一模块到「交付验收」
THEN 仅该模块阶段更新，其余模块保持不变
```

## 3. design/（architecture + <接口> + frontend/<页面>）

### 结构

| 文件 | 结论层 | 数据层 |
|---|---|---|
| architecture.md | 一句「两端技术选型/架构/中间件」 | 技术决策项（每个带规约依据）+ 重点方法/SQL 清单 |
| <接口>.md | 接口名 + 路径 + 业务执行流程 | DML 语句（「待回填」占位 → S6 后、S7 前由 B1 回填） |
| frontend/<页面>.md | 页面名 + 路由 + 组件选型 | 状态数据流 / 交互权限 / 接口依赖 |

> 跨端共识（字段口径/枚举）在契约冻结后由 `api-contract/` 吸收；`design/<接口>.md` 只留「接口名 + 路径」身份标识，不重复定义字段（字段唯一真相源 = `api-contract/<接口>.md`）。

### 样张（重点方法/SQL 清单，写入 architecture.md）

```markdown
## 结论
后端改 1 张表、新增 2 个接口，数据访问走 {数据访问方式}，重点方法 2 个。

## 重点方法/SQL 清单
| 方法/SQL | 风险说明 |
|---|---|
| {Mapper}.batchAdvance | 批量推进，需控 IN 参数数量 |
| mapper/SubscriptionModule.xml#advanceSql | 单向流转 UPDATE，附索引注释 |
```

## 4. tasks.md

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一句「BE N 个 / FE N 个、依赖关系」 |
| 数据层 | 任务表（标题/验收/依赖） |

## 5. api-contract/（适用时按接口拆契约）

### 结构

| 文件 | 内容 |
|---|---|
| api-contract/README.md | 通用约定（鉴权方式/错误码总表/状态码约定/联调环境地址/响应 traceId）+ 版本记录。响应体字段 `traceId`、响应头和日志为同一个值，要求见 OBS-003，写在通用约定里，不在每个接口的业务字段表里重复 |
| api-contract/<接口>.md | 逐接口字段表（九要素：名称/路径/方式/请求头/入参/入参示例/出参/出参示例/错误码）+ 响应字段链路列 + 语义口径节 |

字段表**逐字段齐全，缺一个字段即制造下游幻觉**。

本次没有 API/接口变更时，只保留 README，写 `API-CONTRACT: N/A` 和 `依据:`；不得创建空白或虚构的接口契约。

### 样张（api-contract/<接口>.md）

```markdown
# 接口契约 · 订阅记录列表查询（v1.0 冻结）

POST /api/v1/{resource}/list

请求字段：
| 字段 | 类型 | 必填 | 说明 | 示例 | 来源 |
|---|---|---|---|---|---|
| customerName | string | 否 | 客户名称，模糊 | 盈绰 | SubscriptionVO.java:18 |
| pageNo | int | 是 | 页码 | 1 | PageQuery.java:12 |
| pageSize | int | 是 | 每页条数 | 10 | PageQuery.java:13 |

响应字段：
| 字段 | 类型 | 说明 | 示例 | 来源 | 链路 |
|---|---|---|---|---|---|
| data.list[].subscriptionNo | string | 订阅编号 | SUB-2026-0001 | SubscriptionVO.java:22 | 事务内 |
| data.list[].progress | object | 模块进度 | 见下方 | SubscriptionVO.java:30 | 事务内 |
| data.totalCount | int | 总条数 | 128 | SubscriptionMapper.java:15 | 事务内 |

语义口径：
| 项 | 口径 |
|---|---|
| totalCount | 过滤后条数（过滤/排序作用域仅当前页） |
| status=2 并入 | 并入「无档案企业」，页内过滤，totalCount 取过滤后条数 |

错误码：
| 码 | 语义 |
|---|---|
| 40001 | 阶段不可回退 |
```

### 校验

- 字段表逐字段「名称/类型/必填/示例/来源/链路」齐全，来源列写代码锚点（`文件:类:字段` 或 `文件:行号`），链路列标「同步 / 事务内 / 异步 / MQ 后」四类之一；含语义字段（totalCount 等）的接口必须写「语义口径」节；错误码表完整；与 `api-documentation` 七要素同源（契约是字段真相源，接口文档派生）。

## 6. schema/README.md（DDL 或明确不适用）

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一句「DDL N 个、M 张表、执行顺序」 |
| 数据层 | DDL 清单（文件/表/变更类型/索引）、执行顺序、回滚说明 |

> 有数据库变更时 DDL 只生成不执行（由人工按项目流程执行）。没有数据库变更时写 `SCHEMA: N/A` 和 `依据:`，不要生成占位 DDL。

## 7. mocks/README.md（精简到 3 行）

```markdown
# mocks · 对应 api-contract/ v1.0
接口 → mock 文件映射：subscription/list → subscription/list-page.json
字段与契约 100% 一致，前端只代理引用，禁止手改字段。
```

确实无需 mock 时，README 只写 `MOCKS: N/A` 和 `依据:`；不要伪造 JSON 接口样例。

## 8. ui-baseline.md（差异清单式，四类不砍字段之「状态矩阵」）

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一段「覆盖 P 页面/V 视图/D 弹窗/G 全局、视觉基准来源」 |
| 数据层 | 差异清单：只记项目 UI 规范兜不住的差异项，按 页面 P → 视图 V / 页签 → 弹窗 D（含触发路径）→ 全局 G 组织 |

**核心原则**：通用样式由已配置的 `{{前端UI规范skill}}` 兜底，本文件**只记差异项**，禁止把规范已覆盖的通用尺寸/间距再抄一遍。`UI-DESIGN: DESIGNED` 时视觉锚点写 `ui-design.md` 的页面节；`UI-DESIGN: SKIP` 时锚点仍指向已有素材。只有用户/指定审批人确认没有 UI 范围时，才写 `UI: N/A` 和确认依据，不造状态矩阵。

### 样张

```markdown
# 页面效果基线 · crm-订阅记录

## 结论
覆盖 P1 订阅列表 / P2 订阅详情 / D1 新建弹窗，视觉基准 = 需求系统或用户提供的截图（requirement-assets/fe/ 8 张）。

## P1 订阅记录列表
- 视觉锚点：requirement-assets/fe/01-订阅记录列表.png
- 差异项：表格 12 列（比规范默认多「进度」列）；行展开显示模块交付进度

### 状态矩阵（差异项）
| 状态 | 表格里长什么样 | 能点什么 |
|---|---|---|
| 未开始 | 灰标"未开始" | 跟进、编辑 |
| 进行中 | 蓝标"进行中" | 跟进、编辑 |
| 已验收 | 绿标"已验收" | 仅查看 |
| 空列表 | 空态图 + "暂无订阅记录" | 新建 |

### 文案
| 位置 | 文案 |
|---|---|
| 删除确认 | 确认删除该订阅记录？ |

## D1 新建订阅记录弹窗
- 触发路径：订阅列表 → 点"新建"
- 差异项：抽屉内嵌「关联订阅」联动选择（规范无此控件）
```

### 校验

- 差异项字段：布局结构 / 关键元素 / 展示格式 / 文案清单 / 状态矩阵 / 视觉素材锚点。
- 状态矩阵不砍（四类不砍字段）。
- 引用的本地图路径逐一存在。
- 文案清单中的标题、按钮、状态、空态和确认框按 `QUA-206` 抽查：单独阅读能说明含义。

## 9. design/feasibility.md（可行性预评估，S3 冻结前）

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一句「高风险字段 N 个，结论：全部可得 / 部分待人工确认」；无高风险字段则写「无高风险字段，跳过」 |
| 数据层 | 高风险字段表（字段/所属接口/风险类型/当前链路可得性/评估依据/结论）+ 待人工确认清单 |

### 样张

```markdown
# 可行性预评估 · crm-订阅记录

## 结论
高风险字段 2 个：1 个可得，1 个待人工确认。

## 高风险字段表
| 字段 | 接口 | 风险类型 | 当前链路可得性 | 评估依据 | 结论 |
|---|---|---|---|---|---|
| progress | subscription/advance | MQ 异步 | 事务内可得 | AdvanceServiceImpl.java:40（事务提交后发 MQ，progress 在事务内写） | 可得 |
| 余额流水id | refund/apply | MQ 异步 | 事务内不可得（退余额已改 MQ 异步，无余额流水） | RefundServiceImpl.java:88 | 待人工确认 |

## 待人工确认
- 余额流水id：退余额 MQ 异步化后事务内无余额流水，契约需改为授信流水 id（type=3/change_amount=0）或调整实现。
```

### 校验

- 高风险字段表逐字段「字段/接口/风险类型/当前链路可得性/评估依据/结论」齐全；「待人工确认」项必须列明，禁止悬空（无结论的字段不得标「可得」）。

## 10. ui-design.md（S10：页面设计或跳过说明）

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一句来源说明 + 一行机器标记 `UI-DESIGN: SKIP` 或 `UI-DESIGN: DESIGNED`（二者只留一个） |
| 数据层 | SKIP：沿用的素材锚点。DESIGNED：按页面列出布局、关键元素、状态、文案 |

`SKIP` 不写页面方案。`DESIGNED` 每个页面都写状态，禁止只给一张正常态。

### 样张（已提供 UI）

```markdown
# UI 页面设计 · crm-订阅记录

## 结论
需求已提供 UI，沿用 requirement-assets，不新设计页面。

UI-DESIGN: SKIP

## 依据
- requirement-assets/index.md（IMAGES: decision=AUTO）
- requirement-assets/fe/01-订阅记录列表.png
```

### 样张（未提供 UI）

```markdown
# UI 页面设计 · crm-订阅记录

## 结论
需求未提供 UI，本文件是页面设计来源。

UI-DESIGN: DESIGNED

## P1 订阅记录列表
- 布局：顶栏筛选 + 主表 + 右上角新建
- 关键元素：进度列、行展开里的模块阶段
- 状态：空列表显示「暂无订阅记录」和新建；加载中表格骨架；失败显示重试；正常按未开始/进行中/已验收着色
- 文案：删除确认「确认删除该订阅记录？」
```

### 校验

- 标记只能是 `UI-DESIGN: SKIP` 或 `UI-DESIGN: DESIGNED`。
- `DESIGNED` 时每个页面含布局、关键元素、状态、文案；状态不得缺失。
- `DESIGNED` 时页面文案按 `QUA-206` 抽查：单独阅读能说明含义。
