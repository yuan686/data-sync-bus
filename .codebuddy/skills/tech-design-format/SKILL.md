---
name: tech-design-format
description: S3 技术方案格式 skill（design/ + 契约 + DDL 的落盘结构真相源）。规定 design/architecture.md（全局技术方案，章节按需裁剪）、design/<接口>.md（接口身份 + 业务执行流程 + DML 回填占位）、schema/*.sql（DDL 集中）、api-contract/<接口>.md（接口字段唯一真相源，按接口拆 + README 通用约定）、design/frontend/<页面>.md（页面维度）、重点关注方法（仅路径+风险，无代码）。含 DML/DDL 分离、DML「待回填」占位与 S7 后 architect 回填（带代码来源锚点）、architecture.md 触发条件裁剪等关键边界。触发词：architecture、接口设计、DML 回填、DDL、技术方案格式、design 结构、tech-design-format。
---

# tech-design-format：S3 技术方案格式

本 skill 是 S3 技术方案产物的**格式唯一真相源**（`tech-design` 讲过程，本 skill 讲结构）。solution-architect 落盘 `design/` + `api-contract/` + `schema/` 时按本模板。

## 0. 目录总览

```
design/
├── architecture.md                 ← 全局技术方案（两端统一，章节按需裁剪）
├── feasibility.md                  ← 可行性预评估（高风险字段可得性核查）
├── <接口>.md                       ← 每个后端接口一份
└── frontend/<页面>.md              ← 每个前端页面一份
schema/*.sql                        ← 本次变更 DDL（集中，不按接口拆）
api-contract/README.md              ← 通用约定（鉴权/错误码总表/联调环境地址）
api-contract/<接口>.md              ← 接口字段唯一真相源（每个接口一份，按接口拆）
重点关注方法                          ← 仅路径 + 一句风险说明，无代码（写入 design/architecture.md 或独立节）
```

## 1. design/architecture.md（全局技术方案）

- **内容**：两端统一的技术方案（技术栈/架构/中间件选型/数据访问方式/关键流转），每个技术决策项带「规约依据」（见 `tech-design` skill）。
- **章节按需裁剪**：章节带触发条件（来自规约工程），满足才写，不满足显式声明「本需求不涉及，跳过」。

| 章节 | 触发条件 |
|------|---------|
| 系统架构设计 | 新服务 / 新模块 |
| 中间件选型 | 引入缓存 / MQ / 定时任务 / 分布式事务 |
| 容量设计 | 高并发 / 大数据量 |
| 表设计（指向 schema/） | 新表 / 改表 |
| 事务设计 | 跨表写 / 跨服务一致性 |

### 样张

```markdown
## 技术决策
| 决策点 | 结论 | 规约依据 |
|--------|------|---------|
| 数据访问 | {数据访问方式} | 画像 backend.数据访问主力 |
| 缓存 | {缓存中间件} | 画像 backend.缓存 |
| 消息 | {MQ 中间件} | 画像 backend.消息队列 |

## 系统架构设计
本需求新增 {业务模块}，落在 {后端工程}：Controller 转发 → Service 业务 → Mapper 持久化。（新模块，触发）

## 中间件选型
无新增中间件，沿用画像既有选型。（不涉及，跳过）
```

## 2. design/<接口>.md（后端，每个接口一份）

只留「接口名 + 路径」做身份标识，**不重复定义字段**（字段唯一真相源 = api-contract/<接口>.md）。

| 节 | 内容 |
|----|------|
| 接口名称 + 请求路径 | 身份标识 |
| 业务执行流程 | 技术栈/中间件使用/执行流程（S3 冻结） |
| DML 语句 | 「待回填」占位 → S7 后 architect 回填 |

### 样张

```markdown
# 接口：{业务操作}
POST /api/v1/{resource}/advance

## 业务执行流程
入参校验 → 加载{实体} → 校验流转合法性 → 更新（事务内）→ 事务提交后发 {MQ} 通知。

事务内读写 Redis、发送 MQ 是允许的（`TXN-002`）。上面的「提交后发」只是一种流程，不是唯一合法时机。

## DML 语句
> 待回填（S5 集成测试 + S6 代码审查双通过后由 architect 回填，每条带来源锚点）

| DML | 来源锚点 |
|-----|---------|
| — | — |
```

## 3. DML 与 DDL 分离 + 回填机制

- **DML**（SELECT/INSERT/UPDATE/DELETE，接口运行时操作数据）按接口拆，落 `design/<接口>.md`。
- **DDL**（CREATE/ALTER，结构变更）集中落 `schema/*.sql`，不按接口拆（一个建表语句服务多个接口）。
- **DML 回填**：DML 是"实现态产物"，S3 不写（留「待回填」占位）；**S5 集成测试 + S6 代码审查双通过后，pm 回调 architect 回场**，读已通过代码提炼最终 DML 回填，每条带代码来源锚点（如 `XxxMapper.xml#selectByCondition`）。回填只增不改，S3 冻结的其他内容不可动。

## 4. schema/*.sql（DDL，集中）

- 仅生成脚本，不执行（执行由人工在 S5 完成）。
- 每句 DDL 附索引设计注释。

### 样张

```sql
-- {业务模块}表（租户/分区/审计字段见画像 backend.表设计）
CREATE TABLE `{表名}` (
  `id` bigint NOT NULL COMMENT '主键',
  `is_deleted` tinyint(1) NOT NULL DEFAULT '0' COMMENT '逻辑删除',
  `created_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `updated_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (`id`),
  KEY `idx_{业务键}` (`{业务键}`) COMMENT '索引：按{业务键}查询'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='{表说明}';
```

## 5. api-contract/<接口>.md（字段唯一真相源，按接口拆）

- **契约按接口拆**：`api-contract/<接口>.md` 每个接口一份，接口名称/路径/方式/请求头/入参/入参示例/出参/出参示例/错误码（九要素）齐全；`api-contract/README.md` 放通用约定（鉴权方式/错误码总表/状态码约定/联调环境地址）。
- 字段逐字段「名称/类型/必填/示例/来源/链路」齐全；业务事实层字段逐字段回现有代码/表核对并标注来源；响应字段标「链路」（同步 / 事务内 / 异步 / MQ 后）。
- 含语义字段（totalCount 等）的接口必须写「语义口径」节（totalCount 口径、过滤/排序/分页作用域、状态并入规则）。
- 详细格式见 `design-artifact` skill 的 `api-contract` 节（格式口径不重复定义）。

## 6. design/frontend/<页面>.md（前端，每个页面一份）

| 节 | 内容 |
|----|------|
| 页面身份标识 | 页面名 + 路由 + ui-baseline 锚点 |
| 页面结构 | 技术意义（区块/组件树/嵌套），非视觉意义 |
| 组件选型 | 引画像 + 规约依据 |
| 状态与数据流 | 数据来源 / 内部状态 |
| 交互与权限 | 操作 / 功能权限按钮 / 异常态 / 空态，对齐 ui-baseline 状态矩阵 |
| 接口依赖 | 接口路径 + 方式 + 用途 + 契约引用（字段不复制） |

### 样张

```markdown
# 页面：{业务列表}
路由 /{module}/list · ui-baseline 锚点 P1

## 页面结构
{列表容器组件} → 搜索栏 + 工具栏（新增/导出）+ 表格 + 分页；行展开显示明细。

## 组件选型
列表容器 {列表组件}；功能权限 {权限指令}；请求 {请求库}。（规约依据：画像 frontend.UI规范.列表页 + 画像 frontend.功能权限）

## 状态与数据流
数据来源：POST /api/v1/{resource}/list（分页）；内部状态：搜索条件、当前页、选中行。

## 交互与权限
新增按钮 {权限指令}="{新增权限码}"；删除二次确认；空态引导新建。对齐 ui-baseline P1 状态矩阵。

## 接口依赖
- POST /api/v1/{resource}/list —— 列表分页查询（契约引用：api-contract/{resource}-list.md）
- POST /api/v1/{resource}/advance —— {操作}（契约引用：api-contract/{resource}-advance.md）
```

## 7. 关键边界（红线）

- **字段唯一真相源 = api-contract/<接口>.md**。design/<接口>.md 只留「接口名 + 路径」身份标识，不重复定义字段。
- **ui-baseline 管"长什么样"，design 管"怎么实现"**：页面结构是技术意义（组件树/状态），不重复视觉（布局/颜色/间距）。
- **接口依赖字段不复制**：只列「路径 + 方式 + 用途 + 契约引用」，请求/响应参数不复制。
- **请求头是全局鉴权**（归 api-contract/README.md 通用约定），不在页面文件重复。
- **前端无"回填"动作**：前端技术方案 S3 一次成型冻结，实现态产物（ui-mapping.md / frontend-contract-check.md）由 frontend-developer 在 S4 自出，architect 不回场。
- **前端全局技术选型并入 architecture.md** 统一管两端。
