---
name: tech-design
description: S3 技术方案设计 skill（三步走）。solution-architect 产出 design/ + tasks + api-contract + schema/ 时必调：先读通用规则（`.codebuddy/rules/`，三级：强制/推荐/参考），再读项目规则（覆盖/扩展），再读画像域（`.codebuddy/project-profile/`，纯取值事实），最后产出技术方案，且每个技术决策项必须带「规约依据」硬字段（通用 Xxx-xxx（强制/推荐/参考）/ 项目规则 Xxx-xxx / 画像 X.键 / 显式「画像未覆盖，待人工决策」），禁止凭印象自由选型。触发词：技术方案、架构设计、技术选型、中间件、规约依据、三步走、tech-design。
---

# tech-design：S3 技术方案设计（三步走）

本 skill 是 solution-architect 在 S3 产出技术方案（`design/` + `tasks.md` + `api-contract/` + `schema/`）的**唯一过程入口**。核心原则：**技术方案内容（中间件、架构、选型、模块、接口、表结构）不靠 AI 自由发挥，必须受"规约工程"约束**。

## 三步走（顺序固定，缺一不可）

### ① 读通用规则（三级）

先读 `.codebuddy/rules/profile-bootstrap.md` 的精简红线，再按当前技术决策点从 `.codebuddy/rules/profile-on-demand.md` 选栈入口和文件（原生规则会按需注入描述，也可用 `read_file` 精读对应文件，禁止全量通读）。注意每条规则的等级：`强制`（项目规则不可覆盖，门禁见 `gates.md`）/ `推荐`（默认遵守，项目规则可覆盖，偏离须写理由）/ `参考`（建议，项目规则可覆盖）。

| 决策点 | 通用规则大类 |
|--------|-------------|
| 统一响应 / 字段命名 / 接口变更兼容 / 错误码 | `stacks/generic/api-contract`（API-* / NAM-* / VAL-*） |
| 响应 traceId / 日志可检索 | `stacks/spring-cloud/08`（OBS-003） |
| 敏感数据 / 脱敏 / 鉴权 / 文件安全 | `stacks/generic/data-security`（SEC-*） |
| 复用已有入口 / 实现精简 / 类职责 / 最小改动 / 改公共模块 | `stacks/generic/code-discipline`（SHR-* / QUA-4xx） |
| 新增工程、模块或目录，或设计文件夹名称 | `stacks/generic/workspace-layout`（NAM-30x），再读项目规则 |
| 后端分层 / 命名 / 服务边界 | `stacks/spring-cloud/01`、`02`（LAY-* / SVC-* / NAM-*） |
| 前端目录职责 / 模块边界 | `stacks/vue-vite/01`（LAY-1xx） |
| 审计字段 / 逻辑删 / 金额 / 枚举 / 字符集 / 查询形态 | `stacks/spring-cloud/04`（TBL-* / DB-*） |
| 事务边界 / 幂等 / 一致性 | `stacks/spring-cloud/05`（TXN-*） |
| 循环查库 / 批量上限 / 缓存统一 / MQ 削峰原则 | `stacks/spring-cloud/06`（PERF-0xx/1xx） |
| 环境分级 / 写操作确认 / 凭据保密 | `stacks/spring-cloud/07`（ENV-*） |
| 失败 / 降级 / 超时 / 重试 | `stacks/spring-cloud/09`（EXC-*） |
| 前端组件 / 状态 / 请求 / 列表三态 / 性能 | `stacks/vue-vite/02`~`08`（QUA-* / PERF-2xx / STA-* …） |

### ② 读项目规则（覆盖/扩展）

读 `.codebuddy/rules/project/` 下的项目规则文件：本项目覆盖了哪些通用规则（编号列写 `覆盖通用 Xxx-xxx`），新增了哪些自有规则（`PRJ-xxx`）。项目规则覆盖通用规则后，**以项目规则为准**。

### ③ 读画像域（纯取值事实）

按技术决策点对应的域，读 `.codebuddy/project-profile/` 对应文件（按「键 → 值」取用）。画像域是**纯取值事实**，不承载规则覆盖：

| 决策点 | 画像域 |
|--------|--------|
| 后端技术栈 / 数据访问 / 公共库 / 权限框架 / 接口风格 / 异常 / 表字段名 | `project-profile/backend.md` |
| 前端技术栈 / 组件库 / 微前端 / UI 规范 / 工程基线 / 分支 | `project-profile/frontend.md` |
| 容量 / 性能指标 / 热路径 | `project-profile/scale.md` |
| 环境 / 部署 / CI-CD | `project-profile/deployment.md` |

### ④ 产出技术方案

产出 `design/`（architecture + <接口> + frontend/<页面>）+ `tasks.md` + `api-contract/` + `schema/`，格式见 `tech-design-format` skill。

## 规约依据（硬字段，每个技术决策项必须写）

每个技术决策项（中间件选型 / 架构模式 / 接口风格 / 数据访问方式 / 表结构 / 错误码等）必须附「规约依据」，五选一：

| 规约依据写法 | 何时用 | 示例 |
|-------------|--------|------|
| `通用 Xxx-xxx（强制）` | 决策落入通用强制规则 | 统一响应结构：`通用 API-001（强制）` |
| `通用 Xxx-xxx（推荐）` / `通用 Xxx-xxx（参考）` | 决策落入通用推荐或参考规则且未被项目覆盖 | 组件懒加载：`通用 PERF-206（参考）` |
| `项目规则 Xxx-xxx` | 决策落入项目规则（覆盖/扩展） | 统一 POST：`项目规则 覆盖通用 NAM-005` |
| `画像 backend.键` | 决策取画像键值 | 数据访问：`画像 backend.数据访问主力` |
| `画像未覆盖，待人工决策` | 通用规则/项目规则/画像均无对应取值 | 某新中间件选型：`画像未覆盖，待人工决策` |

**红线**：
- 禁止自由选型——通用规则、项目规则、画像均无对应取值的决策项，必须显式写「画像未覆盖，待人工决策」并上报 main 转人工，禁止自行拍板。
- **强制通用规则不可违背**：画像取值或项目规则若与「强制」级通用规则冲突（如画像写本地缓存违背 `PERF-101` 强制分布式缓存），视为违规，报错并上报 main 转人工。
- 项目事实来自当前仓库的代码、配置、画像和文档。外部实践必须写出来源；没有来源就标为待确认，禁止写成某家公司的内部实现或行业标准。

## 与现有资产的关系

- 通用规则 + 项目规则源码：`.codebuddy/rules/`；项目画像：`.codebuddy/project-profile/`。
- 权威技术规范：`{{技术规范skill}}`（画像与通用规则系从其提取；画像覆盖不到的具体条文仍可回 `{{技术规范skill}}` 精读）。
- 本 skill 只讲「怎么读规约 + 怎么产出」，产物**格式**归 `tech-design-format` skill。
