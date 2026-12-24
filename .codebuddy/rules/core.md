---
description: 规约总则：目录结构、强制/推荐/参考三级定义、项目规则覆盖机制、编号前缀与落位。理解规约体系、新增或修改规则、判断某条规则能否被覆盖时读取
alwaysApply: false
enabled: true
---

# core：规约总则

本文是跨技术栈的通用原则，只定义体系，不含具体条文。

## 目录结构

```
rules/
├── core.md                 总则：三级定义、覆盖机制、编号
├── gates.md                强制项 → 门禁 / CI / 人工检查映射
├── profile-bootstrap.md    启动必载入的精简红线
├── profile-on-demand.md    按任务按需加载的详细规约入口
├── project/                项目规则（项目自加，覆盖或扩展通用规则）
└── stacks/
    ├── generic/            跨栈共识：接口契约、数据安全、工作区目录、共享入口与开发纪律、功能与页面语义
    ├── spring-cloud/       后端栈：index + 01~10
    └── vue-vite/           前端栈：index + 01~08
```

## 三级定义

| 分级 | 语义 |
|------|------|
| 强制 | 红线，项目规则和画像都不可覆盖，违反即评审不通过；每条都在 [gates](gates.md) 有门禁映射 |
| 推荐 | 默认值，默认遵守；项目规则可用「覆盖通用 Xxx-xxx」改写，偏离须写明理由 |
| 参考 | 建议，按场景取舍；项目规则可覆盖，偏离无需评审 |

## 覆盖机制

| 来源 | 谁给取值 | 能否覆盖通用规则 |
|------|----------|------------------|
| 通用规则（`stacks/`） | 框架维护 | — |
| 项目规则（`project/`） | 项目自加 | 只能覆盖「推荐」「参考」；覆盖「强制」一律禁止 |
| 项目画像（`project-profile/`） | 项目自填 | 只给取值事实，不覆盖规则 |

写法见 `project-rule-authoring` 技能。画像取值或项目规则与「强制」冲突，视为违规并上报人工。

## 加载顺序

1. 每次编码任务先有 [profile-bootstrap](profile-bootstrap.md)：精简红线，必须载入。
2. 按任务从 [profile-on-demand](profile-on-demand.md) 选栈和文件，只读与本次改动相关的一份。
3. 强制项如何被拦住，查 [gates](gates.md)。

## 编号规则

编号 = 前缀 + 三位数，全局唯一，一条规则只出现在一个文件里。迁移文件时编号不变，方案和审查中的「规约依据」引用不失效。新增条文用已有前缀就近编号。

| 前缀 | 类别 | 主要落位 |
|------|------|----------|
| `NAM` | 命名与设计 | spring-cloud/02、vue-vite/06、generic/api-contract、generic/workspace-layout |
| `SEC` | 数据安全 | generic/data-security，另有 spring-cloud/04、07 与 vue-vite/02、03 |
| `TXN` | 事务与一致性 | spring-cloud/05 |
| `PERF` | 性能红线 | spring-cloud/06、vue-vite/02、07 |
| `API` | 接口契约 | generic/api-contract、spring-cloud/03 |
| `QUA` | 代码质量 | vue-vite/01、02、04、05、generic/code-discipline、generic/product-ui-semantics |
| `TBL` | 表设计 | spring-cloud/04 |
| `ENV` | 环境安全 | spring-cloud/07 |
| `VAL` | 输入校验 | generic/api-contract |
| `SHR` | 共享入口 | generic/code-discipline |
| `TST` | 检查与验证 | generic/code-discipline、spring-cloud/10、vue-vite/08 |
| `REV` | 改动审查 | generic/code-discipline |
| `SVC` | 服务边界 | spring-cloud/01 |
| `LAY` | 工程结构与分层 | spring-cloud/01、vue-vite/01 |
| `DB` | 查询形态 | spring-cloud/04 |
| `EXC` | 失败处理 | spring-cloud/09 |
| `OBS` | 可观测性 | spring-cloud/08 |
| `STA` | 状态管理 | vue-vite/03 |
| `FER` | 前端错误处理 | vue-vite/04 |
| `STY` | 样式与可访问性 | vue-vite/05 |

## 维护

- 条文表固定四列：编号 | 分级 | 条文 | 反例。
- 规则只写必须和禁止；步骤、示例和验证写在技能里，技能引用规则，不复制第二份口径。
- 新增强制条文的同时，在 [gates](gates.md) 补门禁映射。
