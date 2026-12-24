---
description: 按任务按需加载的详细规约入口：任务到规则文件的路由表。已读 profile-bootstrap 后，需要某类改动的详细条文与反例时读取
alwaysApply: false
enabled: true
---

# profile-on-demand：按任务按需加载

只读与本次改动直接相关的那一份，不按清单依次通读。写需求、规格、页面文案或 UI 设计时先读功能与页面语义。改代码时先读栈入口（`index`），再进具体文件。

## 栈入口

| 技术栈 | 入口 |
|--------|------|
| 后端 spring-cloud | [index](stacks/spring-cloud/index.md) |
| 前端 vue-vite | [index](stacks/vue-vite/index.md) |
| 跨栈共识 | [stacks/generic/](stacks/generic/api-contract.md) |

## 跨栈共识

| 任务 | 读哪份 |
|------|--------|
| 设计或改接口：响应结构、字段命名、错误码、版本兼容、入参校验 | [api-contract](stacks/generic/api-contract.md) |
| 敏感数据、脱敏、鉴权、文件上传下载 | [data-security](stacks/generic/data-security.md) |
| 新增工程、模块或目录，或设计文件夹名称 | [workspace-layout](stacks/generic/workspace-layout.md) |
| 编写实现、复用已有入口、类职责、同一业务内私有方法拆分、设计模式取舍、最小改动、改公共模块、选择检查与审查 | [code-discipline](stacks/generic/code-discipline.md) |
| 编写需求、规格、页面文案或 UI 设计 | [product-ui-semantics](stacks/generic/product-ui-semantics.md) |

## 后端

| 任务 | 读哪份 |
|------|--------|
| 新增模块、改公开接口或跨服务依赖 | [01-工程结构与分层](stacks/spring-cloud/01-工程结构与分层.md) |
| 命名类与方法 | [02-命名与代码风格](stacks/spring-cloud/02-命名与代码风格.md) |
| 异常翻译、权限异常 | [03-接口契约与错误处理](stacks/spring-cloud/03-接口契约与错误处理.md)；响应 traceId 见 [08-日志、可观测性与告警](stacks/spring-cloud/08-日志、可观测性与告警.md) |
| 查询、模糊匹配、联表、子查询、DDL、迁移 | [04-数据访问与数据库设计](stacks/spring-cloud/04-数据访问与数据库设计.md) |
| 事务、消息消费、补偿 | [05-事务与一致性](stacks/spring-cloud/05-事务与一致性.md) |
| 批量处理、`IN`、缓存、异步 | [06-性能与资源红线](stacks/spring-cloud/06-性能与资源红线.md) |
| 配置、部署、数据库写操作、凭据 | [07-配置、密钥与环境安全](stacks/spring-cloud/07-配置、密钥与环境安全.md) |
| 日志、关键失败路径、响应 traceId | [08-日志、可观测性与告警](stacks/spring-cloud/08-日志、可观测性与告警.md) |
| 失败、降级、超时、重试 | [09-服务调用与容错](stacks/spring-cloud/09-服务调用与容错.md) |
| 改完后选检查、报告结果 | [10-测试与质量门禁](stacks/spring-cloud/10-测试与质量门禁.md) |

## 前端

| 任务 | 读哪份 |
|------|--------|
| 新增页面、模块，调整目录 | [01-工程结构与模块边界](stacks/vue-vite/01-工程结构与模块边界.md) |
| 新增或改组件 | [02-组件设计](stacks/vue-vite/02-组件设计.md) |
| 全局状态、token 存储 | [03-状态管理](stacks/vue-vite/03-状态管理.md) |
| 请求、表单提交、权限控制 | [04-接口层与错误处理](stacks/vue-vite/04-接口层与错误处理.md) |
| 样式、列表三态、二次确认、页面可见文案 | [05-样式与可访问性](stacks/vue-vite/05-样式与可访问性.md)；文案语义见 [product-ui-semantics](stacks/generic/product-ui-semantics.md) |
| 类型、变量、常量命名 | [06-命名与代码风格](stacks/vue-vite/06-命名与代码风格.md) |
| 大列表、高频事件、构建体积 | [07-性能与构建](stacks/vue-vite/07-性能与构建.md) |
| 改完后选检查、报告结果 | [08-测试与质量门禁](stacks/vue-vite/08-测试与质量门禁.md) |

## 项目规则

`project/` 下的项目规则覆盖或扩展以上通用规则，读完通用条文后再读，**以项目规则为准**（强制级除外）。
