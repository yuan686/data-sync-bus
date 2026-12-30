---
name: coding-standards
description: 新增类或扩展点、新增配置项、拆分重构、选设计模式或查找已有工具时的编码约定。
---

# 编码约定

红线见 `starter`、`example` 规则。

## 放置位置

- 新类放进目标模块已有的功能包。先读该包的 `package-info.java`，确认哪些类型面向接入方。
- 新建包时补 `package-info.java`，写明职责和接入方可用的类型。
- 内部实现能收窄可见性就用包级私有；需要公开时在 Javadoc 注明「内部实现，不属于接入方稳定 API」。
- 新增扩展点前先看 `docs/guide/extension.md` 是否已有合适入口。

## 复用入口

| 场景 | 入口 |
| --- | --- |
| 分批、去重排序 | `Batches.forEachChunk`、`Batches.sortedDistinct` |
| 跨模块上限与默认值 | `BusConstants` |
| 指数退避 | `Backoffs.exponentialMs` |
| 截断、字节长度、异常摘要 | `Texts` |
| 通用参数校验 | `Validations` |
| 线协议枚举解析 | `EnumValues.parse` |
| SQL 标识符、占位符、脚本读取 | `SqlTexts`、`XmlSql` |
| 生产端业务校验 | `BusinessValidations` |
| 生产端事务前置校验、traceId | `Transactions`、`TraceContext` |

跨模块共用的无状态工具放 `com.datasync.common.support`，单个 Starter 专用的放本模块 `support` 包或就近的内部类。

## 命名与模型

- 名称表达含义。方法用动词，布尔用 `is` / `has` / `can`。避免 `data`、`temp`、`obj` 和含糊缩写。
- 工具类用 `public final` 加私有构造器。只在一个类里用的常量留在该类。
- 值对象优先用 `record`，在紧凑构造器里校验。
- 线协议枚举沿用 `@JsonValue` 输出枚举名、`@JsonCreator` 调 `EnumValues.parse`。落库状态枚举沿用同模块已有写法，保留已发布的取值。
- 示例服务请求类用 `*Request`，响应类用 `*VO`。

## 配置项

- 字段写 Javadoc，说明含义、默认值和取值范围。
- 校验补进本模块已有的启动校验入口，例如 `SyncProperties.validateLimits()`、`ConsumerFactory.validate()`。
- `SyncProperties` 的嵌套配置新增字段时，同步更新该类的 `copy()`。
- 按域生效的配置同时考虑单域和多域两种写法。

## 注释与提示

- 公共类和对外方法写中文 Javadoc，说明并发、事务、失败语义等不明显的约束，不复述代码。
- 异常提示写清哪个参数或配置键、期望什么、当前是什么。

## 结构取舍

能用简单代码说清就不上模式。上了模式之后，调用方应更短、分支更少。

| 场景 | 可考虑 |
| --- | --- |
| 同一接口多种实现 | 策略 |
| 流程骨架固定、步骤可替换 | 模板方法 |
| 按域或按配置组装对象 | 工厂 |
| 对接外部渠道、屏蔽差异 | 适配器 |

不做：两三个分支就拆模式；接口套抽象类再套唯一实现；为以后可能有的需求先搭骨架；用单例藏依赖。

- 与当前流程紧的步骤用私有方法。同一类堆了职责不同的私有方法，就重新划类的边界。
- 组件依赖通过构造器传入，便于单元测试替换。
